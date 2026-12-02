//when the master region broadcasts an invalidation to a replica region over the network, the network might be down or might be slow
//buffer holds these pending deleted and replays them when network recovers

// nothing jus a retry queue type shi, a background goroutine wakes up periodically and retries
package crossregion

import (
	"container/list"
	"context"
	"log"
	"sync"
	"time"
)

type pending struct {
	key     string
	retryAt time.Time
	tries   int
}

type DeleteBuffer struct {
	mu       sync.Mutex
	items    *list.List
	maxTries int
	send     func(key string) error
	onDrop   func(key string) // a key abandoned after maxTries
	stop     chan struct{}
	wake     chan struct{} //nudge the worker when new work (new york) arrives
}

func NewDeleteBuffer(send func(key string) error, maxTries int) *DeleteBuffer {
	if maxTries <= 0 {
		maxTries = 10
	}
	return &DeleteBuffer{
		items:    list.New(),
		maxTries: maxTries,
		send:     send,
		stop:     make(chan struct{}),
		wake:     make(chan struct{}, 1),
	}
}

// send immediately, and on failure queue for retry
func (b *DeleteBuffer) Enqueue(key string) {
	if err := b.send(key); err == nil {
		return // delivered, done
	}
	// failed — queue it
	b.mu.Lock()
	b.items.PushBack(&pending{
		key:     key,
		retryAt: time.Now().Add(time.Second),
		tries:   1,
	})
	b.mu.Unlock()
	b.nudge()
}

// SetOnDrop registers a callback for keys abandoned after maxTries. It keeps a
// cross-region marker in place: the replica never confirmed the delete, so its
// cached copy must stay distrusted.
func (b *DeleteBuffer) SetOnDrop(fn func(key string)) {
	b.mu.Lock()
	b.onDrop = fn
	b.mu.Unlock()
}

func (b *DeleteBuffer) nudge() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

// run retries queued items. blocks until Stop()
func (b *DeleteBuffer) Run(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-b.stop:
			return
		case <-ticker.C:
			b.retryDue()
		case <-b.wake:
			b.retryDue()
		}
	}
}

func (b *DeleteBuffer) retryDue() {
	now := time.Now()

	b.mu.Lock()
	//snapshot whats due and remove from list
	var due []*pending
	var keep []*pending
	for e := b.items.Front(); e != nil; e = e.Next() {
		p := e.Value.(*pending)
		if now.After(p.retryAt) {
			due = append(due, p)
		} else {
			keep = append(keep, p)
		}
	}
	b.items.Init()
	for _, p := range keep {
		b.items.PushBack(p)
	}
	b.mu.Unlock()

	for _, p := range due {
		if err := b.send(p.key); err == nil {
			continue
		}
		p.tries++
		if p.tries >= b.maxTries {
			log.Printf("[deletebuffer] giving up on %q after %d tries", p.key, p.tries)
			if b.onDrop != nil {
				b.onDrop(p.key)
			}
			continue
		}
		backoff := time.Duration(1<<uint(p.tries)) * time.Second //exp backoff
		p.retryAt = time.Now().Add(backoff)
		b.mu.Lock()
		b.items.PushBack(p)
		b.mu.Unlock()
	}
}

func (b *DeleteBuffer) Stop() { close(b.stop) }

func (b *DeleteBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.items.Len()
}
