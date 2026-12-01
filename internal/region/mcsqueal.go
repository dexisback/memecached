//mcsqueal reads the DB's binlog/redo log and does the invalidation itself , guaranteeing the cache and DB eventually align
//why? because the DB might die after the DB commit but before the cache delete.

//mcsqueal needs to know which frontend mcrouters to broadcast to ([]*router.Router)
//what the commited SQL looks like

package region

import (
	"context"
	"log"
	"time"

	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/router"
	"github.com/jackc/pgx/v5"
)

type Mcsqueal struct {
	routers  []*router.Router
	poolName string
	connStr  string // Postgres connection string
	stop     chan struct{}
	monitor  *observability.DeleteMonitor //1 in 1M check
}

func NewMcsqueal(routers []*router.Router, poolName, connStr string, monitor *observability.DeleteMonitor) *Mcsqueal {
	return &Mcsqueal{
		routers:  routers,
		poolName: poolName,
		connStr:  connStr,
		stop:     make(chan struct{}),
		monitor:  monitor,
	}
}

// connect to postgres and listen for notifications:
func (m *Mcsqueal) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	go func() {
		select {
		case <-m.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	for {
		conn, err := m.connect(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}

		for {
			notification, err := conn.WaitForNotification(ctx)
			if err != nil {
				_ = conn.Close(ctx)
				if ctx.Err() != nil {
					return nil
				}
				log.Printf("[mcsqueal] notification connection lost: %v; reconnecting", err)
				break
			}

			key := notification.Payload
			log.Printf("[mcsqueal] invalidating key: %s", key)

			for _, r := range m.routers {
				if err := r.Delete(m.poolName, key); err != nil {
					log.Printf("[mcsqueal] delete %q failed: %v", key, err)
				}
			}

			// 1-in-1M sample verify
			if m.monitor != nil {
				m.monitor.RecordDelete(key)
			}
		}
	}
}

// connect waits for PostgreSQL to accept connections and installs the
// notification subscription. Compose startup ordering is not a guarantee that
// a database will remain available, so transient connection failures must not
// terminate the invalidation consumer and lose future notifications.
func (m *Mcsqueal) connect(ctx context.Context) (*pgx.Conn, error) {
	const retryDelay = 500 * time.Millisecond

	for {
		conn, err := pgx.Connect(ctx, m.connStr)
		if err == nil {
			if _, err = conn.Exec(ctx, "LISTEN cache_invalidate"); err == nil {
				log.Println("[mcsqueal] listening for Postgres invalidation events...")
				return conn, nil
			}
			_ = conn.Close(ctx)
		}

		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		log.Printf("[mcsqueal] PostgreSQL unavailable: %v; retrying", err)
		timer := time.NewTimer(retryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (m *Mcsqueal) Stop() {
	close(m.stop)
}
