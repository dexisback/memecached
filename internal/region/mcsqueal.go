//mcsqueal reads the DB's binlog/redo log and does the invalidation itself , guaranteeing the cache and DB eventually align
//why? because the DB might die after the DB commit but before the cache delete.

//mcsqueal needs to know which frontend mcrouters to broadcast to ([]*router.Router)
//what the commited SQL looks like

package region

import (
	"context"
	"log"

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
	conn, err := pgx.Connect(ctx, m.connStr)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	_, err = conn.Exec(ctx, "LISTEN cache_invalidate")
	if err != nil {
		return err
	}

	log.Println("[mcsqueal] listening for Postgres invalidation events...")

	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("[mcsqueal] notification error: %v", err)
			continue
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

func (m *Mcsqueal) Stop() {
	close(m.stop)
}
