//mcsqueal reads the DB's binlog/redo log and does the invalidation itself , guaranteeing the cache and DB eventually align
//why? because the DB might die after the DB commit but before the cache delete.

//mcsqueal needs to know which frontend mcrouters to broadcast to ([]*router.Router)
//what the commited SQL looks like

package region

import (
	"context"
	"log"

	"github.com/dexisback/memecached/internal/router"
	"github.com/jackc/pgx/v5"
)

type Mcsqueal struct {
	routers  []*router.Router
	poolName string
	connStr  string // Postgres connection string
	stop     chan struct{}
}

func NewMcsqueal(routers []*router.Router, poolName, connStr string) *Mcsqueal {
	return &Mcsqueal{
		routers:  routers,
		poolName: poolName,
		connStr:  connStr,
		stop:     make(chan struct{}),
	}
}

// connect to postgres and listen for notifications:
func (m *Mcsqueal) Run(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, m.connStr)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	// Listen on the channel that the Postgres trigger will notify
	_, err = conn.Exec(ctx, "LISTEN cache_invalidate")
	if err != nil {
		return err
	}

	log.Println("[mcsqueal] listening for Postgres invalidation events...")

	for {
		select {
		case <-m.stop:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		default:
			// Block until a notification arrives
			notification, err := conn.WaitForNotification(ctx)
			if err != nil {
				log.Printf("[mcsqueal] notification error: %v", err)
				continue
			}

			// Payload is the key (e.g., "user:42")
			key := notification.Payload
			log.Printf("[mcsqueal] invalidating key: %s", key)

			// Broadcast to all frontend routers
			for _, r := range m.routers {
				if err := r.Delete(m.poolName, key); err != nil {
					log.Printf("[mcsqueal] delete %q failed: %v", key, err)
				}
			}
		}
	}
}

func (m *Mcsqueal) Stop() {
	close(m.stop)
}
