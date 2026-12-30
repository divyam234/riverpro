package riverprodatabasesql

import (
	"database/sql"

	"github.com/divyam234/riverpro/driver"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/riverdriver/riverdatabasesql"
)

type Driver = driver.Wrapper[*sql.Tx]
type Executor = driver.Executor
type ExecutorSubTx = driver.ExecutorTx
type ExecutorTx = driver.ExecutorTx

func New(dbPool *sql.DB) *Driver { return driver.NewWrapper[*sql.Tx](riverdatabasesql.New(dbPool)) }

// NewWithPgxListener creates a database/sql Pro driver that uses a dedicated
// pgx pool for PostgreSQL LISTEN/NOTIFY subscriptions while executing queries
// and transactions through dbPool.
func NewWithPgxListener(dbPool *sql.DB, listenerPool *pgxpool.Pool) *Driver {
	return driver.NewWrapper[*sql.Tx](riverdatabasesql.NewWithPgxListener(dbPool, listenerPool))
}
