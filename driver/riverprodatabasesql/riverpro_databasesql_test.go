package riverprodatabasesql_test

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/divyam234/riverpro/driver"
	"github.com/divyam234/riverpro/driver/riverprodatabasesql"
	"github.com/divyam234/riverpro/driver/riverprodrivertest"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/stretchr/testify/require"
)

func TestDriverRiverProDatabaseSQLPgx(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stdPool := stdlib.OpenDBFromPool(riversharedtest.DBPool(ctx, t))
	t.Cleanup(func() { require.NoError(t, stdPool.Close()) })
	driverWithPool := riverprodatabasesql.New(stdPool)

	riverprodrivertest.Exercise(ctx, t,
		func(ctx context.Context, t *testing.T, opts *riverdbtest.TestSchemaOpts) (driver.ProDriver[*sql.Tx], string) {
			t.Helper()
			return driverWithPool, riverdbtest.TestSchema(ctx, t, driverWithPool, opts)
		},
		func(ctx context.Context, t *testing.T) (driver.ProExecutor, driver.ProDriver[*sql.Tx]) {
			t.Helper()
			tx, schema := riverdbtest.TestTx(ctx, t, driverWithPool, nil)
			_, err := tx.ExecContext(ctx, "SET search_path TO '"+schema+"'")
			require.NoError(t, err)
			return driverWithPool.UnwrapProExecutor(tx), driverWithPool
		})
}

func TestNewWithPgxListener(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	pgxPool := riversharedtest.DBPool(ctx, t)
	stdPool := stdlib.OpenDBFromPool(pgxPool)
	t.Cleanup(func() { require.NoError(t, stdPool.Close()) })

	require.False(t, riverprodatabasesql.New(stdPool).SupportsListener())
	require.PanicsWithValue(t, "riverdatabasesql: listener pool must not be nil", func() {
		riverprodatabasesql.NewWithPgxListener(stdPool, nil)
	})

	drv := riverprodatabasesql.NewWithPgxListener(stdPool, pgxPool)
	require.True(t, drv.SupportsListener())

	const schema = "public"
	topic := fmt.Sprintf("pgx_l_%d", rand.Int31())

	listener := drv.GetListener(&riverdriver.GetListenenerParams{Schema: schema})
	require.NoError(t, listener.Connect(ctx))
	t.Cleanup(func() { _ = listener.Close(context.Background()) })
	require.NoError(t, listener.Listen(ctx, topic))

	require.NoError(t, drv.GetExecutor().NotifyMany(ctx, &riverdriver.NotifyManyParams{
		Payload: []string{"hello"},
		Schema:  schema,
		Topic:   topic,
	}))

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	notif, err := listener.WaitForNotification(waitCtx)
	require.NoError(t, err)
	require.Equal(t, "hello", notif.Payload)
}
