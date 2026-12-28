package sqlqueue

import (
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/database"

	"github.com/stretchr/testify/require"
)

func TestDialectBindingAndMigrations(t *testing.T) {
	require.Equal(t, "SELECT $1, $2", database.Postgres.Bind("SELECT ?, ?"))
	require.Equal(t, "SELECT ?, ?", database.MySQL.Bind("SELECT ?, ?"))
	require.Equal(t, "SELECT ?, ?", database.SQLite.Bind("SELECT ?, ?"))
	require.Contains(t, database.MySQL.NowMicros(), "CURRENT_TIMESTAMP(6)")
	require.NotContains(t, database.MySQL.NowMicros(), "UTC_TIMESTAMP")

	for _, dialect := range []database.Dialect{database.Postgres, database.MySQL, database.SQLite} {
		require.NotEmpty(t, dialect.NowMicros())
		require.NotEmpty(t, migrationStatements(dialect))
	}
}

func TestDurationMicrosRoundsPositiveDurationsUp(t *testing.T) {
	require.Equal(t, int64(0), durationMicros(0))
	require.Equal(t, int64(1), durationMicros(time.Nanosecond))
	require.Equal(t, int64(1), durationMicros(time.Microsecond))
	require.Equal(t, int64(2), durationMicros(time.Microsecond+time.Nanosecond))
	require.Equal(t, int64(0), durationMicros(-time.Nanosecond))
	require.Equal(t, int64(-1), durationMicros(-time.Microsecond))
}
