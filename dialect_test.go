package sqlqueue

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDialectBindingAndMigrations(t *testing.T) {
	require.Equal(t, "SELECT $1, $2", PostgreSQL.bind("SELECT ?, ?"))
	require.Equal(t, "SELECT ?, ?", MySQL.bind("SELECT ?, ?"))
	require.Equal(t, "SELECT ?, ?", SQLite.bind("SELECT ?, ?"))
	require.Contains(t, MySQL.nowMicros(), "CURRENT_TIMESTAMP(6)")
	require.NotContains(t, MySQL.nowMicros(), "UTC_TIMESTAMP")

	for _, dialect := range []Dialect{PostgreSQL, MySQL, SQLite} {
		require.NotEmpty(t, dialect.nowMicros())
		require.NotEmpty(t, dialect.migrationStatements())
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
