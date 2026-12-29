package sqlqueue_test

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/go-hypercube/go-hypercube/database"
)

// assertNumericPrimaryKeys inspects real schema metadata, rather than matching DDL literals.
func assertNumericPrimaryKeys(t *testing.T, db *sql.DB, dialect database.Dialect, tables ...string) {
	t.Helper()
	for _, table := range tables {
		var kind string
		var count int
		switch dialect {
		case database.SQLite:
			if err := db.QueryRowContext(t.Context(), "SELECT count(*) FROM pragma_table_info(?) WHERE pk>0", table).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if err := db.QueryRowContext(t.Context(), "SELECT type FROM pragma_table_info(?) WHERE name='id' AND pk=1", table).Scan(&kind); err != nil {
				t.Fatal(err)
			}
			if count != 1 || kind != "INTEGER" {
				t.Fatalf("%s primary key: count=%d type=%s", table, count, kind)
			}
			var ddl string
			if err := db.QueryRowContext(t.Context(), "SELECT sql FROM sqlite_master WHERE name=?", table).Scan(&ddl); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(ddl, "AUTOINCREMENT") {
				t.Fatalf("%s does not allocate persistent identities", table)
			}
		case database.Postgres:
			if err := db.QueryRowContext(t.Context(), "SELECT identity_generation FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=$1 AND column_name='id' AND data_type='bigint'", table).Scan(&kind); err != nil {
				t.Fatal(err)
			}
			if kind != "ALWAYS" {
				t.Fatalf("%s identity: %s", table, kind)
			}
		case database.MySQL:
			if err := db.QueryRowContext(t.Context(), "SELECT extra FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name=? AND column_name='id' AND data_type='bigint' AND column_key='PRI'", table).Scan(&kind); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(kind, "auto_increment") {
				t.Fatalf("%s identity: %s", table, kind)
			}
		}
	}
}
