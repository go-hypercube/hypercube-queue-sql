package sqlqueue

import (
	"errors"
	"testing"

	"github.com/go-hypercube/go-hypercube/database"
)

// TestSharedDatabaseRequired checks the common SQL configuration failure identity.
func TestSharedDatabaseRequired(t *testing.T) {
	value, err := New(nil, database.SQLite)
	if value != nil || !errors.Is(err, database.ErrDatabaseRequired) {
		t.Fatalf("expected nil value and shared database error, got %v, %v", value, err)
	}
}
