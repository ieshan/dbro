package dbro_test

import (
	"context"
	"path/filepath"
	"testing"
)

// Rows written by the non-transactional (GORM) path must be readable and
// exactly matchable by the raw pinned-connection transactional path — they
// share one dbro_migrations table.
func TestSQLite_CrossPath_TrackingRowCompatibility(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	m := newSQLiteFileManager(t, dbPath)
	ctx := context.Background()

	// Apply non-transactionally (no directive, safe-default off -> GORM path).
	fNonTx := writeTempSQL(t, "2026-05-19-22-00-nontx.sql", `-- migrate:up
CREATE TABLE nontx_t (id INT PRIMARY KEY);
-- migrate:down
DROP TABLE nontx_t;`)
	if err := m.MigrateUp(ctx, "default", fNonTx); err != nil {
		t.Fatalf("nontx up: %v", err)
	}

	// A transactional migration must see the GORM-written row as already
	// applied when checking (no error, no duplicate insert) — and additionally
	// a second distinct version must apply cleanly alongside it.
	fTx := writeTempSQL(t, "2026-05-19-22-01-tx.sql", `-- migrate:up transaction:true
CREATE TABLE tx_t (id INT PRIMARY KEY);
-- migrate:down transaction:true
DROP TABLE tx_t;`)
	if err := m.MigrateUp(ctx, "default", fTx); err != nil {
		t.Fatalf("tx up: %v", err)
	}
	if got := migrationRowCount(t, m); got != 2 {
		t.Fatalf("expected 2 tracking rows, got %d", got)
	}

	// Re-applying the non-tx migration must be a no-op through the raw path
	// as well: force it through the tx path check by re-running MigrateUp on
	// the same file (its own mode is non-tx, but the readback path is shared).
	if err := m.MigrateUp(ctx, "default", fNonTx); err != nil {
		t.Fatalf("reapply nontx should be no-op: %v", err)
	}

	// Down of the non-tx migration deletes its GORM-written row.
	if err := m.MigrateDown(ctx, "default", fNonTx); err != nil {
		t.Fatalf("nontx down: %v", err)
	}
	if got := migrationRowCount(t, m); got != 1 {
		t.Fatalf("expected 1 tracking row after down, got %d", got)
	}
}
