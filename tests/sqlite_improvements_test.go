package dbro_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ieshan/dbro"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

// newSQLiteFileManager creates a manager bound to a real file-backed sqlite
// database, so cross-connection and cross-process locking semantics apply.
func newSQLiteFileManager(t *testing.T, dbPath string) *dbro.ConnectionManager {
	t.Helper()
	m := dbro.NewConnectionManager()
	m.AddConnectionFunc(dbro.DbSqlite, func(dsn string) (*gorm.DB, error) {
		return gorm.Open(sqlite.Open(dsn), &gorm.Config{})
	})
	m.SetDsn("default", dbro.DbSqlite, dbPath)
	return m
}

func tableExists(t *testing.T, m *dbro.ConnectionManager, table string) bool {
	t.Helper()
	db, err := m.GetConnection("default")
	if err != nil {
		t.Fatalf("get connection: %v", err)
	}
	var name string
	db.Raw("SELECT name FROM sqlite_master WHERE type='table' AND name=?", table).Scan(&name)
	return name != ""
}

func migrationRowCount(t *testing.T, m *dbro.ConnectionManager) int {
	t.Helper()
	db, err := m.GetConnection("default")
	if err != nil {
		t.Fatalf("get connection: %v", err)
	}
	var count int
	if err := db.Raw("SELECT count(*) FROM dbro_migrations").Scan(&count).Error; err != nil {
		t.Fatalf("count migrations: %v", err)
	}
	return count
}

// Acceptance 1+2: a failing transactional SQLite migration leaves no schema
// objects and no tracking row, and re-running reports the original failure.
func TestSQLite_TxFailure_NoPartialState(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	m := newSQLiteFileManager(t, dbPath)
	ctx := context.Background()

	f := writeTempSQL(t, "2026-05-19-22-00-tx-fail.sql", `-- migrate:up transaction:true
CREATE TABLE t1 (id INT PRIMARY KEY);
CREATE TABEL t2 (id INT PRIMARY KEY);`)

	err := m.MigrateUp(ctx, "default", f)
	if err == nil {
		t.Fatal("expected error for invalid SQL")
	}
	var migErr *dbro.MigrationError
	if !errors.As(err, &migErr) {
		t.Fatalf("expected *dbro.MigrationError, got %T: %v", err, err)
	}
	if migErr.StatementIndex != 2 {
		t.Fatalf("expected statement index 2, got %d", migErr.StatementIndex)
	}
	if migErr.Partial {
		t.Fatal("transactional rollback must not report partial state")
	}
	if !migErr.Transactional {
		t.Fatal("expected Transactional=true")
	}

	if tableExists(t, m, "t1") {
		t.Fatal("t1 must not exist after transactional rollback")
	}
	if got := migrationRowCount(t, m); got != 0 {
		t.Fatalf("expected 0 tracking rows, got %d", got)
	}

	// Re-running must surface the original statement-2 error, not a
	// misleading duplicate-object error from a partial first attempt.
	err = m.MigrateUp(ctx, "default", f)
	if err == nil {
		t.Fatal("expected error on rerun")
	}
	if !errors.As(err, &migErr) || migErr.StatementIndex != 2 {
		t.Fatalf("rerun should report original statement-2 error, got: %v", err)
	}
	if strings.Contains(fmt.Sprintf("%v", err), "already exists") {
		t.Fatalf("misleading duplicate-object error on rerun: %v", err)
	}
}

// Acceptance 3: a successful transactional migration commits schema and
// tracking atomically.
func TestSQLite_TxSuccess_AtomicCommit(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	m := newSQLiteFileManager(t, dbPath)
	ctx := context.Background()

	f := writeTempSQL(t, "2026-05-19-22-00-tx-ok.sql", `-- migrate:up transaction:true
CREATE TABLE t1 (id INT PRIMARY KEY);
CREATE TABLE t2 (id INT PRIMARY KEY);
-- migrate:down transaction:true
DROP TABLE t2;
DROP TABLE t1;`)

	if err := m.MigrateUp(ctx, "default", f); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	if !tableExists(t, m, "t1") || !tableExists(t, m, "t2") {
		t.Fatal("expected both tables to exist")
	}
	if got := migrationRowCount(t, m); got != 1 {
		t.Fatalf("expected 1 tracking row, got %d", got)
	}

	// Down migration must be atomic too.
	if err := m.MigrateDown(ctx, "default", f); err != nil {
		t.Fatalf("migrate down: %v", err)
	}
	if tableExists(t, m, "t1") || tableExists(t, m, "t2") {
		t.Fatal("expected both tables dropped")
	}
	if got := migrationRowCount(t, m); got != 0 {
		t.Fatalf("expected 0 tracking rows after down, got %d", got)
	}
}

// Non-transactional failure must be reported as partial.
func TestSQLite_NonTxFailure_ReportsPartial(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	m := newSQLiteFileManager(t, dbPath)
	ctx := context.Background()

	f := writeTempSQL(t, "2026-05-19-22-00-nontx.sql", `-- migrate:up
CREATE TABLE t1 (id INT PRIMARY KEY);
CREATE TABEL t2 (id INT PRIMARY KEY);`)

	err := m.MigrateUp(ctx, "default", f)
	if err == nil {
		t.Fatal("expected error")
	}
	var migErr *dbro.MigrationError
	if !errors.As(err, &migErr) {
		t.Fatalf("expected *dbro.MigrationError, got %T: %v", err, err)
	}
	if !migErr.Partial {
		t.Fatal("non-transactional failure after a committed statement must report Partial=true")
	}
	if migErr.Transactional {
		t.Fatal("expected Transactional=false")
	}
}

// Acceptance 4: concurrent migration runners cannot apply the same migration twice.
func TestSQLite_ConcurrentRunners_NoDoubleApply(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	m1 := newSQLiteFileManager(t, dbPath)
	m2 := newSQLiteFileManager(t, dbPath)
	m2.SetLockTimeout(10 * time.Second)
	m1.SetLockTimeout(10 * time.Second)
	ctx := context.Background()

	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "2026-05-19-22-00-a.sql"), `-- migrate:up transaction:true
CREATE TABLE conc_a (id INT PRIMARY KEY);`)
	writeFile(t, filepath.Join(dir, "2026-05-19-22-01-b.sql"), `-- migrate:up transaction:true
CREATE TABLE conc_b (id INT PRIMARY KEY);`)
	writeFile(t, filepath.Join(dir, "2026-05-19-22-02-c.sql"), `-- migrate:up transaction:true
CREATE TABLE conc_c (id INT PRIMARY KEY);`)

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i, mm := range []*dbro.ConnectionManager{m1, m2} {
		wg.Add(1)
		go func(idx int, mgr *dbro.ConnectionManager) {
			defer wg.Done()
			errs[idx] = mgr.MigrateDir(ctx, "default", dir, "")
		}(i, mm)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("runner %d failed: %v", i, err)
		}
	}
	if got := migrationRowCount(t, m1); got != 3 {
		t.Fatalf("expected exactly 3 tracking rows (no double apply), got %d", got)
	}
}

// MaxOpenConns(1) must not deadlock: the migration uses only the pinned conn.
func TestSQLite_MaxOpenConns1_NoDeadlock(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	m := dbro.NewConnectionManager()
	m.AddConnectionFunc(dbro.DbSqlite, func(dsn string) (*gorm.DB, error) {
		db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{})
		if err != nil {
			return nil, err
		}
		sqlDB, err := db.DB()
		if err != nil {
			return nil, err
		}
		sqlDB.SetMaxOpenConns(1)
		return db, nil
	})
	m.SetDsn("default", dbro.DbSqlite, dbPath)
	ctx := context.Background()

	f := writeTempSQL(t, "2026-05-19-22-00-tx.sql", `-- migrate:up transaction:true
CREATE TABLE t1 (id INT PRIMARY KEY);`)

	done := make(chan error, 1)
	go func() {
		done <- m.MigrateUp(ctx, "default", f)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("migrate up: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("migration deadlocked with MaxOpenConns(1)")
	}
	if !tableExists(t, m, "t1") {
		t.Fatal("expected t1 to exist")
	}
}

// Empty up-blocks must still be recorded so they are not re-evaluated forever.
func TestSQLite_EmptyUpBlock_Recorded(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	m := newSQLiteFileManager(t, dbPath)
	ctx := context.Background()

	f := writeTempSQL(t, "2026-05-19-22-00-empty.sql", `-- migrate:up
-- migrate:down
DROP TABLE nothing;`)
	if err := m.MigrateUp(ctx, "default", f); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	if got := migrationRowCount(t, m); got != 1 {
		t.Fatalf("expected empty up migration to be recorded, got %d rows", got)
	}
}

// Strict mode rejects malformed filenames and duplicate versions.
func TestMigrateDir_StrictValidation(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")

	t.Run("malformed filename rejected in strict mode", func(t *testing.T) {
		m := newSQLiteFileManager(t, dbPath+"1")
		m.SetStrictValidation(true)
		dir := t.TempDir()
		writeFile(t, filepath.Join(dir, "oops-no-timestamp.sql"), `-- migrate:up
CREATE TABLE x (id INT);`)
		if err := m.MigrateDir(context.Background(), "default", dir, ""); err == nil {
			t.Fatal("expected strict-mode error for malformed filename")
		}
	})

	t.Run("malformed filename skipped in non-strict mode", func(t *testing.T) {
		m := newSQLiteFileManager(t, dbPath+"2")
		dir := t.TempDir()
		writeFile(t, filepath.Join(dir, "oops-no-timestamp.sql"), `-- migrate:up
CREATE TABLE x (id INT);`)
		if err := m.MigrateDir(context.Background(), "default", dir, ""); err != nil {
			t.Fatalf("non-strict mode should skip malformed files, got: %v", err)
		}
	})

	t.Run("duplicate versions rejected in strict mode", func(t *testing.T) {
		m := newSQLiteFileManager(t, dbPath+"3")
		m.SetStrictValidation(true)
		dir := t.TempDir()
		writeFile(t, filepath.Join(dir, "2026-05-19-22-00-first.sql"), `-- migrate:up
CREATE TABLE x (id INT);`)
		writeFile(t, filepath.Join(dir, "2026-05-19-22-00-second.sql"), `-- migrate:up
CREATE TABLE y (id INT);`)
		err := m.MigrateDir(context.Background(), "default", dir, "")
		if err == nil {
			t.Fatal("expected strict-mode error for duplicate versions")
		}
		if got := migrationRowCount(t, m); got != 0 {
			t.Fatalf("duplicate detection must happen before any migration runs, got %d rows", got)
		}
	})
}

// Checksum validation: editing an already-applied file is detected.
func TestChecksumMismatch_Detected(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	m := newSQLiteFileManager(t, dbPath)
	ctx := context.Background()
	dir := t.TempDir()
	path := writeFileAndGetPath(t, dir, "2026-05-19-22-00-a.sql", `-- migrate:up
CREATE TABLE a (id INT PRIMARY KEY);`)

	if err := m.MigrateUp(ctx, "default", path); err != nil {
		t.Fatalf("migrate up: %v", err)
	}

	// Edit the file after it was applied.
	writeFile(t, path, `-- migrate:up
CREATE TABLE a (id INT PRIMARY KEY, extra INT);`)

	err := m.MigrateUp(ctx, "default", path)
	if err == nil {
		t.Fatal("expected checksum mismatch error")
	}
	if got := fmt.Sprintf("%v", err); !strings.Contains(got, "checksum") {
		t.Fatalf("error should mention checksum drift: %v", err)
	}
}

// Changing the DSN must invalidate the cached connection.
func TestSetDsn_InvalidatesCachedConnection(t *testing.T) {
	dir := t.TempDir()
	db1 := filepath.Join(dir, "one.db")
	db2 := filepath.Join(dir, "two.db")

	m := dbro.NewConnectionManager()
	m.AddConnectionFunc(dbro.DbSqlite, func(dsn string) (*gorm.DB, error) {
		return gorm.Open(sqlite.Open(dsn), &gorm.Config{})
	})
	ctx := context.Background()
	m.SetDsn("default", dbro.DbSqlite, db1)

	f := writeTempSQL(t, "2026-05-19-22-00-a.sql", `-- migrate:up transaction:true
CREATE TABLE only_in_db1 (id INT PRIMARY KEY);`)
	if err := m.MigrateUp(ctx, "default", f); err != nil {
		t.Fatalf("migrate db1: %v", err)
	}
	if !tableExists(t, m, "only_in_db1") {
		t.Fatal("expected table in db1")
	}

	// Rebind the same logical name to a different database file.
	m.SetDsn("default", dbro.DbSqlite, db2)
	if tableExists(t, m, "only_in_db1") {
		t.Fatal("stale connection reused: table from db1 visible in db2")
	}
}

// MigrateDirOnce must run for both databases when a connection name is rebound.
func TestMigrateDirOnce_TwoDifferentDSNs(t *testing.T) {
	dir := t.TempDir()
	db1 := filepath.Join(dir, "one.db")
	db2 := filepath.Join(dir, "two.db")

	m := dbro.NewConnectionManager()
	m.AddConnectionFunc(dbro.DbSqlite, func(dsn string) (*gorm.DB, error) {
		return gorm.Open(sqlite.Open(dsn), &gorm.Config{})
	})
	ctx := context.Background()

	migDir := t.TempDir()
	writeFile(t, filepath.Join(migDir, "2026-05-19-22-00-a.sql"), `-- migrate:up transaction:true
CREATE TABLE shared_table (id INT PRIMARY KEY);`)

	m.SetDsn("default", dbro.DbSqlite, db1)
	if err := m.MigrateDirOnce(ctx, "default", migDir, ""); err != nil {
		t.Fatalf("first migrate dir once: %v", err)
	}
	if !tableExists(t, m, "shared_table") {
		t.Fatal("expected table in db1")
	}

	m.SetDsn("default", dbro.DbSqlite, db2)
	if err := m.MigrateDirOnce(ctx, "default", migDir, ""); err != nil {
		t.Fatalf("second migrate dir once: %v", err)
	}
	if !tableExists(t, m, "shared_table") {
		t.Fatal("MigrateDirOnce skipped the second database; Once key must include database identity")
	}
}

// Safe-default mode: an omitted transaction directive is transactional on sqlite.
func TestSafeDefault_OmittedDirective_IsTransactional(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	m := newSQLiteFileManager(t, dbPath)
	m.SetDefaultTransactionForTransactionalDDL(true)
	ctx := context.Background()

	f := writeTempSQL(t, "2026-05-19-22-00-a.sql", `-- migrate:up
CREATE TABLE t1 (id INT PRIMARY KEY);
CREATE TABEL t2 (id INT PRIMARY KEY);`)

	err := m.MigrateUp(ctx, "default", f)
	if err == nil {
		t.Fatal("expected error")
	}
	if tableExists(t, m, "t1") {
		t.Fatal("t1 must be rolled back in safe-default mode")
	}
	if got := migrationRowCount(t, m); got != 0 {
		t.Fatalf("expected 0 tracking rows, got %d", got)
	}

	// Explicit transaction:false must still win over the safe default.
	f2 := writeTempSQL(t, "2026-05-19-22-01-b.sql", `-- migrate:up transaction:false
CREATE TABLE explicit_nontx (id INT PRIMARY KEY);`)
	if err := m.MigrateUp(ctx, "default", f2); err != nil {
		t.Fatalf("explicit transaction:false migration failed: %v", err)
	}
	if !tableExists(t, m, "explicit_nontx") {
		t.Fatal("expected explicit_nontx to exist")
	}
}

// Lease recovery: an expired or legacy (NULL expiry) lock row must not cause
// permanent lockout.
func TestLeaseLock_ExpiredLeaseRecovered(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	m := newSQLiteFileManager(t, dbPath)
	m.SetLockTimeout(2 * time.Second)
	ctx := context.Background()

	db, _ := m.GetConnection("default")
	db.Exec("CREATE TABLE IF NOT EXISTS dbro_migration_lock (id INTEGER PRIMARY KEY, owner TEXT NOT NULL DEFAULT '', acquired_at DATETIME, expires_at DATETIME)")

	// Case 1: legacy pre-lease row with NULL expiry (crashed old dbro version).
	db.Exec("INSERT INTO dbro_migration_lock (id) VALUES (1)")
	f := writeTempSQL(t, "2026-05-19-22-00-a.sql", `-- migrate:up
CREATE TABLE recovered (id INT PRIMARY KEY);`)
	if err := m.MigrateUp(ctx, "default", f); err != nil {
		t.Fatalf("legacy stale lock row should be recovered, got: %v", err)
	}

	// Case 2: expired lease from a crashed new-version process.
	db.Exec("INSERT INTO dbro_migration_lock (id, owner, acquired_at, expires_at) VALUES (1, 'dead-process', datetime('now', '-1 hour'), datetime('now', '-30 minutes'))")
	f2 := writeTempSQL(t, "2026-05-19-22-01-b.sql", `-- migrate:up
CREATE TABLE recovered2 (id INT PRIMARY KEY);`)
	if err := m.MigrateUp(ctx, "default", f2); err != nil {
		t.Fatalf("expired lease should be recovered, got: %v", err)
	}
}

// Crash test: a hard-killed process holding the write lock must not leave
// permanent lockout or partial state. Uses a real subprocess because only a
// real process death exercises SQLite's lock release.
func TestSQLite_CrashReleasesLockAndRollsBack(t *testing.T) {
	if os.Getenv("DBRO_CRASH_HELPER") == "1" {
		// Child process: open the db, BEGIN IMMEDIATE, create a table, then
		// signal readiness and wait to be killed without committing.
		dbPath := os.Getenv("DBRO_CRASH_DB")
		db, err := sql.Open("sqlite3", dbPath)
		if err != nil {
			os.Exit(2)
		}
		conn, err := db.Conn(context.Background())
		if err != nil {
			os.Exit(2)
		}
		if _, err := conn.ExecContext(context.Background(), "BEGIN IMMEDIATE"); err != nil {
			os.Exit(2)
		}
		if _, err := conn.ExecContext(context.Background(), "CREATE TABLE crashed_partial (id INT)"); err != nil {
			os.Exit(2)
		}
		fmt.Println("ready")
		select {}
	}

	dbPath := filepath.Join(t.TempDir(), "test.db")
	// Create the file first so the child opens an existing db.
	if err := os.WriteFile(dbPath, nil, 0644); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(os.Args[0], "-test.run", "TestSQLite_CrashReleasesLockAndRollsBack")
	cmd.Env = append(os.Environ(), "DBRO_CRASH_HELPER=1", "DBRO_CRASH_DB="+dbPath)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	if _, err := stdout.Read(buf); err != nil || string(buf) != "ready" {
		t.Fatalf("helper did not become ready: err=%v", err)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()

	// After the kill, migrations must proceed: the write lock is released and
	// the killed process's uncommitted CREATE TABLE is rolled back.
	m := newSQLiteFileManager(t, dbPath)
	m.SetLockTimeout(5 * time.Second)
	ctx := context.Background()
	f := writeTempSQL(t, "2026-05-19-22-00-a.sql", `-- migrate:up transaction:true
CREATE TABLE post_crash (id INT PRIMARY KEY);`)
	if err := m.MigrateUp(ctx, "default", f); err != nil {
		t.Fatalf("migration after crash should succeed, got: %v", err)
	}
	if tableExists(t, m, "crashed_partial") {
		t.Fatal("killed process's uncommitted table must have been rolled back")
	}
	if !tableExists(t, m, "post_crash") {
		t.Fatal("expected post_crash table")
	}
}

// Operational APIs.
func TestPlannedMigrationsAndStatus(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	m := newSQLiteFileManager(t, dbPath)
	ctx := context.Background()
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "2026-05-19-22-00-a.sql"), `-- migrate:up transaction:true
CREATE TABLE a (id INT PRIMARY KEY);`)
	writeFile(t, filepath.Join(dir, "2026-05-19-22-01-b.sql"), `-- migrate:up transaction:true
CREATE TABLE b (id INT PRIMARY KEY);`)

	planned, err := m.PlannedMigrations(ctx, "default", dir)
	if err != nil {
		t.Fatalf("planned migrations: %v", err)
	}
	if len(planned) != 2 {
		t.Fatalf("expected 2 pending, got %d", len(planned))
	}

	if err := m.MigrateDir(ctx, "default", dir, "2026-05-19-22-00"); err != nil {
		t.Fatalf("migrate to target: %v", err)
	}

	status, err := m.MigrationStatus(ctx, "default", dir)
	if err != nil {
		t.Fatalf("migration status: %v", err)
	}
	if len(status.Applied) != 1 {
		t.Fatalf("expected 1 applied, got %d", len(status.Applied))
	}
	if len(status.Pending) != 1 {
		t.Fatalf("expected 1 pending, got %d", len(status.Pending))
	}
	if len(status.MissingFiles) != 0 {
		t.Fatalf("expected no missing files, got %v", status.MissingFiles)
	}
	if len(status.ChecksumMismatches) != 0 {
		t.Fatalf("expected no checksum mismatches, got %v", status.ChecksumMismatches)
	}
}

// Strict mode requires explicit transaction:false for PRAGMA foreign_keys remakes.
func TestStrictMode_PragmaForeignKeysRequiresOptOut(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	m := newSQLiteFileManager(t, dbPath)
	m.SetStrictValidation(true)
	m.SetDefaultTransactionForTransactionalDDL(true)
	ctx := context.Background()

	bad := writeTempSQL(t, "2026-05-19-22-00-pragma.sql", `-- migrate:up
PRAGMA foreign_keys = OFF;
CREATE TABLE x (id INT);`)
	err := m.MigrateUp(ctx, "default", bad)
	if err == nil {
		t.Fatal("expected strict-mode error for pragma foreign_keys without transaction:false")
	}

	good := writeTempSQL(t, "2026-05-19-22-01-pragma-ok.sql", `-- migrate:up transaction:false
PRAGMA foreign_keys = OFF;
CREATE TABLE y (id INT);`)
	if err := m.MigrateUp(ctx, "default", good); err != nil {
		t.Fatalf("explicit transaction:false pragma migration should pass strict mode: %v", err)
	}
}
