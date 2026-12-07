package dbro

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"gorm.io/gorm"
)

// statementFailure carries the 1-based index of a failed migration statement.
type statementFailure struct {
	index int
	err   error
}

func (e *statementFailure) Error() string { return e.err.Error() }
func (e *statementFailure) Unwrap() error { return e.err }

// execStatements runs statements on the given handle in order. A failure is
// returned as *statementFailure carrying the 1-based statement index.
func execStatements(ctx context.Context, db *gorm.DB, statements []string) error {
	for i, stmt := range statements {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		if err := db.WithContext(ctx).Exec(stmt).Error; err != nil {
			return &statementFailure{index: i + 1, err: fmt.Errorf("statement %d: %w\nStatement: %s", i+1, err, stmt)}
		}
	}
	return nil
}

// resolveTransactionMode decides whether a migration runs in a transaction.
// Explicit directives always win; MySQL DDL auto-commits so transactions are
// never used there. Unspecified directives fall back to the manager-level
// safe-default option for engines with transactional DDL.
func (m *ConnectionManager) resolveTransactionMode(parsed *ParsedMigration, driver string) bool {
	switch parsed.TransactionMode {
	case TransactionEnabled:
		return driver != DbMySQL
	case TransactionDisabled:
		return false
	default:
		if driver == DbMySQL {
			return false
		}
		return m.defaultTxForTransactionalDDL.Load()
	}
}

func checksumBytes(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

// withLock acquires a database-level lock for the named connection, runs fn,
// and releases the lock. If locking is disabled, fn runs directly.
//
// SQLite is deliberately excluded here: file-backed SQLite migrations use the
// migration transaction itself (BEGIN IMMEDIATE on a pinned connection) for
// transactional files, and a per-file lease lock for non-transactional files.
// If both fn and unlock return errors, they are joined via errors.Join so
// neither is silently lost.
func (m *ConnectionManager) withLock(ctx context.Context, name string, fn func() error) (fnErr error) {
	if !m.lockEnabled.Load() {
		return fn()
	}
	driver, err := m.driverNameFor(name)
	if err != nil {
		return err
	}
	if driver == DbSqlite {
		return fn()
	}
	lock, err := m.newLock(ctx, name)
	if err != nil {
		return fmt.Errorf("create migration lock: %w", err)
	}
	start := time.Now()
	if err := lock.Lock(ctx); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	m.log().Debug("migration lock acquired", "name", name, "wait", time.Since(start))

	defer func() {
		unlockErr := lock.Unlock(context.WithoutCancel(ctx))
		fnErr = errors.Join(fnErr, unlockErr)
	}()

	fnErr = fn()
	return
}

// withLeaseLock serializes fn with the crash-recoverable lease lock. Used for
// non-transactional SQLite migrations, which cannot use the migration
// transaction itself as the lock.
func (m *ConnectionManager) withLeaseLock(ctx context.Context, name string, fn func() error) (fnErr error) {
	if !m.lockEnabled.Load() {
		return fn()
	}
	lock, err := m.newLock(ctx, name)
	if err != nil {
		return fmt.Errorf("create migration lock: %w", err)
	}
	start := time.Now()
	if err := lock.Lock(ctx); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	m.log().Debug("migration lease lock acquired", "name", name, "wait", time.Since(start))

	defer func() {
		unlockErr := lock.Unlock(context.WithoutCancel(ctx))
		fnErr = errors.Join(fnErr, unlockErr)
	}()

	fnErr = fn()
	return
}

// migrateFileInput carries everything needed to apply or revert one file.
type migrateFileInput struct {
	version    time.Time
	checksum   string
	statements []string
	direction  string
	content    string
}

// MigrateUp applies the up block of a single migration file and records it.
// This method acquires a database-level lock where the dialect requires one.
func (m *ConnectionManager) MigrateUp(ctx context.Context, name, filePath string) error {
	return m.withLock(ctx, name, func() error {
		return m.migrateUpLocked(ctx, name, filePath)
	})
}

// prepareMigration reads and parses a migration file and extracts the inputs
// shared by the up and down paths.
func prepareMigration(filePath string, direction string) (*ParsedMigration, migrateFileInput, error) {
	content, err := os.ReadFile(filePath) // #nosec G304 -- filePath is a user-provided migration path, file read is intended behavior
	if err != nil {
		return nil, migrateFileInput{}, fmt.Errorf("read migration file %s: %w", filePath, err)
	}
	parsed, err := ParseMigration(string(content))
	if err != nil {
		return nil, migrateFileInput{}, fmt.Errorf("parse migration %s: %w", filePath, err)
	}
	version, _, err := parseMigrationFileName(filepath.Base(filePath))
	if err != nil {
		return nil, migrateFileInput{}, fmt.Errorf("extract version from %s: %w", filePath, err)
	}
	statements := parsed.UpStatements
	if direction == "down" {
		statements = parsed.DownStatements
	}
	return parsed, migrateFileInput{
		version:    version,
		checksum:   checksumBytes(content),
		statements: statements,
		direction:  direction,
		content:    string(content),
	}, nil
}

// validateChecksum compares a freshly computed file checksum against the
// stored checksum of an applied migration. Empty stored checksums (applied
// by older dbro versions) are unknown, not mismatched.
func validateChecksum(filePath string, rec MigrationRecord, checksum string) error {
	if rec.Checksum == "" {
		return nil
	}
	if rec.Checksum != checksum {
		return fmt.Errorf(
			"%w: migration %s was already applied but the file has changed since; "+
				"stored checksum %s, file checksum %s; restore the original file or reconcile manually",
			errChecksumMismatch, filePath, rec.Checksum, checksum)
	}
	return nil
}

// validateStrictPragma enforces the strict-mode rule that SQLite migrations
// touching PRAGMA foreign_keys must explicitly opt out of transactions with
// transaction:false. PRAGMA foreign_keys is a no-op inside a transaction, so
// accepting the default silently breaks the remake the author intended.
func (m *ConnectionManager) validateStrictPragma(driver string, parsed *ParsedMigration, input migrateFileInput) error {
	if !m.strictValidation.Load() || driver != DbSqlite {
		return nil
	}
	if parsed.TransactionMode == TransactionDisabled {
		return nil
	}
	if strings.Contains(strings.ToLower(input.content), "pragma foreign_keys") {
		return fmt.Errorf(
			"migration uses PRAGMA foreign_keys, which is ineffective inside a transaction; " +
				"add an explicit -- transaction:false directive (strict mode)")
	}
	return nil
}

// migrateUpLocked applies the up block without acquiring a database lock.
// The caller MUST hold the database lock (or have locking disabled).
// For SQLite the migration manages its own atomicity internally.
func (m *ConnectionManager) migrateUpLocked(ctx context.Context, name, filePath string) error {
	if err := m.ensureMigrationsTable(ctx, name); err != nil {
		return fmt.Errorf("ensure migrations table: %w", err)
	}

	parsed, input, err := prepareMigration(filePath, "up")
	if err != nil {
		return err
	}

	driver, err := m.driverNameFor(name)
	if err != nil {
		return err
	}
	if err := m.validateStrictPragma(driver, parsed, input); err != nil {
		return err
	}
	useTx := m.resolveTransactionMode(parsed, driver)
	if parsed.TransactionMode == TransactionEnabled && driver == DbMySQL {
		m.log().Warn("transaction:true ignored on mysql; DDL auto-commits", "file", filePath)
	}

	m.log().Debug("migrating up", "file", filePath, "statements", len(input.statements), "transactional", useTx)

	if driver == DbSqlite {
		if useTx {
			return m.migrateSqliteFileTx(ctx, name, filePath, input)
		}
		return m.withLeaseLock(ctx, name, func() error {
			return m.migrateUpNonTx(ctx, name, filePath, input)
		})
	}

	if useTx {
		return m.migrateUpGormTx(ctx, name, filePath, input)
	}
	return m.migrateUpNonTx(ctx, name, filePath, input)
}

// migrateUpGormTx applies and records a migration atomically inside one GORM
// transaction. Used for PostgreSQL and LibSQL, where DDL is transactional and
// the driver-pinned BEGIN IMMEDIATE design does not apply.
func (m *ConnectionManager) migrateUpGormTx(ctx context.Context, name, filePath string, input migrateFileInput) error {
	db, err := m.GetConnection(name)
	if err != nil {
		return err
	}

	txErr := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		applied, err := getAppliedMigrationsOn(ctx, tx)
		if err != nil {
			return fmt.Errorf("check applied migrations: %w", err)
		}
		for _, rec := range applied {
			if rec.ID.Equal(input.version) {
				if cerr := validateChecksum(filePath, rec, input.checksum); cerr != nil {
					return cerr
				}
				return errAlreadyApplied
			}
		}
		if err := execStatements(ctx, tx, input.statements); err != nil {
			return err
		}
		return recordMigrationOn(ctx, tx, input.version, input.checksum)
	})
	if errors.Is(txErr, errAlreadyApplied) {
		return nil
	}
	if errors.Is(txErr, errChecksumMismatch) {
		return txErr
	}
	if txErr != nil {
		return newMigrationError(filePath, input, txErr, true)
	}
	return nil
}

var errAlreadyApplied = errors.New("migration already applied")

// errChecksumMismatch marks drift detection so callers can surface it
// unwrapped: it is a configuration error, not a migration execution failure.
var errChecksumMismatch = errors.New("migration checksum mismatch")

// migrateUpNonTx applies a migration without a transaction and records it
// afterwards. Partial application is possible and is reported through
// MigrationError.Partial.
func (m *ConnectionManager) migrateUpNonTx(ctx context.Context, name, filePath string, input migrateFileInput) error {
	db, err := m.GetConnection(name)
	if err != nil {
		return err
	}

	applied, err := m.getAppliedMigrations(ctx, name)
	if err != nil {
		return fmt.Errorf("check applied migrations: %w", err)
	}
	for _, rec := range applied {
		if rec.ID.Equal(input.version) {
			if cerr := validateChecksum(filePath, rec, input.checksum); cerr != nil {
				return cerr
			}
			return nil
		}
	}

	if err := execStatements(ctx, db, input.statements); err != nil {
		return newMigrationError(filePath, input, err, false)
	}
	if err := recordMigrationOn(ctx, db, input.version, input.checksum); err != nil {
		// The statements committed but the tracking row did not: this is the
		// classic untracked-partial-state failure, and must be reported as such.
		return &MigrationError{
			FilePath:      filePath,
			Version:       input.version,
			Direction:     input.direction,
			Transactional: false,
			Partial:       len(input.statements) > 0,
			Err:           err,
		}
	}
	return nil
}

// newMigrationError assembles a MigrationError for a failed migration,
// unpacking statement indexes and deciding partial-application state.
// For non-transactional execution the database is partial exactly when a
// statement after the first one failed, because earlier statements may have
// committed. For transactional execution Partial is false here because the
// transaction rolls back; the sqlite pinned-connection path overrides this
// when the rollback itself fails.
func newMigrationError(filePath string, input migrateFileInput, err error, transactional bool) error {
	me := &MigrationError{
		FilePath:      filePath,
		Version:       input.version,
		Direction:     input.direction,
		Transactional: transactional,
		Err:           err,
	}
	var sf *statementFailure
	if errors.As(err, &sf) {
		me.StatementIndex = sf.index
	}
	me.Partial = !transactional && me.StatementIndex > 1
	return me
}

// migrateSqliteFileTx applies or reverts a migration on file-backed SQLite
// using one pinned connection and BEGIN IMMEDIATE. The transaction serves
// both purposes the design requires: cross-process mutual exclusion through
// SQLite's single-writer semantics, and atomic execution of statements
// together with the tracking-row write. A process crash closes the
// connection; SQLite releases the write lock and rolls back automatically, so
// no sentinel row can be stranded.
func (m *ConnectionManager) migrateSqliteFileTx(ctx context.Context, name, filePath string, input migrateFileInput) (retErr error) {
	db, err := m.GetConnection(name)
	if err != nil {
		return err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return fmt.Errorf("get underlying *sql.DB: %w", err)
	}

	m.mu.RLock()
	lockTimeout := m.lockTimeout
	m.mu.RUnlock()

	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("pin sqlite connection: %w", err)
	}
	defer func() { _ = conn.Close() }()

	// Acquire the write lock with retry: BEGIN IMMEDIATE fails with
	// SQLITE_BUSY when another process holds the write lock. Everything for
	// this migration — the applied re-check, the statements, and the
	// tracking-row write — runs on this same connection, so the pool size
	// (including MaxOpenConns(1)) cannot deadlock the migration.
	start := time.Now()
	for {
		_, err = conn.ExecContext(ctx, "BEGIN IMMEDIATE")
		if err == nil {
			break
		}
		if !isContentionErr(err) {
			return fmt.Errorf("begin sqlite migration transaction: %w", err)
		}
		if time.Since(start) > lockTimeout {
			return fmt.Errorf("begin immediate: %w", ErrLockTimeout)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	m.log().Debug("sqlite write lock acquired", "file", filePath, "wait", time.Since(start))

	committed := false
	var rollbackErr error
	defer func() {
		if committed {
			return
		}
		if _, rbErr := conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK"); rbErr != nil {
			rollbackErr = rbErr
		}
		if rollbackErr != nil && retErr != nil {
			// The plan's invariant: never claim Partial=false when rollback
			// itself failed — the transaction state is uncertain.
			var me *MigrationError
			if errors.As(retErr, &me) {
				me.Partial = true
				me.Err = errors.Join(me.Err, fmt.Errorf("rollback: %w", rollbackErr))
			} else {
				retErr = errors.Join(retErr, fmt.Errorf("rollback: %w", rollbackErr))
			}
		}
	}()

	// The applied check MUST happen inside the write-lock transaction:
	// reading it before BEGIN IMMEDIATE would let two processes both observe
	// the same pre-migration state.
	applied, err := readAppliedRecords(ctx, conn)
	if err != nil {
		return fmt.Errorf("check applied migrations: %w", err)
	}
	storedChecksum, alreadyApplied := lookupApplied(applied, input.version)

	switch input.direction {
	case "up":
		if alreadyApplied {
			// Checksum validation still applies to already-recorded files.
			if cerr := validateChecksum(filePath, MigrationRecord{Checksum: storedChecksum}, input.checksum); cerr != nil {
				return cerr
			}
			return nil
		}
		if err := execStatementsRaw(ctx, conn, input.statements); err != nil {
			return newMigrationError(filePath, input, err, true)
		}
		if _, err := conn.ExecContext(ctx,
			"INSERT INTO dbro_migrations (id, applied_at, checksum) VALUES (?, ?, ?)",
			input.version, time.Now().UTC(), input.checksum); err != nil {
			return &MigrationError{
				FilePath:      filePath,
				Version:       input.version,
				Direction:     input.direction,
				Transactional: true,
				Partial:       false,
				Err:           fmt.Errorf("record migration: %w", err),
			}
		}
	case "down":
		if !alreadyApplied {
			return fmt.Errorf("migration %s was not applied, cannot revert", filePath)
		}
		if err := execStatementsRaw(ctx, conn, input.statements); err != nil {
			return newMigrationError(filePath, input, err, true)
		}
		if _, err := conn.ExecContext(ctx, "DELETE FROM dbro_migrations WHERE id = ?", input.version); err != nil {
			return &MigrationError{
				FilePath:      filePath,
				Version:       input.version,
				Direction:     input.direction,
				Transactional: true,
				Partial:       false,
				Err:           fmt.Errorf("remove migration record: %w", err),
			}
		}
	}

	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		// A failed commit leaves the transaction state uncertain; do not
		// claim the migration rolled back cleanly.
		return &MigrationError{
			FilePath:      filePath,
			Version:       input.version,
			Direction:     input.direction,
			Transactional: true,
			Partial:       true,
			Err:           fmt.Errorf("commit sqlite migration: %w", err),
		}
	}
	committed = true
	return nil
}

// readAppliedRecords reads applied migration ids and checksums from a pinned
// connection, keyed by id.
func readAppliedRecords(ctx context.Context, conn *sql.Conn) (map[time.Time]string, error) {
	rows, err := conn.QueryContext(ctx, "SELECT id, checksum FROM dbro_migrations ORDER BY id ASC")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make(map[time.Time]string)
	for rows.Next() {
		var id time.Time
		var checksum string
		if err := rows.Scan(&id, &checksum); err != nil {
			return nil, err
		}
		out[id] = checksum
	}
	return out, rows.Err()
}

// lookupApplied finds a version in the applied map using instant equality,
// since map keys with different monotonic/location metadata would not match
// a direct lookup.
func lookupApplied(applied map[time.Time]string, version time.Time) (string, bool) {
	for id, checksum := range applied {
		if id.Equal(version) {
			return checksum, true
		}
	}
	return "", false
}

// execStatementsRaw executes statements on a pinned connection, returning
// *statementFailure with the 1-based index on error.
func execStatementsRaw(ctx context.Context, conn *sql.Conn, statements []string) error {
	for i, stmt := range statements {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return &statementFailure{index: i + 1, err: fmt.Errorf("statement %d: %w\nStatement: %s", i+1, err, stmt)}
		}
	}
	return nil
}

// MigrateDown reverts the down block of a single migration file and removes its record.
// This method acquires a database-level lock where the dialect requires one.
func (m *ConnectionManager) MigrateDown(ctx context.Context, name, filePath string) error {
	return m.withLock(ctx, name, func() error {
		return m.migrateDownLocked(ctx, name, filePath)
	})
}

// migrateDownLocked reverts the down block without acquiring a database lock.
// The caller MUST hold the database lock (or have locking disabled).
func (m *ConnectionManager) migrateDownLocked(ctx context.Context, name, filePath string) error {
	if err := m.ensureMigrationsTable(ctx, name); err != nil {
		return fmt.Errorf("ensure migrations table: %w", err)
	}

	parsed, input, err := prepareMigration(filePath, "down")
	if err != nil {
		return err
	}

	if len(input.statements) == 0 {
		return nil
	}

	driver, err := m.driverNameFor(name)
	if err != nil {
		return err
	}
	if err := m.validateStrictPragma(driver, parsed, input); err != nil {
		return err
	}
	useTx := m.resolveTransactionMode(parsed, driver)

	m.log().Debug("migrating down", "file", filePath, "statements", len(input.statements), "transactional", useTx)

	if driver == DbSqlite {
		if useTx {
			return m.migrateSqliteFileTx(ctx, name, filePath, input)
		}
		return m.withLeaseLock(ctx, name, func() error {
			return m.migrateDownNonTx(ctx, name, filePath, input)
		})
	}

	if useTx {
		return m.migrateDownGormTx(ctx, name, filePath, input)
	}
	return m.migrateDownNonTx(ctx, name, filePath, input)
}

// migrateDownGormTx reverts a migration and removes its tracking row
// atomically inside one GORM transaction.
func (m *ConnectionManager) migrateDownGormTx(ctx context.Context, name, filePath string, input migrateFileInput) error {
	db, err := m.GetConnection(name)
	if err != nil {
		return err
	}

	txErr := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		applied, err := getAppliedMigrationsOn(ctx, tx)
		if err != nil {
			return fmt.Errorf("check applied migrations: %w", err)
		}
		found := false
		for _, rec := range applied {
			if rec.ID.Equal(input.version) {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("migration %s was not applied, cannot revert", filePath)
		}
		if err := execStatements(ctx, tx, input.statements); err != nil {
			return err
		}
		return removeMigrationOn(ctx, tx, input.version)
	})
	if txErr != nil {
		return newMigrationError(filePath, input, txErr, true)
	}
	return nil
}

// migrateDownNonTx reverts a migration without a transaction.
func (m *ConnectionManager) migrateDownNonTx(ctx context.Context, name, filePath string, input migrateFileInput) error {
	db, err := m.GetConnection(name)
	if err != nil {
		return err
	}

	applied, err := m.getAppliedMigrations(ctx, name)
	if err != nil {
		return fmt.Errorf("check applied migrations: %w", err)
	}
	found := false
	for _, rec := range applied {
		if rec.ID.Equal(input.version) {
			found = true
			break
		}
	}
	if !found {
		return fmt.Errorf("migration %s was not applied, cannot revert", filePath)
	}

	if err := execStatements(ctx, db, input.statements); err != nil {
		return newMigrationError(filePath, input, err, false)
	}
	if err := removeMigrationOn(ctx, db, input.version); err != nil {
		return &MigrationError{
			FilePath:      filePath,
			Version:       input.version,
			Direction:     input.direction,
			Transactional: false,
			Partial:       true,
			Err:           err,
		}
	}
	return nil
}

// dsnIdentity resolves the database identity for dedup keys: a different
// database behind the same logical connection name must never have its
// migrations suppressed by an in-memory optimization.
func (m *ConnectionManager) dsnIdentity(name string) string {
	cfg, ok := m.dsnFor(name)
	if !ok {
		return name + ":<unconfigured>"
	}
	return name + "@" + cfg.DriverName + ":" + cfg.Dsn
}

// MigrateUpOnce runs MigrateUp only once per file path in this process lifetime.
func (m *ConnectionManager) MigrateUpOnce(ctx context.Context, name, filePath string) error {
	key := strings.Join([]string{"up", m.dsnIdentity(name), filePath}, ":")
	m.migrationMu.RLock()
	_, exists := m.executedMigrations[key]
	m.migrationMu.RUnlock()
	if exists {
		return nil
	}

	m.migrationMu.Lock()
	defer m.migrationMu.Unlock()
	if _, exists = m.executedMigrations[key]; exists {
		return nil
	}
	if err := m.MigrateUp(ctx, name, filePath); err != nil {
		return err
	}
	m.executedMigrations[key] = struct{}{}
	return nil
}

// MigrateDownOnce runs MigrateDown only once per file path in this process lifetime.
func (m *ConnectionManager) MigrateDownOnce(ctx context.Context, name, filePath string) error {
	key := strings.Join([]string{"down", m.dsnIdentity(name), filePath}, ":")
	m.migrationMu.RLock()
	_, exists := m.executedMigrations[key]
	m.migrationMu.RUnlock()
	if exists {
		return nil
	}

	m.migrationMu.Lock()
	defer m.migrationMu.Unlock()
	if _, exists = m.executedMigrations[key]; exists {
		return nil
	}
	if err := m.MigrateDown(ctx, name, filePath); err != nil {
		return err
	}
	m.executedMigrations[key] = struct{}{}
	return nil
}

// migrationFileEntry is one parsed directory entry.
type migrationFileEntry struct {
	version time.Time
	path    string
}

// scanMigrationDir reads a migration directory and returns the valid
// migration files sorted by version. In strict mode, malformed .sql filenames
// and duplicate versions are errors; otherwise malformed files are skipped
// (with a warning log) and the first file wins on duplicates.
func (m *ConnectionManager) scanMigrationDir(dirPath string) ([]migrationFileEntry, error) {
	entries, err := os.ReadDir(dirPath)
	if err != nil {
		return nil, fmt.Errorf("read migration directory %s: %w", dirPath, err)
	}

	strict := m.strictValidation.Load()
	files := make([]migrationFileEntry, 0, len(entries))
	seen := make(map[time.Time]string)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		ver, _, err := parseMigrationFileName(entry.Name())
		if err != nil {
			if strict {
				return nil, fmt.Errorf("invalid migration filename %s: %w; rename it to yyyy-mm-dd-hh-mm-description.sql or remove it", entry.Name(), err)
			}
			m.log().Warn("ignoring malformed migration filename", "file", entry.Name())
			continue
		}
		if prev, dup := seen[ver]; dup {
			if strict {
				return nil, fmt.Errorf("duplicate migration version %s in %s and %s; exactly one file per version is allowed", versionString(ver), prev, entry.Name())
			}
			m.log().Warn("duplicate migration version; first file wins", "version", versionString(ver), "kept", prev, "ignored", entry.Name())
			continue
		}
		seen[ver] = entry.Name()
		files = append(files, migrationFileEntry{version: ver, path: filepath.Join(dirPath, entry.Name())})
	}

	sort.Slice(files, func(i, j int) bool {
		return files[i].version.Before(files[j].version)
	})
	return files, nil
}

// MigrateDir orchestrates migrations in a directory based on a target version.
// targetVersion follows the rules documented in the migration plan.
// This method acquires a database-level lock for the entire directory run
// where the dialect requires one.
func (m *ConnectionManager) MigrateDir(ctx context.Context, name, dirPath string, targetVersion string) error {
	return m.withLock(ctx, name, func() error {
		return m.migrateDirLocked(ctx, name, dirPath, targetVersion)
	})
}

// migrateDirLocked orchestrates directory migrations without acquiring a database lock.
// The caller MUST hold the database lock (or have locking disabled).
func (m *ConnectionManager) migrateDirLocked(ctx context.Context, name, dirPath string, targetVersion string) error {
	if err := m.ensureMigrationsTable(ctx, name); err != nil {
		return fmt.Errorf("ensure migrations table: %w", err)
	}

	files, err := m.scanMigrationDir(dirPath)
	if err != nil {
		return err
	}

	applied, err := m.getAppliedMigrations(ctx, name)
	if err != nil {
		return fmt.Errorf("get applied migrations: %w", err)
	}

	appliedSet := make(map[time.Time]bool)
	var maxApplied time.Time
	for _, rec := range applied {
		appliedSet[rec.ID] = true
		if rec.ID.After(maxApplied) {
			maxApplied = rec.ID
		}
	}

	switch targetVersion {
	case "":
		for _, f := range files {
			if !appliedSet[f.version] {
				if err := m.migrateUpLocked(ctx, name, f.path); err != nil {
					return fmt.Errorf("apply %s: %w", f.path, err)
				}
			}
		}

	case "zero":
		for i := len(files) - 1; i >= 0; i-- {
			if appliedSet[files[i].version] {
				if err := m.migrateDownLocked(ctx, name, files[i].path); err != nil {
					return fmt.Errorf("revert %s: %w", files[i].path, err)
				}
			}
		}

	default:
		targetVer, err := versionFromString(targetVersion)
		if err != nil {
			return fmt.Errorf("parse target version %q: %w", targetVersion, err)
		}

		if targetVer.After(maxApplied) || targetVer.Equal(maxApplied) {
			for _, f := range files {
				if !appliedSet[f.version] && (f.version.Before(targetVer) || f.version.Equal(targetVer)) {
					if err := m.migrateUpLocked(ctx, name, f.path); err != nil {
						return fmt.Errorf("apply %s: %w", f.path, err)
					}
				}
			}
		} else {
			for i := len(files) - 1; i >= 0; i-- {
				if appliedSet[files[i].version] && files[i].version.After(targetVer) {
					if err := m.migrateDownLocked(ctx, name, files[i].path); err != nil {
						return fmt.Errorf("revert %s: %w", files[i].path, err)
					}
				}
			}
		}
	}
	return nil
}

// MigrateDirOnce runs MigrateDir only once per (database, dirPath, targetVersion)
// in this process lifetime. The key includes the resolved DSN so rebinding the
// same logical connection name to a different database cannot suppress migrations.
func (m *ConnectionManager) MigrateDirOnce(ctx context.Context, name, dirPath string, targetVersion string) error {
	key := strings.Join([]string{"dir", m.dsnIdentity(name), dirPath, targetVersion}, ":")
	m.migrationMu.RLock()
	_, exists := m.executedMigrations[key]
	m.migrationMu.RUnlock()
	if exists {
		return nil
	}

	m.migrationMu.Lock()
	defer m.migrationMu.Unlock()
	if _, exists = m.executedMigrations[key]; exists {
		return nil
	}
	if err := m.MigrateDir(ctx, name, dirPath, targetVersion); err != nil {
		return err
	}
	m.executedMigrations[key] = struct{}{}
	return nil
}
