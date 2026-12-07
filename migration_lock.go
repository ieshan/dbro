package dbro

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
	"time"
)

// ErrLockTimeout is returned when a database migration lock cannot be acquired
// within the configured timeout. Callers can inspect it with errors.Is.
var ErrLockTimeout = errors.New("migration lock timeout")

// ErrLockNotHeld is returned when Unlock is called without a successful Lock.
var ErrLockNotHeld = errors.New("migration lock not held")

// migrationLock provides database-level mutual exclusion for migration runs.
// Implementations MUST ensure that Lock and Unlock use the same underlying
// database connection for session-scoped locks (PostgreSQL, MySQL).
// This interface is unexported — it is an internal implementation detail.
type migrationLock interface {
	Lock(ctx context.Context) error
	Unlock(ctx context.Context) error
}

// postgresLock implements migrationLock using PostgreSQL advisory locks.
// A dedicated *sql.Conn is pinned for the lock lifetime because advisory locks
// are session-scoped.
type postgresLock struct {
	sqlDB        *sql.DB
	conn         *sql.Conn
	lockID       int64
	pollInterval time.Duration
	timeout      time.Duration
}

func (l *postgresLock) Lock(ctx context.Context) error {
	conn, err := l.sqlDB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire postgres connection for lock: %w", err)
	}

	deadline := time.Now().Add(l.timeout)
	for {
		if ctx.Err() != nil {
			_ = conn.Close()
			return ctx.Err()
		}
		if time.Now().After(deadline) {
			_ = conn.Close()
			return fmt.Errorf("pg_try_advisory_lock: %w", ErrLockTimeout)
		}
		var locked bool
		err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", l.lockID).Scan(&locked)
		if err != nil {
			_ = conn.Close()
			return fmt.Errorf("pg_try_advisory_lock: %w", err)
		}
		if locked {
			l.conn = conn
			return nil
		}
		select {
		case <-ctx.Done():
			_ = conn.Close()
			return ctx.Err()
		case <-time.After(l.pollInterval):
		}
	}
}

func (l *postgresLock) Unlock(ctx context.Context) error {
	if l.conn == nil {
		return ErrLockNotHeld
	}
	_, err := l.conn.ExecContext(context.WithoutCancel(ctx), "SELECT pg_advisory_unlock($1)", l.lockID)
	closeErr := l.conn.Close()
	l.conn = nil
	if err != nil {
		err = fmt.Errorf("pg_advisory_unlock: %w", err)
	}
	return errors.Join(err, closeErr)
}

// mysqlLock implements migrationLock using MySQL GET_LOCK/RELEASE_LOCK.
// A dedicated *sql.Conn is pinned because named locks are session-scoped.
type mysqlLock struct {
	sqlDB      *sql.DB
	conn       *sql.Conn
	lockName   string
	timeoutSec int
}

func (l *mysqlLock) Lock(ctx context.Context) error {
	conn, err := l.sqlDB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire mysql connection for lock: %w", err)
	}

	var result sql.NullInt64
	err = conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, ?)", l.lockName, l.timeoutSec).Scan(&result)
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("GET_LOCK: %w", err)
	}
	if !result.Valid || result.Int64 != 1 {
		_ = conn.Close()
		return fmt.Errorf("GET_LOCK: %w", ErrLockTimeout)
	}
	l.conn = conn
	return nil
}

func (l *mysqlLock) Unlock(ctx context.Context) error {
	if l.conn == nil {
		return ErrLockNotHeld
	}
	_, err := l.conn.ExecContext(context.WithoutCancel(ctx), "SELECT RELEASE_LOCK(?)", l.lockName)
	closeErr := l.conn.Close()
	l.conn = nil
	if err != nil {
		err = fmt.Errorf("RELEASE_LOCK: %w", err)
	}
	return errors.Join(err, closeErr)
}

// leaseLock implements migrationLock using a crash-recoverable sentinel row.
// Unlike the historical plain sentinel row, each acquisition is owned by a
// unique token and carries an expiry. The holder refreshes the expiry while
// alive; if the holder is hard-killed, the lease expires and another process
// can take over instead of being locked out forever.
//
// It is used for migrations that cannot execute inside a transaction on
// SQLite (PRAGMA foreign_keys remakes) and for LibSQL, where file-local
// single-writer semantics do not apply to remote connections.
type leaseLock struct {
	db            *sql.DB
	owner         string
	leaseDuration time.Duration
	timeout       time.Duration
	pollInterval  time.Duration
	stopRefresh   chan struct{}
	refreshDone   chan struct{}
	held          bool
}

// defaultLeaseDuration is substantially longer than a normal migration. The
// holder refreshes it continuously, so it only needs to outlive the refresh
// interval plus scheduling jitter, not the whole migration.
const defaultLeaseDuration = 2 * time.Minute

func newOwnerToken() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand failure is vanishingly rare; fall back to time-based entropy
		return fmt.Sprintf("fallback-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

func isContentionErr(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "locked") || strings.Contains(s, "busy")
}

func isConstraintErr(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "constraint") || strings.Contains(s, "duplicate")
}

// ensureLeaseTable creates the lock table and upgrades pre-lease tables
// (which had only an id column) in place.
func ensureLeaseTable(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS dbro_migration_lock (
		id INTEGER PRIMARY KEY,
		owner TEXT NOT NULL DEFAULT '',
		acquired_at DATETIME,
		expires_at DATETIME
	)`); err != nil {
		return fmt.Errorf("create lock table: %w", err)
	}
	// Tables created by older dbro versions lack the lease columns. Add them
	// best-effort; duplicate-column errors mean the column already exists.
	for _, col := range []string{
		"ALTER TABLE dbro_migration_lock ADD COLUMN owner TEXT NOT NULL DEFAULT ''",
		"ALTER TABLE dbro_migration_lock ADD COLUMN acquired_at DATETIME",
		"ALTER TABLE dbro_migration_lock ADD COLUMN expires_at DATETIME",
	} {
		if _, err := db.ExecContext(ctx, col); err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "duplicate column") {
				continue
			}
			// A write-lock conflict with a live migrator is transient; the
			// acquire loop will retry the whole sequence anyway.
			if isContentionErr(err) {
				continue
			}
			return fmt.Errorf("upgrade lock table: %w", err)
		}
	}
	return nil
}

func (l *leaseLock) Lock(ctx context.Context) error {
	if err := ensureLeaseTable(ctx, l.db); err != nil {
		return err
	}

	deadline := time.Now().Add(l.timeout)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("lease lock: %w", ErrLockTimeout)
		}

		now := time.Now().UTC()
		expires := now.Add(l.leaseDuration)
		_, err := l.db.ExecContext(ctx,
			"INSERT INTO dbro_migration_lock (id, owner, acquired_at, expires_at) VALUES (1, ?, ?, ?)",
			l.owner, now, expires)
		if err == nil {
			l.held = true
			l.startRefresh()
			return nil
		}
		if err != nil && !isConstraintErr(err) && !isContentionErr(err) {
			// A missing table or column means the best-effort upgrade in
			// ensureLeaseTable lost a write-lock race; retry the setup rather
			// than failing permanently.
			s := strings.ToLower(err.Error())
			if strings.Contains(s, "no such table") || strings.Contains(s, "no such column") {
				if ensureErr := ensureLeaseTable(ctx, l.db); ensureErr == nil {
					continue
				}
			}
			// Permanent errors (read-only database, corruption) should fail
			// fast instead of burning the whole timeout.
			return fmt.Errorf("acquire lease lock: %w", err)
		}

		// The row exists. Attempt an atomic takeover of an expired lease.
		// SQLite serializes writes, so two concurrent stealers cannot both
		// succeed: whoever commits first moves expires_at into the future and
		// the other's WHERE clause matches nothing. Rows with NULL expires_at
		// are leftovers from the pre-lease sentinel design (or a crashed
		// process that never refreshed) and are treated as expired.
		newExpiry := time.Now().UTC().Add(l.leaseDuration)
		res, updErr := l.db.ExecContext(ctx,
			"UPDATE dbro_migration_lock SET owner = ?, acquired_at = ?, expires_at = ? WHERE id = 1 AND (expires_at IS NULL OR expires_at < ?)",
			l.owner, time.Now().UTC(), newExpiry, time.Now().UTC())
		if updErr == nil {
			if n, _ := res.RowsAffected(); n == 1 {
				l.held = true
				l.startRefresh()
				return nil
			}
		} else if !isContentionErr(updErr) && !isConstraintErr(updErr) {
			return fmt.Errorf("lease takeover: %w", updErr)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(l.pollInterval):
		}
	}
}

// startRefresh keeps the lease alive while the holder is actively migrating.
func (l *leaseLock) startRefresh() {
	l.stopRefresh = make(chan struct{})
	l.refreshDone = make(chan struct{})
	interval := l.leaseDuration / 3
	go func() {
		defer close(l.refreshDone)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-l.stopRefresh:
				return
			case <-ticker.C:
				newExpiry := time.Now().UTC().Add(l.leaseDuration)
				// Best-effort: if the update fails (database gone, lock
				// stolen) there is nothing useful to do from here; the
				// failure will surface at the next migration statement.
				_, _ = l.db.ExecContext(context.Background(),
					"UPDATE dbro_migration_lock SET expires_at = ? WHERE id = 1 AND owner = ?",
					newExpiry, l.owner)
			}
		}
	}()
}

func (l *leaseLock) Unlock(ctx context.Context) error {
	if !l.held {
		return ErrLockNotHeld
	}
	l.held = false
	if l.stopRefresh != nil {
		close(l.stopRefresh)
		<-l.refreshDone
		l.stopRefresh = nil
	}
	// Only the owner token may release the lock; a lease that was stolen
	// after expiry must not be deleted out from under its new holder.
	_, err := l.db.ExecContext(context.WithoutCancel(ctx),
		"DELETE FROM dbro_migration_lock WHERE id = 1 AND owner = ?", l.owner)
	if err != nil {
		return fmt.Errorf("release lease lock: %w", err)
	}
	return nil
}

// newLock creates a dialect-appropriate migrationLock for the named connection.
// For session-scoped locks (Postgres, MySQL) it guards against MaxOpenConns(1)
// which would exhaust the pool when pinning a connection.
func (m *ConnectionManager) newLock(ctx context.Context, name string) (migrationLock, error) {
	driver, err := m.driverNameFor(name)
	if err != nil {
		return nil, err
	}
	db, err := m.GetConnection(name)
	if err != nil {
		return nil, err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, fmt.Errorf("get underlying *sql.DB: %w", err)
	}

	if driver != DbSqlite && driver != DbLibSQL {
		stats := sqlDB.Stats()
		if stats.MaxOpenConnections == 1 {
			return nil, fmt.Errorf(
				"cannot enable database locking with MaxOpenConns(1) for %s: "+
					"the pinned lock connection would exhaust the pool; "+
					"increase MaxOpenConns or disable locking with SetLockingEnabled(false)",
				driver,
			)
		}
	}

	m.mu.RLock()
	lockTimeout := m.lockTimeout
	m.mu.RUnlock()

	switch driver {
	case DbPostgres:
		// fnv64a of the logical name: crc32 produced too many collisions for
		// a cluster-scoped key space. PostgreSQL advisory locks are per-database,
		// so the logical connection name is sufficient identity within one.
		h := fnv.New64a()
		_, _ = h.Write([]byte("dbro:" + name))
		return &postgresLock{
			sqlDB:        sqlDB,
			lockID:       int64(h.Sum64() & 0x7fffffffffffffff), //nolint:gosec // sign-bit masking keeps the key in positive int64 range
			pollInterval: 1 * time.Second,
			timeout:      lockTimeout,
		}, nil
	case DbMySQL:
		return &mysqlLock{
			sqlDB:      sqlDB,
			lockName:   fmt.Sprintf("dbro_migrations:%s", name),
			timeoutSec: int(lockTimeout.Seconds()),
		}, nil
	case DbSqlite, DbLibSQL:
		return &leaseLock{
			db:            sqlDB,
			owner:         newOwnerToken(),
			leaseDuration: defaultLeaseDuration,
			timeout:       lockTimeout,
			pollInterval:  200 * time.Millisecond,
		}, nil
	default:
		return nil, fmt.Errorf("unsupported driver for migration lock: %s", driver)
	}
}
