package dbro

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gorm.io/gorm"
)

const (
	DbMySQL    = "mysql"
	DbPostgres = "postgres"
	DbSqlite   = "sqlite"
	DbLibSQL   = "libsql"
)

type connectionFn func(dsn string) (*gorm.DB, error)

type connDsn struct {
	DriverName string
	Dsn        string
}

type ConnectionManager struct {
	connConfigs   map[string]connDsn
	connectionFns map[string]connectionFn
	connections   map[string]*gorm.DB
	mu            sync.RWMutex
	// Migration tracking for RunMigrationOnce
	executedMigrations map[string]struct{}
	migrationMu        sync.RWMutex
	// Database-level migration locking
	lockTimeout time.Duration // guarded by mu
	lockEnabled atomic.Bool   // safe for concurrent read/write without mu
	// Migration behavior options; all guarded by mu unless atomic
	defaultTxForTransactionalDDL atomic.Bool
	strictValidation             atomic.Bool
	logger                       *slog.Logger // guarded by mu
}

func (m *ConnectionManager) AddConnectionFunc(driverName string, f connectionFn) {
	m.connectionFns[driverName] = f
}

// SetDsn configures the driver and DSN for a logical connection name. If the
// (driver, dsn) pair changes while a connection is cached, the stale cached
// connection is closed and removed, so a later GetConnection cannot silently
// reuse a database opened with the older DSN.
func (m *ConnectionManager) SetDsn(name, driverName, dsn string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	newCfg := connDsn{
		DriverName: driverName,
		Dsn:        dsn,
	}
	oldCfg, exists := m.connConfigs[name]
	m.connConfigs[name] = newCfg
	if exists && oldCfg != newCfg {
		if conn, ok := m.connections[name]; ok && conn != nil {
			if sqlDB, err := conn.DB(); err == nil {
				_ = sqlDB.Close()
			}
			delete(m.connections, name)
		}
	}
}

// driverNameFor returns the driver name for a configured connection name.
func (m *ConnectionManager) driverNameFor(name string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cfg, ok := m.connConfigs[name]
	if !ok {
		return "", fmt.Errorf("database connection config not found for %s", name)
	}
	return cfg.DriverName, nil
}

func (m *ConnectionManager) GetConnection(name string) (*gorm.DB, error) {
	var err error

	m.mu.RLock()
	config, exists := m.connConfigs[name]
	if !exists {
		m.mu.RUnlock()
		return nil, fmt.Errorf("database connection config not found for %s", name)
	}
	connFn, exists := m.connectionFns[config.DriverName]
	if !exists {
		m.mu.RUnlock()
		return nil, fmt.Errorf("database connection function not found for driver %s", config.DriverName)
	}
	conn, exists := m.connections[name]
	if exists {
		sqlDB, rootErr := conn.DB()
		if rootErr == nil {
			err = sqlDB.Ping()
		} else {
			err = rootErr
		}
	}
	m.mu.RUnlock()

	if exists && err != nil {
		_ = m.Close(name)
		exists = false
	}

	if !exists {
		// Need to create a new connection state
		m.mu.Lock()
		// Double-check pattern: another goroutine might have created it while we were waiting for the lock
		conn, exists = m.connections[name]
		if !exists {
			// Re-read the config under the write lock: a concurrent SetDsn
			// between the first read and this point must not produce a
			// connection opened with the old DSN stored under the new config.
			freshCfg, cfgOK := m.connConfigs[name]
			if !cfgOK {
				m.mu.Unlock()
				return nil, fmt.Errorf("database connection config not found for %s", name)
			}
			conn, err = connFn(freshCfg.Dsn)
			if err != nil {
				m.mu.Unlock()
				return nil, err
			}
			m.connections[name] = conn
		}
		m.mu.Unlock()
	}
	return conn, nil
}

func (m *ConnectionManager) Close(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	conn, exists := m.connections[name]
	if !exists {
		return fmt.Errorf("connection %s not found", name)
	}
	if conn == nil {
		return fmt.Errorf("connection was not established")
	}
	sqlDB, err := conn.DB()
	if err != nil {
		return err
	}
	if err = sqlDB.Close(); err != nil {
		return err
	}
	delete(m.connections, name)
	return nil
}

func (m *ConnectionManager) CloseAll() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, conn := range m.connections {
		if conn != nil {
			sqlDB, err := conn.DB()
			if err != nil {
				return err
			}
			if err = sqlDB.Close(); err != nil {
				return err
			}
		}
	}
	m.connections = make(map[string]*gorm.DB)
	return nil
}

// FlushAllTables deletes all records from all tables in the database, ignoring foreign key constraints
func (m *ConnectionManager) FlushAllTables(name string) error {
	db, err := m.GetConnection(name)
	if err != nil {
		return fmt.Errorf("failed to get connection: %w", err)
	}

	m.mu.RLock()
	config, exists := m.connConfigs[name]
	m.mu.RUnlock()
	if !exists {
		return fmt.Errorf("database connection config not found for %s", name)
	}

	switch config.DriverName {
	case DbSqlite, DbLibSQL:
		return FlushSQLiteTables(db)
	case DbMySQL:
		return FlushMySQLTables(db)
	case DbPostgres:
		return FlushPostgresTables(db)
	default:
		return fmt.Errorf("unsupported database driver: %s", config.DriverName)
	}
}

// DropAllTables drops all tables in the database, ignoring foreign key constraints
func (m *ConnectionManager) DropAllTables(name string) error {
	db, err := m.GetConnection(name)
	if err != nil {
		return fmt.Errorf("failed to get connection: %w", err)
	}

	m.mu.RLock()
	config, exists := m.connConfigs[name]
	m.mu.RUnlock()
	if !exists {
		return fmt.Errorf("database connection config not found for %s", name)
	}

	switch config.DriverName {
	case DbSqlite, DbLibSQL:
		return DropSQLiteTables(db)
	case DbMySQL:
		return DropMySQLTables(db)
	case DbPostgres:
		return DropPostgresTables(db)
	default:
		return fmt.Errorf("unsupported database driver: %s", config.DriverName)
	}
}

// RunMigration loads and executes SQL migration file
func (m *ConnectionManager) RunMigration(name, filePath string) error {
	// Get database connection
	db, err := m.GetConnection(name)
	if err != nil {
		return fmt.Errorf("failed to get connection: %w", err)
	}

	// Read SQL file
	sqlContent, err := os.ReadFile(filePath) // #nosec G304 -- filePath is a user-provided migration path, file read is intended behavior
	if err != nil {
		return fmt.Errorf("failed to read SQL file %s: %w", filePath, err)
	}

	// Convert to string and clean up
	sqlString := strings.TrimSpace(string(sqlContent))
	if sqlString == "" {
		return fmt.Errorf("SQL file %s is empty", filePath)
	}

	// Split SQL content into individual statements
	statements := splitSQLStatements(sqlString, false)
	if len(statements) == 0 {
		return fmt.Errorf("no valid SQL statements found in file %s", filePath)
	}

	for i, statement := range statements {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			continue // Skip empty statements
		}

		if err = db.Exec(statement).Error; err != nil {
			return fmt.Errorf("failed to execute statement %d in file %s: %w\nStatement: %s", i+1, filePath, err, statement)
		}
	}
	return nil
}

// RunMigrationOnce loads and executes SQL migration file only once for the given combination
// of dbType, dsn, and filePath. Subsequent calls with the same parameters will be no-op.
func (m *ConnectionManager) RunMigrationOnce(name, filePath string) error {
	// Create a unique key for this migration combination
	migrationKey := fmt.Sprintf("%s:%s", name, filePath)

	// Check if migration was already executed
	m.migrationMu.RLock()
	_, exists := m.executedMigrations[migrationKey]
	m.migrationMu.RUnlock()
	if exists {
		return nil
	}

	// Double-check pattern: another goroutine might have executed it while we were waiting for the lock
	m.migrationMu.Lock()
	defer m.migrationMu.Unlock()

	if _, exists = m.executedMigrations[migrationKey]; exists {
		return nil
	}

	if err := m.RunMigration(name, filePath); err != nil {
		return err
	}
	m.executedMigrations[migrationKey] = struct{}{}
	return nil
}

// Singleton instance and initialization
var (
	instance *ConnectionManager
	once     sync.Once
)

// GetManager returns the singleton instance of ConnectionManager
func GetManager() *ConnectionManager {
	once.Do(func() {
		instance = NewConnectionManager()
	})
	return instance
}

// NewConnectionManager creates a new ConnectionManager instance (for testing or when singleton is not needed)
func NewConnectionManager() *ConnectionManager {
	cm := &ConnectionManager{
		connConfigs:        make(map[string]connDsn),
		connectionFns:      make(map[string]connectionFn),
		connections:        make(map[string]*gorm.DB),
		mu:                 sync.RWMutex{},
		executedMigrations: make(map[string]struct{}),
		migrationMu:        sync.RWMutex{},
		lockTimeout:        30 * time.Second,
	}
	cm.lockEnabled.Store(true)
	return cm
}

// SetLockTimeout configures how long to wait for a database lock before failing.
// Default is 30 seconds. Must be called before concurrent migration runs begin.
func (m *ConnectionManager) SetLockTimeout(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lockTimeout = d
}

// dsnFor returns the currently configured (driver, dsn) pair for a name.
func (m *ConnectionManager) dsnFor(name string) (connDsn, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cfg, ok := m.connConfigs[name]
	return cfg, ok
}

// SetDefaultTransactionForTransactionalDDL controls the behavior of migration
// files that do not contain a transaction:* directive. When enabled, engines
// with transactional DDL (SQLite, LibSQL, PostgreSQL) execute such migrations
// inside a transaction; authors can still opt out per-file with
// -- transaction:false. MySQL is unaffected because its DDL auto-commits.
// The default is false for v1 backward compatibility.
func (m *ConnectionManager) SetDefaultTransactionForTransactionalDDL(enabled bool) {
	m.defaultTxForTransactionalDDL.Store(enabled)
}

// SetStrictValidation enables strict migration validation: malformed .sql
// filenames in migration directories, duplicate versions, and other invalid
// input become errors instead of being silently ignored.
func (m *ConnectionManager) SetStrictValidation(enabled bool) {
	m.strictValidation.Store(enabled)
}

// SetLogger installs a structured logger for migration events. Passing nil
// restores the default silent behavior.
func (m *ConnectionManager) SetLogger(l *slog.Logger) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logger = l
}

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// log returns the configured logger or a discard logger.
func (m *ConnectionManager) log() *slog.Logger {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.logger != nil {
		return m.logger
	}
	return discardLogger
}

// SetLockingEnabled enables or disables database-level migration locking.
// Locking is enabled by default. Disable for testing or single-process environments
// where the in-process mutex is sufficient. Safe to call concurrently.
func (m *ConnectionManager) SetLockingEnabled(enabled bool) {
	m.lockEnabled.Store(enabled)
}
