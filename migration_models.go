package dbro

import (
	"context"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"
)

// MigrationRecord represents an applied migration in the dbro_migrations table.
type MigrationRecord struct {
	ID        time.Time `gorm:"column:id;primaryKey"`
	AppliedAt time.Time `gorm:"column:applied_at"`
	// Checksum is the hex-encoded SHA-256 of the exact migration file bytes.
	// Rows applied before checksums existed have an empty checksum; their
	// validation status is unknown rather than mismatched.
	Checksum string `gorm:"column:checksum"`
}

// TableName overrides GORM's default pluralization.
func (MigrationRecord) TableName() string {
	return "dbro_migrations"
}

// CreateMigrationsTable creates the dbro_migrations tracking table if it does
// not exist, and migrates pre-existing tables forward (currently: adds the
// checksum column where missing).
func CreateMigrationsTable(ctx context.Context, db *gorm.DB, driverName string) error {
	var ddl string
	switch driverName {
	case DbSqlite, DbLibSQL:
		ddl = `CREATE TABLE IF NOT EXISTS dbro_migrations (
			id DATETIME PRIMARY KEY,
			applied_at DATETIME,
			checksum VARCHAR(64) NOT NULL DEFAULT ''
		)`
	case DbPostgres:
		ddl = `CREATE TABLE IF NOT EXISTS dbro_migrations (
			id TIMESTAMP PRIMARY KEY,
			applied_at TIMESTAMP NOT NULL,
			checksum VARCHAR(64) NOT NULL DEFAULT ''
		)`
	case DbMySQL:
		ddl = `CREATE TABLE IF NOT EXISTS dbro_migrations (
			id TIMESTAMP PRIMARY KEY,
			applied_at TIMESTAMP NOT NULL,
			checksum VARCHAR(64) NOT NULL DEFAULT ''
		)`
	default:
		return fmt.Errorf("unsupported driver for migrations table: %s", driverName)
	}
	if err := db.WithContext(ctx).Exec(ddl).Error; err != nil {
		return err
	}
	// Tables created by older dbro versions lack the checksum column. Add it
	// best-effort; duplicate-column errors mean it already exists. GORM's
	// AutoMigrate is deliberately not used here: it rewrites column types to
	// match struct tags (e.g. TIMESTAMP -> DATETIME on MySQL), mutating
	// existing tables in unintended ways.
	alter := "ALTER TABLE dbro_migrations ADD COLUMN checksum VARCHAR(64) NOT NULL DEFAULT ''"
	if err := db.WithContext(ctx).Exec(alter).Error; err != nil {
		s := strings.ToLower(err.Error())
		if strings.Contains(s, "duplicate column") || strings.Contains(s, "already exists") {
			return nil
		}
		return fmt.Errorf("add checksum column: %w", err)
	}
	return nil
}

// ensureMigrationsTable creates the tracking table on the named connection if needed.
func (m *ConnectionManager) ensureMigrationsTable(ctx context.Context, name string) error {
	db, err := m.GetConnection(name)
	if err != nil {
		return err
	}
	driver, err := m.driverNameFor(name)
	if err != nil {
		return err
	}
	return CreateMigrationsTable(ctx, db, driver)
}

// getAppliedMigrations returns all applied migrations ordered by id ascending.
func (m *ConnectionManager) getAppliedMigrations(ctx context.Context, name string) ([]MigrationRecord, error) {
	db, err := m.GetConnection(name)
	if err != nil {
		return nil, err
	}
	return getAppliedMigrationsOn(ctx, db)
}

// getAppliedMigrationsOn reads applied migrations using an existing db handle
// (which may be a transaction).
func getAppliedMigrationsOn(ctx context.Context, db *gorm.DB) ([]MigrationRecord, error) {
	var records []MigrationRecord
	if err := db.WithContext(ctx).Order("id ASC").Find(&records).Error; err != nil {
		return nil, fmt.Errorf("failed to read applied migrations: %w", err)
	}
	return records, nil
}

// recordMigrationOn inserts a migration record using an existing db handle
// (which may be a transaction), so the tracking row can commit atomically
// with the migration statements.
func recordMigrationOn(ctx context.Context, db *gorm.DB, id time.Time, checksum string) error {
	rec := MigrationRecord{ID: id, AppliedAt: time.Now().UTC(), Checksum: checksum}
	if err := db.WithContext(ctx).Create(&rec).Error; err != nil {
		return fmt.Errorf("failed to record migration %s: %w", versionString(id), err)
	}
	return nil
}

// removeMigrationOn deletes a migration record using an existing db handle
// (which may be a transaction).
func removeMigrationOn(ctx context.Context, db *gorm.DB, id time.Time) error {
	if err := db.WithContext(ctx).Where("id = ?", id).Delete(&MigrationRecord{}).Error; err != nil {
		return fmt.Errorf("failed to remove migration %s: %w", versionString(id), err)
	}
	return nil
}
