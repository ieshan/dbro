package dbro

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
)

// MigrationStatus describes the state of a migration directory relative to
// one database.
type MigrationStatus struct {
	// Applied are the migrations recorded in dbro_migrations, ordered by version.
	Applied []MigrationRecord
	// Pending are the file paths of migrations present in the directory but
	// not yet applied, ordered by version.
	Pending []string
	// MissingFiles are the versions recorded as applied for which no file
	// exists in the directory.
	MissingFiles []string
	// ChecksumMismatches are file paths whose content differs from the
	// checksum recorded when they were applied.
	ChecksumMismatches []string
}

// PlannedMigrations lists the pending migration file paths for a directory
// without applying them, in the order MigrateDir would apply them.
func (m *ConnectionManager) PlannedMigrations(ctx context.Context, name, dirPath string) ([]string, error) {
	status, err := m.MigrationStatus(ctx, name, dirPath)
	if err != nil {
		return nil, err
	}
	return status.Pending, nil
}

// MigrationStatus reports applied, pending, missing, and checksum-mismatched
// migrations for a directory without modifying the database.
func (m *ConnectionManager) MigrationStatus(ctx context.Context, name, dirPath string) (*MigrationStatus, error) {
	if err := m.ensureMigrationsTable(ctx, name); err != nil {
		return nil, fmt.Errorf("ensure migrations table: %w", err)
	}

	files, err := m.scanMigrationDir(dirPath)
	if err != nil {
		return nil, err
	}

	applied, err := m.getAppliedMigrations(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("get applied migrations: %w", err)
	}

	appliedSet := make(map[string]MigrationRecord)
	for _, rec := range applied {
		appliedSet[versionString(rec.ID)] = rec
	}

	status := &MigrationStatus{Applied: applied}
	fileVersions := make(map[string]bool)
	for _, f := range files {
		key := versionString(f.version)
		fileVersions[key] = true
		rec, isApplied := appliedSet[key]
		if !isApplied {
			status.Pending = append(status.Pending, f.path)
			continue
		}
		if rec.Checksum == "" {
			continue
		}
		content, err := os.ReadFile(f.path) // #nosec G304 -- migration path constructed from a directory listing
		if err != nil {
			return nil, fmt.Errorf("read migration file %s: %w", f.path, err)
		}
		if checksumBytes(content) != rec.Checksum {
			status.ChecksumMismatches = append(status.ChecksumMismatches, filepath.Base(f.path))
		}
	}
	for _, rec := range applied {
		if !fileVersions[versionString(rec.ID)] {
			status.MissingFiles = append(status.MissingFiles, versionString(rec.ID))
		}
	}
	return status, nil
}
