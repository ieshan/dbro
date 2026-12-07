package dbro

import (
	"fmt"
	"time"
)

// MigrationError describes a failed migration run with enough structure for
// callers to decide whether a blind retry is safe.
//
// The most important field is Partial: when true, the database may contain a
// subset of the migration's statements (non-transactional execution, or a
// failed rollback). Retrying in that state commonly fails with misleading
// duplicate-object errors; the database must be inspected and repaired first.
type MigrationError struct {
	// FilePath is the migration file that failed.
	FilePath string
	// Version is the migration version extracted from the filename.
	Version time.Time
	// Direction is "up" or "down".
	Direction string
	// StatementIndex is the 1-based index of the failing statement, or zero
	// when the failure happened outside statement execution (for example
	// while writing the tracking row).
	StatementIndex int
	// Transactional reports whether the migration executed inside a
	// transaction.
	Transactional bool
	// Partial reports whether the database may contain partially applied
	// statements. It is only false when no statements committed or rollback
	// is confirmed. If rollback itself fails, Partial stays true.
	Partial bool
	// Err is the underlying failure.
	Err error
}

// Error returns a human-readable description including remediation guidance
// for partial applications.
func (e *MigrationError) Error() string {
	base := fmt.Sprintf("migration %s (%s, %s)", e.FilePath, versionString(e.Version), e.Direction)
	if e.StatementIndex > 0 {
		base = fmt.Sprintf("%s statement %d", base, e.StatementIndex)
	}
	if e.Partial {
		return fmt.Sprintf("%s failed and may be partially applied; inspect and repair the database before retrying: %v", base, e.Err)
	}
	if e.Transactional {
		return fmt.Sprintf("%s failed; transaction rolled back, no partial state: %v", base, e.Err)
	}
	return fmt.Sprintf("%s failed: %v", base, e.Err)
}

// Unwrap returns the underlying error for errors.Is/errors.As traversal.
func (e *MigrationError) Unwrap() error {
	return e.Err
}
