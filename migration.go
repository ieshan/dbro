package dbro

import (
	"fmt"
	"strings"
	"time"
)

// TransactionMode describes whether a migration should run inside a database
// transaction. It is tri-state so that "no directive written" is
// distinguishable from an explicit opt-out.
type TransactionMode int

const (
	// TransactionUnspecified means the migration file contains no
	// transaction:* directive. The effective behavior is resolved by the
	// ConnectionManager based on the driver and the safe-default setting.
	TransactionUnspecified TransactionMode = iota
	// TransactionEnabled means the author wrote -- transaction:true.
	TransactionEnabled
	// TransactionDisabled means the author wrote -- transaction:false.
	// Explicit opt-out always wins over manager-level defaults.
	TransactionDisabled
)

// ParsedMigration represents the result of parsing a migration SQL file.
type ParsedMigration struct {
	UpStatements   []string
	DownStatements []string
	// UseTransaction is deprecated but retained for v1 source compatibility.
	// It is true exactly when TransactionMode == TransactionEnabled. Use
	// TransactionMode for new code; it distinguishes an explicit
	// transaction:false from an absent directive.
	UseTransaction  bool
	TransactionMode TransactionMode
}

// ParseMigration parses SQL content into up/down statement blocks.
//
// Parsing rules:
//   - Only comment lines trigger directive parsing. A comment line begins with
//     two or more dashes ("--"). Lines beginning with a single dash are SQL.
//   - Within a comment line, scan for tokens: migrate:up, migrate:down,
//     transaction:true, transaction:false, statement:begin, statement:end.
//   - transaction:* may appear before or after migrate:*, separated by any
//     whitespace, but writing both transaction:true and transaction:false in
//     one file is a parse error.
//   - Once migrate:up is seen, all subsequent non-comment, non-empty lines
//     belong to the up block. Same for migrate:down and the down block.
//   - Outside statement:begin/end, statements are split at semicolons with
//     awareness of single-quoted strings, double-quoted identifiers,
//     backtick identifiers, line comments and block comments.
//   - Multi-line statements can be wrapped with -- statement:begin /
//     -- statement:end as an escape hatch. An unterminated block is a parse
//     error, as is statement:end without a matching statement:begin.
func ParseMigration(sqlContent string) (*ParsedMigration, error) {
	result := &ParsedMigration{}

	type blockState int
	const (
		stateNone blockState = iota
		stateUp
		stateDown
	)

	currentBlock := stateNone
	inStatementBlock := false
	stmtBlockLine := 0
	txSeen := false
	txValue := false
	var currentStmt strings.Builder
	splitter := newSQLSplitter()

	appendStatement := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" {
			return
		}
		switch currentBlock {
		case stateUp:
			result.UpStatements = append(result.UpStatements, s)
		case stateDown:
			result.DownStatements = append(result.DownStatements, s)
		}
	}

	flushStatementBlock := func() {
		s := strings.TrimSpace(currentStmt.String())
		if s != "" {
			appendStatement(s)
		}
		currentStmt.Reset()
	}

	flushSplitter := func() {
		for _, stmt := range splitter.finish() {
			appendStatement(stmt)
		}
	}

	lineNo := 0
	for _, line := range strings.Split(sqlContent, "\n") {
		lineNo++
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			if inStatementBlock {
				currentStmt.WriteString("\n")
			}
			continue
		}

		if isCommentLine(trimmed) {
			commentBody := extractCommentBody(trimmed)
			for _, tok := range strings.Fields(commentBody) {
				switch tok {
				case "transaction:true":
					if txSeen && !txValue {
						return nil, fmt.Errorf("contradictory transaction directives: both transaction:true and transaction:false present")
					}
					txSeen, txValue = true, true
				case "transaction:false":
					if txSeen && txValue {
						return nil, fmt.Errorf("contradictory transaction directives: both transaction:true and transaction:false present")
					}
					txSeen, txValue = true, false
				case "migrate:up":
					if inStatementBlock {
						return nil, fmt.Errorf("line %d: migrate:up inside unterminated statement:begin block", lineNo)
					}
					flushSplitter()
					currentBlock = stateUp
				case "migrate:down":
					if inStatementBlock {
						return nil, fmt.Errorf("line %d: migrate:down inside unterminated statement:begin block", lineNo)
					}
					flushSplitter()
					currentBlock = stateDown
				case "statement:begin":
					if inStatementBlock {
						return nil, fmt.Errorf("line %d: nested statement:begin", lineNo)
					}
					// Any semicolon-split statements accumulated before the
					// block must be flushed in order; the block content follows.
					flushSplitter()
					inStatementBlock = true
					stmtBlockLine = lineNo
				case "statement:end":
					if !inStatementBlock {
						return nil, fmt.Errorf("line %d: statement:end without matching statement:begin", lineNo)
					}
					inStatementBlock = false
					flushStatementBlock()
				}
			}
			continue
		}

		if currentBlock == stateNone {
			continue
		}

		if inStatementBlock {
			if currentStmt.Len() > 0 {
				currentStmt.WriteString("\n")
			}
			currentStmt.WriteString(line)
			continue
		}

		splitter.feed(line)
		for _, stmt := range splitter.drain() {
			appendStatement(stmt)
		}
	}

	if inStatementBlock {
		return nil, fmt.Errorf("unterminated statement:begin block starting at line %d", stmtBlockLine)
	}
	flushSplitter()

	result.UseTransaction = txSeen && txValue
	if !txSeen {
		result.TransactionMode = TransactionUnspecified
	} else if txValue {
		result.TransactionMode = TransactionEnabled
	} else {
		result.TransactionMode = TransactionDisabled
	}

	return result, nil
}

// isCommentLine reports whether the trimmed line is a SQL comment.
// SQL comments require two dashes; a single leading dash is SQL content
// (e.g. a unary minus expression).
func isCommentLine(trimmed string) bool {
	return strings.HasPrefix(trimmed, "--")
}

// extractCommentBody returns the text after the leading dashes on a comment line.
func extractCommentBody(trimmed string) string {
	i := 0
	for i < len(trimmed) && trimmed[i] == '-' {
		i++
	}
	return strings.TrimSpace(trimmed[i:])
}

// sqlSplitter incrementally splits SQL text into statements at semicolons,
// ignoring semicolons inside single-quoted strings, double-quoted identifiers,
// backtick identifiers, line comments and block comments. It is a streaming
// scanner: feed it line by line, then call finish at end of input.
type sqlSplitter struct {
	buf        strings.Builder
	pending    []string
	inSingle   bool
	inDouble   bool
	inBacktick bool
	inBlockCmt bool
}

func newSQLSplitter() *sqlSplitter {
	return &sqlSplitter{}
}

// feed processes one line of SQL input. Completed statements become available
// via drain.
func (s *sqlSplitter) feed(line string) {
	runes := []rune(line)
	for i := 0; i < len(runes); i++ {
		c := runes[i]
		var next rune
		if i+1 < len(runes) {
			next = runes[i+1]
		}

		switch {
		case s.inBlockCmt:
			s.buf.WriteRune(c)
			if c == '*' && next == '/' {
				s.buf.WriteRune(next)
				i++
				s.inBlockCmt = false
			}
		case s.inSingle:
			s.buf.WriteRune(c)
			if c == '\'' {
				if next == '\'' {
					s.buf.WriteRune(next)
					i++
				} else {
					s.inSingle = false
				}
			}
		case s.inDouble:
			s.buf.WriteRune(c)
			if c == '"' {
				if next == '"' {
					s.buf.WriteRune(next)
					i++
				} else {
					s.inDouble = false
				}
			}
		case s.inBacktick:
			s.buf.WriteRune(c)
			if c == '`' {
				s.inBacktick = false
			}
		default:
			switch {
			case c == '-' && next == '-':
				// inline line comment: consume rest of line into the buffer
				// (preserved as part of the statement text; the SQL engine
				// will ignore it)
				s.buf.WriteString(string(runes[i:]))
				i = len(runes)
			case c == '/' && next == '*':
				s.buf.WriteRune(c)
				s.buf.WriteRune(next)
				i++
				s.inBlockCmt = true
			case c == '\'':
				s.buf.WriteRune(c)
				s.inSingle = true
			case c == '"':
				s.buf.WriteRune(c)
				s.inDouble = true
			case c == '`':
				s.buf.WriteRune(c)
				s.inBacktick = true
			case c == ';':
				stmt := strings.TrimSpace(s.buf.String())
				if stmt != "" {
					s.pending = append(s.pending, stmt)
				}
				s.buf.Reset()
			default:
				s.buf.WriteRune(c)
			}
		}
	}
	// newline preservation: inside quotes a newline is significant, and
	// outside it separates tokens
	s.buf.WriteRune('\n')
}

// drain returns completed statements since the last drain/finish call.
func (s *sqlSplitter) drain() []string {
	if len(s.pending) == 0 {
		return nil
	}
	out := s.pending
	s.pending = nil
	return out
}

// finish flushes any trailing partial statement and returns all remaining
// completed statements. It also resets the lexer state: quote and comment
// modes must not leak across flush boundaries such as statement:begin/end
// blocks or migrate:up/down transitions.
func (s *sqlSplitter) finish() []string {
	if tail := strings.TrimSpace(s.buf.String()); tail != "" {
		s.pending = append(s.pending, tail)
	}
	s.buf.Reset()
	s.inSingle = false
	s.inDouble = false
	s.inBacktick = false
	s.inBlockCmt = false
	return s.drain()
}

// splitSQLStatements splits SQL content into individual statements.
// If inStatementBlock is true, the entire content is treated as a single statement.
func splitSQLStatements(sql string, inStatementBlock bool) []string {
	if inStatementBlock {
		s := strings.TrimSpace(sql)
		if s == "" {
			return nil
		}
		return []string{s}
	}

	var statements []string
	parts := strings.Split(sql, ";")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		// Skip comment-only lines
		lines := strings.Split(part, "\n")
		var cleaned []string
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "--") || strings.HasPrefix(line, "#") {
				continue
			}
			cleaned = append(cleaned, line)
		}
		if len(cleaned) == 0 {
			continue
		}
		statements = append(statements, strings.Join(cleaned, "\n"))
	}
	return statements
}

// parseMigrationFileName extracts the version timestamp and description from a migration filename.
// Expected format: yyyy-mm-dd-hh-mm-description.sql
func parseMigrationFileName(fileName string) (version time.Time, description string, err error) {
	if !strings.HasSuffix(fileName, ".sql") {
		return time.Time{}, "", fmt.Errorf("migration file must have .sql extension: %s", fileName)
	}
	base := strings.TrimSuffix(fileName, ".sql")

	parts := strings.SplitN(base, "-", 6)
	if len(parts) < 6 {
		return time.Time{}, "", fmt.Errorf("migration filename does not match expected format yyyy-mm-dd-hh-mm-description: %s", fileName)
	}

	versionStr := strings.Join(parts[0:5], "-")
	ver, err := versionFromString(versionStr)
	if err != nil {
		return time.Time{}, "", fmt.Errorf("invalid timestamp in filename %s: %w", fileName, err)
	}

	description = strings.Join(parts[5:], "-")
	return ver, description, nil
}

// versionFromString parses a version string in the format "yyyy-mm-dd-hh-mm".
func versionFromString(s string) (time.Time, error) {
	t, err := time.Parse("2006-01-02-15-04", s)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid version string %q: %w", s, err)
	}
	return t, nil
}

// versionString formats a time.Time as "yyyy-mm-dd-hh-mm".
func versionString(t time.Time) string {
	return t.Format("2006-01-02-15-04")
}
