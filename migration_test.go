package dbro

import (
	"strings"
	"testing"
	"time"
)

func TestParseMigration_UpOnly(t *testing.T) {
	sql := `-- migrate:up
CREATE TABLE t (id INT);`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 1 {
		t.Fatalf("expected 1 up statement, got %d", len(parsed.UpStatements))
	}
	if len(parsed.DownStatements) != 0 {
		t.Fatalf("expected 0 down statements, got %d", len(parsed.DownStatements))
	}
	if parsed.UseTransaction {
		t.Fatal("expected UseTransaction false")
	}
}

func TestParseMigration_DownOnly(t *testing.T) {
	sql := `-- migrate:down
DROP TABLE t;`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 0 {
		t.Fatalf("expected 0 up statements, got %d", len(parsed.UpStatements))
	}
	if len(parsed.DownStatements) != 1 {
		t.Fatalf("expected 1 down statement, got %d", len(parsed.DownStatements))
	}
}

func TestParseMigration_UpAndDown(t *testing.T) {
	sql := `-- migrate:up
CREATE TABLE t (id INT);
-- migrate:down
DROP TABLE t;`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 1 {
		t.Fatalf("expected 1 up statement, got %d", len(parsed.UpStatements))
	}
	if len(parsed.DownStatements) != 1 {
		t.Fatalf("expected 1 down statement, got %d", len(parsed.DownStatements))
	}
}

func TestParseMigration_NoAnnotations(t *testing.T) {
	sql := `CREATE TABLE t (id INT);`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 0 || len(parsed.DownStatements) != 0 {
		t.Fatalf("expected empty blocks, got up=%d down=%d", len(parsed.UpStatements), len(parsed.DownStatements))
	}
}

func TestParseMigration_TransactionBeforeMigrate(t *testing.T) {
	sql := `-- transaction:true
-- migrate:up
CREATE TABLE t (id INT);`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !parsed.UseTransaction {
		t.Fatal("expected UseTransaction true")
	}
}

func TestParseMigration_TransactionAfterMigrate(t *testing.T) {
	sql := `-- migrate:up transaction:true
CREATE TABLE t (id INT);`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !parsed.UseTransaction {
		t.Fatal("expected UseTransaction true")
	}
}

func TestParseMigration_TransactionFalse(t *testing.T) {
	sql := `-- migrate:up transaction:false
CREATE TABLE t (id INT);`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if parsed.UseTransaction {
		t.Fatal("expected UseTransaction false")
	}
}

func TestParseMigration_TransactionNoToken(t *testing.T) {
	sql := `-- migrate:up
CREATE TABLE t (id INT);`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if parsed.UseTransaction {
		t.Fatal("expected UseTransaction false")
	}
}

func TestParseMigration_MultipleDashes(t *testing.T) {
	sql := `--- migrate:up
CREATE TABLE t (id INT);`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 1 {
		t.Fatalf("expected 1 up statement, got %d", len(parsed.UpStatements))
	}
}

func TestParseMigration_VariedWhitespace(t *testing.T) {
	sql := `--   migrate:up    transaction:true  
CREATE TABLE t (id INT);`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 1 {
		t.Fatalf("expected 1 up statement, got %d", len(parsed.UpStatements))
	}
	if !parsed.UseTransaction {
		t.Fatal("expected UseTransaction true")
	}
}

func TestParseMigration_GenuineSQLCommentsIgnored(t *testing.T) {
	sql := `-- migrate:up
-- create index on users
CREATE TABLE t (id INT);`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 1 {
		t.Fatalf("expected 1 up statement, got %d", len(parsed.UpStatements))
	}
}

func TestParseMigration_MultiStatementBlock(t *testing.T) {
	sql := `-- migrate:up
INSERT INTO t VALUES (1);
INSERT INTO t VALUES (2);`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 2 {
		t.Fatalf("expected 2 up statements, got %d", len(parsed.UpStatements))
	}
}

func TestParseMigration_StatementBeginEnd(t *testing.T) {
	sql := `-- migrate:up
-- statement:begin
CREATE OR REPLACE FUNCTION foo() RETURNS void AS $$
BEGIN
  PERFORM 1;
END;
$$ LANGUAGE plpgsql;
-- statement:end
CREATE TABLE t (id INT);`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 2 {
		t.Fatalf("expected 2 up statements, got %d: %v", len(parsed.UpStatements), parsed.UpStatements)
	}
}

func TestParseMigration_EmptyFile(t *testing.T) {
	parsed, err := ParseMigration("")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 0 || len(parsed.DownStatements) != 0 {
		t.Fatalf("expected empty blocks")
	}
}

func TestParseMigration_OnlyComments(t *testing.T) {
	sql := `-- just a comment
-- another comment`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 0 || len(parsed.DownStatements) != 0 {
		t.Fatalf("expected empty blocks")
	}
}

func TestParseMigration_TrailingSemicolons(t *testing.T) {
	sql := `-- migrate:up
CREATE TABLE t (id INT);
;
;`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 1 {
		t.Fatalf("expected 1 up statement, got %d", len(parsed.UpStatements))
	}
}

func TestParseMigrationFileName_Valid(t *testing.T) {
	ver, desc, err := parseMigrationFileName("2026-05-19-22-00-create-users.sql")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := time.Date(2026, 5, 19, 22, 0, 0, 0, time.UTC)
	if !ver.Equal(expected) {
		t.Fatalf("expected version %v, got %v", expected, ver)
	}
	if desc != "create-users" {
		t.Fatalf("expected description 'create-users', got %q", desc)
	}
}

func TestParseMigrationFileName_NoExtension(t *testing.T) {
	_, _, err := parseMigrationFileName("2026-05-19-22-00-create-users")
	if err == nil {
		t.Fatal("expected error for missing .sql extension")
	}
}

func TestParseMigrationFileName_BadTimestamp(t *testing.T) {
	_, _, err := parseMigrationFileName("2026-13-19-22-00-create-users.sql")
	if err == nil {
		t.Fatal("expected error for invalid month")
	}
}

func TestParseMigrationFileName_EmptyDescription(t *testing.T) {
	ver, desc, err := parseMigrationFileName("2026-05-19-22-00-.sql")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := time.Date(2026, 5, 19, 22, 0, 0, 0, time.UTC)
	if !ver.Equal(expected) {
		t.Fatalf("expected version %v, got %v", expected, ver)
	}
	if desc != "" {
		t.Fatalf("expected empty description, got %q", desc)
	}
}

func TestParseMigrationFileName_NonTimestampPrefix(t *testing.T) {
	_, _, err := parseMigrationFileName("abc-create-users.sql")
	if err == nil {
		t.Fatal("expected error for non-timestamp prefix")
	}
}

func TestVersionFromString_Valid(t *testing.T) {
	tm, err := versionFromString("2026-05-19-22-00")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := time.Date(2026, 5, 19, 22, 0, 0, 0, time.UTC)
	if !tm.Equal(expected) {
		t.Fatalf("expected %v, got %v", expected, tm)
	}
}

func TestVersionFromString_Malformed(t *testing.T) {
	_, err := versionFromString("2026-05-19")
	if err == nil {
		t.Fatal("expected error for malformed version string")
	}
}

func TestVersionString_RoundTrip(t *testing.T) {
	original := time.Date(2026, 5, 19, 22, 0, 0, 0, time.UTC)
	s := versionString(original)
	if s != "2026-05-19-22-00" {
		t.Fatalf("expected '2026-05-19-22-00', got %q", s)
	}
	parsed, err := versionFromString(s)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !parsed.Equal(original) {
		t.Fatalf("round-trip failed: expected %v, got %v", original, parsed)
	}
}

func FuzzParseMigration(f *testing.F) {
	f.Add("-- migrate:up\nCREATE TABLE t (id INT);")
	f.Add("-- migrate:up transaction:true\nINSERT INTO t VALUES (1);\nINSERT INTO t VALUES (2);")
	f.Add("-- statement:begin\nSELECT 1;\n-- statement:end\n")
	f.Add("")
	f.Add("-- just a comment")
	f.Add("-")
	f.Add("--")
	f.Add(";")
	f.Add("-- migrate:up\nINSERT INTO t VALUES ('a;b');")
	f.Add("-- migrate:up\nSELECT `backtick;` FROM t;")
	f.Add("-- migrate:up\nSELECT \"quoted;ident\" FROM t;")
	f.Add("-- migrate:up\nSELECT 'it''s' /* c; */ FROM t;")
	f.Add("-- migrate:up\nSELECT 'unclosed")
	f.Add("-- migrate:up\n-- statement:begin\nnever closed")
	f.Add("-- migrate:up transaction:true transaction:false\nSELECT 1;")
	f.Fuzz(func(t *testing.T, sql string) {
		parsed, err := ParseMigration(sql)
		if err != nil {
			return // rejection is fine; panics are not
		}
		if parsed == nil {
			t.Fatal("nil result without error")
		}
		for _, stmt := range parsed.UpStatements {
			if strings.TrimSpace(stmt) == "" {
				t.Fatal("empty up statement emitted")
			}
		}
		for _, stmt := range parsed.DownStatements {
			if strings.TrimSpace(stmt) == "" {
				t.Fatal("empty down statement emitted")
			}
		}
	})
}

func TestParseMigration_SingleDashIsNotComment(t *testing.T) {
	// A line beginning with a single dash is SQL content (e.g. unary minus),
	// not a comment. Comments require two dashes.
	sql := `-- migrate:up
SELECT -1;
-5;`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	found := false
	for _, stmt := range parsed.UpStatements {
		if strings.Contains(stmt, "-5") {
			found = true
		}
	}
	if !found {
		t.Fatalf("single-dash line was dropped or misparsed: %v", parsed.UpStatements)
	}
}

func TestParseMigration_SemicolonInsideString(t *testing.T) {
	sql := `-- migrate:up
INSERT INTO t VALUES ('a;b');
INSERT INTO t VALUES ('c');`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 2 {
		t.Fatalf("expected 2 statements, got %d: %v", len(parsed.UpStatements), parsed.UpStatements)
	}
	if !strings.Contains(parsed.UpStatements[0], "'a;b'") {
		t.Fatalf("semicolon inside string split incorrectly: %v", parsed.UpStatements[0])
	}
}

func TestParseMigration_SemicolonInsideQuotedIdentifier(t *testing.T) {
	sql := "-- migrate:up\nCREATE TABLE `weird;name` (id INT);\nCREATE TABLE t2 (id INT);"
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 2 {
		t.Fatalf("expected 2 statements, got %d: %v", len(parsed.UpStatements), parsed.UpStatements)
	}
}

func TestParseMigration_EscapedQuoteInString(t *testing.T) {
	sql := `-- migrate:up
INSERT INTO t VALUES ('it''s;here');
INSERT INTO t VALUES ('x');`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 2 {
		t.Fatalf("expected 2 statements, got %d: %v", len(parsed.UpStatements), parsed.UpStatements)
	}
}

func TestParseMigration_UnterminatedStatementBlock(t *testing.T) {
	sql := `-- migrate:up
-- statement:begin
CREATE TRIGGER trg BEGIN
SELECT 1;`
	_, err := ParseMigration(sql)
	if err == nil {
		t.Fatal("expected parse error for unterminated statement:begin")
	}
}

func TestParseMigration_StatementEndWithoutBegin(t *testing.T) {
	sql := `-- migrate:up
CREATE TABLE t (id INT);
-- statement:end`
	_, err := ParseMigration(sql)
	if err == nil {
		t.Fatal("expected parse error for statement:end without begin")
	}
}

func TestParseMigration_ContradictoryTransactionDirectives(t *testing.T) {
	sql := `-- migrate:up transaction:true
-- transaction:false
CREATE TABLE t (id INT);`
	_, err := ParseMigration(sql)
	if err == nil {
		t.Fatal("expected parse error for contradictory transaction directives")
	}
}

func TestParseMigration_TransactionModeTriState(t *testing.T) {
	cases := []struct {
		name     string
		sql      string
		expected TransactionMode
	}{
		{"unspecified", "-- migrate:up\nSELECT 1;", TransactionUnspecified},
		{"enabled", "-- migrate:up transaction:true\nSELECT 1;", TransactionEnabled},
		{"disabled", "-- migrate:up transaction:false\nSELECT 1;", TransactionDisabled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := ParseMigration(tc.sql)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if parsed.TransactionMode != tc.expected {
				t.Fatalf("expected mode %d, got %d", tc.expected, parsed.TransactionMode)
			}
			if tc.expected == TransactionEnabled && !parsed.UseTransaction {
				t.Fatal("UseTransaction compat field must be true when enabled")
			}
			if tc.expected != TransactionEnabled && parsed.UseTransaction {
				t.Fatal("UseTransaction compat field must be false unless enabled")
			}
		})
	}
}

func TestParseMigration_StatementBlockPreservesSemicolons(t *testing.T) {
	sql := `-- migrate:up
-- statement:begin
CREATE TRIGGER trg AFTER INSERT ON t BEGIN
  UPDATE t SET x = 1;
  UPDATE t SET y = 2;
END;
-- statement:end
CREATE TABLE after (id INT);`
	parsed, err := ParseMigration(sql)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(parsed.UpStatements) != 2 {
		t.Fatalf("expected 2 statements, got %d: %v", len(parsed.UpStatements), parsed.UpStatements)
	}
	if !strings.Contains(parsed.UpStatements[0], "UPDATE t SET x = 1;") {
		t.Fatalf("statement block lost inner semicolons: %v", parsed.UpStatements[0])
	}
}
