package storage

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

var (
	sqlColumnRE    = regexp.MustCompile(`(?mi)^\s*([a-z_][a-z0-9_]*)\s+(?:BIGSERIAL|BIGINT|VARCHAR|BYTEA|JSONB|TIMESTAMPTZ|BOOLEAN|INT|TEXT)\b`)
	sqlAddColumnRE = regexp.MustCompile(`(?mi)ADD COLUMN IF NOT EXISTS\s+([a-z_][a-z0-9_]*)`)
	sqlIndexRE     = regexp.MustCompile(`(?mi)CREATE INDEX IF NOT EXISTS\s+([a-z_][a-z0-9_]*)`)
	sqlTableRE     = regexp.MustCompile(`(?mi)CREATE TABLE IF NOT EXISTS\s+(?:grest|\{schema\})\.([a-z_][a-z0-9_]*)`)
)

// TestRPCSchemaMatchesMigrations guards against drift between the embedded
// daemon migrations and the SQL artifacts deployed by setup-grest.sh.
func TestRPCSchemaMatchesMigrations(t *testing.T) {
	migrationSQL := readFSMigrations(t)
	rpcSQL := readRPCSchemaFiles(t)

	migCols := extractSchemaSet(migrationSQL, sqlColumnRE, sqlAddColumnRE)
	rpcCols := extractSchemaSet(rpcSQL, sqlColumnRE, sqlAddColumnRE)
	assertSameSet(t, "columns", migCols, rpcCols)

	migIdx := extractRegexSet(migrationSQL, sqlIndexRE)
	rpcIdx := extractRegexSet(rpcSQL, sqlIndexRE)
	assertSameSet(t, "indexes", migIdx, rpcIdx)

	migTables := extractRegexSet(migrationSQL, sqlTableRE)
	rpcTables := extractRegexSet(rpcSQL, sqlTableRE)
	assertSameSet(t, "tables", migTables, rpcTables)
}

func readFSMigrations(t *testing.T) string {
	t.Helper()
	var b strings.Builder
	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		t.Fatalf("read embedded migrations: %v", err)
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		data, err := fs.ReadFile(migrationsFS, "migrations/"+e.Name())
		if err != nil {
			t.Fatalf("read migration %s: %v", e.Name(), err)
		}
		b.Write(data)
		b.WriteString("\n")
	}
	return b.String()
}

func readRPCSchemaFiles(t *testing.T) string {
	t.Helper()
	dir := filepath.Join("..", "..", "..", "rpc", "00_cached_tables")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read RPC schema dir %s: %v", dir, err)
	}
	var b strings.Builder
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), "pool_offchain_") || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", e.Name(), err)
		}
		b.Write(data)
		b.WriteString("\n")
	}
	if b.Len() == 0 {
		t.Fatalf("no pool_offchain_*.sql files found in %s", dir)
	}
	return b.String()
}

func extractSchemaSet(sql string, res ...*regexp.Regexp) map[string]bool {
	out := map[string]bool{}
	for _, re := range res {
		for _, m := range re.FindAllStringSubmatch(sql, -1) {
			out[strings.ToLower(m[1])] = true
		}
	}
	return out
}

func extractRegexSet(sql string, re *regexp.Regexp) map[string]bool {
	out := map[string]bool{}
	for _, m := range re.FindAllStringSubmatch(sql, -1) {
		out[strings.ToLower(m[1])] = true
	}
	return out
}

func assertSameSet(t *testing.T, label string, want, got map[string]bool) {
	t.Helper()
	var missing, extra []string
	for k := range want {
		if !got[k] {
			missing = append(missing, k)
		}
	}
	for k := range got {
		if !want[k] {
			extra = append(extra, k)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing) > 0 {
		t.Errorf("%s missing from RPC schema SQL: %v", label, missing)
	}
	if len(extra) > 0 {
		t.Errorf("%s only in RPC schema SQL (missing from migrations): %v", label, extra)
	}
}
