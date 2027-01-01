package storage

import (
	"strings"
	"testing"
)

func TestSubstituteSchema(t *testing.T) {
	in := "CREATE TABLE IF NOT EXISTS {schema}.pool_offchain_metadata ();\n" +
		"COMMENT ON TABLE  grest.pool_offchain_metadata IS 'ok';\n" +
		"ON grest.pool_offchain_metadata (last_polled DESC);\n"
	out := substituteSchema(in, "custom")
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS custom.pool_offchain_metadata",
		"COMMENT ON TABLE  custom.pool_offchain_metadata",
		"ON custom.pool_offchain_metadata",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("substituteSchema output missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "ONcustom") || strings.Contains(out, "COLUMNgrest") || strings.Contains(out, "TABLEcustom") {
		t.Errorf("substituteSchema dropped whitespace:\n%s", out)
	}
}
