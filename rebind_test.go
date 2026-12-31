package zorm

import "testing"

func TestRebind_QuotedIdentifiers(t *testing.T) {
	original := GetDialect()
	SetDialect(DialectPostgres)
	defer SetDialect(original)

	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{"question mark in identifier", `SELECT "column?" FROM "table?" WHERE id = ?`, `SELECT "column?" FROM "table?" WHERE id = $1`},
		{"escaped double quote", `SELECT "escaped""?name" FROM users WHERE id = ?`, `SELECT "escaped""?name" FROM users WHERE id = $1`},
		{"placeholders around identifier", `SELECT ?, "column?", ? FROM users`, `SELECT $1, "column?", $2 FROM users`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := DialectPostgres.rebind(tt.input); got != tt.expected {
				t.Errorf("rebind() = %q, want %q", got, tt.expected)
			}
		})
	}
}

func TestRebind(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "Simple",
			input:    "SELECT * FROM users WHERE id = ?",
			expected: "SELECT * FROM users WHERE id = $1",
		},
		{
			name:     "Multiple",
			input:    "SELECT * FROM users WHERE name = ? AND age > ?",
			expected: "SELECT * FROM users WHERE name = $1 AND age > $2",
		},
		{
			name:     "Inside Quotes",
			input:    "SELECT * FROM users WHERE name = 'Question?' AND age = ?",
			expected: "SELECT * FROM users WHERE name = 'Question?' AND age = $1",
		},
		{
			name:     "Multiple Quotes",
			input:    "INSERT INTO table VALUES (?, 'Value?', ?, 'Another?')",
			expected: "INSERT INTO table VALUES ($1, 'Value?', $2, 'Another?')",
		},
		{
			name:     "Empty",
			input:    "",
			expected: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := DialectPostgres.rebind(tt.input)
			if got != tt.expected {
				t.Errorf("rebind() = %q, want %q", got, tt.expected)
			}
		})
	}
}

func BenchmarkRebind(b *testing.B) {
	query := "SELECT * FROM users WHERE name = ? AND age > ? AND status = ? AND created_at < ?"
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = DialectPostgres.rebind(query)
	}
}

// TestRebind_EscapedSingleQuotes ensures `”` inside a single-quoted literal
// does not throw off the placeholder counter for ? appearing after the literal.
func TestRebind_EscapedSingleQuotes(t *testing.T) {
	input := "SELECT * FROM t WHERE label = 'It''s ?' AND id = ?"
	want := "SELECT * FROM t WHERE label = 'It''s ?' AND id = $1"
	if got := DialectPostgres.rebind(input); got != want {
		t.Errorf("rebind regressed on escaped-quote input\n got:  %s\n want: %s", got, want)
	}
}

// Escape strings use backslashes as well as doubled quotes; ordinary strings do not.
func TestRebind_PostgresEscapeStrings(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  string
	}{
		{"escaped quote", `SELECT E'it\'s ?' AS text, ?`, `SELECT E'it\'s ?' AS text, $1`},
		{"lowercase prefix", `SELECT e'it\'s ?' AS text, ?`, `SELECT e'it\'s ?' AS text, $1`},
		{"leading escape string", `E'it\'s ?' || ?`, `E'it\'s ?' || $1`},
		{"even backslashes", `SELECT E'path\\', ?`, `SELECT E'path\\', $1`},
		{"odd backslashes", `SELECT E'path\\\'? still literal', ?`, `SELECT E'path\\\'? still literal', $1`},
		{"doubled quotes", `SELECT E'it''s ? and \'quoted\'', ?`, `SELECT E'it''s ? and \'quoted\'', $1`},
		{"multiple strings", `SELECT ?, E'a\'?b', ?, e'c\'?d', ?`, `SELECT $1, E'a\'?b', $2, e'c\'?d', $3`},
		{"ordinary backslash", `SELECT 'path\', ?`, `SELECT 'path\', $1`},
		{"identifier ending in e", `SELECT name'path\', ?`, `SELECT name'path\', $1`},
		{"identifier with dollar", `SELECT type$e'path\', ?`, `SELECT type$e'path\', $1`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := DialectPostgres.rebind(tc.input); got != tc.want {
				t.Errorf("rebind() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestRebind_PreservesDollarQuotedStrings verifies that `?` inside a
// PostgreSQL dollar-quoted literal ($$ ... $$ or $tag$ ... $tag$) is left
// untouched — it is part of the string, not a bind placeholder.
func TestRebind_PreservesDollarQuotedStrings(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "anonymous tag",
			input: "SELECT $$keep this ? literal$$, id FROM t WHERE id = ?",
			want:  "SELECT $$keep this ? literal$$, id FROM t WHERE id = $1",
		},
		{
			name:  "named tag",
			input: "SELECT $body$ contains ? and ?? $body$ FROM t WHERE id = ?",
			want:  "SELECT $body$ contains ? and ?? $body$ FROM t WHERE id = $1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := DialectPostgres.rebind(tc.input); got != tc.want {
				t.Errorf("\n got:  %s\n want: %s", got, tc.want)
			}
		})
	}
}

// TestRebind_PreservesJSONOperators verifies that:
//   - `??` is an escape for a literal `?` (intended for the JSON key-exists operator),
//   - `?|` and `?&` (JSON any/all-key operators) are not split,
//   - other bare `?` continue to be rewritten as `$N` placeholders.
func TestRebind_PreservesJSONOperators(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "?? escape",
			input: "SELECT * FROM t WHERE data ?? 'k' AND id = ?",
			want:  "SELECT * FROM t WHERE data ? 'k' AND id = $1",
		},
		{
			name:  "?| operator preserved",
			input: "SELECT * FROM t WHERE tags ?| array['a','b'] AND id = ?",
			want:  "SELECT * FROM t WHERE tags ?| array['a','b'] AND id = $1",
		},
		{
			name:  "?& operator preserved",
			input: "SELECT * FROM t WHERE tags ?& array['a','b'] AND id = ?",
			want:  "SELECT * FROM t WHERE tags ?& array['a','b'] AND id = $1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := DialectPostgres.rebind(tc.input); got != tc.want {
				t.Errorf("\n got:  %s\n want: %s", got, tc.want)
			}
		})
	}
}

// TestRebind_PreservesComments verifies that `?` inside SQL comments
// (line `-- …` and block `/* … */`, including nested blocks) is not rewritten.
func TestRebind_PreservesComments(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "line comment",
			input: "SELECT * FROM t -- this ? is a comment\nWHERE id = ?",
			want:  "SELECT * FROM t -- this ? is a comment\nWHERE id = $1",
		},
		{
			name:  "block comment",
			input: "SELECT /* keep ? out */ id FROM t WHERE id = ?",
			want:  "SELECT /* keep ? out */ id FROM t WHERE id = $1",
		},
		{
			name:  "nested block comment",
			input: "SELECT /* a /* nested ? */ still here */ id FROM t WHERE id = ?",
			want:  "SELECT /* a /* nested ? */ still here */ id FROM t WHERE id = $1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := DialectPostgres.rebind(tc.input); got != tc.want {
				t.Errorf("\n got:  %s\n want: %s", got, tc.want)
			}
		})
	}
}
