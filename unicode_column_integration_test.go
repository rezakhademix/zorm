package zorm

import (
	"context"
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func TestToSnakeCaseUnicode(t *testing.T) {
	for input, want := range map[string]string{
		"URLÉtat": "url_état", "ÉUser": "é_user", "XMLÄnderung": "xml_änderung",
		"ΔείγμαID": "δείγμα_id", "ÉtéHTTPClient": "été_http_client",
		"Code۱۲Value": "code_۱۲_value", "IDΔείγμα": "id_δείγμα", "HTTPClient": "http_client",
	} {
		for range 2 {
			if got := ToSnakeCase(input); got != want {
				t.Errorf("%s => %s, want %s", input, got, want)
			}
		}
	}
}

func TestUnicodeColumnRoundTrip(t *testing.T) {
	type unicodeRow struct {
		ID      int
		URLÉtat string
	}
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("CREATE TABLE unicode_rows(id INTEGER PRIMARY KEY, url_état TEXT); INSERT INTO unicode_rows VALUES(1,'before')"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	m := New[unicodeRow]().SetDB(db)
	row, err := m.Find(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer ClearOriginals(row)
	if row.URLÉtat != "before" {
		t.Errorf("read %q", row.URLÉtat)
	}
	added := &unicodeRow{URLÉtat: "new"}
	if err = m.Create(ctx, added); err != nil {
		t.Fatal(err)
	}
	defer ClearOriginals(added)
	added.URLÉtat = "changed"
	if err = m.Save(ctx, added); err != nil {
		t.Fatal(err)
	}
	got, err := m.Find(ctx, added.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer ClearOriginals(got)
	if got.URLÉtat != "changed" {
		t.Errorf("stored %q", got.URLÉtat)
	}
}
