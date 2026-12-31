package zorm

import (
	"context"
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func TestRebindSQLiteIdentifiers(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("CREATE TABLE questions(id INTEGER PRIMARY KEY, `what?` TEXT, `a``?` TEXT); INSERT INTO questions VALUES(1,'first','second')"); err != nil {
		t.Fatal(err)
	}
	type result struct{ Name string }
	for col, want := range map[string]string{"`what?`": "first", "[what?]": "first", "`a``?`": "second"} {
		q := New[result]().SetDB(db).Raw("SELECT "+col+" AS name FROM questions WHERE id = ?", 1)
		if got, _ := q.Print(); got != "SELECT "+col+" AS name FROM questions WHERE id = $1" {
			t.Errorf("rebound: %s", got)
		}
		rows, err := q.Get(context.Background())
		if err != nil || len(rows) != 1 || rows[0].Name != want {
			t.Errorf("%s: rows=%v err=%v", col, rows, err)
		}
	}
}

func TestRebindPostgresIdentifierBoundaries(t *testing.T) {
	for _, expr := range []string{"foo$tag$", "a$$", "نام$tag$", "$tag$?$tag$", "$$?$$"} {
		if got := DialectPostgres.rebind("SELECT " + expr + ", ?"); got != "SELECT "+expr+", $1" {
			t.Errorf("rebound: %s", got)
		}
	}
	if got := DialectPostgres.rebind("SELECT a[?], ARRAY[?, ?]"); got != "SELECT a[$1], ARRAY[$2, $3]" {
		t.Errorf("array: %s", got)
	}
}
