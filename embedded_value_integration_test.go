package zorm

import (
	"context"
	"database/sql"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type embeddedValueRow struct {
	ID             int
	sql.NullString `zorm:"column:name"`
	time.Time      `zorm:"column:seen_at"`
}

func TestEmbeddedDatabaseValues(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("CREATE TABLE embedded_value_rows(id INTEGER PRIMARY KEY,name TEXT,seen_at DATETIME); INSERT INTO embedded_value_rows VALUES(1,'before','2025-03-01 10:00:00')"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	m := New[embeddedValueRow]().SetDB(db)
	row, err := m.Find(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer ClearOriginals(row)
	if !row.Valid || row.NullString.String != "before" || row.Time.IsZero() {
		t.Errorf("read lost fields: %+v", row)
	}
	added := &embeddedValueRow{Time: time.Now().UTC()}
	if err = m.Create(ctx, added); err != nil {
		t.Fatal(err)
	}
	defer ClearOriginals(added)
	found, err := m.Find(ctx, added.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer ClearOriginals(found)
	if found.Valid || !found.Time.Equal(added.Time) {
		t.Fatalf("NULL/time round trip: %+v", found)
	}
	found.NullString = sql.NullString{String: "after", Valid: true}
	if err = m.Save(ctx, found); err != nil {
		t.Fatal(err)
	}
	var name string
	if err = db.QueryRow("SELECT name FROM embedded_value_rows WHERE id=?", found.ID).Scan(&name); err != nil || name != "after" {
		t.Fatalf("saved name=%q err=%v", name, err)
	}
}

func TestEmbeddedValueMapping(t *testing.T) {
	type Base struct{ ID int }
	type Record struct {
		Base
		sql.NullString
		sql.NullInt64 `zorm:"-"`
	}
	info := ParseModel[Record]()
	if len(info.Columns) != 2 || info.Columns["id"] == nil || info.Columns["null_string"] == nil {
		t.Errorf("columns: %v", info.Columns)
	}
}
