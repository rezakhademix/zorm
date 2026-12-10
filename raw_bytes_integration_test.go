package zorm

import (
	"context"
	"database/sql"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type rawBytesRow struct {
	ID       int
	Data     sql.RawBytes
	Optional *sql.RawBytes
}

func (rawBytesRow) TableName() string { return "raw_bytes_rows" }

type rawBytesParent struct {
	ID       int
	Children []*rawBytesRow
}

func (rawBytesParent) TableName() string { return "raw_bytes_parents" }
func (rawBytesParent) ChildrenRelation() HasMany[rawBytesRow] {
	return HasMany[rawBytesRow]{ForeignKey: "id"}
}

func TestRawBytes_ReadResultsOwnTheirData(t *testing.T) {
	for _, mode := range []string{"get", "cached", "raw", "cursor", "relation", "scalar", "scalar-pointer"} {
		t.Run(mode, func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			if _, err := db.Exec(`CREATE TABLE raw_bytes_rows(id INTEGER PRIMARY KEY, data TEXT, optional TEXT);
				CREATE TABLE raw_bytes_parents(id INTEGER PRIMARY KEY);
				INSERT INTO raw_bytes_rows VALUES(1,'alpha','first'),(2,'bravo','second'),(3,'',NULL),(4,NULL,'');
				INSERT INTO raw_bytes_parents VALUES(1),(2),(3),(4)`); err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			q := New[rawBytesRow]().SetDB(db).OrderBy("id", "ASC")
			var rows []*rawBytesRow
			switch mode {
			case "get", "cached", "raw":
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					q.WithStmtCache(cache)
				} else if mode == "raw" {
					q.Raw("SELECT * FROM raw_bytes_rows ORDER BY id")
				}
				rows, err = q.Get(ctx)
			case "cursor":
				cursor, cursorErr := q.Cursor(ctx)
				if cursorErr != nil {
					t.Fatal(cursorErr)
				}
				defer cursor.Close()
				for cursor.Next() {
					row, scanErr := cursor.Scan(ctx)
					if scanErr != nil {
						t.Fatal(scanErr)
					}
					rows = append(rows, row)
				}
				err = cursor.Err()
			case "relation":
				parents, loadErr := New[rawBytesParent]().SetDB(db).OrderBy("id", "ASC").With("Children").Get(ctx)
				if loadErr != nil {
					t.Fatal(loadErr)
				}
				for _, parent := range parents {
					defer ClearOriginals(parent)
					rows = append(rows, parent.Children...)
				}
			case "scalar":
				values, readErr := Query[sql.RawBytes]().SetDB(db).Table("raw_bytes_rows").Select("data").OrderBy("id", "ASC").Get(ctx)
				err = readErr
				for i, value := range values {
					rows = append(rows, &rawBytesRow{ID: i + 1, Data: value})
				}
			case "scalar-pointer":
				values, readErr := Query[*sql.RawBytes]().SetDB(db).Table("raw_bytes_rows").Select("data").OrderBy("id", "ASC").Get(ctx)
				err = readErr
				for i, value := range values {
					row := &rawBytesRow{ID: i + 1}
					if value != nil {
						row.Data = *value
					}
					rows = append(rows, row)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 4 {
				t.Fatalf("got %d rows, want 4", len(rows))
			}
			want := []sql.RawBytes{[]byte("alpha"), []byte("bravo"), {}, nil}
			for i, row := range rows {
				defer ClearOriginals(row)
				if !reflect.DeepEqual(row.Data, want[i]) {
					t.Errorf("row %d data=%q (nil=%t), want %q (nil=%t)", row.ID, row.Data, row.Data == nil, want[i], want[i] == nil)
				}
				if mode != "scalar" && mode != "scalar-pointer" {
					if i == 2 {
						if row.Optional != nil {
							t.Error("NULL pointer did not stay nil")
						}
					} else if row.Optional == nil || string(*row.Optional) != []string{"first", "second", "", ""}[i] {
						t.Errorf("row %d optional bytes were overwritten: %v", row.ID, row.Optional)
					}
				}
			}
		})
	}
}
