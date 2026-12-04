package zorm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type rawFirstHookRow struct {
	ID         int
	Name       string
	ParentID   *int
	Children   []*rawFirstHookRow
	Attributes map[string]any `zorm:"-"`
}

func (rawFirstHookRow) TableName() string { return "raw_first_rows" }
func (r *rawFirstHookRow) AfterFind(context.Context) error {
	if r.ID == 2 {
		return fmt.Errorf("hook on unwanted second row")
	}
	return nil
}

func (rawFirstHookRow) ChildrenRelation() HasMany[rawFirstHookRow] {
	return HasMany[rawFirstHookRow]{ForeignKey: "parent_id"}
}
func (r rawFirstHookRow) GetLabel() string { return "label: " + r.Name }

func TestRawFirst_RowBoundaryScenarios(t *testing.T) {
	cases := []struct {
		name         string
		sql          string
		args         []any
		wantError    bool
		wantNotFound bool
	}{
		{"later hook fails", "SELECT id, name FROM raw_first_rows ORDER BY id", nil, false, false},
		{"later scan fails", "SELECT 1 AS id, 'good' AS name UNION ALL SELECT 'bad ID', 'bad'", nil, false, false},
		{"bound argument", "SELECT id, name FROM raw_first_rows WHERE id >= ? ORDER BY id", []any{1}, false, false},
		{"empty", "SELECT id, name FROM raw_first_rows WHERE id = 99", nil, true, true},
		{"first hook fails", "SELECT id, name FROM raw_first_rows WHERE id = 2", nil, true, false},
		{"first scan fails", "SELECT 'bad ID' AS id, 'bad' AS name", nil, true, false},
		{"SQL fails", "SELECT * FROM missing_raw_first", nil, true, false},
	}
	for _, mode := range []string{"direct", "cached", "transaction"} {
		for _, tc := range cases {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec("CREATE TABLE raw_first_rows(id INTEGER PRIMARY KEY,name TEXT); INSERT INTO raw_first_rows VALUES(1,'good'),(2,'bad')"); err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				q := New[rawFirstHookRow]().SetDB(db).Raw(tc.sql, tc.args...).Limit(8)
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					q.WithStmtCache(cache)
				}
				read := func(m *Model[rawFirstHookRow]) error {
					beforeSQL, beforeArgs := m.Print()
					row, err := m.First(ctx)
					if tc.wantError {
						if err == nil || row != nil {
							t.Errorf("expected error without entity, row=%v err=%v", row, err)
						}
						if tc.wantNotFound && !errors.Is(err, ErrRecordNotFound) {
							t.Errorf("expected not found: %v", err)
						}
					} else {
						if err != nil || row == nil {
							t.Fatalf("First failed: %v", err)
						}
						defer ClearOriginals(row)
						if row.ID != 1 || row.Attributes["label"] != "label: good" {
							t.Errorf("wrong first row or accessor: %+v", row)
						}
						if !IsTracked(row) {
							t.Error("First result lost dirty tracking")
						}
					}
					afterSQL, afterArgs := m.Print()
					if beforeSQL != afterSQL || !reflect.DeepEqual(beforeArgs, afterArgs) || m.limit != 8 {
						t.Error("First mutated query state")
					}
					return nil
				}
				if mode == "transaction" {
					if err := q.Transaction(ctx, func(tx *Tx) error { return read(q.WithTx(tx)) }); err != nil {
						t.Fatal(err)
					}
				} else {
					_ = read(q)
				}
				if _, err := db.Exec("SELECT 1"); err != nil {
					t.Fatalf("First did not release its connection: %v", err)
				}
			})
		}
	}
}

func TestRawFirst_LoadsRelationsForFirstRow(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE raw_first_rows(id INTEGER PRIMARY KEY,name TEXT,parent_id INTEGER);
		INSERT INTO raw_first_rows VALUES(1,'good',NULL),(2,'bad',NULL),(3,'child',1)`); err != nil {
		t.Fatal(err)
	}
	row, err := New[rawFirstHookRow]().SetDB(db).Raw("SELECT * FROM raw_first_rows ORDER BY id").With("Children").First(context.Background())
	if err != nil || row == nil {
		t.Fatalf("First with relation failed: %v", err)
	}
	defer ClearOriginals(row)
	if len(row.Children) != 1 || row.Children[0].ID != 3 {
		t.Fatalf("wrong children: %v", row.Children)
	}
	defer ClearOriginals(row.Children[0])
}

func TestRawFirst_IgnoresLaterRowHook(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE raw_first_rows(id INTEGER PRIMARY KEY,name TEXT); INSERT INTO raw_first_rows VALUES(1,'good'),(2,'bad')`); err != nil {
		t.Fatal(err)
	}
	row, err := New[rawFirstHookRow]().SetDB(db).Raw("SELECT * FROM raw_first_rows ORDER BY id").First(context.Background())
	if err != nil || row == nil || row.ID != 1 {
		t.Errorf("First was affected by a later row: row=%v err=%v", row, err)
	}
}
