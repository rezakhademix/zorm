package zorm

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

func TestPivotBinaryIDs_DataLookup(t *testing.T) {
	for _, operation := range []string{"Attach", "Sync"} {
		for _, mode := range []string{"direct", "transaction"} {
			for _, scenario := range []string{"binary", "leading zero", "empty", "null", "mixed numeric", "missing data", "nil data"} {
				t.Run(operation+"/"+mode+"/"+scenario, func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE failure_parents(id INTEGER PRIMARY KEY);
						CREATE TABLE failure_links(parent_id INTEGER,child_id BLOB,note TEXT);
						INSERT INTO failure_parents VALUES(1)`); err != nil {
						t.Fatal(err)
					}
					var id any = []byte("child")
					var key any = "child"
					switch scenario {
					case "leading zero":
						id, key = []byte{0, 1}, string([]byte{0, 1})
					case "empty":
						id, key = []byte{}, ""
					case "null":
						id, key = []byte(nil), nil
					case "mixed numeric":
						id, key = int64(7), int(7)
					}
					data := map[any]map[string]any{key: {"note": "attached"}}
					if scenario == "missing data" {
						data = map[any]map[string]any{"other": {"note": "unused"}}
					}
					if scenario == "nil data" {
						data = nil
					}
					ctx := context.Background()
					m := New[failureParent]().SetDB(db)
					run := func(m *Model[failureParent]) error {
						if operation == "Attach" {
							return m.Attach(ctx, &failureParent{ID: 1}, "Peers", []any{id}, data)
						}
						return m.Sync(ctx, &failureParent{ID: 1}, "Peers", []any{id}, data)
					}
					defer func() {
						if p := recover(); p != nil {
							t.Errorf("pivot write panicked: %v", p)
						}
					}()
					if mode == "transaction" {
						err = m.Transaction(ctx, func(tx *Tx) error { return run(m.WithTx(tx)) })
					} else {
						err = run(m)
					}
					if err != nil {
						t.Fatal(err)
					}
					var storedID any
					var note sql.NullString
					if err := db.QueryRow("SELECT child_id,note FROM failure_links WHERE parent_id=1").Scan(&storedID, &note); err != nil {
						t.Fatal(err)
					}
					if anyToKeyString(storedID) != anyToKeyString(id) {
						t.Fatalf("wrong ID: stored=%v want=%v", storedID, id)
					}
					if scenario == "missing data" || scenario == "nil data" {
						if note.Valid {
							t.Fatalf("unexpected pivot data: %q", note.String)
						}
					} else if !note.Valid || note.String != "attached" {
						t.Fatalf("lost pivot data: %+v", note)
					}
				})
			}
		}
	}
}

func TestPivotBinaryIDs_AmbiguousDataRejected(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE failure_links(parent_id INTEGER,child_id BLOB,note TEXT)"); err != nil {
		t.Fatal(err)
	}
	err = New[failureParent]().SetDB(db).Attach(context.Background(), &failureParent{ID: 1}, "Peers", []any{int64(1)}, map[any]map[string]any{
		int(1): {"note": "first"}, int64(1): {"note": "second"},
	})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("ambiguous normalized keys returned %v", err)
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM failure_links").Scan(&count); err != nil || count != 0 {
		t.Fatalf("rejected data wrote rows: count=%d err=%v", count, err)
	}
}
