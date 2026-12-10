package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"testing"
)

type pivotBinaryValuer []byte

func (v pivotBinaryValuer) Value() (driver.Value, error) { return []byte(v), nil }

type pivotBinaryInterfaceKey struct{ ValueBytes any }

func (v pivotBinaryInterfaceKey) Value() (driver.Value, error) { return v.ValueBytes.([]byte), nil }

func TestPivotBinaryMetadata_AttachAndSync(t *testing.T) {
	for _, operation := range []string{"Attach", "Sync"} {
		for _, mode := range []string{"direct", "managed transaction", "caller transaction"} {
			for _, tc := range []struct {
				name     string
				id       any
				data     map[any]map[string]any
				want     string
				provided bool
			}{
				{"bytes", []byte("key"), map[any]map[string]any{"key": {"label": "bytes"}}, "bytes", true},
				{"zero prefix", []byte{0, 1}, map[any]map[string]any{string([]byte{0, 1}): {"label": "binary"}}, "binary", true},
				{"empty bytes", []byte{}, map[any]map[string]any{"": {"label": "empty"}, nil: {"label": "null"}}, "empty", true},
				{"nil bytes", []byte(nil), map[any]map[string]any{"": {"label": "empty"}, nil: {"label": "null"}}, "null", true},
				{"named slice", byteSliceAlias{'k'}, map[any]map[string]any{"k": {"label": "named"}}, "named", true},
				{"valuer slice", pivotBinaryValuer("key"), map[any]map[string]any{"key": {"label": "valuer"}}, "valuer", true},
				{"interface slice", pivotBinaryInterfaceKey{[]byte("key")}, map[any]map[string]any{"key": {"label": "interface"}}, "interface", true},
				{"missing key", []byte("key"), map[any]map[string]any{"other": {"label": "other"}}, "", false},
				{"nil metadata", []byte("key"), nil, "", false},
				{"empty metadata", []byte("key"), map[any]map[string]any{}, "", false},
				{"comparable key", int64(7), map[any]map[string]any{int64(7): {"label": "exact"}}, "exact", true},
				{"different comparable type", int64(7), map[any]map[string]any{int32(7): {"label": "mixed"}}, "mixed", true},
			} {
				t.Run(operation+"/"+mode+"/"+tc.name, func(t *testing.T) {
					defer func() {
						if p := recover(); p != nil {
							t.Errorf("pivot write panicked: %v", p)
						}
					}()
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE failure_links(parent_id INTEGER,child_id BLOB,label TEXT);
						INSERT INTO failure_links VALUES(1,X'6F6C64','old'),(2,X'6F6C64','other parent')`); err != nil {
						t.Fatal(err)
					}
					ctx := context.Background()
					q := New[failureParent]().SetDB(db)
					run := func(q *Model[failureParent]) error {
						if operation == "Attach" {
							return q.Attach(ctx, failureParentEntity(), "Peers", []any{tc.id}, tc.data)
						}
						return q.Sync(ctx, failureParentEntity(), "Peers", []any{tc.id}, tc.data)
					}
					switch mode {
					case "managed transaction":
						err = q.Transaction(ctx, func(tx *Tx) error { return run(q.WithTx(tx)) })
					case "caller transaction":
						tx, beginErr := db.BeginTx(ctx, nil)
						if beginErr != nil {
							t.Fatal(beginErr)
						}
						defer tx.Rollback()
						err = run(q.WithTx(&Tx{Tx: tx}))
						if err == nil {
							err = tx.Commit()
						} else {
							tx.Rollback()
						}
					default:
						err = run(q)
					}
					if err != nil {
						t.Fatal(err)
					}
					var label sql.NullString
					if err := db.QueryRow("SELECT label FROM failure_links WHERE parent_id=1 AND child_id IS ?", tc.id).Scan(&label); err != nil {
						t.Fatal(err)
					}
					if label.Valid != tc.provided || label.String != tc.want {
						t.Errorf("metadata mismatch: got %+v, want %q (present=%t)", label, tc.want, tc.provided)
					}
					var count int
					if err := db.QueryRow("SELECT COUNT(*) FROM failure_links WHERE parent_id=1").Scan(&count); err != nil {
						t.Fatal(err)
					}
					wantCount := 1
					if operation == "Attach" {
						wantCount++
					}
					if count != wantCount {
						t.Errorf("parent has %d associations, want %d", count, wantCount)
					}
					if err := db.QueryRow("SELECT COUNT(*) FROM failure_links WHERE parent_id=2 AND label='other parent'").Scan(&count); err != nil || count != 1 {
						t.Errorf("other parent's association changed: count=%d err=%v", count, err)
					}
				})
			}
		}
	}
}
