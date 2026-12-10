package zorm

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type morphCallbackRow struct {
	ID       int
	TargetID int
	Kind     string
	Target   any `zorm:"-"`
}

func (morphCallbackRow) TableName() string { return "morph_callback_rows" }
func (morphCallbackRow) TargetRelation() MorphTo[any] {
	return MorphTo[any]{Type: "kind", ID: "target_id", TypeMap: map[string]any{"target": morphCallbackTarget{}}}
}

type morphCallbackTarget struct {
	ID   int
	Name string
}

func (morphCallbackTarget) TableName() string { return "morph_callback_targets" }

func TestMorphTo_CallbackMustNotBeSilentlyIgnored(t *testing.T) {
	var nilCallback func(*Model[morphCallbackTarget])
	for _, kind := range []string{"filter", "typed-nil", "invalid", "nil"} {
		for _, mode := range []string{"get", "cached", "first", "load", "load-slice", "transaction"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE morph_callback_rows(id INTEGER PRIMARY KEY,target_id INTEGER,kind TEXT);
					CREATE TABLE morph_callback_targets(id INTEGER PRIMARY KEY,name TEXT);
					INSERT INTO morph_callback_rows VALUES(1,10,'target');
					INSERT INTO morph_callback_targets VALUES(10,'excluded')`); err != nil {
					t.Fatal(err)
				}
				calls := 0
				var callback any
				switch kind {
				case "filter":
					callback = func(q *Model[morphCallbackTarget]) { calls++; q.Where("name", "visible") }
				case "typed-nil":
					callback = nilCallback
				case "invalid":
					callback = "invalid callback"
				}
				q := New[morphCallbackRow]().SetDB(db).WithCallback("Target", callback)
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					q.WithStmtCache(cache)
				}
				ctx := context.Background()
				var rows []*morphCallbackRow
				switch mode {
				case "load", "load-slice":
					row := &morphCallbackRow{ID: 1, TargetID: 10, Kind: "target"}
					rows = []*morphCallbackRow{row}
					if mode == "load" {
						err = q.Load(ctx, row)
					} else {
						err = q.LoadSlice(ctx, rows)
					}
				case "first":
					row, readErr := q.First(ctx)
					err = readErr
					if row != nil {
						rows = []*morphCallbackRow{row}
					}
				case "transaction":
					err = q.Transaction(ctx, func(tx *Tx) error {
						var readErr error
						rows, readErr = q.WithTx(tx).Get(ctx)
						return readErr
					})
				default:
					rows, err = q.Get(ctx)
				}
				for _, row := range rows {
					defer ClearOriginals(row)
				}
				if kind == "nil" {
					if err != nil || len(rows) != 1 || rows[0].Target == nil {
						t.Fatalf("unconstrained MorphTo load changed: rows=%v error=%v", rows, err)
					}
				} else if !errors.Is(err, ErrInvalidRelation) {
					t.Errorf("unsupported callback returned %v, want ErrInvalidRelation", err)
				}
				if calls != 0 {
					t.Error("unsupported callback was executed")
				}
			})
		}
	}
}
