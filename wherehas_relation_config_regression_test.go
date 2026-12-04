package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func TestWhereHasRelationConfig_InvalidConfigurations(t *testing.T) {
	for _, relation := range []string{"Missing", "NeedsArg", "Variadic", "NoReturns", "ManyReturns", "WrongReturn", "NilConfig", "NilInterface", "TypedNil", "ScalarConfig"} {
		for _, mode := range []string{"direct", "cached", "transaction"} {
			t.Run(relation+"/"+mode, func(t *testing.T) {
				defer func() {
					if p := recover(); p != nil {
						t.Errorf("invalid relation panicked: %v", p)
					}
				}()
				calls := 0
				db := openFailureDB(t, &failureDB{onExec: func(string) { calls++ }, query: func(string) (driver.Rows, error) { calls++; return &failureRows{columns: []string{"id"}}, nil }})
				q := New[publicRelationGuardParent]().SetDB(db).Where("id", 1)
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					q.WithStmtCache(cache)
				}
				run := func(q *Model[publicRelationGuardParent]) error {
					callbackCalled := false
					q.WhereHas(relation, func(*Model[publicRelationGuardChild]) { callbackCalled = true })
					want := ErrInvalidRelation
					if relation == "Missing" {
						want = ErrRelationNotFound
					}
					if !errors.Is(q.GetBuildErr(), want) {
						t.Errorf("missing deferred error: %v", q.GetBuildErr())
					}
					if callbackCalled {
						t.Error("callback ran on invalid relation")
					}
					ctx := context.Background()
					for _, terminal := range []func() error{
						func() error { _, err := q.Get(ctx); return err },
						func() error { _, err := q.Count(ctx); return err },
						func() error { return q.Delete(ctx) },
						func() error { return q.UpdateMany(ctx, map[string]any{"id": 9}) },
					} {
						if err := terminal(); !errors.Is(err, want) {
							t.Errorf("terminal lost relation error: %v", err)
						}
					}
					return nil
				}
				if mode == "transaction" {
					if err := q.Transaction(context.Background(), func(tx *Tx) error { return run(q.WithTx(tx)) }); err != nil {
						t.Fatal(err)
					}
				} else {
					_ = run(q)
				}
				if calls != 0 {
					t.Errorf("invalid relation executed %d queries", calls)
				}
			})
		}
	}
}

func TestWhereHasRelationConfig_ValidConfigurations(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE public_relation_parents(id INTEGER PRIMARY KEY);
		CREATE TABLE public_relation_children(id INTEGER PRIMARY KEY,parent_id INTEGER);
		CREATE TABLE public_relation_links(parent_id INTEGER,child_id INTEGER);
		INSERT INTO public_relation_parents VALUES(1),(2);INSERT INTO public_relation_children VALUES(10,1);INSERT INTO public_relation_links VALUES(1,10)`); err != nil {
		t.Fatal(err)
	}
	for _, relation := range []string{"Children", "ValuePeers", "PointerPeers", "PointerPeersRelation"} {
		t.Run(relation, func(t *testing.T) {
			rows, err := New[publicRelationGuardParent]().SetDB(db).WhereHas(relation, func(child *Model[publicRelationGuardChild]) { child.Where("id", 10) }).Get(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range rows {
				defer ClearOriginals(row)
			}
			if len(rows) != 1 || rows[0].ID != 1 {
				t.Errorf("valid relation changed: %v", rows)
			}
		})
	}
}
