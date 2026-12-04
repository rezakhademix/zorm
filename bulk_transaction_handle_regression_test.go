package zorm

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func TestBulkTransactionHandle_Standalone(t *testing.T) {
	oldDB, oldResolver, oldDialect := GetGlobalDB(), GetGlobalResolver(), GetDialect()
	defer SetGlobalDB(oldDB)
	defer globalResolver.Store(oldResolver)
	defer SetDialect(oldDialect)
	SetGlobalDB(nil)
	ClearDBResolver()
	SetDialect(DialectSQLite)

	for _, operation := range []string{"BulkInsert", "BulkInsert hooks", "CreateMany hooks", "CreateManyNewPK hooks"} {
		for _, binding := range []string{"managed", "caller owned"} {
			for _, outcome := range []string{"commit", "rollback", "duplicate"} {
				t.Run(operation+"/"+binding+"/"+outcome, func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE bi_items(id INTEGER PRIMARY KEY,name TEXT UNIQUE,value INTEGER,created_at DATETIME)`); err != nil {
						t.Fatal(err)
					}
					ctx := context.Background()
					abort := errors.New("abort batch")
					items := []*BiItem{{Name: "first"}, {Name: "second"}}
					if outcome == "duplicate" {
						items[1].Name = "first"
					}
					plain := []*BiPlainItem{{Name: items[0].Name}, {Name: items[1].Name}}
					run := func(tx *Tx) error {
						q := New[BiItem]().WithTx(tx) // No model, global, or resolver DB.
						switch operation {
						case "BulkInsert":
							err = New[BiPlainItem]().WithTx(tx).BulkInsert(ctx, plain)
						case "BulkInsert hooks":
							err = q.BulkInsert(ctx, items)
						case "CreateMany hooks":
							err = q.CreateMany(ctx, items)
						case "CreateManyNewPK hooks":
							err = q.CreateManyNewPK(ctx, items)
						}
						if err != nil {
							return err
						}
						for i, item := range items {
							if operation == "BulkInsert" {
								if plain[i].ID == 0 {
									t.Error("missing generated primary key")
								}
							} else if item.ID == 0 || item.BeforeCalled != 1 || item.Value != 100 {
								t.Errorf("lost ID or hook: %+v", item)
							}
						}
						if outcome == "rollback" {
							return abort
						}
						return nil
					}
					if binding == "managed" {
						err = New[BiItem]().SetDB(db).Transaction(ctx, run)
					} else {
						tx, beginErr := db.BeginTx(ctx, nil)
						if beginErr != nil {
							t.Fatal(beginErr)
						}
						defer tx.Rollback()
						err = run(&Tx{Tx: tx, ctx: ctx})
						if err == nil {
							err = tx.Commit()
						} else if rollbackErr := tx.Rollback(); rollbackErr != nil {
							t.Fatal(rollbackErr)
						}
					}
					want := 0
					switch outcome {
					case "commit":
						if err != nil {
							t.Fatal(err)
						}
						want = 2
					case "rollback":
						if !errors.Is(err, abort) {
							t.Fatalf("rollback returned %v", err)
						}
					case "duplicate":
						if !IsDuplicateKey(err) {
							t.Fatalf("duplicate returned %v", err)
						}
					}
					var count int
					if err := db.QueryRow("SELECT COUNT(*) FROM bi_items").Scan(&count); err != nil || count != want {
						t.Fatalf("rows=%d want=%d err=%v", count, want, err)
					}
				})
			}
		}
	}
	if err := New[BiPlainItem]().BulkInsert(context.Background(), []*BiPlainItem{{Name: "missing DB"}}); !errors.Is(err, ErrNilDatabase) {
		t.Errorf("missing handle: %v", err)
	}
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := New[BiPlainItem]().WithTx(&Tx{Tx: tx}).BulkInsert(context.Background(), []*BiPlainItem{{Name: "closed tx"}}); !errors.Is(err, sql.ErrTxDone) {
		t.Errorf("closed transaction: %v", err)
	}
}
