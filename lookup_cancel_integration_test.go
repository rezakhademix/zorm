package zorm

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type canceledLookup struct {
	ID   int
	Name string
}
type cancelHookKey struct{}

func (*canceledLookup) AfterCreateTx(ctx context.Context, _ *Tx) error {
	return ctx.Value(cancelHookKey{}).(func() error)()
}

func TestLookupCreateCanceledSavepoint(t *testing.T) {
	for _, op := range []string{"FirstOrCreate", "UpdateOrCreate"} {
		for _, outcome := range []string{"error", "panic", "success"} {
			t.Run(op+"/"+outcome, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if _, err = db.Exec("CREATE TABLE canceled_lookups(id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
					t.Fatal(err)
				}
				tx, err := db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				q := New[canceledLookup]().SetDB(db).WithTx(&Tx{Tx: tx})
				q.dialect = DialectPostgres // Exercise the savepoint path using SQLite's compatible SQL.
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				rejected := errors.New("rejected insert")
				ctx = context.WithValue(ctx, cancelHookKey{}, func() error {
					cancel()
					switch outcome {
					case "error":
						return rejected
					case "panic":
						panic(rejected)
					}
					return nil
				})
				func() {
					defer func() {
						p := recover()
						if outcome == "panic" {
							if p != rejected {
								t.Errorf("panic = %v", p)
							}
						} else if p != nil {
							panic(p)
						}
					}()
					attrs := map[string]any{"name": "new"}
					var item *canceledLookup
					if op == "FirstOrCreate" {
						item, err = q.FirstOrCreate(ctx, attrs, nil)
					} else {
						item, err = q.UpdateOrCreate(ctx, attrs, nil)
					}
					if item != nil {
						defer ClearOriginals(item)
					}
					if outcome == "error" && !errors.Is(err, rejected) || errors.Is(err, ErrRollbackFailed) || outcome == "success" && err != nil {
						t.Errorf("unexpected result: %v", err)
					}
				}()
				if _, err = tx.Exec("RELEASE SAVEPOINT zorm_lookup_create"); err == nil {
					t.Error("savepoint still open")
				}
				if err = tx.Commit(); err != nil {
					t.Fatal(err)
				}
				var count int
				if err = db.QueryRow("SELECT count(*) FROM canceled_lookups").Scan(&count); err != nil {
					t.Fatal(err)
				}
				want := 0
				if outcome == "success" {
					want = 1
				}
				if count != want {
					t.Errorf("committed %d rows, want %d", count, want)
				}
			})
		}
	}
}
