package zorm

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type lookupHookFailureKey struct{}
type lookupHookFailureSettings struct {
	executor    queryExecutor
	stage, kind string
}

var errLookupHookFailure = errors.New("lookup create hook failed")

type lookupHookFailureRow struct {
	ID   int
	Name string
}

func (lookupHookFailureRow) TableName() string { return "lookup_hook_failure_rows" }
func (*lookupHookFailureRow) BeforeCreate(ctx context.Context) error {
	return failLookupHook(ctx, "before")
}
func (*lookupHookFailureRow) AfterCreate(ctx context.Context) error {
	return failLookupHook(ctx, "after")
}
func failLookupHook(ctx context.Context, stage string) error {
	settings := ctx.Value(lookupHookFailureKey{}).(lookupHookFailureSettings)
	if settings.stage != stage {
		return nil
	}
	if settings.kind == "ordinary" {
		return errLookupHookFailure
	}
	query := "INSERT INTO lookup_hook_audit(name) VALUES('once')"
	_, err := settings.executor.ExecContext(ctx, query)
	return errors.Join(errLookupHookFailure, WrapQueryError("INSERT", query, nil, err))
}

func TestLookupHookFailure_PreservesHookErrors(t *testing.T) {
	for _, operation := range []string{"FirstOrCreate", "UpdateOrCreate"} {
		for _, stage := range []string{"before", "after"} {
			for _, kind := range []string{"duplicate", "ordinary"} {
				for _, mode := range []string{"direct", "cached", "transaction"} {
					t.Run(operation+"/"+stage+"/"+kind+"/"+mode, func(t *testing.T) {
						db, err := sql.Open("sqlite3", ":memory:")
						if err != nil {
							t.Fatal(err)
						}
						defer db.Close()
						db.SetMaxOpenConns(1)
						if _, err := db.Exec(`CREATE TABLE lookup_hook_failure_rows(id INTEGER PRIMARY KEY,name TEXT UNIQUE);
							CREATE TABLE lookup_hook_audit(name TEXT UNIQUE);INSERT INTO lookup_hook_audit VALUES('once')`); err != nil {
							t.Fatal(err)
						}
						q := New[lookupHookFailureRow]().SetDB(db)
						if mode == "cached" {
							cache := NewStmtCache(8)
							defer cache.Close()
							q.WithStmtCache(cache)
						}
						run := func(q *Model[lookupHookFailureRow]) error {
							ctx := context.WithValue(context.Background(), lookupHookFailureKey{}, lookupHookFailureSettings{executor: q.queryerForWrite(), stage: stage, kind: kind})
							var row *lookupHookFailureRow
							var err error
							if operation == "FirstOrCreate" {
								row, err = q.FirstOrCreate(ctx, map[string]any{"name": "new"}, nil)
							} else {
								row, err = q.UpdateOrCreate(ctx, map[string]any{"name": "new"}, nil)
							}
							if row != nil {
								defer ClearOriginals(row)
								t.Error("failed creation returned an entity")
							}
							if !errors.Is(err, errLookupHookFailure) {
								t.Errorf("hook error lost: %v", err)
							}
							if kind == "duplicate" && !IsDuplicateKey(err) {
								t.Errorf("duplicate error chain lost: %v", err)
							}
							return err
						}
						if mode == "transaction" {
							err = q.Transaction(context.Background(), func(tx *Tx) error { return run(q.WithTx(tx)) })
						} else {
							err = run(q)
						}
						if !errors.Is(err, errLookupHookFailure) {
							t.Errorf("caller received %v", err)
						}
						var count int
						if err := db.QueryRow("SELECT COUNT(*) FROM lookup_hook_failure_rows").Scan(&count); err != nil {
							t.Fatal(err)
						}
						want := 0
						if stage == "after" && mode != "transaction" {
							want = 1
						}
						if count != want {
							t.Errorf("rows=%d want=%d", count, want)
						}
					})
				}
			}
		}
	}
}
