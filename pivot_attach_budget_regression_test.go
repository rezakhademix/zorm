package zorm

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func TestPivotAttachBudget_StatementBounds(t *testing.T) {
	for _, dialect := range []Dialect{DialectPostgres, DialectSQLite} {
		for _, extras := range []int{0, 1, 3} {
			limit := maxInArgs
			if dialect == DialectSQLite {
				limit = 32766
			}
			for _, delta := range []int{-1, 0, 1} {
				count := limit/(2+extras) + delta
				t.Run(fmt.Sprintf("dialect=%d/extras=%d/rows=%d", dialect, extras, count), func(t *testing.T) {
					oldDialect := GetDialect()
					SetDialect(dialect)
					defer SetDialect(oldDialect)
					db, log := newRecordingDB()
					defer db.Close()
					ids := make([]any, count)
					for i := range ids {
						ids[i] = i + 1
					}
					data := map[any]map[string]any{1: {}}
					for i := 0; i < extras; i++ {
						data[1][fmt.Sprintf("extra_%d", i)] = i
					}
					if err := New[failureParent]().SetDB(db).Attach(context.Background(), failureParentEntity(), "Peers", ids, data); err != nil {
						t.Fatal(err)
					}
					rows := 0
					for _, query := range log.all() {
						if !strings.HasPrefix(query, "INSERT INTO ") {
							continue
						}
						if parameters := strings.Count(query, "$"); parameters > limit {
							t.Errorf("statement has %d parameters, limit=%d", parameters, limit)
						}
						if !strings.Contains(query, "$1,") {
							t.Error("batch did not restart placeholder numbering")
						}
						rows += strings.Count(query, "), (") + 1
					}
					if rows != count {
						t.Errorf("statements contain %d rows, want %d", rows, count)
					}
				})
			}
		}
	}
}

func TestPivotAttachBudget_SQLite(t *testing.T) {
	for _, operation := range []string{"Attach", "Sync"} {
		for _, callerTx := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/transaction=%t", operation, callerTx), func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				initPivotAttachBudgetDB(t, db)
				exercisePivotAttachBudget(t, db, operation, callerTx)
			})
		}
	}
}

func initPivotAttachBudgetDB(t *testing.T, db *sql.DB) {
	t.Helper()
	if _, err := db.Exec(`CREATE TEMP TABLE failure_parents(id INTEGER PRIMARY KEY);
		CREATE TEMP TABLE failure_links(parent_id INTEGER,child_id INTEGER CHECK(child_id>0),label TEXT,UNIQUE(parent_id,child_id));
		CREATE TEMP TABLE pivot_attach_outer(id INTEGER PRIMARY KEY);
		INSERT INTO failure_parents VALUES(1),(2);
		INSERT INTO failure_links VALUES(1,999999,'original'),(2,999999,'other parent')`); err != nil {
		t.Fatal(err)
	}
}

func exercisePivotAttachBudget(t *testing.T, db *sql.DB, operation string, callerTx bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ids := make([]any, 32768)
	for i := range ids {
		ids[i] = i + 1
	}
	data := map[any]map[string]any{1: {"label": "metadata"}}
	q := New[failureParent]().SetDB(db)
	run := func(q *Model[failureParent]) error {
		if operation == "Attach" {
			return q.Attach(ctx, failureParentEntity(), "Peers", ids, data)
		}
		return q.Sync(ctx, failureParentEntity(), "Peers", ids, data)
	}
	var err error
	if callerTx {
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
	} else {
		err = run(q)
	}
	if err != nil {
		t.Fatal(err)
	}
	want := len(ids)
	if operation == "Attach" {
		want++
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM failure_links WHERE parent_id=1").Scan(&count); err != nil || count != want {
		t.Fatalf("associations=%d want=%d err=%v", count, want, err)
	}
	var label string
	if err := db.QueryRowContext(ctx, "SELECT label FROM failure_links WHERE parent_id=1 AND child_id=1").Scan(&label); err != nil || label != "metadata" {
		t.Fatalf("metadata lost: label=%q err=%v", label, err)
	}
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM failure_links WHERE parent_id=2 AND label='other parent'").Scan(&count); err != nil || count != 1 {
		t.Fatalf("other parent's association changed: count=%d err=%v", count, err)
	}
}

func TestPivotAttachBudget_RollsBackLaterBatch(t *testing.T) {
	for _, callerTx := range []bool{false, true} {
		t.Run(fmt.Sprintf("transaction=%t", callerTx), func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			initPivotAttachBudgetDB(t, db)
			exercisePivotAttachRollback(t, db, 16384, callerTx)
		})
	}
}

func exercisePivotAttachRollback(t *testing.T, db *sql.DB, rows int, callerTx bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ids := make([]any, rows)
	for i := range ids {
		ids[i] = i + 1
	}
	ids[len(ids)-1] = 0 // The last batch must fail its CHECK after earlier inserts.
	q := New[failureParent]().SetDB(db)
	var err error
	if callerTx {
		tx, beginErr := db.BeginTx(ctx, nil)
		if beginErr != nil {
			t.Fatal(beginErr)
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, "INSERT INTO pivot_attach_outer VALUES(1)"); err != nil {
			t.Fatal(err)
		}
		err = q.WithTx(&Tx{Tx: tx}).Attach(ctx, failureParentEntity(), "Peers", ids, nil)
		if _, e := tx.ExecContext(ctx, "INSERT INTO pivot_attach_outer VALUES(2)"); e != nil {
			t.Fatalf("Attach left the caller's transaction unusable: %v", e)
		}
		if e := tx.Commit(); e != nil {
			t.Fatal(e)
		}
	} else {
		err = q.Attach(ctx, failureParentEntity(), "Peers", ids, nil)
	}
	if err == nil || !isCheckViolation(strings.ToLower(err.Error())) {
		t.Errorf("expected the last batch's CHECK error, got %v", err)
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM failure_links WHERE parent_id=1").Scan(&count); err != nil || count != 1 {
		t.Errorf("failed Attach left partial rows: count=%d err=%v", count, err)
	}
	if callerTx {
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM pivot_attach_outer").Scan(&count); err != nil || count != 2 {
			t.Errorf("Attach rolled back unrelated caller work: count=%d err=%v", count, err)
		}
	}
}

func TestPostgres_PivotAttachBudget(t *testing.T) {
	dsn := os.Getenv("ZORM_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("ZORM_POSTGRES_DSN is not set")
	}
	for _, driverName := range []string{"pgx", "postgres"} {
		for _, operation := range []string{"Attach", "Sync", "rollback"} {
			for _, callerTx := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/transaction=%t", driverName, operation, callerTx), func(t *testing.T) {
					db, err := sql.Open(driverName, dsn)
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					initPivotAttachBudgetDB(t, db)
					if operation == "rollback" {
						exercisePivotAttachRollback(t, db, 32768, callerTx)
					} else {
						exercisePivotAttachBudget(t, db, operation, callerTx)
					}
				})
			}
		}
	}
}
