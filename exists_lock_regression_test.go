package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

func TestExistsLock_PreservesRequestedMode(t *testing.T) {
	for _, lock := range []string{"UPDATE", "NO KEY UPDATE", "SHARE", "KEY SHARE"} {
		for _, mode := range []string{"direct", "cached", "transaction", "cached transaction"} {
			t.Run(lock+"/"+mode, func(t *testing.T) {
				db, log := newRecordingDB()
				defer db.Close()
				q := New[saveItem]().SetDB(db).Where("id", 1).Lock(lock)
				if strings.Contains(mode, "cached") {
					cache := NewStmtCache(8)
					defer cache.Close()
					q.WithStmtCache(cache)
				}
				ctx := context.Background()
				run := func(q *Model[saveItem]) error {
					found, err := q.Exists(ctx)
					if err == nil && !found {
						t.Error("locking existence check lost its result")
					}
					return err
				}
				var err error
				if strings.Contains(mode, "transaction") {
					err = q.Transaction(ctx, func(tx *Tx) error { return run(q.WithTx(tx)) })
				} else {
					err = run(q)
				}
				if err != nil {
					t.Fatal(err)
				}
				if query := log.last(); !strings.Contains(query, " FOR "+lock) || !strings.Contains(query, "id = $1") {
					t.Errorf("lost lock or predicate: %s", query)
				}
				if q.limit != 0 || q.lockMode != lock || len(q.wheres) != 1 {
					t.Error("Exists mutated the caller's builder")
				}
			})
		}
	}
}

func TestExistsLock_RejectsGroupingBeforeQuery(t *testing.T) {
	for _, shape := range []string{"group", "having", "projected group", "projected having"} {
		t.Run(shape, func(t *testing.T) {
			db, log := newRecordingDB()
			defer db.Close()
			q := New[saveItem]().SetDB(db).Lock("UPDATE")
			if strings.Contains(shape, "group") {
				q.GroupBy("id")
			} else {
				q.Having("COUNT(*) > ?", 0)
			}
			if strings.Contains(shape, "projected") {
				q.Select("COUNT(*) AS total")
			}
			if _, err := q.Exists(context.Background()); !errors.Is(err, ErrInvalidModel) {
				t.Errorf("grouped locking check should fail explicitly: %v", err)
			}
			if len(log.all()) != 0 {
				t.Error("invalid lock combination reached the database")
			}
		})
	}
}

func TestExistsLock_RoutesToPrimaryAndPreservesReadErrors(t *testing.T) {
	for _, outcome := range []string{"found", "absent", "error"} {
		t.Run(outcome, func(t *testing.T) {
			var query string
			failure := &failureDB{columns: []string{"id"}, query: func(sql string) (driver.Rows, error) {
				query = sql
				if outcome == "error" {
					return nil, errDatabaseFailure
				}
				count := 0
				if outcome == "found" {
					count = 1
				}
				return &recordingRows{remaining: count}, nil
			}}
			primary := openFailureDB(t, failure)
			replica := openFailureDB(t, &failureDB{queryErr: errors.New("replica must not be used")})
			oldResolver := GetGlobalResolver()
			ConfigureDBResolver(WithPrimary(primary), WithReplicas(replica))
			defer globalResolver.Store(oldResolver)
			found, err := New[saveItem]().UseReplica(0).Lock("UPDATE").Exists(context.Background())
			if outcome == "error" {
				if !errors.Is(err, errDatabaseFailure) {
					t.Errorf("query failure was lost: %v", err)
				}
			} else if err != nil || found != (outcome == "found") {
				t.Errorf("found=%t err=%v", found, err)
			}
			if !strings.Contains(query, "FOR UPDATE") {
				t.Errorf("primary did not receive a locking query: %s", query)
			}
		})
	}
}

func TestPostgres_ExistsLockBlocksConcurrentWrites(t *testing.T) {
	dsn := os.Getenv("ZORM_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("ZORM_POSTGRES_DSN is not set")
	}
	for _, driverName := range []string{"pgx", "postgres"} {
		t.Run(driverName, func(t *testing.T) {
			db, err := sql.Open(driverName, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(2)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := db.ExecContext(ctx, `CREATE TABLE zorm_exists_lock_rows(id INTEGER PRIMARY KEY,name TEXT);
				INSERT INTO zorm_exists_lock_rows VALUES(1,'before')`); err != nil {
				t.Fatal(err)
			}
			defer db.Exec("DROP TABLE zorm_exists_lock_rows")
			first, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer first.Rollback()
			found, err := New[saveItem]().SetDB(db).Table("zorm_exists_lock_rows").WithTx(&Tx{Tx: first}).Where("id", 1).Lock("UPDATE").Exists(ctx)
			if err != nil || !found {
				t.Fatalf("locking Exists: found=%t err=%v", found, err)
			}
			second, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer second.Rollback()
			if _, err := second.ExecContext(ctx, "SET LOCAL lock_timeout='100ms'"); err != nil {
				t.Fatal(err)
			}
			_, err = second.ExecContext(ctx, "UPDATE zorm_exists_lock_rows SET name='blocked' WHERE id=1")
			if getSQLState(err) != "55P03" {
				t.Errorf("concurrent write was not blocked by the row lock: %v", err)
			}
			if err := second.Rollback(); err != nil {
				t.Fatal(err)
			}
			if err := first.Commit(); err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(ctx, "UPDATE zorm_exists_lock_rows SET name='after' WHERE id=1"); err != nil {
				t.Fatalf("lock remained after commit: %v", err)
			}
		})
	}
}
