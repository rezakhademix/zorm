package zorm_test

import (
	"context"
	"errors"
	"testing"

	"github.com/rezakhademix/zorm"
)

type tinyKey struct {
	ID   int8
	Name string
}

type rejectedID int64

var errRejectedID = errors.New("rejected primary key")

func (*rejectedID) Scan(any) error { return errRejectedID }

type scannerKey struct {
	ID   rejectedID
	Name string
}

func TestCreateReturningRollback(t *testing.T) { checkCreateReturningRollback(t, "sqlite3") }

func TestPostgres_CreateReturningRollback(t *testing.T) {
	postgresDrivers(t, checkCreateReturningRollback)
}

func checkCreateReturningRollback(t *testing.T, driver string) {
	pk := "INTEGER PRIMARY KEY"
	if driver != "sqlite3" {
		pk = "SERIAL PRIMARY KEY"
	}
	db := regressionDB(t, driver,
		"CREATE TEMP TABLE tiny_keys(id "+pk+", name TEXT)",
		"INSERT INTO tiny_keys VALUES(126,'seed')",
	)
	if driver != "sqlite3" {
		if _, err := db.Exec("ALTER SEQUENCE tiny_keys_id_seq RESTART WITH 127"); err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	q := zorm.New[tinyKey]().SetDB(db)
	ok := &tinyKey{Name: "max"}
	if err := q.Create(ctx, ok); err != nil || ok.ID != 127 || !zorm.IsTracked(ok) {
		t.Fatalf("boundary %+v, %v", ok, err)
	}
	defer zorm.ClearOriginals(ok)
	for _, mode := range []string{"direct", "cached", "transaction", "lookup", "scanner"} {
		t.Run(mode, func(t *testing.T) {
			row := &tinyKey{Name: mode}
			var err error
			switch mode {
			case "cached":
				cache := zorm.NewStmtCache(2)
				defer cache.Close()
				err = q.Clone().WithStmtCache(cache).Create(ctx, row)
			case "transaction":
				err = q.Transaction(ctx, func(tx *zorm.Tx) error { return q.WithTx(tx).Create(ctx, row) })
			case "lookup":
				_, err = q.FirstOrCreate(ctx, map[string]any{"name": mode}, nil)
			case "scanner":
				err = zorm.New[scannerKey]().SetDB(db).Table("tiny_keys").Create(ctx, &scannerKey{Name: mode})
				if !errors.Is(err, errRejectedID) {
					t.Fatalf("scanner error %v", err)
				}
			default:
				err = q.Create(ctx, row)
			}
			if err == nil || zorm.IsTracked(row) {
				t.Fatalf("unexpected success or tracking: %v", err)
			}
			var count int
			if err := db.QueryRow("SELECT count(*) FROM tiny_keys WHERE name=$1", mode).Scan(&count); err != nil || count != 0 {
				t.Fatalf("rows after failed scan=%d, err=%v", count, err)
			}
		})
	}
}
