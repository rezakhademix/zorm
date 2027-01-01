package zorm_test

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/rezakhademix/zorm"
)

type keyRow struct {
	ID   int
	Name string
}

type wrappedID int

func (k wrappedID) Value() (driver.Value, error) { return int64(k), nil }

func TestUpdateManyByKeyCollisions(t *testing.T) { checkUpdateManyByKeyCollisions(t, "sqlite3") }

func TestPostgres_UpdateManyByKeyCollisions(t *testing.T) {
	postgresDrivers(t, checkUpdateManyByKeyCollisions)
}

func checkUpdateManyByKeyCollisions(t *testing.T, driver string) {
	db := regressionDB(t, driver,
		"CREATE TEMP TABLE key_rows(id INTEGER PRIMARY KEY,name TEXT)",
		"INSERT INTO key_rows VALUES(1,'old'),(2,'old')",
	)
	ctx := context.Background()
	q := zorm.New[keyRow]().SetDB(db)
	large := map[any]string{int64(1): "b"}
	for i := 1; i <= 501; i++ {
		large[i] = "a"
	}
	a, b := 1, 1
	for _, updates := range []any{
		map[any]string{1: "a", int64(1): "b"},
		map[any]string{uint(1): "a", wrappedID(1): "b"},
		map[any]string{1: "a", float64(1): "b"},
		map[*int]string{&a: "a", &b: "b"}, large,
	} {
		if err := q.UpdateManyByKey(ctx, "id", "name", updates); !errors.Is(err, zorm.ErrInvalidModel) {
			t.Errorf("accepted %T: %v", updates, err)
		}
		var count int
		if err := db.QueryRow("SELECT count(*) FROM key_rows WHERE name='old'").Scan(&count); err != nil || count != 2 {
			t.Fatalf("changed data, untouched=%d err=%v", count, err)
		}
	}
	if err := q.UpdateManyByKey(ctx, "id", "name", map[any]string{int(1): "a", int64(2): "b"}); err != nil {
		t.Fatal(err)
	}
	rows, err := q.OrderBy("id", "asc").Get(ctx)
	if err != nil || len(rows) != 2 || rows[0].Name != "a" || rows[1].Name != "b" {
		t.Fatalf("distinct keys: %v err=%v", rows, err)
	}
}
