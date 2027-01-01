package zorm_test

import (
	"context"
	"errors"
	"testing"

	"github.com/rezakhademix/zorm"
)

type qualifiedItem struct {
	ID   int
	Name string
	N    int
}

func TestQualifiedLookupAssignment(t *testing.T) { checkQualifiedLookupAssignment(t, "sqlite3") }

func TestPostgres_QualifiedLookupAssignment(t *testing.T) {
	postgresDrivers(t, checkQualifiedLookupAssignment)
}

func checkQualifiedLookupAssignment(t *testing.T, driver string) {
	pk := "INTEGER PRIMARY KEY"
	if driver != "sqlite3" {
		pk = "SERIAL PRIMARY KEY"
	}
	db := regressionDB(t, driver,
		"CREATE TEMP TABLE items(id "+pk+",name TEXT UNIQUE,n INTEGER)",
	)
	ctx := context.Background()
	q := zorm.New[qualifiedItem]().SetDB(db).Table("items")
	for _, tc := range []struct {
		name string
		op   func(context.Context, map[string]any, map[string]any) (*qualifiedItem, error)
		want int
	}{{"first", q.FirstOrCreate, 1}, {"update", q.UpdateOrCreate, 2}} {
		t.Run(tc.name, func(t *testing.T) {
			attrs := map[string]any{"items.name": tc.name}
			vals := map[string]any{"items.n": 1}
			row, err := tc.op(ctx, attrs, vals)
			if err != nil || row.Name != tc.name || row.N != 1 {
				t.Fatalf("created %+v, err=%v", row, err)
			}
			vals["items.n"] = 2
			again, err := tc.op(ctx, attrs, vals)
			if err != nil || again.ID != row.ID || again.N != tc.want {
				t.Fatalf("repeated %+v, err=%v", again, err)
			}
			var n int
			if err := db.QueryRow("SELECT n FROM items WHERE name=$1", tc.name).Scan(&n); err != nil || n != tc.want {
				t.Fatalf("stored n=%d err=%v", n, err)
			}
			if attrs["items.name"] != tc.name || vals["items.n"] != 2 {
				t.Fatal("input map changed")
			}
		})
	}
	for _, vals := range []map[string]any{{"items.n": 2, "n": 1}, {"other.n": 2}, {"items.id": 99}} {
		if _, err := q.UpdateOrCreate(ctx, map[string]any{"name": "first"}, vals); !errors.Is(err, zorm.ErrInvalidModel) {
			t.Errorf("accepted %v: %v", vals, err)
		}
	}
}
