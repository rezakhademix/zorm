package zorm_test

import (
	"context"
	"errors"
	"testing"

	"github.com/rezakhademix/zorm"
)

type resultParent struct {
	ID       int
	N        int
	Children []*resultChild
}

type resultChild struct {
	ID       int
	ParentID int
	N        int
}

func (resultParent) ChildrenRelation() zorm.HasMany[resultChild] {
	return zorm.HasMany[resultChild]{ForeignKey: "parent_id"}
}

func TestWhereHasCallbackResults(t *testing.T) { checkWhereHasCallbackResults(t, "sqlite3") }

func TestPostgres_WhereHasCallbackResults(t *testing.T) {
	postgresDrivers(t, checkWhereHasCallbackResults)
}

func checkWhereHasCallbackResults(t *testing.T, driver string) {
	db := regressionDB(t, driver,
		"CREATE TEMP TABLE result_parents(id INTEGER PRIMARY KEY,n INTEGER)",
		"CREATE TEMP TABLE result_childs(id INTEGER PRIMARY KEY,parent_id INTEGER,n INTEGER)",
		"INSERT INTO result_parents VALUES (1,0),(2,0)",
		"INSERT INTO result_childs VALUES (1,1,1),(2,2,2)",
	)
	ctx := context.Background()
	type query = zorm.Model[resultChild]
	for _, callback := range []any{
		func(q *query) *query { return q.Clone().Where("n", 1) },
		func(q *query) error { return errors.New("stop") },
		func(q *query) (*query, error) { return q, nil },
	} {
		m := zorm.New[resultParent]().SetDB(db).WhereHas("Children", callback)
		if !errors.Is(m.GetBuildErr(), zorm.ErrInvalidRelation) {
			t.Errorf("accepted %T", callback)
		}
		if err := m.Clone().UpdateMany(ctx, map[string]any{"n": 9}); !errors.Is(err, zorm.ErrInvalidRelation) {
			t.Errorf("%T update: %v", callback, err)
		}
		if err := m.Delete(ctx); !errors.Is(err, zorm.ErrInvalidRelation) {
			t.Errorf("%T delete: %v", callback, err)
		}
	}
	m := zorm.New[resultParent]().SetDB(db)
	if err := m.Clone().WhereHas("Children", func(q *query) { q.Where("n", 1) }).UpdateMany(ctx, map[string]any{"n": 3}); err != nil {
		t.Fatal(err)
	}
	rows, err := m.OrderBy("id", "asc").Get(ctx)
	if err != nil || len(rows) != 2 || rows[0].N != 3 || rows[1].N != 0 {
		t.Fatalf("expected only first parent updated, rows=%v err=%v", rows, err)
	}
}
