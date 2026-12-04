package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func TestWhereHasInvalidConstraints_BlockTerminals(t *testing.T) {
	for _, input := range []any{
		map[string]any{"id": 999}, "id = 999", 42, struct{}{},
		emptyConstraintMethods{}, wrongConstraintMethods{},
		(*Model[terminalGuardChild])(nil), (*ScalarQuery[int])(nil),
		(func(*Model[terminalGuardChild]))(nil), func(int) {},
	} {
		t.Run(fmt.Sprintf("%T", input), func(t *testing.T) {
			defer func() {
				if p := recover(); p != nil {
					t.Errorf("invalid constraints panicked: %v", p)
				}
			}()
			calls := 0
			db := openFailureDB(t, &failureDB{onExec: func(string) { calls++ }, query: func(string) (driver.Rows, error) { calls++; return &failureRows{columns: []string{"id"}}, nil }})
			q := New[terminalGuardParent]().SetDB(db).WhereHas("Children", input)
			if !errors.Is(q.GetBuildErr(), ErrInvalidRelation) {
				t.Errorf("missing deferred error: %v", q.GetBuildErr())
			}
			ctx := context.Background()
			for _, run := range []func() error{
				func() error { _, err := q.Get(ctx); return err },
				func() error { _, err := q.Count(ctx); return err },
				func() error { return q.Delete(ctx) },
				func() error { return q.UpdateMany(ctx, map[string]any{"id": 999}) },
			} {
				if err := run(); !errors.Is(err, ErrInvalidRelation) {
					t.Errorf("terminal accepted invalid constraints: %v", err)
				}
			}
			if calls != 0 {
				t.Errorf("invalid constraints reached DB %d times", calls)
			}
		})
	}
}

type validConstraintMethods struct{}

func (validConstraintMethods) GetWheres() []string { return []string{"AND id = ?"} }
func (validConstraintMethods) GetArgs() []any      { return []any{10} }

func TestWhereHasInvalidConstraints_ValidControls(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE terminal_parents(id INTEGER PRIMARY KEY);
		CREATE TABLE terminal_children(id INTEGER PRIMARY KEY,parent_id INTEGER);
		INSERT INTO terminal_parents VALUES(1),(2),(3);
		INSERT INTO terminal_children VALUES(10,1),(20,2)`); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		constraint any
		count      int
	}{
		{"nil", nil, 2},
		{"callback", func(q *Model[terminalGuardChild]) { q.Where("id", 10) }, 1},
		{"builder", New[terminalGuardChild]().Where("id", 10), 1},
		{"empty builder", New[terminalGuardChild](), 2},
		{"compatible interface", validConstraintMethods{}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := New[terminalGuardParent]().SetDB(db).OrderBy("id", "ASC").WhereHas("Children", tc.constraint).Get(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range rows {
				defer ClearOriginals(row)
			}
			if len(rows) != tc.count || rows[0].ID != 1 {
				t.Errorf("wrong correlated results: %v", rows)
			}
		})
	}
}
