package zorm

import (
	"context"
	"database/sql"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type havingShorthandRow struct{ Name string }

func (havingShorthandRow) TableName() string { return "having_shorthand_rows" }

func TestHavingShorthand_ModelScalarParity(t *testing.T) {
	for _, mode := range []string{"direct", "cached", "transaction"} {
		for _, tc := range []struct {
			name, expression string
			args             []any
			want             []string
		}{
			{"identifier-in", "origin", []any{"A"}, []string{"A"}},
			{"identifier-is", "having_shorthand_rows.axis", []any{"B"}, []string{"B"}},
			{"identifier-like", "dislike", []any{"C"}, []string{"C"}},
			{"word-like", "name LiKe", []any{"A%"}, []string{"A"}},
			{"word-in-list", "name IN", []any{"B", "C"}, []string{"B", "C"}},
			{"word-in", "name IN", []any{"B"}, []string{"B"}},
			{"word-is", "name IS", []any{"A"}, []string{"A"}},
			{"word-is-not", "name IS NOT", []any{"A"}, []string{"B", "C"}},
			{"count-equals", "COUNT(*)", []any{2}, []string{"A"}},
			{"sum-equals", "SUM(value)", []any{10}, []string{"B"}},
			{"whitespace", "  count(*) \n", []any{2}, []string{"A"}},
			{"greater", "COUNT(*) >", []any{1}, []string{"A"}},
			{"greater-equal", "COUNT(*) >=", []any{1}, []string{"A", "B", "C"}},
			{"not-equal", "COUNT(*) !=", []any{2}, []string{"B", "C"}},
			{"less-greater", "COUNT(*) <>", []any{2}, []string{"B", "C"}},
			{"literal", "COUNT(*) = 2", nil, []string{"A"}},
			{"placeholder", "COUNT(*) = ?", []any{2}, []string{"A"}},
			{"between", "SUM(value) BETWEEN ? AND ?", []any{6, 8}, []string{"A"}},
			{"null-value", "SUM(value)", []any{nil}, []string{}},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE having_shorthand_rows(id INTEGER PRIMARY KEY,name TEXT,value INTEGER,
					origin AS (name), axis AS (name), dislike AS (name));
					INSERT INTO having_shorthand_rows VALUES(1,'A',3),(2,'A',4),(3,'B',10),(4,'C',NULL)`); err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				model := New[havingShorthandRow]().SetDB(db).Select("name").GroupBy("name").OrderBy("name", "ASC").Where("id", ">", 0)
				scalar := Query[string]().SetDB(db).Table("having_shorthand_rows").Select("name").GroupBy("name").OrderBy("name", "ASC").Where("id", ">", 0)
				model.Having(tc.expression, tc.args...)
				scalar.Having(tc.expression, tc.args...)
				modelSQL, modelArgs := model.Print()
				scalarSQL, scalarArgs := scalar.Print()
				if modelSQL != scalarSQL || !reflect.DeepEqual(modelArgs, scalarArgs) {
					t.Errorf("builder mismatch: model=%q %v scalar=%q %v", modelSQL, modelArgs, scalarSQL, scalarArgs)
				}
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					model.WithStmtCache(cache)
				}
				run := func(model *Model[havingShorthandRow], scalar *ScalarQuery[string]) error {
					rows, err := model.Get(ctx)
					if err != nil {
						return err
					}
					names := make([]string, 0, len(rows))
					for _, row := range rows {
						defer ClearOriginals(row)
						names = append(names, row.Name)
					}
					if !reflect.DeepEqual(names, tc.want) {
						t.Errorf("model groups=%v, want %v", names, tc.want)
					}
					values, err := scalar.Get(ctx)
					if err != nil {
						return err
					}
					if !reflect.DeepEqual(values, tc.want) {
						t.Errorf("scalar groups=%v, want %v", values, tc.want)
					}
					return nil
				}
				if mode == "transaction" {
					err = model.Transaction(ctx, func(tx *Tx) error { return run(model.WithTx(tx), scalar.WithTx(tx)) })
				} else {
					err = run(model, scalar)
				}
				if err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
