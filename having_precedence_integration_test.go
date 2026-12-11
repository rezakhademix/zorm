package zorm

import (
	"context"
	"database/sql"
	"reflect"
	"testing"
)

func TestHavingPrecedence_ChainedClauses(t *testing.T) {
	for _, mode := range []string{"direct", "cached", "transaction", "cte"} {
		for _, shape := range []string{"or-first", "or-last", "literal", "parenthesized", "between", "three-clauses"} {
			t.Run(mode+"/"+shape, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE having_precedence (id INTEGER PRIMARY KEY, name TEXT, value INTEGER);
					INSERT INTO having_precedence VALUES (1,'A',10),(2,'B',20),(3,'C',10)`); err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				model := New[saveItem]().SetDB(db).Table("having_precedence").Select("name").
					GroupBy("name").OrderBy("name", "ASC").Where("id", ">", 0)
				scalar := Query[string]().SetDB(db).Table("having_precedence").Select("name").
					GroupBy("name").OrderBy("name", "ASC").Where("id", ">", 0)
				clauses := []string{"SUM(value) >= ? OR COUNT(*) >= ?", "SUM(value) < ?"}
				args := [][]any{{10, 100}, {15}}
				switch shape {
				case "or-last":
					clauses[0], clauses[1] = clauses[1], clauses[0]
					args[0], args[1] = args[1], args[0]
					clauses[1] = "COUNT(*) >= ? OR SUM(value) >= ?"
					args[1] = []any{100, 10}
				case "literal":
					clauses = []string{"SUM(value) >= 10 OR COUNT(*) >= 100", "SUM(value) < 15"}
					args = [][]any{nil, nil}
				case "parenthesized":
					clauses[0] = "(SUM(value) >= ? OR COUNT(*) >= ?)"
				case "between":
					clauses[1] = "SUM(value) BETWEEN ? AND ?"
					args[1] = []any{5, 15}
				case "three-clauses":
					clauses = append(clauses, "COUNT(*) = ? OR SUM(value) = ?")
					args = append(args, []any{1, 999})
				}
				wantArgs := []any{0}
				for i, clause := range clauses {
					model.Having(clause, args[i]...)
					scalar.Having(clause, args[i]...)
					wantArgs = append(wantArgs, args[i]...)
				}
				_, printedArgs := model.Print()
				if !reflect.DeepEqual(printedArgs, wantArgs) {
					t.Fatalf("model args=%v, want %v", printedArgs, wantArgs)
				}
				_, printedArgs = scalar.Print()
				if !reflect.DeepEqual(printedArgs, wantArgs) {
					t.Fatalf("scalar args=%v, want %v", printedArgs, wantArgs)
				}
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					model.WithStmtCache(cache)
				}
				run := func(model *Model[saveItem], scalar *ScalarQuery[string]) error {
					rows, err := model.Get(ctx)
					if err != nil {
						return err
					}
					names := make([]string, 0, len(rows))
					for _, row := range rows {
						defer ClearOriginals(row)
						names = append(names, row.Name)
					}
					if !reflect.DeepEqual(names, []string{"A", "C"}) {
						t.Errorf("model groups=%v, want [A C]", names)
					}
					values, err := scalar.Get(ctx)
					if err != nil {
						return err
					}
					if !reflect.DeepEqual(values, []string{"A", "C"}) {
						t.Errorf("scalar groups=%v, want [A C]", values)
					}
					// B satisfies the first OR branch but fails the second clause.
					exists, err := model.Clone().Where("name", "B").Exists(ctx)
					if err == nil && exists {
						t.Error("Exists admitted a group rejected by a later HAVING")
					}
					return err
				}
				switch mode {
				case "transaction":
					err = model.Transaction(ctx, func(tx *Tx) error { return run(model.WithTx(tx), scalar.WithTx(tx)) })
				case "cte":
					rows, readErr := New[saveItem]().SetDB(db).WithCTE("eligible", model).Table("eligible").OrderBy("name", "ASC").Get(ctx)
					err = readErr
					names := make([]string, 0, len(rows))
					for _, row := range rows {
						defer ClearOriginals(row)
						names = append(names, row.Name)
					}
					if !reflect.DeepEqual(names, []string{"A", "C"}) {
						t.Errorf("CTE groups=%v, want [A C]", names)
					}
				default:
					err = run(model, scalar)
				}
				if err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestHavingPrecedence_UngroupedExists(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE having_precedence (value INTEGER); INSERT INTO having_precedence VALUES (20)`); err != nil {
		t.Fatal(err)
	}
	for _, projection := range [][]string{nil, {"SUM(value) AS value"}} {
		q := New[saveItem]().SetDB(db).Table("having_precedence").Select(projection...).
			Having("SUM(value) >= ? OR COUNT(*) >= ?", 10, 100).Having("SUM(value) < ?", 15)
		if exists, err := q.Exists(context.Background()); err != nil || exists {
			t.Errorf("projection=%v: Exists=%v err=%v, want false", projection, exists, err)
		}
	}
}
