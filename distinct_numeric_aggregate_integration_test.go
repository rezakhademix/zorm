package zorm

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"reflect"
	"testing"
)

func TestDistinctNumericAggregate_ValuesAndScopes(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"direct", "cached", "transaction", "cte", "join", "no-projection"} {
		for _, distinct := range []bool{false, true} {
			name := mode + "/plain"
			if distinct {
				name = mode + "/distinct"
			}
			t.Run(name, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE aggregate_values (id INTEGER PRIMARY KEY, name TEXT, value INTEGER);
					INSERT INTO aggregate_values VALUES (1,'A',10),(2,'B',10),(3,'C',20),(4,'N',NULL),(5,'D',-5),(6,'E',0);
					CREATE TABLE aggregate_links (item_id INTEGER);
					INSERT INTO aggregate_links VALUES (1),(1),(3)`); err != nil {
					t.Fatal(err)
				}
				q := New[saveItem]().SetDB(db).Table("aggregate_values AS v").OrderBy("v.id", "DESC").Limit(1).Offset(1)
				if mode != "no-projection" {
					q.Select("v.value")
				}
				if distinct {
					q.Distinct()
				}
				if mode == "cached" {
					cache := NewStmtCache(16)
					defer cache.Close()
					q.WithStmtCache(cache)
				}
				if mode == "cte" {
					q.WithCTE("eligible", New[saveItem]().SetDB(db).Table("aggregate_values").Where("id", ">", 0)).Table("eligible AS v")
				}
				if mode == "join" {
					q.Join("aggregate_links AS l", "v.id", "=", "l.item_id")
				}
				type aggregateCase struct {
					name           string
					predicate      string
					plain, deduped [4]float64
				}
				checks := []aggregateCase{
					{"duplicates", "v.id <= 3", [4]float64{40, 40.0 / 3, 10, 20}, [4]float64{30, 15, 10, 20}},
					{"empty", "v.id > 99", [4]float64{}, [4]float64{}},
					{"null", "v.id = 4", [4]float64{}, [4]float64{}},
				}
				if mode != "join" {
					checks = append(checks,
						aggregateCase{"all", "v.id > 0", [4]float64{35, 7, -5, 20}, [4]float64{25, 6.25, -5, 20}},
						aggregateCase{"negative-zero", "v.id >= 5", [4]float64{-5, -2.5, -5, 0}, [4]float64{-5, -2.5, -5, 0}},
					)
				}
				operations := []struct {
					name string
					run  func(*Model[saveItem], context.Context, string) (float64, error)
				}{{"Sum", (*Model[saveItem]).Sum}, {"Avg", (*Model[saveItem]).Avg}, {"Min", (*Model[saveItem]).Min}, {"Max", (*Model[saveItem]).Max}}
				run := func(q *Model[saveItem]) error {
					beforeSQL, beforeArgs := q.Print()
					for _, check := range checks {
						for i, operation := range operations {
							want := check.plain[i]
							if distinct {
								want = check.deduped[i]
							}
							got, err := operation.run(q.Clone().Where(check.predicate), ctx, "v.value")
							if err != nil || math.Abs(got-want) > 1e-10 {
								t.Errorf("%s/%s=%v err=%v, want %v", check.name, operation.name, got, err, want)
							}
						}
					}
					afterSQL, afterArgs := q.Print()
					if beforeSQL != afterSQL || !reflect.DeepEqual(beforeArgs, afterArgs) {
						t.Error("aggregate mutated the reusable builder")
					}
					return nil
				}
				if mode == "transaction" {
					err = q.Transaction(ctx, func(tx *Tx) error { return run(q.WithTx(tx)) })
				} else {
					err = run(q)
				}
				if err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestDistinctNumericAggregate_DistinctOnRejectedBeforeDatabase(t *testing.T) {
	q := New[saveItem]().SetDB(nil).DistinctBy("name")
	for _, operation := range []func(context.Context, string) (float64, error){q.Sum, q.Avg, q.Min, q.Max} {
		if _, err := operation(context.Background(), "value"); !errors.Is(err, ErrInvalidModel) {
			t.Errorf("DISTINCT ON should fail explicitly before accessing a DB: %v", err)
		}
	}
}
