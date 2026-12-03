package zorm

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type orAttributeRecord struct {
	ID    int
	Name  string
	Value int
}

func (orAttributeRecord) TableName() string { return "or_attribute_records" }

func TestOrWhere_AttributeSetsStayConjunctive(t *testing.T) {
	ctx := context.Background()
	for _, form := range []string{"map", "struct", "pointer", "scalar"} {
		for _, mode := range []string{"direct", "cached", "transaction"} {
			for _, operation := range []string{"read", "update", "delete"} {
				if form == "scalar" && operation != "read" {
					continue
				}
				t.Run(form+"/"+mode+"/"+operation, func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE or_attribute_records(id INTEGER PRIMARY KEY,name TEXT,value INTEGER);
						INSERT INTO or_attribute_records VALUES(1,'A',10),(2,'B',20),(3,'C',999),(4,'B',999)`); err != nil {
						t.Fatal(err)
					}
					m := New[orAttributeRecord]().SetDB(db)
					if mode == "cached" {
						cache := NewStmtCache(8)
						defer cache.Close()
						m.WithStmtCache(cache)
					}
					run := func(q *Model[orAttributeRecord], tx *Tx) error {
						if form == "scalar" {
							s := Query[int]().SetDB(db).Table("or_attribute_records").Select("id").Where("id", 1).OrWhere(map[string]any{"name": "B", "value": 999}).OrderBy("id", "ASC")
							if tx != nil {
								s.WithTx(tx)
							}
							ids, err := s.Get(ctx)
							if err == nil && !reflect.DeepEqual(ids, []int{1, 4}) {
								t.Errorf("wrong scalar scope: %v", ids)
							}
							return err
						}
						q.Where("id", 1)
						switch form {
						case "map":
							q.OrWhere(map[string]any{"name": "B", "value": 999})
						case "struct":
							q.OrWhere(orAttributeRecord{Name: "B", Value: 999})
						case "pointer":
							q.OrWhere(&orAttributeRecord{Name: "B", Value: 999})
						}
						switch operation {
						case "update":
							return q.UpdateMany(ctx, map[string]any{"value": -1})
						case "delete":
							return q.Delete(ctx)
						default:
							rows, err := q.OrderBy("id", "ASC").Get(ctx)
							ids := make([]int, len(rows))
							for i, row := range rows {
								ids[i] = row.ID
								defer ClearOriginals(row)
							}
							if err == nil && !reflect.DeepEqual(ids, []int{1, 4}) {
								t.Errorf("wrong model scope: %v", ids)
							}
							return err
						}
					}
					if mode == "transaction" {
						err = m.Transaction(ctx, func(tx *Tx) error { return run(m.WithTx(tx), tx) })
					} else {
						err = run(m, nil)
					}
					if err != nil {
						t.Fatal(err)
					}
					if operation != "read" {
						var untouched int
						if err := db.QueryRow("SELECT COUNT(*) FROM or_attribute_records WHERE id IN (2,3) AND value IN (20,999)").Scan(&untouched); err != nil {
							t.Fatal(err)
						}
						if untouched != 2 {
							t.Errorf("write affected unrelated rows: untouched=%d", untouched)
						}
					}
				})
			}
		}
	}
}

func TestOrWhere_AttributeGroupEdges(t *testing.T) {
	for _, attributes := range []map[string]any{{}, {"name": "B"}, {"name": "B", "value": 0}, {"name": "B", "value": nil}} {
		model := New[orAttributeRecord]().OrWhere(attributes)
		scalar := Query[int]().Table("or_attribute_records").Select("id").OrWhere(attributes)
		modelSQL, modelArgs := model.Print()
		scalarSQL, scalarArgs := scalar.Print()
		if !reflect.DeepEqual(modelArgs, scalarArgs) || model.GetBuildErr() != nil || scalar.buildErr != nil {
			t.Errorf("builders disagree: %s %v; %s %v", modelSQL, modelArgs, scalarSQL, scalarArgs)
		}
		if len(attributes) > 1 && (!strings.Contains(modelSQL, "(name = $1 AND value = $2)") || !strings.Contains(scalarSQL, "(name = $1 AND value = $2)")) {
			t.Errorf("first OR attribute set was not grouped: %s; %s", modelSQL, scalarSQL)
		}
	}
	invalid := New[orAttributeRecord]().Where("id", 1).OrWhere(map[string]any{"name;bad": 1})
	if err := invalid.Delete(context.Background()); !errors.Is(err, ErrInvalidColumnName) {
		t.Errorf("invalid OR map accepted: %v", err)
	}
	q := New[orAttributeRecord]().Where("id", 1).OrWhere(orAttributeRecord{})
	if len(q.wheres) != 1 {
		t.Error("zero-valued struct must remain an empty filter")
	}
}
