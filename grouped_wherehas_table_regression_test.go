package zorm

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type groupedWhereHasParent struct {
	ID       int
	Children []*groupedWhereHasChild
}

func (groupedWhereHasParent) TableName() string { return "grouped_wh_parents" }
func (groupedWhereHasParent) ChildrenRelation() HasMany[groupedWhereHasChild] {
	return HasMany[groupedWhereHasChild]{ForeignKey: "parent_id"}
}

type groupedWhereHasChild struct{ ID, ParentID, Score int }

func (groupedWhereHasChild) TableName() string { return "grouped_wh_children" }

func TestGroupedWhereHas_InheritsParentTableScope(t *testing.T) {
	for _, mode := range []string{"direct", "cached", "transaction"} {
		for _, table := range []string{"default", "alias", "override", "CTE"} {
			for _, depth := range []int{1, 2} {
				for _, connector := range []string{"AND", "OR"} {
					t.Run(fmt.Sprintf("%s/%s/depth%d/%s", mode, table, depth, connector), func(t *testing.T) {
						db, err := sql.Open("sqlite3", ":memory:")
						if err != nil {
							t.Fatal(err)
						}
						defer db.Close()
						db.SetMaxOpenConns(1)
						actual := "grouped_wh_parents"
						if table == "override" {
							actual = "grouped_wh_archive"
						}
						if _, err := db.Exec("CREATE TABLE " + actual + `(id INTEGER PRIMARY KEY); INSERT INTO ` + actual + ` VALUES(1),(2),(3);
							CREATE TABLE grouped_wh_children(id INTEGER PRIMARY KEY,parent_id INTEGER,score INTEGER);
							INSERT INTO grouped_wh_children VALUES(10,1,1),(20,2,2)`); err != nil {
							t.Fatal(err)
						}
						q := New[groupedWhereHasParent]().SetDB(db)
						switch table {
						case "alias":
							q.Table(actual + " AS p")
						case "override":
							q.Table(actual)
						case "CTE":
							q.WithCTE("subset", New[groupedWhereHasParent]().SetDB(db).Where("id", ">", 0)).Table("subset AS p")
						}
						if mode == "cached" {
							cache := NewStmtCache(8)
							defer cache.Close()
							q.WithStmtCache(cache)
						}
						group := func(g *Model[groupedWhereHasParent]) {
							if g.TableName() != q.TableName() {
								t.Errorf("group table %q, want %q", g.TableName(), q.TableName())
							}
							filter := func(inner *Model[groupedWhereHasParent]) {
								inner.WhereHas("Children", func(child *Model[groupedWhereHasChild]) { child.Where("score", ">=", 2) })
							}
							if depth == 2 {
								g.Where(filter)
							} else {
								filter(g)
							}
						}
						ref := tableReference(q.TableName())
						want := []int{2}
						if connector == "OR" {
							q.Where(ref+".id", 1).OrWhere(group)
							want = []int{1, 2}
						} else {
							q.Where(ref+".id", ">", 0).Where(group)
						}
						q.OrderBy(ref+".id", "ASC")
						beforeSQL, beforeArgs := q.Print()
						var rows []*groupedWhereHasParent
						read := func(m *Model[groupedWhereHasParent]) error {
							var err error
							rows, err = m.Get(context.Background())
							return err
						}
						if mode == "transaction" {
							err = q.Transaction(context.Background(), func(tx *Tx) error { return read(q.WithTx(tx)) })
						} else {
							err = read(q)
						}
						if err != nil {
							t.Fatal(err)
						}
						ids := make([]int, len(rows))
						for i, row := range rows {
							ids[i] = row.ID
							defer ClearOriginals(row)
						}
						if !reflect.DeepEqual(ids, want) {
							t.Errorf("wrong grouped scope: %v, want %v", ids, want)
						}
						afterSQL, afterArgs := q.Print()
						if beforeSQL != afterSQL || !reflect.DeepEqual(beforeArgs, afterArgs) {
							t.Error("read mutated the receiver")
						}
					})
				}
			}
		}
	}
}
