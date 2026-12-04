package zorm

import (
	"context"
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type manyTableParent struct {
	ID         int
	Code, Name string
}

func (manyTableParent) TableName() string { return "many_table_parents" }
func (manyTableParent) TagsRelation() BelongsToMany[manyTableChild] {
	return BelongsToMany[manyTableChild]{PivotTable: "many_table_links", ForeignKey: "parent_code", RelatedKey: "child_code", LocalKey: "code", RelatedPK: "code", Table: "many_table_archive_children"}
}
func (p manyTableParent) AliasedRelation() BelongsToMany[manyTableChild] {
	r := p.TagsRelation()
	r.Table += " AS archived"
	return r
}
func (p manyTableParent) PointerTagsRelation() *BelongsToMany[manyTableChild] {
	r := p.TagsRelation()
	return &r
}
func (p manyTableParent) DefaultTagsRelation() BelongsToMany[manyTableChild] {
	r := p.TagsRelation()
	r.Table = ""
	return r
}

type manyTableChild struct {
	ID   int
	Code string
}

func (manyTableChild) TableName() string { return "many_table_active_children" }

func TestManyToManyWhereHasTable_ReadsAndWrites(t *testing.T) {
	for _, relation := range []string{"Tags", "Aliased", "PointerTags", "DefaultTags"} {
		for _, constraint := range []string{"none", "callback", "builder"} {
			for _, mode := range []string{"direct", "cached", "transaction"} {
				for _, operation := range []string{"Get", "Count", "Delete", "UpdateMany"} {
					t.Run(relation+"/"+constraint+"/"+mode+"/"+operation, func(t *testing.T) {
						db, err := sql.Open("sqlite3", ":memory:")
						if err != nil {
							t.Fatal(err)
						}
						defer db.Close()
						db.SetMaxOpenConns(1)
						if _, err := db.Exec(`CREATE TABLE many_table_parents(id INTEGER PRIMARY KEY,code TEXT,name TEXT);
							CREATE TABLE many_table_active_children(id INTEGER PRIMARY KEY,code TEXT);
							CREATE TABLE many_table_archive_children(id INTEGER PRIMARY KEY,code TEXT);
							CREATE TABLE many_table_links(parent_code TEXT,child_code TEXT);
							INSERT INTO many_table_parents VALUES(1,'A','first'),(2,'B','second'),(3,'C','third');
							INSERT INTO many_table_active_children VALUES(20,'Y');
							INSERT INTO many_table_archive_children VALUES(10,'X');
							INSERT INTO many_table_links VALUES('A','X'),('B','Y'),('C','Z')`); err != nil {
							t.Fatal(err)
						}
						ctx := context.Background()
						wantID, code := 1, "X"
						if relation == "DefaultTags" {
							wantID, code = 2, "Y"
						}
						var scope any
						if constraint == "callback" {
							scope = func(child *Model[manyTableChild]) { child.Where(child.TableName()+".code", code) }
						}
						if constraint == "builder" {
							scope = New[manyTableChild]().Where("code", code)
						}
						q := New[manyTableParent]().SetDB(db).WhereHas(relation, scope)
						if mode == "cached" {
							cache := NewStmtCache(8)
							defer cache.Close()
							q.WithStmtCache(cache)
						}
						run := func(q *Model[manyTableParent]) error {
							switch operation {
							case "Get":
								rows, err := q.Get(ctx)
								if err != nil {
									return err
								}
								for _, row := range rows {
									defer ClearOriginals(row)
								}
								if len(rows) != 1 || rows[0].ID != wantID {
									t.Errorf("wrong relation rows: %v, want ID %d", rows, wantID)
								}
							case "Count":
								count, err := q.Clone().Where("id", wantID).Count(ctx)
								if err != nil {
									return err
								}
								if count != 1 {
									t.Errorf("count=%d, want 1", count)
								}
							case "Delete":
								if err := q.Delete(ctx); err != nil {
									return err
								}
							case "UpdateMany":
								if err := q.UpdateMany(ctx, map[string]any{"name": "changed"}); err != nil {
									return err
								}
							}
							for id, original := range map[int]string{1: "first", 2: "second", 3: "third"} {
								var count int
								want := 1
								name := original
								if id == wantID {
									if operation == "Delete" {
										want = 0
									}
									if operation == "UpdateMany" {
										name = "changed"
									}
								}
								if err := q.queryerForWrite().QueryRowContext(ctx, "SELECT COUNT(*) FROM many_table_parents WHERE id=? AND name=?", id, name).Scan(&count); err != nil {
									return err
								}
								if count != want {
									t.Errorf("ID %d: matching rows=%d, want %d; operation affected wrong parent", id, count, want)
								}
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
	}
}
