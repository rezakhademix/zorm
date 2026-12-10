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

type lateAliasNode struct {
	ID       int
	ParentID *int
	Children []*lateAliasNode
}

func (lateAliasNode) TableName() string { return "late_alias_nodes" }
func (lateAliasNode) ChildrenRelation() HasMany[lateAliasNode] {
	return HasMany[lateAliasNode]{ForeignKey: "parent_id"}
}

func TestWhereHasLateTable(t *testing.T) {
	for _, relation := range []string{"Many", "One", "Owner", "Tags", "ByCode", "MorphMany", "MorphOne"} {
		for _, shape := range []string{"plain", "grouped", "nested callback", "changed twice", "cloned", "archive"} {
			for _, mode := range []string{"direct", "cached", "transaction"} {
				t.Run(relation+"/"+shape+"/"+mode, func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE hook_identity_parents(id INTEGER PRIMARY KEY,root_id INTEGER,code TEXT,owner_id INTEGER,target_id INTEGER,target_type TEXT);
						CREATE TABLE hook_identity_archive(id INTEGER PRIMARY KEY,root_id INTEGER,code TEXT,owner_id INTEGER,target_id INTEGER,target_type TEXT);
						CREATE TABLE hook_identity_children(id INTEGER PRIMARY KEY,parent_id INTEGER,parent_code TEXT,morph_id INTEGER,morph_type TEXT,name TEXT);
						CREATE TABLE hook_identity_links(parent_id INTEGER,child_id INTEGER);
						CREATE TABLE hook_identity_leaves(id INTEGER PRIMARY KEY,child_id INTEGER);
						INSERT INTO hook_identity_parents VALUES(1,1,'A',1,1,'child'),(2,2,'B',2,2,'child');
						INSERT INTO hook_identity_archive SELECT * FROM hook_identity_parents;
						INSERT INTO hook_identity_children VALUES(1,1,'A',1,'parent','first'),(2,2,'B',2,'parent','second');
						INSERT INTO hook_identity_links VALUES(1,1),(2,2);
						INSERT INTO hook_identity_leaves VALUES(1,1)`); err != nil {
						t.Fatal(err)
					}
					q := New[relationHookIdentityParent]().SetDB(db)
					callback := func(child *Model[relationHookIdentityChild]) {
						child.Where(child.TableName()+".name", "first")
						if shape == "nested callback" {
							child.WhereHas("Leaves", func(leaf *Model[relationHookIdentityLeaf]) { leaf.WhereIn("id", []any{1}) })
						}
					}
					if shape == "grouped" {
						q.Where(func(group *Model[relationHookIdentityParent]) { group.WhereHas(relation, callback) })
					} else {
						q.WhereHas(relation, callback)
					}
					if shape == "changed twice" {
						q.Table("hook_identity_parents AS earlier")
					}
					if shape == "cloned" {
						q = q.Clone()
					}
					if shape == "archive" {
						q.Table("hook_identity_archive AS p")
					} else {
						q.Table("hook_identity_parents AS p")
					}
					q.WhereIn("p.id", []any{1, 2})
					if mode == "cached" {
						cache := NewStmtCache(8)
						defer cache.Close()
						q.WithStmtCache(cache)
					}
					ctx := context.Background()
					run := func(q *Model[relationHookIdentityParent]) error {
						rows, err := q.Get(ctx)
						if err != nil {
							return err
						}
						for _, row := range rows {
							defer ClearOriginals(row)
						}
						if len(rows) != 1 || rows[0].ID != 1 {
							t.Errorf("late alias returned wrong parents: %v", rows)
						}
						count, err := q.Count(ctx)
						if err != nil {
							return err
						}
						if count != 1 {
							t.Errorf("count=%d, want 1", count)
						}
						exists, err := q.Exists(ctx)
						if err != nil {
							return err
						}
						if !exists {
							t.Error("matching row disappeared")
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

func TestWhereHasLateTable_SelfRelations(t *testing.T) {
	for _, shape := range []string{"plain", "filtered", "nested", "grouped", "cloned"} {
		t.Run(shape, func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Exec("CREATE TABLE late_alias_nodes(id INTEGER PRIMARY KEY,parent_id INTEGER); INSERT INTO late_alias_nodes VALUES(1,NULL),(2,1),(3,2),(4,NULL)"); err != nil {
				t.Fatal(err)
			}
			q := New[lateAliasNode]().SetDB(db)
			var callback any
			want := []int{1, 2}
			if shape == "filtered" {
				callback = func(child *Model[lateAliasNode]) { child.Where(child.TableName()+".id", 2) }
				want = []int{1}
			}
			if shape == "nested" {
				callback = func(child *Model[lateAliasNode]) {
					child.WhereHas("Children", func(grandchild *Model[lateAliasNode]) { grandchild.Where(grandchild.TableName()+".id", 3) })
				}
				want = []int{1}
			}
			if shape == "grouped" {
				q.Where(func(group *Model[lateAliasNode]) { group.WhereHas("Children", callback) })
			} else {
				q.WhereHas("Children", callback)
			}
			if shape == "cloned" {
				q = q.Clone()
			}
			q.Table("late_alias_nodes AS n").OrderBy("n.id", "ASC")
			rows, err := q.Get(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			var ids []int
			for _, row := range rows {
				ids = append(ids, row.ID)
				defer ClearOriginals(row)
			}
			if !reflect.DeepEqual(ids, want) {
				t.Errorf("self relation returned %v, want %v", ids, want)
			}
		})
	}
}

func TestWhereHasLateTable_ScopedWrites(t *testing.T) {
	for _, operation := range []string{"UpdateMany", "Delete"} {
		t.Run(operation, func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Exec(`CREATE TABLE hook_identity_parents(id INTEGER PRIMARY KEY,root_id INTEGER,code TEXT,owner_id INTEGER,target_id INTEGER,target_type TEXT);
				CREATE TABLE hook_identity_children(id INTEGER PRIMARY KEY,parent_id INTEGER,parent_code TEXT,morph_id INTEGER,morph_type TEXT,name TEXT);
				INSERT INTO hook_identity_parents VALUES(1,1,'A',1,1,'child'),(2,2,'B',2,2,'child');INSERT INTO hook_identity_children VALUES(1,1,'A',1,'parent','first')`); err != nil {
				t.Fatal(err)
			}
			q := New[relationHookIdentityParent]().SetDB(db).WhereHas("Many", nil).Table("hook_identity_parents AS p")
			if operation == "UpdateMany" {
				err = q.UpdateMany(context.Background(), map[string]any{"code": "updated"})
			} else {
				err = q.Delete(context.Background())
			}
			if err != nil {
				t.Fatal(err)
			}
			var untouched string
			if err := db.QueryRow("SELECT code FROM hook_identity_parents WHERE id=2").Scan(&untouched); err != nil {
				t.Fatal(err)
			}
			if untouched != "B" {
				t.Error("write escaped relation scope")
			}
			var count int
			if err := db.QueryRow("SELECT COUNT(*) FROM hook_identity_parents WHERE id=1 AND code='A'").Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count != 0 {
				t.Error("scoped write missed matching row")
			}
		})
	}
}

func TestWhereHasLateTable_AliasCollisionIsRejected(t *testing.T) {
	for _, grouped := range []bool{false, true} {
		q := New[lateAliasNode]()
		if grouped {
			q.Where(func(group *Model[lateAliasNode]) { group.WhereHas("Children", nil) })
		} else {
			q.WhereHas("Children", nil)
		}
		// This name is already in use by the previously constructed child scope.
		q.Table("late_alias_nodes AS zorm_related")
		if _, err := q.Get(context.Background()); !errors.Is(err, ErrInvalidModel) {
			t.Errorf("shadowing alias must fail before SQL: %v", err)
		}
	}
}

func TestWhereHasLateTable_ClonePoolAndCallback(t *testing.T) {
	calls := 0
	base := New[lateAliasNode]().WhereHas("Children", func(child *Model[lateAliasNode]) { calls++; child.Where(child.TableName()+".id", 2) })
	first := base.Clone().Table("late_alias_nodes AS first")
	second := base.Clone().Table("late_alias_nodes AS second")
	for _, q := range []*Model[lateAliasNode]{first, second, base} {
		query, args := q.Print()
		if strings.ContainsRune(query, '\x00') || len(args) != 1 || args[0] != 2 {
			t.Errorf("unresolved predicate: %q %v", query, args)
		}
		if err := q.GetBuildErr(); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 {
		t.Errorf("table changes reran callback %d times", calls)
	}
	if base.TableName() != "late_alias_nodes" {
		t.Error("clone changed base table")
	}
	pooled := Acquire[lateAliasNode]().WhereHas("Children", nil)
	pooled.reset()
	if len(pooled.whereHasTables) != 0 {
		t.Error("reset retained child-scope names")
	}
	pooled.Table("late_alias_nodes AS zorm_related")
	if err := pooled.GetBuildErr(); err != nil {
		t.Errorf("reset leaked alias guard: %v", err)
	}
	pooled.Release()
}
