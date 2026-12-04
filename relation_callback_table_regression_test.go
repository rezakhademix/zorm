package zorm

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type callbackOverrideRoot struct {
	ID      int
	Parents []*callbackOverrideParent
}

func (callbackOverrideRoot) TableName() string { return "callback_override_roots" }
func (callbackOverrideRoot) ParentsRelation() HasMany[callbackOverrideParent] {
	return HasMany[callbackOverrideParent]{ForeignKey: "root_id"}
}

type callbackOverrideParent struct {
	ID, RootID, OwnerID              int
	Children, Aliased, Peers, Images []*callbackOverrideChild
	Profile, Owner, Image            *callbackOverrideChild
}

func (callbackOverrideParent) TableName() string { return "callback_override_parents" }
func (callbackOverrideParent) ChildrenRelation() HasMany[callbackOverrideChild] {
	return HasMany[callbackOverrideChild]{ForeignKey: "parent_id", Table: "callback_archive_children"}
}
func (callbackOverrideParent) AliasedRelation() HasMany[callbackOverrideChild] {
	return HasMany[callbackOverrideChild]{ForeignKey: "parent_id", Table: "callback_archive_children AS archived"}
}
func (callbackOverrideParent) ProfileRelation() HasOne[callbackOverrideChild] {
	return HasOne[callbackOverrideChild]{ForeignKey: "parent_id", Table: "callback_archive_children"}
}
func (callbackOverrideParent) OwnerRelation() BelongsTo[callbackOverrideChild] {
	return BelongsTo[callbackOverrideChild]{ForeignKey: "owner_id", Table: "callback_archive_children"}
}
func (callbackOverrideParent) PeersRelation() BelongsToMany[callbackOverrideChild] {
	return BelongsToMany[callbackOverrideChild]{PivotTable: "callback_override_links", ForeignKey: "parent_id", RelatedKey: "child_id", Table: "callback_archive_children"}
}
func (callbackOverrideParent) ImagesRelation() MorphMany[callbackOverrideChild] {
	return MorphMany[callbackOverrideChild]{Type: "parent_type", ID: "parent_id", Table: "callback_archive_children"}
}
func (callbackOverrideParent) ImageRelation() MorphOne[callbackOverrideChild] {
	return MorphOne[callbackOverrideChild]{Type: "parent_type", ID: "parent_id", Table: "callback_archive_children"}
}

type callbackOverrideChild struct {
	ID, ParentID int
	ParentType   string
	Comments     []*callbackOverrideComment
}

func (callbackOverrideChild) TableName() string { return "callback_active_children" }
func (callbackOverrideChild) CommentsRelation() HasMany[callbackOverrideComment] {
	return HasMany[callbackOverrideComment]{ForeignKey: "child_id"}
}

type callbackOverrideComment struct{ ID, ChildID int }

func (callbackOverrideComment) TableName() string { return "callback_override_comments" }

func TestRelationCallbackTable_OverrideAndNestedScopes(t *testing.T) {
	for _, relation := range []string{"Children", "Aliased", "Profile", "Owner", "Peers", "Images", "Image"} {
		for _, mode := range []string{"eager", "lazy", "dynamic", "nested", "cached", "transaction"} {
			t.Run(relation+"/"+mode, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE callback_override_roots(id INTEGER PRIMARY KEY);
					CREATE TABLE callback_override_parents(id INTEGER PRIMARY KEY,root_id INTEGER,owner_id INTEGER);
					CREATE TABLE callback_active_children(id INTEGER PRIMARY KEY,parent_id INTEGER,parent_type TEXT);
					CREATE TABLE callback_archive_children(id INTEGER PRIMARY KEY,parent_id INTEGER,parent_type TEXT);
					CREATE TABLE callback_override_comments(id INTEGER PRIMARY KEY,child_id INTEGER);
					CREATE TABLE callback_override_links(parent_id INTEGER,child_id INTEGER);
					INSERT INTO callback_override_roots VALUES(1);
					INSERT INTO callback_override_parents VALUES(1,1,10),(2,1,20);
					INSERT INTO callback_active_children VALUES(99,1,'callbackOverrideParent');
					INSERT INTO callback_archive_children VALUES(10,1,'callbackOverrideParent'),(20,2,'callbackOverrideParent');
					INSERT INTO callback_override_comments VALUES(100,10);
					INSERT INTO callback_override_links VALUES(1,10),(2,20)`); err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				calls := 0
				callback := func(child *Model[callbackOverrideChild]) {
					calls++
					if !strings.HasPrefix(child.TableName(), "callback_archive_children") {
						t.Errorf("callback sees wrong table %q", child.TableName())
					}
					child.WhereHas("Comments", func(note *Model[callbackOverrideComment]) { note.Where("id", 100) })
				}
				q := New[callbackOverrideParent]().SetDB(db).OrderBy("id", "ASC")
				var parents []*callbackOverrideParent
				if mode == "nested" {
					root, err := New[callbackOverrideRoot]().SetDB(db).WithCallback("Parents."+relation, callback).First(ctx)
					if err != nil {
						t.Fatal(err)
					}
					defer ClearOriginals(root)
					parents = root.Parents
				} else {
					if mode != "lazy" && mode != "dynamic" {
						q.WithCallback(relation, callback)
					}
					if mode == "cached" {
						cache := NewStmtCache(8)
						defer cache.Close()
						q.WithStmtCache(cache)
					}
					run := func(q *Model[callbackOverrideParent]) error { var err error; parents, err = q.Get(ctx); return err }
					if mode == "transaction" {
						err = q.Transaction(ctx, func(tx *Tx) error { return run(q.WithTx(tx)) })
					} else {
						err = run(q)
					}
					if err != nil {
						t.Fatal(err)
					}
					if mode == "lazy" || mode == "dynamic" {
						q.WithCallback(relation, callback)
						if mode == "lazy" {
							err = q.LoadSlice(ctx, parents)
						} else {
							boxed := make([]any, len(parents))
							for i, p := range parents {
								boxed[i] = p
							}
							err = q.loadRelationsDynamic(ctx, boxed, reflect.TypeFor[callbackOverrideParent](), []string{relation})
						}
						if err != nil {
							t.Fatal(err)
						}
					}
				}
				if calls != 1 || len(parents) != 2 {
					t.Fatalf("callbacks=%d parents=%d", calls, len(parents))
				}
				for _, p := range parents {
					defer ClearOriginals(p)
					field := reflect.ValueOf(p).Elem().FieldByName(relation)
					var children []*callbackOverrideChild
					if field.Kind() == reflect.Slice {
						children = field.Interface().([]*callbackOverrideChild)
					} else if !field.IsNil() {
						children = []*callbackOverrideChild{field.Interface().(*callbackOverrideChild)}
					}
					if p.ID == 1 {
						if len(children) != 1 || children[0].ID != 10 {
							t.Errorf("filtered archive row missing: %v", children)
						}
					} else if len(children) != 0 {
						t.Errorf("unmatched child bypassed predicate: %v", children)
					}
					for _, child := range children {
						defer ClearOriginals(child)
					}
				}
			})
		}
	}
}
