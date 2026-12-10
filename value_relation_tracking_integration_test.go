package zorm

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"
)

type valueTrackedChild struct {
	ID         int
	ParentID   int
	ParentType string
	Name       string
	Detail     valueTrackedDetail `zorm:"-"`
}

func (valueTrackedChild) TableName() string { return "value_tracked_children" }
func (c *valueTrackedChild) AfterFind(context.Context) error {
	c.Name = strings.ToUpper(c.Name)
	return nil
}

type valueTrackedParent struct {
	ID       int
	OwnerID  int
	Children []valueTrackedChild
	Child    valueTrackedChild `zorm:"-"`
	Owner    valueTrackedChild `zorm:"-"`
	Peers    []valueTrackedChild
	Photos   []valueTrackedChild
	Photo    valueTrackedChild `zorm:"-"`
}

func (valueTrackedParent) TableName() string { return "value_tracked_parents" }
func (valueTrackedParent) ChildrenRelation() HasMany[valueTrackedChild] {
	return HasMany[valueTrackedChild]{ForeignKey: "parent_id"}
}
func (valueTrackedParent) ChildRelation() HasOne[valueTrackedChild] {
	return HasOne[valueTrackedChild]{ForeignKey: "parent_id"}
}
func (valueTrackedParent) OwnerRelation() BelongsTo[valueTrackedChild] {
	return BelongsTo[valueTrackedChild]{ForeignKey: "owner_id"}
}
func (valueTrackedParent) PeersRelation() BelongsToMany[valueTrackedChild] {
	return BelongsToMany[valueTrackedChild]{PivotTable: "value_tracked_links", ForeignKey: "parent_id", RelatedKey: "child_id"}
}
func (valueTrackedParent) PhotosRelation() MorphMany[valueTrackedChild] {
	return MorphMany[valueTrackedChild]{Type: "parent_type", ID: "parent_id"}
}
func (valueTrackedParent) PhotoRelation() MorphOne[valueTrackedChild] {
	return MorphOne[valueTrackedChild]{Type: "parent_type", ID: "parent_id"}
}

func TestValueRelations_PreserveTracking(t *testing.T) {
	for _, relation := range []string{"Children", "Child", "Owner", "Peers", "Photos", "Photo"} {
		for _, loader := range []string{"eager", "lazy", "dynamic"} {
			for _, mode := range []string{"direct", "cached", "commit", "rollback"} {
				t.Run(relation+"/"+loader+"/"+mode, func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE value_tracked_parents(id INTEGER PRIMARY KEY,owner_id INTEGER);
						CREATE TABLE value_tracked_children(id INTEGER PRIMARY KEY,parent_id INTEGER,parent_type TEXT,name TEXT);
						CREATE TABLE value_tracked_links(parent_id INTEGER,child_id INTEGER);
						INSERT INTO value_tracked_parents VALUES(1,1);
						INSERT INTO value_tracked_children VALUES(1,1,'valueTrackedParent','before'),(2,1,'valueTrackedParent','second');
						INSERT INTO value_tracked_links VALUES(1,1),(1,2)`); err != nil {
						t.Fatal(err)
					}
					ctx := context.Background()
					scope := NewTrackingScope()
					defer scope.Close()
					parents := New[valueTrackedParent]().SetDB(db).WithTrackingScope(scope)
					children := New[valueTrackedChild]().SetDB(db)
					if mode == "cached" {
						cache := NewStmtCache(8)
						defer cache.Close()
						parents.WithStmtCache(cache)
						children.WithStmtCache(cache)
					}
					var loaded []*valueTrackedChild
					abort := errors.New("rollback relation write")
					run := func(tx *Tx) error {
						p, c := parents, children
						if tx != nil {
							p, c = p.WithTx(tx), c.WithTx(tx)
						}
						parent := &valueTrackedParent{ID: 1, OwnerID: 1}
						var err error
						switch loader {
						case "eager":
							parent, err = p.With(relation).Find(ctx, 1)
						case "lazy":
							err = p.Load(ctx, parent, relation)
						case "dynamic":
							err = p.loadRelationsDynamic(ctx, []any{parent}, reflect.TypeFor[valueTrackedParent](), []string{relation})
						}
						if err != nil {
							return err
						}
						field := reflect.ValueOf(parent).Elem().FieldByName(relation)
						if field.Kind() == reflect.Slice {
							if field.Len() != 2 {
								t.Fatalf("got %d related rows, want 2", field.Len())
							}
							for i := 0; i < field.Len(); i++ {
								loaded = append(loaded, field.Index(i).Addr().Interface().(*valueTrackedChild))
							}
						} else {
							loaded = append(loaded, field.Addr().Interface().(*valueTrackedChild))
						}
						for _, child := range loaded {
							if !IsTracked(child) {
								t.Fatalf("loaded value relation %d has no baseline", child.ID)
							}
							original := GetOriginal(child, "name")
							if original != strings.ToLower(child.Name) || !c.IsDirtyField(child, "name") {
								t.Fatalf("hook mutation lost: original=%v current=%q", original, child.Name)
							}
							if err := c.Save(ctx, child); err != nil {
								return err
							}
							if c.IsDirtyField(child, "name") {
								t.Fatal("successful Save left name dirty")
							}
							child.Name = "saved"
							if err := c.Save(ctx, child); err != nil {
								return err
							}
						}
						if mode == "rollback" {
							return abort
						}
						return nil
					}
					if mode == "commit" || mode == "rollback" {
						err = parents.Transaction(ctx, run)
					} else {
						err = run(nil)
					}
					if mode == "rollback" {
						if !errors.Is(err, abort) {
							t.Fatal(err)
						}
						for _, child := range loaded {
							if IsTracked(child) {
								t.Fatal("rolled-back read retained baseline")
							}
						}
					} else if err != nil {
						t.Fatal(err)
					}
					for _, child := range loaded {
						var stored string
						if err := db.QueryRow("SELECT name FROM value_tracked_children WHERE id=?", child.ID).Scan(&stored); err != nil {
							t.Fatal(err)
						}
						if mode != "rollback" && stored != "saved" {
							t.Fatalf("stored %q, want saved", stored)
						}
						if mode == "rollback" && stored != "before" && stored != "second" {
							t.Fatalf("rollback left %q", stored)
						}
					}
					scope.Close()
					for _, child := range loaded {
						if IsTracked(child) {
							t.Fatal("scope.Close retained value relation")
						}
					}
				})
			}
		}
	}
}

type valueTrackedDetail struct {
	ID      int
	ChildID int
	Name    string
}

func (valueTrackedDetail) TableName() string { return "value_tracked_details" }
func (d *valueTrackedDetail) AfterFind(context.Context) error {
	d.Name = strings.ToUpper(d.Name)
	return nil
}
func (valueTrackedChild) DetailRelation() HasOne[valueTrackedDetail] {
	return HasOne[valueTrackedDetail]{ForeignKey: "child_id"}
}

func TestValueRelations_NestedInlineTracking(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE value_tracked_parents(id INTEGER PRIMARY KEY,owner_id INTEGER);
	CREATE TABLE value_tracked_children(id INTEGER PRIMARY KEY,parent_id INTEGER,parent_type TEXT,name TEXT);
	CREATE TABLE value_tracked_details(id INTEGER PRIMARY KEY,child_id INTEGER,name TEXT);
	INSERT INTO value_tracked_parents VALUES(1,1);
	INSERT INTO value_tracked_children VALUES(1,1,'valueTrackedParent','before');
	INSERT INTO value_tracked_details VALUES(1,1,'detail')`); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	scope := NewTrackingScope()
	defer scope.Close()
	parent, err := New[valueTrackedParent]().SetDB(db).WithTrackingScope(scope).With("Children.Detail").Find(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	detail := &parent.Children[0].Detail
	if !IsTracked(detail) || GetOriginal(detail, "name") != "detail" || detail.Name != "DETAIL" {
		t.Fatalf("nested copy lost baseline: tracked=%v original=%v name=%q", IsTracked(detail), GetOriginal(detail, "name"), detail.Name)
	}
	if err := New[valueTrackedDetail]().SetDB(db).Save(ctx, detail); err != nil {
		t.Fatal(err)
	}
	scope.Close()
	if IsTracked(detail) {
		t.Fatal("scope retained nested inline relation")
	}
}
