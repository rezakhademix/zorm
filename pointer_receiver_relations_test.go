package zorm

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type pointerReceiverParent struct {
	ID, OwnerID, SubjectID                 int
	Kind                                   string
	Children, Peers, Photos, ValueChildren []*pointerReceiverChild
	One, Owner, Photo                      *pointerReceiverChild
	Subject                                any            `zorm:"-"`
	Attributes                             map[string]any `zorm:"-"`
	FindRuns                               int            `zorm:"-"`
}

func (pointerReceiverParent) TableName() string { return "pointer_receiver_parents" }
func (*pointerReceiverParent) ChildrenRelation() HasMany[pointerReceiverChild] {
	return HasMany[pointerReceiverChild]{ForeignKey: "parent_id"}
}
func (*pointerReceiverParent) OneRelation() HasOne[pointerReceiverChild] {
	return HasOne[pointerReceiverChild]{ForeignKey: "parent_id"}
}
func (*pointerReceiverParent) OwnerRelation() BelongsTo[pointerReceiverChild] {
	return BelongsTo[pointerReceiverChild]{ForeignKey: "owner_id"}
}
func (*pointerReceiverParent) PeersRelation() BelongsToMany[pointerReceiverChild] {
	return BelongsToMany[pointerReceiverChild]{PivotTable: "pointer_receiver_links", ForeignKey: "parent_id", RelatedKey: "child_id"}
}
func (*pointerReceiverParent) BareLinks() BelongsToMany[pointerReceiverChild] {
	return (&pointerReceiverParent{}).PeersRelation()
}
func (*pointerReceiverParent) PhotosRelation() MorphMany[pointerReceiverChild] {
	return MorphMany[pointerReceiverChild]{Type: "owner_type", ID: "owner_id"}
}
func (*pointerReceiverParent) PhotoRelation() MorphOne[pointerReceiverChild] {
	return MorphOne[pointerReceiverChild]{Type: "owner_type", ID: "owner_id"}
}
func (*pointerReceiverParent) SubjectRelation() MorphTo[any] {
	return MorphTo[any]{Type: "kind", ID: "subject_id", TypeMap: map[string]any{"child": pointerReceiverChild{}}}
}
func (pointerReceiverParent) ValueChildrenRelation() HasMany[pointerReceiverChild] {
	return HasMany[pointerReceiverChild]{ForeignKey: "parent_id"}
}
func (p *pointerReceiverParent) AfterFind(context.Context) error { p.FindRuns++; return nil }
func (*pointerReceiverParent) GetLabel() string                  { return "parent" }

type pointerReceiverChild struct {
	ID, ParentID, OwnerID int
	OwnerType             string
	Descendants           []*pointerReceiverChild
	FindRuns              int `zorm:"-"`
}

func (pointerReceiverChild) TableName() string { return "pointer_receiver_children" }
func (*pointerReceiverChild) DescendantsRelation() HasMany[pointerReceiverChild] {
	return HasMany[pointerReceiverChild]{ForeignKey: "parent_id"}
}
func (c *pointerReceiverChild) AfterFind(context.Context) error { c.FindRuns++; return nil }

func TestPointerReceiverRelations_AllKindsAndLoadingPaths(t *testing.T) {
	ctx := context.Background()
	for _, relation := range []string{"Children", "One", "Owner", "Peers", "Photos", "Photo", "Subject", "ValueChildren", "Children.Descendants"} {
		for _, mode := range []string{"eager", "cached", "transaction", "Load", "LoadSlice"} {
			t.Run(relation+"/"+mode, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE pointer_receiver_parents(id INTEGER PRIMARY KEY, owner_id INTEGER, subject_id INTEGER, kind TEXT);
					CREATE TABLE pointer_receiver_children(id INTEGER PRIMARY KEY, parent_id INTEGER, owner_id INTEGER, owner_type TEXT);
					CREATE TABLE pointer_receiver_links(parent_id INTEGER, child_id INTEGER);
					INSERT INTO pointer_receiver_parents VALUES(1,10,10,'child');
					INSERT INTO pointer_receiver_children VALUES(10,1,1,'pointerReceiverParent'),(100,10,0,'');
					INSERT INTO pointer_receiver_links VALUES(1,10)`); err != nil {
					t.Fatal(err)
				}
				m := New[pointerReceiverParent]().SetDB(db)
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					m.WithStmtCache(cache)
				}
				if mode != "Load" && mode != "LoadSlice" {
					m.With(relation)
				}
				var parent *pointerReceiverParent
				read := func(q *Model[pointerReceiverParent]) error { var err error; parent, err = q.Find(ctx, 1); return err }
				if mode == "transaction" {
					err = m.Transaction(ctx, func(tx *Tx) error { return read(m.WithTx(tx)) })
				} else {
					err = read(m)
				}
				if err != nil {
					t.Fatal(err)
				}
				defer ClearOriginals(parent)
				if mode == "Load" {
					err = m.Load(ctx, parent, relation)
				}
				if mode == "LoadSlice" {
					err = m.LoadSlice(ctx, []*pointerReceiverParent{parent}, relation)
				}
				if err != nil {
					t.Fatal(err)
				}
				if parent.FindRuns != 1 || parent.Attributes["label"] != "parent" {
					t.Fatalf("hook/accessor method indices changed: %+v", parent)
				}
				var children []*pointerReceiverChild
				switch relation {
				case "Children", "Children.Descendants":
					children = parent.Children
				case "One":
					children = []*pointerReceiverChild{parent.One}
				case "Owner":
					children = []*pointerReceiverChild{parent.Owner}
				case "Peers":
					children = parent.Peers
				case "Photos":
					children = parent.Photos
				case "Photo":
					children = []*pointerReceiverChild{parent.Photo}
				case "Subject":
					if child, ok := parent.Subject.(*pointerReceiverChild); ok {
						children = []*pointerReceiverChild{child}
					}
				case "ValueChildren":
					children = parent.ValueChildren
				}
				if len(children) != 1 || children[0] == nil || children[0].ID != 10 || children[0].FindRuns != 1 {
					t.Fatalf("wrong related rows: %v", children)
				}
				defer ClearOriginals(children[0])
				if relation == "Children.Descendants" {
					if len(children[0].Descendants) != 1 || children[0].Descendants[0].ID != 100 {
						t.Fatal("pointer nested relation was not loaded")
					}
					defer ClearOriginals(children[0].Descendants[0])
				}
			})
		}
	}
}

func TestPointerReceiverRelations_PivotsCallbacksAndMetadata(t *testing.T) {
	ctx := context.Background()
	for _, relation := range []string{"Peers", "PeersRelation", "BareLinks"} {
		t.Run(relation, func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			if _, err := db.Exec(`CREATE TABLE pointer_receiver_parents(id INTEGER PRIMARY KEY, owner_id INTEGER, subject_id INTEGER, kind TEXT);
				CREATE TABLE pointer_receiver_children(id INTEGER PRIMARY KEY, parent_id INTEGER, owner_id INTEGER, owner_type TEXT);
				CREATE TABLE pointer_receiver_links(parent_id INTEGER, child_id INTEGER);
				INSERT INTO pointer_receiver_parents VALUES(1,10,10,'child');
				INSERT INTO pointer_receiver_children VALUES(10,1,1,'pointerReceiverParent')`); err != nil {
				t.Fatal(err)
			}
			m := New[pointerReceiverParent]().SetDB(db)
			parent := &pointerReceiverParent{ID: 1}
			if err := m.Attach(ctx, parent, relation, []any{10}, nil); err != nil {
				t.Fatal(err)
			}
			if err := m.Detach(ctx, parent, relation, []any{10}); err != nil {
				t.Fatal(err)
			}
			if err := m.Sync(ctx, parent, relation, []any{10}, nil); err != nil {
				t.Fatal(err)
			}
			abort := errors.New("rollback pointer pivot")
			if err := m.Transaction(ctx, func(tx *Tx) error {
				if err := m.WithTx(tx).Detach(ctx, parent, relation, nil); err != nil {
					return err
				}
				return abort
			}); !errors.Is(err, abort) {
				t.Fatal(err)
			}
			var count int
			if err := db.QueryRow("SELECT COUNT(*) FROM pointer_receiver_links").Scan(&count); err != nil || count != 1 {
				t.Fatalf("pivot rollback: %d %v", count, err)
			}
			loaded, err := m.Clone().WithCallback("Children", func(child *Model[pointerReceiverChild]) { child.Where("id", 10) }).Find(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			defer ClearOriginals(loaded)
			if len(loaded.Children) != 1 {
				t.Fatal("pointer callback relation not loaded")
			}
			defer ClearOriginals(loaded.Children[0])
			if n, err := m.WhereHas("Children", nil).Count(ctx); err != nil || n != 1 {
				t.Fatalf("WhereHas: %d %v", n, err)
			}
		})
	}
	info := ParseModel[pointerReceiverParent]()
	ptr := reflect.TypeFor[*pointerReceiverParent]()
	for name, index := range info.RelationMethods {
		if ptr.Method(index).Name != name {
			t.Errorf("cached index for %s selects %s", name, ptr.Method(index).Name)
		}
	}
}
