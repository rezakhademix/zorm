package zorm

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type publicRelationGuardParent struct {
	ID       int
	Children []*publicRelationGuardChild
}

func (publicRelationGuardParent) TableName() string { return "public_relation_parents" }
func (publicRelationGuardParent) ChildrenRelation() HasMany[publicRelationGuardChild] {
	return HasMany[publicRelationGuardChild]{ForeignKey: "parent_id"}
}
func (publicRelationGuardParent) ValuePeers() BelongsToMany[publicRelationGuardChild] {
	return BelongsToMany[publicRelationGuardChild]{PivotTable: "public_relation_links", ForeignKey: "parent_id", RelatedKey: "child_id"}
}
func (*publicRelationGuardParent) PointerPeersRelation() *BelongsToMany[publicRelationGuardChild] {
	config := (publicRelationGuardParent{}).ValuePeers()
	return &config
}
func (publicRelationGuardParent) NeedsArg(int) BelongsToMany[publicRelationGuardChild] {
	panic("invalid method called")
}
func (publicRelationGuardParent) Variadic(...int) BelongsToMany[publicRelationGuardChild] {
	panic("invalid method called")
}
func (publicRelationGuardParent) NoReturns() { panic("invalid method called") }
func (publicRelationGuardParent) ManyReturns() (BelongsToMany[publicRelationGuardChild], error) {
	panic("invalid method called")
}
func (publicRelationGuardParent) WrongReturn() string                                 { panic("invalid method called") }
func (publicRelationGuardParent) NilConfig() *BelongsToMany[publicRelationGuardChild] { return nil }
func (publicRelationGuardParent) NilInterface() Relation                              { return nil }
func (publicRelationGuardParent) TypedNil() Relation {
	return (*BelongsToMany[publicRelationGuardChild])(nil)
}
func (publicRelationGuardParent) ScalarConfig() invalidScalarRelation { return 1 }

type invalidScalarRelation int

func (invalidScalarRelation) RelationType() RelationType            { return RelationBelongsToMany }
func (invalidScalarRelation) NewRelated() any                       { return &publicRelationGuardChild{} }
func (invalidScalarRelation) NewModel(context.Context, *sql.DB) any { return nil }

type publicRelationGuardChild struct{ ID, ParentID int }

func (publicRelationGuardChild) TableName() string { return "public_relation_children" }

func TestPublicRelations_InvalidMethodsReturnErrors(t *testing.T) {
	for _, operation := range []string{"Get", "Load", "Attach", "Detach", "Sync"} {
		for _, relation := range []string{"Missing", "NeedsArg", "Variadic", "NoReturns", "ManyReturns", "WrongReturn", "NilConfig", "NilInterface", "TypedNil", "ScalarConfig"} {
			t.Run(operation+"/"+relation, func(t *testing.T) {
				defer func() {
					if p := recover(); p != nil {
						t.Errorf("invalid relation panicked: %v", p)
					}
				}()
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if _, err := db.Exec(`CREATE TABLE public_relation_parents(id INTEGER PRIMARY KEY);
					CREATE TABLE public_relation_children(id INTEGER PRIMARY KEY,parent_id INTEGER);
					CREATE TABLE public_relation_links(parent_id INTEGER,child_id INTEGER);
					INSERT INTO public_relation_parents VALUES(1); INSERT INTO public_relation_links VALUES(1,10)`); err != nil {
					t.Fatal(err)
				}
				q := New[publicRelationGuardParent]().SetDB(db)
				parent := &publicRelationGuardParent{ID: 1}
				ctx := context.Background()
				switch operation {
				case "Get":
					_, err = q.With(relation).Get(ctx)
				case "Load":
					err = q.Load(ctx, parent, relation)
				case "Attach":
					err = q.Attach(ctx, parent, relation, []any{20}, nil)
				case "Detach":
					err = q.Detach(ctx, parent, relation, nil)
				case "Sync":
					err = q.Sync(ctx, parent, relation, []any{20}, nil)
				}
				if !errors.Is(err, ErrInvalidRelation) && !errors.Is(err, ErrRelationNotFound) {
					t.Errorf("invalid relation did not return a relation error: %v", err)
				}
				var count int
				if err := db.QueryRow("SELECT COUNT(*) FROM public_relation_links WHERE child_id=10").Scan(&count); err != nil || count != 1 {
					t.Errorf("invalid pivot changed data: count=%d err=%v", count, err)
				}
			})
		}
	}
}

func TestPublicRelations_NilEntitiesAndEmptySlices(t *testing.T) {
	for _, operation := range []string{"Load", "LoadSlice", "LoadMorph", "Attach", "Detach", "Sync"} {
		t.Run(operation, func(t *testing.T) {
			defer func() {
				if p := recover(); p != nil {
					t.Errorf("nil input panicked: %v", p)
				}
			}()
			ctx := context.Background()
			q := New[publicRelationGuardParent]().SetDB(nil)
			parent := &publicRelationGuardParent{ID: 1, Children: []*publicRelationGuardChild{{ID: 9}}}
			var err error
			switch operation {
			case "Load":
				err = q.Load(ctx, nil, "Children")
			case "LoadSlice":
				err = q.LoadSlice(ctx, []*publicRelationGuardParent{parent, nil}, "Children")
			case "LoadMorph":
				err = q.LoadMorph(ctx, []*publicRelationGuardParent{parent, nil}, "Children", nil)
			case "Attach":
				err = q.Attach(ctx, nil, "ValuePeers", []any{10}, nil)
			case "Detach":
				err = q.Detach(ctx, nil, "ValuePeers", nil)
			case "Sync":
				err = q.Sync(ctx, nil, "ValuePeers", nil, nil)
			}
			if !errors.Is(err, ErrNilPointer) {
				t.Errorf("nil entity returned %v", err)
			}
			if len(parent.Children) != 1 || parent.Children[0].ID != 9 {
				t.Error("nil slice entry mutated valid entities")
			}
		})
	}
	q := New[publicRelationGuardParent]().SetDB(nil)
	if err := q.LoadSlice(context.Background(), nil, "Children"); err != nil {
		t.Errorf("empty load slice: %v", err)
	}
	if err := q.LoadMorph(context.Background(), nil, "Children", nil); err != nil {
		t.Errorf("empty morph slice: %v", err)
	}
}

func TestPublicRelations_ValidPointerAndValueConfigurations(t *testing.T) {
	for _, relation := range []string{"ValuePeers", "PointerPeers", "PointerPeersRelation"} {
		t.Run(relation, func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			if _, err := db.Exec(`CREATE TABLE public_relation_parents(id INTEGER PRIMARY KEY);
				CREATE TABLE public_relation_children(id INTEGER PRIMARY KEY,parent_id INTEGER);
				CREATE TABLE public_relation_links(parent_id INTEGER,child_id INTEGER);
				INSERT INTO public_relation_parents VALUES(1); INSERT INTO public_relation_children VALUES(10,1)`); err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			q := New[publicRelationGuardParent]().SetDB(db)
			parent := &publicRelationGuardParent{ID: 1}
			if err := q.Attach(ctx, parent, relation, []any{10}, nil); err != nil {
				t.Fatal(err)
			}
			if err := q.Transaction(ctx, func(tx *Tx) error { return q.WithTx(tx).Sync(ctx, parent, relation, []any{10}, nil) }); err != nil {
				t.Fatal(err)
			}
			if err := q.Detach(ctx, parent, relation, nil); err != nil {
				t.Fatal(err)
			}
			if err := q.Load(ctx, parent, "Children"); err != nil {
				t.Fatal(err)
			}
			if len(parent.Children) != 1 || parent.Children[0].ID != 10 {
				t.Fatal("normal root relation changed")
			}
			defer ClearOriginals(parent.Children[0])
		})
	}
}
