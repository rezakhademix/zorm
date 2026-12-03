package zorm

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type nestedValidationParent struct {
	ID       int
	Children []*nestedValidationChild
}

func (nestedValidationParent) TableName() string { return "nested_validation_parents" }
func (nestedValidationParent) ChildrenRelation() HasMany[nestedValidationChild] {
	return HasMany[nestedValidationChild]{ForeignKey: "parent_id"}
}

type nestedValidationChild struct {
	ID, ParentID            int
	Grandchildren, Pointers []*nestedValidationChild
}

func (nestedValidationChild) TableName() string { return "nested_validation_children" }
func (nestedValidationChild) GrandchildrenRelation() HasMany[nestedValidationChild] {
	return HasMany[nestedValidationChild]{ForeignKey: "parent_id"}
}
func (nestedValidationChild) PointersRelation() *HasMany[nestedValidationChild] {
	return &HasMany[nestedValidationChild]{ForeignKey: "parent_id"}
}
func (*nestedValidationChild) AfterFind(context.Context) error { return nil }
func (nestedValidationChild) NeedsArg(int) HasMany[nestedValidationChild] {
	panic("invalid method invoked")
}
func (nestedValidationChild) NoReturn() { panic("invalid method invoked") }
func (nestedValidationChild) ManyReturns() (HasMany[nestedValidationChild], error) {
	panic("invalid method invoked")
}
func (nestedValidationChild) WrongReturn() string                        { panic("invalid method invoked") }
func (nestedValidationChild) NilConfig() *HasMany[nestedValidationChild] { return nil }
func (nestedValidationChild) NilRelation() Relation                      { return nil }

func TestNestedRelations_InvalidMethodsReturnErrors(t *testing.T) {
	for _, prefix := range []string{"Children.", "Children.Grandchildren."} {
		for _, name := range []string{"Missing", "AfterFind", "TableName", "NeedsArg", "NoReturn", "ManyReturns", "WrongReturn", "NilConfig", "NilRelation"} {
			t.Run(prefix+name, func(t *testing.T) {
				defer func() {
					if p := recover(); p != nil {
						t.Errorf("invalid nested relation panicked: %v", p)
					}
				}()
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if _, err := db.Exec(`CREATE TABLE nested_validation_parents(id INTEGER PRIMARY KEY);
					CREATE TABLE nested_validation_children(id INTEGER PRIMARY KEY, parent_id INTEGER);
					INSERT INTO nested_validation_parents VALUES(1);
					INSERT INTO nested_validation_children VALUES(10,1),(100,10)`); err != nil {
					t.Fatal(err)
				}
				_, err = New[nestedValidationParent]().SetDB(db).With(prefix + name).Get(context.Background())
				want := ErrInvalidRelation
				if name == "Missing" {
					want = ErrRelationNotFound
				}
				if !errors.Is(err, want) {
					t.Errorf("got %v, want %v", err, want)
				}
			})
		}
	}
}

func TestNestedRelations_ValidValueAndPointerConfigurations(t *testing.T) {
	for _, relation := range []string{"Grandchildren", "Pointers"} {
		for _, mode := range []string{"direct", "cached", "transaction"} {
			t.Run(relation+"/"+mode, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE nested_validation_parents(id INTEGER PRIMARY KEY);
					CREATE TABLE nested_validation_children(id INTEGER PRIMARY KEY, parent_id INTEGER);
					INSERT INTO nested_validation_parents VALUES(1);
					INSERT INTO nested_validation_children VALUES(10,1),(100,10)`); err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				q := New[nestedValidationParent]().SetDB(db).With("Children." + relation)
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					q.WithStmtCache(cache)
				}
				var rows []*nestedValidationParent
				read := func(m *Model[nestedValidationParent]) error { var err error; rows, err = m.Get(ctx); return err }
				if mode == "transaction" {
					err = q.Transaction(ctx, func(tx *Tx) error { return read(q.WithTx(tx)) })
				} else {
					err = read(q)
				}
				if err != nil || len(rows) != 1 || len(rows[0].Children) != 1 {
					t.Fatalf("root relation: %v %v", rows, err)
				}
				defer ClearOriginals(rows[0])
				child := rows[0].Children[0]
				defer ClearOriginals(child)
				grandchildren := child.Grandchildren
				if relation == "Pointers" {
					grandchildren = child.Pointers
				}
				if len(grandchildren) != 1 || grandchildren[0].ID != 100 {
					t.Fatalf("nested relation: %v", grandchildren)
				}
				defer ClearOriginals(grandchildren[0])
			})
		}
	}
}
