package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"reflect"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type scannerKeyParent struct {
	ID              int
	OwnerID         sql.NullInt64
	Children, Peers []*scannerKeyChild
	Owner, Profile  *scannerKeyChild
}

func (scannerKeyParent) TableName() string { return "scanner_key_parents" }
func (scannerKeyParent) ChildrenRelation() HasMany[scannerKeyChild] {
	return HasMany[scannerKeyChild]{ForeignKey: "parent_id"}
}
func (scannerKeyParent) ProfileRelation() HasOne[scannerKeyChild] {
	return HasOne[scannerKeyChild]{ForeignKey: "parent_id"}
}
func (scannerKeyParent) OwnerRelation() BelongsTo[scannerKeyChild] {
	return BelongsTo[scannerKeyChild]{ForeignKey: "owner_id"}
}
func (scannerKeyParent) PeersRelation() BelongsToMany[scannerKeyChild] {
	return BelongsToMany[scannerKeyChild]{PivotTable: "scanner_key_links", ForeignKey: "parent_id", RelatedKey: "child_id", LocalKey: "owner_id"}
}

type scannerKeyChild struct {
	ID       int
	ParentID sql.NullInt64
	Owner    *scannerKeyParent
}

func (scannerKeyChild) TableName() string { return "scanner_key_children" }
func (scannerKeyChild) OwnerRelation() BelongsTo[scannerKeyParent] {
	return BelongsTo[scannerKeyParent]{ForeignKey: "parent_id"}
}

func TestRelations_ScannerKeysMatchDatabaseValues(t *testing.T) {
	for _, relation := range []string{"Children", "Profile", "Owner", "Peers", "Children.Owner"} {
		for _, mode := range []string{"eager", "lazy", "dynamic", "transaction"} {
			t.Run(relation+"/"+mode, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE scanner_key_parents(id INTEGER PRIMARY KEY,owner_id INTEGER);
					CREATE TABLE scanner_key_children(id INTEGER PRIMARY KEY,parent_id INTEGER);
					CREATE TABLE scanner_key_links(parent_id INTEGER,child_id INTEGER);
					INSERT INTO scanner_key_parents VALUES(1,10),(2,NULL),(0,0);
					INSERT INTO scanner_key_children VALUES(10,1),(11,NULL),(0,0);
					INSERT INTO scanner_key_links VALUES(10,10),(0,0)`); err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				q := New[scannerKeyParent]().SetDB(db).OrderBy("id", "ASC")
				if mode == "eager" || mode == "transaction" {
					q.With(relation)
				}
				var parents []*scannerKeyParent
				read := func(m *Model[scannerKeyParent]) error { var err error; parents, err = m.Get(ctx); return err }
				if mode == "transaction" {
					err = q.Transaction(ctx, func(tx *Tx) error { return read(q.WithTx(tx)) })
				} else {
					err = read(q)
				}
				if err != nil {
					t.Fatal(err)
				}
				if mode == "lazy" {
					err = q.LoadSlice(ctx, parents, relation)
				}
				if mode == "dynamic" {
					boxed := make([]any, len(parents))
					for i, p := range parents {
						boxed[i] = p
					}
					err = q.loadRelationsDynamic(ctx, boxed, reflect.TypeFor[scannerKeyParent](), []string{relation})
				}
				if err != nil {
					t.Fatal(err)
				}
				for _, p := range parents {
					defer ClearOriginals(p)
					var children []*scannerKeyChild
					switch relation {
					case "Children", "Children.Owner":
						children = p.Children
					case "Profile":
						if p.Profile != nil {
							children = []*scannerKeyChild{p.Profile}
						}
					case "Owner":
						if p.Owner != nil {
							children = []*scannerKeyChild{p.Owner}
						}
					case "Peers":
						children = p.Peers
					}
					if p.ID == 2 {
						if len(children) != 0 {
							t.Error("SQL NULL key matched a relation")
						}
						continue
					}
					wantID := 10
					if p.ID == 0 {
						wantID = 0
					}
					if len(children) != 1 || children[0].ID != wantID {
						t.Errorf("parent %d lost valid scanner key relation: %v", p.ID, children)
						continue
					}
					defer ClearOriginals(children[0])
					if relation == "Children.Owner" {
						if children[0].Owner == nil || children[0].Owner.ID != p.ID {
							t.Error("nested scanner key did not match")
						} else {
							defer ClearOriginals(children[0].Owner)
						}
					}
				}
			})
		}
	}
}

type scannerStringKey string

func (k scannerStringKey) Value() (driver.Value, error) { return string(k), nil }
func (scannerStringKey) String() string                 { return "display label" }

func TestRelationKeys_NormalizeNullableAndValuerWrappers(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, pair := range [][2]any{
		{sql.NullInt64{Int64: 10, Valid: true}, int64(10)},
		{sql.NullInt64{Int64: 0, Valid: true}, int64(0)},
		{sql.NullInt64{Int64: 10}, nil},
		{sql.NullString{String: "key", Valid: true}, "key"},
		{sql.NullBool{Bool: true, Valid: true}, true},
		{sql.NullFloat64{Float64: 1.5, Valid: true}, float64(1.5)},
		{sql.NullTime{Time: at, Valid: true}, at},
		{sql.Null[int64]{V: 10, Valid: true}, int64(10)},
		{&sql.NullInt64{Int64: 10, Valid: true}, int64(10)},
		{(*sql.NullInt64)(nil), nil},
		{scannerStringKey("key"), "key"},
	} {
		if got, want := anyToKeyString(pair[0]), anyToKeyString(pair[1]); got != want {
			t.Errorf("%T normalized to %q, want %q", pair[0], got, want)
		}
	}
}
