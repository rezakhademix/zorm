package zorm

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func TestPointerValuer_StructPredicates(t *testing.T) {
	for _, form := range []string{"value", "pointer", "OR"} {
		for _, mode := range []string{"direct", "cached", "transaction"} {
			t.Run(form+"/"+mode, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE pointer_valuer_records(id INTEGER PRIMARY KEY,data TEXT);
					INSERT INTO pointer_valuer_records VALUES(1,'first'),(2,'second')`); err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				q := New[pointerValuerRecord]().SetDB(db)
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					q.WithStmtCache(cache)
				}
				run := func(q *Model[pointerValuerRecord]) error {
					filter := pointerValuerRecord{Data: pointerDatabaseValue{text: "second"}}
					switch form {
					case "value":
						q.Where(filter)
					case "pointer":
						q.Where(&filter)
					case "OR":
						q.Where("id", 999).OrWhere(filter)
					}
					row, err := q.First(ctx)
					if err != nil {
						return err
					}
					defer ClearOriginals(row)
					if row.ID != 2 || row.Data.text != "second" {
						t.Errorf("wrong filter result: %+v", row)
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

type pointerKeyParent struct {
	ID             pointerDatabaseValue `zorm:"primary"`
	OwnerCode      *pointerDatabaseValue
	SubjectType    string
	SubjectCode    *pointerDatabaseValue
	Children       []*pointerKeyChild
	Profile, Owner *pointerKeyChild
	Peers          []*pointerKeyChild
	Images         []*pointerKeyImage
	Image          *pointerKeyImage
	Subject        any `zorm:"-"`
}

func (pointerKeyParent) TableName() string { return "pointer_key_parents" }
func (pointerKeyParent) ChildrenRelation() HasMany[pointerKeyChild] {
	return HasMany[pointerKeyChild]{ForeignKey: "parent_code"}
}
func (pointerKeyParent) ProfileRelation() HasOne[pointerKeyChild] {
	return HasOne[pointerKeyChild]{ForeignKey: "parent_code"}
}
func (pointerKeyParent) OwnerRelation() BelongsTo[pointerKeyChild] {
	return BelongsTo[pointerKeyChild]{ForeignKey: "owner_code"}
}
func (pointerKeyParent) PeersRelation() BelongsToMany[pointerKeyChild] {
	return BelongsToMany[pointerKeyChild]{PivotTable: "pointer_key_links", ForeignKey: "parent_code", RelatedKey: "child_code"}
}
func (pointerKeyParent) ImagesRelation() MorphMany[pointerKeyImage] {
	return MorphMany[pointerKeyImage]{Type: "parent_type", ID: "parent_code"}
}
func (pointerKeyParent) ImageRelation() MorphOne[pointerKeyImage] {
	return MorphOne[pointerKeyImage]{Type: "parent_type", ID: "parent_code"}
}
func (pointerKeyParent) SubjectRelation() MorphTo[any] {
	return MorphTo[any]{Type: "subject_type", ID: "subject_code", TypeMap: map[string]any{"child": pointerKeyChild{}}}
}

type pointerKeyChild struct {
	ID         pointerDatabaseValue `zorm:"primary"`
	ParentCode pointerDatabaseValue
	Owner      *pointerKeyParent
}

func (pointerKeyChild) TableName() string { return "pointer_key_children" }
func (pointerKeyChild) OwnerRelation() BelongsTo[pointerKeyParent] {
	return BelongsTo[pointerKeyParent]{ForeignKey: "parent_code"}
}

type pointerKeyImage struct {
	ID         int
	ParentCode pointerDatabaseValue
	ParentType string
}

func (pointerKeyImage) TableName() string { return "pointer_key_images" }

func TestPointerValuer_RelationKeys(t *testing.T) {
	for _, relation := range []string{"Children", "Profile", "Owner", "Peers", "Images", "Image", "Subject", "Children.Owner"} {
		for _, mode := range []string{"eager", "lazy", "dynamic", "cached", "transaction"} {
			if relation == "Subject" && mode == "dynamic" {
				continue
			} // Nested MorphTo is unsupported.
			t.Run(relation+"/"+mode, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE pointer_key_parents(id TEXT PRIMARY KEY,owner_code TEXT,subject_type TEXT,subject_code TEXT);
					CREATE TABLE pointer_key_children(id TEXT PRIMARY KEY,parent_code TEXT);
					CREATE TABLE pointer_key_links(parent_code TEXT,child_code TEXT);
					CREATE TABLE pointer_key_images(id INTEGER PRIMARY KEY,parent_code TEXT,parent_type TEXT);
					INSERT INTO pointer_key_parents VALUES('A','10','child','10'),('B','20','child','20'),('C',NULL,'',NULL);
					INSERT INTO pointer_key_children VALUES('10','A'),('20','B');
					INSERT INTO pointer_key_links VALUES('A','10'),('B','20');
					INSERT INTO pointer_key_images VALUES(10,'A','pointerKeyParent'),(20,'B','pointerKeyParent')`); err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				q := New[pointerKeyParent]().SetDB(db).OrderBy("id", "ASC")
				if mode != "lazy" && mode != "dynamic" {
					q.With(relation)
				}
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					q.WithStmtCache(cache)
				}
				var parents []*pointerKeyParent
				run := func(q *Model[pointerKeyParent]) error { var err error; parents, err = q.Get(ctx); return err }
				if mode == "transaction" {
					err = q.Transaction(ctx, func(tx *Tx) error { return run(q.WithTx(tx)) })
				} else {
					err = run(q)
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
					err = q.loadRelationsDynamic(ctx, boxed, reflect.TypeFor[pointerKeyParent](), []string{relation})
				}
				if err != nil {
					t.Fatal(err)
				}
				for i, p := range parents {
					defer ClearOriginals(p)
					var children []*pointerKeyChild
					switch relation {
					case "Children", "Children.Owner":
						children = p.Children
					case "Profile":
						if p.Profile != nil {
							children = []*pointerKeyChild{p.Profile}
						}
					case "Owner":
						if p.Owner != nil {
							children = []*pointerKeyChild{p.Owner}
						}
					case "Peers":
						children = p.Peers
					case "Subject":
						if p.Subject != nil {
							children = []*pointerKeyChild{p.Subject.(*pointerKeyChild)}
						}
					}
					if relation == "Images" || relation == "Image" {
						images := p.Images
						if relation == "Image" && p.Image != nil {
							images = []*pointerKeyImage{p.Image}
						}
						if i == 2 {
							if len(images) != 0 {
								t.Error("unmatched parent received image")
							}
							continue
						}
						if len(images) != 1 || images[0].ID != (i+1)*10 {
							t.Errorf("parent %s lost image: %v", p.ID.text, images)
						}
						for _, image := range images {
							defer ClearOriginals(image)
						}
						continue
					}
					if i == 2 {
						if len(children) != 0 {
							t.Error("NULL/unmatched key received child")
						}
						continue
					}
					want := []string{"10", "20"}[i]
					if len(children) != 1 || children[0].ID.text != want {
						t.Errorf("parent %s lost children: %v", p.ID.text, children)
						continue
					}
					child := children[0]
					defer ClearOriginals(child)
					if relation == "Children.Owner" {
						if child.Owner == nil || child.Owner.ID.text != p.ID.text {
							t.Error("nested owner lost")
						}
						defer ClearOriginals(child.Owner)
					}
				}
			})
		}
	}
}

func TestPointerValuer_PredicateErrors(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE pointer_valuer_records(id INTEGER PRIMARY KEY,data TEXT)"); err != nil {
		t.Fatal(err)
	}
	_, err = New[pointerValuerRecord]().SetDB(db).Where(pointerValuerRecord{Data: pointerDatabaseValue{text: "error"}}).Get(context.Background())
	if !errors.Is(err, errDatabaseFailure) {
		t.Fatalf("Value error lost: %v", err)
	}
}
