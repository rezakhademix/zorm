package zorm

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type nestedMorphGuardRoot struct {
	ID    int
	Items []*nestedMorphGuardItem
}

func (nestedMorphGuardRoot) TableName() string { return "nested_morph_guard_roots" }
func (nestedMorphGuardRoot) ItemsRelation() HasMany[nestedMorphGuardItem] {
	return HasMany[nestedMorphGuardItem]{ForeignKey: "root_id"}
}

type nestedMorphGuardItem struct {
	ID, RootID, ParentID int
	Kind                 *string
	SubjectID            *int
	Subject              any `zorm:"-"`
	Friends              []*nestedMorphGuardItem
	Owner                *nestedMorphGuardTarget
}

func (nestedMorphGuardItem) TableName() string { return "nested_morph_guard_items" }
func (nestedMorphGuardItem) SubjectRelation() MorphTo[any] {
	return MorphTo[any]{Type: "kind", ID: "subject_id", TypeMap: map[string]any{"target": nestedMorphGuardTarget{}}}
}
func (nestedMorphGuardItem) FriendsRelation() HasMany[nestedMorphGuardItem] {
	return HasMany[nestedMorphGuardItem]{ForeignKey: "parent_id"}
}
func (nestedMorphGuardItem) OwnerRelation() BelongsTo[nestedMorphGuardTarget] {
	return BelongsTo[nestedMorphGuardTarget]{ForeignKey: "subject_id"}
}

type nestedMorphGuardTarget struct {
	ID   int
	Name string
}

func (nestedMorphGuardTarget) TableName() string { return "nested_morph_guard_targets" }

func TestNestedMorphTo_ReturnsExplicitUnsupportedError(t *testing.T) {
	for _, path := range []string{"Items.Subject", "Items.Friends.Subject"} {
		for _, mode := range []string{"Get", "cached", "transaction", "Load", "LoadSlice", "LoadMorph"} {
			t.Run(path+"/"+mode, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE nested_morph_guard_roots(id INTEGER PRIMARY KEY);
					CREATE TABLE nested_morph_guard_items(id INTEGER PRIMARY KEY,root_id INTEGER,parent_id INTEGER,kind TEXT,subject_id INTEGER);
					CREATE TABLE nested_morph_guard_targets(id INTEGER PRIMARY KEY,name TEXT);
					INSERT INTO nested_morph_guard_roots VALUES(1);
					INSERT INTO nested_morph_guard_items VALUES(10,1,0,'target',100),(11,0,10,'target',100);
					INSERT INTO nested_morph_guard_targets VALUES(100,'target')`); err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				q := New[nestedMorphGuardRoot]().SetDB(db)
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					q.WithStmtCache(cache)
				}
				root := &nestedMorphGuardRoot{ID: 1}
				switch mode {
				case "Load":
					err = q.Load(ctx, root, path)
				case "LoadSlice":
					err = q.LoadSlice(ctx, []*nestedMorphGuardRoot{root}, path)
				case "LoadMorph":
					err = q.LoadMorph(ctx, []*nestedMorphGuardRoot{root}, path, map[string][]string{"target": nil})
				case "transaction":
					err = q.Transaction(ctx, func(tx *Tx) error { _, err := q.WithTx(tx).With(path).Get(ctx); return err })
				default:
					_, err = q.With(path).Get(ctx)
				}
				if !errors.Is(err, ErrInvalidRelation) || !strings.Contains(err.Error(), "MorphTo") {
					t.Errorf("nested MorphTo was silently ignored: %v", err)
				}
			})
		}
	}
}

func TestNestedMorphTo_DirectLoadingAndOtherNestedRelationsRemainSupported(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE nested_morph_guard_roots(id INTEGER PRIMARY KEY);
		CREATE TABLE nested_morph_guard_items(id INTEGER PRIMARY KEY,root_id INTEGER,parent_id INTEGER,kind TEXT,subject_id INTEGER);
		CREATE TABLE nested_morph_guard_targets(id INTEGER PRIMARY KEY,name TEXT);
		INSERT INTO nested_morph_guard_roots VALUES(1);
		INSERT INTO nested_morph_guard_items VALUES(10,1,0,'target',100),(11,1,0,NULL,NULL),(12,1,0,'unknown',100),(13,1,0,'target',999);
		INSERT INTO nested_morph_guard_targets VALUES(100,'target')`); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	q := New[nestedMorphGuardItem]().SetDB(db)
	items, err := q.WithMorph("Subject", nil).OrderBy("id", "ASC").Get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		defer ClearOriginals(item)
		if item.ID == 10 {
			target, ok := item.Subject.(*nestedMorphGuardTarget)
			if !ok || target.ID != 100 {
				t.Error("direct MorphTo no longer loads")
			}
		} else if item.Subject != nil {
			t.Errorf("missing/unknown target matched: %+v", item)
		}
	}
	root, err := New[nestedMorphGuardRoot]().SetDB(db).With("Items.Owner").Find(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer ClearOriginals(root)
	if len(root.Items) != 4 {
		t.Fatal("normal nested loading changed")
	}
	for _, item := range root.Items {
		defer ClearOriginals(item)
		if item.Owner != nil {
			defer ClearOriginals(item.Owner)
		}
		if item.ID == 10 && item.Owner == nil {
			t.Error("normal nested owner not loaded")
		}
	}
}
