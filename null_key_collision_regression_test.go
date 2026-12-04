package zorm

import (
	"context"
	"database/sql"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type nullKeyParent struct {
	ID       int
	Code     *string
	Children []*nullKeyChild
	Profile  *nullKeyChild
}

func (nullKeyParent) TableName() string { return "null_key_parents" }
func (nullKeyParent) ChildrenRelation() HasMany[nullKeyChild] {
	return HasMany[nullKeyChild]{LocalKey: "code", ForeignKey: "parent_code"}
}
func (nullKeyParent) ProfileRelation() HasOne[nullKeyChild] {
	return HasOne[nullKeyChild]{LocalKey: "code", ForeignKey: "parent_code"}
}

type nullKeyChild struct {
	ID         int
	ParentCode *string
	Owner      *nullKeyParent
}

func (nullKeyChild) TableName() string { return "null_key_children" }
func (nullKeyChild) OwnerRelation() BelongsTo[nullKeyParent] {
	return BelongsTo[nullKeyParent]{ForeignKey: "parent_code", OwnerKey: "code"}
}

func TestRelationKeys_NullEncodingDoesNotCollide(t *testing.T) {
	for _, value := range []any{nil, (*string)(nil), []byte(nil), sql.NullString{}, sql.NullString{String: "<nil>"}, sql.Null[[]byte]{}} {
		if got := anyToKeyString(value); got != "\x00" {
			t.Errorf("NULL %T encoded as %q", value, got)
		}
	}
	for _, pair := range [][2]any{
		{"<nil>", "<nil>"}, {"", ""}, {[]byte{}, ""},
		{"\x00", "\x00\x00"}, {[]byte{0}, "\x00\x00"},
		{"\x00x", "\x00\x00x"}, {"\x00\x00", "\x00\x00\x00"},
		{sql.NullString{String: "\x00", Valid: true}, "\x00\x00"},
	} {
		if got := anyToKeyString(pair[0]); got != pair[1] {
			t.Errorf("%T encoded as %q, want %q", pair[0], got, pair[1])
		}
	}
}

func TestNullRelationKey_LoadingScenarios(t *testing.T) {
	for _, mode := range []string{"eager", "lazy", "dynamic", "cached", "transaction"} {
		t.Run(mode, func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			if _, err := db.Exec(`CREATE TABLE null_key_parents(id INTEGER PRIMARY KEY,code TEXT);
				CREATE TABLE null_key_children(id INTEGER PRIMARY KEY,parent_code TEXT)`); err != nil {
				t.Fatal(err)
			}
			for i, key := range []any{nil, "<nil>", "", "\x00", "\x00x", "\x00\x00"} {
				if _, err := db.Exec("INSERT INTO null_key_parents VALUES(?, ?)", i+1, key); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Exec("INSERT INTO null_key_children VALUES(?, ?)", i+1, key); err != nil {
					t.Fatal(err)
				}
			}
			ctx := context.Background()
			q := New[nullKeyParent]().SetDB(db).OrderBy("id", "ASC")
			relations := []string{"Children.Owner", "Profile"}
			if mode != "lazy" && mode != "dynamic" {
				q.With(relations...)
			}
			if mode == "cached" {
				cache := NewStmtCache(16)
				defer cache.Close()
				q.WithStmtCache(cache)
			}
			var parents []*nullKeyParent
			read := func(m *Model[nullKeyParent]) error { var err error; parents, err = m.Get(ctx); return err }
			if mode == "transaction" {
				err = q.Transaction(ctx, func(tx *Tx) error { return read(q.WithTx(tx)) })
			} else {
				err = read(q)
			}
			if err != nil {
				t.Fatal(err)
			}
			if mode == "lazy" {
				err = q.LoadSlice(ctx, parents, relations...)
			}
			if mode == "dynamic" {
				boxed := make([]any, len(parents))
				for i, p := range parents {
					boxed[i] = p
				}
				err = q.loadRelationsDynamic(ctx, boxed, reflect.TypeFor[nullKeyParent](), relations)
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range parents {
				defer ClearOriginals(p)
				if p.Code == nil {
					if len(p.Children) != 0 || p.Profile != nil {
						t.Error("NULL parent acquired a relation")
					}
					continue
				}
				if len(p.Children) != 1 || p.Children[0].ID != p.ID || p.Profile == nil || p.Profile.ID != p.ID {
					t.Errorf("key %q lost its relation: %+v", *p.Code, p)
					continue
				}
				child := p.Children[0]
				defer ClearOriginals(child)
				defer ClearOriginals(p.Profile)
				if child.Owner == nil || child.Owner.ID != p.ID {
					t.Errorf("key %q lost nested owner: %+v", *p.Code, child.Owner)
				} else {
					defer ClearOriginals(child.Owner)
				}
			}
		})
	}
}

func TestCountOver_NullAndEscapedKeyPartitions(t *testing.T) {
	for _, mode := range []string{"direct", "cached", "transaction"} {
		t.Run(mode, func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Exec("CREATE TABLE null_key_parents(id INTEGER PRIMARY KEY,code TEXT)"); err != nil {
				t.Fatal(err)
			}
			for _, key := range []any{nil, nil, "<nil>", "", "\x00", "\x00", "\x00x", "\x00\x00"} {
				if _, err := db.Exec("INSERT INTO null_key_parents(code) VALUES(?)", key); err != nil {
					t.Fatal(err)
				}
			}
			ctx := context.Background()
			q := New[nullKeyParent]().SetDB(db)
			if mode == "cached" {
				cache := NewStmtCache(16)
				defer cache.Close()
				q.WithStmtCache(cache)
			}
			read := func(m *Model[nullKeyParent]) error {
				counts, err := m.CountOver(ctx, "code")
				if err != nil {
					return err
				}
				want := map[string]int64{"\x00": 2, "<nil>": 1, "": 1, "\x00\x00": 2, "\x00\x00x": 1, "\x00\x00\x00": 1}
				if !reflect.DeepEqual(counts, want) {
					t.Errorf("partitions=%#v, want %#v", counts, want)
				}
				return nil
			}
			if mode == "transaction" {
				err = q.Transaction(ctx, func(tx *Tx) error { return read(q.WithTx(tx)) })
			} else {
				err = read(q)
			}
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestNullRelationKey_DoesNotMatchLiteralNil(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE null_key_parents(id INTEGER PRIMARY KEY,code TEXT);
		CREATE TABLE null_key_children(id INTEGER PRIMARY KEY,parent_code TEXT);
		INSERT INTO null_key_parents VALUES(1,NULL),(2,'<nil>');
		INSERT INTO null_key_children VALUES(10,'<nil>')`); err != nil {
		t.Fatal(err)
	}
	rows, err := New[nullKeyParent]().SetDB(db).With("Children").OrderBy("id", "ASC").Get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(rows[0].Children) != 0 {
		t.Errorf("NULL-key parent received another parent's children: %+v", rows[0].Children)
	}
	if len(rows[1].Children) != 1 {
		t.Error("real literal key lost its children")
	}
}

func TestCountOver_DistinguishesNullAndLiteralNil(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE null_key_parents(id INTEGER PRIMARY KEY,code TEXT);
		INSERT INTO null_key_parents VALUES(1,NULL),(2,'<nil>'),(3,'<nil>')`); err != nil {
		t.Fatal(err)
	}
	counts, err := New[nullKeyParent]().SetDB(db).CountOver(context.Background(), "code")
	if err != nil {
		t.Fatal(err)
	}
	if len(counts) != 2 {
		t.Errorf("distinct NULL and literal string partitions collapsed: %v", counts)
	}
}
