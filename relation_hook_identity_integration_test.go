package zorm

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type relationHookIdentityKey struct{}
type relationHookIdentitySettings struct {
	mutate bool
	fail   bool
}

var errRelationHookIdentity = errors.New("relation identity hook failed")

type relationHookIdentityRoot struct {
	ID      int
	Parents []*relationHookIdentityParent
}

func (relationHookIdentityRoot) TableName() string { return "hook_identity_roots" }
func (relationHookIdentityRoot) ParentsRelation() HasMany[relationHookIdentityParent] {
	return HasMany[relationHookIdentityParent]{ForeignKey: "root_id"}
}

type relationHookIdentityParent struct {
	ID         int
	RootID     int
	Code       string
	OwnerID    int
	TargetID   int
	TargetType string
	Many       []*relationHookIdentityChild
	One        *relationHookIdentityChild
	Owner      *relationHookIdentityChild
	Tags       []*relationHookIdentityChild
	ByCode     []*relationHookIdentityChild
	MorphMany  []*relationHookIdentityChild
	MorphOne   *relationHookIdentityChild
	Target     any `zorm:"-"`
}

func (relationHookIdentityParent) TableName() string { return "hook_identity_parents" }
func (relationHookIdentityParent) MorphType() string { return "parent" }
func (relationHookIdentityParent) ManyRelation() HasMany[relationHookIdentityChild] {
	return HasMany[relationHookIdentityChild]{ForeignKey: "parent_id"}
}
func (relationHookIdentityParent) OneRelation() HasOne[relationHookIdentityChild] {
	return HasOne[relationHookIdentityChild]{ForeignKey: "parent_id"}
}
func (relationHookIdentityParent) OwnerRelation() BelongsTo[relationHookIdentityChild] {
	return BelongsTo[relationHookIdentityChild]{ForeignKey: "owner_id"}
}
func (relationHookIdentityParent) TagsRelation() BelongsToMany[relationHookIdentityChild] {
	return BelongsToMany[relationHookIdentityChild]{PivotTable: "hook_identity_links", ForeignKey: "parent_id", RelatedKey: "child_id"}
}
func (relationHookIdentityParent) ByCodeRelation() HasMany[relationHookIdentityChild] {
	return HasMany[relationHookIdentityChild]{ForeignKey: "parent_code", LocalKey: "code"}
}
func (relationHookIdentityParent) MorphManyRelation() MorphMany[relationHookIdentityChild] {
	return MorphMany[relationHookIdentityChild]{Type: "morph_type", ID: "morph_id"}
}
func (relationHookIdentityParent) MorphOneRelation() MorphOne[relationHookIdentityChild] {
	return MorphOne[relationHookIdentityChild]{Type: "morph_type", ID: "morph_id"}
}
func (relationHookIdentityParent) TargetRelation() MorphTo[any] {
	return MorphTo[any]{Type: "target_type", ID: "target_id", TypeMap: map[string]any{"child": relationHookIdentityChild{}}}
}
func (p *relationHookIdentityParent) AfterFind(ctx context.Context) error {
	if settings, _ := ctx.Value(relationHookIdentityKey{}).(relationHookIdentitySettings); settings.mutate {
		p.ID += 100
		p.RootID += 100
		p.Code = "changed-" + p.Code
		p.OwnerID += 100
		p.TargetID += 100
		p.TargetType = "changed"
	}
	return nil
}

type relationHookIdentityChild struct {
	ID         int
	ParentID   *int
	ParentCode string
	MorphID    int
	MorphType  string
	Name       string
	Leaves     []*relationHookIdentityLeaf
}

func (relationHookIdentityChild) TableName() string { return "hook_identity_children" }
func (relationHookIdentityChild) LeavesRelation() HasMany[relationHookIdentityLeaf] {
	return HasMany[relationHookIdentityLeaf]{ForeignKey: "child_id"}
}
func (c *relationHookIdentityChild) AfterFind(ctx context.Context) error {
	settings, _ := ctx.Value(relationHookIdentityKey{}).(relationHookIdentitySettings)
	if settings.fail {
		return errRelationHookIdentity
	}
	if settings.mutate {
		c.ID += 100
		if c.ParentID != nil {
			*c.ParentID += 100
		}
		c.ParentCode = "changed-" + c.ParentCode
		c.MorphID += 100
	}
	return nil
}

type relationHookIdentityLeaf struct {
	ID      int
	ChildID int
}

func (relationHookIdentityLeaf) TableName() string { return "hook_identity_leaves" }

func TestRelationHookIdentity(t *testing.T) {
	for _, relation := range []string{"Many", "One", "Owner", "Tags", "ByCode", "MorphMany", "MorphOne", "Target"} {
		for _, path := range []string{"direct", "nested"} {
			if path == "nested" && relation == "Target" {
				continue
			} // Nested MorphTo is explicitly unsupported.
			for _, loader := range []string{"Get", "Load", "LoadSlice"} {
				for _, mode := range []string{"direct", "cached", "transaction"} {
					t.Run(relation+"/"+path+"/"+loader+"/"+mode, func(t *testing.T) {
						db, err := sql.Open("sqlite3", ":memory:")
						if err != nil {
							t.Fatal(err)
						}
						defer db.Close()
						db.SetMaxOpenConns(1)
						if _, err := db.Exec(`CREATE TABLE hook_identity_roots(id INTEGER PRIMARY KEY);
							CREATE TABLE hook_identity_parents(id INTEGER PRIMARY KEY,root_id INTEGER,code TEXT,owner_id INTEGER,target_id INTEGER,target_type TEXT);
							CREATE TABLE hook_identity_children(id INTEGER PRIMARY KEY,parent_id INTEGER,parent_code TEXT,morph_id INTEGER,morph_type TEXT,name TEXT);
							CREATE TABLE hook_identity_links(parent_id INTEGER,child_id INTEGER);
							CREATE TABLE hook_identity_leaves(id INTEGER PRIMARY KEY,child_id INTEGER);
							INSERT INTO hook_identity_roots VALUES(1),(101);
							INSERT INTO hook_identity_parents VALUES(1,1,'A',1,1,'child'),(101,101,'B',101,101,'child');
							INSERT INTO hook_identity_children VALUES(1,1,'A',1,'parent','first'),(101,101,'B',101,'parent','second');
							INSERT INTO hook_identity_links VALUES(1,1),(101,101);
							INSERT INTO hook_identity_leaves VALUES(1,1),(101,101)`); err != nil {
							t.Fatal(err)
						}
						ctx := context.WithValue(context.Background(), relationHookIdentityKey{}, relationHookIdentitySettings{mutate: true})
						q := New[relationHookIdentityParent]().SetDB(db)
						rootQ := New[relationHookIdentityRoot]().SetDB(db)
						if mode == "cached" {
							cache := NewStmtCache(8)
							defer cache.Close()
							q.WithStmtCache(cache)
							rootQ.WithStmtCache(cache)
						}
						var parents []*relationHookIdentityParent
						run := func(q *Model[relationHookIdentityParent], rootQ *Model[relationHookIdentityRoot]) error {
							if path == "direct" {
								parents = []*relationHookIdentityParent{{ID: 1, Code: "A", OwnerID: 1, TargetID: 1, TargetType: "child"}, {ID: 101, Code: "B", OwnerID: 101, TargetID: 101, TargetType: "child"}}
								if loader == "Get" {
									parents, err = q.With(relation).OrderBy("id", "ASC").Get(ctx)
								} else if loader == "Load" {
									for _, parent := range parents {
										if err = q.Load(ctx, parent, relation); err != nil {
											break
										}
									}
								} else {
									err = q.LoadSlice(ctx, parents, relation)
								}
							} else {
								roots := []*relationHookIdentityRoot{{ID: 1}, {ID: 101}}
								if loader == "Get" {
									roots, err = rootQ.With("Parents."+relation).OrderBy("id", "ASC").Get(ctx)
								} else if loader == "Load" {
									for _, root := range roots {
										if err = rootQ.Load(ctx, root, "Parents."+relation); err != nil {
											break
										}
									}
								} else {
									err = rootQ.LoadSlice(ctx, roots, "Parents."+relation)
								}
								if err != nil {
									return err
								}
								for _, root := range roots {
									defer ClearOriginals(root)
									if len(root.Parents) != 1 {
										t.Fatalf("root %d has %d parents, want 1", root.ID, len(root.Parents))
									}
									parents = append(parents, root.Parents[0])
								}
							}
							return err
						}
						if mode == "transaction" {
							err = q.Transaction(ctx, func(tx *Tx) error { return run(q.WithTx(tx), rootQ.WithTx(tx)) })
						} else {
							err = run(q, rootQ)
						}
						if err != nil {
							t.Fatal(err)
						}
						for i, parent := range parents {
							defer ClearOriginals(parent)
							var child *relationHookIdentityChild
							switch relation {
							case "Many":
								if len(parent.Many) == 1 {
									child = parent.Many[0]
								}
							case "One":
								child = parent.One
							case "Owner":
								child = parent.Owner
							case "Tags":
								if len(parent.Tags) == 1 {
									child = parent.Tags[0]
								}
							case "ByCode":
								if len(parent.ByCode) == 1 {
									child = parent.ByCode[0]
								}
							case "MorphMany":
								if len(parent.MorphMany) == 1 {
									child = parent.MorphMany[0]
								}
							case "MorphOne":
								child = parent.MorphOne
							case "Target":
								child, _ = parent.Target.(*relationHookIdentityChild)
							}
							if child == nil {
								t.Errorf("parent %d lost %s after hook edits", i, relation)
								continue
							}
							defer ClearOriginals(child)
							wantName := []string{"first", "second"}[i]
							wantID := []int{101, 201}[i]
							if child.Name != wantName || child.ID != wantID {
								t.Errorf("parent %d received %+v; want %s with mutated id %d", i, child, wantName, wantID)
							}
							if relation != "Target" && !New[relationHookIdentityChild]().IsDirtyField(child, "id") {
								t.Error("hook key edit lost its original baseline")
							}
						}
					})
				}
			}
		}
	}
}

func TestRelationHookIdentity_NestedChildKeysAndErrors(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE hook_identity_parents(id INTEGER PRIMARY KEY,root_id INTEGER,code TEXT,owner_id INTEGER,target_id INTEGER,target_type TEXT);
		CREATE TABLE hook_identity_children(id INTEGER PRIMARY KEY,parent_id INTEGER,parent_code TEXT,morph_id INTEGER,morph_type TEXT,name TEXT);
		CREATE TABLE hook_identity_leaves(id INTEGER PRIMARY KEY,child_id INTEGER);
		INSERT INTO hook_identity_parents VALUES(1,1,'A',1,1,'child');INSERT INTO hook_identity_children VALUES(1,1,'A',1,'parent','first');INSERT INTO hook_identity_leaves VALUES(1,1)`); err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), relationHookIdentityKey{}, relationHookIdentitySettings{mutate: true})
	q := New[relationHookIdentityParent]().SetDB(db)
	parent, err := q.With("Many.Leaves").Find(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer ClearOriginals(parent)
	if len(parent.Many) != 1 || len(parent.Many[0].Leaves) != 1 || parent.Many[0].Leaves[0].ChildID != 1 {
		t.Fatal("nested loading used mutated child primary key")
	}
	defer ClearOriginals(parent.Many[0])
	defer ClearOriginals(parent.Many[0].Leaves[0])
	failCtx := context.WithValue(context.Background(), relationHookIdentityKey{}, relationHookIdentitySettings{fail: true})
	if _, err := q.With("Many").Find(failCtx, 1); !errors.Is(err, errRelationHookIdentity) {
		t.Errorf("hook error lost: %v", err)
	}
}

func TestRelationHookIdentity_CallbacksAndReload(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE hook_identity_roots(id INTEGER PRIMARY KEY);
		CREATE TABLE hook_identity_parents(id INTEGER PRIMARY KEY,root_id INTEGER,code TEXT,owner_id INTEGER,target_id INTEGER,target_type TEXT);
		CREATE TABLE hook_identity_children(id INTEGER PRIMARY KEY,parent_id INTEGER,parent_code TEXT,morph_id INTEGER,morph_type TEXT,name TEXT);
		CREATE TABLE hook_identity_links(parent_id INTEGER,child_id INTEGER);
		INSERT INTO hook_identity_roots VALUES(1);
		INSERT INTO hook_identity_parents VALUES(1,1,'A',1,1,'child');
		INSERT INTO hook_identity_children VALUES(1,1,'A',1,'parent','first'),(2,1,'A',1,'parent','last');
		INSERT INTO hook_identity_links VALUES(1,1),(1,2)`); err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), relationHookIdentityKey{}, relationHookIdentitySettings{mutate: true})
	for _, relation := range []string{"Many", "Tags"} {
		for _, nested := range []bool{false, true} {
			callback := func(q *Model[relationHookIdentityChild]) { q.OrderBy("id", "DESC").Limit(1) }
			var parent *relationHookIdentityParent
			if nested {
				q := New[relationHookIdentityRoot]().SetDB(db).WithCallback("Parents."+relation, callback)
				root, err := q.Find(ctx, 1)
				if err != nil {
					t.Fatal(err)
				}
				defer ClearOriginals(root)
				if len(root.Parents) != 1 {
					t.Fatal("parent disappeared")
				}
				parent = root.Parents[0]
				if q.relationKeys != nil {
					t.Error("query retained execution-local snapshots")
				}
			} else {
				q := New[relationHookIdentityParent]().SetDB(db).WithCallback(relation, callback)
				parent, err = q.Find(ctx, 1)
				if err != nil {
					t.Fatal(err)
				}
				if q.relationKeys != nil || q.Clone().relationKeys != nil {
					t.Error("query retained execution-local snapshots")
				}
			}
			defer ClearOriginals(parent)
			children := parent.Many
			if relation == "Tags" {
				children = parent.Tags
			}
			if len(children) != 1 || children[0].Name != "last" || children[0].ID != 102 {
				t.Fatalf("callback ordering/limit lost for %s: %v", relation, children)
			}
			defer ClearOriginals(children[0])
		}
	}
	// Each explicit lazy load must use the entity's current keys, not snapshots
	// from an earlier load on the same reusable builder.
	q := New[relationHookIdentityParent]().SetDB(db)
	parent := &relationHookIdentityParent{ID: 1}
	if err := q.Load(context.Background(), parent, "Many"); err != nil {
		t.Fatal(err)
	}
	if len(parent.Many) != 2 {
		t.Fatal("initial lazy load failed")
	}
	for _, child := range parent.Many {
		ClearOriginals(child)
	}
	parent.ID = 99
	if err := q.Load(context.Background(), parent, "Many"); err != nil {
		t.Fatal(err)
	}
	if len(parent.Many) != 0 || q.relationKeys != nil {
		t.Fatal("lazy reload reused an old identity snapshot")
	}
}
