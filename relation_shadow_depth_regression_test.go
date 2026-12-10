package zorm

import (
	"context"
	"database/sql"
	"reflect"
	"slices"
	"testing"
)

// RelationDepthBase supplies fields hidden by the concrete parent.
type RelationDepthBase struct {
	Children []*relationDepthChild
	Profile  *relationDepthChild
}

// RelationDepthMethods shares the relation configuration between layouts.
type RelationDepthMethods struct{}

func (RelationDepthMethods) TableName() string { return "relation_depth_parents" }
func (RelationDepthMethods) ChildrenRelation() HasMany[relationDepthChild] {
	return HasMany[relationDepthChild]{ForeignKey: "parent_id"}
}
func (RelationDepthMethods) ProfileRelation() HasOne[relationDepthChild] {
	return HasOne[relationDepthChild]{ForeignKey: "parent_id"}
}

type relationDepthFirst struct {
	RelationDepthMethods
	ID       int
	Children []*relationDepthChild
	Profile  *relationDepthChild
	RelationDepthBase
}

type relationDepthLast struct {
	RelationDepthMethods
	RelationDepthBase
	ID       int
	Children []*relationDepthChild
	Profile  *relationDepthChild
}

// RelationDepthNested adds another level of embedding.
type RelationDepthNested struct{ RelationDepthBase }

type relationDepthDeep struct {
	RelationDepthMethods
	ID       int
	Children []*relationDepthChild
	Profile  *relationDepthChild
	RelationDepthNested
}

type relationDepthChild struct{ ID, ParentID int }

func (relationDepthChild) TableName() string { return "relation_depth_children" }

func TestRelationShadowDepth_UsesVisibleField(t *testing.T) {
	t.Run("outer first", exerciseRelationShadowDepth[relationDepthFirst])
	t.Run("outer last", exerciseRelationShadowDepth[relationDepthLast])
	t.Run("deep embedding", exerciseRelationShadowDepth[relationDepthDeep])
}

func exerciseRelationShadowDepth[T any](t *testing.T) {
	for _, mode := range []string{"eager", "lazy", "dynamic", "cached", "transaction"} {
		t.Run(mode, func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			if _, err := db.Exec(`CREATE TABLE relation_depth_parents(id INTEGER PRIMARY KEY);
				CREATE TABLE relation_depth_children(id INTEGER PRIMARY KEY,parent_id INTEGER);
				INSERT INTO relation_depth_parents VALUES(1);
				INSERT INTO relation_depth_children VALUES(10,1)`); err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			scope := NewTrackingScope()
			defer scope.Close()
			q := New[T]().SetDB(db).WithTrackingScope(scope)
			for _, name := range []string{"Children", "Profile"} {
				visible, _ := reflect.TypeFor[T]().FieldByName(name)
				if !slices.Equal(q.modelInfo.RelationFields[name], visible.Index) {
					t.Errorf("%s metadata selects a hidden field: %v", name, q.modelInfo.RelationFields[name])
				}
			}
			if mode == "cached" {
				cache := NewStmtCache(8)
				defer cache.Close()
				q.WithStmtCache(cache)
			}
			parent := new(T)
			value := reflect.ValueOf(parent).Elem()
			value.FieldByName("ID").SetInt(1)
			if mode == "lazy" || mode == "dynamic" {
				base := value.FieldByName("RelationDepthBase")
				base.Set(reflect.ValueOf(RelationDepthBase{Children: []*relationDepthChild{{ID: 99}}, Profile: &relationDepthChild{ID: 99}}))
			}
			switch mode {
			case "lazy":
				err = q.Load(ctx, parent, "Children", "Profile")
			case "dynamic":
				err = q.loadRelationsDynamic(ctx, []any{parent}, reflect.TypeFor[T](), []string{"Children", "Profile"})
			case "transaction":
				err = q.Transaction(ctx, func(tx *Tx) error {
					parent, err = q.WithTx(tx).With("Children", "Profile").First(ctx)
					return err
				})
			default:
				parent, err = q.With("Children", "Profile").First(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			value = reflect.ValueOf(parent).Elem()
			children := value.FieldByName("Children").Interface().([]*relationDepthChild)
			profile := value.FieldByName("Profile").Interface().(*relationDepthChild)
			if len(children) != 1 || children[0].ID != 10 || profile == nil || profile.ID != 10 {
				t.Errorf("visible relations lost their rows: children=%v profile=%v", children, profile)
			}
			base := value.FieldByName("RelationDepthBase").Interface().(RelationDepthBase)
			if mode == "lazy" || mode == "dynamic" {
				if len(base.Children) != 1 || base.Children[0].ID != 99 || base.Profile == nil || base.Profile.ID != 99 {
					t.Error("loading modified hidden embedded relations")
				}
			} else if len(base.Children) != 0 || base.Profile != nil {
				t.Error("loading populated hidden embedded relations")
			}
			if _, err := db.Exec("DELETE FROM relation_depth_children"); err != nil {
				t.Fatal(err)
			}
			if err := q.Load(ctx, parent, "Children", "Profile"); err != nil {
				t.Fatal(err)
			}
			if value.FieldByName("Children").Len() != 0 || !value.FieldByName("Profile").IsNil() {
				t.Error("reloading did not clear visible relations")
			}
		})
	}
}
