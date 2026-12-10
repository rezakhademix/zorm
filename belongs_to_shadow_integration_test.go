package zorm

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type BelongsShadowBase struct {
	OwnerID        int  `zorm:"column:mapped_owner_id"`
	NullableID     *int `zorm:"column:mapped_nullable_id"`
	DefaultOwnerID int
}

type belongsShadowRow struct {
	ID     int
	RootID int
	BelongsShadowBase
	OwnerID        int  `zorm:"column:display_owner_id"`
	NullableID     *int `zorm:"column:display_nullable_id"`
	DefaultOwnerID int  `zorm:"column:display_default_owner_id"`
	Owner          *belongsShadowTarget
	Nullable       *belongsShadowTarget
	FieldOwner     *belongsShadowTarget
	DefaultOwner   *belongsShadowTarget
}

func (belongsShadowRow) TableName() string { return "belongs_shadow_rows" }
func (belongsShadowRow) OwnerRelation() BelongsTo[belongsShadowTarget] {
	return BelongsTo[belongsShadowTarget]{ForeignKey: "mapped_owner_id"}
}
func (belongsShadowRow) NullableRelation() *BelongsTo[belongsShadowTarget] {
	return &BelongsTo[belongsShadowTarget]{ForeignKey: "mapped_nullable_id"}
}
func (belongsShadowRow) FieldOwnerRelation() BelongsTo[belongsShadowTarget] {
	return BelongsTo[belongsShadowTarget]{ForeignKey: "OwnerID"}
}
func (belongsShadowRow) DefaultOwnerRelation() BelongsTo[belongsShadowTarget] {
	return BelongsTo[belongsShadowTarget]{}
}

type belongsShadowTarget struct{ ID int }

func (belongsShadowTarget) TableName() string { return "belongs_shadow_targets" }

type belongsShadowRoot struct {
	ID   int
	Rows []*belongsShadowRow
}

func (belongsShadowRoot) TableName() string { return "belongs_shadow_roots" }
func (belongsShadowRoot) RowsRelation() HasMany[belongsShadowRow] {
	return HasMany[belongsShadowRow]{ForeignKey: "root_id"}
}

func TestBelongsTo_ShadowedForeignKeyUsesMappedField(t *testing.T) {
	for _, nested := range []bool{false, true} {
		for _, relation := range []string{"Owner", "Nullable", "FieldOwner", "DefaultOwner"} {
			for _, mode := range []string{"get", "cached", "load", "load-slice", "transaction"} {
				t.Run(fmt.Sprintf("nested=%t/%s/%s", nested, relation, mode), func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE belongs_shadow_rows(id INTEGER PRIMARY KEY,root_id INTEGER,
						mapped_owner_id INTEGER,mapped_nullable_id INTEGER,default_owner_id INTEGER,
						display_owner_id INTEGER,display_nullable_id INTEGER,display_default_owner_id INTEGER);
						CREATE TABLE belongs_shadow_targets(id INTEGER PRIMARY KEY);
						CREATE TABLE belongs_shadow_roots(id INTEGER PRIMARY KEY);
						INSERT INTO belongs_shadow_rows VALUES(1,1,10,10,10,20,20,20),(2,1,0,0,0,20,20,20),(3,1,999,NULL,999,20,20,20);
						INSERT INTO belongs_shadow_targets VALUES(0),(10),(20);
						INSERT INTO belongs_shadow_roots VALUES(1)`); err != nil {
						t.Fatal(err)
					}
					ctx := context.Background()
					scope := NewTrackingScope()
					defer scope.Close()
					q := New[belongsShadowRow]().SetDB(db).WithTrackingScope(scope)
					roots := New[belongsShadowRoot]().SetDB(db).WithTrackingScope(scope)
					if mode == "cached" {
						cache := NewStmtCache(8)
						defer cache.Close()
						q.WithStmtCache(cache)
						roots.WithStmtCache(cache)
					}
					var rows []*belongsShadowRow
					read := func(q *Model[belongsShadowRow], roots *Model[belongsShadowRoot]) error {
						if nested {
							root := &belongsShadowRoot{ID: 1}
							if mode == "load" {
								err = roots.Load(ctx, root, "Rows."+relation)
							} else if mode == "load-slice" {
								err = roots.LoadSlice(ctx, []*belongsShadowRoot{root}, "Rows."+relation)
							} else {
								root, err = roots.With("Rows." + relation).First(ctx)
							}
							if root != nil {
								rows = root.Rows
							}
							return err
						}
						if mode == "load" || mode == "load-slice" {
							rows, err = q.Get(ctx)
							if err != nil {
								return err
							}
							if mode == "load-slice" {
								return q.LoadSlice(ctx, rows, relation)
							}
							for _, row := range rows {
								if err := q.Load(ctx, row, relation); err != nil {
									return err
								}
							}
						} else {
							rows, err = q.With(relation).Get(ctx)
						}
						return err
					}
					if mode == "transaction" {
						err = q.Transaction(ctx, func(tx *Tx) error { return read(q.WithTx(tx), roots.WithTx(tx)) })
					} else {
						err = read(q, roots)
					}
					if err != nil {
						t.Fatal(err)
					}
					if len(rows) != 3 {
						t.Fatalf("got %d rows, want 3", len(rows))
					}
					for _, row := range rows {
						field := reflect.ValueOf(row).Elem().FieldByName(relation)
						present := relation == "FieldOwner" || row.ID == 1 || (row.ID == 2 && relation == "Nullable")
						if !present {
							if !field.IsNil() {
								t.Errorf("row %d loaded an unrelated %s: %v", row.ID, relation, field.Interface())
							}
							continue
						}
						wantID := 10
						if relation == "FieldOwner" {
							wantID = 20
						} else if row.ID == 2 {
							wantID = 0
						}
						if field.IsNil() || field.Interface().(*belongsShadowTarget).ID != wantID {
							t.Errorf("row %d %s=%v, want owner %d", row.ID, relation, field.Interface(), wantID)
						}
					}
				})
			}
		}
	}
}
