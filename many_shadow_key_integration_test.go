package zorm

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type ManyShadowBase struct {
	ID int `zorm:"column:row_id;primary"`
}

type manyShadowOwner struct {
	ManyShadowBase
	ID          int `zorm:"column:external_id"`
	GroupID     int
	Roles       []*manyShadowRole
	ColumnRoles []*manyShadowRole
	FieldRoles  []manyShadowRole
	Unknown     []*manyShadowRole
}

func (manyShadowOwner) TableName() string { return "many_shadow_owners" }
func (manyShadowOwner) RolesRelation() BelongsToMany[manyShadowRole] {
	return BelongsToMany[manyShadowRole]{PivotTable: "many_shadow_links", ForeignKey: "owner_id", RelatedKey: "role_id"}
}
func (m manyShadowOwner) ColumnRolesRelation() BelongsToMany[manyShadowRole] {
	r := m.RolesRelation()
	r.LocalKey = "row_id"
	return r
}
func (m manyShadowOwner) FieldRolesRelation() BelongsToMany[manyShadowRole] {
	r := m.RolesRelation()
	r.LocalKey = "ID"
	return r
}
func (m manyShadowOwner) UnknownRelation() BelongsToMany[manyShadowRole] {
	r := m.RolesRelation()
	r.LocalKey = "missing"
	return r
}

type manyShadowRole struct{ ID int }

func (manyShadowRole) TableName() string { return "many_shadow_roles" }

type manyShadowGroup struct {
	ID     int
	Owners []*manyShadowOwner
}

func (manyShadowGroup) TableName() string { return "many_shadow_groups" }
func (manyShadowGroup) OwnersRelation() HasMany[manyShadowOwner] {
	return HasMany[manyShadowOwner]{ForeignKey: "group_id"}
}

func TestManyToMany_ShadowedLocalKey(t *testing.T) {
	for _, nested := range []bool{false, true} {
		for _, relation := range []string{"Roles", "ColumnRoles", "FieldRoles", "Unknown"} {
			for _, mode := range []string{"get", "load", "transaction"} {
				t.Run(fmt.Sprintf("nested=%t/%s/%s", nested, relation, mode), func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE many_shadow_owners(row_id INTEGER PRIMARY KEY,external_id INTEGER,group_id INTEGER);
						CREATE TABLE many_shadow_roles(id INTEGER PRIMARY KEY);
						CREATE TABLE many_shadow_links(owner_id INTEGER,role_id INTEGER);
						CREATE TABLE many_shadow_groups(id INTEGER PRIMARY KEY);
						INSERT INTO many_shadow_owners VALUES(1,99,1);
						INSERT INTO many_shadow_roles VALUES(10),(20);
						INSERT INTO many_shadow_links VALUES(1,10),(99,20);
						INSERT INTO many_shadow_groups VALUES(1)`); err != nil {
						t.Fatal(err)
					}
					ctx := context.Background()
					run := func(q *Model[manyShadowOwner], groups *Model[manyShadowGroup]) error {
						var owner *manyShadowOwner
						var loadErr error
						if nested {
							group := &manyShadowGroup{ID: 1}
							if mode == "load" {
								loadErr = groups.Load(ctx, group, "Owners."+relation)
							} else {
								group, loadErr = groups.With("Owners." + relation).First(ctx)
							}
							if group != nil {
								defer ClearOriginals(group)
								if len(group.Owners) == 1 {
									owner = group.Owners[0]
								}
							}
						} else if mode == "load" {
							owner = &manyShadowOwner{ManyShadowBase: ManyShadowBase{ID: 1}, ID: 99}
							loadErr = q.Load(ctx, owner, relation)
						} else {
							owner, loadErr = q.With(relation).First(ctx)
						}
						if relation == "Unknown" {
							if loadErr != nil {
								return loadErr
							}
							if owner == nil || len(owner.Unknown) != 0 {
								t.Error("missing local key matched an unrelated role")
							}
							return nil
						}
						if loadErr != nil {
							return loadErr
						}
						if owner == nil {
							t.Fatal("owner missing")
						}
						defer ClearOriginals(owner)
						var ids []int
						switch relation {
						case "Roles":
							for _, role := range owner.Roles {
								defer ClearOriginals(role)
								ids = append(ids, role.ID)
							}
						case "ColumnRoles":
							for _, role := range owner.ColumnRoles {
								defer ClearOriginals(role)
								ids = append(ids, role.ID)
							}
						case "FieldRoles":
							for _, role := range owner.FieldRoles {
								ids = append(ids, role.ID)
							}
						}
						want := 10
						if relation == "FieldRoles" {
							want = 20
						}
						if len(ids) != 1 || ids[0] != want {
							t.Errorf("related IDs=%v, want [%d]", ids, want)
						}
						return nil
					}
					q := New[manyShadowOwner]().SetDB(db)
					groups := New[manyShadowGroup]().SetDB(db)
					if mode == "transaction" {
						err = q.Transaction(ctx, func(tx *Tx) error { return run(q.WithTx(tx), groups.WithTx(tx)) })
					} else {
						err = run(q, groups)
					}
					if err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}
