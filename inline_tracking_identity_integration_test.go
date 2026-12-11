package zorm

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type inlineIdentityDetail struct {
	ID, ChildID int
	Name        string
	Version     int64 `zorm:"version"`
}

func (inlineIdentityDetail) TableName() string { return "inline_identity_details" }

type inlineIdentityChild struct {
	Detail   inlineIdentityDetail `zorm:"-"`
	ID       int
	ParentID int
	Name     string
	Version  int64 `zorm:"version"`
}

func (inlineIdentityChild) TableName() string { return "inline_identity_children" }
func (inlineIdentityChild) DetailRelation() HasOne[inlineIdentityDetail] {
	return HasOne[inlineIdentityDetail]{ForeignKey: "child_id"}
}

type inlineIdentityParent struct {
	Child   inlineIdentityChild `zorm:"-"`
	ID      int
	Name    string
	Version int64 `zorm:"version"`
}

func (inlineIdentityParent) TableName() string { return "inline_identity_parents" }
func (inlineIdentityParent) ChildRelation() HasOne[inlineIdentityChild] {
	return HasOne[inlineIdentityChild]{ForeignKey: "parent_id"}
}

func TestInlineTrackingIdentity_SaveAndRollback(t *testing.T) {
	for _, loader := range []string{"eager", "lazy"} {
		for _, outcome := range []string{"direct", "cached", "commit", "rollback", "panic", "caller-owned"} {
			t.Run(loader+"/"+outcome, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE inline_identity_parents(id INTEGER PRIMARY KEY,name TEXT,version INTEGER);
					CREATE TABLE inline_identity_children(id INTEGER PRIMARY KEY,parent_id INTEGER,name TEXT,version INTEGER);
					CREATE TABLE inline_identity_details(id INTEGER PRIMARY KEY,child_id INTEGER,name TEXT,version INTEGER);
					INSERT INTO inline_identity_parents VALUES(1,'parent',1);
					INSERT INTO inline_identity_children VALUES(10,1,'child',1);
					INSERT INTO inline_identity_details VALUES(100,10,'detail',1)`); err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				scope := NewTrackingScope()
				defer scope.Close()
				parents := New[inlineIdentityParent]().SetDB(db).WithTrackingScope(scope)
				children := New[inlineIdentityChild]().SetDB(db)
				details := New[inlineIdentityDetail]().SetDB(db)
				if outcome == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					parents.WithStmtCache(cache)
					children.WithStmtCache(cache)
					details.WithStmtCache(cache)
				}
				if loader == "eager" {
					parents.With("Child.Detail")
				}
				parent, err := parents.Find(ctx, 1)
				if err != nil {
					t.Fatal(err)
				}
				if loader == "lazy" {
					if err := parents.Load(ctx, parent, "Child.Detail"); err != nil {
						t.Fatal(err)
					}
				}
				child, detail := &parent.Child, &parent.Child.Detail
				if reflect.ValueOf(parent).Pointer() != reflect.ValueOf(child).Pointer() || reflect.ValueOf(child).Pointer() != reflect.ValueOf(detail).Pointer() {
					t.Fatal("fixture must share an address across three entity types")
				}
				if !IsTracked(parent) || !IsTracked(child) || !IsTracked(detail) {
					t.Fatalf("tracking collision: parent=%v child=%v detail=%v", IsTracked(parent), IsTracked(child), IsTracked(detail))
				}
				if GetOriginal(parent, "name") != "parent" || GetOriginal(child, "name") != "child" || GetOriginal(detail, "name") != "detail" {
					t.Fatal("entities share their original values")
				}
				abort := errors.New("abort inline writes")
				run := func(tx *Tx) error {
					p, c, d := parents, children, details
					if tx != nil {
						p, c, d = p.WithTx(tx), c.WithTx(tx), d.WithTx(tx)
					}
					parent.Name, child.Name, detail.Name = "parent saved", "child saved", "detail saved"
					if err := p.Save(ctx, parent); err != nil {
						return err
					}
					if err := c.Save(ctx, child); err != nil {
						return err
					}
					if err := d.Save(ctx, detail); err != nil {
						return err
					}
					if outcome == "rollback" {
						return abort
					}
					if outcome == "panic" {
						panic(abort)
					}
					return nil
				}
				switch outcome {
				case "commit", "rollback":
					err = parents.Transaction(ctx, run)
				case "panic":
					func() {
						defer func() {
							if p := recover(); p != abort {
								t.Errorf("unexpected panic: %v", p)
							}
						}()
						_ = parents.Transaction(ctx, run)
					}()
				case "caller-owned":
					tx, beginErr := db.BeginTx(ctx, nil)
					if beginErr != nil {
						t.Fatal(beginErr)
					}
					defer tx.Rollback()
					err = run(&Tx{Tx: tx})
					if err == nil {
						err = tx.Commit()
					}
				default:
					err = run(nil)
				}
				rolledBack := outcome == "rollback" || outcome == "panic"
				if err != nil && !(outcome == "rollback" && errors.Is(err, abort)) {
					t.Fatal(err)
				}
				wantVersion := int64(2)
				if rolledBack {
					wantVersion = 1
				}
				if parent.Version != wantVersion || child.Version != wantVersion || detail.Version != wantVersion {
					t.Errorf("versions=%d/%d/%d, want all %d", parent.Version, child.Version, detail.Version, wantVersion)
				}
				if rolledBack && (GetOriginal(parent, "name") != "parent" || GetOriginal(child, "name") != "child" || GetOriginal(detail, "name") != "detail") {
					t.Error("rollback did not restore independent baselines")
				}
				ClearOriginals(child)
				if IsTracked(child) || !IsTracked(parent) || !IsTracked(detail) {
					t.Error("clearing one type removed another type's baseline")
				}
				scope.Close()
				if IsTracked(parent) || IsTracked(child) || IsTracked(detail) {
					t.Error("scope cleanup missed a colocated entity")
				}
			})
		}
	}
}
