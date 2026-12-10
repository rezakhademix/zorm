package zorm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type lookupReadErrorKey struct{}
type lookupReadErrorSettings struct {
	stage string
	err   error
}

type lookupReadErrorParent struct {
	ID       int
	Name     string
	Children []*lookupReadErrorChild
}

func (lookupReadErrorParent) TableName() string { return "lookup_read_parents" }
func (lookupReadErrorParent) ChildrenRelation() HasMany[lookupReadErrorChild] {
	return HasMany[lookupReadErrorChild]{ForeignKey: "parent_id"}
}
func (*lookupReadErrorParent) AfterFind(ctx context.Context) error {
	settings, _ := ctx.Value(lookupReadErrorKey{}).(lookupReadErrorSettings)
	if settings.stage == "parent" {
		return settings.err
	}
	return nil
}

type lookupReadErrorChild struct {
	ID       int
	ParentID int
}

func (lookupReadErrorChild) TableName() string { return "lookup_read_children" }
func (*lookupReadErrorChild) AfterFind(ctx context.Context) error {
	settings, _ := ctx.Value(lookupReadErrorKey{}).(lookupReadErrorSettings)
	if settings.stage == "child" {
		return settings.err
	}
	return nil
}

func TestLookupReadErrors_DoNotCreateOnHookFailure(t *testing.T) {
	marker := errors.New("required related record missing")
	for _, operation := range []string{"FirstOrCreate", "UpdateOrCreate"} {
		for _, stage := range []string{"parent", "child"} {
			for _, mode := range []string{"direct", "cached", "transaction"} {
				for name, hookErr := range map[string]error{
					"not found":   ErrRecordNotFound,
					"wrapped":     fmt.Errorf("hook: %w", ErrRecordNotFound),
					"joined":      errors.Join(marker, ErrRecordNotFound),
					"sql no rows": sql.ErrNoRows,
					"ordinary":    marker,
				} {
					t.Run(operation+"/"+stage+"/"+mode+"/"+name, func(t *testing.T) {
						db, err := sql.Open("sqlite3", ":memory:")
						if err != nil {
							t.Fatal(err)
						}
						defer db.Close()
						db.SetMaxOpenConns(1)
						if _, err := db.Exec(`CREATE TABLE lookup_read_parents(id INTEGER PRIMARY KEY,name TEXT);
							CREATE TABLE lookup_read_children(id INTEGER PRIMARY KEY,parent_id INTEGER);
							INSERT INTO lookup_read_parents VALUES(1,'existing');
							INSERT INTO lookup_read_children VALUES(10,1)`); err != nil {
							t.Fatal(err)
						}
						q := New[lookupReadErrorParent]().SetDB(db).With("Children")
						scope := NewTrackingScope()
						defer scope.Close()
						q.WithTrackingScope(scope)
						if mode == "cached" {
							cache := NewStmtCache(8)
							defer cache.Close()
							q.WithStmtCache(cache)
						}
						ctx := context.WithValue(context.Background(), lookupReadErrorKey{}, lookupReadErrorSettings{stage, hookErr})
						run := func(q *Model[lookupReadErrorParent]) error {
							var result *lookupReadErrorParent
							var err error
							attributes := map[string]any{"name": "existing"}
							if operation == "FirstOrCreate" {
								result, err = q.FirstOrCreate(ctx, attributes, nil)
							} else {
								result, err = q.UpdateOrCreate(ctx, attributes, map[string]any{"name": "changed"})
							}
							if result != nil {
								ClearOriginals(result)
								t.Error("hook failure returned an entity")
							}
							want := hookErr
							if stage == "parent" && hookErr == sql.ErrNoRows {
								want = ErrRecordNotFound // Existing WrapQueryError compatibility.
							}
							if !errors.Is(err, want) {
								t.Errorf("hook error lost: got %v, want %v", err, want)
							}
							return err
						}
						if mode == "transaction" {
							err = q.Transaction(ctx, func(tx *Tx) error { return run(q.WithTx(tx)) })
						} else {
							err = run(q)
						}
						if err == nil {
							t.Error("hook failure reported success")
						}
						var count int
						if err := db.QueryRow("SELECT COUNT(*) FROM lookup_read_parents").Scan(&count); err != nil {
							t.Fatal(err)
						}
						if count != 1 {
							t.Errorf("hook failure created duplicate rows: count=%d", count)
						}
						var stored string
						if err := db.QueryRow("SELECT name FROM lookup_read_parents WHERE id=1").Scan(&stored); err != nil || stored != "existing" {
							t.Errorf("failed lookup modified existing row: name=%q err=%v", stored, err)
						}
					})
				}
			}
		}
	}
}
