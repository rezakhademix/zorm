package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type terminalGuardParent struct {
	ID       int
	Children []*terminalGuardChild
}

func (terminalGuardParent) TableName() string { return "terminal_parents" }
func (terminalGuardParent) ChildrenRelation() HasMany[terminalGuardChild] {
	return HasMany[terminalGuardChild]{ForeignKey: "parent_id"}
}
func (terminalGuardParent) PeersRelation() BelongsToMany[terminalGuardChild] {
	return BelongsToMany[terminalGuardChild]{PivotTable: "terminal_links", ForeignKey: "parent_id", RelatedKey: "child_id"}
}

type terminalGuardChild struct {
	ID       int
	ParentID int
}

func (terminalGuardChild) TableName() string { return "terminal_children" }

func TestRelationTerminals_RejectBuilderErrorsBeforeDatabaseWork(t *testing.T) {
	ctx := context.Background()
	for _, operation := range []string{"Attach", "Detach", "Sync", "Load", "LoadSlice", "LoadMorph"} {
		for _, binding := range []string{"none", "transaction"} {
			for _, invalid := range []string{"where", "nil transaction", "empty transaction", "nested CTE"} {
				for _, empty := range []bool{false, true} {
					t.Run(operation+"/"+binding+"/"+invalid+map[bool]string{false: "/populated", true: "/empty"}[empty], func(t *testing.T) {
						calls := 0
						db := openFailureDB(t, &failureDB{
							onBegin: func() { calls++ },
							onExec:  func(string) { calls++ },
							query: func(string) (driver.Rows, error) {
								calls++
								return &failureRows{columns: []string{"id", "parent_id"}}, nil
							},
						})
						q := New[terminalGuardParent]().SetDB(db)
						q.dialect = DialectSQLite
						if binding == "transaction" {
							tx, err := db.BeginTx(ctx, nil)
							if err != nil {
								t.Fatal(err)
							}
							defer tx.Rollback()
							q = q.WithTx(&Tx{Tx: tx})
						}
						switch invalid {
						case "where":
							q.Where("id; invalid", 1)
						case "nil transaction":
							q = q.WithTx(nil)
						case "empty transaction":
							q = q.WithTx(&Tx{})
						case "nested CTE":
							q.WithCTE("scope", New[terminalGuardParent]().Where("id; invalid", 1))
						}
						want := q.GetBuildErr()
						if want == nil {
							t.Fatal("test must establish a builder error")
						}
						calls = 0
						parent := &terminalGuardParent{ID: 1, Children: []*terminalGuardChild{{ID: 9}}}
						parents, ids := []*terminalGuardParent{parent}, []any{2}
						if empty {
							parents, ids = nil, nil
						}
						var err error
						switch operation {
						case "Attach":
							err = q.Attach(ctx, parent, "Peers", ids, nil)
						case "Detach":
							err = q.Detach(ctx, parent, "Peers", ids)
						case "Sync":
							err = q.Sync(ctx, parent, "Peers", ids, nil)
						case "Load":
							err = q.Load(ctx, parent, "Children")
						case "LoadSlice":
							err = q.LoadSlice(ctx, parents, "Children")
						case "LoadMorph":
							err = q.LoadMorph(ctx, parents, "Children", nil)
						}
						cause := ErrInvalidModel
						if invalid == "where" || invalid == "nested CTE" {
							cause = ErrInvalidColumnName
						}
						if !errors.Is(err, cause) || err.Error() != want.Error() {
							t.Errorf("got %v, want original builder error %v", err, want)
						}
						if calls != 0 {
							t.Errorf("invalid terminal performed %d database operations", calls)
						}
						if len(parent.Children) != 1 || parent.Children[0].ID != 9 {
							t.Error("invalid loader mutated existing relations")
						}
					})
				}
			}
		}
	}
}

func TestRelationTerminals_ValidOperationsAndRollback(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE terminal_parents(id INTEGER PRIMARY KEY);
		CREATE TABLE terminal_children(id INTEGER PRIMARY KEY, parent_id INTEGER);
		CREATE TABLE terminal_links(parent_id INTEGER, child_id INTEGER);
		INSERT INTO terminal_parents VALUES(1);
		INSERT INTO terminal_children VALUES(1,1), (2,1)`); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	m := New[terminalGuardParent]().SetDB(db)
	parent := &terminalGuardParent{ID: 1}
	if err := m.Attach(ctx, parent, "Peers", []any{1}, nil); err != nil {
		t.Fatal(err)
	}
	if err := m.Sync(ctx, parent, "Peers", []any{2}, nil); err != nil {
		t.Fatal(err)
	}
	if err := m.Load(ctx, parent, "Children"); err != nil {
		t.Fatal(err)
	}
	if len(parent.Children) != 2 {
		t.Fatalf("loaded %d children", len(parent.Children))
	}
	for _, child := range parent.Children {
		defer ClearOriginals(child)
	}
	abort := errors.New("rollback pivot changes")
	err = m.Transaction(ctx, func(tx *Tx) error {
		if err := m.WithTx(tx).Detach(ctx, parent, "Peers", nil); err != nil {
			return err
		}
		return abort
	})
	if !errors.Is(err, abort) {
		t.Fatal(err)
	}
	var id int
	if err := db.QueryRow("SELECT child_id FROM terminal_links").Scan(&id); err != nil || id != 2 {
		t.Fatalf("rollback did not retain association: %d %v", id, err)
	}
	if err := m.Detach(ctx, parent, "Peers", nil); err != nil {
		t.Fatal(err)
	}
}
