package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
)

func TestWhereHas_RejectsUnsupportedScopesBeforeReadsAndWrites(t *testing.T) {
	ctx := context.Background()
	for _, shape := range []string{"group", "having", "group and having", "raw", "join", "CTE", "offset"} {
		for _, input := range []string{"callback", "builder"} {
			t.Run(shape+"/"+input, func(t *testing.T) {
				apply := func(q *Model[terminalGuardChild]) {
					switch shape {
					case "group":
						q.GroupBy("parent_id")
					case "having":
						q.Having("COUNT(*) > ?", 1)
					case "group and having":
						q.GroupBy("parent_id").Having("COUNT(*) > ?", 1)
					case "raw":
						q.Raw("SELECT * FROM terminal_children WHERE 1=0")
					case "join":
						q.Join("terminal_links", "terminal_links.child_id", "=", "terminal_children.id")
					case "CTE":
						q.WithCTE("scope", "SELECT 1")
					case "offset":
						q.Offset(1)
					}
				}
				var constraint any = apply
				if input == "builder" {
					child := New[terminalGuardChild]()
					apply(child)
					constraint = child
				}
				calls := 0
				db := openFailureDB(t, &failureDB{onExec: func(string) { calls++ }, query: func(string) (driver.Rows, error) {
					calls++
					return &failureRows{columns: []string{"id"}}, nil
				}})
				q := New[terminalGuardParent]().SetDB(db).WhereHas("Children", constraint)
				if !errors.Is(q.GetBuildErr(), ErrInvalidModel) {
					t.Errorf("unsupported scope accepted: %v", q.GetBuildErr())
				}
				if _, err := q.Get(ctx); !errors.Is(err, ErrInvalidModel) {
					t.Errorf("Get: %v", err)
				}
				if _, err := q.Count(ctx); !errors.Is(err, ErrInvalidModel) {
					t.Errorf("Count: %v", err)
				}
				if err := q.Delete(ctx); !errors.Is(err, ErrInvalidModel) {
					t.Errorf("Delete: %v", err)
				}
				if err := q.UpdateMany(ctx, map[string]any{"id": 9}); !errors.Is(err, ErrInvalidModel) {
					t.Errorf("UpdateMany: %v", err)
				}
				if calls != 0 {
					t.Errorf("unsupported scope reached database %d times", calls)
				}
			})
		}
	}
}

func TestWhereHas_SupportedPredicatesRemainCorrelated(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE terminal_parents(id INTEGER PRIMARY KEY);
		CREATE TABLE terminal_children(id INTEGER PRIMARY KEY, parent_id INTEGER);
		INSERT INTO terminal_parents VALUES(1),(2),(3);
		INSERT INTO terminal_children VALUES(10,1),(20,2)`); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	q := New[terminalGuardParent]().SetDB(db).WhereHas("Children", func(child *Model[terminalGuardChild]) {
		child.Where("id", 10).OrWhere("id", 999).OrderBy("id", "DESC").Limit(1)
	})
	rows, err := q.Get(ctx)
	if err != nil || len(rows) != 1 || rows[0].ID != 1 {
		t.Fatalf("wrong correlated results: %v %v", rows, err)
	}
	defer ClearOriginals(rows[0])
	if err := q.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM terminal_parents").Scan(&count); err != nil || count != 2 {
		t.Fatalf("wrong delete scope: %d %v", count, err)
	}
}
