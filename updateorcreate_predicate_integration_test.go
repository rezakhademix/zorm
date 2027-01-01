package zorm_test

import (
	"context"
	"errors"
	"testing"

	"github.com/rezakhademix/zorm"
)

type guardedEntry struct {
	ID       int
	TenantID *int
	Name     string
}

type afterLookupKey struct{}

func (*guardedEntry) AfterFind(ctx context.Context) error {
	if change, ok := ctx.Value(afterLookupKey{}).(func() error); ok {
		return change()
	}
	return nil
}

func TestUpdateOrCreateRechecksAttributes(t *testing.T) {
	checkUpdateOrCreateRechecksAttributes(t, "sqlite3")
}

func TestPostgres_UpdateOrCreateRechecksAttributes(t *testing.T) {
	postgresDrivers(t, checkUpdateOrCreateRechecksAttributes)
}

func checkUpdateOrCreateRechecksAttributes(t *testing.T, driver string) {
	db := regressionDB(t, driver,
		"CREATE TEMP TABLE guarded_entries (id INTEGER PRIMARY KEY, tenant_id INTEGER, name TEXT)",
	)
	for _, tc := range []struct {
		name   string
		tenant any
		move   bool
	}{{"tenant", 1, true}, {"null", nil, true}, {"unchanged", 1, false}} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := db.Exec("DELETE FROM guarded_entries"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("INSERT INTO guarded_entries VALUES (1,$1,'old')", tc.tenant); err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if tc.move {
				ctx = context.WithValue(ctx, afterLookupKey{}, func() error { _, err := db.Exec("UPDATE guarded_entries SET tenant_id=2 WHERE id=1"); return err })
			}
			q := zorm.New[guardedEntry]().SetDB(db).Table("guarded_entries").Select("name").Where("name", "old").OrWhere("name", "other")
			_, err := q.UpdateOrCreate(ctx, map[string]any{"id": 1, "tenant_id": tc.tenant}, map[string]any{"name": "new"})
			want := "new"
			if tc.move {
				want = "old"
				if !errors.Is(err, zorm.ErrRecordNotFound) {
					t.Errorf("changed tenant: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			var got string
			if err := db.QueryRow("SELECT name FROM guarded_entries WHERE id=1").Scan(&got); err != nil || got != want {
				t.Fatalf("name=%q, want %q err=%v", got, want, err)
			}
		})
	}
}
