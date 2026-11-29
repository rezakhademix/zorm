package zorm

import (
	"context"
	"testing"
)

// A projected lookup leaves unselected struct fields zero. Updating an
// existing row must only persist the columns supplied in values.
func TestUpdateOrCreate_PreservesUnselectedColumns(t *testing.T) {
	for _, mode := range []string{"direct", "cached", "transaction"} {
		t.Run(mode, func(t *testing.T) {
			db := setupSaveDB(t)
			defer db.Close()
			ctx := context.Background()
			m := New[saveItem]().SetDB(db).Select("id", "name")
			if mode == "cached" {
				cache := NewStmtCache(10)
				defer cache.Close()
				m.WithStmtCache(cache)
			}
			write := func(q *Model[saveItem]) error {
				entity, err := q.UpdateOrCreate(ctx, map[string]any{"id": 1}, map[string]any{"name": "changed"})
				if entity != nil {
					defer ClearOriginals(entity)
				}
				return err
			}
			var err error
			if mode == "transaction" {
				err = m.Transaction(ctx, func(tx *Tx) error { return write(m.WithTx(tx)) })
			} else {
				err = write(m)
			}
			if err != nil {
				t.Fatal(err)
			}
			var name string
			var value int
			if err := db.QueryRow(`SELECT name, value FROM save_items WHERE id = 1`).Scan(&name, &value); err != nil {
				t.Fatal(err)
			}
			if name != "changed" || value != 10 {
				t.Fatalf("stored name=%q value=%d, want changed/10", name, value)
			}
		})
	}
}

type updateOrCreateHookItem struct {
	ID   int
	Name string
}

func (updateOrCreateHookItem) TableName() string { return "save_items" }

func (item *updateOrCreateHookItem) AfterFind(context.Context) error {
	item.ID = 2
	return nil
}

func TestUpdateOrCreate_UsesKeyBeforeAfterFind(t *testing.T) {
	db := setupSaveDB(t)
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec("UPDATE save_items SET name = 'keep' WHERE id = 2"); err != nil {
		t.Fatal(err)
	}
	item, err := New[updateOrCreateHookItem]().SetDB(db).Select("name").
		UpdateOrCreate(ctx, map[string]any{"id": 1}, map[string]any{"name": "changed"})
	if err != nil {
		t.Fatal(err)
	}
	defer ClearOriginals(item)
	for id, want := range map[int]string{1: "changed", 2: "keep"} {
		var name string
		if err := db.QueryRow("SELECT name FROM save_items WHERE id = ?", id).Scan(&name); err != nil {
			t.Fatal(err)
		}
		if name != want {
			t.Errorf("row %d name = %q, want %q", id, name, want)
		}
	}
}
