package zorm

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

type chunkNullableRow struct {
	ID   int
	Rank *int
}

func TestChunk_RejectsNonUniqueJoinCursor(t *testing.T) {
	db := setupSaveDB(t)
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE chunk_links (item_id INTEGER);
		INSERT INTO chunk_links VALUES (1), (1), (2)`); err != nil {
		t.Fatal(err)
	}
	m := New[saveItem]().SetDB(db).Join("chunk_links", "save_items.id", "=", "chunk_links.item_id")
	called := false
	err := m.Chunk(context.Background(), 1, func([]*saveItem) error {
		called = true
		return nil
	})
	if !errors.Is(err, ErrInvalidModel) || called {
		t.Fatalf("joined Chunk callback = %v, error = %v", called, err)
	}
}

func TestChunk_PreservesDistinctProjection(t *testing.T) {
	db := setupSaveDB(t)
	defer db.Close()
	if _, err := db.Exec("UPDATE save_items SET name = 'same'"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	m := New[saveItem]().SetDB(db).Distinct()
	called := false
	err := m.Clone().Select("name").Chunk(ctx, 1, func([]*saveItem) error {
		called = true
		return nil
	})
	if !errors.Is(err, ErrInvalidModel) || called {
		t.Errorf("DISTINCT name callback = %v, error = %v", called, err)
	}

	var ids []int
	err = m.Select("id").Chunk(ctx, 1, func(rows []*saveItem) error {
		ids = append(ids, rows[0].ID)
		ClearOriginals(rows[0])
		return nil
	})
	if err != nil || !reflect.DeepEqual(ids, []int{1, 2}) {
		t.Errorf("DISTINCT id returned %v, error = %v", ids, err)
	}
}

func (chunkNullableRow) TableName() string { return "chunk_nullable_rows" }

func TestChunk_CursorHandlesOrFiltersAndNullableOrder(t *testing.T) {
	for _, direction := range []string{"ASC", "DESC", "OR"} {
		t.Run(direction, func(t *testing.T) {
			db := setupSaveDB(t)
			defer db.Close()
			if _, err := db.Exec(`CREATE TABLE chunk_nullable_rows (id INTEGER PRIMARY KEY, rank INTEGER);
			INSERT INTO chunk_nullable_rows VALUES (1, NULL), (2, 10), (3, 10), (4, NULL), (5, 20)`); err != nil {
				t.Fatal(err)
			}
			m := New[chunkNullableRow]().SetDB(db)
			want := []int{1, 4, 2, 3, 5}
			if direction == "DESC" {
				want = []int{5, 2, 3, 1, 4}
			}
			if direction == "OR" {
				m.Where("id", 1).OrWhere("id", 2)
				want = []int{1, 2}
			} else {
				m.OrderBy("rank", direction)
			}
			var seen []int
			err := m.Chunk(context.Background(), 1, func(rows []*chunkNullableRow) error {
				for _, row := range rows {
					seen = append(seen, row.ID)
					ClearOriginals(row)
				}
				if len(seen) > len(want) {
					t.Fatalf("cursor repeated rows: %v", seen)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(seen, want) {
				t.Fatalf("cursor order: %v, want %v", seen, want)
			}
		})
	}
}
