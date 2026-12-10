package zorm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type selfKeyBatchRow struct {
	ID    int
	Value int
}

func (selfKeyBatchRow) TableName() string { return "self_key_batch_rows" }

func TestUpdateManyByKey_SelfKeyChunkGuard(t *testing.T) {
	for _, size := range []int{0, 1, 500, 501, 1001} {
		for _, lookup := range []string{"value", "VALUE", "self_key_batch_rows.value"} {
			for _, bound := range []bool{false, true} {
				t.Run(fmt.Sprintf("size=%d/lookup=%s/tx=%t", size, lookup, bound), func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					_, err = db.Exec(`CREATE TABLE self_key_batch_rows(id INTEGER PRIMARY KEY, value INTEGER);
						WITH RECURSIVE ids(id) AS (SELECT 1 UNION ALL SELECT id+1 FROM ids WHERE id<1001)
						INSERT INTO self_key_batch_rows SELECT id,id FROM ids`)
					if err != nil {
						t.Fatal(err)
					}
					updates := make(map[int]int, size)
					for i := 1; i <= size; i++ {
						updates[i] = i + 1
					}
					ctx := context.Background()
					run := func(q *Model[selfKeyBatchRow], handle queryExecutor) {
						err := q.UpdateManyByKey(ctx, lookup, "value", updates)
						if size > 500 {
							if !errors.Is(err, ErrInvalidModel) {
								t.Errorf("unsafe chunked self-key update returned %v, want ErrInvalidModel", err)
							}
						} else if err != nil {
							t.Fatal(err)
						}
						var wrong int
						query := "SELECT COUNT(*) FROM self_key_batch_rows WHERE value <> id"
						var args []any
						if size <= 500 {
							query = "SELECT COUNT(*) FROM self_key_batch_rows WHERE value <> id + CASE WHEN id <= ? THEN 1 ELSE 0 END"
							args = []any{size}
						}
						if err := handle.QueryRowContext(ctx, query, args...).Scan(&wrong); err != nil {
							t.Fatal(err)
						}
						if wrong != 0 {
							t.Errorf("%d rows have unexpected values", wrong)
						}
					}
					q := New[selfKeyBatchRow]().SetDB(db)
					if bound {
						if err := q.Transaction(ctx, func(tx *Tx) error {
							run(q.WithTx(tx), tx.Tx)
							return nil
						}); err != nil {
							t.Fatal(err)
						}
					} else {
						run(q, db)
					}
				})
			}
		}
	}
}
