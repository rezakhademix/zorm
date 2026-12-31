package zorm

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"

	_ "github.com/lib/pq"
)

func TestPostgres_IdentifiersAndSavepointCleanup(t *testing.T) {
	dsn := os.Getenv("ZORM_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("ZORM_POSTGRES_DSN is not set")
	}
	for _, driver := range []string{"pgx", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			db, err := sql.Open(driver, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			ctx := context.Background()
			_, err = db.Exec(`CREATE TEMP TABLE canceled_lookups(id SERIAL PRIMARY KEY,name TEXT);
   CREATE TEMP TABLE reserved_rows("primary" SERIAL PRIMARY KEY,"order" INT,"group" TEXT,foo$tag$ INT DEFAULT 7);
   CREATE TEMP TABLE rl_users(id INT PRIMARY KEY);
   CREATE TEMP TABLE rl_posts(id INT PRIMARY KEY,user_id INT,zorm_row_num INT);
   INSERT INTO rl_users VALUES(1);
   INSERT INTO rl_posts VALUES(1,1,0),(2,1,999)`)
			if err != nil {
				t.Fatal(err)
			}
			t.Run("savepoint", func(t *testing.T) {
				q := New[canceledLookup]().SetDB(db)
				rejected := errors.New("reject")
				err := q.Transaction(ctx, func(tx *Tx) error {
					child, cancel := context.WithCancel(ctx)
					defer cancel()
					child = context.WithValue(child, cancelHookKey{}, func() error { cancel(); return rejected })
					_, err := q.WithTx(tx).FirstOrCreate(child, map[string]any{"name": "new"}, nil)
					if !errors.Is(err, rejected) || errors.Is(err, ErrRollbackFailed) {
						t.Errorf("unexpected hook error: %v", err)
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				if n, err := q.Count(ctx); err != nil || n != 0 {
					t.Errorf("persisted rows=%d, error=%v", n, err)
				}
			})
			t.Run("reserved and dollar identifiers", func(t *testing.T) {
				q := New[reservedColumnRow]().SetDB(db)
				row := &reservedColumnRow{Order: 4, Group: "first"}
				if err := q.Create(ctx, row); err != nil {
					t.Fatal(err)
				}
				defer ClearOriginals(row)
				row.Order++
				if err := q.Save(ctx, row); err != nil {
					t.Fatal(err)
				}
				got, err := q.Clone().Select("order", "group").Where("group", "first").OrderBy("order", "ASC").First(ctx)
				if err != nil || got.Order != 5 {
					t.Fatalf("row=%v err=%v", got, err)
				}
				defer ClearOriginals(got)
				rows, err := q.Raw(`SELECT foo$tag$ AS "order" FROM reserved_rows WHERE "primary" = ?`, row.ID).Get(ctx)
				if err != nil || len(rows) != 1 || rows[0].Order != 7 {
					t.Fatalf("rows=%v err=%v", rows, err)
				}
				ClearOriginals(rows[0])
			})
			t.Run("rank", func(t *testing.T) {
				row, err := New[rankedParent]().SetDB(db).WithCallback("Posts", func(q *Model[rankedPost]) { q.OrderBy("id", "DESC").Limit(1) }).First(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer ClearOriginals(row)
				if len(row.Posts) != 1 || row.Posts[0].ZormRowNum != 999 {
					t.Fatalf("wrong posts: %+v", row.Posts)
				}
				ClearOriginals(row.Posts[0])
			})
		})
	}
}
