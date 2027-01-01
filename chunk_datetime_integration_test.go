package zorm_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/rezakhademix/zorm"
)

type chunkEvent struct {
	ID        int
	CreatedAt *time.Time
}

func TestChunkSQLiteDatetime(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`CREATE TABLE events(id INTEGER PRIMARY KEY, created_at DATETIME);
 INSERT INTO events VALUES(1,'2024-01-01 10:00:00'),(2,'2024-01-01 10:00:00'),
 (3,'2024-01-01 10:00:00.001'),(4,'2024-01-01 10:00:00+00:00'),(5,NULL),(6,1700000000)`)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		dir  string
		want []int
	}{{"ASC", []int{5, 6, 1, 2, 4, 3}}, {"DESC", []int{3, 4, 1, 2, 6, 5}}} {
		for _, size := range []int{1, 2, 3, 7} {
			t.Run(fmt.Sprintf("%s/%d", tc.dir, size), func(t *testing.T) {
				q := zorm.New[chunkEvent]().SetDB(db).Table("events").OrderBy("created_at", tc.dir)
				if size == 2 {
					q.Select("id")
				}
				if size == 3 {
					q.Distinct().Select("id", "created_at")
				}
				var got []int
				err := q.Chunk(context.Background(), size, func(rows []*chunkEvent) error {
					for _, r := range rows {
						got = append(got, r.ID)
						if r.ID != 5 && r.CreatedAt == nil {
							t.Fatal("missing timestamp")
						}
						if len(got) > len(tc.want) {
							return errors.New("cursor repeated rows")
						}
					}
					return nil
				})
				if err != nil || !slices.Equal(got, tc.want) {
					t.Fatalf("ids %v, want %v, err %v", got, tc.want, err)
				}
			})
		}
	}
}
