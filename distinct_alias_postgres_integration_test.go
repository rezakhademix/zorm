package zorm_test

import (
	"context"
	"testing"

	"github.com/rezakhademix/zorm"
)

type aliasResult struct {
	Name  string
	Label int
}

func TestPostgres_DistinctByAliasTotals(t *testing.T) {
	for _, driver := range []string{"pgx", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			db := regressionDB(t, driver,
				"CREATE TEMP TABLE counts(id INTEGER PRIMARY KEY,name TEXT,n INTEGER)",
				"INSERT INTO counts VALUES(1,'same',1),(2,'same',2),(3,'other',3),(4,'same',1)",
			)
			for _, alias := range []string{"label", "name"} {
				t.Run(alias, func(t *testing.T) {
					ctx := context.Background()
					q := zorm.New[aliasResult]().SetDB(db).Table("counts").Select("n AS "+alias).DistinctBy(alias).Where("id", ">", 0).OrderBy(alias, "ASC")
					rows, err := q.Get(ctx)
					if err != nil || len(rows) != 3 {
						t.Fatalf("rows=%v err=%v", rows, err)
					}
					if total, err := q.Count(ctx); err != nil || total != 3 {
						t.Errorf("count=%d err=%v", total, err)
					}
					page, err := q.Paginate(ctx, 3, 1)
					if err != nil || page.Total != 3 || page.LastPage != 3 || len(page.Data) != 1 {
						t.Errorf("page=%+v err=%v", page, err)
					}
				})
			}
		})
	}
}
