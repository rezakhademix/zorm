package zorm_test

import (
	"context"
	"testing"
	"time"

	"github.com/rezakhademix/zorm"
)

type caseStamp struct {
	ID        int
	CreatedAt time.Time
}

func TestCreatedAtColumnCase(t *testing.T) { checkCreatedAtColumnCase(t, "sqlite3") }

func TestPostgres_CreatedAtColumnCase(t *testing.T) {
	postgresDrivers(t, checkCreatedAtColumnCase)
}

func checkCreatedAtColumnCase(t *testing.T, driver string) {
	db := regressionDB(t, driver,
		"CREATE TEMP TABLE case_stamps(id INTEGER PRIMARY KEY, created_at TIMESTAMP)",
		"INSERT INTO case_stamps VALUES(1,'2024-01-01 00:00:00')",
	)
	ctx := context.Background()
	q := zorm.New[caseStamp]().SetDB(db).Where("id", 1)
	for _, column := range []string{"CREATED_AT", "Created_At", "created_at"} {
		for _, mode := range []string{"many", "force", "key"} {
			t.Run(column+"/"+mode, func(t *testing.T) {
				for _, value := range []any{time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), time.Time{}, nil} {
					var err error
					switch mode {
					case "many":
						err = q.UpdateMany(ctx, map[string]any{column: value})
					case "force":
						err = q.ForceUpdateAll(ctx, map[string]any{column: value})
					case "key":
						err = q.UpdateManyByKey(ctx, "id", column, map[int]any{1: value})
					}
					if err != nil {
						t.Fatal(err)
					}
					var got time.Time
					if err := db.QueryRow("SELECT created_at FROM case_stamps WHERE id=1").Scan(&got); err != nil || got.Year() != 2025 {
						t.Fatalf("value=%v got %v err=%v", value, got, err)
					}
				}
			})
		}
	}
}
