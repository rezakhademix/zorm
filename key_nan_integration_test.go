package zorm_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/rezakhademix/zorm"
)

type scoreRow struct {
	ID        int
	Score     float64
	Name      string
	CreatedAt time.Time
}

func TestUpdateManyByKeyNaN(t *testing.T) { checkUpdateManyByKeyNaN(t, "sqlite3") }

func TestPostgres_UpdateManyByKeyNaN(t *testing.T) {
	postgresDrivers(t, checkUpdateManyByKeyNaN)
}

func checkUpdateManyByKeyNaN(t *testing.T, driver string) {
	db := regressionDB(t, driver,
		"CREATE TEMP TABLE score_rows(id INTEGER PRIMARY KEY,score DOUBLE PRECISION,name TEXT,created_at TIMESTAMP)",
		"INSERT INTO score_rows VALUES(1,1.5,'old','2024-01-01 00:00:00')",
	)
	ctx := context.Background()
	q := zorm.New[scoreRow]().SetDB(db)
	type score float64
	nan := math.NaN()
	large := map[float64]string{nan: "bad", 1.5: "bad"}
	for i := 0; i < 501; i++ {
		large[float64(i)] = "bad"
	}
	for _, tc := range []struct {
		name, col string
		updates   any
	}{
		{"float64", "name", map[float64]string{nan: "bad"}},
		{"float32", "name", map[float32]string{float32(nan): "bad"}},
		{"alias", "name", map[score]string{score(nan): "bad"}},
		{"interface", "name", map[any]string{nan: "bad"}},
		{"pointer", "name", map[*float64]string{&nan: "bad"}},
		{"timestamp", "created_at", map[float64]time.Time{nan: time.Now()}},
		{"chunked", "name", large},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := q.UpdateManyByKey(ctx, "score", tc.col, tc.updates); !errors.Is(err, zorm.ErrInvalidModel) {
				t.Fatalf("expected invalid key error, got %v", err)
			}
		})
	}
	row, err := q.Find(ctx, 1)
	if err != nil || row.Name != "old" {
		t.Fatalf("unexpected change %+v err=%v", row, err)
	}
	if err := q.UpdateManyByKey(ctx, "score", "name", map[float64]string{1.5: "ok"}); err != nil {
		t.Fatal(err)
	}
	row, err = q.Find(ctx, 1)
	if err != nil || row.Name != "ok" {
		t.Fatalf("ordinary float key %+v err=%v", row, err)
	}
}
