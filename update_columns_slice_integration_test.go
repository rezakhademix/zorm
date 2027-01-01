package zorm_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/rezakhademix/zorm"
)

type sliceItem struct {
	ID        int
	Name      string
	Balance   int
	UpdatedAt time.Time
}

func TestUpdateColumnsKeepsCallerSlice(t *testing.T) {
	checkUpdateColumnsKeepsCallerSlice(t, "sqlite3")
}

func TestPostgres_UpdateColumnsKeepsCallerSlice(t *testing.T) {
	postgresDrivers(t, checkUpdateColumnsKeepsCallerSlice)
}

func checkUpdateColumnsKeepsCallerSlice(t *testing.T, driver string) {
	db := regressionDB(t, driver,
		"CREATE TEMP TABLE slice_items(id INTEGER PRIMARY KEY,name TEXT,balance INTEGER,updated_at TIMESTAMP)",
		"INSERT INTO slice_items VALUES(1,'old',1,NULL)",
	)
	ctx := context.Background()
	q := zorm.New[sliceItem]().SetDB(db)
	row := &sliceItem{ID: 1, Name: "new", Balance: 5}
	columns := []string{"name", "balance", "updated_at"}
	original := slices.Clone(columns)
	for _, group := range [][]string{columns[:1], columns[1:2], columns[2:]} {
		if err := q.UpdateColumns(ctx, row, group...); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(columns, original) {
			t.Errorf("caller slice changed to %v", columns)
		}
	}
	stored, err := q.Find(ctx, 1)
	if err != nil || stored.Name != "new" || stored.Balance != 5 || stored.UpdatedAt.IsZero() {
		t.Fatalf("stored %+v err=%v", stored, err)
	}
}
