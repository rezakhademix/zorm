package zorm

import (
	"context"
	"database/sql"
	"slices"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type updateColumnsExcludedRecord struct {
	ID         int
	Name       string `zorm:"column:display_name"`
	Value      int
	CreatedAt  time.Time
	UpdatedAt  time.Time
	BeforeRuns int `zorm:"-"`
	AfterRuns  int `zorm:"-"`
}

func (updateColumnsExcludedRecord) TableName() string                     { return "excluded_column_records" }
func (r *updateColumnsExcludedRecord) BeforeUpdate(context.Context) error { r.BeforeRuns++; return nil }
func (r *updateColumnsExcludedRecord) AfterUpdate(context.Context) error  { r.AfterRuns++; return nil }

func TestUpdateColumns_ExclusionsPreservePendingChanges(t *testing.T) {
	ctx := context.Background()
	all := []string{"display_name", "value", "created_at", "updated_at"}
	for _, mode := range []string{"direct", "cached", "transaction"} {
		for _, scenario := range []struct {
			name              string
			columns, excluded []string
		}{
			{"mapped column", all, []string{"display_name"}},
			{"value", all, []string{"value"}},
			{"explicit timestamp", all, []string{"updated_at"}},
			{"implicit timestamp", []string{"display_name", "value", "created_at"}, []string{"updated_at"}},
			{"creation timestamp", all, []string{"created_at"}},
			{"all excluded", all, all},
			{"primary only", []string{"id"}, []string{"updated_at"}},
			{"no exclusions", all, nil},
		} {
			t.Run(mode+"/"+scenario.name, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE excluded_column_records(id INTEGER PRIMARY KEY, display_name TEXT, value INTEGER, created_at DATETIME, updated_at DATETIME);
					INSERT INTO excluded_column_records VALUES(1,'old',10,'2000-01-01','2000-01-01')`); err != nil {
					t.Fatal(err)
				}
				m := New[updateColumnsExcludedRecord]().SetDB(db)
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					m.WithStmtCache(cache)
				}
				entity, err := m.Find(ctx, 1)
				if err != nil {
					t.Fatal(err)
				}
				defer ClearOriginals(entity)
				oldTime := entity.CreatedAt
				newTime := time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)
				entity.Name, entity.Value, entity.CreatedAt, entity.UpdatedAt = "changed", 999, newTime, newTime
				query := m.Clone()
				for _, col := range scenario.excluded {
					query.Exclude(col)
				}
				if scenario.name == "all excluded" || scenario.name == "primary only" {
					if _, err := db.Exec(`CREATE TRIGGER reject_update BEFORE UPDATE ON excluded_column_records BEGIN SELECT RAISE(FAIL,'unexpected UPDATE'); END`); err != nil {
						t.Fatal(err)
					}
				}
				write := func(q *Model[updateColumnsExcludedRecord]) error {
					return q.UpdateColumns(ctx, entity, scenario.columns...)
				}
				if mode == "transaction" {
					err = query.Transaction(ctx, func(tx *Tx) error { return write(query.WithTx(tx)) })
				} else {
					err = write(query)
				}
				if err != nil {
					t.Fatal(err)
				}
				if entity.BeforeRuns != 1 || entity.AfterRuns != 1 {
					t.Errorf("hooks ran %d/%d times", entity.BeforeRuns, entity.AfterRuns)
				}
				var stored updateColumnsExcludedRecord
				if err := db.QueryRow("SELECT display_name,value,created_at,updated_at FROM excluded_column_records WHERE id=1").Scan(&stored.Name, &stored.Value, &stored.CreatedAt, &stored.UpdatedAt); err != nil {
					t.Fatal(err)
				}
				written := func(col string) bool {
					return (slices.Contains(scenario.columns, col) || col == "updated_at") && !slices.Contains(scenario.excluded, col)
				}
				wantName, wantValue, wantCreated, wantUpdated := "old", 10, oldTime, oldTime
				if written("display_name") {
					wantName = entity.Name
				}
				if written("value") {
					wantValue = entity.Value
				}
				if written("created_at") {
					wantCreated = entity.CreatedAt
				}
				if written("updated_at") {
					wantUpdated = entity.UpdatedAt
				}
				if stored.Name != wantName || stored.Value != wantValue || !stored.CreatedAt.Equal(wantCreated) || !stored.UpdatedAt.Equal(wantUpdated) {
					t.Errorf("wrong persisted columns: %+v", stored)
				}
				for _, col := range all {
					if dirty := m.IsDirtyField(entity, col); dirty == written(col) {
						t.Errorf("column %s dirty=%v written=%v", col, dirty, written(col))
					}
				}
				if _, err := db.Exec("DROP TRIGGER IF EXISTS reject_update"); err != nil {
					t.Fatal(err)
				}
				if err := m.Save(ctx, entity); err != nil {
					t.Fatal(err)
				}
				if m.HasDirtyFields(entity) {
					t.Error("follow-up Save did not persist pending exclusions")
				}
			})
		}
	}
}
