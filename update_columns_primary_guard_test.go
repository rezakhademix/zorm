package zorm

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type updateColumnsMissingKey struct {
	Name      string
	UpdatedAt time.Time
	Hooks     int `zorm:"-"`
}

func (r *updateColumnsMissingKey) BeforeUpdate(context.Context) error { r.Hooks++; return nil }
func (r *updateColumnsMissingKey) AfterUpdate(context.Context) error  { r.Hooks++; return nil }

type updateColumnsUnknownKey struct {
	ID   int
	Name string
}

func (updateColumnsUnknownKey) PrimaryKey() string { return "missing_key" }

type updateColumnsCustomKey struct {
	Key  string `zorm:"column:record_key;primary"`
	Name string
}

func (updateColumnsCustomKey) TableName() string { return "primary_guard_records" }

func TestUpdateColumns_MissingPrimaryFailsBeforeHooksAndSQL(t *testing.T) {
	for _, mode := range []string{"direct", "cached", "transaction", "nil database"} {
		t.Run(mode, func(t *testing.T) {
			defer func() {
				if p := recover(); p != nil {
					t.Errorf("missing primary key panicked: %v", p)
				}
			}()
			calls := 0
			db := openFailureDB(t, &failureDB{onExec: func(string) { calls++ }, onBegin: func() { calls++ }})
			q := New[updateColumnsMissingKey]().SetDB(db)
			if mode == "cached" {
				cache := NewStmtCache(8)
				defer cache.Close()
				q.WithStmtCache(cache)
			}
			if mode == "transaction" {
				tx, err := db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				q = q.WithTx(&Tx{Tx: tx})
			}
			if mode == "nil database" {
				q.SetDB(nil)
			}
			calls = 0
			entity := &updateColumnsMissingKey{Name: "changed"}
			err := q.UpdateColumns(context.Background(), entity, "name")
			if !errors.Is(err, ErrInvalidModel) || !strings.Contains(err.Error(), "primary key") {
				t.Errorf("wrong primary-key error: %v", err)
			}
			if calls != 0 || entity.Hooks != 0 || !entity.UpdatedAt.IsZero() {
				t.Errorf("invalid model caused side effects: calls=%d entity=%+v", calls, entity)
			}
		})
	}
}

func TestUpdateColumns_UnknownCustomPrimaryAndEmptyUpdates(t *testing.T) {
	defer func() {
		if p := recover(); p != nil {
			t.Errorf("unmapped custom primary panicked: %v", p)
		}
	}()
	db := openFailureDB(t, &failureDB{})
	q := New[updateColumnsUnknownKey]().SetDB(db)
	err := q.UpdateColumns(context.Background(), &updateColumnsUnknownKey{ID: 1, Name: "x"}, "name")
	if !errors.Is(err, ErrInvalidModel) {
		t.Errorf("unmapped custom primary: %v", err)
	}
	if err := New[updateColumnsMissingKey]().UpdateColumns(context.Background(), &updateColumnsMissingKey{}); err != nil {
		t.Errorf("empty update should remain a no-op: %v", err)
	}
	if err := New[updateColumnsMissingKey]().UpdateColumns(context.Background(), nil, "name"); !errors.Is(err, ErrNilPointer) {
		t.Errorf("nil entity: %v", err)
	}
}

func TestUpdateColumns_ValidCustomPrimaryStillScopesUpdate(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE primary_guard_records(record_key TEXT PRIMARY KEY, name TEXT);
		INSERT INTO primary_guard_records VALUES('first','old'),('second','keep')`); err != nil {
		t.Fatal(err)
	}
	q := New[updateColumnsCustomKey]().SetDB(db)
	if err := q.UpdateColumns(context.Background(), &updateColumnsCustomKey{Key: "first", Name: "changed"}, "name"); err != nil {
		t.Fatal(err)
	}
	var name string
	if err := db.QueryRow("SELECT name FROM primary_guard_records WHERE record_key='first'").Scan(&name); err != nil || name != "changed" {
		t.Fatalf("custom primary update: %s %v", name, err)
	}
	if err := db.QueryRow("SELECT name FROM primary_guard_records WHERE record_key='second'").Scan(&name); err != nil || name != "keep" {
		t.Fatalf("unrelated row changed: %s %v", name, err)
	}
}
