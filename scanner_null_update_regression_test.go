package zorm

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type scannerNullUpdateRecord struct {
	ID       int
	Name     sql.NullString
	Count    sql.NullInt64
	Enabled  sql.NullBool
	Amount   sql.NullFloat64
	At       sql.NullTime
	Optional *sql.NullString
}

func (scannerNullUpdateRecord) TableName() string { return "scanner_null_updates" }

func TestUpdateOrCreate_NilClearsNullableScanners(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"direct", "cached", "transaction"} {
		for _, column := range []string{"name", "count", "enabled", "amount", "at", "optional"} {
			t.Run(mode+"/"+column, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE scanner_null_updates(id INTEGER PRIMARY KEY, name TEXT, count INTEGER, enabled BOOLEAN, amount REAL, at DATETIME, optional TEXT);
					INSERT INTO scanner_null_updates VALUES(1,'old',7,1,1.5,'2000-01-01','optional')`); err != nil {
					t.Fatal(err)
				}
				m := New[scannerNullUpdateRecord]().SetDB(db)
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					m.WithStmtCache(cache)
				}
				var entity *scannerNullUpdateRecord
				write := func(q *Model[scannerNullUpdateRecord]) error {
					var err error
					entity, err = q.UpdateOrCreate(ctx, map[string]any{"id": 1}, map[string]any{column: nil})
					return err
				}
				if mode == "transaction" {
					err = m.Transaction(ctx, func(tx *Tx) error { return write(m.WithTx(tx)) })
				} else {
					err = write(m)
				}
				if err != nil {
					t.Fatal(err)
				}
				defer ClearOriginals(entity)
				var null bool
				if err := db.QueryRow("SELECT " + column + " IS NULL FROM scanner_null_updates WHERE id=1").Scan(&null); err != nil {
					t.Fatal(err)
				}
				if !null {
					t.Error("explicit nil did not clear the stored scanner column")
				}
				if m.IsDirtyField(entity, column) {
					t.Error("successful null update left the column dirty")
				}
				if column != "name" && entity.Name.String != "old" {
					t.Error("omitted name was changed")
				}
				if column != "count" && entity.Count.Int64 != 7 {
					t.Error("omitted count was changed")
				}
				if err := m.Save(ctx, entity); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestLookupCreates_NilScannersAndNonNullValues(t *testing.T) {
	for _, operation := range []string{"UpdateOrCreate", "FirstOrCreate"} {
		t.Run(operation, func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Exec(`CREATE TABLE scanner_null_updates(id INTEGER PRIMARY KEY, name TEXT, count INTEGER, enabled BOOLEAN, amount REAL, at DATETIME, optional TEXT)`); err != nil {
				t.Fatal(err)
			}
			m := New[scannerNullUpdateRecord]().SetDB(db)
			values := map[string]any{"name": nil, "count": int64(0), "enabled": false, "amount": 2.5, "at": nil, "optional": nil}
			var entity *scannerNullUpdateRecord
			if operation == "UpdateOrCreate" {
				entity, err = m.UpdateOrCreate(context.Background(), map[string]any{"id": 1}, values)
			} else {
				entity, err = m.FirstOrCreate(context.Background(), map[string]any{"id": 1}, values)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer ClearOriginals(entity)
			loaded, err := m.Find(context.Background(), entity.ID)
			if err != nil {
				t.Fatal(err)
			}
			defer ClearOriginals(loaded)
			if loaded.Name.Valid || loaded.At.Valid || loaded.Optional != nil || !loaded.Count.Valid || loaded.Count.Int64 != 0 || !loaded.Enabled.Valid || loaded.Enabled.Bool || loaded.Amount.Float64 != 2.5 {
				t.Fatalf("null/zero conversion changed: %+v", loaded)
			}
		})
	}
}

type rejectNilScanner struct{}

var errNilScannerRejected = errors.New("scanner rejects NULL")

func (*rejectNilScanner) Scan(any) error { return errNilScannerRejected }

func TestSetFieldValue_NilScannerDispatch(t *testing.T) {
	for _, value := range []any{
		&sql.NullString{String: "old", Valid: true}, &sql.NullInt64{Int64: 7, Valid: true},
		&sql.NullBool{Bool: true, Valid: true}, &sql.NullFloat64{Float64: 1, Valid: true},
		&sql.NullTime{Time: time.Now(), Valid: true}, &sql.Null[int64]{V: 7, Valid: true},
	} {
		field := reflect.ValueOf(value).Elem()
		if err := setFieldValue(field, nil); err != nil {
			t.Fatal(err)
		}
		if !field.IsZero() {
			t.Errorf("%T retained its value after Scan(nil): %v", value, field.Interface())
		}
	}
	if err := setFieldValue(reflect.ValueOf(&rejectNilScanner{}).Elem(), nil); !errors.Is(err, errNilScannerRejected) {
		t.Errorf("scanner error lost: %v", err)
	}
	plain := "keep"
	if err := setFieldValue(reflect.ValueOf(&plain).Elem(), nil); err != nil || plain != "keep" {
		t.Errorf("non-nullable nil behavior changed: %q %v", plain, err)
	}
	pointer := &plain
	if err := setFieldValue(reflect.ValueOf(&pointer).Elem(), nil); err != nil || pointer != nil {
		t.Errorf("pointer nil behavior changed: %v %v", pointer, err)
	}
}
