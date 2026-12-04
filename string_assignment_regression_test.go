package zorm

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type decimalText string
type decimalInteger int64

func TestStringAssignment_IntegerTypesUseDecimalDigits(t *testing.T) {
	for _, input := range []any{
		int(65), int8(-65), int16(65), int32(65), int64(65),
		uint(65), uint8(65), uint16(65), uint32(65), uint64(65), uintptr(65),
		int64(math.MinInt64), uint64(math.MaxUint64), decimalInteger(65), int(0),
	} {
		for _, typ := range []reflect.Type{reflect.TypeFor[string](), reflect.TypeFor[decimalText](), reflect.TypeFor[*string](), reflect.TypeFor[*decimalText]()} {
			t.Run(fmt.Sprintf("%T/%s", input, typ), func(t *testing.T) {
				field := reflect.New(typ).Elem()
				if err := setFieldValue(field, input); err != nil {
					t.Fatal(err)
				}
				if field.Kind() == reflect.Pointer {
					field = field.Elem()
				}
				if got, want := field.String(), fmt.Sprint(input); got != want {
					t.Errorf("stored %q, want %q", got, want)
				}
			})
		}
	}
}

type stringAssignmentRow struct {
	ID   int
	Code string
}

func (stringAssignmentRow) TableName() string { return "string_assignment_rows" }

func TestStringAssignment_PersistsDecimalInteger(t *testing.T) {
	for _, operation := range []string{"FirstOrCreate", "UpdateOrCreate"} {
		for _, exists := range []bool{false, true} {
			for _, mode := range []string{"direct", "cached", "transaction"} {
				t.Run(fmt.Sprintf("%s/exists=%v/%s", operation, exists, mode), func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec("CREATE TABLE string_assignment_rows(id INTEGER PRIMARY KEY,code TEXT)"); err != nil {
						t.Fatal(err)
					}
					if exists {
						if _, err := db.Exec("INSERT INTO string_assignment_rows VALUES(1,'original')"); err != nil {
							t.Fatal(err)
						}
					}
					ctx := context.Background()
					q := New[stringAssignmentRow]().SetDB(db)
					if mode == "cached" {
						cache := NewStmtCache(8)
						defer cache.Close()
						q.WithStmtCache(cache)
					}
					write := func(m *Model[stringAssignmentRow]) error {
						var row *stringAssignmentRow
						var err error
						attributes, values := map[string]any{"id": 1}, map[string]any{"code": int64(65)}
						if operation == "FirstOrCreate" {
							row, err = m.FirstOrCreate(ctx, attributes, values)
						} else {
							row, err = m.UpdateOrCreate(ctx, attributes, values)
						}
						if err != nil {
							return err
						}
						defer ClearOriginals(row)
						want := "65"
						if operation == "FirstOrCreate" && exists {
							want = "original"
						}
						var stored string
						if err := m.queryerForWrite().QueryRowContext(ctx, "SELECT code FROM string_assignment_rows WHERE id=1").Scan(&stored); err != nil {
							return err
						}
						if stored != want || row.Code != want {
							t.Errorf("stored=%q returned=%q, want %q", stored, row.Code, want)
						}
						return nil
					}
					if mode == "transaction" {
						err = q.Transaction(ctx, func(tx *Tx) error { return write(q.WithTx(tx)) })
					} else {
						err = write(q)
					}
					if err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}
