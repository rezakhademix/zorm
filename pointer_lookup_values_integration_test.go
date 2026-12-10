package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type pointerLookupName string

type pointerLookupValuer struct {
	text string
	err  error
}

func (v *pointerLookupValuer) Value() (driver.Value, error) { return v.text, v.err }

type pointerLookupRow struct {
	ID       int
	Name     string
	Optional *string
	Count    int
	Active   bool
}

func (pointerLookupRow) TableName() string { return "pointer_lookup_rows" }

func TestPointerLookupValues(t *testing.T) {
	text, number, active := "updated", 12, true
	textPointer := &text
	named := pointerLookupName(text)
	for _, operation := range []string{"FirstOrCreate", "UpdateOrCreate"} {
		for _, exists := range []bool{false, true} {
			if exists && operation == "FirstOrCreate" {
				continue
			}
			for _, mode := range []string{"direct", "cached", "transaction"} {
				for _, test := range []struct {
					name  string
					value any
				}{
					{"pointer", &text}, {"nested pointer", &textPointer}, {"named pointer", &named},
					{"valuer", &pointerLookupValuer{text: text}}, {"scalar", text},
				} {
					t.Run(operation+"/"+test.name+"/"+mode+"/existing="+map[bool]string{true: "yes", false: "no"}[exists], func(t *testing.T) {
						db, err := sql.Open("sqlite3", ":memory:")
						if err != nil {
							t.Fatal(err)
						}
						defer db.Close()
						db.SetMaxOpenConns(1)
						if _, err := db.Exec("CREATE TABLE pointer_lookup_rows(id INTEGER PRIMARY KEY,name TEXT,optional TEXT,count INTEGER,active BOOLEAN)"); err != nil {
							t.Fatal(err)
						}
						if exists {
							if _, err := db.Exec("INSERT INTO pointer_lookup_rows VALUES(1,'old',NULL,0,0)"); err != nil {
								t.Fatal(err)
							}
						}
						q := New[pointerLookupRow]().SetDB(db)
						ctx := context.Background()
						if mode == "cached" {
							cache := NewStmtCache(8)
							defer cache.Close()
							q.WithStmtCache(cache)
						}
						run := func(q *Model[pointerLookupRow]) error {
							values := map[string]any{"name": test.value, "optional": test.value, "count": &number, "active": &active}
							var row *pointerLookupRow
							var err error
							if operation == "FirstOrCreate" {
								row, err = q.FirstOrCreate(ctx, map[string]any{"id": 1}, values)
							} else {
								row, err = q.UpdateOrCreate(ctx, map[string]any{"id": 1}, values)
							}
							if err != nil {
								return err
							}
							defer ClearOriginals(row)
							if row.Name != text || row.Optional == nil || *row.Optional != text || row.Count != number || row.Active != active {
								t.Errorf("pointer conversion returned %+v", row)
							}
							return nil
						}
						if mode == "transaction" {
							err = q.Transaction(ctx, func(tx *Tx) error { return run(q.WithTx(tx)) })
						} else {
							err = run(q)
						}
						if err != nil {
							t.Fatal(err)
						}
						var stored string
						if err := db.QueryRow("SELECT name FROM pointer_lookup_rows WHERE id=1").Scan(&stored); err != nil {
							t.Fatal(err)
						}
						if stored != text {
							t.Errorf("stored %q, want %q", stored, text)
						}
					})
				}
			}
		}
	}
}

func TestPointerLookupValues_NilAndFailures(t *testing.T) {
	var nilString *string
	nestedNil := &nilString
	for _, value := range []any{nilString, nestedNil, (*sql.NullString)(nil), sql.NullString{}} {
		row := pointerLookupRow{Name: "unchanged", Optional: new(string)}
		if err := fillStruct(&row, map[string]any{"name": value, "optional": value}); err != nil {
			t.Fatal(err)
		}
		if row.Name != "unchanged" || row.Optional != nil {
			t.Errorf("NULL source %T produced %+v", value, row)
		}
	}
	sentinel := errors.New("valuer failed")
	row := pointerLookupRow{Name: "unchanged"}
	if err := fillStruct(&row, map[string]any{"name": &pointerLookupValuer{err: sentinel}}); !errors.Is(err, sentinel) {
		t.Errorf("valuer error lost: %v", err)
	}
	if row.Name != "unchanged" {
		t.Error("failed conversion changed destination")
	}
	large := int64(1000)
	var small int8 = 7
	if err := setFieldValue(reflect.ValueOf(&small).Elem(), &large); err == nil || small != 7 {
		t.Errorf("pointer bypassed overflow check: value=%d error=%v", small, err)
	}
}
