package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type nullLookupAttributeRow struct {
	ID       int
	TenantID int
	Name     *string
	Label    string
}

func (nullLookupAttributeRow) TableName() string { return "null_lookup_attribute_rows" }

type nullLookupAttributeError struct{ err error }

func (v nullLookupAttributeError) Value() (driver.Value, error) { return nil, v.err }

func TestNullLookupAttributes(t *testing.T) {
	present, empty := "present", ""
	for _, operation := range []string{"FirstOrCreate", "UpdateOrCreate"} {
		for _, mode := range []string{"direct", "cached", "transaction"} {
			for _, test := range []struct {
				name  string
				value any
				id    int
			}{
				{"nil", nil, 1},
				{"typed nil", (*string)(nil), 1},
				{"null valuer", sql.NullString{}, 1},
				{"present", present, 4},
				{"present pointer", &present, 4},
				{"empty pointer", &empty, 3},
				{"present valuer", sql.NullString{String: present, Valid: true}, 4},
			} {
				t.Run(operation+"/"+mode+"/"+test.name, func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE null_lookup_attribute_rows(id INTEGER PRIMARY KEY,tenant_id INTEGER,name TEXT,label TEXT);
						INSERT INTO null_lookup_attribute_rows VALUES(1,7,NULL,'old'),(2,8,NULL,'other'),(3,7,'','empty'),(4,7,'present','present')`); err != nil {
						t.Fatal(err)
					}
					ctx := context.Background()
					q := New[nullLookupAttributeRow]().SetDB(db)
					if mode == "cached" {
						cache := NewStmtCache(8)
						defer cache.Close()
						q.WithStmtCache(cache)
					}
					run := func(q *Model[nullLookupAttributeRow]) error {
						attributes := map[string]any{"tenant_id": 7, "name": test.value}
						var row *nullLookupAttributeRow
						var err error
						if operation == "FirstOrCreate" {
							row, err = q.FirstOrCreate(ctx, attributes, map[string]any{"label": "updated"})
						} else {
							row, err = q.UpdateOrCreate(ctx, attributes, map[string]any{"label": "updated"})
						}
						if err != nil {
							return err
						}
						defer ClearOriginals(row)
						if row.ID != test.id {
							t.Errorf("returned row %d, want existing row %d", row.ID, test.id)
						}
						if operation == "UpdateOrCreate" && row.Label != "updated" {
							t.Error("existing row was not updated")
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
					var count int
					if err := db.QueryRow("SELECT COUNT(*) FROM null_lookup_attribute_rows").Scan(&count); err != nil {
						t.Fatal(err)
					}
					if count != 4 {
						t.Errorf("lookup inserted a duplicate: rows=%d, want 4", count)
					}
				})
			}
		}
	}
}

func TestNullLookupAttributes_CreateAndReuse(t *testing.T) {
	for _, operation := range []string{"FirstOrCreate", "UpdateOrCreate"} {
		for _, value := range []any{nil, (*string)(nil), sql.NullString{}} {
			t.Run(operation+"/"+fmt.Sprintf("%T", value), func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if _, err := db.Exec("CREATE TABLE null_lookup_attribute_rows(id INTEGER PRIMARY KEY,tenant_id INTEGER,name TEXT,label TEXT)"); err != nil {
					t.Fatal(err)
				}
				q := New[nullLookupAttributeRow]().SetDB(db)
				for i := 0; i < 2; i++ {
					var row *nullLookupAttributeRow
					attributes := map[string]any{"tenant_id": 7, "name": value}
					if operation == "FirstOrCreate" {
						row, err = q.FirstOrCreate(context.Background(), attributes, map[string]any{"label": "created"})
					} else {
						row, err = q.UpdateOrCreate(context.Background(), attributes, map[string]any{"label": "updated"})
					}
					if err != nil {
						t.Fatal(err)
					}
					defer ClearOriginals(row)
					if row.ID != 1 || row.Name != nil {
						t.Errorf("lookup %d returned %+v, want row 1 with SQL NULL", i, row)
					}
				}
				var count int
				if err := db.QueryRow("SELECT COUNT(*) FROM null_lookup_attribute_rows").Scan(&count); err != nil {
					t.Fatal(err)
				}
				if count != 1 {
					t.Errorf("created %d rows, want 1", count)
				}
			})
		}
	}
}

func TestNullLookupAttributes_Validation(t *testing.T) {
	sentinel := errors.New("attribute valuer failed")
	for _, operation := range []string{"FirstOrCreate", "UpdateOrCreate"} {
		t.Run(operation, func(t *testing.T) {
			q := New[nullLookupAttributeRow]()
			for _, attributes := range []map[string]any{{"name": nullLookupAttributeError{sentinel}}, {"bad;column": nil}} {
				var err error
				if operation == "FirstOrCreate" {
					_, err = q.FirstOrCreate(context.Background(), attributes, nil)
				} else {
					_, err = q.UpdateOrCreate(context.Background(), attributes, nil)
				}
				if _, ok := attributes["name"]; ok {
					if !errors.Is(err, sentinel) {
						t.Errorf("valuer error lost: %v", err)
					}
				} else if !errors.Is(err, ErrInvalidColumnName) {
					t.Errorf("invalid NULL attribute accepted: %v", err)
				}
			}
		})
	}
}
