package zorm

import (
	"context"
	"database/sql"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type DepthKeyBase struct {
	ID   int
	Name string
}

type depthKeyFirst struct {
	ID   int
	Name string
	DepthKeyBase
}

type depthKeyLast struct {
	DepthKeyBase
	ID   int
	Name string
}

type DepthNestedBase struct{ DepthKeyBase }

type depthKeyNested struct {
	ID   int
	Name string
	DepthNestedBase
}

type DepthVersionBase struct {
	Version int64 `zorm:"version"`
}

func TestShadowDepth_Metadata(t *testing.T) {
	for _, typ := range []reflect.Type{
		reflect.TypeFor[depthKeyFirst](), reflect.TypeFor[depthKeyLast](), reflect.TypeFor[depthKeyNested](),
	} {
		t.Run(typ.Name(), func(t *testing.T) {
			info := ParseModelType(typ)
			for _, column := range []string{"id", "name"} {
				field := info.Columns[column]
				if len(field.Index) != 1 || info.Fields[field.Name] != field {
					t.Errorf("%s uses hidden embedded field: %+v", column, field)
				}
			}
			if info.PrimaryKey != "id" || !info.Columns["id"].IsPrimary || !info.Columns["id"].IsAuto || len(info.OrderedFields) != 2 {
				t.Errorf("inconsistent surviving fields: %+v", info)
			}
		})
	}
	for _, typ := range []reflect.Type{
		reflect.TypeOf(struct {
			ID      int
			Version int64
			DepthVersionBase
		}{}),
		reflect.TypeOf(struct {
			ID      int
			Version int64 `zorm:"version"`
			DepthVersionBase
		}{}),
	} {
		t.Run(typ.String(), func(t *testing.T) {
			info := ParseModelType(typ)
			_, tagged := typ.Field(1).Tag.Lookup("zorm")
			if tagged != (info.VersionField != nil) || len(info.Columns["version"].Index) != 1 {
				t.Errorf("hidden field changed version role: %+v", info.VersionField)
			}
		})
	}
}

func TestShadowDepth_Persistence(t *testing.T) {
	for _, operation := range []string{"Create", "CreateMany", "BulkInsert", "Update", "UpdateColumns", "Save", "Where"} {
		for _, mode := range []string{"direct", "cached", "transaction"} {
			t.Run(operation+"/"+mode, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE depth_records(id INTEGER PRIMARY KEY,name TEXT);
					INSERT INTO depth_records VALUES(1,'first'),(2,'second')`); err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				q := New[depthKeyFirst]().SetDB(db).Table("depth_records")
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					q.WithStmtCache(cache)
				}
				run := func(q *Model[depthKeyFirst]) error {
					row := &depthKeyFirst{ID: 1, Name: "changed", DepthKeyBase: DepthKeyBase{ID: 2, Name: "hidden"}}
					defer ClearOriginals(row)
					wantID, wantName := 1, "changed"
					switch operation {
					case "Create", "CreateMany", "BulkInsert":
						row.ID = 0
						wantID = 3
						switch operation {
						case "Create":
							err = q.Create(ctx, row)
						case "CreateMany":
							err = q.CreateMany(ctx, []*depthKeyFirst{row})
						case "BulkInsert":
							err = q.BulkInsert(ctx, []*depthKeyFirst{row})
						}
					case "Update":
						err = q.Update(ctx, row)
					case "UpdateColumns":
						err = q.UpdateColumns(ctx, row, "name")
					case "Save":
						row, err = q.Find(ctx, 1)
						if err != nil {
							return err
						}
						defer ClearOriginals(row)
						row.Name, row.DepthKeyBase.ID = "changed", 2
						err = q.Save(ctx, row)
					case "Where":
						wantName = "first"
						row, err = q.Clone().Where(&depthKeyFirst{ID: 1}).First(ctx)
						defer ClearOriginals(row)
					}
					if err != nil {
						return err
					}
					if row.ID != wantID || row.Name != wantName {
						t.Errorf("outer values lost: %+v", row)
					}
					var actual, other string
					if err := q.queryerForWrite().QueryRowContext(ctx, "SELECT name FROM depth_records WHERE id=?", wantID).Scan(&actual); err != nil {
						return err
					}
					if err := q.queryerForWrite().QueryRowContext(ctx, "SELECT name FROM depth_records WHERE id=2").Scan(&other); err != nil {
						return err
					}
					if actual != wantName || other != "second" {
						t.Errorf("wrong row written: intended=%q other=%q", actual, other)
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
			})
		}
	}
}
