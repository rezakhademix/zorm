package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type sliceValuerEntry struct{ Text string }
type pointerSliceValue []sliceValuerEntry
type pointerSliceValues []*sliceValuerEntry

var errSliceValuer = errors.New("slice value rejected")

func (v *pointerSliceValue) Value() (driver.Value, error) {
	if v == nil || *v == nil {
		return nil, nil
	}
	if len(*v) > 0 && (*v)[0].Text == "error" {
		return nil, errSliceValuer
	}
	b, err := json.Marshal(*v)
	return string(b), err
}

func (v *pointerSliceValues) Value() (driver.Value, error) {
	if v == nil || *v == nil {
		return nil, nil
	}
	b, err := json.Marshal(*v)
	return string(b), err
}

type pointerSliceRecord struct {
	ID      int
	Payload pointerSliceValue
	Other   pointerSliceValues
}

func (pointerSliceRecord) TableName() string { return "pointer_slice_records" }

func TestPointerSliceValuer_Metadata(t *testing.T) {
	info := ParseModel[pointerSliceRecord]()
	for _, column := range []string{"payload", "other"} {
		if info.Columns[column] == nil {
			t.Errorf("pointer-receiver Valuer %q omitted from columns", column)
		}
	}
	for _, typ := range []reflect.Type{reflect.TypeFor[[]sliceValuerEntry](), reflect.TypeFor[[]*sliceValuerEntry](), reflect.TypeFor[*sliceValuerEntry]()} {
		if !isRelationField(typ) {
			t.Errorf("ordinary relation type %v became a column", typ)
		}
	}
}

func TestPointerSliceValuer_AllWrites(t *testing.T) {
	for _, operation := range []string{"Create", "CreateMany", "CreateManyNewPK", "BulkInsert", "Update", "UpdateColumns", "Save"} {
		for _, mode := range []string{"direct", "cached", "transaction"} {
			for _, shape := range []string{"populated", "empty", "null", "error"} {
				t.Run(operation+"/"+mode+"/"+shape, func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE pointer_slice_records (id INTEGER PRIMARY KEY, payload TEXT DEFAULT 'default', other TEXT DEFAULT 'default');
						INSERT INTO pointer_slice_records VALUES (1,'old','old')`); err != nil {
						t.Fatal(err)
					}
					ctx := context.Background()
					q := New[pointerSliceRecord]().SetDB(db)
					if mode == "cached" {
						cache := NewStmtCache(8)
						defer cache.Close()
						q.WithStmtCache(cache)
					}
					payload := pointerSliceValue{{Text: "written"}}
					other := pointerSliceValues{{Text: "written"}}
					switch shape {
					case "empty":
						payload, other = pointerSliceValue{}, pointerSliceValues{}
					case "null":
						payload, other = nil, nil
					case "error":
						payload[0].Text = "error"
					}
					entity := &pointerSliceRecord{ID: 1, Payload: payload, Other: other}
					defer func() { ClearOriginals(entity) }()
					run := func(q *Model[pointerSliceRecord]) error {
						switch operation {
						case "Create":
							entity.ID = 0
							return q.Create(ctx, entity)
						case "CreateMany":
							entity.ID = 0
							return q.CreateMany(ctx, []*pointerSliceRecord{entity})
						case "CreateManyNewPK":
							entity.ID = 0
							return q.CreateManyNewPK(ctx, []*pointerSliceRecord{entity})
						case "BulkInsert":
							entity.ID = 0
							return q.BulkInsert(ctx, []*pointerSliceRecord{entity})
						case "Update":
							return q.Update(ctx, entity)
						case "UpdateColumns":
							return q.UpdateColumns(ctx, entity, "payload", "other")
						default:
							// These write-only Valuers intentionally have no Scanner.
							entity, err = q.Clone().Select("id").Find(ctx, 1)
							if err != nil {
								return err
							}
							entity.Payload, entity.Other = payload, other
							// A nil assignment must be dirty too, not a clean partial read.
							if shape == "null" {
								entity.Payload, entity.Other = pointerSliceValue{}, pointerSliceValues{}
								if err := q.UpdateColumns(ctx, entity, "payload", "other"); err != nil {
									return err
								}
								entity.Payload, entity.Other = nil, nil
							}
							return q.Save(ctx, entity)
						}
					}
					if mode == "transaction" {
						err = q.Transaction(ctx, func(tx *Tx) error { return run(q.WithTx(tx)) })
					} else {
						err = run(q)
					}
					if shape == "error" {
						if !errors.Is(err, errSliceValuer) {
							t.Errorf("Value error lost: %v", err)
						}
						var count int
						if err := db.QueryRow("SELECT COUNT(*) FROM pointer_slice_records WHERE payload <> 'old' OR other <> 'old'").Scan(&count); err != nil || count != 0 {
							t.Errorf("rejected Value wrote data: count=%d err=%v", count, err)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					var storedPayload, storedOther *string
					if err := db.QueryRow("SELECT payload, other FROM pointer_slice_records WHERE id=?", entity.ID).Scan(&storedPayload, &storedOther); err != nil {
						t.Fatal(err)
					}
					if shape == "null" {
						if storedPayload != nil || storedOther != nil {
							t.Errorf("nil Valuers did not store NULL: %v %v", storedPayload, storedOther)
						}
					} else {
						wantPayload, _ := payload.Value()
						wantOther, _ := other.Value()
						if storedPayload == nil || storedOther == nil || *storedPayload != wantPayload || *storedOther != wantOther {
							t.Errorf("payload=%v other=%v, want %s and %s", storedPayload, storedOther, wantPayload, wantOther)
						}
					}
				})
			}
		}
	}
}

func TestPointerSliceValuer_StructPredicate(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE pointer_slice_records (id INTEGER PRIMARY KEY, payload TEXT);
		INSERT INTO pointer_slice_records VALUES (1,'old'),(2,'[{"Text":"match"}]')`); err != nil {
		t.Fatal(err)
	}
	for _, condition := range []any{
		pointerSliceRecord{Payload: pointerSliceValue{{Text: "match"}}},
		&pointerSliceRecord{Payload: pointerSliceValue{{Text: "match"}}},
	} {
		row, err := New[pointerSliceRecord]().SetDB(db).Select("id").Where(condition).OrderBy("id", "ASC").First(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer ClearOriginals(row)
		if row.ID != 2 {
			t.Errorf("struct Valuer predicate selected ID %d, want 2", row.ID)
		}
	}
}
