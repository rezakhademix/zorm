package zorm

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type morphPointerRow struct {
	ID               int
	SubjectID        *int
	Kind             *string
	Subject          any `zorm:"-"`
	InterfaceSubject any `zorm:"-"`
	ValueSubject     any `zorm:"-"`
	NilSubject       any `zorm:"-"`
	TypedNilSubject  any `zorm:"-"`
}

func (morphPointerRow) TableName() string { return "morph_pointer_rows" }
func (morphPointerRow) SubjectRelation() *MorphTo[any] {
	return &MorphTo[any]{Type: "kind", ID: "subject_id", TypeMap: map[string]any{"target": morphDiscriminatorTarget{}}}
}
func (m morphPointerRow) InterfaceSubjectRelation() Relation { return m.SubjectRelation() }
func (m morphPointerRow) ValueSubjectRelation() MorphTo[any] { return *m.SubjectRelation() }
func (morphPointerRow) NilSubjectRelation() *MorphTo[any]    { return nil }
func (morphPointerRow) TypedNilSubjectRelation() Relation {
	return (*MorphTo[any])(nil)
}

func TestMorphTo_PointerConfiguration(t *testing.T) {
	for _, relation := range []string{"Subject", "InterfaceSubject", "ValueSubject", "NilSubject", "TypedNilSubject"} {
		for _, mode := range []string{"get", "cached", "load", "load-slice", "transaction", "with-morph", "callback"} {
			t.Run(relation+"/"+mode, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE morph_pointer_rows(id INTEGER PRIMARY KEY,subject_id INTEGER,kind TEXT);
					CREATE TABLE morph_discriminator_targets(id INTEGER PRIMARY KEY);
					CREATE TABLE morph_discriminator_details(id INTEGER PRIMARY KEY,target_id INTEGER);
					INSERT INTO morph_pointer_rows VALUES(1,10,'target'),(2,10,NULL),(3,10,'unknown'),(4,999,'target'),(5,NULL,'target'),(6,0,'target');
					INSERT INTO morph_discriminator_targets VALUES(0),(10);
					INSERT INTO morph_discriminator_details VALUES(100,10),(101,0)`); err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				scope := NewTrackingScope()
				defer scope.Close()
				q := New[morphPointerRow]().SetDB(db).WithTrackingScope(scope)
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					q.WithStmtCache(cache)
				}
				var rows []*morphPointerRow
				switch mode {
				case "load", "load-slice":
					rows, err = q.Get(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if mode == "load-slice" {
						err = q.LoadSlice(ctx, rows, relation)
					} else {
						for _, row := range rows {
							err = q.Load(ctx, row, relation)
							if err != nil {
								break
							}
						}
					}
				case "transaction":
					err = q.Transaction(ctx, func(tx *Tx) error {
						var readErr error
						rows, readErr = q.WithTx(tx).With(relation).Get(ctx)
						return readErr
					})
				case "with-morph":
					rows, err = q.WithMorph(relation, map[string][]string{"target": {"Details"}}).Get(ctx)
				case "callback":
					rows, err = q.WithCallback(relation, func(*Model[morphDiscriminatorTarget]) {}).Get(ctx)
				default:
					rows, err = q.With(relation).Get(ctx)
				}
				if relation == "NilSubject" || relation == "TypedNilSubject" || mode == "callback" {
					if !errors.Is(err, ErrInvalidRelation) {
						t.Fatalf("invalid configuration/callback returned %v, want ErrInvalidRelation", err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if len(rows) != 6 {
					t.Fatalf("got %d rows, want 6", len(rows))
				}
				for _, row := range rows {
					value := reflect.ValueOf(row).Elem().FieldByName(relation).Interface()
					if row.ID != 1 && row.ID != 6 {
						if value != nil {
							t.Errorf("row %d loaded a missing/NULL/unknown target", row.ID)
						}
						continue
					}
					target, ok := value.(*morphDiscriminatorTarget)
					if !ok || target.ID != *row.SubjectID {
						t.Errorf("row %d target=%v, want %d", row.ID, value, *row.SubjectID)
						continue
					}
					if mode == "with-morph" && (len(target.Details) != 1 || target.Details[0].TargetID != target.ID) {
						t.Errorf("row %d lost target's nested relation", row.ID)
					}
				}
			})
		}
	}
}
