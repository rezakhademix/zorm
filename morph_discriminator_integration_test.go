package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type morphDiscriminatorRow[K any] struct {
	ID        int
	SubjectID *int
	Kind      K
	Subject   any `zorm:"-"`
}

func (morphDiscriminatorRow[K]) TableName() string { return "morph_discriminator_rows" }
func (morphDiscriminatorRow[K]) SubjectRelation() MorphTo[any] {
	return MorphTo[any]{Type: "kind", ID: "subject_id", TypeMap: map[string]any{"target": morphDiscriminatorTarget{}}}
}

type morphDiscriminatorTarget struct {
	ID      int
	Details []*morphDiscriminatorDetail
}

func (morphDiscriminatorTarget) TableName() string { return "morph_discriminator_targets" }
func (morphDiscriminatorTarget) DetailsRelation() HasMany[morphDiscriminatorDetail] {
	return HasMany[morphDiscriminatorDetail]{ForeignKey: "target_id"}
}

type morphDiscriminatorDetail struct{ ID, TargetID int }

func (morphDiscriminatorDetail) TableName() string { return "morph_discriminator_details" }

type morphDiscriminatorValue struct{ sql.NullString }

func (v *morphDiscriminatorValue) Value() (driver.Value, error) { return v.NullString.Value() }
func (morphDiscriminatorValue) String() string                  { return "display label" }

func TestMorphTo_DiscriminatorUsesDatabaseValue(t *testing.T) {
	for _, mode := range []string{"get", "cached", "load", "load-slice", "transaction", "with-morph"} {
		t.Run(mode, func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			if _, err := db.Exec(`CREATE TABLE morph_discriminator_rows(id INTEGER PRIMARY KEY,subject_id INTEGER,kind TEXT);
				CREATE TABLE morph_discriminator_targets(id INTEGER PRIMARY KEY);
				CREATE TABLE morph_discriminator_details(id INTEGER PRIMARY KEY,target_id INTEGER);
				INSERT INTO morph_discriminator_rows VALUES(1,10,'target'),(2,10,NULL),(3,10,''),(4,10,'unknown'),(5,999,'target'),(6,0,'target'),(7,NULL,'target');
				INSERT INTO morph_discriminator_targets VALUES(0),(10);
				INSERT INTO morph_discriminator_details VALUES(100,10),(101,0)`); err != nil {
				t.Fatal(err)
			}
			t.Run("string-pointer", func(t *testing.T) { checkMorphDiscriminator[*string](t, db, mode) })
			t.Run("null-string", func(t *testing.T) { checkMorphDiscriminator[sql.NullString](t, db, mode) })
			t.Run("null-string-pointer", func(t *testing.T) { checkMorphDiscriminator[*sql.NullString](t, db, mode) })
			t.Run("generic-null", func(t *testing.T) { checkMorphDiscriminator[sql.Null[string]](t, db, mode) })
			t.Run("bytes", func(t *testing.T) { checkMorphDiscriminator[[]byte](t, db, mode) })
			t.Run("raw-bytes", func(t *testing.T) { checkMorphDiscriminator[sql.RawBytes](t, db, mode) })
			t.Run("pointer-valuer", func(t *testing.T) { checkMorphDiscriminator[morphDiscriminatorValue](t, db, mode) })
		})
	}
}

func checkMorphDiscriminator[K any](t *testing.T, db *sql.DB, mode string) {
	t.Helper()
	ctx := context.Background()
	scope := NewTrackingScope()
	defer scope.Close()
	q := New[morphDiscriminatorRow[K]]().SetDB(db).WithTrackingScope(scope)
	if mode == "cached" {
		cache := NewStmtCache(8)
		defer cache.Close()
		q.WithStmtCache(cache)
	}
	var rows []*morphDiscriminatorRow[K]
	read := func(q *Model[morphDiscriminatorRow[K]]) error {
		var err error
		if mode == "load" || mode == "load-slice" {
			rows, err = q.Get(ctx)
			if err != nil {
				return err
			}
			if mode == "load-slice" {
				return q.LoadSlice(ctx, rows, "Subject")
			}
			for _, row := range rows {
				if err := q.Load(ctx, row, "Subject"); err != nil {
					return err
				}
			}
		} else if mode == "with-morph" {
			rows, err = q.WithMorph("Subject", map[string][]string{"target": {"Details"}}).Get(ctx)
		} else {
			rows, err = q.With("Subject").Get(ctx)
		}
		return err
	}
	var err error
	if mode == "transaction" {
		err = q.Transaction(ctx, func(tx *Tx) error { return read(q.WithTx(tx)) })
	} else {
		err = read(q)
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 7 {
		t.Fatalf("got %d rows, want 7", len(rows))
	}
	for _, row := range rows {
		if row.ID != 1 && row.ID != 6 {
			if row.Subject != nil {
				t.Errorf("row %d matched a missing/NULL/unknown target", row.ID)
			}
			continue
		}
		target, ok := row.Subject.(*morphDiscriminatorTarget)
		if !ok || target.ID != *row.SubjectID {
			t.Errorf("row %d subject=%v, want target %d", row.ID, row.Subject, *row.SubjectID)
			continue
		}
		if mode == "with-morph" && (len(target.Details) != 1 || target.Details[0].TargetID != target.ID) {
			t.Errorf("row %d lost target's nested relation", row.ID)
		}
	}
}

var errMorphDiscriminatorValue = errors.New("morph discriminator conversion failed")

type failingMorphDiscriminator struct{ sql.NullString }

func (*failingMorphDiscriminator) Value() (driver.Value, error) {
	return nil, errMorphDiscriminatorValue
}

func TestMorphTo_DiscriminatorValuerErrorIsReturned(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	q := New[morphDiscriminatorRow[failingMorphDiscriminator]]().SetDB(db)
	row := &morphDiscriminatorRow[failingMorphDiscriminator]{Kind: failingMorphDiscriminator{sql.NullString{String: "target", Valid: true}}}
	if err := q.Load(context.Background(), row, "Subject"); !errors.Is(err, errMorphDiscriminatorValue) {
		t.Fatalf("valuer failure lost: %v", err)
	}
}
