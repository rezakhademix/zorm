package zorm

import (
	"context"
	"database/sql"
	"errors"
	"runtime"
	"testing"
	"weak"

	_ "github.com/mattn/go-sqlite3"
)

type transactionReadRecord struct {
	ID      int
	Payload []byte
}

func (transactionReadRecord) TableName() string { return "transaction_read_records" }

// Keep scan locals out of the caller's stack during the collection assertion.
//
//go:noinline
func readReleasedTransactionRows(ctx context.Context, q *Model[transactionReadRecord], mode string, clear bool) (weak.Pointer[transactionReadRecord], error) {
	var first weak.Pointer[transactionReadRecord]
	count := 0
	consume := func(rows []*transactionReadRecord) error {
		for _, row := range rows {
			if count == 0 {
				first = weak.Make(row)
			}
			count++
			if clear {
				ClearOriginals(row)
			}
		}
		return nil
	}
	switch mode {
	case "Get":
		rows, err := q.Get(ctx)
		if err != nil {
			return first, err
		}
		err = consume(rows)
		return first, err
	case "Chunk":
		err := q.Chunk(ctx, 3, consume)
		return first, err
	default:
		cursor, err := q.Cursor(ctx)
		if err != nil {
			return first, err
		}
		defer cursor.Close()
		for cursor.Next() {
			row, err := cursor.Scan(ctx)
			if err != nil {
				return first, err
			}
			if err := consume([]*transactionReadRecord{row}); err != nil {
				return first, err
			}
		}
		return first, cursor.Err()
	}
}

func TestTransactionTracking_ReleasedRowsAreCollectible(t *testing.T) {
	for _, mode := range []string{"Cursor", "Get", "Chunk"} {
		for _, cleanup := range []string{"clear", "scope", "eviction"} {
			for _, outcome := range []string{"commit", "rollback"} {
				t.Run(mode+"/"+cleanup+"/"+outcome, func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE transaction_read_records(id INTEGER PRIMARY KEY,payload BLOB);
						WITH RECURSIVE nums(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM nums WHERE n<16)
						INSERT INTO transaction_read_records SELECT n,zeroblob(4096) FROM nums`); err != nil {
						t.Fatal(err)
					}
					oldTracker := globalTracker.Load()
					ConfigureDirtyTracking(50000)
					defer globalTracker.Store(oldTracker)
					if cleanup == "eviction" {
						ConfigureDirtyTracking(1)
					}
					ctx := context.Background()
					q := New[transactionReadRecord]().SetDB(db)
					abort := errors.New("rollback released rows")
					err = q.Transaction(ctx, func(tx *Tx) error {
						model := q.WithTx(tx)
						scope := NewTrackingScope()
						defer scope.Close()
						if cleanup == "scope" {
							model.WithTrackingScope(scope)
						}
						first, err := readReleasedTransactionRows(ctx, model, mode, cleanup == "clear")
						if err != nil {
							return err
						}
						scope.Close()
						runtime.GC()
						runtime.GC()
						if first.Value() != nil {
							t.Error("transaction retained a released row after tracking cleanup")
						}
						if outcome == "rollback" {
							return abort
						}
						return nil
					})
					if err != nil && !(outcome == "rollback" && errors.Is(err, abort)) {
						t.Fatal(err)
					}
				})
			}
		}
	}
}

func TestTransactionTracking_LiveBaselineSurvivesGC(t *testing.T) {
	for _, outcome := range []string{"commit", "rollback"} {
		t.Run(outcome, func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Exec(`CREATE TABLE transaction_read_records(id INTEGER PRIMARY KEY,payload BLOB);
				INSERT INTO transaction_read_records VALUES(1,X'0102')`); err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			q := New[transactionReadRecord]().SetDB(db)
			entity, err := q.Find(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			defer ClearOriginals(entity)
			abort := errors.New("restore live baseline")
			err = q.Transaction(ctx, func(tx *Tx) error {
				for _, payload := range [][]byte{{3, 4}, {5, 6}} {
					entity.Payload = payload
					if err := q.WithTx(tx).Save(ctx, entity); err != nil {
						return err
					}
				}
				runtime.GC()
				runtime.GC()
				if outcome == "rollback" {
					return abort
				}
				return nil
			})
			if err != nil && !(outcome == "rollback" && errors.Is(err, abort)) {
				t.Fatal(err)
			}
			want := []byte{5, 6}
			if outcome == "rollback" {
				want = []byte{1, 2}
			}
			if !IsTracked(entity) || string(GetOriginal(entity, "payload").([]byte)) != string(want) {
				t.Fatal("GC lost the initial rollback baseline for a live entity")
			}
			if err := q.Save(ctx, entity); err != nil {
				t.Fatal(err)
			}
		})
	}
}
