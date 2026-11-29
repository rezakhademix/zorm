package zorm

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"reflect"
	"runtime"
	"sync"
	"testing"
)

type reviewRow struct {
	ID    int
	Label string
	Rank  int
}

func (reviewRow) TableName() string { return "review_rows" }

type reviewHookRow reviewRow

func (reviewHookRow) TableName() string { return "review_rows" }

func (row *reviewHookRow) AfterFind(context.Context) error {
	row.Rank += 100
	return nil
}

type reviewChild struct {
	ID       int
	ParentID int
}

type reviewParent struct {
	ID       int
	Children []*reviewChild
}

func (reviewParent) TableName() string { return "review_rows" }
func (reviewChild) TableName() string  { return "review_children" }

func (reviewParent) ChildrenRelation() HasMany[reviewChild] {
	return HasMany[reviewChild]{ForeignKey: "parent_id"}
}

func openReviewDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`CREATE TABLE review_rows (id INTEGER PRIMARY KEY, label TEXT, rank INTEGER);
		INSERT INTO review_rows VALUES (0, 'zero', 0), (1, 'one', 1), (2, 'two', 2);
		CREATE TABLE review_children (id INTEGER PRIMARY KEY, parent_id INTEGER);
		INSERT INTO review_children VALUES (1, 1);`)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func reviewLabel(t *testing.T, db *sql.DB, id int) string {
	t.Helper()
	var label string
	if err := db.QueryRow("SELECT label FROM review_rows WHERE id = ?", id).Scan(&label); err != nil {
		t.Fatal(err)
	}
	return label
}

func failReviewPanic(t *testing.T) {
	t.Helper()
	if value := recover(); value != nil {
		t.Errorf("unexpected panic: %v", value)
	}
}

func TestReviewUpdateOrCreateKeepsProjectedIdentity(t *testing.T) {
	ctx := context.Background()
	for _, projection := range [][]string{{"label"}, {"0 AS id", "label"}} {
		t.Run(projection[0], func(t *testing.T) {
			db := openReviewDB(t)
			row, err := New[reviewRow]().SetDB(db).Select(projection...).UpdateOrCreate(ctx,
				map[string]any{"label": "one"}, map[string]any{"label": "changed"})
			if zero, one := reviewLabel(t, db, 0), reviewLabel(t, db, 1); zero != "zero" || one != "changed" {
				t.Fatalf("labels at IDs 0 and 1 = %q, %q; want zero, changed (error: %v)", zero, one, err)
			}
			if err != nil || row == nil || row.ID != 1 {
				t.Fatalf("UpdateOrCreate = %+v, %v; want ID 1 and no error", row, err)
			}
		})
	}
}

func TestReviewWithTxRejectsInvalidBinding(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		name string
		tx   *Tx
	}{{"empty", &Tx{}}, {"nil", nil}} {
		t.Run(test.name, func(t *testing.T) {
			defer failReviewPanic(t)
			db := openReviewDB(t)
			_, modelErr := New[reviewRow]().SetDB(db).WithTx(test.tx).
				Raw("UPDATE review_rows SET label = 'escaped' WHERE id = 1").Exec(ctx)
			if label := reviewLabel(t, db, 1); label != "one" {
				t.Errorf("write escaped the transaction: label = %q", label)
			}
			_, scalarErr := Query[int]().SetDB(db).WithTx(test.tx).Table("review_rows").Select("id").Get(ctx)
			if !errors.Is(modelErr, ErrInvalidModel) || !errors.Is(scalarErr, ErrInvalidModel) {
				t.Errorf("model error = %v, scalar error = %v; want ErrInvalidModel", modelErr, scalarErr)
			}
		})
	}
}

func TestReviewTransactionRollsBackOnGoexit(t *testing.T) {
	ctx := context.Background()
	db := openReviewDB(t)
	done := make(chan struct{})
	var execErr error
	go func() {
		defer close(done)
		_ = New[reviewRow]().SetDB(db).Transaction(ctx, func(tx *Tx) error {
			_, execErr = tx.Tx.ExecContext(ctx, "UPDATE review_rows SET label = 'escaped' WHERE id = 1")
			runtime.Goexit()
			return nil
		})
	}()
	<-done
	if execErr != nil {
		t.Fatal(execErr)
	}
	if label := reviewLabel(t, db, 1); label != "one" {
		t.Fatalf("interrupted callback committed: label = %q", label)
	}
}

func TestReviewSetGlobalDBConcurrent(t *testing.T) {
	db := openReviewDB(t)
	oldAtomic, oldLegacy := globalDB.Load(), GlobalDB
	t.Cleanup(func() { globalDB.Store(oldAtomic); GlobalDB = oldLegacy })
	SetGlobalDB(nil)

	start := make(chan struct{})
	var workers sync.WaitGroup
	workers.Go(func() {
		<-start
		for range 1000 {
			SetGlobalDB(db)
			SetGlobalDB(nil)
		}
	})
	workers.Go(func() {
		<-start
		for range 1000 {
			SetGlobalDB(db)
			_ = GetGlobalDB()
		}
	})
	close(start)
	workers.Wait()
}

type reviewNilBalancer struct{}

func (reviewNilBalancer) Next([]*sql.DB) *sql.DB { return nil }

func TestReviewNilReplicaDoesNotPanic(t *testing.T) {
	defer failReviewPanic(t)
	ctx := context.Background()
	db := openReviewDB(t)
	previous := GetGlobalResolver()
	t.Cleanup(func() { globalResolver.Store(previous) })
	ConfigureDBResolver(WithPrimary(db), WithReplicas(nil, db))
	if rows, err := New[reviewRow]().Get(ctx); err != nil || len(rows) != 3 {
		t.Fatalf("read with nil replica = %v, %v; want 3 rows", rows, err)
	}
	ConfigureDBResolver(WithPrimary(db), WithReplicas(db), WithLoadBalancer(reviewNilBalancer{}))
	if rows, err := Query[int]().Table("review_rows").Select("id").Get(ctx); err != nil || len(rows) != 3 {
		t.Fatalf("read with nil selection = %v, %v; want 3 rows from primary", rows, err)
	}
	ConfigureDBResolver(WithReplicas(db), WithLoadBalancer(reviewNilBalancer{}))
	if _, err := New[reviewRow]().Get(ctx); !errors.Is(err, ErrNilDatabase) {
		t.Fatalf("read without a usable selection = %v; want ErrNilDatabase", err)
	}
}

func TestReviewChunkUsesOrderValuesBeforeAfterFind(t *testing.T) {
	db := openReviewDB(t)
	var ids, ranks []int
	err := New[reviewHookRow]().SetDB(db).Select("id").OrderBy("rank", "ASC").
		Chunk(context.Background(), 1, func(rows []*reviewHookRow) error {
			ids = append(ids, rows[0].ID)
			ranks = append(ranks, rows[0].Rank)
			return nil
		})
	if err != nil || !reflect.DeepEqual(ids, []int{0, 1, 2}) || !reflect.DeepEqual(ranks, []int{100, 101, 102}) {
		t.Fatalf("Chunk = IDs %v, ranks %v, error %v", ids, ranks, err)
	}
}

func TestReviewWithCallbackRejectsIncompatibleFunction(t *testing.T) {
	defer failReviewPanic(t)
	db := openReviewDB(t)
	var nilCallback func(*Model[reviewChild])
	for _, callback := range []any{func(*Model[reviewParent]) {}, nilCallback} {
		_, err := New[reviewParent]().SetDB(db).Where("id", 1).
			WithCallback("Children", callback).Get(context.Background())
		if !errors.Is(err, ErrInvalidRelation) {
			t.Errorf("callback %T: error = %v; want ErrInvalidRelation", callback, err)
		}
	}
}

func TestReviewLargeLimitDoesNotPreallocateLimitRows(t *testing.T) {
	defer failReviewPanic(t)
	ctx := context.Background()
	db := openReviewDB(t)
	model := New[reviewRow]().SetDB(db).Limit(math.MaxInt)
	if rows, err := model.Get(ctx); err != nil || len(rows) != 3 {
		t.Errorf("Get = %v, %v; want 3 rows", rows, err)
	}
	if rows, err := model.Pluck(ctx, "id"); err != nil || len(rows) != 3 {
		t.Errorf("Pluck = %v, %v; want 3 values", rows, err)
	}
	if rows, err := Query[int]().SetDB(db).Table("review_rows").Select("id").Limit(math.MaxInt).Get(ctx); err != nil || len(rows) != 3 {
		t.Errorf("scalar Get = %v, %v; want 3 values", rows, err)
	}
}

func TestReviewClosedStmtCacheDoesNotRetainStatements(t *testing.T) {
	ctx := context.Background()
	db := openReviewDB(t)
	cache := NewStmtCache(1)
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cache.Close() })
	stmt, err := db.Prepare("SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	cache.Put("SELECT 1", stmt)
	if err := stmt.QueryRow().Scan(new(int)); err == nil {
		t.Error("Put did not close the statement rejected by the closed cache")
	}
	if rows, err := New[reviewRow]().SetDB(db).WithStmtCache(cache).Get(ctx); err != nil || len(rows) != 3 {
		t.Errorf("Get using closed cache = %v, %v; want 3 rows", rows, err)
	}
	if got := cache.Len(); got != 0 {
		t.Errorf("closed cache retained %d entries", got)
	}
}

func TestReviewSQLiteOffsetWithoutLimit(t *testing.T) {
	ctx := context.Background()
	db := openReviewDB(t)
	rows, err := New[reviewRow]().SetDB(db).OrderBy("id", "ASC").Offset(1).Get(ctx)
	if err != nil || len(rows) != 2 || rows[0].ID != 1 || rows[1].ID != 2 {
		t.Errorf("model Offset = %v, %v; want IDs 1 and 2", rows, err)
	}
	ids, err := Query[int]().SetDB(db).Table("review_rows").Select("id").OrderBy("id", "ASC").Offset(1).Get(ctx)
	if err != nil || !reflect.DeepEqual(ids, []int{1, 2}) {
		t.Errorf("scalar Offset = %v, %v; want IDs 1 and 2", ids, err)
	}
}
