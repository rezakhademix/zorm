package zorm

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type reservedColumnRow struct {
	ID    int `zorm:"column:primary;primaryKey"`
	Order int
	Group string
}

func (reservedColumnRow) TableName() string { return "reserved_rows" }

func TestReservedColumns(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`CREATE TABLE reserved_rows("primary" INTEGER PRIMARY KEY,"order" INTEGER,"group" TEXT);
 INSERT INTO reserved_rows VALUES(1,10,'a'),(2,20,'b')`); err != nil {
		t.Fatal(err)
	}
	model := func() *Model[reservedColumnRow] { return New[reservedColumnRow]().SetDB(db) }
	t.Run("select", func(t *testing.T) {
		rows, err := model().Select("reserved_rows.order", "group").WhereIn("order", []any{10, 20}).WhereNotNull("group").OrderBy("order", "DESC").Get(ctx)
		if err != nil || len(rows) != 2 || rows[0].Order != 20 {
			t.Fatalf("rows=%v err=%v", rows, err)
		}
		values, err := Query[int]().SetDB(db).Table("reserved_rows").Select("order").Where("group", "=", "a").GroupBy("order").OrderBy("order", "ASC").Get(ctx)
		if err != nil || len(values) != 1 || values[0] != 10 {
			t.Fatalf("scalar=%v err=%v", values, err)
		}
		sum, err := model().Sum(ctx, "order")
		if err != nil || sum != 30 {
			t.Fatalf("sum=%v err=%v", sum, err)
		}
	})
	t.Run("chunk", func(t *testing.T) {
		count := 0
		err := model().OrderBy("order", "ASC").Chunk(ctx, 1, func(rows []*reservedColumnRow) error { count += len(rows); return nil })
		if err != nil || count != 2 {
			t.Fatalf("count=%d err=%v", count, err)
		}
	})
	t.Run("create", func(t *testing.T) {
		row := &reservedColumnRow{Order: 30, Group: "c"}
		if err := model().Create(ctx, row); err != nil {
			t.Fatal(err)
		}
		defer ClearOriginals(row)
		if row.ID == 0 {
			t.Fatal("missing key")
		}
		if err := model().CreateMany(ctx, []*reservedColumnRow{{Order: 40}, {Order: 50}}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("update", func(t *testing.T) {
		row, err := model().Find(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer ClearOriginals(row)
		row.Order = 11
		if err = model().Save(ctx, row); err != nil {
			t.Fatal(err)
		}
		row.Group = "d"
		if err = model().UpdateColumns(ctx, row, "group"); err != nil {
			t.Fatal(err)
		}
		if err = model().Update(ctx, row); err != nil {
			t.Fatal(err)
		}
		if err = model().Where(map[string]any{"group": "d"}).UpdateMany(ctx, map[string]any{"order": 12}); err != nil {
			t.Fatal(err)
		}
		if err = model().UpdateManyByKey(ctx, "order", "group", map[int]string{12: "e"}); err != nil {
			t.Fatal(err)
		}
		got, err := model().Where("group", "e").First(ctx)
		if err != nil || got.Order != 12 {
			t.Fatalf("row=%v err=%v", got, err)
		}
		defer ClearOriginals(got)
		if err = model().Where("primary", 1).Delete(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestReservedColumnInsertPostgres(t *testing.T) {
	got := buildBulkInsertSQL("reserved_rows", "primary", []string{"order", "group"}, 2, DialectPostgres)
	if got != `INSERT INTO reserved_rows ("order", "group") VALUES ($1, $2), ($3, $4) RETURNING "primary"` {
		t.Error(got)
	}
}

func TestReservedColumnBoundaries(t *testing.T) {
	for _, name := range []string{"add", "commit", "raise", "set", "transaction", "user", "index", "order"} {
		if got := sqlColumn("r." + name); got != "r.\""+name+"\"" {
			t.Errorf("unquoted column: %s", got)
		}
	}
	for _, expr := range []string{"COUNT(*)", "order_count", "x AS order_count", "COUNT(r.id)"} {
		if got := sqlColumn(expr); got != expr {
			t.Errorf("changed expression %q to %q", expr, got)
		}
	}
	for _, expr := range []string{"order >", "order LIKE", "order IS NOT", "order IN"} {
		if !strings.HasPrefix(normalizeHaving(expr, 1), `"order" `) {
			t.Errorf("unquoted HAVING: %s", normalizeHaving(expr, 1))
		}
	}
}

func TestReservedColumnSelectExpressions(t *testing.T) {
	for _, expr := range []string{"NULL", "TRUE", "CURRENT_TIMESTAMP", "CURRENT_USER", "COUNT(*)"} {
		modelSQL, _ := New[reservedColumnRow]().Select(expr).Print()
		scalarSQL, _ := Query[string]().Table("reserved_rows").Select(expr).Print()
		want := "SELECT " + expr + " FROM reserved_rows"
		if modelSQL != want || scalarSQL != want {
			t.Errorf("expression %q changed: model %q, scalar %q", expr, modelSQL, scalarSQL)
		}
	}
}
