package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestLateDialect_ModelInPredicates(t *testing.T) {
	oldDB, oldResolver, oldDialect := GetGlobalDB(), GetGlobalResolver(), GetDialect()
	defer SetGlobalDB(oldDB)
	defer globalResolver.Store(oldResolver)
	defer SetDialect(oldDialect)
	ClearDBResolver()
	SetDialect(DialectAuto)
	for _, form := range []string{"IN", "NOT IN", "OR IN", "OR NOT IN", "group"} {
		for _, binding := range []string{"SetDB", "WithTx", "global"} {
			for _, operation := range []string{"Get", "Count", "Exists", "Pluck", "Sum", "Chunk", "UpdateMany", "UpdateColumns", "Save", "UpdateManyByKey", "Delete"} {
				t.Run(form+"/"+binding+"/"+operation, func(t *testing.T) {
					SetGlobalDB(nil)
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE save_items(id INTEGER PRIMARY KEY,name TEXT,value INTEGER);
					INSERT INTO save_items VALUES(1,'first',10),(2,'second',20),(3,'third',30)`); err != nil {
						t.Fatal(err)
					}
					scope := NewTrackingScope()
					t.Cleanup(scope.Close)
					q := New[saveItem]().WithTrackingScope(scope).Where("value >", 0)
					wantID, wantCount, wantSum := 1, int64(2), float64(40)
					switch form {
					case "IN":
						q.WhereIn("id", []any{1, 3})
					case "NOT IN":
						q.WhereNotIn("id", []any{1, 3})
						wantID, wantCount, wantSum = 2, 1, 20
					case "OR IN":
						q.Where("id", 0).OrWhereIn("id", []any{1, 3})
					case "OR NOT IN":
						q.Where("id", 0).OrWhereNotIn("id", []any{1, 3})
						wantID, wantCount, wantSum = 2, 1, 20
					case "group":
						q.Where(func(g *Model[saveItem]) { g.WhereIn("id", []any{1}).OrWhereIn("id", []any{3}) })
					}
					q.Where("name !=", "none")
					ctx := context.Background()
					run := func(q *Model[saveItem]) error {
						sqlText, args := q.Print()
						if strings.Contains(sqlText, "ANY") || strings.Contains(sqlText, "ALL") {
							t.Errorf("stale dialect in %s args=%v", sqlText, args)
						}
						switch operation {
						case "Get":
							rows, err := q.OrderBy("id", "ASC").Get(ctx)
							if err != nil {
								return err
							}
							if len(rows) != int(wantCount) || rows[0].ID != wantID {
								t.Errorf("unexpected rows: %v", rows)
							}
						case "Count":
							n, err := q.Count(ctx)
							if n != wantCount {
								t.Errorf("count=%d want=%d", n, wantCount)
							}
							return err
						case "Exists":
							yes, err := q.Exists(ctx)
							if !yes {
								t.Error("expected matching row")
							}
							return err
						case "Pluck":
							rows, err := q.Pluck(ctx, "id")
							if len(rows) != int(wantCount) {
								t.Errorf("pluck=%v", rows)
							}
							return err
						case "Sum":
							n, err := q.Sum(ctx, "value")
							if n != wantSum {
								t.Errorf("sum=%v want=%v", n, wantSum)
							}
							return err
						case "Chunk":
							n := 0
							err := q.Chunk(ctx, 1, func(rows []*saveItem) error { n += len(rows); return nil })
							if n != int(wantCount) {
								t.Errorf("chunk count=%d", n)
							}
							return err
						case "UpdateMany":
							return q.UpdateMany(ctx, map[string]any{"name": "saved"})
						case "UpdateColumns":
							return q.UpdateColumns(ctx, &saveItem{ID: wantID, Name: "saved"}, "name")
						case "Save":
							row, err := q.Find(ctx, wantID)
							if err != nil {
								return err
							}
							row.Name = "saved"
							return q.Save(ctx, row)
						case "UpdateManyByKey":
							return q.UpdateManyByKey(ctx, "id", "name", map[int]string{wantID: "saved"})
						case "Delete":
							return q.Delete(ctx)
						}
						return nil
					}
					if binding == "WithTx" {
						err = New[saveItem]().SetDB(db).Transaction(ctx, func(tx *Tx) error { return run(q.WithTx(tx)) })
					} else if binding == "global" {
						SetGlobalDB(db)
						err = run(q)
					} else {
						err = run(q.Clone().SetDB(db))
					}
					if err != nil {
						t.Fatal(err)
					}
					var names []string
					rows, err := db.Query("SELECT name FROM save_items ORDER BY id")
					if err != nil {
						t.Fatal(err)
					}
					for rows.Next() {
						var name string
						if err := rows.Scan(&name); err != nil {
							t.Fatal(err)
						}
						names = append(names, name)
					}
					if err := rows.Err(); err != nil {
						t.Fatal(err)
					}
					rows.Close()
					if operation == "Delete" && len(names) != 3-int(wantCount) {
						t.Errorf("delete scope lost: %v", names)
					}
					if strings.HasPrefix(operation, "Update") || operation == "Save" {
						if names[wantID-1] != "saved" {
							t.Errorf("write missing: %v", names)
						}
					}
				})
			}
		}
	}
}

func TestLateDialect_ScalarAndSubqueries(t *testing.T) {
	oldDB, oldResolver, oldDialect := GetGlobalDB(), GetGlobalResolver(), GetDialect()
	defer SetGlobalDB(oldDB)
	defer globalResolver.Store(oldResolver)
	defer SetDialect(oldDialect)
	SetGlobalDB(nil)
	ClearDBResolver()
	SetDialect(DialectAuto)
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE save_items(id INTEGER PRIMARY KEY,name TEXT,value INTEGER);INSERT INTO save_items VALUES(1,'first',10),(2,'second',20),(3,'third',30);
	CREATE TABLE value_tracked_parents(id INTEGER PRIMARY KEY,owner_id INTEGER);CREATE TABLE value_tracked_children(id INTEGER PRIMARY KEY,parent_id INTEGER,parent_type TEXT,name TEXT);
	INSERT INTO value_tracked_parents VALUES(1,1),(2,2);INSERT INTO value_tracked_children VALUES(1,1,'valueTrackedParent','first'),(2,2,'valueTrackedParent','second')`); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	t.Run("scalar IN", func(t *testing.T) {
		q := Query[int]().Table("save_items").Select("id").WhereIn("id", []any{1, 3}).Clone().SetDB(db).OrderBy("id", "ASC")
		values, err := q.Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(values, []int{1, 3}) {
			t.Errorf("values=%v", values)
		}
		if n, err := q.Count(ctx); err != nil || n != 2 {
			t.Fatalf("count=%d err=%v", n, err)
		}
	})
	t.Run("scalar NOT IN WithTx", func(t *testing.T) {
		q := Query[int]().Table("save_items").Select("id").WhereNotIn("id", []any{1, 3})
		err := New[saveItem]().SetDB(db).Transaction(ctx, func(tx *Tx) error {
			value, err := q.WithTx(tx).First(ctx)
			if value != 2 {
				t.Errorf("value=%d", value)
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	})
	t.Run("WhereHas", func(t *testing.T) {
		q := New[valueTrackedParent]().WhereHas("Children", func(child *Model[valueTrackedChild]) { child.WhereIn("id", []any{1}) }).SetDB(db)
		rows, err := q.Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 1 || rows[0].ID != 1 {
			t.Errorf("rows=%v", rows)
		}
	})
	t.Run("CTE", func(t *testing.T) {
		cte := New[saveItem]().Select("id").Where("value >", 0).WhereIn("id", []any{1, 3})
		q := New[saveItem]().WithCTE("filtered", cte).Where("id IN (SELECT id FROM filtered)").SetDB(db)
		if count, err := q.Count(ctx); err != nil || count != 2 {
			t.Fatalf("count=%d err=%v", count, err)
		}
	})
}

func TestLateDialect_SwitchingAndCloning(t *testing.T) {
	oldDB, oldResolver, oldDialect := GetGlobalDB(), GetGlobalResolver(), GetDialect()
	defer SetGlobalDB(oldDB)
	defer globalResolver.Store(oldResolver)
	defer SetDialect(oldDialect)
	SetGlobalDB(nil)
	ClearDBResolver()
	SetDialect(DialectAuto)
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	input := []any{1, 3}
	base := New[saveItem]().Where("value >", 0).WhereIn("id", input).WhereNotIn("name", []any{"ignored"})
	input[0] = 99
	for _, postgres := range []bool{true, false, true, false} {
		q := base.Clone()
		if !postgres {
			q.SetDB(db)
		}
		text, args := q.Print()
		if postgres {
			if !strings.Contains(text, "ANY($2)") || !strings.Contains(text, "ALL($3)") || len(args) != 3 {
				t.Fatalf("PostgreSQL representation: %q %v", text, args)
			}
			if value, err := driver.DefaultParameterConverter.ConvertValue(args[1]); err != nil || value != "{1,3}" {
				t.Fatalf("input changed: %v err=%v", value, err)
			}
		} else if !strings.Contains(text, "IN ($2,$3)") || !strings.Contains(text, "NOT IN ($4)") || !reflect.DeepEqual(args, []any{0, 1, 3, "ignored"}) {
			t.Fatalf("SQLite representation: %q %v", text, args)
		}
	}
	q := New[saveItem]().SetDB(db).WhereIn("id", []any{1, 3}).SetDB(nil)
	if text, _ := q.Print(); !strings.Contains(text, "ANY") {
		t.Fatalf("SQLite to PostgreSQL retained old clause: %s", text)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				base.Clone().Print()
				base.Clone().SetDB(db).Print()
			}
		}()
	}
	wg.Wait()
}

func TestLateDialect_OversizedListRejectsFinalDialect(t *testing.T) {
	oldDB, oldResolver, oldDialect := GetGlobalDB(), GetGlobalResolver(), GetDialect()
	defer SetGlobalDB(oldDB)
	defer globalResolver.Store(oldResolver)
	defer SetDialect(oldDialect)
	SetGlobalDB(nil)
	ClearDBResolver()
	SetDialect(DialectAuto)
	values := make([]any, maxInArgs+1)
	for i := range values {
		values[i] = i
	}
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	base := New[saveItem]().WhereIn("id", values)
	if err := base.GetBuildErr(); err != nil {
		t.Fatal(err)
	}
	if text, args := base.Print(); !strings.Contains(text, "ANY") || len(args) != 1 {
		t.Fatalf("large PostgreSQL list lost array binding: %s len=%d", text, len(args))
	}
	for name, q := range map[string]*Model[saveItem]{
		"direct": base.Clone().SetDB(db),
		"group":  New[saveItem]().Where(func(q *Model[saveItem]) { q.WhereIn("id", values) }).SetDB(db),
		"CTE":    New[saveItem]().WithCTE("filtered", base).SetDB(db),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := q.Get(context.Background()); err == nil || !strings.Contains(err.Error(), "parameter limit") {
				t.Fatalf("oversized SQLite list returned %v", err)
			}
		})
	}
	scalar := Query[int]().Table("save_items").Select("id").WhereIn("id", values).SetDB(db)
	if _, err := scalar.Get(context.Background()); err == nil || !strings.Contains(err.Error(), "parameter limit") {
		t.Fatalf("scalar limit error=%v", err)
	}
}
