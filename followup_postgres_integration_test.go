package zorm

import (
	"context"
	"database/sql"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPostgres_ValueRelationsBinaryPivotAndLateDialect(t *testing.T) {
	dsn := os.Getenv("ZORM_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("ZORM_POSTGRES_DSN is not set")
	}
	oldDB, oldResolver, oldDialect := GetGlobalDB(), GetGlobalResolver(), GetDialect()
	defer SetGlobalDB(oldDB)
	defer globalResolver.Store(oldResolver)
	defer SetDialect(oldDialect)
	SetGlobalDB(nil)
	ClearDBResolver()
	SetDialect(DialectAuto)
	for _, driverName := range []string{"pgx", "postgres"} {
		t.Run(driverName, func(t *testing.T) {
			db, err := sql.Open(driverName, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if _, err := db.ExecContext(ctx, `CREATE TEMP TABLE value_tracked_parents(id INTEGER PRIMARY KEY,owner_id INTEGER);
			CREATE TEMP TABLE value_tracked_children(id INTEGER PRIMARY KEY,parent_id INTEGER,parent_type TEXT,name TEXT);
			CREATE TEMP TABLE value_tracked_links(parent_id INTEGER,child_id INTEGER);
			CREATE TEMP TABLE value_tracked_details(id INTEGER PRIMARY KEY,child_id INTEGER,name TEXT);
			CREATE TEMP TABLE failure_parents(id INTEGER PRIMARY KEY);
			CREATE TEMP TABLE failure_links(parent_id INTEGER,child_id BYTEA,note TEXT);
			INSERT INTO value_tracked_parents VALUES(1,1);
			INSERT INTO value_tracked_children VALUES(1,1,'valueTrackedParent','before');
			INSERT INTO value_tracked_links VALUES(1,1);INSERT INTO value_tracked_details VALUES(1,1,'detail');
			INSERT INTO failure_parents VALUES(1)`); err != nil {
				t.Fatal(err)
			}
			for _, relation := range []string{"Children", "Child", "Owner", "Peers", "Photos", "Photo"} {
				t.Run("value/"+relation, func(t *testing.T) {
					scope := NewTrackingScope()
					defer scope.Close()
					parent, err := New[valueTrackedParent]().SetDB(db).WithTrackingScope(scope).With(relation).Find(ctx, 1)
					if err != nil {
						t.Fatal(err)
					}
					field := reflect.ValueOf(parent).Elem().FieldByName(relation)
					if field.Kind() == reflect.Slice {
						field = field.Index(0)
					}
					child := field.Addr().Interface().(*valueTrackedChild)
					if !IsTracked(child) {
						t.Fatal("value relation lost tracking")
					}
					child.Name = "saved"
					if err := New[valueTrackedChild]().SetDB(db).Save(ctx, child); err != nil {
						t.Fatal(err)
					}
				})
			}
			for _, operation := range []string{"Attach", "Sync"} {
				t.Run("binary/"+operation, func(t *testing.T) {
					if _, err := db.ExecContext(ctx, "DELETE FROM failure_links"); err != nil {
						t.Fatal(err)
					}
					id := []byte{0, 1}
					data := map[any]map[string]any{string(id): {"note": "binary"}}
					q := New[failureParent]().SetDB(db)
					if operation == "Attach" {
						err = q.Attach(ctx, &failureParent{ID: 1}, "Peers", []any{id}, data)
					} else {
						err = q.Sync(ctx, &failureParent{ID: 1}, "Peers", []any{id}, data)
					}
					if err != nil {
						t.Fatal(err)
					}
					var note string
					if err := db.QueryRowContext(ctx, "SELECT note FROM failure_links WHERE child_id=$1", id).Scan(&note); err != nil || note != "binary" {
						t.Fatalf("note=%q err=%v", note, err)
					}
				})
			}
			t.Run("late PostgreSQL dialect", func(t *testing.T) {
				SetDialect(DialectSQLite)
				cte := New[valueTrackedParent]().Select("id").WhereIn("id", []any{1})
				q := New[valueTrackedParent]().WithCTE("filtered", cte).WhereIn("id", []any{1}).Where("id IN (SELECT id FROM filtered)")
				SetDialect(DialectAuto)
				q.SetDB(db)
				text, args := q.Print()
				if strings.Count(text, "ANY") != 2 || len(args) != 2 {
					t.Fatalf("wrong PostgreSQL SQL: %s %v", text, args)
				}
				if n, err := q.Count(ctx); err != nil || n != 1 {
					t.Fatalf("count=%d err=%v", n, err)
				}
			})
		})
	}
}
