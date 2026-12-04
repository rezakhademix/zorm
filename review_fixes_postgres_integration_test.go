package zorm

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"
)

type postgresReviewRaceRow struct {
	ID    int
	Name  string
	Value int
}

func (postgresReviewRaceRow) TableName() string { return "postgres_review_race_rows" }

type postgresReviewRaceKey struct{}

func (row *postgresReviewRaceRow) BeforeCreate(ctx context.Context) error {
	db := ctx.Value(postgresReviewRaceKey{}).(*sql.DB)
	_, err := db.ExecContext(ctx, "INSERT INTO postgres_review_race_rows(name,value) VALUES($1,1)", row.Name)
	return err
}

func TestPostgres_ReviewedRegressions(t *testing.T) {
	dsn := os.Getenv("ZORM_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("ZORM_POSTGRES_DSN is not set")
	}
	oldAtomic, oldLegacy, oldResolver, oldDialect := globalDB.Load(), GlobalDB, GetGlobalResolver(), GetDialect()
	defer func() {
		globalDB.Store(oldAtomic)
		GlobalDB = oldLegacy
		globalResolver.Store(oldResolver)
		SetDialect(oldDialect)
	}()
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
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			if _, err := db.ExecContext(ctx, `CREATE TEMP TABLE many_table_parents(id INTEGER PRIMARY KEY,code TEXT,name TEXT);
				CREATE TEMP TABLE many_table_active_children(id INTEGER PRIMARY KEY,code TEXT);
				CREATE TEMP TABLE many_table_archive_children(id INTEGER PRIMARY KEY,code TEXT);
				CREATE TEMP TABLE many_table_links(parent_code TEXT,child_code TEXT);
				CREATE TEMP TABLE grouped_chunk_rows(id INTEGER PRIMARY KEY,category TEXT);
				CREATE TEMP TABLE lookup_hook_failure_rows(id SERIAL PRIMARY KEY,name TEXT UNIQUE);
				CREATE TEMP TABLE lookup_hook_audit(name TEXT UNIQUE);
				CREATE TEMP TABLE terminal_parents(id SERIAL PRIMARY KEY);
				CREATE TEMP TABLE terminal_children(id INTEGER PRIMARY KEY,parent_id INTEGER);
				CREATE TEMP TABLE postgres_review_race_rows(id SERIAL PRIMARY KEY,name TEXT UNIQUE,value INTEGER);
				INSERT INTO many_table_parents VALUES(1,'A','first'),(2,'B','second'),(3,'C','third');
				INSERT INTO many_table_active_children VALUES(20,'Y');INSERT INTO many_table_archive_children VALUES(10,'X');
				INSERT INTO many_table_links VALUES('A','X'),('B','Y'),('C','Z');
				INSERT INTO grouped_chunk_rows VALUES(1,'A'),(2,'A'),(3,'B');
				INSERT INTO lookup_hook_audit VALUES('once');
				INSERT INTO terminal_parents DEFAULT VALUES;INSERT INTO terminal_children VALUES(10,1)`); err != nil {
				t.Fatal(err)
			}

			for _, relation := range []string{"Tags", "Aliased", "PointerTags", "DefaultTags"} {
				t.Run("many-to-many/"+relation, func(t *testing.T) {
					wantID, code := 1, "X"
					if relation == "DefaultTags" {
						wantID, code = 2, "Y"
					}
					cache := NewStmtCache(8)
					defer cache.Close()
					q := New[manyTableParent]().SetDB(db).WithStmtCache(cache).WhereHas(relation, func(child *Model[manyTableChild]) { child.Where(child.TableName()+".code", code) })
					rows, err := q.Get(ctx)
					if err != nil {
						t.Fatal(err)
					}
					for _, row := range rows {
						defer ClearOriginals(row)
					}
					if len(rows) != 1 || rows[0].ID != wantID {
						t.Fatalf("wrong relation rows: %v", rows)
					}
					abort := errors.New("rollback scoped writes")
					err = q.Transaction(ctx, func(tx *Tx) error {
						bound := q.WithTx(tx)
						if err := bound.UpdateMany(ctx, map[string]any{"name": "changed"}); err != nil {
							return err
						}
						var id int
						if err := tx.Tx.QueryRowContext(ctx, "SELECT id FROM many_table_parents WHERE name='changed'").Scan(&id); err != nil {
							return err
						}
						if id != wantID {
							t.Errorf("updated wrong parent %d", id)
						}
						if err := bound.Delete(ctx); err != nil {
							return err
						}
						var count int
						if err := tx.Tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM many_table_parents WHERE id=$1", wantID).Scan(&count); err != nil {
							return err
						}
						if count != 0 {
							t.Error("scoped delete missed intended row")
						}
						return abort
					})
					if !errors.Is(err, abort) {
						t.Fatal(err)
					}
				})
			}

			t.Run("grouped chunk", func(t *testing.T) {
				q := New[groupedChunkRow]().SetDB(db).Select("category", "COUNT(*) AS total").GroupBy("category")
				if err := q.Chunk(ctx, 1, func([]*groupedChunkRow) error { t.Error("grouped callback ran"); return nil }); !errors.Is(err, ErrInvalidModel) {
					t.Fatalf("grouped query accepted: %v", err)
				}
			})

			for _, operation := range []string{"FirstOrCreate", "UpdateOrCreate"} {
				t.Run("hook failure/"+operation, func(t *testing.T) {
					hookCtx := context.WithValue(ctx, lookupHookFailureKey{}, lookupHookFailureSettings{executor: db, stage: "after", kind: "duplicate"})
					q := New[lookupHookFailureRow]().SetDB(db)
					var row *lookupHookFailureRow
					var err error
					if operation == "FirstOrCreate" {
						row, err = q.FirstOrCreate(hookCtx, map[string]any{"name": operation}, nil)
					} else {
						row, err = q.UpdateOrCreate(hookCtx, map[string]any{"name": operation}, nil)
					}
					if row != nil {
						defer ClearOriginals(row)
						t.Error("hook failure returned an entity")
					}
					if !errors.Is(err, errLookupHookFailure) || !IsDuplicateKey(err) {
						t.Fatalf("hook error lost: %v", err)
					}
				})
				t.Run("insert race/"+operation, func(t *testing.T) {
					raceCtx := context.WithValue(ctx, postgresReviewRaceKey{}, db)
					q := New[postgresReviewRaceRow]().SetDB(db)
					var row *postgresReviewRaceRow
					var err error
					if operation == "FirstOrCreate" {
						row, err = q.FirstOrCreate(raceCtx, map[string]any{"name": operation}, map[string]any{"value": 42})
					} else {
						row, err = q.UpdateOrCreate(raceCtx, map[string]any{"name": operation}, map[string]any{"value": 42})
					}
					if err != nil {
						t.Fatal(err)
					}
					defer ClearOriginals(row)
					want := 1
					if operation == "UpdateOrCreate" {
						want = 42
					}
					if row.Value != want || row.ID == 0 {
						t.Fatalf("race recovery failed: %+v", row)
					}
				})
			}

			t.Run("transaction origin", func(t *testing.T) {
				err := New[terminalGuardParent]().SetDB(db).Transaction(ctx, func(tx *Tx) error {
					q := New[terminalGuardParent]().WithTx(tx)
					if q.db != db || q.effectiveDialect() != DialectPostgres {
						t.Error("transaction lost PostgreSQL origin")
					}
					row, err := q.Clone().WhereIn("id", []any{1}).With("Children").First(ctx)
					if err != nil {
						return err
					}
					defer ClearOriginals(row)
					if len(row.Children) != 1 || row.Children[0].ID != 10 {
						t.Error("lost PostgreSQL relation")
					}
					for _, child := range row.Children {
						defer ClearOriginals(child)
					}
					values, err := Query[int]().Table("terminal_parents").Select("id").WithTx(tx).WhereIn("id", []any{1}).Get(ctx)
					if err != nil {
						return err
					}
					if len(values) != 1 || values[0] != 1 {
						t.Errorf("wrong values: %v", values)
					}
					created := &terminalGuardParent{}
					defer ClearOriginals(created)
					return New[terminalGuardParent]().WithTx(tx).Create(ctx, created)
				})
				if err != nil {
					t.Fatal(err)
				}
			})

			t.Run("invalid relation", func(t *testing.T) {
				q := New[publicRelationGuardParent]().SetDB(db).WhereHas("NilConfig", nil)
				if _, err := q.Get(ctx); !errors.Is(err, ErrInvalidRelation) {
					t.Fatalf("invalid relation accepted: %v", err)
				}
				if err := q.Delete(ctx); !errors.Is(err, ErrInvalidRelation) {
					t.Fatalf("invalid delete accepted: %v", err)
				}
			})
		})
	}
}
