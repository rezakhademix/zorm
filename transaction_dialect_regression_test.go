package zorm

import (
	"context"
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func TestTransactionDialect_FreshBuilders(t *testing.T) {
	oldAtomic, oldLegacy, oldResolver, oldDialect := globalDB.Load(), GlobalDB, GetGlobalResolver(), GetDialect()
	defer func() {
		globalDB.Store(oldAtomic)
		GlobalDB = oldLegacy
		globalResolver.Store(oldResolver)
		SetDialect(oldDialect)
	}()
	ClearDBResolver()
	SetDialect(DialectAuto)
	for _, global := range []string{"none", "different driver"} {
		for _, operation := range []string{"WhereIn", "relations", "scalar", "Create", "CreateMany", "BulkInsert"} {
			t.Run(global+"/"+operation, func(t *testing.T) {
				db, err := sql.Open("sqlite3", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE terminal_parents(id INTEGER PRIMARY KEY);CREATE TABLE terminal_children(id INTEGER PRIMARY KEY,parent_id INTEGER);INSERT INTO terminal_parents VALUES(1);INSERT INTO terminal_children VALUES(10,1)`); err != nil {
					t.Fatal(err)
				}
				SetGlobalDB(nil)
				if global == "different driver" {
					SetGlobalDB(openFailureDB(t, &failureDB{}))
				}
				ctx := context.Background()
				err = New[terminalGuardParent]().SetDB(db).Transaction(ctx, func(tx *Tx) error {
					base := New[terminalGuardParent]()
					beforeDB := base.db
					q := base.WithTx(tx)
					if q.db != db || q.effectiveDialect() != DialectSQLite {
						t.Errorf("transaction lost database or dialect: db=%p dialect=%v", q.db, q.effectiveDialect())
					}
					if base.db != beforeDB || base.tx != nil {
						t.Error("WithTx mutated base model")
					}
					switch operation {
					case "WhereIn", "relations":
						q.WhereIn("id", []any{1})
						if operation == "relations" {
							q.With("Children")
						}
						rows, err := q.Get(ctx)
						if err != nil {
							return err
						}
						for _, row := range rows {
							defer ClearOriginals(row)
						}
						if len(rows) != 1 || rows[0].ID != 1 {
							t.Errorf("wrong rows: %v", rows)
						}
						if operation == "relations" && (len(rows[0].Children) != 1 || rows[0].Children[0].ID != 10) {
							t.Error("lost related row")
						}
					case "scalar":
						values, err := Query[int]().Table("terminal_parents").Select("id").WithTx(tx).WhereIn("id", []any{1}).Get(ctx)
						if err != nil {
							return err
						}
						if len(values) != 1 || values[0] != 1 {
							t.Errorf("wrong scalar values: %v", values)
						}
					default:
						row := &terminalGuardParent{}
						defer ClearOriginals(row)
						var err error
						switch operation {
						case "Create":
							err = q.Create(ctx, row)
						case "CreateMany":
							err = q.CreateMany(ctx, []*terminalGuardParent{row})
						case "BulkInsert":
							err = q.BulkInsert(ctx, []*terminalGuardParent{row})
						}
						if err != nil {
							return err
						}
						if row.ID != 2 {
							t.Errorf("default insert ID=%d, want 2", row.ID)
						}
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

type transactionDialectHookRow struct {
	ID   int
	Name string
}

func (transactionDialectHookRow) TableName() string { return "terminal_parents" }

type transactionDialectHookKey struct{}

func probeTransactionDialect(ctx context.Context, tx *Tx) error {
	q := New[terminalGuardParent]().WithTx(tx).WhereIn("id", []any{1}).With("Children")
	rows, err := q.Get(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		ClearOriginals(row)
		for _, child := range row.Children {
			ClearOriginals(child)
		}
	}
	*ctx.Value(transactionDialectHookKey{}).(*int)++
	return nil
}
func (*transactionDialectHookRow) BeforeCreateTx(ctx context.Context, tx *Tx) error {
	return probeTransactionDialect(ctx, tx)
}
func (*transactionDialectHookRow) AfterCreateTx(ctx context.Context, tx *Tx) error {
	return probeTransactionDialect(ctx, tx)
}
func (*transactionDialectHookRow) BeforeUpdateTx(ctx context.Context, tx *Tx) error {
	return probeTransactionDialect(ctx, tx)
}
func (*transactionDialectHookRow) AfterUpdateTx(ctx context.Context, tx *Tx) error {
	return probeTransactionDialect(ctx, tx)
}
func (*transactionDialectHookRow) BeforeDeleteTx(ctx context.Context, tx *Tx) error {
	return probeTransactionDialect(ctx, tx)
}
func (*transactionDialectHookRow) AfterDeleteTx(ctx context.Context, tx *Tx) error {
	return probeTransactionDialect(ctx, tx)
}

func TestTransactionDialect_HookHandles(t *testing.T) {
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
	for _, operation := range []string{"Create", "Update", "UpdateColumns", "Save", "Delete"} {
		t.Run(operation, func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			if _, err := db.Exec(`CREATE TABLE terminal_parents(id INTEGER PRIMARY KEY,name TEXT);CREATE TABLE terminal_children(id INTEGER PRIMARY KEY,parent_id INTEGER);INSERT INTO terminal_parents VALUES(1,'first'),(2,'second');INSERT INTO terminal_children VALUES(10,1)`); err != nil {
				t.Fatal(err)
			}
			calls := 0
			ctx := context.WithValue(context.Background(), transactionDialectHookKey{}, &calls)
			q := New[transactionDialectHookRow]().SetDB(db)
			row := &transactionDialectHookRow{ID: 2, Name: "changed"}
			defer ClearOriginals(row)
			switch operation {
			case "Create":
				row.ID = 0
				err = q.Create(ctx, row)
			case "Update":
				err = q.Update(ctx, row)
			case "UpdateColumns":
				err = q.UpdateColumns(ctx, row, "name")
			case "Save":
				row, err = q.Find(ctx, 2)
				if err != nil {
					t.Fatal(err)
				}
				defer ClearOriginals(row)
				row.Name = "changed"
				err = q.Save(ctx, row)
			case "Delete":
				err = q.Where("id", 2).Delete(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			if calls != 2 {
				t.Errorf("hook calls=%d, want 2", calls)
			}
		})
	}
}
