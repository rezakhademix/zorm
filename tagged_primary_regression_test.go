package zorm

import (
	"context"
	"database/sql"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type taggedKeyBeforeID struct {
	Code string `zorm:"primary"`
	ID   int
	Name string
}
type taggedKeyAfterID struct {
	ID   int
	Code string `zorm:"primary"`
	Name string
}

func (taggedKeyAfterID) TableName() string { return "tagged_key_rows" }

func TestTaggedPrimary_MetadataScenarios(t *testing.T) {
	cases := []struct {
		name string
		typ  reflect.Type
		key  string
		auto bool
	}{
		{"primary before ID", reflect.TypeFor[taggedKeyBeforeID](), "code", false},
		{"primary after ID", reflect.TypeFor[taggedKeyAfterID](), "code", false},
		{"primaryKey before ID", reflect.TypeOf(struct {
			Code string `zorm:"primaryKey"`
			ID   int
		}{}), "code", false},
		{"primaryKey after ID", reflect.TypeOf(struct {
			ID   int
			Code string `zorm:"primaryKey"`
		}{}), "code", false},
		{"numeric primaryKey", reflect.TypeOf(struct {
			Sequence int64 `zorm:"primaryKey"`
			ID       int
		}{}), "sequence", true},
		{"manual numeric primary", reflect.TypeOf(struct {
			Sequence int64 `zorm:"primary"`
			ID       int
		}{}), "sequence", false},
		{"aliased primary", reflect.TypeOf(struct {
			Code string `zorm:"column:external_code;primary"`
			ID   int
		}{}), "external_code", false},
		{"aliased conventional ID", reflect.TypeOf(struct {
			ID int `zorm:"column:external_id"`
		}{}), "external_id", true},
		{"explicit manual ID", reflect.TypeOf(struct {
			ID int `zorm:"primary"`
		}{}), "id", false},
		{"ordinary ID is not auto", reflect.TypeOf(struct {
			Code string `zorm:"primary"`
			ID   int
		}{}), "code", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			info := ParseModelType(tc.typ)
			if info.PrimaryKey != tc.key {
				t.Fatalf("key=%q, want %q", info.PrimaryKey, tc.key)
			}
			for _, field := range info.OrderedFields {
				if field.IsPrimary != (field.Column == tc.key) {
					t.Errorf("inconsistent primary metadata: %+v", field)
				}
				if field.IsPrimary && field.IsAuto != tc.auto {
					t.Errorf("auto=%v, want %v", field.IsAuto, tc.auto)
				}
				if field.Name == "ID" && !field.IsPrimary && field.IsAuto {
					t.Error("ordinary ID is incorrectly auto-generated")
				}
			}
		})
	}
}

func TestTaggedPrimary_PersistenceScenarios(t *testing.T) {
	t.Run("ID after tag", func(t *testing.T) { exerciseStringPrimary[taggedKeyBeforeID](t, "code") })
	t.Run("ID before tag", func(t *testing.T) { exerciseStringPrimary[taggedKeyAfterID](t, "code") })
}

func TestTaggedPrimary_OverridesConventionalID(t *testing.T) {
	for name, info := range map[string]*ModelInfo{"ID after tag": ParseModel[taggedKeyBeforeID](), "ID before tag": ParseModel[taggedKeyAfterID]()} {
		if info.PrimaryKey != "code" {
			t.Errorf("%s chose key %q instead of explicitly tagged code", name, info.PrimaryKey)
		}
		count := 0
		for _, field := range info.OrderedFields {
			if field.IsPrimary {
				count++
			}
		}
		if count != 1 {
			t.Errorf("%s marked %d primary fields", name, count)
		}
	}
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE tagged_key_rows(id INTEGER,code TEXT PRIMARY KEY,name TEXT); INSERT INTO tagged_key_rows VALUES(1,'key','old')`); err != nil {
		t.Fatal(err)
	}
	q := New[taggedKeyAfterID]().SetDB(db)
	row, err := q.Find(context.Background(), "key")
	if err != nil {
		t.Fatal(err)
	}
	defer ClearOriginals(row)
	row.ID = 88
	if err := q.Save(context.Background(), row); err != nil {
		t.Fatal(err)
	}
	var id int
	if err := db.QueryRow("SELECT id FROM tagged_key_rows WHERE code='key'").Scan(&id); err != nil {
		t.Fatal(err)
	}
	if id != 88 {
		t.Errorf("non-primary id update silently dropped: %d", id)
	}
}

func TestTaggedPrimary_UpdateScopesSingleRow(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE tagged_key_rows(code TEXT PRIMARY KEY,id INTEGER,name TEXT);
		INSERT INTO tagged_key_rows VALUES('first',7,'first old'),('second',7,'second old')`); err != nil {
		t.Fatal(err)
	}
	err = New[taggedKeyBeforeID]().SetDB(db).Table("tagged_key_rows").Update(context.Background(), &taggedKeyBeforeID{Code: "first", ID: 7, Name: "changed"})
	if err != nil {
		t.Fatal(err)
	}
	var name string
	if err := db.QueryRow("SELECT name FROM tagged_key_rows WHERE code='second'").Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != "second old" {
		t.Errorf("single-entity Update modified a different primary-key row: %q", name)
	}
}
