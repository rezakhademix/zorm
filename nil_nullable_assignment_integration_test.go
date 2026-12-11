package zorm

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type nilAssignableRecord struct {
	ID     int
	Avatar []byte
	Extra  any
	Name   string
}

func (nilAssignableRecord) TableName() string { return "nil_assignable_records" }

func TestNilNullableAssignment_UpdateOrCreate(t *testing.T) {
	for _, mode := range []string{"direct", "cached", "commit", "rollback"} {
		for _, column := range []string{"avatar", "extra"} {
			for _, input := range []struct {
				name  string
				value any
				null  bool
			}{
				{"nil", nil, true},
				{"typed-nil-pointer", (*[]byte)(nil), true},
				{"typed-nil-slice", []byte(nil), true},
				{"null-valuer", sql.Null[[]byte]{}, true},
				{"empty", []byte{}, false},
			} {
				t.Run(mode+"/"+column+"/"+input.name, func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE nil_assignable_records(id INTEGER PRIMARY KEY,avatar BLOB,extra TEXT,name TEXT);
						INSERT INTO nil_assignable_records VALUES(1,X'0102','old','keep')`); err != nil {
						t.Fatal(err)
					}
					ctx := context.Background()
					q := New[nilAssignableRecord]().SetDB(db)
					if mode == "cached" {
						cache := NewStmtCache(8)
						defer cache.Close()
						q.WithStmtCache(cache)
					}
					abort := errors.New("rollback nullable assignment")
					values := map[string]any{column: input.value, "name": nil}
					var entity *nilAssignableRecord
					write := func(q *Model[nilAssignableRecord]) error {
						var err error
						entity, err = q.UpdateOrCreate(ctx, map[string]any{"id": 1}, values)
						if err != nil {
							return err
						}
						if q.IsDirtyField(entity, column) {
							t.Error("successful assignment left the field dirty")
						}
						if err := q.Save(ctx, entity); err != nil {
							return err
						}
						if mode == "rollback" {
							return abort
						}
						return nil
					}
					if mode == "commit" || mode == "rollback" {
						err = q.Transaction(ctx, func(tx *Tx) error { return write(q.WithTx(tx)) })
					} else {
						err = write(q)
					}
					if err != nil && !(mode == "rollback" && errors.Is(err, abort)) {
						t.Fatal(err)
					}
					defer ClearOriginals(entity)
					var avatarNull, extraNull bool
					var avatar, extra []byte
					var name string
					if err := db.QueryRow("SELECT avatar IS NULL,extra IS NULL,avatar,extra,name FROM nil_assignable_records WHERE id=1").Scan(&avatarNull, &extraNull, &avatar, &extra, &name); err != nil {
						t.Fatal(err)
					}
					if mode == "rollback" {
						if avatarNull || extraNull || !reflect.DeepEqual(avatar, []byte{1, 2}) || string(extra) != "old" {
							t.Error("rollback changed stored nullable values")
						}
					} else if column == "avatar" {
						if avatarNull != input.null || len(avatar) != 0 || extraNull || string(extra) != "old" {
							t.Errorf("avatar NULL=%v bytes=%x extra=%q, want NULL=%v and unchanged extra", avatarNull, avatar, extra, input.null)
						}
					} else if extraNull != input.null || len(extra) != 0 || avatarNull || !reflect.DeepEqual(avatar, []byte{1, 2}) {
						t.Errorf("extra NULL=%v value=%q avatar=%x, want NULL=%v and unchanged avatar", extraNull, extra, avatar, input.null)
					}
					if name != "keep" || entity.Name != "keep" {
						t.Error("nil assignment erased a non-nullable scalar")
					}
					if _, exists := values["name"]; !exists || values["name"] != nil {
						t.Error("assignment mutated the caller's map")
					}
				})
			}
		}
	}
}

type nilAssignmentScanner []byte

func (s *nilAssignmentScanner) Scan(any) error {
	*s = []byte("scanner handled NULL")
	return nil
}

func TestNilNullableAssignment_NilableKindsAndScanners(t *testing.T) {
	slice := []byte{1}
	mapping := map[string]int{"value": 1}
	var boxed any = "old"
	text := "keep"
	pointer := &text
	for _, value := range []any{&slice, &mapping, &boxed, &pointer} {
		field := reflect.ValueOf(value).Elem()
		if err := setFieldValue(field, nil); err != nil || !field.IsNil() {
			t.Errorf("%s did not clear to nil: %v, %v", field.Type(), field.Interface(), err)
		}
	}
	scanner := nilAssignmentScanner("old")
	if err := setFieldValue(reflect.ValueOf(&scanner).Elem(), nil); err != nil || string(scanner) != "scanner handled NULL" {
		t.Errorf("nilable Scanner dispatch changed: %q, %v", scanner, err)
	}
	if err := setFieldValue(reflect.ValueOf(&text).Elem(), nil); err != nil || text != "keep" {
		t.Errorf("non-nullable scalar changed: %q, %v", text, err)
	}
}
