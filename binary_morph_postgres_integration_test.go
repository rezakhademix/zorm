package zorm

import (
	"context"
	"database/sql"
	"os"
	"reflect"
	"testing"
	"time"
)

func TestPostgres_BinaryCursorAndRelationRegressions(t *testing.T) {
	dsn := os.Getenv("ZORM_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("ZORM_POSTGRES_DSN is not set")
	}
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
			if _, err := db.ExecContext(ctx, `CREATE TEMP TABLE chunk_binary_rows(id INTEGER PRIMARY KEY,data BYTEA);
				INSERT INTO chunk_binary_rows VALUES(1,NULL),(2,decode('','hex')),(3,decode('','hex')),(4,decode('00','hex')),(5,decode('01','hex')),(6,NULL),(7,decode('0100','hex'));
				CREATE TEMP TABLE morph_discriminator_rows(id INTEGER PRIMARY KEY,subject_id INTEGER,kind TEXT);
				CREATE TEMP TABLE morph_discriminator_targets(id INTEGER PRIMARY KEY);
				CREATE TEMP TABLE morph_discriminator_details(id INTEGER PRIMARY KEY,target_id INTEGER);
				INSERT INTO morph_discriminator_rows VALUES(1,10,'target'),(2,10,NULL),(3,10,''),(4,10,'unknown'),(5,999,'target'),(6,0,'target'),(7,NULL,'target');
				INSERT INTO morph_discriminator_targets VALUES(0),(10);
				INSERT INTO morph_discriminator_details VALUES(100,10),(101,0);
				CREATE TEMP TABLE morph_pointer_rows(id INTEGER PRIMARY KEY,subject_id INTEGER,kind TEXT);
				INSERT INTO morph_pointer_rows SELECT id,subject_id,kind FROM morph_discriminator_rows;
				CREATE TEMP TABLE belongs_shadow_rows(id INTEGER PRIMARY KEY,root_id INTEGER,
				mapped_owner_id INTEGER,mapped_nullable_id INTEGER,default_owner_id INTEGER,
				display_owner_id INTEGER,display_nullable_id INTEGER,display_default_owner_id INTEGER);
				CREATE TEMP TABLE belongs_shadow_targets(id INTEGER PRIMARY KEY);
				CREATE TEMP TABLE belongs_shadow_roots(id INTEGER PRIMARY KEY);
				INSERT INTO belongs_shadow_rows VALUES(1,1,10,10,10,20,20,20),(2,1,0,0,0,20,20,20),(3,1,999,NULL,999,20,20,20);
				INSERT INTO belongs_shadow_targets VALUES(0),(10),(20);
				INSERT INTO belongs_shadow_roots VALUES(1)`); err != nil {
				t.Fatal(err)
			}
			for _, direction := range []string{"ASC", "DESC"} {
				for _, mode := range []string{"all", "non-null", "bounded", "transaction"} {
					t.Run("binary/"+direction+"/"+mode, func(t *testing.T) {
						checkBinaryChunk[chunkBinaryRow](t, db, direction, 1, mode)
						checkBinaryChunk[chunkBinaryPointerRow](t, db, direction, 2, mode)
						checkBinaryChunk[chunkBinaryRawRow](t, db, direction, 1, mode)
					})
				}
			}
			for _, mode := range []string{"get", "with-morph", "transaction"} {
				t.Run("discriminator/"+mode, func(t *testing.T) {
					checkMorphDiscriminator[*string](t, db, mode)
					checkMorphDiscriminator[sql.NullString](t, db, mode)
					checkMorphDiscriminator[*sql.NullString](t, db, mode)
					checkMorphDiscriminator[sql.Null[string]](t, db, mode)
					checkMorphDiscriminator[[]byte](t, db, mode)
					checkMorphDiscriminator[sql.RawBytes](t, db, mode)
					checkMorphDiscriminator[morphDiscriminatorValue](t, db, mode)
				})
			}
			scope := NewTrackingScope()
			defer scope.Close()
			t.Run("pointer-config", func(t *testing.T) {
				rows, err := New[morphPointerRow]().SetDB(db).WithTrackingScope(scope).
					With("InterfaceSubject", "ValueSubject").WithMorph("Subject", map[string][]string{"target": {"Details"}}).Get(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if len(rows) != 7 {
					t.Fatalf("got %d rows, want 7", len(rows))
				}
				for _, row := range rows {
					for _, relation := range []string{"Subject", "InterfaceSubject", "ValueSubject"} {
						value := reflect.ValueOf(row).Elem().FieldByName(relation).Interface()
						if row.ID != 1 && row.ID != 6 {
							if value != nil {
								t.Errorf("row %d matched a missing/NULL/unknown target", row.ID)
							}
							continue
						}
						target, ok := value.(*morphDiscriminatorTarget)
						if !ok || target.ID != *row.SubjectID {
							t.Fatalf("row %d %s=%v, want target %d", row.ID, relation, value, *row.SubjectID)
						}
						if relation == "Subject" && len(target.Details) != 1 {
							t.Errorf("row %d lost target's nested relation", row.ID)
						}
					}
				}
			})
			t.Run("shadowed-foreign-key", func(t *testing.T) {
				root, err := New[belongsShadowRoot]().SetDB(db).WithTrackingScope(scope).
					With("Rows.Owner", "Rows.Nullable", "Rows.DefaultOwner", "Rows.FieldOwner").First(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if len(root.Rows) != 3 {
					t.Fatalf("got %d rows, want 3", len(root.Rows))
				}
				for _, row := range root.Rows {
					if row.FieldOwner == nil || row.FieldOwner.ID != 20 {
						t.Errorf("row %d lost explicit struct-field foreign key", row.ID)
					}
					if row.ID == 1 {
						if row.Owner == nil || row.Owner.ID != 10 || row.Nullable == nil || row.Nullable.ID != 10 || row.DefaultOwner == nil || row.DefaultOwner.ID != 10 {
							t.Error("embedded foreign key selected the outer shadowing field")
						}
					} else if row.Owner != nil || row.DefaultOwner != nil || (row.ID == 3 && row.Nullable != nil) || (row.ID == 2 && (row.Nullable == nil || row.Nullable.ID != 0)) {
						t.Errorf("row %d loaded an unrelated owner or lost a present zero key", row.ID)
					}
				}
			})
		})
	}
}
