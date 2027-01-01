package zorm_test

import (
	"database/sql"
	"os"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/lib/pq"
	_ "github.com/mattn/go-sqlite3"
)

func regressionDB(t *testing.T, driver string, statements ...string) *sql.DB {
	t.Helper()
	dsn := ":memory:"
	if driver != "sqlite3" {
		dsn = os.Getenv("ZORM_POSTGRES_DSN")
		if dsn == "" {
			t.Skip("ZORM_POSTGRES_DSN is not set")
		}
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	for _, s := range statements {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func postgresDrivers(t *testing.T, run func(*testing.T, string)) {
	t.Helper()
	for _, driver := range []string{"pgx", "postgres"} {
		t.Run(driver, func(t *testing.T) { run(t, driver) })
	}
}
