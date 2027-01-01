package zorm

import (
	"container/list"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type queryExecutor interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// queryer returns the appropriate query executor based on transaction state and resolver configuration.
// If a transaction is active (m.tx != nil), it returns the transaction executor.
// If a resolver is configured via GetGlobalResolver(), it routes based on forcePrimary/forceReplica flags.
// Otherwise, it returns the database connection executor.
// This allows the ORM to seamlessly work with both transactional and non-transactional contexts,
// as well as primary/replica setups.
func (m *Model[T]) queryer() queryExecutor {
	// Transactions always use their own connection
	if m.tx != nil {
		return m.tx
	}

	// If resolver is configured, use it for routing
	if resolver := GetGlobalResolver(); resolver != nil {
		return m.resolveDB(resolver)
	}

	// Fallback to model or global DB
	if m.db != nil {
		return m.db
	}
	return GetGlobalDB()
}

func checkedReadQueryer(q queryExecutor) (queryExecutor, error) {
	if db, ok := q.(*sql.DB); ok && db == nil {
		return nil, ErrNilDatabase
	}
	return q, nil
}

func (m *Model[T]) queryReadRows(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	handle, err := checkedReadQueryer(m.queryer())
	if err != nil {
		return nil, err
	}
	return handle.QueryContext(ctx, query, args...)
}

// resolveDB determines which database connection to use based on resolver configuration.
func (m *Model[T]) resolveDB(resolver *DBResolver) *sql.DB {
	// Row locks require the primary, regardless of replica preferences.
	if m.forcePrimary || m.lockMode != "" {
		return resolver.Primary()
	}

	// Manual override: force specific replica
	if m.forceReplica >= 0 {
		db := resolver.ReplicaAt(m.forceReplica)
		if db != nil {
			return db
		}
		// Fallback to load-balanced replica if index is invalid
	}

	// Auto-select replica (load balanced)
	// For read operations, this will be called by executor
	return resolver.Replica()
}

// queryerForWrite returns the primary database for write operations.
// This should be used by Create, Update, Delete, and other write methods.
func (m *Model[T]) queryerForWrite() queryExecutor {
	// Transactions always use their own connection
	if m.tx != nil {
		return m.tx
	}

	// If resolver is configured, always use primary for writes
	if resolver := GetGlobalResolver(); resolver != nil {
		return resolver.Primary()
	}

	// Fallback to model or global DB
	if m.db != nil {
		return m.db
	}
	return GetGlobalDB()
}

// writeDB returns the *sql.DB to open transactions and prepare statements on
// for write operations. It mirrors queryerForWrite's routing order so an
// auto-opened transaction lands on the same handle as the SQL it wraps.
func (m *Model[T]) writeDB() *sql.DB {
	if resolver := GetGlobalResolver(); resolver != nil {
		return resolver.Primary()
	}
	if m.db != nil {
		return m.db
	}
	return GetGlobalDB()
}

// validateDatabase rejects missing connections before database/sql is called.
func (m *Model[T]) validateDatabase(write bool) error {
	if m.tx != nil {
		return nil
	}
	if resolver := GetGlobalResolver(); resolver != nil {
		if resolver.Primary() != nil {
			return nil
		}
		if !write && !m.forcePrimary && m.lockMode == "" {
			for _, db := range resolver.replicas {
				if db != nil {
					return nil
				}
			}
		}
		return ErrNilDatabase
	}
	if m.db == nil && GetGlobalDB() == nil {
		return ErrNilDatabase
	}
	return nil
}

// stmtCacheKey namespaces a cached statement by the database handle it was
// prepared on. A *sql.Stmt is bound to the handle that created it, so without
// this a statement could be served to a caller on a different database — a
// SetDB target, another replica, or the primary.
func stmtCacheKey(db *sql.DB, query string) string {
	return fmt.Sprintf("%p|%s", db, query)
}

// prepareStmtWithQueryer prepares a statement using the cache.
// Callers must only invoke this when m.stmtCache != nil.
// It takes a queryer interface to allow reuse between read and write operations.
//
// Statements prepared on a *sql.DB are cached per handle. Statements prepared
// on a *sql.Tx are never cached: they die with their transaction, so caching
// them would hand a closed statement to a later caller.
func (m *Model[T]) prepareStmtWithQueryer(ctx context.Context, query string, q queryExecutor) (*sql.Stmt, func(), error) {
	switch handle := q.(type) {
	case *sql.DB:
		if handle == nil {
			return nil, nil, ErrNilDatabase
		}
		key := stmtCacheKey(handle, query)
		if stmt, release := m.stmtCache.Get(key); stmt != nil {
			return stmt, release, nil
		}

		// Not in cache — prepare and store atomically to avoid a race between
		// a concurrent Put and the subsequent Get.
		stmt, err := handle.PrepareContext(ctx, query)
		if err != nil {
			return nil, nil, err
		}

		// PutAndGet atomically stores and returns the statement with an incremented
		// ref count, preventing eviction between Put and Get.
		cachedStmt, release := m.stmtCache.PutAndGet(key, stmt)
		return cachedStmt, release, nil

	case *sql.Tx:
		stmt, err := handle.PrepareContext(ctx, query)
		if err != nil {
			return nil, nil, err
		}
		return stmt, func() { _ = stmt.Close() }, nil

	default:
		return nil, nil, fmt.Errorf("unable to prepare statement: invalid queryer type")
	}
}

// prepareStmtForWrite returns a prepared statement for write operations.
// It uses queryerForWrite to ensure the primary database is used.
func (m *Model[T]) prepareStmtForWrite(ctx context.Context, query string) (*sql.Stmt, func(), error) {
	return m.prepareStmtWithQueryer(ctx, query, m.queryerForWrite())
}

// Get executes the query and returns a slice of results.
func (m *Model[T]) Get(ctx context.Context) ([]*T, error) {
	return m.get(ctx, nil)
}

func (m *Model[T]) get(ctx context.Context, beforeFind func([]*T) error) ([]*T, error) {
	return m.getWithRowLimit(ctx, beforeFind, 0, nil)
}

func (m *Model[T]) getWithRowLimit(ctx context.Context, beforeFind func([]*T) error, rowLimit int, cursor []any) ([]*T, error) {
	if err := m.GetBuildErr(); err != nil {
		return nil, err
	}
	if len(m.relations) > 0 {
		m = m.Clone()
		m.relationKeys = make(map[any]map[string]reflect.Value)
	}
	handle, err := checkedReadQueryer(m.queryer())
	if err != nil {
		return nil, err
	}

	query, args := m.buildSelectQuery()

	var rows *sql.Rows

	// Use prepared statement if caching is enabled
	if m.stmtCache != nil {
		var stmt *sql.Stmt
		var release func()
		stmt, release, err = m.prepareStmtWithQueryer(ctx, m.effectiveDialect().rebind(query), handle)
		if err != nil {
			return nil, WrapQueryError("PREPARE", query, args, err)
		}
		defer release()

		rows, err = stmt.QueryContext(ctx, args...)
	} else {
		rows, err = handle.QueryContext(ctx, m.effectiveDialect().rebind(query), args...)
	}

	if err != nil {
		return nil, WrapQueryError("SELECT", query, args, err)
	}
	defer rows.Close()

	results, err := m.scanRowsWithLimit(rows, rowLimit, cursor)
	if err != nil {
		return nil, WrapQueryError("SCAN", query, args, err)
	}

	if beforeFind != nil && len(results) > 0 {
		if err := beforeFind(results); err != nil {
			return nil, err
		}
	}
	for _, entity := range results {
		if hook, ok := any(entity).(interface{ AfterFind(context.Context) error }); ok {
			if err := hook.AfterFind(ctx); err != nil {
				return nil, WrapQueryError("SCAN", query, args, err)
			}
		}
	}
	m.loadAccessors(results)

	if err := m.loadRelations(ctx, results); err != nil {
		return nil, err
	}

	return results, nil
}

// First executes the query and returns the first result.
// Uses Clone() to avoid mutating the original query state.
func (m *Model[T]) First(ctx context.Context) (*T, error) {
	return m.first(ctx, nil)
}

func (m *Model[T]) first(ctx context.Context, beforeFind func([]*T) error) (*T, error) {
	// Clone to avoid mutating the original model's limit
	q := m.Clone()
	q.limit = 1
	// Raw queries bypass SQL LIMIT generation, so also stop scanning after one.
	results, err := q.getWithRowLimit(ctx, beforeFind, 1, nil)
	if err != nil {
		return nil, err
	}
	if len(results) == 0 {
		return nil, ErrRecordNotFound
	}
	return results[0], nil
}

// Find finds a record by ID.
// Uses Clone() so the primary-key condition is not accumulated on the receiver,
// which lets the same model be reused for further queries.
func (m *Model[T]) Find(ctx context.Context, id any) (*T, error) {
	column := m.modelInfo.PrimaryKey
	if len(m.joins) > 0 {
		column = tableReference(m.TableName()) + "." + column
	}
	return m.lookupQuery().Where(column, id).First(ctx)
}

// lookupQuery groups the caller's scope before mandatory lookup predicates.
// Every OR branch must satisfy the requested key or attributes.
func (m *Model[T]) lookupQuery() *Model[T] {
	q := m.Clone()
	if q.buildErr == nil {
		q.buildErr = q.validateDerivedRead()
	}
	if len(q.wheres) > 0 {
		var sb strings.Builder
		writeWhereConditions(&sb, q.wheres)
		q.wheres = []string{"AND (" + sb.String() + ")"}
	}
	return q
}

// FindOrFail finds a record by ID or returns an error.
// In Go, this is identical to Find, but added for API parity.
func (m *Model[T]) FindOrFail(ctx context.Context, id any) (*T, error) {
	return m.Find(ctx, id)
}

// validateDerivedRead rejects Raw state when a terminal builds a different
// query or adds mandatory lookup predicates that raw SQL cannot incorporate.
func (m *Model[T]) validateDerivedRead() error {
	if m.rawQuery != "" {
		return fmt.Errorf("zorm: %w: derived reads cannot be combined with Raw; use Get, First, Cursor, or Exec for raw SQL", ErrInvalidModel)
	}
	return nil
}

// Pluck retrieves a single column's values from the result set.
// Column names are validated to prevent SQL injection.
// This method is safe for concurrent use - it clones the model before modification.
func (m *Model[T]) Pluck(ctx context.Context, column string) ([]any, error) {
	if err := m.GetBuildErr(); err != nil {
		return nil, err
	}
	if err := m.validateDerivedRead(); err != nil {
		return nil, err
	}
	if err := validateColumnIdentifier(column); err != nil {
		return nil, err
	}

	// Clone to avoid mutating shared state (thread-safe)
	q := m.Clone()
	q.columns = []string{column}

	handle, err := checkedReadQueryer(q.queryer())
	if err != nil {
		return nil, err
	}

	query, args := q.buildSelectQuery()

	rows, err := handle.QueryContext(ctx, m.effectiveDialect().rebind(query), args...)
	if err != nil {
		return nil, WrapQueryError("SELECT", query, args, err)
	}
	defer rows.Close()

	results := make([]any, 0, initialResultCapacity(q.limit))

	for rows.Next() {
		var val any
		if err := rows.Scan(&val); err != nil {
			return nil, WrapQueryError("SCAN", query, args, err)
		}
		results = append(results, val)
	}

	if err := rows.Err(); err != nil {
		return nil, WrapQueryError("SCAN", query, args, err)
	}

	return results, nil
}

// validateScalarAggregate keeps grouped query rejection consistent across scalar
// aggregate methods and builders, before any SQL is prepared or executed.
func validateScalarAggregate(groupBys, havings []string) error {
	if len(groupBys) > 0 || len(havings) > 0 {
		return ErrGroupedAggregateRequiresGet
	}
	return nil
}

// Count returns the number of records matching the query.
// This method is safe for concurrent use - it clones the model before modification.
// DISTINCT and DISTINCT ON are counted through a subquery.
// GroupBy and Having require selected aggregate expressions and Get instead.
func (m *Model[T]) Count(ctx context.Context) (int64, error) {
	if err := m.GetBuildErr(); err != nil {
		return 0, err
	}
	if err := m.validateDerivedRead(); err != nil {
		return 0, err
	}
	if err := validateScalarAggregate(m.groupBys, m.havings); err != nil {
		return 0, err
	}
	// Clone to avoid mutating shared state (thread-safe)
	q := m.Clone()
	q.limit, q.offset = 0, 0
	q.orderBys = nil

	tableName := q.TableName()
	var sb strings.Builder
	cteArgs := q.buildWithClause(&sb)

	// Count the distinct projection rather than the underlying table rows.
	needsSubquery := q.distinct || len(q.distinctOn) > 0

	if needsSubquery {
		sb.WriteString("SELECT COUNT(*) FROM (SELECT ")

		if len(q.distinctOn) > 0 {
			sb.WriteString("DISTINCT ON (")
			sb.WriteString(sqlColumns(q.distinctOn, sqlColumn))
			sb.WriteString(") ")
		} else if q.distinct {
			sb.WriteString("DISTINCT ")
		}

		// DISTINCT ON may reference an alias that shadows a table column.
		if len(q.columns) > 0 {
			sb.WriteString(sqlColumns(q.columns, sqlProjection))
		} else if q.distinct {
			if len(q.joins) > 0 {
				sb.WriteString(tableReference(tableName))
				sb.WriteByte('.')
			}
			sb.WriteString("*")
		} else {
			sb.WriteString("1")
		}
		sb.WriteString(" FROM ")
		sb.WriteString(tableName)
		q.buildJoinClause(&sb)
		q.buildWhereClause(&sb)

		sb.WriteString(") AS _count_subquery")
	} else {
		sb.WriteString("SELECT COUNT(*) FROM ")
		sb.WriteString(tableName)
		q.buildJoinClause(&sb)
		q.buildWhereClause(&sb)
	}

	query := sb.String()
	args := append(cteArgs, q.GetArgs()...)
	args = append(args, q.havingArgs...)

	handle, err := checkedReadQueryer(q.queryer())
	if err != nil {
		return 0, err
	}

	var count int64

	// Use prepared statement if caching is enabled
	if q.stmtCache != nil {
		var stmt *sql.Stmt
		var release func()
		stmt, release, err = q.prepareStmtWithQueryer(ctx, m.effectiveDialect().rebind(query), handle)
		if err != nil {
			return 0, WrapQueryError("PREPARE", query, args, err)
		}
		defer release()

		err = stmt.QueryRowContext(ctx, args...).Scan(&count)
	} else {
		err = handle.QueryRowContext(ctx, m.effectiveDialect().rebind(query), args...).Scan(&count)
	}

	if err == sql.ErrNoRows {
		return 0, nil
	}
	if err != nil {
		return 0, WrapQueryError("COUNT", query, args, err)
	}

	return count, nil
}

// Exists checks if any record matches the query conditions.
// It uses "SELECT 1 FROM table WHERE conditions LIMIT 1" for efficiency.
// This method is safe for concurrent use - it clones the model before modification.
func (m *Model[T]) Exists(ctx context.Context) (bool, error) {
	if err := m.GetBuildErr(); err != nil {
		return false, err
	}
	if err := m.validateDerivedRead(); err != nil {
		return false, err
	}
	if m.lockMode != "" && (len(m.groupBys) > 0 || len(m.havings) > 0) {
		return false, fmt.Errorf("zorm: %w: Exists cannot lock GROUP BY or HAVING results", ErrInvalidModel)
	}
	// Clone to avoid mutating shared state (thread-safe)
	handle, err := checkedReadQueryer(m.queryer())
	if err != nil {
		return false, err
	}

	q := m.Clone()
	q.limit = 1
	q.offset = 0
	q.orderBys = nil

	tableName := q.TableName()
	var sb strings.Builder
	cteArgs := q.buildWithClause(&sb)

	// Grouping may refer to aliases defined by the projection. Keep that
	// projection inside the existence probe instead of discarding its aliases.
	projected := len(q.columns) > 0 && (len(q.groupBys) > 0 || len(q.havings) > 0)
	if projected {
		sb.WriteString("SELECT 1 FROM (SELECT ")
		sb.WriteString(sqlColumns(q.columns, sqlProjection))
		sb.WriteString(" FROM ")
	} else if len(q.havings) > 0 && len(q.groupBys) == 0 {
		// HAVING without GROUP BY needs an aggregate SELECT expression.
		sb.WriteString("SELECT COUNT(*) FROM ")
	} else {
		sb.WriteString("SELECT 1 FROM ")
	}
	sb.WriteString(tableName)

	q.buildJoinClause(&sb)
	q.buildWhereClause(&sb)
	if len(q.groupBys) > 0 {
		sb.WriteString(" GROUP BY ")
		sb.WriteString(strings.Join(q.groupBys, ", "))
	}
	writeHavingClause(&sb, q.havings)
	if projected {
		sb.WriteString(") AS _exists_subquery")
	}
	if q.lockMode != "" {
		sb.WriteString(" FOR ")
		sb.WriteString(q.lockMode)
	}
	sb.WriteString(" LIMIT 1")

	query := sb.String()
	args := append(cteArgs, q.GetArgs()...)
	args = append(args, q.havingArgs...)

	var exists int

	// Use prepared statement if caching is enabled
	if q.stmtCache != nil {
		var stmt *sql.Stmt
		var release func()
		stmt, release, err = q.prepareStmtWithQueryer(ctx, m.effectiveDialect().rebind(query), handle)
		if err != nil {
			return false, WrapQueryError("PREPARE", query, args, err)
		}
		defer release()

		err = stmt.QueryRowContext(ctx, args...).Scan(&exists)
	} else {
		err = handle.QueryRowContext(ctx, m.effectiveDialect().rebind(query), args...).Scan(&exists)
	}

	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, WrapQueryError("EXISTS", query, args, err)
	}

	return true, nil
}

// Sum calculates the sum of a column.
// Returns 0 if no rows match or the sum is null.
// Column names are validated to prevent SQL injection.
// This method is safe for concurrent use - it clones the model before modification.
func (m *Model[T]) Sum(ctx context.Context, column string) (float64, error) {
	return m.aggregateFloat64(ctx, "SUM", column)
}

// Avg calculates the average of a column.
// Returns 0 if no rows match or the average is null.
// Column names are validated to prevent SQL injection.
// This method is safe for concurrent use - it clones the model before modification.
func (m *Model[T]) Avg(ctx context.Context, column string) (float64, error) {
	return m.aggregateFloat64(ctx, "AVG", column)
}

// Min calculates the minimum of a numeric column.
// Returns 0 if no rows match or the minimum is null.
// GroupBy and Having require selected aggregate expressions and Get instead.
func (m *Model[T]) Min(ctx context.Context, column string) (float64, error) {
	return m.aggregateFloat64(ctx, "MIN", column)
}

// Max calculates the maximum of a numeric column.
// Returns 0 if no rows match or the maximum is null.
// GroupBy and Having require selected aggregate expressions and Get instead.
func (m *Model[T]) Max(ctx context.Context, column string) (float64, error) {
	return m.aggregateFloat64(ctx, "MAX", column)
}

func (m *Model[T]) aggregateFloat64(ctx context.Context, function, column string) (float64, error) {
	if err := m.GetBuildErr(); err != nil {
		return 0, err
	}
	if err := m.validateDerivedRead(); err != nil {
		return 0, err
	}
	if err := validateScalarAggregate(m.groupBys, m.havings); err != nil {
		return 0, err
	}
	if len(m.distinctOn) > 0 {
		return 0, fmt.Errorf("zorm: %w: numeric aggregates do not support DISTINCT ON; use an explicit aggregate query with Raw and Get", ErrInvalidModel)
	}
	if err := validateColumnIdentifier(column); err != nil {
		return 0, err
	}

	// Clone to avoid mutating shared state (thread-safe)
	q := m.Clone()
	q.limit, q.offset = 0, 0
	q.orderBys = nil

	tableName := q.TableName()
	var sb strings.Builder
	cteArgs := q.buildWithClause(&sb)

	sb.WriteString("SELECT ")
	sb.WriteString(function)
	sb.WriteByte('(')
	if q.distinct {
		sb.WriteString("DISTINCT ")
	}
	sb.WriteString(sqlColumn(column))
	sb.WriteString(") FROM ")
	sb.WriteString(tableName)

	q.buildJoinClause(&sb)
	q.buildWhereClause(&sb)

	query := sb.String()
	args := append(cteArgs, q.GetArgs()...)

	handle, err := checkedReadQueryer(q.queryer())
	if err != nil {
		return 0, err
	}

	var result sql.NullFloat64

	// Use prepared statement if caching is enabled
	if q.stmtCache != nil {
		var stmt *sql.Stmt
		var release func()
		stmt, release, err = q.prepareStmtWithQueryer(ctx, m.effectiveDialect().rebind(query), handle)
		if err != nil {
			return 0, WrapQueryError("PREPARE", query, args, err)
		}
		defer release()

		err = stmt.QueryRowContext(ctx, args...).Scan(&result)
	} else {
		err = handle.QueryRowContext(ctx, m.effectiveDialect().rebind(query), args...).Scan(&result)
	}

	if err != nil {
		return 0, WrapQueryError(function, query, args, err)
	}

	if result.Valid {
		return result.Float64, nil
	}
	return 0, nil
}

// CountOver returns count of records partitioned by the specified column.
// This uses window functions: COUNT(*) OVER (PARTITION BY column).
// Returns a map of column value -> count.
// GroupBy and Having require selected aggregate expressions and Get instead.
//
// Keys are normalized with the same conversion the relation loaders use, so a
// key is always a string regardless of the type the driver scanned the column
// into (int64 for SQLite integers, []byte for binary/UUID columns on some
// drivers). Without the normalization a []byte value panics: it is not a valid
// map key.
// SQL NULL uses "\x00"; non-NULL keys already starting with a zero byte are
// prefixed with one more zero byte so no real value collides with NULL.
//
// The key type is part of the signature deliberately. An earlier version
// returned map[any]int64 while normalizing the keys to strings, which let code
// written against driver-typed keys (counts[int64(5)]) keep compiling and
// silently read zero.
//
// Column names are validated to prevent SQL injection.
// This method is safe for concurrent use - it clones the model before modification.
func (m *Model[T]) CountOver(ctx context.Context, column string) (map[string]int64, error) {
	if err := m.GetBuildErr(); err != nil {
		return nil, err
	}
	if err := m.validateDerivedRead(); err != nil {
		return nil, err
	}
	if err := validateScalarAggregate(m.groupBys, m.havings); err != nil {
		return nil, err
	}
	if err := validateColumnIdentifier(column); err != nil {
		return nil, err
	}

	// Clone to avoid mutating shared state (thread-safe, consistent with Count/Sum/Avg)
	q := m.Clone()

	var sb strings.Builder
	cteArgs := q.buildWithClause(&sb)

	// Build query: SELECT column, COUNT(*) OVER (PARTITION BY column) as count
	sb.WriteString("SELECT ")
	sb.WriteString(sqlColumn(column))
	sb.WriteString(", COUNT(*) OVER (PARTITION BY ")
	sb.WriteString(sqlColumn(column))
	sb.WriteString(") as count FROM ")
	sb.WriteString(q.TableName())

	q.buildJoinClause(&sb)

	// Add WHERE clause
	q.buildWhereClause(&sb)

	query := sb.String()
	args := append(cteArgs, q.GetArgs()...)

	handle, err := checkedReadQueryer(q.queryer())
	if err != nil {
		return nil, err
	}

	var rows *sql.Rows

	// Use prepared statement if caching is enabled
	if q.stmtCache != nil {
		var stmt *sql.Stmt
		var release func()
		stmt, release, err = q.prepareStmtWithQueryer(ctx, m.effectiveDialect().rebind(query), handle)
		if err != nil {
			return nil, WrapQueryError("PREPARE", query, args, err)
		}
		defer release()

		rows, err = stmt.QueryContext(ctx, args...)
	} else {
		rows, err = handle.QueryContext(ctx, m.effectiveDialect().rebind(query), args...)
	}

	if err != nil {
		return nil, WrapQueryError("SELECT", query, args, err)
	}
	defer rows.Close()

	result := make(map[string]int64)
	for rows.Next() {
		var colVal any
		var count int64
		if err := rows.Scan(&colVal, &count); err != nil {
			return nil, WrapQueryError("SCAN", query, args, err)
		}
		result[anyToKeyString(colVal)] = count
	}

	if err := rows.Err(); err != nil {
		return nil, WrapQueryError("SCAN", query, args, err)
	}
	return result, nil
}

// tableReference returns the alias, or the table name when no alias is set.
// Whitespace inside quoted identifiers and subqueries is part of the name.
func tableReference(table string) string {
	table = strings.TrimSpace(table)
	start, depth := 0, 0
	quoted := false
	for i, r := range table {
		switch r {
		case '"':
			quoted = !quoted
		case '(':
			if !quoted {
				depth++
			}
		case ')':
			if !quoted {
				depth--
			}
		case ' ', '\t', '\n', '\r':
			if !quoted && depth == 0 {
				start = i + 1
			}
		}
	}
	return table[start:]
}

// buildSelectQuery constructs the SQL SELECT statement from the query builder state.
// It handles SELECT with DISTINCT, DISTINCT ON (PostgreSQL), columns, WHERE, GROUP BY,
// HAVING, ORDER BY, LIMIT, and OFFSET clauses.
// Returns the complete SQL query string and its corresponding arguments.
func (m *Model[T]) buildSelectQuery() (string, []any) {
	if m.rawQuery != "" {
		return m.rawQuery, m.rawArgs
	}

	sb := GetStringBuilder()
	defer PutStringBuilder(sb)

	cteArgs := m.buildWithClause(sb)

	sb.WriteString("SELECT ")

	if len(m.distinctOn) > 0 {
		// PostgreSQL DISTINCT ON syntax
		sb.WriteString("DISTINCT ON (")
		sb.WriteString(sqlColumns(m.distinctOn, sqlColumn))
		sb.WriteString(") ")
	} else if m.distinct {
		sb.WriteString("DISTINCT ")
	}

	if len(m.columns) > 0 {
		sb.WriteString(sqlColumns(m.columns, sqlProjection))
	} else {
		if len(m.joins) > 0 {
			sb.WriteString(tableReference(m.TableName()))
			sb.WriteByte('.')
		}
		sb.WriteString("*")
	}

	sb.WriteString(" FROM ")
	sb.WriteString(m.TableName())

	m.buildJoinClause(sb)

	m.buildWhereClause(sb)

	if len(m.groupBys) > 0 {
		sb.WriteString(" GROUP BY ")
		sb.WriteString(strings.Join(m.groupBys, ", "))
	}

	writeHavingClause(sb, m.havings)

	if len(m.orderBys) > 0 {
		sb.WriteString(" ORDER BY ")
		sb.WriteString(sqlOrderBy(m.orderBys))
	}

	if m.lockMode != "" {
		sb.WriteString(" FOR ")
		sb.WriteString(m.lockMode)
	}

	if m.limit > 0 {
		sb.WriteString(" LIMIT ")
		sb.WriteString(strconv.Itoa(m.limit))
	} else if m.offset > 0 && m.effectiveDialect() == DialectSQLite {
		sb.WriteString(" LIMIT -1")
	}

	if m.offset > 0 {
		sb.WriteString(" OFFSET ")
		sb.WriteString(strconv.Itoa(m.offset))
	}

	// Pre-allocate args slice with correct capacity
	allArgs := make([]any, 0, len(cteArgs)+len(m.args)+len(m.havingArgs))
	allArgs = append(allArgs, cteArgs...)
	allArgs = append(allArgs, m.GetArgs()...)
	allArgs = append(allArgs, m.havingArgs...)

	return sb.String(), allArgs
}

// A CTE is rendered for the connection executing the enclosing statement.
func (m *Model[T]) buildSelectQueryForDialect(dialect Dialect) (string, []any) {
	q := m.Clone()
	q.dialect = dialect
	return q.buildSelectQuery()
}

// buildWithClause constructs the WITH clause for CTEs.
func (m *Model[T]) buildWithClause(sb *strings.Builder) []any {
	if len(m.ctes) == 0 {
		return nil
	}

	sb.WriteString("WITH ")
	var args []any

	for i, cte := range m.ctes {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(cte.Name)
		sb.WriteString(" AS (")

		if q, ok := cte.Query.(string); ok {
			sb.WriteString(q)
		} else if subBuilder, ok := cte.Query.(interface {
			buildSelectQueryForDialect(Dialect) (string, []any)
		}); ok {
			subQuery, subArgs := subBuilder.buildSelectQueryForDialect(m.effectiveDialect())
			sb.WriteString(subQuery)
			args = append(args, subArgs...)
		}

		sb.WriteString(")")
	}
	sb.WriteString(" ")
	return args
}

// buildJoinClause appends the accumulated JOIN clauses to the query builder.
// Emitted after the FROM clause and before WHERE.
func (m *Model[T]) buildJoinClause(sb *strings.Builder) {
	for _, j := range m.joins {
		sb.WriteByte(' ')
		sb.WriteString(j.joinType)
		sb.WriteByte(' ')
		sb.WriteString(j.table)
		if j.col1 != "" {
			sb.WriteString(" ON ")
			sb.WriteString(sqlColumn(j.col1))
			sb.WriteByte(' ')
			sb.WriteString(j.op)
			sb.WriteByte(' ')
			sb.WriteString(sqlColumn(j.col2))
		}
	}
}

// buildWhereClause appends WHERE conditions to the query builder.
func (m *Model[T]) buildWhereClause(sb *strings.Builder) {
	if len(m.wheres) > 0 {
		sb.WriteString(" WHERE ")
		writeWhereConditions(sb, m.GetWheres())
	}
}

// buildEntityWhereClause combines the caller's scope with the entity key.
// Parentheses keep every OR branch subject to the primary-key restriction.
func (m *Model[T]) buildEntityWhereClause(sb *strings.Builder, pkVal any) []any {
	sb.WriteString(" WHERE ")
	if len(m.wheres) > 0 {
		sb.WriteByte('(')
		writeWhereConditions(sb, m.GetWheres())
		sb.WriteString(") AND ")
	}
	sb.WriteString(sqlColumn(m.modelInfo.PrimaryKey))
	sb.WriteString(" = ?")
	args := make([]any, 0, len(m.args)+1)
	args = append(args, m.GetArgs()...)
	return append(args, pkVal)
}

// columnMappingCache caches column-to-field mappings per query signature.
// Keys include the Go type identity because different types can share a printed
// name or map to the same database table but have different field definitions.
// Uses sharded LRU cache to prevent unbounded memory growth.
var columnMappingCache = newColumnCache(1000) // Cache up to 1000 mappings

// columnCacheKey identifies a model type and its selected columns.
type columnCacheKey struct {
	modelType reflect.Type
	columns   string
}

// columnCache is a sharded LRU cache for column mappings.
type columnCache struct {
	shards   [64]*columnCacheShard
	capacity int
}

type columnCacheShard struct {
	mu       sync.Mutex
	items    map[columnCacheKey]*columnCacheEntry
	lruList  *list.List
	capacity int
}

type columnCacheEntry struct {
	key     columnCacheKey
	value   []*FieldInfo
	element *list.Element // Reference to list element for O(1) MoveToFront
}

func newColumnCache(capacity int) *columnCache {
	shardCapacity := capacity / 64
	if shardCapacity < 1 {
		shardCapacity = 1
	}

	c := &columnCache{capacity: capacity}
	for i := 0; i < 64; i++ {
		c.shards[i] = &columnCacheShard{
			items:    make(map[columnCacheKey]*columnCacheEntry),
			lruList:  list.New(),
			capacity: shardCapacity,
		}
	}
	return c
}

func (c *columnCache) getShard(key columnCacheKey) *columnCacheShard {
	h := fnv.New32a()
	h.Write([]byte(key.modelType.String()))
	h.Write([]byte(key.columns))
	return c.shards[h.Sum32()%64]
}

func (c *columnCache) Load(key columnCacheKey) ([]*FieldInfo, bool) {
	shard := c.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	if entry, ok := shard.items[key]; ok {
		shard.lruList.MoveToFront(entry.element) // Update LRU order
		return entry.value, true
	}
	return nil, false
}

func (c *columnCache) Store(key columnCacheKey, value []*FieldInfo) {
	shard := c.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	if _, exists := shard.items[key]; exists {
		return // Already exists
	}

	// Evict if at capacity
	if len(shard.items) >= shard.capacity {
		if back := shard.lruList.Back(); back != nil {
			entry := back.Value.(*columnCacheEntry)
			delete(shard.items, entry.key)
			shard.lruList.Remove(back)
		}
	}

	entry := &columnCacheEntry{key: key, value: value}
	entry.element = shard.lruList.PushFront(entry)
	shard.items[key] = entry
}

// mapColumns maps database columns to struct field info.
// Returns a slice where each element corresponds to the column at that index.
// Uses caching to avoid repeated lookups for the same column set.
func (m *Model[T]) mapColumns(columns []string) []*FieldInfo {
	// Use type identity rather than its printed name: different packages may
	// declare equally named types with different field layouts.
	sb := GetStringBuilder()
	for _, col := range columns {
		// Length prefixes distinguish column names containing separators.
		sb.WriteString(strconv.Itoa(len(col)))
		sb.WriteByte(':')
		sb.WriteString(col)
	}
	key := columnCacheKey{modelType: m.modelInfo.Type, columns: sb.String()}
	PutStringBuilder(sb)

	// Check cache first
	if cached, ok := columnMappingCache.Load(key); ok {
		return cached
	}

	// Build mapping
	fields := make([]*FieldInfo, len(columns))
	for i, col := range columns {
		fields[i] = m.modelInfo.Columns[col]
	}

	// Cache and return
	columnMappingCache.Store(key, fields)
	return fields
}

// fillScanDestinations creates scan destinations for sql.Rows.Scan based on pre-calculated field mapping.
// It reuses the dest slice to avoid allocations per row.
func (m *Model[T]) fillScanDestinations(fields []*FieldInfo, val reflect.Value, dest []any) {
	for i, f := range fields {
		if f != nil {
			dest[i] = val.FieldByIndex(f.Index).Addr().Interface()
		} else {
			var ignore any
			dest[i] = &ignore
		}
	}
}

func initialResultCapacity(limit int) int {
	if limit <= 0 {
		return 64
	}
	return min(limit, 1024)
}

// scanRows scans sql.Rows into a slice of *T.
// It uses pre-calculated field mapping and reused destination slice for performance.
// Automatically tracks original values for dirty checking.
// If a tracking scope is configured, entities are registered with the scope.
func (m *Model[T]) scanRows(rows *sql.Rows) ([]*T, error) {
	return m.scanRowsWithLimit(rows, 0, nil)
}

func (m *Model[T]) scanRowsWithLimit(rows *sql.Rows, rowLimit int, cursor []any) ([]*T, error) {
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}

	results := make([]*T, 0, initialResultCapacity(m.limit))

	// Prepare mapping and destination slice once
	// SQLite Chunk adds the original sort values after the model projection.
	fields := m.mapColumns(columns[:len(columns)-len(cursor)])
	byteFields := rawBytesFields(fields)
	dest := make([]any, len(columns))
	for i := range cursor {
		dest[len(fields)+i] = &cursor[i]
	}

	for rows.Next() {
		// Create new instance of T
		entity := new(T)
		val := reflect.ValueOf(entity).Elem()

		// Fill scan destinations
		m.fillScanDestinations(fields, val, dest)

		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		for _, field := range byteFields {
			detachRawBytes(val.FieldByIndex(field.Index))
		}

		m.captureRelationKeys(entity, m.modelInfo)

		// Track originals for dirty tracking (with optional scope)
		m.trackOriginals(entity)

		results = append(results, entity)
		if rowLimit > 0 && len(results) >= rowLimit {
			break
		}
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	return results, nil
}

// Cursor returns a cursor for iterating over results one by one.
// Useful for large datasets to avoid loading everything into memory.
//
// Relation loading (With, WithCallback, WithMorph) is not supported with Cursor
// because it requires all rows to be available for batch loading. Use Get() instead
// when relation loading is needed.
func (m *Model[T]) Cursor(ctx context.Context) (*Cursor[T], error) {
	if err := m.GetBuildErr(); err != nil {
		return nil, err
	}
	if len(m.relations) > 0 || len(m.relationCallbacks) > 0 || len(m.morphRelations) > 0 {
		return nil, fmt.Errorf("zorm: Cursor does not support eager relation loading (With/WithCallback/WithMorph); use Get() instead")
	}

	query, args := m.buildSelectQuery()
	rows, err := m.queryReadRows(ctx, m.effectiveDialect().rebind(query), args...)
	if err != nil {
		return nil, err
	}

	return &Cursor[T]{
		rows:  rows,
		model: m,
	}, nil
}

// Cursor provides a typed, forward-only iterator over database query results.
// It wraps sql.Rows and maps each row into the generic model type T.
type Cursor[T any] struct {
	rows       *sql.Rows
	model      *Model[T]
	columns    []string     // Cached column names
	fields     []*FieldInfo // Cached field mapping
	byteFields []*FieldInfo // RawBytes fields whose buffers must be detached
	dest       []any        // Cached scan destination slice
}

// Next prepares the next result row for reading with the Scan method.
func (c *Cursor[T]) Next() bool {
	return c.rows.Next()
}

// Err returns any error encountered during iteration. Call it after Next
// returns false to distinguish normal exhaustion from an interrupted query.
// Like sql.Rows.Err, it remains available after Close.
func (c *Cursor[T]) Err() error {
	return c.rows.Err()
}

// Scan scans the current row into a new entity.
// Automatically tracks original values for dirty checking.
// If a tracking scope is configured, entities are registered with the scope.
func (c *Cursor[T]) Scan(ctx context.Context) (*T, error) {
	// Cache columns and mapping on first call
	if c.columns == nil {
		var err error
		c.columns, err = c.rows.Columns()
		if err != nil {
			return nil, err
		}
		// Init cache
		c.fields = c.model.mapColumns(c.columns)
		c.byteFields = rawBytesFields(c.fields)
		c.dest = make([]any, len(c.columns))
	}

	entity := new(T)
	val := reflect.ValueOf(entity).Elem()

	// Use helper to fill destinations
	c.model.fillScanDestinations(c.fields, val, c.dest)

	if err := c.rows.Scan(c.dest...); err != nil {
		return nil, err
	}
	for _, field := range c.byteFields {
		detachRawBytes(val.FieldByIndex(field.Index))
	}

	// Track originals for dirty tracking (with optional scope)
	c.model.trackOriginals(entity)

	// AfterFind Hook
	if hook, ok := any(entity).(interface{ AfterFind(context.Context) error }); ok {
		if err := hook.AfterFind(ctx); err != nil {
			return nil, err
		}
	}

	// Load Accessors (using single-entity version to avoid slice allocation)
	c.model.loadAccessorsSingle(entity)

	return entity, nil
}

// Close closes the cursor.
func (c *Cursor[T]) Close() error {
	return c.rows.Close()
}

// attributeQuery keeps the same predicates for a retry and for the final
// UPDATE. A row can stop matching between the SELECT and the write.
func (m *Model[T]) attributeQuery(attributes map[string]any) (*Model[T], error) {
	// This lookup decides a write and must not use a lagging replica. The same
	// rule applies when recovering from a concurrent duplicate-key insert.
	q := m.lookupQuery().UsePrimary()
	// Sorted so the lookup emits a stable WHERE chain across calls.
	for _, k := range sortedKeys(attributes) {
		value, err := driver.DefaultParameterConverter.ConvertValue(attributes[k])
		if err != nil {
			return nil, fmt.Errorf("zorm: lookup attribute %q: %w", k, err)
		}
		if value == nil {
			q = q.WhereNull(k)
		} else {
			q = q.Where(k, value)
		}
	}

	return q, q.GetBuildErr()
}

// findByAttributes returns (nil, nil) only for an empty result.
func (m *Model[T]) findByAttributes(ctx context.Context, beforeFind func([]*T) error) (*T, error) {
	q := m.Clone()
	q.limit = 1
	results, err := q.getWithRowLimit(ctx, beforeFind, 1, nil)
	if err != nil {
		return nil, err
	}
	// Only an empty result means the requested row is absent. A hook or
	// related lookup can fail with ErrRecordNotFound after a row was found.
	if len(results) == 0 {
		return nil, nil
	}
	return results[0], nil
}

// createForLookup isolates PostgreSQL constraint failures so a duplicate-key
// retry can query the winning row without leaving the transaction aborted.
func (m *Model[T]) createForLookup(ctx context.Context, entity *T) (retry bool, err error) {
	insertFailed := false
	if m.tx == nil || m.effectiveDialect() != DialectPostgres {
		err = m.create(ctx, entity, &insertFailed)
		return insertFailed && IsDuplicateKey(err) && !errors.Is(err, ErrRollbackFailed), err
	}
	const savepoint = "zorm_lookup_create"
	if _, err = m.tx.ExecContext(ctx, "SAVEPOINT "+savepoint); err != nil {
		return false, err
	}
	state := &transactionState{
		originals:   make(map[entityRef]func(bool)),
		callerOwned: m.txState == nil || m.txState.callerOwned,
	}
	q := m.Clone()
	q.txState = state
	defer func() {
		p := recover()
		cleanupCtx := context.WithoutCancel(ctx)
		rolledBack := false
		if err != nil || p != nil {
			_, rbErr := m.tx.ExecContext(cleanupCtx, "ROLLBACK TO SAVEPOINT "+savepoint)
			rolledBack = rbErr == nil
			state.finish(false, rolledBack)
			if rbErr != nil {
				err = errors.Join(err, fmt.Errorf("%w: %v", ErrRollbackFailed, rbErr))
			}
		}
		_, releaseErr := m.tx.ExecContext(cleanupCtx, "RELEASE SAVEPOINT "+savepoint)
		if releaseErr != nil {
			err = errors.Join(err, releaseErr)
		}
		if err == nil && p == nil {
			state.mergeInto(m.txState)
			state.finish(true, false)
		} else {
			state.finish(false, false)
		}
		retry = insertFailed && rolledBack && releaseErr == nil && IsDuplicateKey(err) && !errors.Is(err, ErrRollbackFailed)
		if p != nil {
			panic(p)
		}
	}()
	err = q.create(ctx, entity, &insertFailed)
	return false, err
}

// assignmentColumns translates base-table qualifiers only for struct assignment.
// Keep qualifiers in the lookup SQL and never rewrite the caller's maps.
func (m *Model[T]) assignmentColumns(data map[string]any) (map[string]any, error) {
	var normalized map[string]any
	for key, value := range data {
		i := strings.LastIndexByte(key, '.')
		if i < 0 {
			continue
		}
		column := key[i+1:]
		if key[:i] != tableReference(m.TableName()) || m.modelInfo.Columns[column] == nil {
			return nil, fmt.Errorf("zorm: %w: cannot assign %q on %s", ErrInvalidModel, key, m.TableName())
		}
		if normalized == nil {
			normalized = maps.Clone(data)
		}
		if _, exists := normalized[column]; exists {
			return nil, fmt.Errorf("zorm: %w: duplicate assignment for %q", ErrInvalidModel, column)
		}
		delete(normalized, key)
		normalized[column] = value
	}
	if normalized != nil {
		return normalized, nil
	}
	return data, nil
}

func (m *Model[T]) newLookupEntity(attributes, values map[string]any) (*T, error) {
	attributes, err := m.assignmentColumns(attributes)
	if err != nil {
		return nil, err
	}
	data := make(map[string]any, len(attributes)+len(values))
	maps.Copy(data, attributes)
	maps.Copy(data, values)
	entity := new(T)
	return entity, fillStruct(entity, data)
}

// FirstOrCreate finds the first record matching attributes or creates it with attributes+values.
// If found, returns the existing record. If not found, creates a new record with merged attributes+values.
//
// Find-then-create is not atomic: a concurrent caller can insert the same row
// between the two statements. When the INSERT then fails on a duplicate key,
// FirstOrCreate re-runs the lookup once and returns the row the other caller
// committed. If that lookup still finds nothing — the conflict was on some
// other unique constraint, not the one the attributes select for — the
// duplicate-key error is returned unchanged.
func (m *Model[T]) FirstOrCreate(ctx context.Context, attributes map[string]any, values map[string]any) (*T, error) {
	values, err := m.assignmentColumns(values)
	if err != nil {
		return nil, err
	}
	lookup, err := m.attributeQuery(attributes)
	if err != nil {
		return nil, err
	}
	result, err := lookup.findByAttributes(ctx, nil)
	if err != nil {
		return nil, err
	}
	if result != nil {
		return result, nil
	}

	entity, err := m.newLookupEntity(attributes, values)
	if err != nil {
		return nil, err
	}

	if retry, err := m.createForLookup(ctx, entity); err != nil {
		if !retry {
			return nil, err
		}
		// Lost the race: someone inserted a matching row after our lookup.
		raced, findErr := lookup.findByAttributes(ctx, nil)
		if findErr != nil {
			return nil, findErr
		}
		if raced == nil {
			// The conflict was on a constraint the attributes do not select
			// for, so retrying would not help.
			return nil, err
		}
		return raced, nil
	}
	return entity, nil
}

// UpdateOrCreate finds a record matching attributes and updates it with values, or creates it.
// If found, updates the record with values. If not found, creates a new record with merged attributes+values.
// When a projection is set, the lookup also selects the model's primary key.
//
// Like FirstOrCreate, the find-then-create pair is not atomic. When the INSERT
// loses to a concurrent caller, UpdateOrCreate re-runs the lookup once and
// updates the row that caller committed; a duplicate-key conflict the
// attributes do not select for is returned unchanged.
func (m *Model[T]) UpdateOrCreate(ctx context.Context, attributes map[string]any, values map[string]any) (*T, error) {
	values, err := m.assignmentColumns(values)
	if err != nil {
		return nil, err
	}
	lookup, err := m.attributeQuery(attributes)
	if err != nil {
		return nil, err
	}
	if len(m.columns) > 0 {
		lookup.columns = append(lookup.columns, tableReference(m.TableName())+"."+m.modelInfo.PrimaryKey)
	}
	var key reflect.Value
	captureKey := func(results []*T) error {
		pk := m.modelInfo.Columns[m.modelInfo.PrimaryKey]
		if pk == nil {
			return fmt.Errorf("zorm: %w: primary key field %q not found", ErrInvalidModel, m.modelInfo.PrimaryKey)
		}
		field := reflect.ValueOf(results[0]).Elem().FieldByIndex(pk.Index)
		key = reflect.New(field.Type()).Elem()
		if value := snapshotValue(field.Interface()); value != nil {
			key.Set(reflect.ValueOf(value))
		}
		return nil
	}
	result, err := lookup.findByAttributes(ctx, captureKey)
	if err != nil {
		return nil, err
	}
	if result != nil {
		return lookup.applyUpdateValues(ctx, result, values, key)
	}

	entity, err := m.newLookupEntity(attributes, values)
	if err != nil {
		return nil, err
	}

	if retry, err := m.createForLookup(ctx, entity); err != nil {
		if !retry {
			return nil, err
		}
		// Lost the race: update the row the winner inserted instead.
		raced, findErr := lookup.findByAttributes(ctx, captureKey)
		if findErr != nil {
			return nil, findErr
		}
		if raced == nil {
			return nil, err
		}
		return lookup.applyUpdateValues(ctx, raced, values, key)
	}
	return entity, nil
}

// applyUpdateValues writes values onto an existing entity and persists it.
func (m *Model[T]) applyUpdateValues(ctx context.Context, entity *T, values map[string]any, key reflect.Value) (*T, error) {
	// Values may repeat the loaded primary key, but must not redirect the write
	// to a different row. Validate after conversion, before mutating the entity.
	if value, supplied := values[m.modelInfo.PrimaryKey]; supplied {
		candidate := reflect.New(key.Type()).Elem()
		if original := snapshotValue(key.Interface()); original != nil {
			candidate.Set(reflect.ValueOf(original))
		}
		if err := setFieldValue(candidate, value); err != nil {
			return nil, err
		}
		if !fastEqual(key.Interface(), candidate.Interface()) {
			return nil, fmt.Errorf("zorm: %w: UpdateOrCreate requires unchanged primary key %s", ErrInvalidModel, m.modelInfo.PrimaryKey)
		}
	}
	if err := fillStruct(entity, values); err != nil {
		return nil, err
	}
	// Only supplied columns belong to this write. A projected lookup may
	// leave other fields zero, and a full lookup may contain stale values.
	// Keep Update's hooks, timestamp handling, and caller exclusions.
	q := m.Clone()
	for _, field := range m.modelInfo.OrderedFields {
		if _, supplied := values[field.Column]; !supplied && field.Column != "updated_at" {
			q.Exclude(field.Column)
		}
	}
	if err := q.update(ctx, entity, key); err != nil {
		return nil, err
	}
	return entity, nil
}

// scanRowsDynamic scans rows into a slice of pointers to structs defined by modelInfo.
// This is used for loading relations with different model types than T.
// It dynamically creates instances based on the provided ModelInfo.
// Optimized to cache field mapping and reuse destination slices.
//
// Related baselines, hooks, and accessors are applied by finishRelatedResults
// after the rows have released their connection.
func (m *Model[T]) scanRowsDynamic(ctx context.Context, rows *sql.Rows, modelInfo *ModelInfo) ([]any, error) {
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}

	// Pre-calculate field mapping once (similar to scanRows)
	fields := make([]*FieldInfo, len(columns))
	for i, colName := range columns {
		fields[i] = modelInfo.Columns[colName]
	}
	byteFields := rawBytesFields(fields)

	// Pre-allocate results with reasonable capacity
	results := make([]any, 0, 64)

	// Reusable destination slice - content will be overwritten each row
	dest := make([]any, len(columns))

	for rows.Next() {
		// Create new instance of the struct type
		val := reflect.New(modelInfo.Type) // *User
		elem := val.Elem()                 // User

		// Fill scan destinations using cached field mapping
		for i, f := range fields {
			if f != nil {
				dest[i] = elem.FieldByIndex(f.Index).Addr().Interface()
			} else {
				var ignore any
				dest[i] = &ignore
			}
		}

		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		for _, field := range byteFields {
			detachRawBytes(elem.FieldByIndex(field.Index))
		}

		entity := val.Interface()

		results = append(results, entity)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	if err := rows.Close(); err != nil {
		return nil, err
	}

	return results, nil
}

// withAutoTx opens a transaction, runs op against a tx-bound clone of the model, and
// commits on success or rolls back on error/panic. Used by write operations when the
// entity implements a *Tx hook variant so hook DB work rolls back with the
// parent SQL, and by batches whose returned rows require atomic validation.
func (m *Model[T]) withAutoTx(ctx context.Context, op func(*Model[T]) error) error {
	db := m.writeDB()
	if db == nil {
		return ErrNilDatabase
	}
	return transaction(ctx, db, func(tx *Tx) error {
		return op(m.WithTx(tx))
	})
}

// writeOp identifies one of the three write operations that dispatch hooks.
// Used by needsAutoTx to consolidate the per-op *Tx-variant detection that
// was previously implemented as three near-identical functions.
type writeOp int

const (
	opCreate writeOp = iota + 1
	opUpdate
	opDelete
)

// needsAutoTx reports whether T implements either *Tx hook variant for op.
// A non-nil entity is used for opCreate/opUpdate (the caller already has one);
// opDelete fires on a zero-value *T because Delete is a WHERE-based batch op.
func needsAutoTx[T any](op writeOp, entity *T) bool {
	switch op {
	case opCreate:
		if _, ok := any(entity).(interface {
			BeforeCreateTx(context.Context, *Tx) error
		}); ok {
			return true
		}
		_, ok := any(entity).(interface {
			AfterCreateTx(context.Context, *Tx) error
		})
		return ok
	case opUpdate:
		if _, ok := any(entity).(interface {
			BeforeUpdateTx(context.Context, *Tx) error
		}); ok {
			return true
		}
		_, ok := any(entity).(interface {
			AfterUpdateTx(context.Context, *Tx) error
		})
		return ok
	case opDelete:
		if _, ok := any(entity).(interface {
			BeforeDeleteTx(context.Context, *Tx) error
		}); ok {
			return true
		}
		_, ok := any(entity).(interface {
			AfterDeleteTx(context.Context, *Tx) error
		})
		return ok
	}
	return false
}

// callBeforeCreate dispatches BeforeCreateTx if implemented, else BeforeCreate.
// Never both.
func (m *Model[T]) callBeforeCreate(ctx context.Context, entity *T) error {
	if hook, ok := any(entity).(interface {
		BeforeCreateTx(context.Context, *Tx) error
	}); ok {
		return hook.BeforeCreateTx(ctx, &Tx{Tx: m.tx, db: m.db, ctx: ctx, state: m.txState})
	}
	if hook, ok := any(entity).(interface {
		BeforeCreate(context.Context) error
	}); ok {
		return hook.BeforeCreate(ctx)
	}
	return nil
}

// callAfterCreate dispatches AfterCreateTx if implemented, else AfterCreate.
func (m *Model[T]) callAfterCreate(ctx context.Context, entity *T) error {
	if hook, ok := any(entity).(interface {
		AfterCreateTx(context.Context, *Tx) error
	}); ok {
		return hook.AfterCreateTx(ctx, &Tx{Tx: m.tx, db: m.db, ctx: ctx, state: m.txState})
	}
	if hook, ok := any(entity).(interface {
		AfterCreate(context.Context) error
	}); ok {
		return hook.AfterCreate(ctx)
	}
	return nil
}

// callBeforeUpdate dispatches BeforeUpdateTx if implemented, else BeforeUpdate.
func (m *Model[T]) callBeforeUpdate(ctx context.Context, entity *T) error {
	if hook, ok := any(entity).(interface {
		BeforeUpdateTx(context.Context, *Tx) error
	}); ok {
		return hook.BeforeUpdateTx(ctx, &Tx{Tx: m.tx, db: m.db, ctx: ctx, state: m.txState})
	}
	if hook, ok := any(entity).(interface {
		BeforeUpdate(context.Context) error
	}); ok {
		return hook.BeforeUpdate(ctx)
	}
	return nil
}

// callAfterUpdate dispatches AfterUpdateTx if implemented, else AfterUpdate.
func (m *Model[T]) callAfterUpdate(ctx context.Context, entity *T) error {
	if hook, ok := any(entity).(interface {
		AfterUpdateTx(context.Context, *Tx) error
	}); ok {
		return hook.AfterUpdateTx(ctx, &Tx{Tx: m.tx, db: m.db, ctx: ctx, state: m.txState})
	}
	if hook, ok := any(entity).(interface {
		AfterUpdate(context.Context) error
	}); ok {
		return hook.AfterUpdate(ctx)
	}
	return nil
}

// callBeforeDelete dispatches BeforeDeleteTx if implemented, else BeforeDelete.
// Delete hooks fire on a zero-value *T because Delete is a WHERE-based batch op.
func (m *Model[T]) callBeforeDelete(ctx context.Context, entity *T) error {
	if hook, ok := any(entity).(interface {
		BeforeDeleteTx(context.Context, *Tx) error
	}); ok {
		return hook.BeforeDeleteTx(ctx, &Tx{Tx: m.tx, db: m.db, ctx: ctx, state: m.txState})
	}
	if hook, ok := any(entity).(interface {
		BeforeDelete(context.Context) error
	}); ok {
		return hook.BeforeDelete(ctx)
	}
	return nil
}

// callAfterDelete dispatches AfterDeleteTx if implemented, else AfterDelete.
func (m *Model[T]) callAfterDelete(ctx context.Context, entity *T) error {
	if hook, ok := any(entity).(interface {
		AfterDeleteTx(context.Context, *Tx) error
	}); ok {
		return hook.AfterDeleteTx(ctx, &Tx{Tx: m.tx, db: m.db, ctx: ctx, state: m.txState})
	}
	if hook, ok := any(entity).(interface {
		AfterDelete(context.Context) error
	}); ok {
		return hook.AfterDelete(ctx)
	}
	return nil
}

// autoSetCreatedAt populates the created_at field with time.Now() when the
// model declares such a column and the entity's current value is the zero
// time. Pre-set values are preserved so callers importing historical rows
// or seeding fixtures retain control.
func (m *Model[T]) autoSetCreatedAt(entity *T) {
	fieldInfo, ok := m.modelInfo.Columns["created_at"]
	if !ok {
		return
	}
	fieldVal := reflect.ValueOf(entity).Elem().FieldByIndex(fieldInfo.Index)
	if fieldVal.CanSet() && fieldVal.IsZero() {
		_ = setFieldValue(fieldVal, time.Now())
	}
}

// createdAtColumn is the column the insert paths auto-populate and the update
// paths refuse to zero out.
const createdAtColumn = "created_at"

// isZeroCreatedAt reports whether v is the zero value for its type (nil, the
// zero time.Time, "", 0, …). Update paths drop created_at from the statement
// when this holds: an unset field on a partially built entity must not erase
// the stored creation timestamp. Insert paths fill such a value in instead
// (see autoSetCreatedAt); an explicit non-zero value is always written.
func isZeroCreatedAt(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	return rv.IsValid() && rv.IsZero()
}

// Create inserts a new record.
//
// Hook Behavior: If the entity implements BeforeCreate(context.Context) error,
// it will be called before the INSERT. If BeforeCreate succeeds but INSERT fails,
// any side effects from BeforeCreate are NOT rolled back automatically.
//
// For atomic side effects across hooks and the INSERT, implement the *Tx variants
// (BeforeCreateTx / AfterCreateTx). When either is implemented and Create is called
// outside a transaction, Create auto-opens one so the hook's DB work via the passed
// *Tx rolls back with the INSERT on error.
//
// Manual alternative: wrap the call in Transaction:
//
//	err := zorm.Transaction(ctx, func(tx *zorm.Tx) error {
//	    return model.WithTx(tx).Create(ctx, entity)
//	})
func (m *Model[T]) Create(ctx context.Context, entity *T) error {
	return m.create(ctx, entity, nil)
}

// insertFailed distinguishes a failed INSERT from a hook error for lookup retries.
func (m *Model[T]) create(ctx context.Context, entity *T, insertFailed *bool) error {
	// A rejected builder input must not reach the database: the offending
	// clause is dropped from the statement, so an unguarded write runs against
	// a wider set of rows than the caller asked for.
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	// Validate input
	if entity == nil {
		return ErrNilPointer
	}

	if err := m.validateDatabase(true); err != nil {
		return err
	}

	// Auto-tx: if the entity uses a *Tx hook variant and we're not already in a
	// transaction, open one so hook DB work rolls back atomically with the INSERT.
	if m.tx == nil && needsAutoTx(opCreate, entity) {
		return m.withAutoTx(ctx, func(txm *Model[T]) error {
			return txm.create(ctx, entity, insertFailed)
		})
	}
	m.rememberOriginals(entity)

	// Auto-set created_at if it exists and the caller left it zero.
	// Pre-set values are preserved so backfills / fixture imports keep control.
	m.autoSetCreatedAt(entity)

	// 1. BeforeCreate Hook (prefers BeforeCreateTx when implemented).
	// If this succeeds but INSERT fails and the plain BeforeCreate is used,
	// hook side effects are not rolled back. Use the *Tx variants for atomicity.
	if err := m.callBeforeCreate(ctx, entity); err != nil {
		return err
	}

	// 2. Build Insert Query
	numFields := len(m.modelInfo.Fields)
	columns := make([]string, 0, numFields)
	values := make([]any, 0, numFields)

	val := reflect.ValueOf(entity).Elem()

	for _, field := range m.modelInfo.OrderedFields {
		fVal := val.FieldByIndex(field.Index)
		// Skip auto-increment primary key if zero
		if field.IsPrimary && field.IsAuto {
			if fVal.IsZero() {
				continue
			}
		}

		columns = append(columns, field.Column)
		values = append(values, fieldDatabaseValue(fVal))
	}

	query := buildBulkInsertSQL(m.TableName(), m.modelInfo.PrimaryKey, columns, 1, m.effectiveDialect())

	// 3. Execute and scan ID directly into the primary key field
	pkField, ok := m.modelInfo.Columns[m.modelInfo.PrimaryKey]
	if !ok {
		return fmt.Errorf("primary key field %s not found in model", m.modelInfo.PrimaryKey)
	}

	fVal := val.FieldByIndex(pkField.Index)
	// Parsed fields are exported, and the caller supplies an addressable *T.

	bound := m.effectiveDialect().rebind(query)
	var stmt *sql.Stmt
	if m.stmtCache != nil {
		var release func()
		var err error
		stmt, release, err = m.prepareStmtForWrite(ctx, bound)
		if err != nil {
			return WrapQueryError("PREPARE", query, values, err)
		}
		defer release()
	}

	// A RETURNING conversion can fail after the database executed the
	// INSERT. Commit only after Scan succeeds, keeping plain hooks outside.
	insert := func(tx *sql.Tx) error {
		var row *sql.Row
		if stmt == nil {
			row = tx.QueryRowContext(ctx, bound, values...)
		} else {
			prepared := stmt
			if m.tx == nil {
				prepared = tx.StmtContext(ctx, stmt)
			}
			row = prepared.QueryRowContext(ctx, values...)
		}
		if err := row.Scan(fVal.Addr().Interface()); err != nil {
			if insertFailed != nil {
				*insertFailed = true
			}
			return WrapQueryError("INSERT", query, values, err)
		}
		return nil
	}
	if m.tx != nil {
		if err := insert(m.tx); err != nil {
			return err
		}
	} else if err := transaction(ctx, m.writeDB(), func(tx *Tx) error {
		return insert(tx.Tx)
	}); err != nil {
		return err
	}

	// Track the newly created entity so it can be used with dirty tracking
	m.trackOriginals(entity)

	// AfterCreate Hook (prefers AfterCreateTx when implemented).
	if err := m.callAfterCreate(ctx, entity); err != nil {
		return err
	}

	return nil
}

// validateWriteScope rejects constraints the write builders cannot render.
// Dropping a join or raw query would widen the write beyond the caller's scope.
func (m *Model[T]) validateWriteScope() error {
	if m.rawQuery != "" {
		return fmt.Errorf("zorm: %w: writes cannot be combined with Raw; use Exec to execute raw SQL", ErrInvalidModel)
	}
	if len(m.joins) > 0 {
		return fmt.Errorf("zorm: %w: writes cannot be combined with JOIN; use Exec to execute joined SQL", ErrInvalidModel)
	}
	if m.limit > 0 || m.offset > 0 {
		return fmt.Errorf("zorm: %w: writes cannot be combined with LIMIT or OFFSET; use Exec to execute bounded SQL", ErrInvalidModel)
	}
	if len(m.groupBys) > 0 || len(m.havings) > 0 {
		return fmt.Errorf("zorm: %w: writes cannot be combined with GROUP BY or HAVING; use Exec to execute grouped SQL", ErrInvalidModel)
	}
	return nil
}

// Update updates a single record based on its primary key.
// The entity must not be nil and must have a valid primary key value.
//
// Hook Behavior:
//   - BeforeUpdate: Called before UPDATE. If it succeeds but UPDATE fails,
//     side effects are NOT rolled back.
//   - AfterUpdate: Called after successful UPDATE. If it fails, the UPDATE
//     is already committed and will NOT be rolled back.
//
// For atomic operations with hooks that have side effects, wrap in a transaction:
//
//	err := zorm.Transaction(ctx, func(tx *zorm.Tx) error {
//	    return model.WithTx(tx).Update(ctx, entity)
//	})
func (m *Model[T]) Update(ctx context.Context, entity *T) error {
	return m.update(ctx, entity, reflect.Value{})
}

// key is set by UpdateOrCreate to preserve the looked-up identity across hooks.
func (m *Model[T]) update(ctx context.Context, entity *T, key reflect.Value) error {
	// A rejected builder input must not reach the database: the offending
	// clause is dropped from the statement, so an unguarded write runs against
	// a wider set of rows than the caller asked for.
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	if err := m.validateWriteScope(); err != nil {
		return err
	}
	// Validate input
	if entity == nil {
		return ErrNilPointer
	}

	// Auto-tx: see Create for rationale.
	if m.tx == nil && needsAutoTx(opUpdate, entity) {
		return m.withAutoTx(ctx, func(txm *Model[T]) error {
			return txm.update(ctx, entity, key)
		})
	}
	m.rememberOriginals(entity)

	// Auto-update updated_at if it exists
	if fieldInfo, ok := m.modelInfo.Columns["updated_at"]; ok {
		val := reflect.ValueOf(entity).Elem()
		fieldVal := val.FieldByIndex(fieldInfo.Index)
		if fieldVal.CanSet() {
			// Use setFieldValue to handle type conversion safely
			_ = setFieldValue(fieldVal, time.Now())
		}
	}

	if err := m.validateDatabase(true); err != nil {
		return err
	}

	// BeforeUpdate Hook (prefers BeforeUpdateTx when implemented).
	if err := m.callBeforeUpdate(ctx, entity); err != nil {
		return err
	}

	// Build Update Query
	numFields := len(m.modelInfo.Fields)
	sets := make([]string, 0, numFields)
	values := make([]any, 0, numFields+1) // +1 for PK value
	writtenColumns := make([]string, 0, numFields)

	val := reflect.ValueOf(entity).Elem()

	for _, field := range m.modelInfo.OrderedFields {
		if field.IsPrimary {
			continue
		}

		// Skip excluded columns
		if m.excludedColumns != nil && m.excludedColumns[field.Column] {
			continue
		}

		fieldVal := val.FieldByIndex(field.Index)

		// A zero created_at means the caller never populated it — typically a
		// partially built entity carrying only the PK and the fields being
		// changed. Writing it would erase the stored creation timestamp.
		if field.Column == createdAtColumn && fieldVal.IsZero() {
			continue
		}

		sets = append(sets, sqlColumn(field.Column)+" = ?")
		values = append(values, fieldDatabaseValue(fieldVal))
		writtenColumns = append(writtenColumns, field.Column)
	}

	// Everything dropped out (a model whose only writable column is
	// created_at): emit nothing rather than invalid SQL, but still fire
	// AfterUpdate so audit hooks observe the call, matching Save's no-op path.
	if len(sets) == 0 {
		return m.callAfterUpdate(ctx, entity)
	}

	var sb strings.Builder
	cteArgs := m.buildWithClause(&sb)

	sb.WriteString("UPDATE ")
	sb.WriteString(m.TableName())
	sb.WriteString(" SET ")
	sb.WriteString(strings.Join(sets, ", "))

	// Scope the write to the entity and the caller's conditions.

	if !key.IsValid() {
		pkField, ok := m.modelInfo.Columns[m.modelInfo.PrimaryKey]
		if !ok {
			return fmt.Errorf("primary key field %q not found in model %s", m.modelInfo.PrimaryKey, m.modelInfo.TableName)
		}
		key = val.FieldByIndex(pkField.Index)
	}
	values = append(values, m.buildEntityWhereClause(&sb, fieldDatabaseValue(key))...)

	query := sb.String()

	// args: CTE args + SET values + WHERE values
	allArgs := append(cteArgs, values...)

	var result sql.Result
	var err error
	// Use prepared statement if caching is enabled
	if m.stmtCache != nil {
		var stmt *sql.Stmt
		var release func()
		stmt, release, err = m.prepareStmtForWrite(ctx, m.effectiveDialect().rebind(query))
		if err != nil {
			return WrapQueryError("PREPARE", query, allArgs, err)
		}
		defer release()

		result, err = stmt.ExecContext(ctx, allArgs...)
	} else {
		result, err = m.queryerForWrite().ExecContext(ctx, m.effectiveDialect().rebind(query), allArgs...)
	}

	if err != nil {
		return WrapQueryError("UPDATE", query, allArgs, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return WrapQueryError("UPDATE", query, allArgs, err)
	}
	if affected == 0 {
		return ErrRecordNotFound
	}

	// Excluded and skipped columns retain their previous baseline.
	m.syncOriginalColumns(entity, writtenColumns)

	// AfterUpdate Hook (prefers AfterUpdateTx when implemented).
	if err := m.callAfterUpdate(ctx, entity); err != nil {
		return err
	}

	return nil
}

// UpdateColumns updates only the specified columns of the entity.
// This is useful when you want explicit control over which columns are updated.
// Only written columns are marked clean; excluded changes remain pending.
// A partial write on an untracked entity does not establish a baseline for Save.
//
// Example:
//
//	user.Name = "New Name"
//	user.Email = "new@email.com"
//	err := model.UpdateColumns(ctx, user, "name", "email")  // Only updates name and email
func (m *Model[T]) UpdateColumns(ctx context.Context, entity *T, columns ...string) error {
	// A rejected builder input must not reach the database: the offending
	// clause is dropped from the statement, so an unguarded write runs against
	// a wider set of rows than the caller asked for.
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	if err := m.validateWriteScope(); err != nil {
		return err
	}
	if entity == nil {
		return ErrNilPointer
	}

	if len(columns) == 0 {
		return nil // Nothing to update
	}

	for _, column := range columns {
		if _, ok := m.modelInfo.Columns[column]; !ok {
			return fmt.Errorf("zorm: %w: %q", ErrColumnNotFound, column)
		}
	}
	pkField, ok := m.modelInfo.Columns[m.modelInfo.PrimaryKey]
	if !ok {
		return fmt.Errorf("zorm: %w: primary key field %q not found in model %s", ErrInvalidModel, m.modelInfo.PrimaryKey, m.modelInfo.TableName)
	}

	// Auto-tx: see Create for rationale.
	if m.tx == nil && needsAutoTx(opUpdate, entity) {
		return m.withAutoTx(ctx, func(txm *Model[T]) error {
			return txm.UpdateColumns(ctx, entity, columns...)
		})
	}
	m.rememberOriginals(entity)

	// Auto-update updated_at if it exists and not explicitly specified
	hasUpdatedAt := false
	for _, col := range columns {
		if col == "updated_at" {
			hasUpdatedAt = true
			break
		}
	}

	if !hasUpdatedAt {
		if fieldInfo, ok := m.modelInfo.Columns["updated_at"]; ok {
			val := reflect.ValueOf(entity).Elem()
			fieldVal := val.FieldByIndex(fieldInfo.Index)
			if fieldVal.CanSet() {
				_ = setFieldValue(fieldVal, time.Now())
				// The variadic slice may share spare capacity with the caller.
				columns = append(columns[:len(columns):len(columns)], "updated_at")
			}
		}
	}

	if err := m.validateDatabase(true); err != nil {
		return err
	}

	// BeforeUpdate Hook (prefers BeforeUpdateTx when implemented).
	if err := m.callBeforeUpdate(ctx, entity); err != nil {
		return err
	}

	// Build UPDATE with specified columns
	var sets []string
	var values []any
	var writtenColumns []string

	val := reflect.ValueOf(entity).Elem()

	for _, column := range columns {
		field, ok := m.modelInfo.Columns[column]
		if !ok || field.IsPrimary || m.excludedColumns[column] {
			continue
		}

		fieldVal := val.FieldByIndex(field.Index)

		// Naming created_at is explicit, but a zero value still is not: see
		// the same guard in Update.
		if column == createdAtColumn && fieldVal.IsZero() {
			continue
		}

		sets = append(sets, sqlColumn(column)+" = ?")
		values = append(values, fieldDatabaseValue(fieldVal))
		writtenColumns = append(writtenColumns, column)
	}

	if len(sets) == 0 {
		return m.callAfterUpdate(ctx, entity)
	}

	// Build query
	var sb strings.Builder
	cteArgs := m.buildWithClause(&sb)

	sb.WriteString("UPDATE ")
	sb.WriteString(m.TableName())
	sb.WriteString(" SET ")
	sb.WriteString(strings.Join(sets, ", "))

	// Scope the write to the entity and the caller's conditions.
	values = append(values, m.buildEntityWhereClause(&sb, fieldDatabaseValue(val.FieldByIndex(pkField.Index)))...)

	query := sb.String()
	allArgs := append(cteArgs, values...)

	// Execute
	var result sql.Result
	var err error
	if m.stmtCache != nil {
		var stmt *sql.Stmt
		var release func()
		stmt, release, err = m.prepareStmtForWrite(ctx, m.effectiveDialect().rebind(query))
		if err != nil {
			return WrapQueryError("PREPARE", query, allArgs, err)
		}
		defer release()

		result, err = stmt.ExecContext(ctx, allArgs...)
	} else {
		result, err = m.queryerForWrite().ExecContext(ctx, m.effectiveDialect().rebind(query), allArgs...)
	}

	if err != nil {
		return WrapQueryError("UPDATE", query, allArgs, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return WrapQueryError("UPDATE", query, allArgs, err)
	}
	if affected == 0 {
		return ErrRecordNotFound
	}

	// Only columns that reached SET are now clean.
	m.syncOriginalColumns(entity, writtenColumns)

	// AfterUpdate Hook (prefers AfterUpdateTx when implemented).
	if err := m.callAfterUpdate(ctx, entity); err != nil {
		return err
	}

	return nil
}

// Save persists in-memory changes to entity using a dirty-aware UPDATE.
//
// Unlike Update, which writes every non-primary column, Save inspects the
// dirty-tracking baseline and emits an UPDATE containing only columns whose
// current value differs from the loaded one.
//
// When the model declares a `version` field (struct tag includes `version`),
// Save performs optimistic concurrency control: it appends `AND <col> = ?`
// with the loaded version to WHERE and `<col> = <col> + 1` to SET. If the
// UPDATE matches zero rows, Save probes the table to distinguish two cases:
//
//   - the row still exists: a concurrent writer bumped the version,
//     Save returns ErrOptimisticLock (test with IsOptimisticLock);
//   - the row no longer exists: another tx deleted it,
//     Save returns ErrRecordNotFound (test with IsNotFound).
//
// On success, the in-memory version field is incremented. To prevent silent
// wraparound, Save returns ErrVersionOverflow when the loaded version is at
// the maximum value of its field type.
//
// Save requires:
//   - a non-zero, unchanged primary key on entity (use Create for inserts);
//   - a dirty-tracking baseline, established by loading the entity via
//     Find / First / Get. A manually-constructed entity is rejected with
//     ErrSaveUntracked to prevent silent full-column rewrites that would
//     overwrite columns with zero values. Use Update for full writes.
//
// Hooks: Save fires BeforeUpdate / AfterUpdate (and their *Tx variants) in
// the same positions as Update — including when the entity is clean and no
// SQL is issued. Audit-logging hooks therefore see every Save() call.
func (m *Model[T]) Save(ctx context.Context, entity *T) error {
	// A rejected builder input must not reach the database: the offending
	// clause is dropped from the statement, so an unguarded write runs against
	// a wider set of rows than the caller asked for.
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	if err := m.validateWriteScope(); err != nil {
		return err
	}
	if entity == nil {
		return ErrNilPointer
	}

	// Auto-tx: see Create for rationale.
	if m.tx == nil && needsAutoTx(opUpdate, entity) {
		return m.withAutoTx(ctx, func(txm *Model[T]) error {
			return txm.Save(ctx, entity)
		})
	}
	m.rememberOriginals(entity)

	val := reflect.ValueOf(entity).Elem()

	pkField, ok := m.modelInfo.Columns[m.modelInfo.PrimaryKey]
	if !ok {
		return fmt.Errorf("primary key field %q not found in model %s", m.modelInfo.PrimaryKey, m.modelInfo.TableName)
	}
	pkVal := val.FieldByIndex(pkField.Index).Interface()
	if isZeroPK(pkVal) {
		return fmt.Errorf("zorm: Save requires non-zero primary key on %s; use Create for inserts", m.modelInfo.TableName)
	}

	// Reject untracked entities: without a baseline, getDirty would treat every
	// non-PK field as dirty and silently rewrite the whole row (overwriting
	// columns that the caller never intended to touch). Callers must load via
	// Find / First / Get, or fall back to Update for full-column writes.
	originals, tracked := globalTracker.Load().LoadForTransaction(getEntityKey(entity), entity, m.tx)
	if !tracked {
		return ErrSaveUntracked
	}

	if err := m.validateDatabase(true); err != nil {
		return err
	}

	// BeforeUpdate Hook (prefers BeforeUpdateTx when implemented). Fires
	// regardless of dirty state so observability captures every Save() call,
	// matching Update's behavior. Hook may mutate fields; dirty is computed
	// after to observe any such mutations.
	if err := m.callBeforeUpdate(ctx, entity); err != nil {
		return err
	}

	// The baseline belongs to the loaded row. Check identity after the hook,
	// since BeforeUpdate may have changed the primary key.
	pkVal = val.FieldByIndex(pkField.Index).Interface()
	if !fastEqual(originals[pkField.Column], pkVal) {
		return fmt.Errorf("zorm: %w: Save requires unchanged primary key %s", ErrInvalidModel, pkField.Column)
	}

	var loadedVersion int64
	var hasVersion bool
	var versionKind reflect.Kind
	if field := m.modelInfo.VersionField; field != nil {
		current := val.FieldByIndex(field.Index)
		original := originals[field.Column]
		if !fastEqual(original, current.Interface()) {
			return fmt.Errorf("zorm: %w: version field %s was modified; reload the entity before saving", ErrOptimisticLock, field.Column)
		}
		hasVersion = true
		versionKind = current.Kind()
		loadedVersion = toInt64Version(reflect.ValueOf(original))
	}

	// Compute dirty set AFTER BeforeUpdate so hook mutations are observed,
	// and BEFORE auto-touching updated_at so a true no-op stays a no-op.
	dirty := getDirtyFromOriginals(entity, m.modelInfo, originals)

	// A created_at zeroed in memory must not erase the stored timestamp (see
	// the same guard in Update). Dropped before the updated_at touch below so
	// a change that consists only of that zeroing stays a full no-op.
	if v, ok := dirty[createdAtColumn]; ok && isZeroCreatedAt(v) {
		delete(dirty, createdAtColumn)
	}

	// Preserve explicit timestamp changes even when that column is excluded.
	_, updatedAtDirty := dirty["updated_at"]

	// Drop excluded columns and the version column (it is managed separately).
	for col := range dirty {
		if m.excludedColumns != nil && m.excludedColumns[col] {
			delete(dirty, col)
		}
	}
	if m.modelInfo.VersionField != nil {
		delete(dirty, m.modelInfo.VersionField.Column)
	}

	// If anything changed, auto-touch updated_at (matching Update's behavior).
	if len(dirty) > 0 {
		if fieldInfo, ok := m.modelInfo.Columns["updated_at"]; ok {
			if !updatedAtDirty {
				fieldVal := val.FieldByIndex(fieldInfo.Index)
				if fieldVal.CanSet() {
					_ = setFieldValue(fieldVal, time.Now())
					if !m.excludedColumns["updated_at"] {
						dirty["updated_at"] = fieldVal.Interface()
					}
				}
			}
		}
	}

	// No data changes => no-op. Still fire AfterUpdate so audit hooks see the
	// Save() call. Mirrors Hibernate semantics for clean entities except that
	// hooks fire (ZORM's observability contract).
	if len(dirty) == 0 {
		return m.callAfterUpdate(ctx, entity)
	}

	// Sort columns for stable SQL output (helps tests and Print()).
	cols := make([]string, 0, len(dirty))
	for col := range dirty {
		cols = append(cols, col)
	}
	sort.Strings(cols)

	sets := make([]string, 0, len(cols)+1) // +1 for optional `version = version + 1`
	values := make([]any, 0, len(cols)+2)  // +1 for PK, +1 for optional version WHERE arg

	for _, col := range cols {
		sets = append(sets, sqlColumn(col)+" = ?")
		values = append(values, fieldDatabaseValue(val.FieldByIndex(m.modelInfo.Columns[col].Index)))
	}

	if hasVersion {
		vf := m.modelInfo.VersionField
		// Refuse to wrap around silently. The next increment would either
		// overflow int64 or wrap a smaller integer type back to a negative
		// value, breaking the optimistic-lock invariant.
		if loadedVersion >= maxVersionForKind(versionKind) {
			return fmt.Errorf("zorm: %w on %s.%s (loaded=%d)", ErrVersionOverflow, m.modelInfo.TableName, vf.Column, loadedVersion)
		}
		sets = append(sets, sqlColumn(vf.Column)+" = "+sqlColumn(vf.Column)+" + 1")
	}

	var sb strings.Builder
	cteArgs := m.buildWithClause(&sb)
	sb.WriteString("UPDATE ")
	sb.WriteString(m.TableName())
	sb.WriteString(" SET ")
	sb.WriteString(strings.Join(sets, ", "))
	values = append(values, m.buildEntityWhereClause(&sb, fieldDatabaseValue(val.FieldByIndex(pkField.Index)))...)

	if hasVersion {
		sb.WriteString(" AND ")
		sb.WriteString(sqlColumn(m.modelInfo.VersionField.Column))
		sb.WriteString(" = ?")
		values = append(values, loadedVersion)
	}

	query := sb.String()
	allArgs := append(cteArgs, values...)

	var result sql.Result
	var err error
	if m.stmtCache != nil {
		var stmt *sql.Stmt
		var release func()
		stmt, release, err = m.prepareStmtForWrite(ctx, m.effectiveDialect().rebind(query))
		if err != nil {
			return WrapQueryError("PREPARE", query, allArgs, err)
		}
		defer release()
		result, err = stmt.ExecContext(ctx, allArgs...)
	} else {
		result, err = m.queryerForWrite().ExecContext(ctx, m.effectiveDialect().rebind(query), allArgs...)
	}

	if err != nil {
		return WrapQueryError("UPDATE", query, allArgs, err)
	}

	affected, raErr := result.RowsAffected()
	if raErr != nil {
		// Driver could not report the row count; we cannot safely tell success
		// from a version conflict, so refuse to mutate the in-memory baseline.
		return WrapQueryError("UPDATE", query, allArgs, raErr)
	}
	if affected == 0 {
		if hasVersion {
			// Distinguish "row deleted by another tx" from "version stale" so
			// callers can pick merge-vs-abort instead of retrying forever.
			exists, existErr := m.rowExists(ctx, fieldDatabaseValue(val.FieldByIndex(pkField.Index)))
			if existErr != nil {
				return WrapQueryError("UPDATE", query, allArgs, existErr)
			}
			if !exists {
				return ErrRecordNotFound
			}
			return ErrOptimisticLock
		}
		return ErrRecordNotFound
	}

	// Bump in-memory version to mirror the new row state.
	if hasVersion {
		vVal := val.FieldByIndex(m.modelInfo.VersionField.Index)
		setInt64Version(vVal, loadedVersion+1)
	}

	// Keep excluded changes pending, and include the managed version increment.
	if hasVersion {
		cols = append(cols, m.modelInfo.VersionField.Column)
	}
	syncOriginalColumnsFromOriginals(entity, m.modelInfo, cols, originals)
	m.bindOriginals(entity)

	// AfterUpdate Hook (prefers AfterUpdateTx when implemented).
	if err := m.callAfterUpdate(ctx, entity); err != nil {
		return err
	}

	return nil
}

// rowExists probes whether a row with the given primary key still exists in
// the model's table. Used by Save to distinguish ErrRecordNotFound from
// ErrOptimisticLock when an optimistic-lock UPDATE matches zero rows.
func (m *Model[T]) rowExists(ctx context.Context, pkVal any) (bool, error) {
	var sb strings.Builder
	cteArgs := m.buildWithClause(&sb)
	sb.WriteString("SELECT 1 FROM ")
	sb.WriteString(m.TableName())
	args := append(cteArgs, m.buildEntityWhereClause(&sb, pkVal)...)
	sb.WriteString(" LIMIT 1")
	row := m.queryerForWrite().QueryRowContext(ctx, m.effectiveDialect().rebind(sb.String()), args...)
	var one int
	switch err := row.Scan(&one); err {
	case nil:
		return true, nil
	case sql.ErrNoRows:
		return false, nil
	default:
		return false, err
	}
}

// isZeroPK reports whether the primary-key value is the zero value of its
// type. Numeric zero, empty string, and nil pointer/interface all count as
// "not yet inserted".
func isZeroPK(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	return rv.IsZero()
}

// isVersionableKind / maxVersionForKind / toInt64Version / setInt64Version
// live in schema.go alongside one versionKindTable so adding a new integer
// kind requires editing one place rather than four parallel switches.

// Delete deletes records matching the current query conditions.
// At least one WHERE condition is required to prevent accidental full-table deletes.
// To intentionally delete all records use ForceDeleteAll().
func (m *Model[T]) Delete(ctx context.Context) error {
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	if len(m.wheres) == 0 {
		return fmt.Errorf("zorm: %w: Delete requires at least one WHERE condition to prevent accidental full-table deletes; use ForceDeleteAll() to delete all records", ErrInvalidModel)
	}
	return m.execDelete(ctx)
}

// DeleteMany deletes records matching the current query conditions.
// Alias for Delete(). At least one WHERE condition is required.
// To intentionally delete all records use ForceDeleteAll().
func (m *Model[T]) DeleteMany(ctx context.Context) error {
	return m.Delete(ctx)
}

// ForceDeleteAll deletes ALL records in the table without any WHERE conditions.
// Use this only when a full-table delete is intentional.
func (m *Model[T]) ForceDeleteAll(ctx context.Context) error {
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	return m.execDelete(ctx)
}

// execDelete is the shared implementation for Delete and ForceDeleteAll.
//
// Hook Behavior: If T implements BeforeDelete(context.Context) error, it is called
// on a zero-value *T before the DELETE executes. If T implements AfterDelete, it is
// called after a successful DELETE. Because Delete() is a WHERE-based batch operation
// (not per-entity), the hooks receive a zero-value instance — they are best used for
// model-level concerns (audit logging, cache invalidation, access control) rather than
// per-record state inspection.
func (m *Model[T]) execDelete(ctx context.Context) error {
	if err := m.validateWriteScope(); err != nil {
		return err
	}

	if err := m.validateDatabase(true); err != nil {
		return err
	}

	// Auto-tx: see Create for rationale. Delete hooks fire on a zero-value *T,
	// so we probe T (not an entity) for *Tx variants.
	if m.tx == nil && needsAutoTx(opDelete, new(T)) {
		return m.withAutoTx(ctx, func(txm *Model[T]) error {
			return txm.execDelete(ctx)
		})
	}

	// BeforeDelete Hook (called on a zero-value instance, not per-entity row).
	// Prefers BeforeDeleteTx when implemented.
	hookEntity := new(T)
	if err := m.callBeforeDelete(ctx, hookEntity); err != nil {
		return err
	}

	var sb strings.Builder
	cteArgs := m.buildWithClause(&sb)

	sb.WriteString("DELETE FROM ")
	sb.WriteString(m.TableName())
	m.buildWhereClause(&sb)

	query := sb.String()
	args := append(cteArgs, m.GetArgs()...)

	var err error
	// Use prepared statement if caching is enabled
	if m.stmtCache != nil {
		var stmt *sql.Stmt
		var release func()
		stmt, release, err = m.prepareStmtForWrite(ctx, m.effectiveDialect().rebind(query))
		if err != nil {
			return WrapQueryError("PREPARE", query, args, err)
		}
		defer release()

		_, err = stmt.ExecContext(ctx, args...)
	} else {
		_, err = m.queryerForWrite().ExecContext(ctx, m.effectiveDialect().rebind(query), args...)
	}

	if err != nil {
		return WrapQueryError("DELETE", query, args, err)
	}

	// AfterDelete Hook (prefers AfterDeleteTx when implemented).
	if err := m.callAfterDelete(ctx, hookEntity); err != nil {
		return err
	}

	return nil
}

// Exec executes the query (Raw or Builder) and returns the result.
func (m *Model[T]) Exec(ctx context.Context) (sql.Result, error) {
	if err := m.GetBuildErr(); err != nil {
		return nil, err
	}
	if m.rawQuery != "" {
		if err := m.validateDatabase(true); err != nil {
			return nil, err
		}
		// Rebind like every other execution path, so a raw query written with ?
		// placeholders works on PostgreSQL here as it does through Get/Print.
		return m.queryerForWrite().ExecContext(ctx, m.effectiveDialect().rebind(m.rawQuery), m.rawArgs...)
	}
	// For builder, we assume Delete or Update was called which executes immediately.
	// But if user wants to build a custom query?
	// Usually Exec is used with Raw.
	return nil, ErrRequiresRawQuery
}

// bulkInsertMaxRowsPerStmt caps the number of rows per single INSERT...VALUES
// statement. The previous 500-row cap forced an extra round-trip for 1000-row
// batches; 5000 is well below SQLite's default 32766-variable limit for
// reasonable column counts and never exceeds Postgres' 65535 (the per-column
// chunkSize math below catches that case).
const bulkInsertMaxRowsPerStmt = 5000

// Default-only rows bind no columns; otherwise respect the parameter budget,
// while always allowing progress for a single unusually wide row.
func bulkInsertChunkSize(columns int) int {
	return max(1, min(maxInArgs/max(columns, 1), bulkInsertMaxRowsPerStmt))
}

// bulkInsertSQLCache memoizes finished INSERT SQL strings keyed by the
// (table, columns, rowCount, dialect, pk) shape so the hot loop doesn't
// rebuild the same multi-thousand-byte string per call. Both the entry count
// and retained SQL/key bytes are bounded.
var bulkInsertSQLCache = newBulkInsertQueryCache(128, 4<<20)

type bulkInsertCacheKey struct {
	table   string
	cols    string
	rows    int
	dialect Dialect
	pk      string
}

// argsPool reuses []any buffers for bulk arg construction to cut allocations
// on the hottest call sites. Buffers are returned via putArgs after the SQL
// driver finishes binding (drivers do not retain args beyond the call).
var argsPool = sync.Pool{
	New: func() any {
		s := make([]any, 0, 64)
		return &s
	},
}

func getArgs(capacity int) *[]any {
	p := argsPool.Get().(*[]any)
	if cap(*p) < capacity {
		buf := make([]any, 0, capacity)
		*p = buf
	} else {
		*p = (*p)[:0]
	}
	return p
}

func putArgs(p *[]any) {
	// Clear references so pooled buffer doesn't pin user data.
	s := (*p)[:cap(*p)]
	for i := range s {
		s[i] = nil
	}
	*p = (*p)[:0]
	argsPool.Put(p)
}

// buildBulkInsertSQL produces the INSERT SQL for the given shape, emitting
// dialect-native placeholders directly (no second rebind walk). Results are
// cached in bulkInsertSQLCache.
func buildBulkInsertSQL(table, pk string, columns []string, numRows int, dialect Dialect) string {
	cols := sqlColumns(columns, sqlColumn)
	key := bulkInsertCacheKey{table: table, cols: cols, rows: numRows, dialect: dialect, pk: pk}
	if v, ok := bulkInsertSQLCache.Load(key); ok {
		return v
	}

	sb := GetStringBuilder()
	defer PutStringBuilder(sb)
	// Rough size: header + numRows * (cols * ~4 chars).
	sb.Grow(64 + len(table) + len(cols) + numRows*(len(columns)*4+4))
	sb.WriteString("INSERT INTO ")
	sb.WriteString(table)
	sb.WriteString(" (")
	if len(columns) == 0 {
		sb.WriteString(sqlColumn(pk))
	} else {
		sb.WriteString(cols)
	}
	sb.WriteString(") VALUES ")

	paramIdx := 0
	for r := 0; r < numRows; r++ {
		if r > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('(')
		if len(columns) == 0 {
			// DEFAULT invokes PostgreSQL's sequence; SQLite generates an
			// integer primary key when its explicit value is NULL.
			if dialect == DialectPostgres {
				sb.WriteString("DEFAULT")
			} else {
				sb.WriteString("NULL")
			}
		}
		for c := 0; c < len(columns); c++ {
			if c > 0 {
				sb.WriteString(", ")
			}
			if dialect == DialectPostgres {
				paramIdx++
				sb.WriteByte('$')
				sb.WriteString(strconv.Itoa(paramIdx))
			} else {
				sb.WriteByte('?')
			}
		}
		sb.WriteByte(')')
	}
	sb.WriteString(" RETURNING ")
	sb.WriteString(sqlColumn(pk))

	out := strings.Clone(sb.String())
	return bulkInsertSQLCache.Store(key, out)
}

// CreateMany inserts multiple records, using per-entity inserts when create hooks are present.
func (m *Model[T]) CreateMany(ctx context.Context, entities []*T) error {
	return m.createManyImpl(ctx, entities, false)
}

// CreateManyNewPK is a fast-path variant of CreateMany for the common case
// where the caller knows every entity has a zero auto-increment primary key
// (i.e. fresh inserts). It skips the per-entity PK-scan that CreateMany runs
// to decide whether to include the PK column in the INSERT.
//
// If any entity in the batch actually has a non-zero PK, the DB will reject
// the insert (or silently override it depending on schema). Use plain
// CreateMany when in doubt.
func (m *Model[T]) CreateManyNewPK(ctx context.Context, entities []*T) error {
	return m.createManyImpl(ctx, entities, true)
}

func (m *Model[T]) createManyImpl(ctx context.Context, entities []*T, skipPKScan bool) error {
	// A rejected builder input must not reach the database: the offending
	// clause is dropped from the statement, so an unguarded write runs against
	// a wider set of rows than the caller asked for.
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	if len(entities) == 0 {
		return nil
	}

	// Auto-set created_at per entity (zero-only) before reading field values
	// into the batch args slice. Same rules as Create.
	for _, e := range entities {
		if e == nil {
			return ErrNilPointer
		}
		m.autoSetCreatedAt(e)
	}

	_, before := any(new(T)).(interface{ BeforeCreate(context.Context) error })
	_, after := any(new(T)).(interface{ AfterCreate(context.Context) error })
	if before || after || needsAutoTx(opCreate, new(T)) {
		return m.createManyInTx(ctx, entities, func(txm *Model[T]) error {
			return txm.BulkInsert(ctx, entities)
		})
	}

	// A batch that mixes set and unset auto primary keys cannot share one
	// column list: including the PK column makes the zero-PK rows insert a
	// literal 0 instead of being auto-assigned. Split it and give each half the
	// column list it needs.
	if !skipPKScan {
		if autoPK, explicitPK, mixed := m.partitionByAutoPK(entities); mixed {
			return m.createManyInTx(ctx, entities, func(txm *Model[T]) error {
				if err := txm.createManyImpl(ctx, autoPK, false); err != nil {
					return err
				}
				return txm.createManyImpl(ctx, explicitPK, false)
			})
		}
	}

	// 2. Build Query
	columns, fieldsToInsert := m.insertColumns(entities, skipPKScan)

	chunkSize := bulkInsertChunkSize(len(columns))

	if len(entities) <= chunkSize {
		return m.createBatch(ctx, entities, columns, fieldsToInsert)
	}

	return m.createManyInTx(ctx, entities, func(txm *Model[T]) error {
		for i := 0; i < len(entities); i += chunkSize {
			end := min(i+chunkSize, len(entities))
			if err := txm.createBatch(ctx, entities[i:end], columns, fieldsToInsert); err != nil {
				return err
			}
		}
		return nil
	})
}

// partitionByAutoPK splits a batch by whether each entity has its
// auto-increment primary key set. mixed reports whether both groups are
// non-empty, which is the case no single column list can serve.
//
// Entity order is preserved within each group, and the auto-assigned group is
// returned first so it is inserted before the explicit ids.
func (m *Model[T]) partitionByAutoPK(entities []*T) (autoPK, explicitPK []*T, mixed bool) {
	var autoPKField *FieldInfo
	for _, field := range m.modelInfo.OrderedFields {
		if field.IsPrimary && field.IsAuto {
			autoPKField = field
			break
		}
	}
	if autoPKField == nil {
		return entities, nil, false
	}

	for _, entity := range entities {
		if entity == nil {
			autoPK = append(autoPK, entity)
			continue
		}
		val := reflect.ValueOf(entity).Elem()
		if val.FieldByIndex(autoPKField.Index).IsZero() {
			autoPK = append(autoPK, entity)
		} else {
			explicitPK = append(explicitPK, entity)
		}
	}

	return autoPK, explicitPK, len(autoPK) > 0 && len(explicitPK) > 0
}

// createManyInTx restores input IDs if an owned transaction fails after an
// earlier insert has already assigned keys, including IDs used by create hooks.
func (m *Model[T]) createManyInTx(ctx context.Context, entities []*T, insert func(*Model[T]) error) error {
	if m.tx != nil {
		return insert(m)
	}
	pk := m.modelInfo.Columns[m.modelInfo.PrimaryKey]
	if pk == nil {
		return m.withAutoTx(ctx, insert)
	}
	originalIDs := reflect.MakeSlice(reflect.SliceOf(pk.FieldType), len(entities), len(entities))
	for i, entity := range entities {
		originalIDs.Index(i).Set(reflect.ValueOf(entity).Elem().FieldByIndex(pk.Index))
	}
	committed := false
	defer func() {
		if !committed {
			for i, entity := range entities {
				reflect.ValueOf(entity).Elem().FieldByIndex(pk.Index).Set(originalIDs.Index(i))
			}
		}
	}()
	err := m.withAutoTx(ctx, insert)
	committed = err == nil
	return err
}

// insertColumns determines the columns of a batch INSERT and the field metadata
// used to extract each row's arguments.
//
// The auto-increment primary key is skipped only when NO entity in the batch has
// it set: deciding from entities[0] alone silently drops the column for a batch
// that mixes zero and non-zero primary keys. skipPKScan trusts the caller that
// no entity has it set (CreateManyNewPK) and never includes it.
func (m *Model[T]) insertColumns(entities []*T, skipPKScan bool) ([]string, []*FieldInfo) {
	// Find the auto PK field (if any) to decide whether to include it.
	var autoPKField *FieldInfo
	for _, field := range m.modelInfo.OrderedFields {
		if field.IsPrimary && field.IsAuto {
			autoPKField = field
			break
		}
	}

	includeAutoPK := false
	if autoPKField != nil && !skipPKScan {
		for _, entity := range entities {
			if entity == nil {
				continue
			}
			val := reflect.ValueOf(entity).Elem()
			if !val.FieldByIndex(autoPKField.Index).IsZero() {
				includeAutoPK = true
				break
			}
		}
	}

	numFields := len(m.modelInfo.Fields)
	columns := make([]string, 0, numFields)
	fieldsToInsert := make([]*FieldInfo, 0, numFields)

	for _, field := range m.modelInfo.OrderedFields {
		if field.IsPrimary && field.IsAuto && !includeAutoPK {
			continue
		}
		columns = append(columns, field.Column)
		fieldsToInsert = append(fieldsToInsert, field)
	}

	return columns, fieldsToInsert
}

// createBatch uses the bound transaction or opens one so returned-row
// validation stays atomic against the model's configured writer.
func (m *Model[T]) createBatch(ctx context.Context, entities []*T, columns []string, fieldsToInsert []*FieldInfo) error {
	pkField, ok := m.modelInfo.Columns[m.modelInfo.PrimaryKey]
	if !ok {
		return fmt.Errorf("primary key field %q not found in model %s", m.modelInfo.PrimaryKey, m.modelInfo.TableName)
	}

	dialect := m.effectiveDialect()
	rowsPerStatement := len(entities)
	if dialect == DialectSQLite {
		// SQLite does not guarantee RETURNING order. Reuse one statement per
		// row inside the batch transaction so each returned ID has one owner.
		rowsPerStatement = 1
	}
	query := buildBulkInsertSQL(m.TableName(), m.modelInfo.PrimaryKey, columns, rowsPerStatement, dialect)

	// Pool the args buffer; arg slices for big batches can be 4000+ entries.
	argsP := getArgs(len(entities) * len(fieldsToInsert))
	defer putArgs(argsP)
	args := *argsP

	for _, entity := range entities {
		val := reflect.ValueOf(entity).Elem()
		for _, fi := range fieldsToInsert {
			// Flat (non-embedded) fields use val.Field(i) which is faster
			// than the FieldByIndex walk required for embedded structs.
			var fv reflect.Value
			if len(fi.Index) == 1 {
				fv = val.Field(fi.Index[0])
			} else {
				fv = val.FieldByIndex(fi.Index)
			}
			args = append(args, fieldDatabaseValue(fv))
		}
	}
	*argsP = args

	// Prepare cached statements before opening a transaction: preparing through
	// the pool afterward could wait on the transaction's sole connection.
	var stmt *sql.Stmt
	if m.tx == nil && m.stmtCache != nil {
		prepared, release, err := m.prepareStmtForWrite(ctx, query)
		if err != nil {
			return WrapQueryError("PREPARE", query, args, err)
		}
		defer release()
		stmt = prepared
	}

	// Buffer IDs until every input has a returned row and any owned
	// transaction has committed.
	ids := make([]reflect.Value, 0, len(entities))
	run := func(tx *sql.Tx) error {
		var txStmt *sql.Stmt
		if stmt != nil {
			txStmt = tx.StmtContext(ctx, stmt)
			defer txStmt.Close()
		}
		for start := 0; start < len(entities); start += rowsPerStatement {
			values := args[start*len(fieldsToInsert) : (start+rowsPerStatement)*len(fieldsToInsert)]
			var rows *sql.Rows
			var err error
			if txStmt != nil {
				rows, err = txStmt.QueryContext(ctx, values...)
			} else {
				rows, err = tx.QueryContext(ctx, query, values...)
			}
			if err != nil {
				return WrapQueryError("INSERT", query, values, err)
			}
			count := 0
			for rows.Next() {
				if count == rowsPerStatement {
					rows.Close()
					return fmt.Errorf("zorm: INSERT returned more than %d rows", rowsPerStatement)
				}
				id := reflect.New(pkField.FieldType)
				if err := rows.Scan(id.Interface()); err != nil {
					rows.Close()
					return err
				}
				ids = append(ids, id.Elem())
				count++
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return err
			}
			if count != rowsPerStatement {
				return fmt.Errorf("zorm: INSERT returned %d rows for %d entities", count, rowsPerStatement)
			}
		}
		return nil
	}
	var err error
	if m.tx != nil {
		err = run(m.tx)
	} else {
		// Roll back if even one input has no matching RETURNING row.
		err = m.withAutoTx(ctx, func(txm *Model[T]) error {
			return run(txm.tx)
		})
	}
	if err != nil {
		return err
	}
	for i, id := range ids {
		reflect.ValueOf(entities[i]).Elem().FieldByIndex(pkField.Index).Set(id)
	}
	return nil
}

// UpdateMany updates records matching the query with values.
func (m *Model[T]) UpdateMany(ctx context.Context, values map[string]any) error {
	return m.execUpdateMany(ctx, values, false)
}

// ForceUpdateAll updates records without requiring a WHERE condition.
// Any existing WHERE conditions are still applied.
func (m *Model[T]) ForceUpdateAll(ctx context.Context, values map[string]any) error {
	return m.execUpdateMany(ctx, values, true)
}

func (m *Model[T]) execUpdateMany(ctx context.Context, values map[string]any, force bool) error {
	// A rejected builder input must not reach the database: the offending
	// clause is dropped from the statement, so an unguarded write runs against
	// a wider set of rows than the caller asked for.
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	if err := m.validateWriteScope(); err != nil {
		return err
	}
	if len(values) == 0 {
		return nil
	}

	// Copy the map to avoid mutating the caller's map when we inject updated_at.
	valuesCopy := make(map[string]any, len(values)+1)
	maps.Copy(valuesCopy, values)
	values = valuesCopy

	// A zero created_at would erase the stored creation timestamp: see the
	// same guard in Update.
	for column, value := range values {
		if strings.EqualFold(column, createdAtColumn) && isZeroCreatedAt(value) {
			delete(values, column)
		}
	}

	// Auto-update updated_at if it exists and not provided
	if _, ok := m.modelInfo.Columns["updated_at"]; ok {
		if _, exists := values["updated_at"]; !exists {
			values["updated_at"] = time.Now()
		}
	}

	// The created_at drop may have emptied the map on a model with no
	// updated_at column.
	if len(values) == 0 {
		return nil
	}

	if !force && len(m.wheres) == 0 {
		return fmt.Errorf("zorm: %w: UpdateMany requires at least one WHERE condition; use ForceUpdateAll() to update all records", ErrInvalidModel)
	}

	if err := m.validateDatabase(true); err != nil {
		return err
	}

	var sets []string
	var setArgs []any

	// Sorted so the same call always emits the same SET list.
	for _, k := range sortedKeys(values) {
		if err := validateColumnIdentifier(k); err != nil {
			return err
		}

		setSb := GetStringBuilder()
		setSb.WriteString(sqlColumn(k))
		setSb.WriteString(" = ?")
		sets = append(sets, setSb.String())
		PutStringBuilder(setSb)
		setArgs = append(setArgs, values[k])
	}

	var sb strings.Builder
	cteArgs := m.buildWithClause(&sb)

	sb.WriteString("UPDATE ")
	sb.WriteString(m.TableName())
	sb.WriteString(" SET ")
	sb.WriteString(strings.Join(sets, ", "))

	m.buildWhereClause(&sb)

	// Build args in correct order: CTE args, SET values, then WHERE values
	args := make([]any, 0, len(cteArgs)+len(setArgs)+len(m.args))
	args = append(args, cteArgs...)
	args = append(args, setArgs...)
	args = append(args, m.GetArgs()...)

	query := sb.String()
	_, err := m.queryerForWrite().ExecContext(ctx, m.effectiveDialect().rebind(query), args...)
	if err != nil {
		return WrapQueryError("UPDATE", query, args, err)
	}
	return nil
}

// UpdateManyByKey updates multiple records by matching a lookup column to values in a map.
// Each map key is matched against lookupColumn, and the corresponding map value
// is set in targetColumn. Uses CASE WHEN syntax for database portability.
// Chunked updates cannot change their lookup column; use a stable lookup key.
//
// Example:
//
//	updates := map[string]string{"REF001": "pending", "REF002": "approved"}
//	err := New[Text]().UpdateManyByKey(ctx, "reference_number", "status", updates)
//
// This generates SQL like:
//
//	UPDATE texts SET status = CASE reference_number
//	    WHEN $1 THEN $2
//	    WHEN $3 THEN $4
//	END, updated_at = $5
//	WHERE reference_number IN ($6, $7)
func (m *Model[T]) UpdateManyByKey(ctx context.Context, lookupColumn, targetColumn string, updates any) error {
	// A rejected builder input must not reach the database: the offending
	// clause is dropped from the statement, so an unguarded write runs against
	// a wider set of rows than the caller asked for.
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	if err := m.validateWriteScope(); err != nil {
		return err
	}
	// Validate column names
	if err := validateColumnIdentifier(lookupColumn); err != nil {
		return err
	}
	if err := validateColumnIdentifier(targetColumn); err != nil {
		return err
	}

	// Validate updates is a map
	mapVal := reflect.ValueOf(updates)
	if mapVal.Kind() != reflect.Map {
		return fmt.Errorf("zorm: updates must be a map, got %T", updates)
	}

	mapLen := mapVal.Len()
	if mapLen == 0 {
		return nil // Nothing to update
	}

	// Calculate chunking threshold
	// Each entry needs: 2 params for CASE (key, value) + 1 param for WHERE IN = 3 params
	paramsPerEntry := 3
	maxEntriesPerBatch := (65535 - 10) / paramsPerEntry // Reserve buffer
	if maxEntriesPerBatch > 500 {
		maxEntriesPerBatch = 500 // Cap for reasonable batch size
	}

	// Get map keys
	keys := mapVal.MapKeys()
	if err := validateUpdateKeys(keys); err != nil {
		return err
	}

	// Drop entries that would zero created_at: see the same guard in Update.
	// Filtering here covers both the batched and the chunked path below.
	if strings.EqualFold(targetColumn, createdAtColumn) {
		kept := keys[:0]
		for _, key := range keys {
			if !isZeroCreatedAt(mapVal.MapIndex(key).Interface()) {
				kept = append(kept, key)
			}
		}
		keys = kept
		if len(keys) == 0 {
			return nil
		}
	}

	// Execute in single batch or chunked
	if len(keys) <= maxEntriesPerBatch {
		return m.updateManyByKeyBatch(ctx, lookupColumn, targetColumn, mapVal, keys)
	}
	lookupName := lookupColumn[strings.LastIndexByte(lookupColumn, '.')+1:]
	targetName := targetColumn[strings.LastIndexByte(targetColumn, '.')+1:]
	if strings.EqualFold(lookupName, targetName) {
		return fmt.Errorf("zorm: %w: chunked UpdateManyByKey cannot change its lookup column; use a stable lookup key", ErrInvalidModel)
	}
	return m.updateManyByKeyChunked(ctx, lookupColumn, targetColumn, mapVal, keys, maxEntriesPerBatch)
}

// Distinct Go keys can produce the same SQL parameter. Reject collisions
// across all batches before map iteration order can decide which value wins.
func validateUpdateKeys(keys []reflect.Value) error {
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		// NaN (including in structs or arrays) cannot be retrieved by
		// MapIndex, even using a key taken directly from MapKeys.
		if !key.Equal(key) {
			return fmt.Errorf("zorm: %w: UpdateManyByKey cannot use NaN keys", ErrInvalidModel)
		}
		value, err := driver.DefaultParameterConverter.ConvertValue(key.Interface())
		if err != nil {
			return fmt.Errorf("zorm: UpdateManyByKey lookup key: %w", err)
		}
		if f, ok := value.(float64); ok && math.IsNaN(f) {
			return fmt.Errorf("zorm: %w: UpdateManyByKey cannot use NaN keys", ErrInvalidModel)
		}
		if instant, ok := value.(time.Time); ok {
			value = instant.UTC()
		}
		id := anyToKeyString(value)
		if _, exists := seen[id]; exists {
			return fmt.Errorf("zorm: %w: UpdateManyByKey has duplicate lookup keys", ErrInvalidModel)
		}
		seen[id] = struct{}{}
	}
	return nil
}

// updateManyByKeyBatch performs a single batch update for UpdateManyByKey.
func (m *Model[T]) updateManyByKeyBatch(ctx context.Context, lookupColumn, targetColumn string, mapVal reflect.Value, keys []reflect.Value) error {
	if err := m.validateDatabase(true); err != nil {
		return err
	}

	sb := GetStringBuilder()
	defer PutStringBuilder(sb)

	// Pre-allocate string builder capacity
	baseSize := 50 + len(m.TableName()) + len(targetColumn) + len(lookupColumn)
	caseSize := len(keys) * 16 // " WHEN ? THEN ?" per key
	inSize := len(keys) * 3    // "?, " per key in IN clause
	sb.Grow(baseSize + caseSize + inSize + 50)

	// Pre-allocate args: 2 per CASE entry + 1 for updated_at + existing WHERE args + IN args
	args := make([]any, 0, len(keys)*3+1+len(m.args))
	lookupKeys := make([]any, 0, len(keys))

	// CTE arguments precede the CASE values and WHERE arguments in every batch.
	args = append(args, m.buildWithClause(sb)...)

	// Build: UPDATE table SET target = CASE lookup
	sb.WriteString("UPDATE ")
	sb.WriteString(m.TableName())
	sb.WriteString(" SET ")
	sb.WriteString(sqlColumn(targetColumn))
	sb.WriteString(" = CASE ")
	sb.WriteString(sqlColumn(lookupColumn))

	// Build CASE WHEN clauses
	for _, key := range keys {
		sb.WriteString(" WHEN ? THEN ?")
		keyVal := key.Interface()
		args = append(args, keyVal, mapVal.MapIndex(key).Interface())
		lookupKeys = append(lookupKeys, keyVal)
	}
	// The existing column anchors PostgreSQL CASE result types when every
	// THEN value is an otherwise untyped parameter.
	sb.WriteString(" ELSE ")
	sb.WriteString(sqlColumn(targetColumn))
	sb.WriteString(" END")

	// Auto-update updated_at unless it is the explicit target.
	if _, ok := m.modelInfo.Columns["updated_at"]; ok && targetColumn != "updated_at" {
		sb.WriteString(", updated_at = ?")
		args = append(args, time.Now())
	}

	// Every caller predicate must also satisfy the lookup-key restriction.
	// Group OR branches before appending the mandatory IN clause.
	sb.WriteString(" WHERE ")
	if len(m.wheres) > 0 {
		sb.WriteByte('(')
		writeWhereConditions(sb, m.GetWheres())
		sb.WriteString(") AND ")
	}
	sb.WriteString(sqlColumn(lookupColumn))
	sb.WriteString(" IN (")
	writePlaceholdersWithSeparator(sb, len(lookupKeys), ", ")
	sb.WriteString(")")

	// Append existing WHERE args, then IN args
	args = append(args, m.GetArgs()...)
	args = append(args, lookupKeys...)

	query := sb.String()
	_, err := m.queryerForWrite().ExecContext(ctx, m.effectiveDialect().rebind(query), args...)
	if err != nil {
		return WrapQueryError("UPDATE", query, args, err)
	}
	return nil
}

// updateManyByKeyChunked executes UpdateManyByKey in chunks for large maps.
func (m *Model[T]) updateManyByKeyChunked(ctx context.Context, lookupColumn, targetColumn string, mapVal reflect.Value, keys []reflect.Value, chunkSize int) error {
	var tx *sql.Tx
	var err error
	var committed bool

	// Start transaction if not already in one
	if m.tx == nil {
		db := m.writeDB()
		if db == nil {
			return ErrNilDatabase
		}
		tx, err = db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() {
			if !committed {
				tx.Rollback()
			}
		}()
	}

	// Process in chunks
	for i := 0; i < len(keys); i += chunkSize {
		end := i + chunkSize
		if end > len(keys) {
			end = len(keys)
		}

		chunkKeys := keys[i:end]
		batchModel := m.Clone()
		if tx != nil {
			batchModel.tx = tx
		}

		if err := batchModel.updateManyByKeyBatch(ctx, lookupColumn, targetColumn, mapVal, chunkKeys); err != nil {
			return err
		}
	}

	if tx != nil {
		if err := tx.Commit(); err != nil {
			return err
		}
		committed = true
	}

	return nil
}

// BulkInsert inserts multiple records using a single prepared statement.
// This is more efficient than CreateMany for scenarios where you need
// fine-grained control or want to handle errors per-entity.
// The prepared statement is reused for each entity, reducing preparation overhead.
//
// BulkInsert runs the create hooks: created_at is auto-set
// (zero-only) and BeforeCreate/BeforeCreateTx runs for every entity before the
// first row is inserted, so a hook can still change the values that get written.
// AfterCreate/AfterCreateTx runs per row as it is inserted.
//
// Example:
//
//	users := []*User{{Name: "Alice"}, {Name: "Bob"}, {Name: "Charlie"}}
//	err := model.BulkInsert(ctx, users)
func (m *Model[T]) BulkInsert(ctx context.Context, entities []*T) error {
	// A rejected builder input must not reach the database: the offending
	// clause is dropped from the statement, so an unguarded write runs against
	// a wider set of rows than the caller asked for.
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	if len(entities) == 0 {
		return nil
	}

	// Auto-tx: if entities use a *Tx hook variant (AfterCreateTx) and we're not
	// already in a transaction, open one so per-row hook DB work rolls back
	// atomically with the batch INSERT on error.
	if m.tx == nil && needsAutoTx(opCreate, entities[0]) {
		return m.withAutoTx(ctx, func(txm *Model[T]) error {
			return txm.BulkInsert(ctx, entities)
		})
	}

	// Auto-set created_at and run BeforeCreate for the whole batch before the
	// columns are decided: a hook may set the primary key or any other field,
	// and those values have to reach the INSERT.
	for _, entity := range entities {
		if entity == nil {
			return ErrNilPointer
		}
		m.autoSetCreatedAt(entity)
		if err := m.callBeforeCreate(ctx, entity); err != nil {
			return err
		}
	}

	// A batch mixing set and unset auto primary keys needs two column lists —
	// see partitionByAutoPK. The hooks above already ran for every entity, so
	// each group goes straight to the insert.
	if autoPK, explicitPK, mixed := m.partitionByAutoPK(entities); mixed {
		if err := m.bulkInsertGroup(ctx, autoPK); err != nil {
			return err
		}
		return m.bulkInsertGroup(ctx, explicitPK)
	}

	return m.bulkInsertGroup(ctx, entities)
}

// bulkInsertGroup performs the prepared-statement insert loop for a batch whose
// entities agree on whether the auto primary key is set. Create hooks other
// than AfterCreate have already run for these entities.
func (m *Model[T]) bulkInsertGroup(ctx context.Context, entities []*T) error {
	if len(entities) == 0 {
		return nil
	}

	columns, fieldsToInsert := m.insertColumns(entities, false)

	// Use the same default-value handling as Create and CreateMany.
	insertQuery := buildBulkInsertSQL(m.TableName(), m.modelInfo.PrimaryKey, columns, 1, m.effectiveDialect())

	// Get database connection for preparing
	db := m.writeDB()
	if m.tx == nil && db == nil {
		return ErrNilDatabase
	}

	// If in transaction, use transaction's prepare
	var stmt *sql.Stmt
	var err error
	if m.tx != nil {
		stmt, err = m.tx.PrepareContext(ctx, insertQuery)
	} else {
		stmt, err = db.PrepareContext(ctx, insertQuery)
	}
	if err != nil {
		return WrapQueryError("PREPARE", insertQuery, nil, err)
	}
	defer stmt.Close()

	// Get primary key field info
	pkField, ok := m.modelInfo.Columns[m.modelInfo.PrimaryKey]
	if !ok {
		return fmt.Errorf("primary key field %s not found in model", m.modelInfo.PrimaryKey)
	}

	// Pre-allocate args slice
	args := make([]any, len(fieldsToInsert))

	// Execute for each entity
	for _, entity := range entities {
		val := reflect.ValueOf(entity).Elem()

		// Extract values using cached field indices
		for i, field := range fieldsToInsert {
			args[i] = fieldDatabaseValue(val.FieldByIndex(field.Index))
		}

		// Execute and scan returned ID
		fVal := val.FieldByIndex(pkField.Index)
		err = stmt.QueryRowContext(ctx, args...).Scan(fVal.Addr().Interface())
		if err != nil {
			return WrapQueryError("INSERT", insertQuery, args, err)
		}

		// AfterCreate Hook (per-entity, prefers AfterCreateTx when implemented).
		if err := m.callAfterCreate(ctx, entity); err != nil {
			return err
		}
	}

	return nil
}

// loadAccessors calls accessor methods (e.g., GetFullName) on model instances
// and populates the Attributes map with their return values.
// Accessor methods must start with "Get", take no arguments, and return a single value.
// The attribute key is the snake_case version of the method name with "Get" prefix removed.
// For example, GetFullName() -> attributes["full_name"].
func (m *Model[T]) loadAccessors(results []*T) {
	if len(results) == 0 {
		return
	}
	// Reuse the reflection-only core so the typed and relation paths cannot
	// drift apart. The boxing costs one interface header per entity, which is
	// negligible next to the reflect method calls the core performs anyway.
	boxed := make([]any, len(results))
	for i, r := range results {
		boxed[i] = r
	}
	loadAccessorsInfo(boxed, m.modelInfo)
}

// loadAccessorsInfo is the reflection-only implementation behind loadAccessors.
// It takes boxed *Struct pointers and their ModelInfo so relation loaders — which
// only ever know the related type as a reflect.Type — get identical behavior.
func loadAccessorsInfo(results []any, info *ModelInfo) {
	if len(results) == 0 {
		return
	}

	// Check if the model has Attributes map[string]any
	// We inspect the first element
	val := reflect.ValueOf(results[0]).Elem()
	attrField := val.FieldByName("Attributes")

	if !attrField.IsValid() || attrField.Kind() != reflect.Map {
		return
	}

	// Use cached accessors from ModelInfo
	accessorIndices := info.Accessors
	if len(accessorIndices) == 0 {
		return
	}

	typ := reflect.TypeOf(results[0])

	// Pre-cache method info and key reflect.Values to avoid allocations in the hot loop
	type methodCache struct {
		method   reflect.Method
		keyValue reflect.Value // Pre-computed reflect.Value for the key string
	}
	methods := make([]methodCache, len(accessorIndices))
	for i, idx := range accessorIndices {
		method := typ.Method(idx)
		key := ToSnakeCase(strings.TrimPrefix(method.Name, "Get"))
		methods[i] = methodCache{
			method:   method,
			keyValue: reflect.ValueOf(key), // Cache the reflect.Value once
		}
	}

	callArgs := make([]reflect.Value, 1)

	for _, res := range results {
		resVal := reflect.ValueOf(res)
		elem := resVal.Elem()
		attrField := elem.FieldByName("Attributes")
		if attrField.IsNil() {
			attrField.Set(reflect.MakeMap(attrField.Type()))
		}

		// Update receiver for method calls
		callArgs[0] = resVal

		for _, mc := range methods {
			// Call method using cached method and reused args slice
			ret := mc.method.Func.Call(callArgs)
			// Use pre-cached key reflect.Value to avoid allocation per iteration
			attrField.SetMapIndex(mc.keyValue, ret[0])
		}
	}
}

// loadAccessorsSingle processes Get* methods for a single entity and populates Attributes.
// This is an optimized version of loadAccessors that avoids slice allocation for single entities.
func (m *Model[T]) loadAccessorsSingle(entity *T) {
	if entity == nil {
		return
	}

	val := reflect.ValueOf(entity).Elem()
	attrField := val.FieldByName("Attributes")

	if !attrField.IsValid() || attrField.Kind() != reflect.Map {
		return
	}

	// Use cached accessors from ModelInfo
	accessorIndices := m.modelInfo.Accessors
	if len(accessorIndices) == 0 {
		return
	}

	if attrField.IsNil() {
		attrField.Set(reflect.MakeMap(attrField.Type()))
	}

	resVal := reflect.ValueOf(entity)
	typ := resVal.Type()
	callArgs := []reflect.Value{resVal}

	// Pre-cache key reflect.Values to avoid allocations in the loop
	for _, idx := range accessorIndices {
		method := typ.Method(idx)
		key := ToSnakeCase(strings.TrimPrefix(method.Name, "Get"))
		keyValue := reflect.ValueOf(key) // Cache outside hot path
		ret := method.Func.Call(callArgs)
		attrField.SetMapIndex(keyValue, ret[0])
	}
}
