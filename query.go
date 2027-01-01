package zorm

import (
	"bytes"
	"context"
	"database/sql/driver"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// validOperators is the whitelist of safe SQL operators for Where clauses.
// Every entry must render correctly as `column OP ?` with exactly one bind
// value — this map is the single source of truth for both validation and the
// placeholder rendering in addWhere, so the two cannot drift apart.
// Any operator not in this set is rejected to prevent SQL injection.
var validOperators = map[string]bool{
	"=":      true,
	">":      true,
	"<":      true,
	">=":     true,
	"<=":     true,
	"<>":     true,
	"!=":     true,
	"LIKE":   true,
	"ILIKE":  true,
	"IS":     true,
	"IS NOT": true,
	"@>":     true, // PostgreSQL array contains
	"<@":     true, // PostgreSQL array contained by
	"&&":     true, // PostgreSQL array overlap
	"@@":     true, // PostgreSQL full-text search
}

// nonBinaryOperators are recognized SQL operators that cannot be expressed as
// `column OP ?` with a single bind value. They are rejected with a pointer to
// the builder method that does handle them, rather than silently emitting
// malformed SQL such as `id BETWEEN = ?`.
var nonBinaryOperators = map[string]string{
	"IN":      "use WhereIn/OrWhereIn",
	"NOT IN":  "use WhereNotIn/OrWhereNotIn",
	"BETWEEN": `express as two conditions, e.g. Where(col, ">=", lo).Where(col, "<=", hi)`,
	"NOT":     "use a comparison operator such as != or <>",
}

// normalizeOperator upper-cases and trims an operator for table lookups.
func normalizeOperator(op string) string {
	return strings.ToUpper(strings.TrimSpace(op))
}

// isValidOperator checks if an operator is in the whitelist.
// Comparison is case-insensitive for SQL keywords.
func isValidOperator(op string) bool {
	return validOperators[normalizeOperator(op)]
}

// validLockModes is a whitelist of safe SQL lock modes.
var validLockModes = map[string]bool{
	"UPDATE":        true,
	"NO KEY UPDATE": true,
	"SHARE":         true,
	"KEY SHARE":     true,
}

// Select specifies which columns to select.
// Expressions must be trusted constants; pass user input as bound values.
// Returns the model with buildErr set if any column name is invalid; the error
// is surfaced when a terminal method (Get, First, etc.) is called.
func (m *Model[T]) Select(columns ...string) *Model[T] {
	for _, col := range columns {
		if err := ValidateColumnName(col); err != nil {
			m.buildErr = fmt.Errorf("zorm: Select: invalid column %q: %w", col, err)
			return m
		}
		m.columns = append(m.columns, col)
	}
	return m
}

// Distinct adds DISTINCT to the SELECT clause to return only unique rows.
func (m *Model[T]) Distinct() *Model[T] {
	m.distinct = true

	return m
}

// DistinctBy adds DISTINCT ON (columns) to the SELECT clause.
// This is a PostgreSQL-specific feature that returns the first row of each set of rows
// where the given columns match.
// Column names are validated to prevent SQL injection.
func (m *Model[T]) DistinctBy(columns ...string) *Model[T] {
	for _, col := range columns {
		if err := validateColumnIdentifier(col); err != nil {
			m.buildErr = fmt.Errorf("zorm: DistinctBy: invalid column %q: %w", col, err)
			return m
		}
		m.distinctOn = append(m.distinctOn, col)
	}

	return m
}

// Raw sets a raw SQL query and arguments.
func (m *Model[T]) Raw(query string, args ...any) *Model[T] {
	m.rawQuery = query
	m.rawArgs = args

	return m
}

// Where adds a WHERE clause.
// Supports multiple forms:
//
//	Where("column", value) -> column = ? (converted to $n at execution)
//	Where("column", ">", value) -> column > ?
//	Where(map[string]any{"name": "John", "age": 30}) -> name = ? AND age = ?
//	Where(&User{Name: "John"}) -> name = ?
//	Where(func(q *Model[T]) { ... }) -> nested group with parentheses
//	Where("id IN (SELECT ... WHERE x = ?)", v) -> raw fragment with bound args
//
// SECURITY: the raw form is an escape hatch. Its text is checked for SQL
// comments and statement separators — with or without bound args — but that
// cannot stop logical injection ("active = ? OR 1=1"). Keep the fragment a
// trusted constant and pass user input as bound arguments, never concatenated.
func (m *Model[T]) Where(query any, args ...any) *Model[T] {
	return m.where("AND", "Where", query, args...)
}

// OrWhere adds an OR WHERE clause.
// Supports the same forms as Where.
func (m *Model[T]) OrWhere(query any, args ...any) *Model[T] {
	return m.where("OR", "OrWhere", query, args...)
}

// where is the shared implementation for Where and OrWhere. It normalizes the
// operator forms ("col", value) and ("col", op, value) before delegating to
// addWhere. name is used in error messages ("Where" / "OrWhere").
func (m *Model[T]) where(typ, name string, query any, args ...any) *Model[T] {
	var (
		operator string
		value    any
	)

	if len(args) == 0 {
		return m.addWhere(typ, query)
	}

	// The operator forms interpolate the column expression into the SQL text,
	// so it has to be a string. Report rather than panic on the type assertion.
	column, ok := query.(string)
	if !ok {
		m.buildErr = fmt.Errorf("zorm: %s: column must be a string when a value is supplied, got %T", name, query)
		return m
	}

	// A fragment carrying its own placeholders is raw SQL, whatever the arg
	// count — it is not a column name to append an operator to. addWhere
	// validates it and binds the args as given. ScalarQuery.addWhere decides the
	// same way, so both builders accept the same shapes.
	if strings.Contains(column, "?") {
		return m.addWhere(typ, column, args...)
	}

	switch len(args) {
	case 1:
		return m.addWhere(typ, column, args[0])
	case 2:
		operator = fmt.Sprint(args[0])
		value = args[1]

		// Operators that are valid SQL but cannot render as `column OP ?` get a
		// pointer to the method that handles them.
		if hint, ok := nonBinaryOperators[normalizeOperator(operator)]; ok {
			m.buildErr = fmt.Errorf("zorm: %s: operator %q takes more than one value; %s", name, operator, hint)
			return m
		}

		// Validate operator to prevent SQL injection
		if !isValidOperator(operator) {
			m.buildErr = fmt.Errorf("zorm: %s: invalid operator %q; use one of =, >, <, >=, <=, <>, !=, LIKE, ILIKE, IS, IS NOT, @>, <@, &&, @@", name, operator)
			return m
		}

		sb := GetStringBuilder()
		sb.WriteString(column)
		sb.WriteByte(' ')
		sb.WriteString(operator)
		result := sb.String()
		PutStringBuilder(sb)
		return m.addWhere(typ, result, value)
	default:
		// No supported form takes this many arguments. Silently building
		// nothing would run the query without the filter the caller wrote.
		m.buildErr = fmt.Errorf("zorm: %s: expected (column, value) or (column, operator, value), got %d arguments after the column", name, len(args))
		return m
	}
}

func (m *Model[T]) addWhere(typ string, query any, args ...any) *Model[T] {
	// 1. Handle Callback
	if callback, ok := query.(func(*Model[T])); ok {
		nested := &Model[T]{
			ctx:       m.ctx,
			db:        m.db,
			tx:        m.tx,
			modelInfo: m.modelInfo,
			tableName: m.tableName,
			dialect:   m.dialect,
		}
		callback(nested)
		// Surface validation failures raised inside the group. Without this the
		// group is dropped silently and the query runs missing a filter.
		if err := nested.GetBuildErr(); err != nil {
			m.buildErr = err
			return m
		}
		if len(nested.wheres) > 0 {
			// Strip the AND/OR prefix from the first predicate only; keep the
			// connectors between subsequent predicates so the group stays
			// valid SQL: "(a = ? OR b = ?)".
			conditions := make([]string, 0, len(nested.wheres))
			for i, w := range nested.wheres {
				w = strings.TrimSpace(w)
				if i == 0 {
					w = strings.TrimPrefix(w, "AND ")
					w = strings.TrimPrefix(w, "OR ")
				}
				conditions = append(conditions, w)
			}
			grouped := "(" + strings.Join(conditions, " ") + ")"
			m.wheres = append(m.wheres, typ+" "+grouped)
			m.args = append(m.args, nested.args...)
			m.whereHasTables = append(m.whereHasTables, nested.whereHasTables...)
		}
		return m
	}

	// 2. Handle Map
	if conditionMap, ok := query.(map[string]any); ok {
		if typ == "OR" {
			return m.addWhere(typ, func(group *Model[T]) { group.addWhere("AND", conditionMap) })
		}
		// Sort the keys: map iteration order is randomized, so an unsorted walk
		// emits a different (but equivalent) statement on every call, which
		// defeats the statement cache and makes Print() unstable.
		for _, k := range sortedKeys(conditionMap) {
			if err := validateColumnIdentifier(k); err != nil {
				m.buildErr = fmt.Errorf("Where map: invalid column name %q: %w", k, err)
				return m
			}
			m.wheres = append(m.wheres, typ+" "+sqlColumn(k)+" = ?")
			m.args = append(m.args, conditionMap[k])
		}
		return m
	}

	// 3. Handle Struct
	val := reflect.ValueOf(query)
	if val.Kind() == reflect.Ptr {
		val = val.Elem()
	}
	if val.Kind() == reflect.Struct {
		if typ == "OR" {
			return m.addWhere(typ, func(group *Model[T]) { group.addWhere("AND", query) })
		}
		// Performance optimization: reuse ModelInfo if the struct type matches
		var info *ModelInfo
		if val.Type() == m.modelInfo.Type {
			info = m.modelInfo
		} else {
			info = ParseModelType(val.Type())
		}
		for _, field := range info.OrderedFields {
			fVal := val.FieldByIndex(field.Index)
			if !fVal.IsZero() {
				if err := validateColumnIdentifier(field.Column); err != nil {
					m.buildErr = fmt.Errorf("Where struct: invalid column name %q: %w", field.Column, err)
					return m
				}
				m.wheres = append(m.wheres, typ+" "+sqlColumn(field.Column)+" = ?")
				m.args = append(m.args, fieldDatabaseValue(fVal))
			}
		}
		return m
	}

	// 4. Handle String
	queryStr, ok := query.(string)
	if !ok {
		m.buildErr = fmt.Errorf("zorm: Where: unsupported condition type %T", query)
		return m
	}

	if len(args) > 0 && !strings.Contains(queryStr, "?") {
		comparison, err := buildWhereComparison(queryStr)
		if err != nil {
			m.buildErr = fmt.Errorf("Where: %w", err)
			return m
		}
		queryStr = comparison
	} else {
		// Raw fragment, with or without bound args: check for the most dangerous
		// injection patterns. SQL comments and multi-statement separators are
		// blocked. Subqueries (SELECT, EXISTS) and expressions are allowed for
		// legitimate use. One rule for every raw shape — the parameterized form
		// used to skip validation entirely, which is the inconsistency, not the
		// hardening.
		if err := validateWhereRawString(queryStr); err != nil {
			m.buildErr = fmt.Errorf("zorm: Where: %w", err)
			return m
		}
		queryStr = "(" + queryStr + ")"
	}

	m.wheres = append(m.wheres, typ+" "+queryStr)
	m.args = append(m.args, args...)
	return m
}

// buildWhereComparison accepts a column identifier and an optional trailing
// operator. Expressions belong to the raw form with explicit placeholders.
func buildWhereComparison(query string) (string, error) {
	parts := strings.Fields(query)
	if len(parts) == 0 {
		return "", fmt.Errorf("%w: empty column name", ErrInvalidColumnName)
	}
	if err := validateColumnIdentifier(parts[0]); err != nil {
		return "", err
	}
	operator := "="
	if len(parts) > 1 {
		operator = normalizeOperator(strings.Join(parts[1:], " "))
		if !isValidOperator(operator) {
			return "", fmt.Errorf("%w: invalid column comparison %q", ErrInvalidColumnName, query)
		}
	}
	return sqlColumn(parts[0]) + " " + operator + " ?", nil
}

// writeWhereConditions renders predicates without a connector on the first
// condition. Later connectors retain the caller's AND/OR grouping.
func writeWhereConditions(sb *strings.Builder, wheres []string) {
	for i, w := range wheres {
		if i == 0 {
			w = strings.TrimSpace(w)
			w = strings.TrimPrefix(w, "AND ")
			w = strings.TrimPrefix(w, "OR ")
		} else {
			sb.WriteByte(' ')
		}
		sb.WriteString(w)
	}
}

// validateWhereRawString checks a raw WHERE string fragment for the most
// dangerous SQL injection patterns (comments, multi-statement) without
// blocking legitimate expressions such as subqueries or IS TRUE / IS FALSE.
func validateWhereRawString(s string) error {
	if strings.Contains(s, "--") || strings.Contains(s, "/*") || strings.Contains(s, "*/") {
		return fmt.Errorf("%w: SQL comments are not allowed in raw WHERE strings", ErrInvalidSyntax)
	}
	if strings.Contains(s, ";") {
		return fmt.Errorf("%w: multiple statements are not allowed in raw WHERE strings", ErrInvalidSyntax)
	}
	return nil
}

// WhereNull adds an AND condition that checks whether the given column is NULL.
// Column names are validated to prevent SQL injection.
//
// Example:
//
//	Model[User]().WhereNull("deleted_at")
//	// WHERE deleted_at IS NULL
func (m *Model[T]) WhereNull(column string) *Model[T] {
	if err := validateColumnIdentifier(column); err != nil {
		m.buildErr = fmt.Errorf("zorm: WhereNull: invalid column %q: %w", column, err)
		return m
	}
	m.wheres = append(m.wheres, "AND "+sqlColumn(column)+" IS NULL")
	return m
}

// OrWhereNull adds an OR condition that checks whether the given column is NULL.
// Column names are validated to prevent SQL injection.
//
// Example:
//
//	Model[User]().OrWhereNull("deleted_at")
//	// OR deleted_at IS NULL
func (m *Model[T]) OrWhereNull(column string) *Model[T] {
	if err := validateColumnIdentifier(column); err != nil {
		m.buildErr = fmt.Errorf("zorm: OrWhereNull: invalid column %q: %w", column, err)
		return m
	}
	m.wheres = append(m.wheres, "OR "+sqlColumn(column)+" IS NULL")
	return m
}

// WhereNotNull adds an AND condition that checks whether the given column is NOT NULL.
// Column names are validated to prevent SQL injection.
//
// Example:
//
//	Model[User]().WhereNotNull("verified_at")
//	// WHERE verified_at IS NOT NULL
func (m *Model[T]) WhereNotNull(column string) *Model[T] {
	if err := validateColumnIdentifier(column); err != nil {
		m.buildErr = fmt.Errorf("zorm: WhereNotNull: invalid column %q: %w", column, err)
		return m
	}
	m.wheres = append(m.wheres, "AND "+sqlColumn(column)+" IS NOT NULL")
	return m
}

// OrWhereNotNull adds an OR condition that checks whether the given column is NOT NULL.
// Column names are validated to prevent SQL injection.
//
// Example:
//
//	Model[User]().OrWhereNotNull("verified_at")
//	// OR verified_at IS NOT NULL
func (m *Model[T]) OrWhereNotNull(column string) *Model[T] {
	if err := validateColumnIdentifier(column); err != nil {
		m.buildErr = fmt.Errorf("zorm: OrWhereNotNull: invalid column %q: %w", column, err)
		return m
	}
	m.wheres = append(m.wheres, "OR "+sqlColumn(column)+" IS NOT NULL")
	return m
}

// Chunk processes the results in chunks to save memory.
// Uses Clone() for each iteration to avoid mutating the original query state.
// A non-positive size returns an error before any query is executed.
// Joins are unsupported because they can repeat the primary key across rows.
// DISTINCT projections must include the cursor columns.
func (m *Model[T]) Chunk(ctx context.Context, size int, callback func([]*T) error) error {
	if size <= 0 {
		return fmt.Errorf("zorm: Chunk: size must be positive, got %d", size)
	}

	if err := m.GetBuildErr(); err != nil {
		return err
	}
	if err := m.validateDerivedRead(); err != nil {
		return err
	}
	if len(m.groupBys) > 0 || len(m.havings) > 0 {
		return fmt.Errorf("zorm: %w: Chunk cannot apply a row cursor to GROUP BY or HAVING; use Get for grouped results", ErrInvalidModel)
	}
	if len(m.distinctOn) > 0 {
		return fmt.Errorf("zorm: %w: Chunk cannot apply a row cursor before DISTINCT ON; use Get for distinct groups", ErrInvalidModel)
	}
	if len(m.joins) > 0 {
		return fmt.Errorf("zorm: %w: Chunk cannot guarantee a unique cursor for joined rows", ErrInvalidModel)
	}

	base := m.Clone()
	if len(base.wheres) > 0 {
		var where strings.Builder
		where.WriteString("AND (")
		writeWhereConditions(&where, base.wheres)
		where.WriteByte(')')
		base.wheres = []string{where.String()}
	}
	pk := m.modelInfo.PrimaryKey
	orders := append([]string(nil), m.orderBys...)
	hasPK := false
	for _, order := range orders {
		column := strings.Fields(order)[0]
		parts := strings.Split(column, ".")
		if parts[len(parts)-1] == pk {
			hasPK = true
		}
	}
	if !hasPK {
		orders = append(orders, tableReference(m.TableName())+"."+pk+" ASC")
	}
	base.orderBys = orders
	fields := make([]*FieldInfo, len(orders))
	columns := make([]string, len(orders))
	tablePrefix := tableReference(m.TableName()) + "."
	distinct := m.distinct && len(m.distinctOn) == 0
	allColumns := slices.Contains(m.columns, "*") || slices.Contains(m.columns, tablePrefix+"*")
	for i, order := range orders {
		columns[i] = strings.Fields(order)[0]
		parts := strings.Split(columns[i], ".")
		fields[i] = m.modelInfo.Columns[parts[len(parts)-1]]
		if fields[i] == nil {
			return fmt.Errorf("zorm: %w: Chunk order column %q", ErrColumnNotFound, columns[i])
		}
		if len(m.columns) == 0 {
			continue
		}
		if !distinct {
			base.columns = append(base.columns, columns[i])
		} else if !allColumns {
			bare := parts[len(parts)-1]
			if !slices.Contains(m.columns, bare) && !slices.Contains(m.columns, tablePrefix+bare) {
				return fmt.Errorf("zorm: %w: Chunk requires DISTINCT projection to include cursor column %q", ErrInvalidModel, columns[i])
			}
		}
	}
	var cursor []any
	var rawCursor []any
	if m.effectiveDialect() == DialectSQLite {
		// SQLite's driver converts declared DATETIME columns to time.Time.
		// Unary + preserves the stored value without the declared type, so
		// the next comparison uses the exact text or number SQLite sorted.
		if len(base.columns) == 0 {
			base.columns = []string{"*"}
		}
		for _, column := range columns {
			base.columns = append(base.columns, "+"+sqlColumn(column))
		}
		rawCursor = make([]any, len(columns))
	}
	captureCursor := func(results []*T) error {
		if rawCursor != nil {
			cursor = rawCursor
			return nil
		}
		last := reflect.ValueOf(results[len(results)-1]).Elem()
		cursor = make([]any, len(fields))
		for i, field := range fields {
			value, err := driver.DefaultParameterConverter.ConvertValue(fieldDatabaseValue(last.FieldByIndex(field.Index)))
			if err != nil {
				return err
			}
			if data, ok := value.([]byte); ok {
				if data == nil {
					value = nil
				} else {
					value = bytes.Clone(data)
				}
			}
			cursor[i] = value
		}
		return nil
	}
	remaining := m.limit
	for {
		q := base.Clone()
		q.limit = size
		if remaining > 0 {
			q.limit = min(size, remaining)
		}
		if cursor != nil {
			q.offset = 0
			q.Where(func(group *Model[T]) {
				for i, order := range orders {
					desc := strings.HasSuffix(order, " DESC")
					nullsFirst := desc == (m.effectiveDialect() == DialectPostgres)
					if cursor[i] == nil && !nullsFirst {
						continue
					}
					group.OrWhere(func(term *Model[T]) {
						for j := 0; j < i; j++ {
							if cursor[j] == nil {
								term.WhereNull(columns[j])
							} else {
								term.Where(columns[j], cursor[j])
							}
						}
						if cursor[i] == nil {
							term.WhereNotNull(columns[i])
							return
						}
						op := ">"
						if desc {
							op = "<"
						}
						term.Where(func(comparison *Model[T]) {
							comparison.Where(columns[i], op, cursor[i])
							if !nullsFirst {
								comparison.OrWhereNull(columns[i])
							}
						})
					})
				}
			})
		}
		results, err := q.getWithRowLimit(ctx, captureCursor, 0, rawCursor)
		if err != nil {
			return err
		}
		if len(results) == 0 {
			break
		}
		if err := callback(results); err != nil {
			return err
		}
		if m.limit > 0 {
			remaining -= len(results)
			if remaining == 0 {
				break
			}
		}
		if len(results) < q.limit {
			break
		}
	}
	return nil
}

// WhereIn adds a WHERE IN clause.
// Column names are validated to prevent SQL injection.
func (m *Model[T]) WhereIn(column string, args []any) *Model[T] {
	if err := validateColumnIdentifier(column); err != nil {
		m.buildErr = fmt.Errorf("zorm: WhereIn: invalid column %q: %w", column, err)
		return m
	}
	condition, err := newInCondition(column, args, false, m.effectiveDialect())
	if err != nil {
		m.buildErr = fmt.Errorf("zorm: WhereIn: %w", err)
		return m
	}
	m.wheres = append(m.wheres, "AND "+inConditionMarker)
	m.args = append(m.args, condition)
	return m
}

// OrWhereIn adds an OR condition that checks whether the given column is inside the given values.
// Column names are validated to prevent SQL injection.
//
// Example:
//
//	Model[User]().OrWhereIn("status", []string{"active", "inactive"})
func (m *Model[T]) OrWhereIn(column string, args []any) *Model[T] {
	if err := validateColumnIdentifier(column); err != nil {
		m.buildErr = fmt.Errorf("zorm: OrWhereIn: invalid column %q: %w", column, err)
		return m
	}
	condition, err := newInCondition(column, args, false, m.effectiveDialect())
	if err != nil {
		m.buildErr = fmt.Errorf("zorm: OrWhereIn: %w", err)
		return m
	}
	m.wheres = append(m.wheres, "OR "+inConditionMarker)
	m.args = append(m.args, condition)
	return m
}

// WhereNotIn adds a WHERE NOT IN clause.
// Column names are validated to prevent SQL injection.
func (m *Model[T]) WhereNotIn(column string, args []any) *Model[T] {
	if err := validateColumnIdentifier(column); err != nil {
		m.buildErr = fmt.Errorf("zorm: WhereNotIn: invalid column %q: %w", column, err)
		return m
	}
	condition, err := newInCondition(column, args, true, m.effectiveDialect())
	if err != nil {
		m.buildErr = fmt.Errorf("zorm: WhereNotIn: %w", err)
		return m
	}
	m.wheres = append(m.wheres, "AND "+inConditionMarker)
	m.args = append(m.args, condition)
	return m
}

// OrWhereNotIn adds an OR condition that checks whether the given column is not inside the given values.
// Column names are validated to prevent SQL injection.
//
// Example:
//
//	Model[User]().OrWhereNotIn("status", []string{"active", "inactive"})
func (m *Model[T]) OrWhereNotIn(column string, args []any) *Model[T] {
	if err := validateColumnIdentifier(column); err != nil {
		m.buildErr = fmt.Errorf("zorm: OrWhereNotIn: invalid column %q: %w", column, err)
		return m
	}
	condition, err := newInCondition(column, args, true, m.effectiveDialect())
	if err != nil {
		m.buildErr = fmt.Errorf("zorm: OrWhereNotIn: %w", err)
		return m
	}
	m.wheres = append(m.wheres, "OR "+inConditionMarker)
	m.args = append(m.args, condition)
	return m
}

// OrderBy adds an ORDER BY clause.
// Column names and the direction are validated to prevent SQL injection.
// Returns the model with buildErr set if either is invalid; the error is
// surfaced when a terminal method (Get, First, etc.) is called.
func (m *Model[T]) OrderBy(column, direction string) *Model[T] {
	if err := validateColumnIdentifier(column); err != nil {
		m.buildErr = fmt.Errorf("zorm: OrderBy: invalid column %q: %w", column, err)
		return m
	}
	// Validate direction is only ASC or DESC
	dir := strings.ToUpper(strings.TrimSpace(direction))
	if dir != "ASC" && dir != "DESC" {
		m.buildErr = fmt.Errorf("zorm: OrderBy: invalid direction %q: %w", direction, ErrInvalidColumnName)
		return m
	}

	sb := GetStringBuilder()
	sb.WriteString(column)
	sb.WriteByte(' ')
	sb.WriteString(dir)
	m.orderBys = append(m.orderBys, sb.String())
	PutStringBuilder(sb)
	return m
}

// GroupBy adds a GROUP BY clause.
// Column names are validated to prevent SQL injection.
func (m *Model[T]) GroupBy(columns ...string) *Model[T] {
	for _, col := range columns {
		if err := validateColumnIdentifier(col); err != nil {
			m.buildErr = fmt.Errorf("zorm: GroupBy: invalid column %q: %w", col, err)
			return m
		}
		m.groupBys = append(m.groupBys, sqlColumn(col))
	}
	return m
}

// GroupByRollup adds a GROUP BY ROLLUP clause.
// Column names are validated to prevent SQL injection.
func (m *Model[T]) GroupByRollup(columns ...string) *Model[T] {
	var validCols []string
	for _, col := range columns {
		if err := validateColumnIdentifier(col); err != nil {
			m.buildErr = fmt.Errorf("zorm: GroupByRollup: invalid column %q: %w", col, err)
			return m
		}
		validCols = append(validCols, sqlColumn(col))
	}
	if len(validCols) > 0 {
		sb := GetStringBuilder()
		sb.WriteString("ROLLUP (")
		sb.WriteString(strings.Join(validCols, ", "))
		sb.WriteByte(')')
		m.groupBys = append(m.groupBys, sb.String())
		PutStringBuilder(sb)
	}
	return m
}

// GroupByCube adds a GROUP BY CUBE clause.
// Column names are validated to prevent SQL injection.
func (m *Model[T]) GroupByCube(columns ...string) *Model[T] {
	var validCols []string
	for _, col := range columns {
		if err := validateColumnIdentifier(col); err != nil {
			m.buildErr = fmt.Errorf("zorm: GroupByCube: invalid column %q: %w", col, err)
			return m
		}
		validCols = append(validCols, sqlColumn(col))
	}
	if len(validCols) > 0 {
		sb := GetStringBuilder()
		sb.WriteString("CUBE (")
		sb.WriteString(strings.Join(validCols, ", "))
		sb.WriteByte(')')
		m.groupBys = append(m.groupBys, sb.String())
		PutStringBuilder(sb)
	}
	return m
}

// GroupByGroupingSets adds a GROUP BY GROUPING SETS clause.
// Each slice in sets represents a grouping set.
// Empty slice represents empty grouping set ().
// Column names are validated to prevent SQL injection.
func (m *Model[T]) GroupByGroupingSets(sets ...[]string) *Model[T] {
	var setStrings []string
	for _, set := range sets {
		if len(set) == 0 {
			setStrings = append(setStrings, "()")
		} else {
			var validCols []string
			for _, col := range set {
				if err := validateColumnIdentifier(col); err != nil {
					m.buildErr = fmt.Errorf("zorm: GroupByGroupingSets: invalid column %q: %w", col, err)
					return m
				}
				validCols = append(validCols, sqlColumn(col))
			}
			if len(validCols) > 0 {
				setSb := GetStringBuilder()
				setSb.WriteByte('(')
				setSb.WriteString(strings.Join(validCols, ", "))
				setSb.WriteByte(')')
				setStrings = append(setStrings, setSb.String())
				PutStringBuilder(setSb)
			}
		}
	}
	if len(setStrings) > 0 {
		sb := GetStringBuilder()
		sb.WriteString("GROUPING SETS (")
		sb.WriteString(strings.Join(setStrings, ", "))
		sb.WriteByte(')')
		m.groupBys = append(m.groupBys, sb.String())
		PutStringBuilder(sb)
	}
	return m
}

// Having adds a HAVING clause (used with GROUP BY).
// The query string is validated to prevent SQL injection by checking for dangerous patterns.
// Use parameterized values (?) for user input.
//
// SECURITY WARNING: While ValidateRawQuery prevents traditional SQL injection attacks,
// it cannot prevent logical injection (e.g., "COUNT(*) > ? OR 1=1"). The query parameter
// should be a trusted constant expression. DO NOT pass unsanitized user input directly.
//
// Safe example:
//
//	Having("COUNT(*) > ?", 5)
//	Having("SUM(amount) >= ?", 1000)
//
// Example: Having("COUNT(*) > ?", 5)
func (m *Model[T]) Having(query string, args ...any) *Model[T] {
	// Validate query to prevent SQL injection
	if err := ValidateRawQuery(query); err != nil {
		m.buildErr = fmt.Errorf("zorm: Having: invalid expression %q: %w", query, err)
		return m
	}

	query = normalizeHaving(query, len(args))
	m.havings = append(m.havings, query)
	m.havingArgs = append(m.havingArgs, args...)
	return m
}

// normalizeHaving shares shorthand handling between the model and scalar builders.
func normalizeHaving(query string, argCount int) string {
	if argCount == 0 || strings.Contains(query, "?") {
		return query
	}
	trimmed := strings.TrimSpace(query)
	// Match word operators as tokens. Identifiers like origin and axis
	// happen to end with IN and IS.
	fields := strings.Fields(trimmed)
	if len(fields) > 1 {
		last := fields[len(fields)-1]
		if len(fields) == 2 || len(fields) == 3 && (strings.EqualFold(fields[1], "IS") || strings.EqualFold(fields[1], "NOT")) {
			trimmed = sqlColumn(fields[0]) + trimmed[len(fields[0]):]
		}
		switch strings.ToUpper(last) {
		case "IN":
			var sb strings.Builder
			sb.WriteString(trimmed)
			sb.WriteString(" (")
			writePlaceholders(&sb, argCount)
			sb.WriteByte(')')
			return sb.String()
		case "LIKE", "ILIKE", "IS":
			return trimmed + " ?"
		case "NOT":
			if strings.EqualFold(fields[len(fields)-2], "IS") {
				return trimmed + " ?"
			}
		}
	}
	if strings.HasSuffix(trimmed, "=") || strings.HasSuffix(trimmed, ">") || strings.HasSuffix(trimmed, "<") {
		return trimmed + " ?"
	}
	return sqlColumn(trimmed) + " = ?"
}

// writeHavingClause keeps each chained expression subject to every other clause.
func writeHavingClause(sb *strings.Builder, havings []string) {
	if len(havings) == 0 {
		return
	}
	sb.WriteString(" HAVING ")
	if len(havings) == 1 {
		sb.WriteString(havings[0])
		return
	}
	sb.WriteByte('(')
	sb.WriteString(strings.Join(havings, ") AND ("))
	sb.WriteByte(')')
}

// Latest adds an ORDER BY column DESC clause. Defaults to "created_at".
func (m *Model[T]) Latest(columns ...string) *Model[T] {
	col := "created_at"
	if len(columns) > 0 {
		col = columns[0]
	}
	return m.OrderBy(col, "DESC")
}

// Oldest adds an ORDER BY column ASC clause. Defaults to "created_at".
func (m *Model[T]) Oldest(columns ...string) *Model[T] {
	col := "created_at"
	if len(columns) > 0 {
		col = columns[0]
	}
	return m.OrderBy(col, "ASC")
}

// Limit sets the LIMIT clause.
func (m *Model[T]) Limit(n int) *Model[T] {
	m.limit = n
	return m
}

// Offset sets the OFFSET clause.
func (m *Model[T]) Offset(n int) *Model[T] {
	m.offset = n
	return m
}

// Scope applies a function to the query builder.
// Useful for reusable query logic (Scopes).
func (m *Model[T]) Scope(fn func(*Model[T]) *Model[T]) *Model[T] {
	return fn(m)
}

// PaginationResult holds pagination metadata and data.
type PaginationResult[T any] struct {
	Data        []*T  `json:"data"`
	Total       int64 `json:"total"`
	PerPage     int   `json:"per_page"`
	CurrentPage int   `json:"current_page"`
	LastPage    int   `json:"last_page"`
}

func paginationBounds(page, perPage int) (int, int, int, error) {
	page = max(page, 1)
	if perPage < 1 {
		perPage = 15
	}
	if page-1 > math.MaxInt/perPage {
		return 0, 0, 0, fmt.Errorf("zorm: %w: pagination offset overflows int for page %d and page size %d", ErrInvalidModel, page, perPage)
	}
	return page, perPage, (page - 1) * perPage, nil
}

// Paginate executes the query with pagination.
// Uses Clone() to avoid mutating the original query state.
// If page is less than 1, it defaults to 1.
// If perPage is less than 1, it defaults to 15.
func (m *Model[T]) Paginate(ctx context.Context, page, perPage int) (*PaginationResult[T], error) {
	page, perPage, offset, err := paginationBounds(page, perPage)
	if err != nil {
		return nil, err
	}

	total, err := m.Count(ctx)
	if err != nil {
		return nil, err
	}

	// Clone to avoid mutating the original model's limit/offset
	q := m.Clone()
	q.limit = perPage
	q.offset = offset

	data, err := q.Get(ctx)
	if err != nil {
		return nil, err
	}

	lastPage := int(total) / perPage
	if int(total)%perPage != 0 {
		lastPage++
	}

	if lastPage == 0 {
		lastPage = 1
	}

	return &PaginationResult[T]{
		Data:        data,
		Total:       total,
		PerPage:     perPage,
		CurrentPage: page,
		LastPage:    lastPage,
	}, nil
}

// SimplePaginate executes the query with pagination but skips the count query.
// Uses Clone() to avoid mutating the original query state.
// Use this when you don't need the total count (e.g., "Load More" buttons).
// This is ~2x faster than Paginate() since it only runs 1 query.
// If page is less than 1, it defaults to 1.
// If perPage is less than 1, it defaults to 15.
func (m *Model[T]) SimplePaginate(ctx context.Context, page, perPage int) (*PaginationResult[T], error) {
	if err := m.GetBuildErr(); err != nil {
		return nil, err
	}
	if err := m.validateDerivedRead(); err != nil {
		return nil, err
	}
	page, perPage, offset, err := paginationBounds(page, perPage)
	if err != nil {
		return nil, err
	}

	// Clone to avoid mutating the original model's limit/offset
	q := m.Clone()
	q.limit = perPage
	q.offset = offset

	data, err := q.Get(ctx)
	if err != nil {
		return nil, err
	}

	return &PaginationResult[T]{
		Data:        data,
		Total:       -1, // -1 indicates count was skipped
		PerPage:     perPage,
		CurrentPage: page,
		LastPage:    -1, // indicates total was skipped
	}, nil
}

// whereHasOuterReferenceMarker is resolved against the executing builder's table.
// Nested constraint extraction resolves its own marker before embedding the SQL.
const whereHasOuterReferenceMarker = "\x00zorm_wherehas_outer\x00"

// WhereHas adds a WHERE EXISTS clause for a relation.
// MorphTo is unsupported and returns a deferred ErrInvalidRelation.
// Constraints may contain WHERE predicates, ordering, and a positive limit.
// Raw SQL, joins, CTEs, grouping, HAVING, and offsets are rejected rather than
// silently discarded from the correlated subquery.
func (m *Model[T]) WhereHas(relation string, callback any) *Model[T] {
	return m.whereHasInternal(relation, callback)
}

func (m *Model[T]) whereHasInternal(relation string, subQuery any) *Model[T] {
	// A pointer's method set includes both pointer and value receivers.
	// Looking up the bound method directly handles both without a second
	// type lookup or an unreachable receiver-conversion fallback.
	parent := reflect.New(reflect.TypeFor[T]())
	methodVal := parent.MethodByName(relation)
	if !methodVal.IsValid() {
		methodVal = parent.MethodByName(relation + "Relation")
	}
	if !methodVal.IsValid() {
		m.buildErr = WrapRelationError(relation, m.modelInfo.Type.Name(), ErrRelationNotFound)
		return m
	}
	relConfig, err := callRelationConfig(methodVal, relation, m.modelInfo.Type.Name())
	if err != nil {
		m.buildErr = err
		return m
	}

	return m.applyWhereHas([]reflect.Value{reflect.ValueOf(relConfig)}, subQuery, relation)
}

func (m *Model[T]) applyWhereHas(retVals []reflect.Value, subQuery any, relation string) *Model[T] {
	if len(retVals) != 1 {
		m.buildErr = ErrInvalidRelation
		return m
	}

	relConfig := retVals[0].Interface()
	rel, ok := relConfig.(Relation)
	if !ok || rel.RelationType() == RelationMorphTo || rel.NewRelated() == nil {
		m.buildErr = fmt.Errorf("zorm: %w: unsupported WhereHas relation %T", ErrInvalidRelation, relConfig)
		return m
	}

	// 2. Determine foreign key
	valConfig := reflect.ValueOf(relConfig)
	if valConfig.Kind() == reflect.Ptr {
		valConfig = valConfig.Elem()
	}
	configString := func(name string) string {
		field := valConfig.FieldByName(name)
		if field.IsValid() && field.Kind() == reflect.String {
			return field.String()
		}
		return ""
	}

	// 3. Get related model info
	relatedPtr := rel.NewRelated()
	relatedType := reflect.TypeOf(relatedPtr).Elem()
	relatedInfo := ParseModelType(relatedType)

	// Extract Table Override
	var relTable string
	if overrider, ok := relConfig.(TableOverrider); ok {
		relTable = overrider.GetOverrideTable()
	} else {
		relTable = configString("Table")
	}
	tableName := relatedInfo.TableName
	if relTable != "" {
		tableName = relTable
	}

	// Self-relations need a separate name for the child scope. Keep the
	// callback model in that scope too, so nested WhereHas remains correlated.
	outerReference := tableReference(m.TableName())
	relatedReference := tableReference(tableName)
	if strings.EqualFold(relatedReference, outerReference) {
		// Replace an existing alias instead of appending a second AS clause.
		tableName = strings.TrimSpace(tableName)
		if relatedReference != tableName {
			tableName = strings.TrimSpace(strings.TrimSuffix(tableName, relatedReference))
			if strings.HasSuffix(strings.ToUpper(tableName), " AS") {
				tableName = strings.TrimSpace(tableName[:len(tableName)-3])
			}
		}
		relatedReference = "zorm_related"
		for strings.EqualFold(relatedReference, outerReference) {
			relatedReference += "_"
		}
		tableName += " AS " + relatedReference
	}

	// 4. Build EXISTS subquery using each relation's key direction.
	localKey := configString("LocalKey")
	if localKey == "" {
		localKey = m.modelInfo.PrimaryKey
	}
	foreignKey := configString("ForeignKey")
	if foreignKey == "" {
		foreignKey = ToSnakeCase(m.modelInfo.Type.Name()) + "_id"
	}
	var correlation string
	var relationArgs []any
	scopeTables := []string{relatedReference}
	switch rel.RelationType() {
	case RelationHasOne, RelationHasMany:
		correlation = relatedReference + "." + sqlColumn(foreignKey) + " = " + whereHasOuterReferenceMarker + "." + sqlColumn(localKey)
	case RelationBelongsTo:
		foreignKey = configString("ForeignKey")
		if foreignKey == "" {
			foreignKey = ToSnakeCase(strings.TrimSuffix(relation, "Relation")) + "_id"
		}
		ownerKey := configString("OwnerKey")
		if ownerKey == "" {
			ownerKey = relatedInfo.PrimaryKey
		}
		correlation = relatedReference + "." + sqlColumn(ownerKey) + " = " + whereHasOuterReferenceMarker + "." + sqlColumn(foreignKey)
	case RelationBelongsToMany:
		pivot := configString("PivotTable")
		relatedKey := configString("RelatedKey")
		if relatedKey == "" {
			relatedKey = ToSnakeCase(relatedType.Name()) + "_id"
		}
		relatedPK := configString("RelatedPK")
		if relatedPK == "" {
			relatedPK = relatedInfo.PrimaryKey
		}
		for _, key := range []string{pivot, foreignKey, relatedKey, relatedPK, localKey} {
			if err := validateColumnIdentifier(key); err != nil {
				m.buildErr = err
				return m
			}
		}
		pivotAlias := "zorm_pivot"
		for pivotAlias == outerReference || pivotAlias == relatedReference {
			pivotAlias += "_"
		}
		scopeTables = append(scopeTables, pivotAlias)
		correlation = "EXISTS (SELECT 1 FROM " + pivot + " AS " + pivotAlias + " WHERE " + pivotAlias + "." + sqlColumn(foreignKey) + " = " + whereHasOuterReferenceMarker + "." + sqlColumn(localKey) + " AND " + pivotAlias + "." + sqlColumn(relatedKey) + " = " + relatedReference + "." + sqlColumn(relatedPK) + ")"
	case RelationMorphOne, RelationMorphMany:
		id, kind := configString("ID"), configString("Type")
		if err := validateColumnIdentifier(id); err != nil {
			m.buildErr = err
			return m
		}
		if err := validateColumnIdentifier(kind); err != nil {
			m.buildErr = err
			return m
		}
		correlation = relatedReference + "." + sqlColumn(id) + " = " + whereHasOuterReferenceMarker + "." + sqlColumn(m.modelInfo.PrimaryKey) + " AND " + relatedReference + "." + sqlColumn(kind) + " = ?"
		relationArgs = append(relationArgs, m.modelInfo.MorphType)
	default:
		m.buildErr = ErrInvalidRelation
		return m
	}
	var sb strings.Builder
	sb.WriteString("EXISTS (SELECT 1 FROM ")
	sb.WriteString(tableName)
	sb.WriteString(" WHERE ")
	sb.WriteString(correlation)

	// 5. Apply additional constraints from callback
	if subQuery != nil {
		var constraints []string
		var args []any
		var err error

		// Check if it's a function
		fnVal := reflect.ValueOf(subQuery)
		if fnVal.Kind() == reflect.Func {
			// Create a new model for the related type
			relatedModel := rel.NewModel(m.ctx, m.db)
			if relatedModel != nil {
				if relatedReference != relatedInfo.TableName {
					if table := reflect.ValueOf(relatedModel).MethodByName("Table"); table.IsValid() {
						table.Call([]reflect.Value{reflect.ValueOf(relatedReference)})
					}
				}
				if fnVal.IsNil() || fnVal.Type().NumIn() != 1 || fnVal.Type().NumOut() != 0 ||
					!reflect.TypeOf(relatedModel).AssignableTo(fnVal.Type().In(0)) {
					m.buildErr = fmt.Errorf("zorm: %w: WhereHas callback must accept the related model and return no values", ErrInvalidRelation)
					return m
				}
				fnVal.Call([]reflect.Value{reflect.ValueOf(relatedModel)})
				// Extract constraints from the populated model
				constraints, args, err = extractQueryConstraints(relatedModel)
			}
		} else {
			constraints, args, err = extractQueryConstraints(subQuery)
		}

		if err != nil {
			m.buildErr = err
			return m
		}
		if len(constraints) > 0 {
			// Keep every callback OR branch subject to the parent correlation.
			sb.WriteString(" AND (")
			writeWhereConditions(&sb, constraints)
			sb.WriteByte(')')
			relationArgs = append(relationArgs, args...)
		}
	}

	m.args = append(m.args, relationArgs...)
	sb.WriteString(")")
	m.wheres = append(m.wheres, "AND "+sb.String())
	m.whereHasTables = append(m.whereHasTables, scopeTables...)

	return m
}

// validateWhereHasConstraints rejects scopes the WHERE-only extractor cannot preserve.
func (m *Model[T]) validateWhereHasConstraints() error {
	if m.rawQuery != "" || len(m.joins) > 0 || len(m.ctes) > 0 ||
		len(m.groupBys) > 0 || len(m.havings) > 0 || m.offset > 0 {
		return fmt.Errorf("zorm: %w: WhereHas constraints cannot include Raw, JOIN, CTE, GROUP BY, HAVING, or OFFSET", ErrInvalidModel)
	}
	return nil
}

// extractQueryConstraints extracts predicates from a compatible builder.
// Unsupported inputs must not silently turn a filtered relation into EXISTS.
func extractQueryConstraints(query any) ([]string, []any, error) {
	if query == nil {
		return nil, nil, nil
	}
	value := reflect.ValueOf(query)
	if value.Kind() == reflect.Pointer && value.IsNil() {
		return nil, nil, fmt.Errorf("zorm: %w: WhereHas requires a non-nil constraint builder", ErrInvalidRelation)
	}
	constraints, ok := query.(interface {
		GetWheres() []string
		GetArgs() []any
	})
	if !ok {
		return nil, nil, fmt.Errorf("zorm: %w: unsupported WhereHas constraint type %T", ErrInvalidRelation, query)
	}

	if builder, ok := query.(interface{ GetBuildErr() error }); ok {
		if err := builder.GetBuildErr(); err != nil {
			return nil, nil, err
		}
	}
	if builder, ok := query.(interface{ validateWhereHasConstraints() error }); ok {
		if err := builder.validateWhereHasConstraints(); err != nil {
			return nil, nil, err
		}
	}

	if builder, ok := query.(interface{ rawPredicates() ([]string, []any) }); ok {
		wheres, args := builder.rawPredicates()
		return wheres, args, nil
	}
	return constraints.GetWheres(), constraints.GetArgs(), nil
}

// GetWheres returns the where clauses.
func (m *Model[T]) GetWheres() []string {
	wheres, _, _ := resolveInConditions(m.wheres, m.args, m.effectiveDialect())
	return resolveWhereHasReferences(wheres, tableReference(m.TableName()))
}

// GetArgs returns the WHERE arguments, matching the clauses returned by GetWheres.
func (m *Model[T]) GetArgs() []any {
	_, args, _ := resolveInConditions(m.wheres, m.args, m.effectiveDialect())
	return args
}

func (m *Model[T]) rawPredicates() ([]string, []any) {
	return resolveWhereHasReferences(m.wheres, tableReference(m.TableName())), m.args
}

func resolveWhereHasReferences(wheres []string, reference string) []string {
	var resolved []string
	for i, where := range wheres {
		if !strings.Contains(where, whereHasOuterReferenceMarker) {
			continue
		}
		if resolved == nil {
			resolved = append([]string(nil), wheres...)
		}
		resolved[i] = strings.ReplaceAll(where, whereHasOuterReferenceMarker, reference)
	}
	if resolved != nil {
		return resolved
	}
	return wheres
}

// GetOrderBys returns the order by clauses.
func (m *Model[T]) GetOrderBys() []string {
	return m.orderBys
}

// GetLimit returns the limit value.
func (m *Model[T]) GetLimit() int {
	return m.limit
}

// GetBuildErr returns the accumulated builder validation error, if any.
//
// It exists for the same reason as the getters above: a relation callback's
// state is read back through this interface, and without it a validation
// failure inside a WithCallback callback would be invisible to the loader — the
// rejected condition would be dropped and the relation would load every child.
func (m *Model[T]) GetBuildErr() error {
	return m.getBuildErrForDialect(m.effectiveDialect())
}

func (m *Model[T]) getBuildErrForDialect(dialect Dialect) error {
	if m.buildErr != nil {
		return m.buildErr
	}
	for _, table := range m.whereHasTables {
		if strings.EqualFold(tableReference(m.TableName()), table) {
			return fmt.Errorf("zorm: %w: table reference %q shadows an existing WhereHas scope; set Table before WhereHas for this alias", ErrInvalidModel, table)
		}
	}
	if err := validateInConditions(m.args, dialect); err != nil {
		return err
	}
	// CTE builders remain mutable after attachment. Check them at execution
	// time as well, including CTEs nested inside other CTE builders.
	for _, cte := range m.ctes {
		if builder, ok := cte.Query.(interface{ getBuildErrForDialect(Dialect) error }); ok {
			if err := builder.getBuildErrForDialect(dialect); err != nil {
				return fmt.Errorf("zorm: WithCTE %q: %w", cte.Name, err)
			}
		} else if builder, ok := cte.Query.(interface{ GetBuildErr() error }); ok {
			if err := builder.GetBuildErr(); err != nil {
				return fmt.Errorf("zorm: WithCTE %q: %w", cte.Name, err)
			}
		}
	}
	return nil
}

// Join adds an INNER JOIN clause.
// Both table and column names are validated to prevent SQL injection.
// Returns the model with buildErr set on invalid input; the error is surfaced
// when a terminal method (Get, First, etc.) is called.
//
// Example:
//
//	New[Order]().Join("users", "orders.user_id", "=", "users.id").Get(ctx)
func (m *Model[T]) Join(table, col1, op, col2 string) *Model[T] {
	return m.addJoin("INNER JOIN", table, col1, op, col2)
}

// LeftJoin adds a LEFT JOIN clause.
// Returns all rows from the left table and matching rows from the right table.
// Column names are validated to prevent SQL injection.
func (m *Model[T]) LeftJoin(table, col1, op, col2 string) *Model[T] {
	return m.addJoin("LEFT JOIN", table, col1, op, col2)
}

// RightJoin adds a RIGHT JOIN clause.
// Returns all rows from the right table and matching rows from the left table.
// Column names are validated to prevent SQL injection.
func (m *Model[T]) RightJoin(table, col1, op, col2 string) *Model[T] {
	return m.addJoin("RIGHT JOIN", table, col1, op, col2)
}

// CrossJoin adds a CROSS JOIN clause, producing a Cartesian product of both tables.
// No ON condition is required.
// Table name is validated to prevent SQL injection.
func (m *Model[T]) CrossJoin(table string) *Model[T] {
	if err := ValidateColumnName(table); err != nil {
		m.buildErr = fmt.Errorf("zorm: CrossJoin: invalid table %q: %w", table, err)
		return m
	}
	m.joins = append(m.joins, joinClause{joinType: "CROSS JOIN", table: table})
	return m
}

// addJoin is the shared implementation for Join, LeftJoin, and RightJoin.
func (m *Model[T]) addJoin(joinType, table, col1, op, col2 string) *Model[T] {
	if err := ValidateColumnName(table); err != nil {
		m.buildErr = fmt.Errorf("zorm: %s: invalid table %q: %w", joinType, table, err)
		return m
	}
	if err := validateColumnIdentifier(col1); err != nil {
		m.buildErr = fmt.Errorf("zorm: %s: invalid column %q: %w", joinType, col1, err)
		return m
	}
	if err := validateColumnIdentifier(col2); err != nil {
		m.buildErr = fmt.Errorf("zorm: %s: invalid column %q: %w", joinType, col2, err)
		return m
	}
	if !isValidOperator(op) {
		m.buildErr = fmt.Errorf("zorm: %s: invalid operator %q; use one of =, >, <, >=, <=, <>, !=", joinType, op)
		return m
	}
	m.joins = append(m.joins, joinClause{
		joinType: joinType,
		table:    table,
		col1:     col1,
		op:       op,
		col2:     col2,
	})
	return m
}

// With adds relations to eager load.
// Multiple relation names can be specified, including nested relations.
//
// Examples:
//
//	With("Posts")                    // Single relation
//	With("Posts", "Comments")        // Multiple relations
//	With("Posts.Comments")           // Nested relation
func (m *Model[T]) With(relations ...string) *Model[T] {
	m.relations = append(m.relations, relations...)
	return m
}

// WithCallback adds a relation with a callback to apply constraints.
// The callback receives a query builder for the related model and can apply
// filters, ordering, limits, etc.
//
// Example:
//
//	WithCallback("Posts", func(q *Model[Post]) {
//	    q.Where("published", true).OrderBy("created_at", "DESC").Limit(10)
//	})
func (m *Model[T]) WithCallback(relation string, callback any) *Model[T] {
	if m.relationCallbacks == nil {
		m.relationCallbacks = make(map[string]any)
	}
	m.relations = append(m.relations, relation)
	m.relationCallbacks[strings.SplitN(relation, ":", 2)[0]] = callback
	return m
}

// WithMorph adds a polymorphic relation to eager load with type-specific constraints.
// typeMap: map[string][]string{"events": {"Calendar"}, "posts": {"Author"}}
func (m *Model[T]) WithMorph(relation string, typeMap map[string][]string) *Model[T] {
	if m.morphRelations == nil {
		m.morphRelations = make(map[string]map[string][]string)
	}
	m.relations = append(m.relations, relation)
	m.morphRelations[relation] = typeMap
	return m
}

// WithCTE adds a Common Table Expression (CTE) to the query.
// query can be a string or a *Model[T].
// CTE names are validated to prevent SQL injection.
func (m *Model[T]) WithCTE(name string, query any) *Model[T] {
	// Validate CTE name to prevent SQL injection
	if err := validateColumnIdentifier(name); err != nil {
		m.buildErr = fmt.Errorf("zorm: WithCTE: invalid name %q: %w", name, err)
		return m
	}

	m.ctes = append(m.ctes, CTE{
		Name:  name,
		Query: query,
	})
	return m
}

// Lock adds a locking clause to the SELECT query.
// Common modes: "UPDATE", "NO KEY UPDATE", "SHARE", "KEY SHARE"
// This will generate: SELECT ... FOR [mode]
// Lock modes are validated against a whitelist to prevent SQL injection.
// Outside a transaction, locking reads use the resolver's primary.
func (m *Model[T]) Lock(mode string) *Model[T] {
	// Validate lock mode to prevent SQL injection
	normalizedMode := strings.ToUpper(strings.TrimSpace(mode))
	if !validLockModes[normalizedMode] {
		m.buildErr = fmt.Errorf("zorm: Lock: invalid mode %q: %w", mode, ErrInvalidColumnName)
		return m
	}
	m.lockMode = normalizedMode
	return m
}

// WhereFullText adds a full-text search condition using tsvector and tsquery.
// Uses default 'english' configuration and plainto_tsquery for user-friendly search.
// Column names are validated to prevent SQL injection.
// Example: WhereFullText("content", "search terms")
// Generates: WHERE to_tsvector('english', content) @@ plainto_tsquery('english', ?)
func (m *Model[T]) WhereFullText(column, searchText string) *Model[T] {
	if err := validateColumnIdentifier(column); err != nil {
		m.buildErr = fmt.Errorf("zorm: WhereFullText: invalid column %q: %w", column, err)
		return m
	}

	sb := GetStringBuilder()
	sb.WriteString("AND to_tsvector('english', ")
	sb.WriteString(sqlColumn(column))
	sb.WriteString(") @@ plainto_tsquery('english', ?)")
	m.wheres = append(m.wheres, sb.String())
	PutStringBuilder(sb)
	m.args = append(m.args, searchText)
	return m
}

// WhereFullTextWithConfig adds a full-text search condition with a custom text search configuration.
// Column names and config are validated to prevent SQL injection.
// Example: WhereFullTextWithConfig("content", "search terms", "spanish")
// Generates: WHERE to_tsvector('spanish', content) @@ plainto_tsquery('spanish', ?)
func (m *Model[T]) WhereFullTextWithConfig(column, searchText, config string) *Model[T] {
	if err := validateColumnIdentifier(column); err != nil {
		m.buildErr = fmt.Errorf("zorm: WhereFullTextWithConfig: invalid column %q: %w", column, err)
		return m
	}
	if err := validateColumnIdentifier(config); err != nil {
		m.buildErr = fmt.Errorf("zorm: WhereFullTextWithConfig: invalid config %q: %w", config, err)
		return m
	}

	sb := GetStringBuilder()
	sb.WriteString("AND to_tsvector('")
	sb.WriteString(config)
	sb.WriteString("', ")
	sb.WriteString(sqlColumn(column))
	sb.WriteString(") @@ plainto_tsquery('")
	sb.WriteString(config)
	sb.WriteString("', ?)")
	m.wheres = append(m.wheres, sb.String())
	PutStringBuilder(sb)
	m.args = append(m.args, searchText)
	return m
}

// WhereTsVector adds a full-text search condition on a pre-computed tsvector column.
// This is more efficient when you have an indexed tsvector column.
// Column names are validated to prevent SQL injection.
// Example: WhereTsVector("search_vector", "fat & rat")
// Generates: WHERE search_vector @@ to_tsquery('english', ?)
func (m *Model[T]) WhereTsVector(tsvectorColumn, tsquery string) *Model[T] {
	if err := validateColumnIdentifier(tsvectorColumn); err != nil {
		m.buildErr = fmt.Errorf("zorm: WhereTsVector: invalid column %q: %w", tsvectorColumn, err)
		return m
	}

	sb := GetStringBuilder()
	sb.WriteString("AND ")
	sb.WriteString(sqlColumn(tsvectorColumn))
	sb.WriteString(" @@ to_tsquery('english', ?)")
	m.wheres = append(m.wheres, sb.String())
	PutStringBuilder(sb)
	m.args = append(m.args, tsquery)

	return m
}

// WherePhraseSearch adds an exact phrase search condition.
// Uses phraseto_tsquery which preserves word order.
// Column names are validated to prevent SQL injection.
// Example: WherePhraseSearch("content", "fat cat")
// Generates: WHERE to_tsvector('english', content) @@ phraseto_tsquery('english', ?)
func (m *Model[T]) WherePhraseSearch(column, phrase string) *Model[T] {
	if err := validateColumnIdentifier(column); err != nil {
		m.buildErr = fmt.Errorf("zorm: WherePhraseSearch: invalid column %q: %w", column, err)
		return m
	}

	sb := GetStringBuilder()
	sb.WriteString("AND to_tsvector('english', ")
	sb.WriteString(sqlColumn(column))
	sb.WriteString(") @@ phraseto_tsquery('english', ?)")
	m.wheres = append(m.wheres, sb.String())
	PutStringBuilder(sb)
	m.args = append(m.args, phrase)

	return m
}

// UsePrimary forces the next query to use the primary database connection.
// This is useful when you need to read from primary for consistency,
// such as immediately after a write operation.
// Example: m.UsePrimary().Get()
func (m *Model[T]) UsePrimary() *Model[T] {
	m.forcePrimary = true
	m.forceReplica = -1
	return m
}

// UseReplica forces the next query to use a specific replica by index.
// This is useful for testing or when you want to target a specific replica.
// Example: m.UseReplica(0).Get()
func (m *Model[T]) UseReplica(index int) *Model[T] {
	m.forcePrimary = false
	m.forceReplica = index
	return m
}

// Print returns the SQL query and arguments that would be executed without running it.
// This is useful for debugging and logging the generated SQL.
// Example:
//
//	sql, args := m.Where("status", "active").Limit(10).Print()
//	fmt.Println(sql, args)
//
// Output: "SELECT * FROM users WHERE status = $1 LIMIT 10" [active]
func (m *Model[T]) Print() (string, []any) {
	var query string
	var args []any

	// If raw query is set, return it
	if m.rawQuery != "" {
		query = m.rawQuery
		args = m.rawArgs
	} else {
		// Otherwise, build the SELECT query
		query, args = m.buildSelectQuery()
	}

	return m.effectiveDialect().rebind(query), args
}

// Exclude excludes columns from Update and Save operations.
// Column names refer to database columns. Repeated calls add to the exclusions.
// Excluded changes remain dirty so they can be saved through another model.
//
// Example:
//
//	err := model.Exclude("phone_number", "address").Update(ctx, user)
//	// Updates all fields EXCEPT phone_number and address
//	err = model.Exclude("email").Save(ctx, user)
//	// Saves dirty fields EXCEPT phone_number, address, and email
func (m *Model[T]) Exclude(columns ...string) *Model[T] {
	if m.excludedColumns == nil {
		m.excludedColumns = make(map[string]bool)
	}
	for _, col := range columns {
		m.excludedColumns[col] = true
	}
	return m
}

// rebind rewrites `?` placeholders to PostgreSQL `$N` form while preserving
// every syntactic context where a `?` is NOT a placeholder:
//
//   - single-quoted strings: 'text', with ” as an in-string escape
//   - PostgreSQL escape strings: E'text', with backslash escapes
//   - double-quoted identifiers: "col", with "" as an in-string escape
//   - SQLite backtick and bracket identifiers
//   - dollar-quoted strings: $$body$$ and $tag$body$tag$
//   - line comments: -- to end of line
//   - block comments: /* ... */, with Postgres-style nesting
//
// Two escape conventions are honored to let users write Raw() queries that
// use PostgreSQL's JSON operators (which collide with `?`):
//
//   - `??`  → emits a single literal `?` (escape for the JSON `?` operator)
//   - `?|`  → emitted verbatim (JSON "any key exists" operator)
//   - `?&`  → emitted verbatim (JSON "all keys exist" operator)
//
// Every other unquoted `?` is replaced with `$N` where N is a running counter.
func (dialect Dialect) rebind(query string) string {
	sb := GetStringBuilder()
	defer PutStringBuilder(sb)
	sb.Grow(len(query) + 16)

	n := 0
	i := 0
	for i < len(query) {
		c := query[i]
		switch {
		case c == '\'':
			escapeString := i > 0 && (query[i-1] == 'E' || query[i-1] == 'e')
			if escapeString && i > 1 {
				previous := query[i-2]
				escapeString = !isIdentCont(previous) && previous != '$' && previous < 0x80
			}
			sb.WriteByte('\'')
			i++
			for i < len(query) {
				if escapeString && query[i] == '\\' && i+1 < len(query) {
					sb.WriteString(query[i : i+2])
					i += 2
					continue
				}
				if query[i] == '\'' {
					sb.WriteByte('\'')
					i++
					if i < len(query) && query[i] == '\'' {
						sb.WriteByte('\'')
						i++
						continue
					}
					break
				}
				sb.WriteByte(query[i])
				i++
			}
		case c == '"' || dialect == DialectSQLite && (c == '`' || c == '['):
			end := c
			if c == '[' {
				end = ']'
			}
			sb.WriteByte(c)
			i++
			for i < len(query) {
				b := query[i]
				sb.WriteByte(b)
				i++
				if b == end {
					if end != ']' && i < len(query) && query[i] == end {
						sb.WriteByte(end)
						i++
						continue
					}
					break
				}
			}
		case c == '$' && i+1 < len(query) && isDollarQuoteStart(query, i):
			tag := dollarQuoteTag(query, i)
			sb.WriteString(tag)
			i += len(tag)
			for i < len(query) {
				if i+len(tag) <= len(query) && query[i:i+len(tag)] == tag {
					sb.WriteString(tag)
					i += len(tag)
					break
				}
				sb.WriteByte(query[i])
				i++
			}
		case c == '-' && i+1 < len(query) && query[i+1] == '-':
			for i < len(query) && query[i] != '\n' {
				sb.WriteByte(query[i])
				i++
			}
		case c == '/' && i+1 < len(query) && query[i+1] == '*':
			sb.WriteByte('/')
			sb.WriteByte('*')
			i += 2
			depth := 1
			for i < len(query) && depth > 0 {
				if i+1 < len(query) && query[i] == '/' && query[i+1] == '*' {
					sb.WriteByte('/')
					sb.WriteByte('*')
					i += 2
					depth++
					continue
				}
				if i+1 < len(query) && query[i] == '*' && query[i+1] == '/' {
					sb.WriteByte('*')
					sb.WriteByte('/')
					i += 2
					depth--
					continue
				}
				sb.WriteByte(query[i])
				i++
			}
		case c == '?':
			if i+1 < len(query) {
				switch query[i+1] {
				case '?':
					sb.WriteByte('?')
					i += 2
					continue
				case '|', '&':
					sb.WriteByte('?')
					sb.WriteByte(query[i+1])
					i += 2
					continue
				}
			}
			n++
			sb.WriteByte('$')
			sb.WriteString(strconv.Itoa(n))
			i++
		default:
			sb.WriteByte(c)
			i++
		}
	}

	// Clone to detach from the pooled builder's buffer.
	return strings.Clone(sb.String())
}

// isDollarQuoteStart reports whether query[i] begins a Postgres dollar-quoted
// string opener: `$$` or `$tag$` where tag matches [A-Za-z_][A-Za-z_0-9]*.
// It returns false for bare `$N` placeholder references.
func isDollarQuoteStart(query string, i int) bool {
	// PostgreSQL permits dollar signs within unquoted identifiers.
	if query[i] != '$' || i > 0 && (isIdentCont(query[i-1]) || query[i-1] == '$' || query[i-1] >= 0x80) {
		return false
	}
	j := i + 1
	if j < len(query) && query[j] == '$' {
		return true
	}
	if j >= len(query) || !isIdentStart(query[j]) {
		return false
	}
	for j < len(query) && isIdentCont(query[j]) {
		j++
	}
	return j < len(query) && query[j] == '$'
}

// dollarQuoteTag returns the opening tag for a dollar-quoted string starting
// at query[i]. Caller must have verified via isDollarQuoteStart.
func dollarQuoteTag(query string, i int) string {
	j := i + 1
	for j < len(query) && query[j] != '$' {
		j++
	}
	return query[i : j+1]
}

func isIdentStart(b byte) bool {
	return b == '_' || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
}

func isIdentCont(b byte) bool {
	return isIdentStart(b) || (b >= '0' && b <= '9')
}
