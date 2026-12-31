package zorm

import "strings"

// sqlColumn renders a column at the SQL boundary. Keep the unquoted name
// for schema lookups, dirty tracking and keyset pagination. Expressions and
// raw SQL are supplied by the caller and must retain their own quoting.
func sqlColumn(name string) string {
	i := strings.LastIndexByte(name, '.') + 1
	col := name[i:]
	// Reserved words in PostgreSQL or SQLite that cannot be used as bare
	// column names. A matched word contains no quotes or other punctuation.
	switch strings.ToLower(col) {
	case "add", "all", "alter", "analyse", "analyze", "and", "any", "array", "as", "asc", "asymmetric",
		"authorization", "autoincrement", "between", "binary", "both", "case", "cast", "check", "collate",
		"collation", "column", "commit", "concurrently", "constraint", "create", "cross", "current_catalog",
		"current_date", "current_role", "current_time", "current_timestamp", "current_user", "default",
		"deferrable", "delete", "desc", "distinct", "do", "drop", "else", "end", "escape", "except", "exists",
		"false", "fetch", "for", "foreign", "freeze", "from", "full", "grant", "group", "having", "ilike",
		"in", "index", "initially", "inner", "insert", "intersect", "into", "is", "isnull", "join", "lateral",
		"leading", "left", "like", "limit", "localtime", "localtimestamp", "natural", "not", "nothing",
		"notnull", "null", "offset", "on", "only", "or", "order", "outer", "overlaps", "placing", "primary",
		"raise", "references", "returning", "right", "select", "session_user", "set", "similar", "some",
		"symmetric", "system_user", "table", "tablesample", "then", "to", "trailing", "transaction", "true",
		"union", "unique", "update", "user", "using", "values", "variadic", "verbose", "when", "where",
		"window", "with":
		return name[:i] + `"` + col + `"`
	}
	return name
}

// Select also accepts standalone SQL expressions. A column with the same
// name as a literal can be selected explicitly as table.column.
func sqlProjection(expr string) string {
	switch strings.ToLower(expr) {
	case "true", "false", "null", "current_date", "current_time", "current_timestamp",
		"current_catalog", "current_role", "current_user", "session_user", "system_user", "localtime", "localtimestamp":
		return expr
	}
	return sqlColumn(expr)
}

func sqlColumns(columns []string, render func(string) string) string {
	var quoted []string
	for i, col := range columns {
		if sql := render(col); sql != col {
			if quoted == nil {
				quoted = append([]string(nil), columns...)
			}
			quoted[i] = sql
		}
	}
	if quoted != nil {
		columns = quoted
	}
	return strings.Join(columns, ", ")
}

func sqlOrderBy(orders []string) string {
	var sb strings.Builder
	for i, order := range orders {
		if i > 0 {
			sb.WriteString(", ")
		}
		col, _, _ := strings.Cut(order, " ")
		sb.WriteString(sqlColumn(col))
		sb.WriteString(order[len(col):])
	}
	return sb.String()
}
