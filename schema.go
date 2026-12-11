package zorm

import (
	"bytes"
	"container/list"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
)

// sbPool is a sync.Pool for strings.Builder to reduce allocations.
// Used by query building methods.
var sbPool = sync.Pool{
	New: func() interface{} {
		return &strings.Builder{}
	},
}

// GetStringBuilder retrieves a strings.Builder from the pool.
func GetStringBuilder() *strings.Builder {
	return sbPool.Get().(*strings.Builder)
}

// PutStringBuilder returns a strings.Builder to the pool after resetting it.
func PutStringBuilder(sb *strings.Builder) {
	sb.Reset()
	sbPool.Put(sb)
}

// writePlaceholders writes n question mark placeholders separated by commas to sb.
// Example: writePlaceholders(sb, 3) writes "?,?,?"
// This avoids allocating a []string slice for strings.Join.
func writePlaceholders(sb *strings.Builder, n int) {
	for i := 0; i < n; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteByte('?')
	}
}

// writePlaceholdersWithSeparator writes n question mark placeholders with a custom separator.
// Example: writePlaceholdersWithSeparator(sb, 3, ", ") writes "?, ?, ?"
func writePlaceholdersWithSeparator(sb *strings.Builder, n int, sep string) {
	for i := 0; i < n; i++ {
		if i > 0 {
			sb.WriteString(sep)
		}
		sb.WriteByte('?')
	}
}

// snakeCaseCache caches ToSnakeCase results to avoid repeated conversions.
// Uses a bounded LRU cache to prevent unbounded memory growth if ToSnakeCase
// is called with arbitrary strings. In normal use (struct field names only),
// the cache should stabilize quickly.
var snakeCaseCache = newSnakeCaseCache(1000)

// snakeCaseCacheType is a bounded LRU cache for snake_case conversions.
// Uses sync.Mutex (not RWMutex) because Load() updates LRU order.
type snakeCaseCacheType struct {
	mu       sync.Mutex
	items    map[string]*snakeCacheEntry
	lruList  *list.List
	capacity int
}

type snakeCacheEntry struct {
	key     string
	value   string
	element *list.Element // Reference to list element for O(1) MoveToFront
}

func newSnakeCaseCache(capacity int) *snakeCaseCacheType {
	return &snakeCaseCacheType{
		items:    make(map[string]*snakeCacheEntry),
		lruList:  list.New(),
		capacity: capacity,
	}
}

func (c *snakeCaseCacheType) Load(key string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if entry, ok := c.items[key]; ok {
		c.lruList.MoveToFront(entry.element) // Update LRU order
		return entry.value, true
	}
	return "", false
}

func (c *snakeCaseCacheType) Store(key, value string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, exists := c.items[key]; exists {
		return // Already exists
	}

	// Evict if at capacity
	if len(c.items) >= c.capacity {
		if back := c.lruList.Back(); back != nil {
			oldEntry := back.Value.(*snakeCacheEntry)
			delete(c.items, oldEntry.key)
			c.lruList.Remove(back)
		}
	}

	entry := &snakeCacheEntry{key: key, value: value}
	entry.element = c.lruList.PushFront(entry)
	c.items[key] = entry
}

// ErrInvalidColumnName is returned when a column name contains invalid characters.
var ErrInvalidColumnName = fmt.Errorf("zorm: invalid column name")

// dangerousKeywordsMap provides lookup for exact keyword matches.
// Used by ValidateColumnName to detect SQL injection attempts.
var dangerousKeywordsMap = map[string]bool{
	"union": true, "select": true, "insert": true, "update": true,
	"delete": true, "drop": true, "truncate": true, "alter": true,
	"exec": true, "execute": true, "xp_": true, "sp_": true, "0x": true,
}

// dangerousKeywordsList is used for word boundary checks (prefix/suffix with spaces).
// Package-level to avoid allocation on each ValidateColumnName call.
var dangerousKeywordsList = []string{
	"union", "select", "insert", "update", "delete", "drop", "truncate", "alter", "exec", "execute",
	"xp_", "sp_", "0x",
}

// columnValidationCache keeps a bounded set of successful validation results.
var columnValidationCache = newSnakeCaseCache(1000)

// ValidateColumnName checks the characters in a trusted SQL expression.
// It does not make expressions safe for untrusted input; identifier-only APIs
// use validateColumnIdentifier. Successful results use a bounded cache.
func ValidateColumnName(name string) error {
	if _, ok := columnValidationCache.Load(name); ok {
		return nil
	}
	err := validateColumnNameUncached(name)
	if err == nil {
		columnValidationCache.Store(name, "")
	}
	return err
}

// validateColumnNameUncached performs the actual validation without caching.
func validateColumnNameUncached(name string) error {
	if name == "" {
		return fmt.Errorf("%w: empty column name", ErrInvalidColumnName)
	}

	for _, c := range name {
		if unicode.IsLetter(c) || unicode.IsDigit(c) || c == '_' || c == '.' || c == '*' || c == ' ' || c == '(' || c == ')' || c == ',' {
			continue
		}
		// Deny everything else
		return fmt.Errorf("%w: invalid character '%c' in column name '%s'", ErrInvalidColumnName, c, name)
	}

	// Check for dangerous keywords that might be allowed by the whitelist
	// We check for whole words to avoid false positives (e.g. "update_at")
	lower := strings.ToLower(name)

	// Fast path: exact match check using map for keywords
	if dangerousKeywordsMap[lower] {
		return fmt.Errorf("%w: dangerous keyword '%s' detected in '%s'", ErrInvalidColumnName, lower, name)
	}

	// Check for word boundaries using space (simplest approach given allowed chars)
	// This catches "id UNION SELECT" but allows "union_member"
	for _, keyword := range dangerousKeywordsList {
		if strings.Contains(lower, " "+keyword+" ") ||
			strings.HasPrefix(lower, keyword+" ") ||
			strings.HasSuffix(lower, " "+keyword) {
			return fmt.Errorf("%w: dangerous keyword '%s' detected in '%s'", ErrInvalidColumnName, keyword, name)
		}
	}

	return nil
}

// validateColumnIdentifier validates a single, optionally qualified identifier.
// SELECT expressions use ValidateColumnName; predicate columns cannot contain SQL.
func validateColumnIdentifier(name string) error {
	if err := ValidateColumnName(name); err != nil {
		return err
	}
	for _, part := range strings.Split(name, ".") {
		if part == "" {
			return fmt.Errorf("%w: invalid identifier %q", ErrInvalidColumnName, name)
		}
		for i, r := range part {
			if r != '_' && !unicode.IsLetter(r) && !(i > 0 && unicode.IsDigit(r)) {
				return fmt.Errorf("%w: invalid identifier %q", ErrInvalidColumnName, name)
			}
		}
	}
	return nil
}

// MustValidateColumnName validates a column name and panics if invalid.
// Use this for internal validation where invalid column names indicate programming errors.
func MustValidateColumnName(name string) {
	if err := ValidateColumnName(name); err != nil {
		panic(err)
	}
}

// ValidateRawQuery validates a raw SQL query fragment to prevent SQL injection.
// It checks for dangerous patterns like comments, multiple statements, and suspicious keywords.
// This is used for HAVING clauses and other places where raw query fragments are accepted.
func ValidateRawQuery(query string) error {
	if query == "" {
		return fmt.Errorf("%w: empty query", ErrInvalidColumnName)
	}

	// Check for comment patterns
	if strings.Contains(query, "--") || strings.Contains(query, "/*") || strings.Contains(query, "*/") {
		return fmt.Errorf("%w: SQL comments not allowed in query '%s'", ErrInvalidColumnName, query)
	}

	// Check for multiple statements
	if strings.Contains(query, ";") {
		return fmt.Errorf("%w: multiple statements not allowed in query '%s'", ErrInvalidColumnName, query)
	}

	// Check for dangerous keywords at word boundaries
	lower := strings.ToLower(query)
	dangerousQueryKeywords := []string{"union", "insert", "update", "delete", "drop", "truncate", "alter", "exec", "execute"}
	for _, keyword := range dangerousQueryKeywords {
		if strings.Contains(lower, " "+keyword+" ") ||
			strings.HasPrefix(lower, keyword+" ") ||
			strings.HasSuffix(lower, " "+keyword) ||
			lower == keyword {
			return fmt.Errorf("%w: dangerous keyword '%s' detected in query '%s'", ErrInvalidColumnName, keyword, query)
		}
	}

	return nil
}

// ModelInfo holds the reflection data for a model struct.
type ModelInfo struct {
	Type       reflect.Type
	TableName  string
	PrimaryKey string
	// MorphType is the value this model writes into a polymorphic relation's
	// type column. It comes from a MorphType() string method when the model
	// declares one, and defaults to the Go struct name. It is the single source
	// of truth for every morph loader and for MorphTo's TypeMap keys.
	MorphType string
	Fields    map[string]*FieldInfo // StructFieldName -> FieldInfo
	Columns   map[string]*FieldInfo // DBColumnName -> FieldInfo
	// OrderedFields holds the same *FieldInfo values as Fields, in struct
	// declaration order (embedded structs flattened in place). Anything that
	// generates SQL must iterate this, never the maps: Go randomizes map
	// iteration, so a map-driven column list emits a different statement on
	// every call, which costs a prepared-statement cache entry per ordering
	// and makes Print() unstable.
	OrderedFields   []*FieldInfo
	RelationFields  map[string][]int // FieldName -> field index for FieldByIndex (relation fields)
	Accessors       []int            // Indices of methods starting with "Get"
	RelationMethods map[string]int   // MethodName -> Index
	// VersionField, when non-nil, points to a field flagged with the `version`
	// tag modifier. Save() uses it for optimistic concurrency control:
	// the UPDATE checks the current version in WHERE and increments it.
	VersionField *FieldInfo
}

// FieldInfo holds data about a single field in the model.
// Struct layout is optimized to minimize padding on 64-bit systems.
type FieldInfo struct {
	Name      string       // 16 bytes
	Column    string       // 16 bytes
	FieldType reflect.Type // 16 bytes
	Index     []int        // 24 bytes
	// Offset is the byte offset of the field within the top-level struct.
	// Only meaningful when len(Index) == 1 (non-embedded). For embedded
	// fields callers must fall back to reflect.Value.FieldByIndex.
	Offset    uintptr // 8 bytes
	IsPrimary bool    // 1 byte
	IsAuto    bool    // 1 byte + 6 padding
}

// GetRelationField returns the reflect.Value for a relation field by name.
// Uses cached field indices for O(1) access instead of O(n) FieldByName.
// Returns invalid Value if field not found.
func (m *ModelInfo) GetRelationField(structVal reflect.Value, fieldName string) reflect.Value {
	if idx, ok := m.RelationFields[fieldName]; ok {
		return structVal.FieldByIndex(idx)
	}
	// Fallback to FieldByName for backwards compatibility
	return structVal.FieldByName(fieldName)
}

// modelCache stores parsed ModelInfo for each type.
// Uses sync.Map for optimal read-heavy workloads with infrequent writes,
// which matches the ORM's usage pattern (parse once, read many times).
var modelCache sync.Map

// ParseModel inspects the struct T and returns its metadata.
func ParseModel[T any]() *ModelInfo {
	var t T
	typ := reflect.TypeOf(t)
	return ParseModelType(typ)
}

// ParseModelType inspects the type and returns its metadata.
// Uses sync.Map for thread-safe caching with optimal read performance.
func ParseModelType(typ reflect.Type) *ModelInfo {
	// Handle pointer types
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if typ.Kind() != reflect.Struct {
		// This might happen if T is not a struct, but we expect models to be structs.
		// For now, we'll panic or return nil, but panic is safer for dev feedback.
		panic("ZORM: Model generic type T must be a struct")
	}

	// Fast path: check if already cached
	if cached, ok := modelCache.Load(typ); ok {
		return cached.(*ModelInfo)
	}

	// Slow path: parse the model
	// Note: Multiple goroutines may parse the same type concurrently on first access.
	// This is acceptable as parsing is idempotent and LoadOrStore ensures only one wins.
	info := &ModelInfo{
		Type:            typ,
		Fields:          make(map[string]*FieldInfo),
		Columns:         make(map[string]*FieldInfo),
		RelationFields:  make(map[string][]int),
		RelationMethods: make(map[string]int),
	}

	// 1. Determine Table Name
	// Check if T implements TableName() string
	// We need a pointer to T to call methods if the receiver is a pointer
	ptrVal := reflect.New(typ)
	if tableNameer, ok := ptrVal.Interface().(interface{ TableName() string }); ok {
		info.TableName = tableNameer.TableName()
	} else {
		info.TableName = ToSnakeCase(typ.Name()) + "s" // Simple pluralization
	}

	// 2. Determine Primary Key
	// Check if T implements PrimaryKey() string
	primaryKeyer, hasCustomPrimaryKey := ptrVal.Interface().(interface{ PrimaryKey() string })
	if hasCustomPrimaryKey {
		info.PrimaryKey = primaryKeyer.PrimaryKey()
	} else {
		info.PrimaryKey = "id" // Default
	}

	// 2b. Determine the polymorphic type value.
	// Check if T implements MorphType() string
	if morpher, ok := ptrVal.Interface().(interface{ MorphType() string }); ok {
		info.MorphType = morpher.MorphType()
	} else {
		info.MorphType = typ.Name() // Default: the Go struct name
	}

	// 3. Parse Fields (including embedded)
	parseFields(typ, info, []int{})
	// Field tags take precedence over the conventional ID, regardless of order.
	hasTaggedPrimary := false
	for _, field := range info.OrderedFields {
		hasTaggedPrimary = hasTaggedPrimary || field.IsPrimary
	}
	if !hasCustomPrimaryKey && !hasTaggedPrimary {
		if field, ok := info.Fields["ID"]; ok {
			info.PrimaryKey = field.Column
		}
	}
	// An explicit method overrides conventional ID fields and field tags.
	// Keep the column metadata consistent with the key used in WHERE clauses.
	if hasCustomPrimaryKey {
		info.PrimaryKey = primaryKeyer.PrimaryKey()
	}
	for _, field := range info.OrderedFields {
		if field.Name == "ID" && field.Column == info.PrimaryKey && !field.IsPrimary {
			field.IsAuto = true
		}
		field.IsPrimary = field.Column == info.PrimaryKey
	}

	// 4. Parse Accessors (Get methods) and Relation Methods
	// We store valid methods for quick access during scanning and relation loading
	relationType := reflect.TypeOf((*Relation)(nil)).Elem()

	// The pointer method set includes both pointer and value receivers.
	// Eager loaders use the same set when invoking these cached indices.
	ptrType := reflect.PointerTo(typ)
	for i := 0; i < ptrType.NumMethod(); i++ {
		method := ptrType.Method(i)

		// Relation Method detection
		// Must return 1 value that implements Relation interface
		if method.Type.NumIn() == 1 && method.Type.NumOut() == 1 {
			if method.Type.Out(0).Implements(relationType) {
				info.RelationMethods[method.Name] = i
			}
		}
	}

	// Accessors are indexed against the POINTER type, because that is what the
	// accessor loaders hold (entities are always *T). The two method sets are
	// not interchangeable: *T's set also contains the pointer-receiver methods,
	// so a value-type index silently selects a different method — a model with
	// an accessor plus, say, a pointer-receiver AfterFind would call the hook
	// with no context argument and panic inside reflect.
	for i := 0; i < ptrType.NumMethod(); i++ {
		method := ptrType.Method(i)

		// Accessor convention: Starts with "Get", has 0 arguments, returns 1 value
		if strings.HasPrefix(method.Name, "Get") && method.Type.NumIn() == 1 && method.Type.NumOut() == 1 {
			info.Accessors = append(info.Accessors, i)
		}
	}

	// Store in cache; if another goroutine stored first, use their value
	actual, _ := modelCache.LoadOrStore(typ, info)
	return actual.(*ModelInfo)
}

func parseFields(typ reflect.Type, info *ModelInfo, indexPrefix []int) {
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)

		// Skip unexported fields
		if field.PkgPath != "" {
			continue
		}

		// Handle Embedded Structs
		if field.Anonymous && field.Type.Kind() == reflect.Struct {
			if field.Tag.Get("zorm") == "-" {
				continue
			}
			newIndex := append(indexPrefix, i)
			parseFields(field.Type, info, newIndex)
			continue
		}

		// Record relation fields for efficient FieldByIndex lookups during relation loading
		if isRelationField(field.Type) {
			currentIndex := append(indexPrefix, i)
			visible, ok := info.Type.FieldByName(field.Name)
			if !ok || !slices.Equal(visible.Index, currentIndex) {
				continue
			}
			finalIndex := make([]int, len(currentIndex))
			copy(finalIndex, currentIndex)
			info.RelationFields[field.Name] = finalIndex
			continue
		}

		// Skip fields with zorm:"-"
		tag := field.Tag.Get("zorm")
		if tag == "-" {
			continue
		}

		dbCol := ToSnakeCase(field.Name)
		isPrimary := false
		isAuto := false
		isVersion := false

		// Parse tag
		if tag != "" {
			parts := strings.Split(tag, ";")
			for _, part := range parts {
				kv := strings.Split(part, ":")
				key := strings.TrimSpace(kv[0])
				val := ""
				if len(kv) > 1 {
					val = strings.TrimSpace(kv[1])
				}

				switch key {
				case "column":
					dbCol = val
				case "primary":
					isPrimary = true
				case "auto":
					isAuto = true
				case "primaryKey":
					isPrimary = true
					if isIntegerKind(field.Type.Kind()) {
						isAuto = true
					}
				case "version":
					isVersion = true
				default:
					// Bare-form shorthand: `zorm:"full_name"` overrides the
					// column name. Only fires when the token has no `:` and
					// the value is a valid bare column identifier (no commas,
					// spaces, dots, parens, etc.) so common typos like
					// `zorm:"primary,auto"` panic loudly instead of silently
					// renaming the column to garbage.
					if key != "" && !strings.Contains(part, ":") {
						if err := validateBareColumnTag(key); err != nil {
							panic(fmt.Sprintf("zorm: field %q on %s: invalid bare-form tag %q: %v (use `column:%s` for explicit column override, or `;` to separate multiple tag tokens)",
								field.Name, typ.Name(), key, err, key))
						}
						dbCol = key
					}
				}
			}
		}

		// A shallower, same-named field owns a duplicate column regardless of
		// declaration order. Ignore hidden primary and version tags too.
		if prev := info.Columns[dbCol]; prev != nil && prev.Name == field.Name && len(prev.Index) < len(indexPrefix)+1 {
			continue
		}

		// Override model primary key if found on field
		if isPrimary {
			info.PrimaryKey = dbCol
		}

		// Construct full index path
		currentIndex := append(indexPrefix, i)
		// We need to copy the slice to avoid sharing backing array issues in recursion?
		// append creates a new slice if capacity is exceeded, but better be safe.
		// Actually, since we pass by value (slice header), and append returns new header,
		// it should be fine as long as we don't modify the passed slice.
		// But `indexPrefix` is reused in the loop? No, it's constant for this call.
		// `newIndex` in recursive call is a new slice.
		// `currentIndex` here is a new slice.
		// However, `indexPrefix` backing array might be shared.
		// To be safe, let's force copy if needed, but `append` usually handles it.
		// Let's explicitly copy to be 100% safe against subtle bugs.
		finalIndex := make([]int, len(currentIndex))
		copy(finalIndex, currentIndex)

		// Offset is only valid when the field lives directly on the top-level
		// struct (no embedded traversal). For embedded fields we leave it zero
		// and callers must keep using FieldByIndex.
		var offset uintptr
		if len(finalIndex) == 1 {
			offset = field.Offset
		}

		fInfo := &FieldInfo{
			Name:      field.Name,
			Column:    dbCol,
			IsPrimary: isPrimary,
			IsAuto:    isAuto,
			FieldType: field.Type,
			Index:     finalIndex,
			Offset:    offset,
		}

		// Replace a shadowed column in place so SQL names it only once and
		// preserves the ordered slice's stable position.
		if prev, shadowed := info.Columns[dbCol]; shadowed {
			// Only the surviving field's tag determines the version role.
			if info.VersionField == prev {
				info.VersionField = nil
			}
			for i, f := range info.OrderedFields {
				if f == prev {
					info.OrderedFields[i] = fInfo
					break
				}
			}
		} else {
			info.OrderedFields = append(info.OrderedFields, fInfo)
		}

		if prev := info.Fields[field.Name]; prev == nil || len(prev.Index) >= len(fInfo.Index) {
			info.Fields[field.Name] = fInfo
		}
		info.Columns[dbCol] = fInfo

		if isVersion {
			if !isVersionableKind(field.Type.Kind()) {
				panic(fmt.Sprintf("zorm: field %q on %s tagged `version` must be an integer type, got %s",
					field.Name, typ.Name(), field.Type.Kind()))
			}
			if info.VersionField != nil {
				panic(fmt.Sprintf("zorm: model %s declares more than one `version` field (%s and %s)",
					typ.Name(), info.VersionField.Name, field.Name))
			}
			info.VersionField = fInfo
		}
	}
}

// isIntegerKind reports whether the kind is a signed or unsigned integer.
// Used by the `primaryKey` shorthand to decide whether to imply auto-increment.
func isIntegerKind(k reflect.Kind) bool {
	switch k {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return true
	}
	return false
}

// validateBareColumnTag enforces that a bare-form `zorm:"name"` value is a
// plain SQL identifier: ASCII letters/digits/underscore, starting with a
// letter or underscore. Rejects commas, spaces, dots, parens, and other
// characters that ValidateColumnName permits in SELECT lists but that are
// meaningless as a column-rename target. Catches typos like
// `zorm:"primary,auto"` (which should have been semicolon-separated).
func validateBareColumnTag(s string) error {
	if s == "" {
		return fmt.Errorf("empty column name")
	}
	for i, r := range s {
		ok := r == '_' ||
			(r >= 'a' && r <= 'z') ||
			(r >= 'A' && r <= 'Z') ||
			(i > 0 && r >= '0' && r <= '9')
		if !ok {
			return fmt.Errorf("invalid character %q at position %d", r, i)
		}
	}
	return nil
}

// versionKindTable is the single source of truth for which reflect.Kind
// values are accepted as optimistic-lock `version` columns and what their
// safe upper bound is. Adding a new supported kind here automatically wires
// it through isVersionableKind, maxVersionForKind, toInt64Version, and
// setInt64Version — eliminating the four-parallel-switch hazard the
// previous implementation had.
var versionKindTable = map[reflect.Kind]int64{
	reflect.Int:    math.MaxInt64,
	reflect.Int32:  math.MaxInt32,
	reflect.Int64:  math.MaxInt64,
	reflect.Uint:   math.MaxInt64, // toInt64Version casts uint→int64
	reflect.Uint32: math.MaxUint32,
	reflect.Uint64: math.MaxInt64, // values above MaxInt64 already broken upstream
}

// isVersionableKind reports whether kind is a supported integer kind for an
// optimistic-lock version column.
func isVersionableKind(k reflect.Kind) bool {
	_, ok := versionKindTable[k]
	return ok
}

// maxVersionForKind returns the largest int64 value that can be safely
// stored in the given reflect.Kind without overflow when written back via
// setInt64Version. Returns math.MaxInt64 for unsupported kinds (defensive).
func maxVersionForKind(k reflect.Kind) int64 {
	if max, ok := versionKindTable[k]; ok {
		return max
	}
	return math.MaxInt64
}

// toInt64Version reads an int* / uint* reflect.Value as int64. Caller
// guarantees the kind is one accepted by isVersionableKind.
func toInt64Version(v reflect.Value) int64 {
	switch v.Kind() {
	case reflect.Int, reflect.Int32, reflect.Int64:
		return v.Int()
	case reflect.Uint, reflect.Uint32, reflect.Uint64:
		return int64(v.Uint())
	}
	return 0
}

// setInt64Version writes n into an int* / uint* reflect.Value, mirroring the
// kinds accepted by toInt64Version.
func setInt64Version(v reflect.Value, n int64) {
	if !v.CanSet() {
		return
	}
	switch v.Kind() {
	case reflect.Int, reflect.Int32, reflect.Int64:
		v.SetInt(n)
	case reflect.Uint, reflect.Uint32, reflect.Uint64:
		v.SetUint(uint64(n))
	}
}

// timeType is cached to avoid repeated reflect.TypeOf calls.
var timeType = reflect.TypeOf(time.Time{})

func isRawBytesType(typ reflect.Type) bool {
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	return typ == reflect.TypeFor[sql.RawBytes]()
}

// rawBytesFields is computed once per result set; ordinary columns need no copy.
func rawBytesFields(fields []*FieldInfo) []*FieldInfo {
	var result []*FieldInfo
	for _, field := range fields {
		if field != nil && isRawBytesType(field.FieldType) {
			result = append(result, field)
		}
	}
	return result
}

// detachRawBytes gives returned values ownership before Next or Close reuses
// database/sql's buffer. Preserve the difference between NULL and empty bytes.
func detachRawBytes(value reflect.Value) {
	for value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return
		}
		value = value.Elem()
	}
	value.SetBytes(bytes.Clone(value.Bytes()))
}

// isRelationField reports whether t represents a relation field that should be
// excluded from database queries. Relation fields are:
//   - Pointers to structs (e.g., *Branch) except *time.Time
//   - Slices of structs or pointers to structs (e.g., []*Post, []Post)
func isRelationField(t reflect.Type) bool {
	// Scanner and Valuer implementations describe database values, even when
	// their underlying type would otherwise look like a relation.
	if t.Implements(reflect.TypeFor[sql.Scanner]()) ||
		reflect.PointerTo(t).Implements(reflect.TypeFor[sql.Scanner]()) ||
		t.Implements(reflect.TypeFor[driver.Valuer]()) ||
		reflect.PointerTo(t).Implements(reflect.TypeFor[driver.Valuer]()) {
		return false
	}
	switch t.Kind() {
	case reflect.Ptr:
		return isRelationStruct(t.Elem())
	case reflect.Slice:
		elem := t.Elem()
		if elem.Kind() == reflect.Ptr {
			elem = elem.Elem()
		}
		return isRelationStruct(elem)
	default:
		return false
	}
}

// isRelationStruct reports whether t is a struct type representing a relation.
// time.Time is excluded as it's a valid database column type.
func isRelationStruct(t reflect.Type) bool {
	return t.Kind() == reflect.Struct && t != timeType
}

// ToSnakeCase converts a string to snake_case.
// Handles acronyms correctly (e.g., UserID -> user_id, HTTPClient -> http_client).
// Results are cached to avoid repeated conversions for the same input.
func ToSnakeCase(s string) string {
	// Check cache first
	if cached, ok := snakeCaseCache.Load(s); ok {
		return cached
	}

	sb := GetStringBuilder()
	defer PutStringBuilder(sb)
	sb.Grow(len(s) + 5) // Pre-allocate some space

	for i, r := range s {
		if i > 0 {
			// If current is upper
			if unicode.IsUpper(r) {
				// Check previous char
				prev := rune(s[i-1])
				// If previous was lower, we definitely need underscore (e.g. aB -> a_b)
				if unicode.IsLower(prev) {
					sb.WriteByte('_')
				} else if unicode.IsUpper(prev) {
					// If previous was upper, we might need underscore if next is lower
					// e.g. HTTPClient -> HTTP_Client (at 'C')
					// We want http_client.
					// So if current is upper, and next is lower, and previous is upper -> underscore before current.
					if i+1 < len(s) {
						next := rune(s[i+1])
						if unicode.IsLower(next) {
							sb.WriteByte('_')
						}
					}
				} else if unicode.IsDigit(prev) {
					// 1A -> 1_a
					sb.WriteByte('_')
				}
			} else if unicode.IsDigit(r) {
				// a1 -> a_1
				prev := rune(s[i-1])
				if !unicode.IsDigit(prev) {
					sb.WriteByte('_')
				}
			}
		}
		sb.WriteRune(unicode.ToLower(r))
	}

	converted := sb.String()
	snakeCaseCache.Store(s, converted)
	return converted
}

// fillStruct populates a struct with values from a map using ModelInfo.
func fillStruct[T any](entity *T, data map[string]any) error {
	val := reflect.ValueOf(entity).Elem()
	// We need ModelInfo to know mapping
	info := ParseModel[T]()

	for colName, valData := range data {
		// Find field info by column name
		fieldInfo, ok := info.Columns[colName]
		if !ok {
			continue
		}

		// Get field value using Index (supports embedded structs)
		fieldVal := val.FieldByIndex(fieldInfo.Index)

		// Set value with conversion
		if err := setFieldValue(fieldVal, valData); err != nil {
			return fmt.Errorf("failed to set field %s (col %s): %w", fieldInfo.Name, colName, err)
		}
	}
	return nil
}

// fieldDatabaseValue preserves pointer-receiver Valuer implementations on
// addressable model fields. database/sql remains responsible for calling Value.
func fieldDatabaseValue(field reflect.Value) any {
	value := field.Interface()
	if _, ok := value.(driver.Valuer); ok {
		return value
	}
	if reflect.PointerTo(field.Type()).Implements(reflect.TypeFor[driver.Valuer]()) {
		if field.CanAddr() {
			return field.Addr().Interface()
		}
		// Struct predicates can be passed by value. Give their Valuer an
		// addressable copy without changing the caller's struct.
		copy := reflect.New(field.Type())
		copy.Elem().Set(field)
		return copy.Interface()
	}
	return value
}

// setFieldValue sets a reflect.Value with type conversion.
func setFieldValue(field reflect.Value, value any) error {
	if value == nil {
		// If field is a pointer, set to nil
		if field.Kind() == reflect.Pointer {
			field.Set(reflect.Zero(field.Type()))
			return nil
		}
		if scanner, ok := field.Addr().Interface().(sql.Scanner); ok {
			return scanner.Scan(nil)
		}
		switch field.Kind() {
		case reflect.Slice, reflect.Map, reflect.Interface:
			field.SetZero()
		}
		// Non-nullable scalars cannot represent SQL NULL; preserve their value.
		return nil
	}

	val := reflect.ValueOf(value)
	valType := val.Type()
	fieldType := field.Type()

	// Direct assignment if types match
	if valType.AssignableTo(fieldType) {
		field.Set(val)
		return nil
	}

	// Map values may carry nullable DTO pointers or database value wrappers.
	// Unwrap them before scalar conversion so strings never receive addresses.
	if _, ok := value.(driver.Valuer); ok {
		converted, err := driver.DefaultParameterConverter.ConvertValue(value)
		if err != nil {
			return err
		}
		return setFieldValue(field, converted)
	}
	if val.Kind() == reflect.Pointer {
		if val.IsNil() {
			return setFieldValue(field, nil)
		}
		return setFieldValue(field, val.Elem().Interface())
	}

	// Handle sql.Scanner
	if scanner, ok := field.Addr().Interface().(sql.Scanner); ok {
		return scanner.Scan(value)
	}

	// Handle pointer fields: we want to set the element
	if field.Kind() == reflect.Pointer {
		// If value is nil, handled above.
		// Allocate new value if nil
		if field.IsNil() {
			pointer := reflect.New(field.Type().Elem())
			if err := setFieldValue(pointer.Elem(), value); err != nil {
				return err
			}
			field.Set(pointer)
			return nil
		}
		// Recurse to set the element
		return setFieldValue(field.Elem(), value)
	}

	// Older Go versions do not consider slices with defined uint8 element
	// types convertible to strings. Handle every byte-slice type explicitly.
	if field.Kind() == reflect.String && val.Kind() == reflect.Slice && valType.Elem().Kind() == reflect.Uint8 {
		field.SetString(string(val.Bytes()))
		return nil
	}

	// Numeric conversion must check the destination range before reflect.Convert
	// can silently wrap an integer or overflow a float.
	switch field.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return setIntField(field, value)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return setUintField(field, value)
	case reflect.Float32, reflect.Float64:
		return setFloatField(field, value)
	}

	// Go converts integers to single Unicode code points when converting to a
	// string. Map assignments use the decimal representation instead.
	if field.Kind() == reflect.String && val.Kind() >= reflect.Int && val.Kind() <= reflect.Uintptr {
		field.SetString(fmt.Sprint(value))
		return nil
	}

	// Type Conversion
	if valType.ConvertibleTo(fieldType) {
		field.Set(val.Convert(fieldType))
		return nil
	}

	// Remaining scalar conversions
	switch field.Kind() {
	case reflect.String:
		// Fallback to fmt.Sprint
		field.SetString(fmt.Sprint(value))
		return nil

	case reflect.Bool:
		return setBoolField(field, value)
	}

	return fmt.Errorf("unsupported type conversion from %T to %s", value, fieldType)
}

func setIntField(field reflect.Value, value any) error {
	var number int64
	val := reflect.ValueOf(value)
	switch val.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		number = val.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		if val.Uint() > math.MaxInt64 {
			return fmt.Errorf("value %v overflows %s", value, field.Type())
		}
		number = int64(val.Uint())
	case reflect.Float32, reflect.Float64:
		// Preserve truncation toward zero, but validate before converting: the
		// upper int64 boundary cannot be represented as a float64 integer.
		f := math.Trunc(val.Float())
		limit := math.Ldexp(1, field.Type().Bits()-1)
		if math.IsNaN(f) || f < -limit || f >= limit {
			return fmt.Errorf("value %v overflows %s", value, field.Type())
		}
		number = int64(f)
	case reflect.String:
		n, err := strconv.ParseInt(val.String(), 10, field.Type().Bits())
		if err != nil {
			return err
		}
		number = n
	case reflect.Slice:
		if val.Type().Elem().Kind() != reflect.Uint8 {
			return fmt.Errorf("cannot convert %T to int", value)
		}
		return setIntField(field, string(val.Bytes()))
	default:
		return fmt.Errorf("cannot convert %T to int", value)
	}
	if field.OverflowInt(number) {
		return fmt.Errorf("value %v overflows %s", value, field.Type())
	}
	field.SetInt(number)
	return nil
}

func setUintField(field reflect.Value, value any) error {
	var number uint64
	val := reflect.ValueOf(value)
	switch val.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if val.Int() < 0 {
			return fmt.Errorf("negative value %v cannot be assigned to %s", value, field.Type())
		}
		number = uint64(val.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		number = val.Uint()
	case reflect.Float32, reflect.Float64:
		f := val.Float()
		if math.IsNaN(f) || f < 0 || math.Trunc(f) >= math.Ldexp(1, field.Type().Bits()) {
			return fmt.Errorf("value %v overflows %s", value, field.Type())
		}
		number = uint64(f)
	case reflect.String:
		n, err := strconv.ParseUint(val.String(), 10, field.Type().Bits())
		if err != nil {
			return err
		}
		number = n
	case reflect.Slice:
		if val.Type().Elem().Kind() != reflect.Uint8 {
			return fmt.Errorf("cannot convert %T to uint", value)
		}
		return setUintField(field, string(val.Bytes()))
	default:
		return fmt.Errorf("cannot convert %T to uint", value)
	}
	if field.OverflowUint(number) {
		return fmt.Errorf("value %v overflows %s", value, field.Type())
	}
	field.SetUint(number)
	return nil
}

func setFloatField(field reflect.Value, value any) error {
	var number float64
	val := reflect.ValueOf(value)
	switch val.Kind() {
	case reflect.Float32, reflect.Float64:
		number = val.Float()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		number = float64(val.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		number = float64(val.Uint())
	case reflect.String:
		n, err := strconv.ParseFloat(val.String(), field.Type().Bits())
		if err != nil {
			return err
		}
		number = n
	case reflect.Slice:
		if val.Type().Elem().Kind() != reflect.Uint8 {
			return fmt.Errorf("cannot convert %T to float", value)
		}
		return setFloatField(field, string(val.Bytes()))
	default:
		return fmt.Errorf("cannot convert %T to float", value)
	}
	if field.OverflowFloat(number) {
		return fmt.Errorf("value %v overflows %s", value, field.Type())
	}
	field.SetFloat(number)
	return nil
}

func setBoolField(field reflect.Value, value any) error {
	switch v := value.(type) {
	case bool:
		field.SetBool(v)
	case int64:
		field.SetBool(v != 0)
	case int:
		field.SetBool(v != 0)
	case string:
		b, err := strconv.ParseBool(v)
		if err != nil {
			return err
		}
		field.SetBool(b)
	case []byte:
		b, err := strconv.ParseBool(string(v))
		if err != nil {
			return err
		}
		field.SetBool(b)
	default:
		return fmt.Errorf("cannot convert %T to bool", value)
	}
	return nil
}
