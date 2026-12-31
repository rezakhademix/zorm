package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
)

// nonNullKeyString reserves a distinct key for SQL NULL. Escaping an existing
// leading zero byte keeps binary keys distinct from NULL and from each other.
func nonNullKeyString(value string) string {
	if strings.HasPrefix(value, "\x00") {
		return "\x00" + value
	}
	return value
}

// anyToKeyString converts common types to string keys efficiently.
// Falls back to fmt.Sprintf for uncommon types.
func anyToKeyString(v any) string {
	switch x := v.(type) {
	case nil:
		return "\x00"
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int16:
		return strconv.FormatInt(int64(x), 10)
	case int8:
		return strconv.FormatInt(int64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case uint:
		return strconv.FormatUint(uint64(x), 10)
	case uint32:
		return strconv.FormatUint(uint64(x), 10)
	case uint16:
		return strconv.FormatUint(uint64(x), 10)
	case uint8:
		return strconv.FormatUint(uint64(x), 10)
	case string:
		return nonNullKeyString(x)
	case []byte:
		if x == nil {
			return "\x00"
		}
		// Common for UUIDs stored as binary
		return nonNullKeyString(string(x))
	case [16]byte:
		// UUID as fixed-size array (common representation)
		return nonNullKeyString(string(x[:]))
	default:
		value := reflect.ValueOf(v)
		if value.IsValid() && value.Kind() == reflect.Pointer && value.IsNil() {
			return "\x00"
		}
		// Match wrappers using the same scalar value database/sql binds, rather
		// than their struct formatting or a display-oriented String method.
		if converted, err := driver.DefaultParameterConverter.ConvertValue(v); err == nil && reflect.TypeOf(converted) != reflect.TypeOf(v) {
			return anyToKeyString(converted)
		}
		// Check for fmt.Stringer interface (covers uuid.UUID and similar types)
		if s, ok := v.(fmt.Stringer); ok {
			return nonNullKeyString(s.String())
		}
		// Nullable keys must match the scanned value, not its pointer address.
		if value.IsValid() && value.Kind() == reflect.Pointer {
			if value.IsNil() {
				return "\x00"
			}
			return anyToKeyString(value.Elem().Interface())
		}
		return nonNullKeyString(fmt.Sprintf("%v", v))
	}
}

// RelationType defines the type of relationship between two models in the ORM.
type RelationType string

const (
	// RelationHasOne represents a one-to-one relationship where the current
	// model owns a single related record.
	RelationHasOne RelationType = "HasOne"

	// RelationHasMany represents a one-to-many relationship where the current
	// model owns multiple related records.
	RelationHasMany RelationType = "HasMany"

	// RelationBelongsTo represents an inverse one-to-one or one-to-many
	// relationship where the current model references a parent record.
	RelationBelongsTo RelationType = "BelongsTo"

	// RelationBelongsToMany represents a many-to-many relationship between
	// two models, typically connected through a join table.
	RelationBelongsToMany RelationType = "BelongsToMany"
)

// RelationDefinition holds metadata about a relation.
type RelationDefinition struct {
	Type        RelationType
	Field       string // The struct field name in the parent model
	RelatedType reflect.Type

	// Keys
	ForeignKey string
	LocalKey   string
	OwnerKey   string // For BelongsTo

	// Pivot (BelongsToMany)
	PivotTable   string
	PivotForeign string
	PivotRelated string
}

// HasOne defines a HasOne relation.
type HasOne[T any] struct {
	ForeignKey string
	LocalKey   string
	Table      string
}

// HasMany defines a HasMany relation.
type HasMany[T any] struct {
	ForeignKey string
	LocalKey   string
	Table      string
}

// BelongsTo defines a BelongsTo relation.
type BelongsTo[T any] struct {
	ForeignKey string
	OwnerKey   string
	Table      string
}

// BelongsToMany defines a BelongsToMany relation.
type BelongsToMany[T any] struct {
	PivotTable string
	ForeignKey string
	RelatedKey string
	LocalKey   string
	RelatedPK  string
	Table      string
}

// MorphTo defines a polymorphic BelongsTo relation.
// T is usually `any` or a common interface, but in our generic system,
// the field in the struct will likely be `any` or an interface.
//
// Unlike other relation types, MorphTo cannot implement NewRelated() and NewModel()
// in a meaningful way because the related type is determined dynamically at runtime
// based on the Type column value. These methods intentionally return nil.
// The TypeMap field maps database type strings to empty struct instances, which are
// used during eager loading to determine and instantiate the correct related type.
//
// TypeMap keys are the values stored in the type column, which is what the
// parent model reports as its morph type: its MorphType() string method when it
// declares one, otherwise its Go struct name. Use the same values that
// MorphOne/MorphMany match on, or the two directions of the same relation will
// disagree.
//
// Example:
//
//	// Post declares its morph type, so its rows are tagged "posts".
//	func (p Post) MorphType() string { return "posts" }
//
//	func (i *Image) ImageableRelation() MorphTo[any] {
//	    return MorphTo[any]{
//	        Type: "imageable_type",
//	        ID:   "imageable_id",
//	        TypeMap: map[string]any{
//	            "posts": Post{},
//	            "User":  User{}, // User has no MorphType(): struct name
//	        },
//	    }
//	}
type MorphTo[T any] struct {
	// Type is the DB column holding the related type (e.g. imageable_type).
	// A struct field name is also accepted for backward compatibility.
	Type string
	// ID is the DB column holding the related id (e.g. imageable_id).
	// A struct field name is also accepted for backward compatibility.
	ID      string
	TypeMap map[string]any // Map of DB type string to empty struct instance (e.g. "posts": Post{})
}

// MorphOne defines a polymorphic HasOne relation.
//
// The loader matches rows whose Type column equals the parent model's morph
// type: its MorphType() string method when declared, otherwise the Go struct
// name.
type MorphOne[T any] struct {
	Type  string // Column name in related table (e.g. imageable_type)
	ID    string // Column name in related table (e.g. imageable_id)
	Table string
}

// MorphMany defines a polymorphic HasMany relation.
//
// The loader matches rows whose Type column equals the parent model's morph
// type: its MorphType() string method when declared, otherwise the Go struct
// name.
type MorphMany[T any] struct {
	Type  string // Column name in related table (e.g. imageable_type)
	ID    string // Column name in related table (e.g. imageable_id)
	Table string
}

// Relation interface allows us to handle generics uniformly.
type Relation interface {
	RelationType() RelationType
	NewRelated() any
	NewModel(ctx context.Context, db *sql.DB) any
}

// callRelationConfig validates a bound method before reflection invokes it.
// Built-in configurations are structs or non-nil pointers to structs.
func callRelationConfig(method reflect.Value, relation, model string) (any, error) {
	if !method.IsValid() {
		return nil, WrapRelationError(relation, model, ErrRelationNotFound)
	}
	typ := method.Type()
	if typ.IsVariadic() || typ.NumIn() != 0 || typ.NumOut() != 1 || !typ.Out(0).Implements(reflect.TypeFor[Relation]()) {
		return nil, WrapRelationError(relation, model, ErrInvalidRelation)
	}
	result := method.Call(nil)[0]
	config := result
	if config.Kind() == reflect.Interface && !config.IsNil() {
		config = config.Elem()
	}
	if config.Kind() == reflect.Pointer && !config.IsNil() {
		config = config.Elem()
	}
	if config.Kind() != reflect.Struct {
		return nil, WrapRelationError(relation, model, ErrInvalidRelation)
	}
	return result.Interface(), nil
}

func (HasOne[T]) RelationType() RelationType { return RelationHasOne }
func (HasOne[T]) NewRelated() any            { return new(T) }
func (HasOne[T]) NewModel(ctx context.Context, db *sql.DB) any {
	m := New[T]()
	m.db = db
	m.ctx = ctx
	return m
}

func (HasMany[T]) RelationType() RelationType { return RelationHasMany }
func (HasMany[T]) NewRelated() any            { return new(T) }
func (HasMany[T]) NewModel(ctx context.Context, db *sql.DB) any {
	m := New[T]()
	m.db = db
	m.ctx = ctx
	return m
}

func (BelongsTo[T]) RelationType() RelationType { return RelationBelongsTo }
func (BelongsTo[T]) NewRelated() any            { return new(T) }
func (BelongsTo[T]) NewModel(ctx context.Context, db *sql.DB) any {
	m := New[T]()
	m.db = db
	m.ctx = ctx
	return m
}

func (BelongsToMany[T]) RelationType() RelationType { return RelationBelongsToMany }
func (BelongsToMany[T]) NewRelated() any            { return new(T) }
func (BelongsToMany[T]) NewModel(ctx context.Context, db *sql.DB) any {
	m := New[T]()
	m.db = db
	m.ctx = ctx
	return m
}

const (
	// RelationMorphTo represents a polymorphic inverse relationship where the
	// current model can belong to one of several different model types. The
	// actual target type and ID are determined by discriminator columns such as
	// "morph_type" and "morph_id".
	RelationMorphTo RelationType = "MorphTo"

	// RelationMorphOne represents a polymorphic one-to-one relationship where a
	// single related record can be associated with multiple possible parent
	// model types.
	RelationMorphOne RelationType = "MorphOne"

	// RelationMorphMany represents a polymorphic one-to-many relationship where
	// multiple related records can be associated with various parent model types.
	RelationMorphMany RelationType = "MorphMany"
)

// MorphTo implements Relation interface.
// RelationType returns RelationMorphTo.
func (MorphTo[T]) RelationType() RelationType { return RelationMorphTo }

// NewRelated returns nil for MorphTo because the related type is determined
// dynamically at runtime based on the type column value. Use TypeMap instead.
func (MorphTo[T]) NewRelated() any { return nil }

// NewModel returns nil for MorphTo because the related model type is determined
// dynamically at runtime based on the type column value.
func (MorphTo[T]) NewModel(ctx context.Context, db *sql.DB) any { return nil }

func (MorphOne[T]) RelationType() RelationType { return RelationMorphOne }
func (MorphOne[T]) NewRelated() any            { return new(T) }
func (MorphOne[T]) NewModel(ctx context.Context, db *sql.DB) any {
	m := New[T]()
	m.db = db
	m.ctx = ctx
	return m
}

func (MorphMany[T]) RelationType() RelationType { return RelationMorphMany }
func (MorphMany[T]) NewRelated() any            { return new(T) }
func (MorphMany[T]) NewModel(ctx context.Context, db *sql.DB) any {
	m := New[T]()
	m.db = db
	m.ctx = ctx
	return m
}

// trackRelatedResults records dirty-tracking baselines for the entities a relation
// load produced, so an eagerly- or lazily-loaded entity supports Save() exactly like
// one fetched directly through Get/First/Find.
//
// It goes through NewModel because tracking needs the related type as a type
// parameter, not as a reflect.Type: the relation config is the only value on the
// loader path that still carries it. The *Model[R] it hands back is used purely as
// the vehicle for R — one allocation per relation load, not per row.
//
// MorphTo relations are not tracked. Their target type is decided per row by the
// type column, so MorphTo.NewModel returns nil and this degrades to a no-op.
func (m *Model[T]) trackRelatedResults(ctx context.Context, relConfig any, results []any) {
	if len(results) == 0 {
		return
	}

	rel, ok := relConfig.(interface {
		NewModel(context.Context, *sql.DB) any
	})
	if !ok {
		return
	}

	if tracker, ok := rel.NewModel(ctx, m.db).(interface {
		trackDynamic([]any, *TrackingScope, *sql.Tx, *transactionState)
	}); ok {
		tracker.trackDynamic(results, m.trackingScope, m.tx, m.txState)
	}
}

// finishRelatedResults applies the same baseline-before-hook order as direct
// reads. The rows are already closed, so hooks can safely reuse the connection.
func (m *Model[T]) finishRelatedResults(ctx context.Context, relConfig any, results []any, modelInfo *ModelInfo) error {
	for _, entity := range results {
		m.captureRelationKeys(entity, modelInfo)
	}
	m.trackRelatedResults(ctx, relConfig, results)
	// Relation hooks need the same released connection as direct read hooks.
	for _, entity := range results {
		// AfterFind Hook. Asserting on the boxed pointer works the same way the
		// typed path's assertion does — the dynamic type is *Related.
		if hook, ok := entity.(interface{ AfterFind(context.Context) error }); ok {
			if err := hook.AfterFind(ctx); err != nil {
				return err
			}
		}
	}

	// Load Accessors
	loadAccessorsInfo(results, modelInfo)

	return nil
}

// trackDynamic stores dirty-tracking baselines for boxed entities produced by a
// relation load. It is the typed half of trackRelatedResults: the tracker holds a
// weak reference typed by the entity's own type parameter (see weakRef in
// dirty.go), which is why this has to run on a *Model[R] rather than on the
// parent model.
//
// Elements that are not *T are skipped rather than panicking: a caller mixing
// types has a bug elsewhere, and dropping tracking is the harmless outcome.
func (m *Model[T]) trackDynamic(results []any, scope *TrackingScope, tx *sql.Tx, state *transactionState) {
	m.tx = tx
	m.txState = state
	for _, r := range results {
		if entity, ok := r.(*T); ok {
			m.rememberOriginals(entity)
			trackOriginalsWithScope(entity, m.modelInfo, scope)
			m.bindOriginals(entity)
		}
	}
}

// TableOverrider interface allows relations to specify a custom table name.
type TableOverrider interface {
	GetOverrideTable() string
}

func (r HasOne[T]) GetOverrideTable() string    { return r.Table }
func (r HasMany[T]) GetOverrideTable() string   { return r.Table }
func (r BelongsTo[T]) GetOverrideTable() string { return r.Table }
func (r MorphOne[T]) GetOverrideTable() string  { return r.Table }
func (r MorphMany[T]) GetOverrideTable() string { return r.Table }

// Load eager loads relations on a single entity.
// This method creates an internal clone to avoid mutating the original model's state,
// making it safe to reuse the model for subsequent queries.
func (m *Model[T]) Load(ctx context.Context, entity *T, relations ...string) error {
	// Clone to avoid mutating shared state
	q := m.Clone()
	q.relations = append(q.relations, relations...)
	return q.loadRelations(ctx, []*T{entity})
}

// LoadSlice eager loads relations on a slice of entities.
// This method creates an internal clone to avoid mutating the original model's state,
// making it safe to reuse the model for subsequent queries.
func (m *Model[T]) LoadSlice(ctx context.Context, entities []*T, relations ...string) error {
	// Clone to avoid mutating shared state
	q := m.Clone()
	q.relations = append(q.relations, relations...)
	return q.loadRelations(ctx, entities)
}

// LoadMorph eager loads a polymorphic relation with constraints on a slice.
// This method creates an internal clone to avoid mutating the original model's state,
// making it safe to reuse the model for subsequent queries.
func (m *Model[T]) LoadMorph(ctx context.Context, entities []*T, relation string, typeMap map[string][]string) error {
	// Clone to avoid mutating shared state
	q := m.Clone()
	if q.morphRelations == nil {
		q.morphRelations = make(map[string]map[string][]string)
	}
	q.relations = append(q.relations, relation)
	q.morphRelations[relation] = typeMap
	return q.loadRelations(ctx, entities)
}

// loadRelations processes the With() clauses and loads data.
func (m *Model[T]) loadRelations(ctx context.Context, results []*T) error {
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	for _, entity := range results {
		if entity == nil {
			return ErrNilPointer
		}
	}
	if len(m.relations) == 0 || len(results) == 0 {
		return nil
	}
	if m.relationKeys == nil {
		m = m.Clone()
		m.relationKeys = make(map[any]map[string]reflect.Value)
	}
	for _, entity := range results {
		m.captureRelationKeys(entity, m.modelInfo)
	}

	if err := m.validateDatabase(false); err != nil {
		return err
	}

	// Group relations by root
	// Map: RootRelation -> {Cols, []SubRelations}
	type relGroup struct {
		Cols string
		Subs []string
	}
	groups := make(map[string]*relGroup)

	for _, relationName := range m.relations {
		// Handle "relation:cols" syntax
		parts := strings.Split(relationName, ":")
		path := parts[0]
		cols := ""
		if len(parts) > 1 {
			cols = parts[1]
		}

		// Handle dot notation "A.B"
		dotParts := strings.SplitN(path, ".", 2)
		root := dotParts[0]

		if _, ok := groups[root]; !ok {
			groups[root] = &relGroup{}
		}

		if len(dotParts) > 1 {
			// It's a nested relation, add to Subs
			// We need to preserve the cols for the leaf?
			// Actually, "A.B:cols" means cols apply to B.
			// "A:cols.B" is invalid syntax usually.
			// Laravel: "A:id,name", "A.B"
			// If we have "A.B:cols", we pass "B:cols" to A's loader.
			sub := dotParts[1]
			if cols != "" {
				sub += ":" + cols
			}
			groups[root].Subs = append(groups[root].Subs, sub)
		} else {
			// It's the root itself.
			if cols != "" {
				groups[root].Cols = cols
			}
		}
	}

	for relName, group := range groups {
		// Cached indices refer to *T's method set, including value receivers.
		var t T
		var methodVal reflect.Value

		if idx, ok := m.modelInfo.RelationMethods[relName]; ok {
			methodVal = reflect.ValueOf(&t).Method(idx)
		} else if idx, ok := m.modelInfo.RelationMethods[relName+"Relation"]; ok {
			methodVal = reflect.ValueOf(&t).Method(idx)
		} else {
			return WrapRelationError(relName, fmt.Sprintf("%T", t), ErrRelationNotFound)
		}

		relConfig, err := callRelationConfig(methodVal, relName, m.modelInfo.Type.Name())
		if err != nil {
			return err
		}

		// Extract callback constraints if WithCallback was used for this relation
		var constraints *relationConstraints
		if callback, ok := m.relationCallbacks[relName]; ok {
			if rel, ok := relConfig.(Relation); ok {
				db := m.db
				if db == nil {
					db = GetGlobalDB()
				}
				constraints = extractRelationConstraints(rel, callback, ctx, db)
				if constraints != nil && constraints.buildErr != nil {
					return constraints.buildErr
				}
			}
		}

		// Dispatch based on type
		if rel, ok := relConfig.(Relation); ok {
			// A load replaces the previous relation, even when no rows match or
			// a nullable foreign key no longer identifies a related record.
			for _, parent := range results {
				field := m.modelInfo.GetRelationField(reflect.ValueOf(parent).Elem(), relName)
				if field.IsValid() && field.CanSet() {
					field.SetZero()
				}
			}
			switch rel.RelationType() {
			case RelationHasMany:
				// Pass group.Subs to loadHasMany to handle recursion
				if err := m.loadHasMany(ctx, results, relConfig, relName, group.Cols, group.Subs, constraints); err != nil {
					return err
				}
			case RelationHasOne:
				// HasOne uses HasMany logic but assigns single value
				if err := m.loadHasMany(ctx, results, relConfig, relName, group.Cols, group.Subs, constraints); err != nil {
					return err
				}
			case RelationBelongsTo:
				if err := m.loadBelongsTo(ctx, results, relConfig, relName, group.Cols, group.Subs, constraints); err != nil {
					return err
				}
			case RelationMorphTo:
				// Check for morph constraints
				var subMap map[string][]string
				if m.morphRelations != nil {
					subMap = m.morphRelations[relName]
				}
				if err := m.loadMorphTo(ctx, results, relConfig, relName, subMap); err != nil {
					return err
				}
			case RelationMorphOne:
				if err := m.loadMorphOneOrMany(ctx, results, relConfig, relName, group.Cols, group.Subs, constraints); err != nil {
					return err
				}
			case RelationMorphMany:
				if err := m.loadMorphOneOrMany(ctx, results, relConfig, relName, group.Cols, group.Subs, constraints); err != nil {
					return err
				}
			case RelationBelongsToMany:
				if err := m.loadBelongsToMany(ctx, results, relConfig, relName, group.Cols, group.Subs, constraints); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

// captureRelationKeys retains detached column values only for this relation load.
// Holding the entity pointer also prevents address reuse during nested loads.
func (m *Model[T]) captureRelationKeys(entity any, info *ModelInfo) {
	if m.relationKeys == nil || m.relationKeys[entity] != nil {
		return
	}
	val := reflect.ValueOf(entity).Elem()
	keys := make(map[string]reflect.Value, len(info.OrderedFields))
	for _, field := range info.OrderedFields {
		value := reflect.ValueOf(snapshotValue(val.FieldByIndex(field.Index).Interface()))
		if !value.IsValid() {
			value = reflect.Zero(field.FieldType)
		}
		keys[field.Column] = value
	}
	m.relationKeys[entity] = keys
}

func (m *Model[T]) relationField(val reflect.Value, field *FieldInfo) reflect.Value {
	if value, ok := m.relationKeys[val.Addr().Interface()][field.Column]; ok {
		return value
	}
	return val.FieldByIndex(field.Index)
}

// morphField resolves a MorphTo Type/ID identifier against a parent struct
// value. The documented form is the DB column name (the same form MorphOne and
// MorphMany take); a struct field name is accepted as a fallback so configs
// written against the older behavior keep working.
func (m *Model[T]) morphField(val reflect.Value, name string) reflect.Value {
	if field, ok := m.modelInfo.Columns[name]; ok {
		return m.relationField(val, field)
	}
	if field, ok := m.modelInfo.Fields[name]; ok {
		return m.relationField(val, field)
	}
	return val.FieldByName(name)
}

func (m *Model[T]) loadMorphTo(ctx context.Context, results []*T, relConfig any, relName string, typeMap map[string][]string) error {
	// 1. Get Type and ID fields from MorphTo config
	if config, ok := relConfig.(*MorphTo[any]); ok && config != nil {
		relConfig = *config
	}
	morphRel, ok := relConfig.(MorphTo[any])
	if !ok {
		return fmt.Errorf("relation %s: expected MorphTo[any], got %T", relName, relConfig)
	}
	// Type and ID are DB column names, matching MorphOne/MorphMany. A struct
	// field name is still accepted for configs written against the older
	// behavior; morphField resolves either form to the same field.
	typeField := morphRel.Type
	idField := morphRel.ID

	// 2. Group IDs by Type
	// Map: Type -> []ID
	idsByType := make(map[string][]any)
	// Map: Type -> normalized ID key -> []ParentIndices. The key is normalized
	// with anyToKeyString like every other relation loader, so a parent key and
	// a child key of different integer widths still match and a []byte key does
	// not panic.
	parentMap := make(map[string]map[string][]int)

	for i, res := range results {
		val := reflect.ValueOf(res).Elem()

		tf := m.morphField(val, typeField)
		if !tf.IsValid() {
			continue
		}

		discriminator, err := driver.DefaultParameterConverter.ConvertValue(fieldDatabaseValue(tf))
		if err != nil {
			return WrapRelationError(relName, m.modelInfo.Type.Name(), err)
		}
		var typeValue string
		switch value := discriminator.(type) {
		case string:
			typeValue = value
		case []byte:
			typeValue = string(value)
		default:
			continue
		}

		if typeValue == "" {
			continue
		}

		// Get ID
		idf := m.morphField(val, idField)
		if !idf.IsValid() {
			continue
		}

		var idValue any
		if idf.Kind() == reflect.Ptr {
			if idf.IsNil() {
				continue
			}
			idValue = fieldDatabaseValue(idf.Elem())
		} else {
			idValue = fieldDatabaseValue(idf)
		}

		idsByType[typeValue] = append(idsByType[typeValue], idValue)

		if _, ok := parentMap[typeValue]; !ok {
			parentMap[typeValue] = make(map[string][]int)
		}
		idKey := anyToKeyString(idValue)
		parentMap[typeValue][idKey] = append(parentMap[typeValue][idKey], i)
	}

	// 3. Query each type
	for typeName, ids := range idsByType {
		// Find Model for TypeName
		// We use morphRel.TypeMap
		modelInstance, ok := morphRel.TypeMap[typeName]
		if !ok {
			// Type not found in map, skip
			continue
		}

		// We need to call `loadRelationsDynamic` equivalent but for "Find WhereIn ID".
		// We can use `loadHasManyDynamic` logic but without the "Foreign Key" part, just "ID".

		// We need to construct a query for this model.
		// We can't use `New[Model]` because we don't know the type at compile time.
		// We have `modelInstance` (empty struct).

		modelType := reflect.TypeOf(modelInstance)

		// Determine sub-relations for this type
		var subRelations []string
		if typeMap != nil {
			subRelations = typeMap[typeName]
		}

		// Fetch this type's rows by primary key. loadRelationQuery builds the
		// same `SELECT * FROM table WHERE pk IN (…)` and — because it is its own
		// function — closes its rows before the next type is queried, instead of
		// stacking one deferred Close per morph type on this loop.
		relatedInfo := ParseModelType(modelType)

		relatedResults, err := m.loadRelationQuery(ctx, relatedInfo, relatedInfo.PrimaryKey, ids, "", relatedInfo.TableName, nil)
		if err != nil {
			return err
		}

		if err := m.finishRelatedResults(ctx, relConfig, relatedResults, relatedInfo); err != nil {
			return err
		}

		// Recursive Load
		if len(subRelations) > 0 && len(relatedResults) > 0 {
			if err := m.loadNestedRelations(ctx, relatedResults, modelType, subRelations, relName); err != nil {
				return err
			}
		}

		// 4. Map back
		pkFieldInfo := relatedInfo.Columns[relatedInfo.PrimaryKey]
		for _, res := range relatedResults {
			val := reflect.ValueOf(res).Elem()
			resID := anyToKeyString(fieldDatabaseValue(m.relationField(val, pkFieldInfo)))

			// Find parents
			if indices, ok := parentMap[typeName][resID]; ok {
				for _, idx := range indices {
					parent := results[idx]
					parentVal := reflect.ValueOf(parent).Elem()
					relField := parentVal.FieldByName(relName)
					if relField.IsValid() && relField.CanSet() {
						relField.Set(reflect.ValueOf(res)) // Set pointer? res is *T (any)
						// If field is interface{}, it works.
					}
				}
			}
		}
	}

	return nil
}

func (m *Model[T]) loadHasMany(ctx context.Context, results []*T, relConfig any, relName string, cols string, subRelations []string, constraints *relationConstraints) error {
	rel, ok := relConfig.(Relation)
	if !ok {
		return fmt.Errorf("invalid relation config")
	}

	valConfig := reflect.ValueOf(relConfig)
	if valConfig.Kind() == reflect.Ptr {
		valConfig = valConfig.Elem()
	}
	// 1. Get IDs from results
	ids := make([]any, len(results))
	pkField := m.modelInfo.PrimaryKey
	localKey := valConfig.FieldByName("LocalKey").String()
	if localKey != "" {
		pkField = localKey
		if _, ok := m.modelInfo.Columns[localKey]; !ok {
			return fmt.Errorf("zorm: %w: local key %q", ErrColumnNotFound, localKey)
		}
	}

	// Look up field info once outside the loop
	pkFieldInfo, hasPKField := m.modelInfo.Columns[pkField]

	for i, res := range results {
		val := reflect.ValueOf(res).Elem()
		if hasPKField {
			fVal := m.relationField(val, pkFieldInfo)
			if fVal.Kind() == reflect.Pointer {
				if fVal.IsNil() {
					ids[i] = nil
				} else {
					ids[i] = fieldDatabaseValue(fVal.Elem())
				}
			} else {
				ids[i] = fieldDatabaseValue(fVal)
			}
		} else {
			ids[i] = fieldDatabaseValue(val.FieldByName("ID"))
		}
	}

	// 2. Get Related Model Instance
	relatedPtr := rel.NewRelated()
	relatedType := reflect.TypeOf(relatedPtr).Elem()
	relatedInfo := ParseModelType(relatedType)

	// 3. Build Query
	foreignKey := valConfig.FieldByName("ForeignKey").String()
	if foreignKey == "" {
		foreignKey = ToSnakeCase(m.modelInfo.Type.Name()) + "_id"
	}

	// Extract Table Name
	relTable := valConfig.FieldByName("Table").String()

	// Use shared helper
	relatedResults, err := m.loadRelationQuery(ctx, relatedInfo, foreignKey, ids, cols, relTable, constraints)
	if err != nil {
		return err
	}

	if err := m.finishRelatedResults(ctx, relConfig, relatedResults, relatedInfo); err != nil {
		return err
	}

	// 4.5 Recursive Loading
	if len(subRelations) > 0 && len(relatedResults) > 0 {
		if err := m.loadNestedRelations(ctx, relatedResults, relatedType, subRelations, relName); err != nil {
			return err
		}
	}

	// 5. Map back to parents
	relatedMap := make(map[string][]reflect.Value, len(relatedResults))

	// Look up field info once outside the loop
	fkFieldInfo, hasFKField := relatedInfo.Columns[foreignKey]
	if !hasFKField {
		return fmt.Errorf("foreign key column %s not found in related model", foreignKey)
	}

	for _, res := range relatedResults {
		val := reflect.ValueOf(res).Elem()
		fkKey := anyToKeyString(fieldDatabaseValue(m.relationField(val, fkFieldInfo)))
		relatedMap[fkKey] = append(relatedMap[fkKey], reflect.ValueOf(res))
	}

	for i, parent := range results {
		parentVal := reflect.ValueOf(parent).Elem()
		parentID := anyToKeyString(ids[i])

		if children, ok := relatedMap[parentID]; ok {
			relField := m.modelInfo.GetRelationField(parentVal, relName)
			if relField.IsValid() && relField.CanSet() {
				m.setRelationValue(relField, children)
			}
		}
	}

	return nil
}

// setRelationValue assigns loaded child records to a relation field.
// Slice fields (HasMany) receive all children; pointer or struct fields
// (HasOne) receive the first child.
func setRelationValue(relField reflect.Value, children []reflect.Value) {
	if len(children) == 0 {
		return
	}
	switch relField.Kind() {
	case reflect.Slice:
		sliceType := relField.Type()
		slice := reflect.MakeSlice(sliceType, 0, len(children))
		for _, child := range children {
			if sliceType.Elem().Kind() == reflect.Pointer {
				slice = reflect.Append(slice, child)
			} else {
				slice = reflect.Append(slice, child.Elem())
			}
		}
		relField.Set(slice)
	case reflect.Pointer:
		relField.Set(children[0])
	default:
		relField.Set(children[0].Elem())
	}
}

// setRelationValue keeps baselines on the final addresses of value relations.
func (m *Model[T]) setRelationValue(relField reflect.Value, children []reflect.Value) {
	setRelationValue(relField, children)
	if len(children) == 0 {
		return
	}
	if relField.Kind() == reflect.Struct {
		copyValueRelationOriginals(children[0].Elem(), relField, m.trackingScope, m.tx, m.txState)
	} else if relField.Kind() == reflect.Slice && relField.Type().Elem().Kind() == reflect.Struct {
		for i, child := range children {
			copyValueRelationOriginals(child.Elem(), relField.Index(i), m.trackingScope, m.tx, m.txState)
		}
	}
}

func (m *Model[T]) loadBelongsToMany(ctx context.Context, results []*T, relConfig any, relName string, cols string, subRelations []string, constraints *relationConstraints) error {
	// 1. Get Relation Config
	valConfig := reflect.ValueOf(relConfig)
	if valConfig.Kind() == reflect.Ptr {
		valConfig = valConfig.Elem()
	}

	pivotTable := valConfig.FieldByName("PivotTable").String()
	foreignKey := valConfig.FieldByName("ForeignKey").String()
	relatedKey := valConfig.FieldByName("RelatedKey").String()
	localKey := valConfig.FieldByName("LocalKey").String()
	relatedPK := valConfig.FieldByName("RelatedPK").String()

	if pivotTable == "" {
		return fmt.Errorf("BelongsToMany requires PivotTable")
	}

	// 2. Get IDs from results
	ids := make([]any, len(results))
	if localKey == "" {
		localKey = m.modelInfo.PrimaryKey
	}
	keyField := m.modelInfo.Columns[localKey]
	if keyField == nil {
		keyField = m.modelInfo.Fields[localKey]
	}
	if keyField == nil {
		return nil
	}

	for i, res := range results {
		val := reflect.ValueOf(res).Elem()
		ids[i] = fieldDatabaseValue(m.relationField(val, keyField))
	}

	// Default keys
	if foreignKey == "" {
		foreignKey = ToSnakeCase(m.modelInfo.Type.Name()) + "_id"
	}
	if relatedKey == "" {
		// We need to know the related model type name
		// We can get it from relConfig (BelongsToMany[R])
		rel, ok := relConfig.(Relation)
		if !ok {
			return fmt.Errorf("BelongsToMany: expected Relation interface, got %T", relConfig)
		}
		relatedPtr := rel.NewRelated()
		relatedType := reflect.TypeOf(relatedPtr).Elem()
		relatedKey = ToSnakeCase(relatedType.Name()) + "_id"
	}

	// 3. Query Pivot Table to get Related IDs
	// SELECT foreign_key, related_key FROM pivot_table WHERE foreign_key IN (...)
	var pivotSb strings.Builder
	pivotSb.WriteString("SELECT ")
	pivotSb.WriteString(sqlColumn(foreignKey))
	pivotSb.WriteString(", ")
	pivotSb.WriteString(sqlColumn(relatedKey))
	pivotSb.WriteString(" FROM ")
	pivotSb.WriteString(pivotTable)
	pivotSb.WriteString(" WHERE ")
	inFrag, args, err := buildInClause(foreignKey, ids, m.effectiveDialect())
	if err != nil {
		return err
	}
	pivotSb.WriteString(inFrag)

	rows, err := m.queryReadRows(ctx, m.effectiveDialect().rebind(pivotSb.String()), args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	// Map: ForeignID (string key) -> []RelatedID (string keys)
	pivotMap := make(map[string][]string, len(results))
	allRelatedIDs := make([]any, 0, len(results))
	relatedIDSet := make(map[string]bool, len(results))

	for rows.Next() {
		var fID, rID any
		if err := rows.Scan(&fID, &rID); err != nil {
			return err
		}
		fKey := anyToKeyString(fID)
		rKey := anyToKeyString(rID)
		pivotMap[fKey] = append(pivotMap[fKey], rKey)
		if !relatedIDSet[rKey] {
			relatedIDSet[rKey] = true
			allRelatedIDs = append(allRelatedIDs, rID)
		}
	}

	// Check for errors from row iteration
	if err := rows.Err(); err != nil {
		return err
	}

	if len(allRelatedIDs) == 0 {
		return nil
	}

	// 4. Query Related Model
	rel, ok := relConfig.(Relation)
	if !ok {
		return fmt.Errorf("BelongsToMany: expected Relation interface, got %T", relConfig)
	}
	relatedPtr := rel.NewRelated()
	relatedType := reflect.TypeOf(relatedPtr).Elem()
	relatedInfo := ParseModelType(relatedType)

	// Determine JOIN Key in Related Model (usually PK)
	joinKey := relatedPK
	if joinKey == "" {
		joinKey = relatedInfo.PrimaryKey
	}

	// Extract Table Name if overriden
	relTable := valConfig.FieldByName("Table").String()

	queryConstraints := constraints
	if constraints != nil {
		copy := *constraints
		copy.limit = 0
		queryConstraints = &copy
	}
	relatedResults, err := m.loadRelationQuery(ctx, relatedInfo, joinKey, allRelatedIDs, cols, relTable, queryConstraints)
	if err != nil {
		return err
	}

	if err := m.finishRelatedResults(ctx, relConfig, relatedResults, relatedInfo); err != nil {
		return err
	}

	// 5. Recursive Load
	if len(subRelations) > 0 && len(relatedResults) > 0 {
		if err := m.loadNestedRelations(ctx, relatedResults, relatedType, subRelations, relName); err != nil {
			return err
		}
	}

	// 6. Map back to parents
	// Map: RelatedID (string key) -> RelatedInstance
	relatedIdxMap := make(map[string]reflect.Value, len(relatedResults))
	joinKeyFieldInfo := relatedInfo.Columns[joinKey]
	if joinKeyFieldInfo == nil {
		return fmt.Errorf("join key column %s not found in related model", joinKey)
	}
	for _, res := range relatedResults {
		val := reflect.ValueOf(res).Elem()
		rID := fieldDatabaseValue(m.relationField(val, joinKeyFieldInfo))
		rKey := anyToKeyString(rID)
		relatedIdxMap[rKey] = reflect.ValueOf(res)
	}

	relatedOrder := make(map[string]int, len(relatedResults))
	for i, res := range relatedResults {
		value := fieldDatabaseValue(m.relationField(reflect.ValueOf(res).Elem(), joinKeyFieldInfo))
		relatedOrder[anyToKeyString(value)] = i
	}

	for i, parent := range results {
		parentVal := reflect.ValueOf(parent).Elem()
		parentID := ids[i]
		parentKey := anyToKeyString(parentID)

		rIDs, found := pivotMap[parentKey]
		if !found {
			continue
		}

		children := make([]reflect.Value, 0, len(rIDs))
		for _, rKey := range rIDs {
			if child, ok := relatedIdxMap[rKey]; ok {
				children = append(children, child)
			}
		}

		if constraints != nil {
			if len(constraints.orderBys) > 0 {
				sort.SliceStable(children, func(i, j int) bool {
					left := fieldDatabaseValue(m.relationField(children[i].Elem(), joinKeyFieldInfo))
					right := fieldDatabaseValue(m.relationField(children[j].Elem(), joinKeyFieldInfo))
					return relatedOrder[anyToKeyString(left)] < relatedOrder[anyToKeyString(right)]
				})
			}
			if constraints.limit > 0 && len(children) > constraints.limit {
				children = children[:constraints.limit]
			}
		}

		if len(children) > 0 {
			relField := m.modelInfo.GetRelationField(parentVal, relName)
			if relField.IsValid() && relField.CanSet() {
				m.setRelationValue(relField, children)
			}
		}
	}

	return nil
}

func (m *Model[T]) loadBelongsTo(ctx context.Context, results []*T, relConfig any, relName string, cols string, subRelations []string, constraints *relationConstraints) error {
	// 1. Get FKs from results (Parent.ForeignKey)
	valConfig := reflect.ValueOf(relConfig)
	if valConfig.Kind() == reflect.Ptr {
		valConfig = valConfig.Elem()
	}
	foreignKey := valConfig.FieldByName("ForeignKey").String()
	ownerKey := valConfig.FieldByName("OwnerKey").String()

	if foreignKey == "" {
		foreignKey = ToSnakeCase(relName) + "_id"
	}

	fks := make([]any, 0, len(results))
	fkMap := make(map[string][]int, len(results))  // FK string key -> []ParentIndices
	fkValues := make(map[string]any, len(results)) // FK string key -> original FK value (for query)

	for i, res := range results {
		val := reflect.ValueOf(res).Elem()

		// Find FK field in Parent (this should be "branch_id" field on User)
		var fieldVal reflect.Value
		if field, ok := m.modelInfo.Columns[foreignKey]; ok {
			fieldVal = m.relationField(val, field)
		} else {
			// Fallback to CamelCase conversion
			parts := strings.Split(foreignKey, "_")
			for j, p := range parts {
				if p == "id" {
					parts[j] = "ID"
				} else {
					if len(p) > 0 {
						parts[j] = strings.ToUpper(p[:1]) + p[1:]
					}
				}
			}
			fieldVal = val.FieldByName(strings.Join(parts, ""))
		}

		if !fieldVal.IsValid() {
			continue
		}

		// Handle Pointers (Nullable FKs)
		var fkVal any
		if fieldVal.Kind() == reflect.Pointer {
			if fieldVal.IsNil() {
				continue
			}
			fkVal = fieldDatabaseValue(fieldVal.Elem())
		} else {
			fkVal = fieldDatabaseValue(fieldVal)
		}

		// A non-nil pointer makes zero a present key rather than SQL NULL.
		if fieldVal.Kind() != reflect.Pointer && isZero(fkVal) {
			continue
		}

		fkKey := anyToKeyString(fkVal)
		if _, exists := fkMap[fkKey]; exists {
			fkMap[fkKey] = append(fkMap[fkKey], i)
		} else {
			fks = append(fks, fkVal)
			fkMap[fkKey] = []int{i}
			fkValues[fkKey] = fkVal
		}
	}

	if len(fks) == 0 {
		return nil
	}

	// 2. Get Related Model
	rel, ok := relConfig.(Relation)
	if !ok {
		return fmt.Errorf("invalid relation config")
	}

	relatedPtr := rel.NewRelated()
	relatedType := reflect.TypeOf(relatedPtr).Elem()
	relatedInfo := ParseModelType(relatedType)

	// 3. Determine the key to query on the related model (Branch)
	// OwnerKey should be the primary key of the related model (Branch.id)
	if ownerKey == "" {
		ownerKey = relatedInfo.PrimaryKey
	}

	// Extract Table Name
	relTable := valConfig.FieldByName("Table").String()

	// Use shared helper
	relatedResults, err := m.loadRelationQuery(ctx, relatedInfo, ownerKey, fks, cols, relTable, constraints)
	if err != nil {
		return err
	}

	if err := m.finishRelatedResults(ctx, relConfig, relatedResults, relatedInfo); err != nil {
		return err
	}

	// Recursive Load
	if len(subRelations) > 0 && len(relatedResults) > 0 {
		if err := m.loadNestedRelations(ctx, relatedResults, relatedType, subRelations, relName); err != nil {
			return err
		}
	}

	relatedByPK := make(map[string]reflect.Value, len(relatedResults)) // Use string key for lookup

	// Look up field info once outside the loop
	ownerKeyFieldInfo, hasOwnerKeyField := relatedInfo.Columns[ownerKey]

	for _, res := range relatedResults {
		val := reflect.ValueOf(res).Elem()
		var resPK any
		if hasOwnerKeyField {
			resPK = fieldDatabaseValue(m.relationField(val, ownerKeyFieldInfo))
		} else {
			resPK = fieldDatabaseValue(val.FieldByName("ID"))
		}

		pkKey := anyToKeyString(resPK)
		relatedByPK[pkKey] = reflect.ValueOf(res)
	}

	// Now assign the related records to parent entities
	for fkKey, indices := range fkMap {
		// Find the related record with PK matching this FK value
		relatedRecord, found := relatedByPK[fkKey]
		if !found || !relatedRecord.IsValid() {
			continue
		}

		// Assign to all parent entities with this FK
		for _, idx := range indices {
			parent := results[idx]
			parentVal := reflect.ValueOf(parent).Elem()
			relField := m.modelInfo.GetRelationField(parentVal, relName)
			if relField.IsValid() && relField.CanSet() {
				m.setRelationValue(relField, []reflect.Value{relatedRecord})
			}
		}
	}

	return nil
}

// relationConstraints holds additional query constraints extracted from a WithCallback callback.
type relationConstraints struct {
	wheres   []string
	args     []any
	orderBys []string
	limit    int
	// buildErr carries a validation failure raised inside the callback. It must
	// be surfaced, not dropped: the rejected condition is absent from the
	// generated SQL, so ignoring it loads every child rather than the filtered
	// set the caller asked for.
	buildErr error
}

// extractRelationConstraints creates a model for the related type, applies the callback,
// and extracts the accumulated query constraints.
func extractRelationConstraints(rel Relation, callback any, ctx context.Context, db *sql.DB) *relationConstraints {
	if callback == nil {
		return nil
	}

	relatedModel := rel.NewModel(ctx, db)
	if relatedModel == nil {
		return &relationConstraints{buildErr: fmt.Errorf("zorm: %w: WithCallback is unsupported for %s", ErrInvalidRelation, rel.RelationType())}
	}

	// Apply callback via reflection
	fnVal := reflect.ValueOf(callback)
	modelVal := reflect.ValueOf(relatedModel)
	if fnVal.Kind() != reflect.Func || fnVal.IsNil() || fnVal.Type().IsVariadic() ||
		fnVal.Type().NumIn() != 1 || !modelVal.Type().AssignableTo(fnVal.Type().In(0)) {
		return &relationConstraints{buildErr: fmt.Errorf("zorm: %w: WithCallback requires a function accepting %T, got %T", ErrInvalidRelation, relatedModel, callback)}
	}
	// Correlated predicates must use the table (or alias) the loader queries.
	config := reflect.Indirect(reflect.ValueOf(rel))
	if config.Kind() == reflect.Struct {
		if table := config.FieldByName("Table"); table.IsValid() && table.Kind() == reflect.String && table.String() != "" {
			if setTable := modelVal.MethodByName("Table"); setTable.IsValid() {
				setTable.Call([]reflect.Value{table})
			}
		}
	}
	fnVal.Call([]reflect.Value{modelVal})

	// Extract constraints from the populated model
	rc := &relationConstraints{}

	// A validation failure inside the callback wins over everything else.
	if getBuildErr := modelVal.MethodByName("GetBuildErr"); getBuildErr.IsValid() {
		if result := getBuildErr.Call(nil); len(result) > 0 {
			if err, ok := result[0].Interface().(error); ok && err != nil {
				rc.buildErr = err
				return rc
			}
		}
	}

	// Extract wheres and args
	if getWheres := modelVal.MethodByName("GetWheres"); getWheres.IsValid() {
		if result := getWheres.Call(nil); len(result) > 0 {
			if wheres, ok := result[0].Interface().([]string); ok {
				rc.wheres = wheres
			}
		}
	}
	if getArgs := modelVal.MethodByName("GetArgs"); getArgs.IsValid() {
		if result := getArgs.Call(nil); len(result) > 0 {
			if args, ok := result[0].Interface().([]any); ok {
				rc.args = args
			}
		}
	}

	// Extract orderBys and limit via exported getter methods
	if getOrderBys := modelVal.MethodByName("GetOrderBys"); getOrderBys.IsValid() {
		if result := getOrderBys.Call(nil); len(result) > 0 {
			if obs, ok := result[0].Interface().([]string); ok {
				rc.orderBys = obs
			}
		}
	}
	if getLimit := modelVal.MethodByName("GetLimit"); getLimit.IsValid() {
		if result := getLimit.Call(nil); len(result) > 0 {
			rc.limit = int(result[0].Int())
		}
	}

	return rc
}

// buildRelationQuery assembles the SELECT an eager-load runs for one relation.
//
// A Limit set inside a WithCallback constrains the children of each parent, not
// the batch as a whole: eager loading fetches every parent's children in one
// query, so a plain LIMIT would hand the whole budget to whichever parents sort
// first and leave the rest with nothing. The limit is therefore applied with a
// ROW_NUMBER() window partitioned by the key the children are matched on, and
// the callback's ORDER BY decides which children survive. The outer query orders
// by the row number so each parent's children stay in that order.
//
// whereBody is the WHERE clause without the keyword, already carrying the IN
// fragment and any callback conditions.
func buildRelationQuery(cols, table, whereBody, partitionKey string, constraints *relationConstraints) string {
	selectList := "*"
	if cols != "" {
		selectList = sqlColumns(strings.Split(cols, ","), sqlProjection)
	}

	var orderBy string
	if constraints != nil && len(constraints.orderBys) > 0 {
		orderBy = " ORDER BY " + sqlOrderBy(constraints.orderBys)
	}

	var sb strings.Builder

	if constraints == nil || constraints.limit <= 0 {
		sb.WriteString("SELECT ")
		sb.WriteString(selectList)
		sb.WriteString(" FROM ")
		sb.WriteString(table)
		sb.WriteString(" WHERE ")
		sb.WriteString(whereBody)
		sb.WriteString(orderBy)
		return sb.String()
	}

	// A colon cannot occur in a zorm column identifier, even when selecting *.
	const rank = `"zorm:row_num"`
	sb.WriteString("SELECT * FROM (SELECT ")
	sb.WriteString(selectList)
	sb.WriteString(", ROW_NUMBER() OVER (PARTITION BY ")
	sb.WriteString(sqlColumn(partitionKey))
	sb.WriteString(orderBy)
	sb.WriteString(") AS " + rank + " FROM ")
	sb.WriteString(table)
	sb.WriteString(" WHERE ")
	sb.WriteString(whereBody)
	sb.WriteString(") AS zorm_ranked WHERE " + rank + " <= ")
	sb.WriteString(strconv.Itoa(constraints.limit))
	sb.WriteString(" ORDER BY " + rank)
	return sb.String()
}

// loadRelationQuery executes a SELECT * FROM table WHERE key IN (ids)
func (m *Model[T]) loadRelationQuery(ctx context.Context, relatedInfo *ModelInfo, key string, ids []any, cols string, tableName string, constraints *relationConstraints) ([]any, error) {
	// Validate column name to prevent SQL injection
	if err := validateColumnIdentifier(key); err != nil {
		return nil, fmt.Errorf("invalid relation key column: %w", err)
	}

	inFrag, args, err := buildInClause(key, ids, m.effectiveDialect())
	if err != nil {
		return nil, err
	}

	table := tableName
	if table == "" {
		table = relatedInfo.TableName
	}

	var where strings.Builder
	where.WriteString(inFrag)

	// Apply callback constraints
	if constraints != nil {
		if len(constraints.wheres) > 0 {
			// Callback OR branches must not bypass the relation's key or type.
			where.WriteString(" AND (")
			writeWhereConditions(&where, constraints.wheres)
			where.WriteByte(')')
		}
		args = append(args, constraints.args...)
	}

	query := buildRelationQuery(cols, table, where.String(), key, constraints)

	rows, err := m.queryReadRows(ctx, m.effectiveDialect().rebind(query), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	return m.scanRowsDynamic(ctx, rows, relatedInfo)
}

func (m *Model[T]) loadMorphOneOrMany(ctx context.Context, results []*T, relConfig any, relName string, cols string, subRelations []string, constraints *relationConstraints) error {
	// 1. Get IDs from results
	ids := make([]any, len(results))
	pkField := m.modelInfo.PrimaryKey

	// Look up field info once outside the loop
	pkFieldInfo, hasPKField := m.modelInfo.Columns[pkField]

	for i, res := range results {
		val := reflect.ValueOf(res).Elem()
		if hasPKField {
			fVal := m.relationField(val, pkFieldInfo)
			if fVal.Kind() == reflect.Pointer {
				if fVal.IsNil() {
					ids[i] = nil
				} else {
					ids[i] = fieldDatabaseValue(fVal.Elem())
				}
			} else {
				ids[i] = fieldDatabaseValue(fVal)
			}
		} else {
			ids[i] = fieldDatabaseValue(val.FieldByName("ID"))
		}
	}

	// 2. Get Related Model Instance
	rel, ok := relConfig.(Relation)
	if !ok {
		return fmt.Errorf("invalid relation config")
	}

	relatedPtr := rel.NewRelated()
	relatedType := reflect.TypeOf(relatedPtr).Elem()
	relatedInfo := ParseModelType(relatedType)

	// 3. Build Query
	valConfig := reflect.ValueOf(relConfig)
	if valConfig.Kind() == reflect.Ptr {
		valConfig = valConfig.Elem()
	}
	typeColumn := valConfig.FieldByName("Type").String()
	idColumn := valConfig.FieldByName("ID").String()

	if typeColumn == "" || idColumn == "" {
		return fmt.Errorf("MorphOne/MorphMany requires Type and ID columns")
	}

	// Validate column names to prevent SQL injection
	if err := validateColumnIdentifier(typeColumn); err != nil {
		return fmt.Errorf("invalid morph type column: %w", err)
	}
	if err := validateColumnIdentifier(idColumn); err != nil {
		return fmt.Errorf("invalid morph id column: %w", err)
	}

	// Determine the morph type value written into the type column. ModelInfo is
	// the single source of truth: a MorphType() method on the model, else the
	// Go struct name. MorphTo's TypeMap must be keyed by the same values.
	parentType := m.modelInfo.MorphType

	// Extract Table Name
	relTable := valConfig.FieldByName("Table").String()
	tableName := relatedInfo.TableName
	if relTable != "" {
		tableName = relTable
	}

	inFrag, inArgs, err := buildInClause(idColumn, ids, m.effectiveDialect())
	if err != nil {
		return err
	}

	var where strings.Builder
	where.WriteString(sqlColumn(typeColumn))
	where.WriteString(" = ? AND ")
	where.WriteString(inFrag)

	args := make([]any, 0, len(inArgs)+1)
	args = append(args, parentType)
	args = append(args, inArgs...)

	// Apply callback constraints
	if constraints != nil {
		if len(constraints.wheres) > 0 {
			// Callback OR branches must not bypass the relation's key or type.
			where.WriteString(" AND (")
			writeWhereConditions(&where, constraints.wheres)
			where.WriteByte(')')
		}
		args = append(args, constraints.args...)
	}

	query := buildRelationQuery(cols, tableName, where.String(), idColumn, constraints)

	// Execute
	rows, err := m.queryReadRows(ctx, m.effectiveDialect().rebind(query), args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	relatedResults, err := m.scanRowsDynamic(ctx, rows, relatedInfo)
	if err != nil {
		return err
	}

	if err := m.finishRelatedResults(ctx, relConfig, relatedResults, relatedInfo); err != nil {
		return err
	}

	// Recursive Load
	if len(subRelations) > 0 && len(relatedResults) > 0 {
		if err := m.loadNestedRelations(ctx, relatedResults, relatedType, subRelations, relName); err != nil {
			return err
		}
	}

	// 4. Map back
	relatedMap := make(map[string][]reflect.Value, len(relatedResults))
	for _, res := range relatedResults {
		val := reflect.ValueOf(res).Elem()
		if field, ok := relatedInfo.Columns[idColumn]; ok {
			// Use FieldByIndex for access instead of FieldByName O(n)
			fkKey := anyToKeyString(fieldDatabaseValue(m.relationField(val, field)))
			relatedMap[fkKey] = append(relatedMap[fkKey], reflect.ValueOf(res))
		}
	}

	for i, parent := range results {
		parentVal := reflect.ValueOf(parent).Elem()
		parentID := anyToKeyString(ids[i])

		if children, ok := relatedMap[parentID]; ok {
			relField := m.modelInfo.GetRelationField(parentVal, relName)
			if relField.IsValid() && relField.CanSet() {
				// MorphOne declares a pointer/struct field and MorphMany a slice,
				// which is exactly what setRelationValue dispatches on.
				m.setRelationValue(relField, children)
			}
		}
	}

	return nil
}

func isZero(v any) bool {
	if v == nil {
		return true
	}
	return reflect.ValueOf(v).IsZero()
}

// loadNestedRelations rebases callback paths for the next relation level.
func (m *Model[T]) loadNestedRelations(ctx context.Context, results []any, modelType reflect.Type, relations []string, root string) error {
	nested := m.Clone()
	nested.relationKeys = m.relationKeys
	nested.relationCallbacks = make(map[string]any)
	for path, callback := range m.relationCallbacks {
		if child, ok := strings.CutPrefix(path, root+"."); ok {
			nested.relationCallbacks[child] = callback
		}
	}
	return nested.loadRelationsDynamic(ctx, results, modelType, relations)
}

func (m *Model[T]) dynamicRelationConstraints(ctx context.Context, rel Relation, name string) (*relationConstraints, error) {
	constraints := extractRelationConstraints(rel, m.relationCallbacks[name], ctx, m.db)
	if constraints != nil && constraints.buildErr != nil {
		return nil, constraints.buildErr
	}
	return constraints, nil
}

// loadRelationsDynamic is a helper to load relations on a slice of any (which are *R).
func (m *Model[T]) loadRelationsDynamic(ctx context.Context, results []any, modelType reflect.Type, relations []string) error {
	// Group relations
	type relGroup struct {
		Cols string
		Subs []string
	}
	groups := make(map[string]*relGroup)

	for _, relationName := range relations {
		parts := strings.Split(relationName, ":")
		path := parts[0]
		cols := ""
		if len(parts) > 1 {
			cols = parts[1]
		}

		dotParts := strings.SplitN(path, ".", 2)
		root := dotParts[0]

		if _, ok := groups[root]; !ok {
			groups[root] = &relGroup{}
		}

		if len(dotParts) > 1 {
			sub := dotParts[1]
			if cols != "" {
				sub += ":" + cols
			}
			groups[root].Subs = append(groups[root].Subs, sub)
		} else {
			if cols != "" {
				groups[root].Cols = cols
			}
		}
	}

	for relName, group := range groups {
		// The pointer method set includes both pointer and value receivers.
		ptrType := reflect.PointerTo(modelType)
		method, ok := ptrType.MethodByName(relName)
		if !ok {
			method, ok = ptrType.MethodByName(relName + "Relation")
		}
		if !ok {
			return WrapRelationError(relName, modelType.Name(), ErrRelationNotFound)
		}
		relationType := reflect.TypeFor[Relation]()
		if method.Type.IsVariadic() || method.Type.NumIn() != 1 ||
			method.Type.NumOut() != 1 || !method.Type.Out(0).Implements(relationType) {
			return WrapRelationError(relName, modelType.Name(), ErrInvalidRelation)
		}

		if len(results) == 0 {
			return nil
		}

		res0 := reflect.ValueOf(results[0])
		retVals := method.Func.Call([]reflect.Value{res0})
		configValue := retVals[0]
		if configValue.Kind() == reflect.Interface && !configValue.IsNil() {
			configValue = configValue.Elem()
		}
		if (configValue.Kind() == reflect.Interface || configValue.Kind() == reflect.Pointer) && configValue.IsNil() {
			return WrapRelationError(relName, modelType.Name(), ErrInvalidRelation)
		}
		relConfig := retVals[0].Interface()

		if rel, ok := relConfig.(Relation); ok {
			// Dynamic MorphTo loading is unsupported; never report success while
			// leaving a requested relation silently unloaded.
			if rel.RelationType() == RelationMorphTo {
				return WrapRelationError(relName, modelType.Name(), fmt.Errorf("%w: nested MorphTo loading is unsupported; load it through the related model", ErrInvalidRelation))
			}
			info := ParseModelType(modelType)
			for _, parent := range results {
				field := info.GetRelationField(reflect.ValueOf(parent).Elem(), relName)
				if field.IsValid() && field.CanSet() {
					field.SetZero()
				}
			}
			switch rel.RelationType() {
			case RelationHasMany, RelationHasOne:
				if err := m.loadHasManyDynamic(ctx, results, modelType, relConfig, relName, group.Cols, group.Subs); err != nil {
					return err
				}
			case RelationBelongsTo:
				if err := m.loadBelongsToDynamic(ctx, results, modelType, relConfig, relName, group.Cols, group.Subs); err != nil {
					return err
				}
			case RelationBelongsToMany:
				if err := m.loadBelongsToManyDynamic(ctx, results, modelType, relConfig, relName, group.Cols, group.Subs); err != nil {
					return err
				}
			case RelationMorphOne:
				if err := m.loadMorphOneOrManyDynamic(ctx, results, modelType, relConfig, relName, group.Cols, group.Subs); err != nil {
					return err
				}
			case RelationMorphMany:
				if err := m.loadMorphOneOrManyDynamic(ctx, results, modelType, relConfig, relName, group.Cols, group.Subs); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (m *Model[T]) loadHasManyDynamic(ctx context.Context, results []any, modelType reflect.Type, relConfig any, relName string, cols string, subRelations []string) error {
	rel, ok := relConfig.(Relation)
	if !ok {
		return fmt.Errorf("loadHasManyDynamic: expected Relation interface, got %T", relConfig)
	}
	valConfig := reflect.ValueOf(relConfig)
	if valConfig.Kind() == reflect.Pointer {
		valConfig = valConfig.Elem()
	}
	modelInfo := ParseModelType(modelType)
	ids := make([]any, len(results))
	pkField := modelInfo.PrimaryKey
	localKey := valConfig.FieldByName("LocalKey").String()
	if localKey != "" {
		pkField = localKey
		if _, ok := modelInfo.Columns[localKey]; !ok {
			return fmt.Errorf("zorm: %w: local key %q", ErrColumnNotFound, localKey)
		}
	}

	for i, res := range results {
		val := reflect.ValueOf(res).Elem()
		if field, ok := modelInfo.Columns[pkField]; ok {
			// Use FieldByIndex for access instead of FieldByName O(n)
			ids[i] = fieldDatabaseValue(m.relationField(val, field))
		} else {
			ids[i] = fieldDatabaseValue(val.FieldByName("ID"))
		}
	}

	constraints, err := m.dynamicRelationConstraints(ctx, rel, relName)
	if err != nil {
		return err
	}

	relatedPtr := rel.NewRelated()
	relatedType := reflect.TypeOf(relatedPtr).Elem()
	relatedInfo := ParseModelType(relatedType)

	foreignKey := valConfig.FieldByName("ForeignKey").String()
	if foreignKey == "" {
		foreignKey = ToSnakeCase(modelType.Name()) + "_id"
	}

	tableName := relatedInfo.TableName
	if override := valConfig.FieldByName("Table").String(); override != "" {
		tableName = override
	}

	relatedResults, err := m.loadRelationQuery(ctx, relatedInfo, foreignKey, ids, cols, tableName, constraints)
	if err != nil {
		return err
	}

	if err := m.finishRelatedResults(ctx, relConfig, relatedResults, relatedInfo); err != nil {
		return err
	}

	if len(subRelations) > 0 && len(relatedResults) > 0 {
		if err := m.loadNestedRelations(ctx, relatedResults, relatedType, subRelations, relName); err != nil {
			return err
		}
	}

	relatedMap := make(map[string][]reflect.Value, len(relatedResults))
	for _, res := range relatedResults {
		val := reflect.ValueOf(res).Elem()
		if field, ok := relatedInfo.Columns[foreignKey]; ok {
			// Use FieldByIndex for access instead of FieldByName O(n)
			fkKey := anyToKeyString(fieldDatabaseValue(m.relationField(val, field)))
			relatedMap[fkKey] = append(relatedMap[fkKey], reflect.ValueOf(res))
		}
	}

	for i, parent := range results {
		parentVal := reflect.ValueOf(parent).Elem()
		parentID := anyToKeyString(ids[i])

		if children, ok := relatedMap[parentID]; ok {
			relField := modelInfo.GetRelationField(parentVal, relName)
			if relField.IsValid() && relField.CanSet() {
				m.setRelationValue(relField, children)
			}
		}
	}

	return nil
}

func (m *Model[T]) loadBelongsToDynamic(ctx context.Context, results []any, modelType reflect.Type, relConfig any, relName string, cols string, subRelations []string) error {
	modelInfo := ParseModelType(modelType)

	valConfig := reflect.ValueOf(relConfig)
	if valConfig.Kind() == reflect.Ptr {
		valConfig = valConfig.Elem()
	}
	foreignKey := valConfig.FieldByName("ForeignKey").String()
	ownerKey := valConfig.FieldByName("OwnerKey").String()

	if foreignKey == "" {
		foreignKey = ToSnakeCase(relName) + "_id"
	}

	// Collect FK values from parent results
	fks := make([]any, 0, len(results))
	fkMap := make(map[string][]int, len(results))

	for i, res := range results {
		val := reflect.ValueOf(res).Elem()

		var fieldVal reflect.Value
		if field, ok := modelInfo.Columns[foreignKey]; ok {
			fieldVal = m.relationField(val, field)
		} else {
			parts := strings.Split(foreignKey, "_")
			for j, p := range parts {
				if p == "id" {
					parts[j] = "ID"
				} else if len(p) > 0 {
					parts[j] = strings.ToUpper(p[:1]) + p[1:]
				}
			}
			fieldVal = val.FieldByName(strings.Join(parts, ""))
		}

		if !fieldVal.IsValid() {
			continue
		}

		var fkVal any
		if fieldVal.Kind() == reflect.Pointer {
			if fieldVal.IsNil() {
				continue
			}
			fkVal = fieldDatabaseValue(fieldVal.Elem())
		} else {
			fkVal = fieldDatabaseValue(fieldVal)
		}

		// A non-nil pointer makes zero a present key rather than SQL NULL.
		if fieldVal.Kind() != reflect.Pointer && isZero(fkVal) {
			continue
		}

		fkKey := anyToKeyString(fkVal)
		if _, exists := fkMap[fkKey]; exists {
			fkMap[fkKey] = append(fkMap[fkKey], i)
		} else {
			fks = append(fks, fkVal)
			fkMap[fkKey] = []int{i}
		}
	}

	if len(fks) == 0 {
		return nil
	}

	rel, ok := relConfig.(Relation)
	if !ok {
		return fmt.Errorf("loadBelongsToDynamic: expected Relation interface, got %T", relConfig)
	}

	constraints, err := m.dynamicRelationConstraints(ctx, rel, relName)
	if err != nil {
		return err
	}

	relatedPtr := rel.NewRelated()
	relatedType := reflect.TypeOf(relatedPtr).Elem()
	relatedInfo := ParseModelType(relatedType)

	if ownerKey == "" {
		ownerKey = relatedInfo.PrimaryKey
	}

	relTable := valConfig.FieldByName("Table").String()
	relatedResults, err := m.loadRelationQuery(ctx, relatedInfo, ownerKey, fks, cols, relTable, constraints)
	if err != nil {
		return err
	}

	if err := m.finishRelatedResults(ctx, relConfig, relatedResults, relatedInfo); err != nil {
		return err
	}

	if len(subRelations) > 0 && len(relatedResults) > 0 {
		if err := m.loadNestedRelations(ctx, relatedResults, relatedType, subRelations, relName); err != nil {
			return err
		}
	}

	relatedByPK := make(map[string]reflect.Value, len(relatedResults))
	ownerKeyFieldInfo, hasOwnerKeyField := relatedInfo.Columns[ownerKey]

	for _, res := range relatedResults {
		val := reflect.ValueOf(res).Elem()
		var resPK any
		if hasOwnerKeyField {
			resPK = fieldDatabaseValue(m.relationField(val, ownerKeyFieldInfo))
		} else {
			resPK = fieldDatabaseValue(val.FieldByName("ID"))
		}
		pkKey := anyToKeyString(resPK)
		relatedByPK[pkKey] = reflect.ValueOf(res)
	}

	for fkKey, indices := range fkMap {
		relatedRecord, found := relatedByPK[fkKey]
		if !found || !relatedRecord.IsValid() {
			continue
		}
		for _, idx := range indices {
			parent := results[idx]
			parentVal := reflect.ValueOf(parent).Elem()
			relField := modelInfo.GetRelationField(parentVal, relName)
			if relField.IsValid() && relField.CanSet() {
				m.setRelationValue(relField, []reflect.Value{relatedRecord})
			}
		}
	}

	return nil
}

func (m *Model[T]) loadBelongsToManyDynamic(ctx context.Context, results []any, modelType reflect.Type, relConfig any, relName string, cols string, subRelations []string) error {
	modelInfo := ParseModelType(modelType)

	valConfig := reflect.ValueOf(relConfig)
	if valConfig.Kind() == reflect.Ptr {
		valConfig = valConfig.Elem()
	}

	pivotTable := valConfig.FieldByName("PivotTable").String()
	foreignKey := valConfig.FieldByName("ForeignKey").String()
	relatedKey := valConfig.FieldByName("RelatedKey").String()
	localKey := valConfig.FieldByName("LocalKey").String()
	relatedPK := valConfig.FieldByName("RelatedPK").String()

	if pivotTable == "" {
		return fmt.Errorf("BelongsToMany requires PivotTable")
	}

	// Get IDs from results
	ids := make([]any, len(results))
	if localKey == "" {
		localKey = modelInfo.PrimaryKey
	}
	keyField := modelInfo.Columns[localKey]
	if keyField == nil {
		keyField = modelInfo.Fields[localKey]
	}
	if keyField == nil {
		return nil
	}

	for i, res := range results {
		val := reflect.ValueOf(res).Elem()
		ids[i] = fieldDatabaseValue(m.relationField(val, keyField))
	}

	if foreignKey == "" {
		foreignKey = ToSnakeCase(modelType.Name()) + "_id"
	}
	if relatedKey == "" {
		rel, ok := relConfig.(Relation)
		if !ok {
			return fmt.Errorf("BelongsToMany: expected Relation interface, got %T", relConfig)
		}
		relatedPtr := rel.NewRelated()
		relatedType := reflect.TypeOf(relatedPtr).Elem()
		relatedKey = ToSnakeCase(relatedType.Name()) + "_id"
	}

	// Query Pivot Table
	var pivotSb strings.Builder
	pivotSb.WriteString("SELECT ")
	pivotSb.WriteString(sqlColumn(foreignKey))
	pivotSb.WriteString(", ")
	pivotSb.WriteString(sqlColumn(relatedKey))
	pivotSb.WriteString(" FROM ")
	pivotSb.WriteString(pivotTable)
	pivotSb.WriteString(" WHERE ")
	inFrag, args, err := buildInClause(foreignKey, ids, m.effectiveDialect())
	if err != nil {
		return err
	}
	pivotSb.WriteString(inFrag)

	rows, err := m.queryReadRows(ctx, m.effectiveDialect().rebind(pivotSb.String()), args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	pivotMap := make(map[string][]string, len(results))
	allRelatedIDs := make([]any, 0, len(results))
	relatedIDSet := make(map[string]bool, len(results))

	for rows.Next() {
		var fID, rID any
		if err := rows.Scan(&fID, &rID); err != nil {
			return err
		}
		fKey := anyToKeyString(fID)
		rKey := anyToKeyString(rID)
		pivotMap[fKey] = append(pivotMap[fKey], rKey)
		if !relatedIDSet[rKey] {
			relatedIDSet[rKey] = true
			allRelatedIDs = append(allRelatedIDs, rID)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}

	if len(allRelatedIDs) == 0 {
		return nil
	}

	rel, ok := relConfig.(Relation)
	if !ok {
		return fmt.Errorf("BelongsToMany: expected Relation interface, got %T", relConfig)
	}
	relatedPtr := rel.NewRelated()
	relatedType := reflect.TypeOf(relatedPtr).Elem()
	relatedInfo := ParseModelType(relatedType)

	joinKey := relatedPK
	if joinKey == "" {
		joinKey = relatedInfo.PrimaryKey
	}

	constraints, err := m.dynamicRelationConstraints(ctx, rel, relName)
	if err != nil {
		return err
	}

	relTable := valConfig.FieldByName("Table").String()
	queryConstraints := constraints
	if constraints != nil {
		copy := *constraints
		copy.limit = 0
		queryConstraints = &copy
	}
	relatedResults, err := m.loadRelationQuery(ctx, relatedInfo, joinKey, allRelatedIDs, cols, relTable, queryConstraints)
	if err != nil {
		return err
	}

	if err := m.finishRelatedResults(ctx, relConfig, relatedResults, relatedInfo); err != nil {
		return err
	}

	if len(subRelations) > 0 && len(relatedResults) > 0 {
		if err := m.loadNestedRelations(ctx, relatedResults, relatedType, subRelations, relName); err != nil {
			return err
		}
	}

	relatedIdxMap := make(map[string]reflect.Value, len(relatedResults))
	joinKeyFieldInfo := relatedInfo.Columns[joinKey]
	if joinKeyFieldInfo == nil {
		return fmt.Errorf("join key column %s not found in related model", joinKey)
	}
	for _, res := range relatedResults {
		val := reflect.ValueOf(res).Elem()
		rID := fieldDatabaseValue(m.relationField(val, joinKeyFieldInfo))
		rKey := anyToKeyString(rID)
		relatedIdxMap[rKey] = reflect.ValueOf(res)
	}

	relatedOrder := make(map[string]int, len(relatedResults))
	for i, res := range relatedResults {
		value := fieldDatabaseValue(m.relationField(reflect.ValueOf(res).Elem(), joinKeyFieldInfo))
		relatedOrder[anyToKeyString(value)] = i
	}

	for i, parent := range results {
		parentVal := reflect.ValueOf(parent).Elem()
		parentID := ids[i]
		parentKey := anyToKeyString(parentID)

		rIDs, found := pivotMap[parentKey]
		if !found {
			continue
		}

		children := make([]reflect.Value, 0, len(rIDs))
		for _, rKey := range rIDs {
			if child, ok := relatedIdxMap[rKey]; ok {
				children = append(children, child)
			}
		}

		if constraints != nil {
			if len(constraints.orderBys) > 0 {
				sort.SliceStable(children, func(i, j int) bool {
					left := fieldDatabaseValue(m.relationField(children[i].Elem(), joinKeyFieldInfo))
					right := fieldDatabaseValue(m.relationField(children[j].Elem(), joinKeyFieldInfo))
					return relatedOrder[anyToKeyString(left)] < relatedOrder[anyToKeyString(right)]
				})
			}
			if constraints.limit > 0 && len(children) > constraints.limit {
				children = children[:constraints.limit]
			}
		}

		if len(children) > 0 {
			relField := modelInfo.GetRelationField(parentVal, relName)
			if relField.IsValid() && relField.CanSet() {
				m.setRelationValue(relField, children)
			}
		}
	}

	return nil
}

func (m *Model[T]) loadMorphOneOrManyDynamic(ctx context.Context, results []any, modelType reflect.Type, relConfig any, relName string, cols string, subRelations []string) error {
	modelInfo := ParseModelType(modelType)

	ids := make([]any, len(results))
	pkField := modelInfo.PrimaryKey

	for i, res := range results {
		val := reflect.ValueOf(res).Elem()
		if field, ok := modelInfo.Columns[pkField]; ok {
			ids[i] = fieldDatabaseValue(m.relationField(val, field))
		} else {
			ids[i] = fieldDatabaseValue(val.FieldByName("ID"))
		}
	}

	rel, ok := relConfig.(Relation)
	if !ok {
		return fmt.Errorf("loadMorphOneOrManyDynamic: expected Relation interface, got %T", relConfig)
	}

	constraints, err := m.dynamicRelationConstraints(ctx, rel, relName)
	if err != nil {
		return err
	}

	relatedPtr := rel.NewRelated()
	relatedType := reflect.TypeOf(relatedPtr).Elem()
	relatedInfo := ParseModelType(relatedType)

	valConfig := reflect.ValueOf(relConfig)
	if valConfig.Kind() == reflect.Ptr {
		valConfig = valConfig.Elem()
	}
	typeColumn := valConfig.FieldByName("Type").String()
	idColumn := valConfig.FieldByName("ID").String()

	if typeColumn == "" || idColumn == "" {
		return fmt.Errorf("MorphOne/MorphMany requires Type and ID columns")
	}

	parentType := modelInfo.MorphType

	relTable := valConfig.FieldByName("Table").String()
	tableName := relatedInfo.TableName
	if relTable != "" {
		tableName = relTable
	}

	inFrag, inArgs, err := buildInClause(idColumn, ids, m.effectiveDialect())
	if err != nil {
		return err
	}
	var where strings.Builder
	where.WriteString(sqlColumn(typeColumn) + " = ? AND " + inFrag)
	args := append([]any{parentType}, inArgs...)
	if constraints != nil {
		if len(constraints.wheres) > 0 {
			where.WriteString(" AND (")
			writeWhereConditions(&where, constraints.wheres)
			where.WriteByte(')')
		}
		args = append(args, constraints.args...)
	}
	query := buildRelationQuery(cols, tableName, where.String(), idColumn, constraints)
	rows, err := m.queryReadRows(ctx, m.effectiveDialect().rebind(query), args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	relatedResults, err := m.scanRowsDynamic(ctx, rows, relatedInfo)
	if err != nil {
		return err
	}

	if err := m.finishRelatedResults(ctx, relConfig, relatedResults, relatedInfo); err != nil {
		return err
	}

	if len(subRelations) > 0 && len(relatedResults) > 0 {
		if err := m.loadNestedRelations(ctx, relatedResults, relatedType, subRelations, relName); err != nil {
			return err
		}
	}

	relatedMap := make(map[string][]reflect.Value, len(relatedResults))
	for _, res := range relatedResults {
		val := reflect.ValueOf(res).Elem()
		if field, ok := relatedInfo.Columns[idColumn]; ok {
			fkKey := anyToKeyString(fieldDatabaseValue(m.relationField(val, field)))
			relatedMap[fkKey] = append(relatedMap[fkKey], reflect.ValueOf(res))
		}
	}

	for i, parent := range results {
		parentVal := reflect.ValueOf(parent).Elem()
		parentID := anyToKeyString(ids[i])

		if children, ok := relatedMap[parentID]; ok {
			relField := modelInfo.GetRelationField(parentVal, relName)
			if relField.IsValid() && relField.CanSet() {
				m.setRelationValue(relField, children)
			}
		}
	}

	return nil
}

// pivotParentID resolves the same local key used by the eager loader.
func (m *Model[T]) pivotParentID(entity *T, localKey string) (any, error) {
	if entity == nil {
		return nil, ErrNilPointer
	}
	if localKey == "" {
		localKey = m.modelInfo.PrimaryKey
		if _, ok := m.modelInfo.Columns[localKey]; !ok {
			localKey = "ID"
		}
	}
	field, ok := m.modelInfo.Columns[localKey]
	if !ok {
		field, ok = m.modelInfo.Fields[localKey]
	}
	if !ok {
		return nil, fmt.Errorf("zorm: %w: local key %q", ErrColumnNotFound, localKey)
	}
	return fieldDatabaseValue(reflect.ValueOf(entity).Elem().FieldByIndex(field.Index)), nil
}

// Attach inserts rows into the pivot table for a BelongsToMany relation.
// pivotData: map[any]map[string]any (RelatedID -> {Column: Value})
func (m *Model[T]) Attach(ctx context.Context, entity *T, relation string, ids []any, pivotData map[any]map[string]any) (err error) {
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	if entity == nil {
		return ErrNilPointer
	}
	if len(ids) == 0 {
		return nil
	}

	// 1. Get Relation Config
	var t T
	methodVal := reflect.ValueOf(&t).MethodByName(relation)
	if !methodVal.IsValid() {
		methodVal = reflect.ValueOf(&t).MethodByName(relation + "Relation")
	}
	relConfig, err := callRelationConfig(methodVal, relation, m.modelInfo.Type.Name())
	if err != nil {
		return err
	}

	// Check if it's a BelongsToMany struct
	valConfig := reflect.ValueOf(relConfig)
	if valConfig.Kind() == reflect.Ptr {
		valConfig = valConfig.Elem()
	}
	if !strings.Contains(valConfig.Type().String(), "BelongsToMany") {
		return WrapRelationError(relation, fmt.Sprintf("%T", t), ErrInvalidRelation)
	}
	pivotTable := valConfig.FieldByName("PivotTable").String()
	foreignKey := valConfig.FieldByName("ForeignKey").String()
	relatedKey := valConfig.FieldByName("RelatedKey").String()

	if pivotTable == "" {
		return WrapRelationError(relation, "pivot", ErrInvalidConfig)
	}

	// Validate relation identifiers to prevent SQL injection
	if err := validateColumnIdentifier(pivotTable); err != nil {
		return fmt.Errorf("invalid pivot table name: %w", err)
	}

	// 2. Get Parent ID
	parentID, err := m.pivotParentID(entity, valConfig.FieldByName("LocalKey").String())
	if err != nil {
		return err
	}

	if foreignKey == "" {
		foreignKey = ToSnakeCase(m.modelInfo.Type.Name()) + "_id"
	}
	if relatedKey == "" {
		return WrapRelationError(relation, "pivot", ErrInvalidConfig)
	}

	// Validate key columns
	if err := validateColumnIdentifier(foreignKey); err != nil {
		return fmt.Errorf("invalid foreign key name: %w", err)
	}
	if err := validateColumnIdentifier(relatedKey); err != nil {
		return fmt.Errorf("invalid related key name: %w", err)
	}

	// 3. Bulk Insert
	// We need to collect all columns first to ensure consistency
	// Base columns: foreignKey, relatedKey
	// Additional columns from pivotData

	// Find all unique pivot columns
	pivotColsMap := make(map[string]bool)
	// Match metadata by database value, including binary IDs represented by
	// string keys, and reject ambiguous entries before writing any rows.
	pivotDataByKey := make(map[string]map[string]any, len(pivotData))
	for id, data := range pivotData {
		key := anyToKeyString(id)
		if _, exists := pivotDataByKey[key]; exists {
			return fmt.Errorf("zorm: %w: duplicate pivot data for key %q", ErrInvalidConfig, key)
		}
		pivotDataByKey[key] = data
		for k := range data {
			pivotColsMap[k] = true
		}
	}

	// Sorted so the same attach always emits the same INSERT column list,
	// instead of one statement shape per map iteration order.
	extraCols := sortedKeys(pivotColsMap)
	for _, k := range extraCols {
		// Validate extra column names
		if err := validateColumnIdentifier(k); err != nil {
			return fmt.Errorf("invalid pivot column name %q: %w", k, err)
		}
	}

	// Build Query
	var cols []string
	cols = append(cols, foreignKey, relatedKey)
	cols = append(cols, extraCols...)

	maxParams := maxInArgs
	if m.effectiveDialect() == DialectSQLite {
		maxParams = 32766
	}
	if len(cols) > maxParams {
		return fmt.Errorf("zorm: %w: Attach column count %d exceeds parameter limit %d", ErrInvalidModel, len(cols), maxParams)
	}
	batchSize := maxParams / len(cols)
	prefix := "INSERT INTO " + pivotTable + " (" + sqlColumns(cols, sqlColumn) + ") VALUES "
	rowPlaceholders := "(" + strings.TrimSuffix(strings.Repeat("?,", len(cols)), ",") + ")"

	// Pivot inserts are writes: always route to the primary.
	if err := m.validateDatabase(true); err != nil {
		return err
	}
	run := func(q *Model[T]) error {
		for start := 0; start < len(ids); start += batchSize {
			batch := ids[start:min(start+batchSize, len(ids))]
			var sb strings.Builder
			sb.WriteString(prefix)
			args := make([]any, 0, len(batch)*len(cols))
			for i, id := range batch {
				if i > 0 {
					sb.WriteString(", ")
				}
				sb.WriteString(rowPlaceholders)
				args = append(args, parentID, id)
				data := pivotDataByKey[anyToKeyString(id)]
				for _, col := range extraCols {
					args = append(args, data[col])
				}
			}
			if _, err := q.queryerForWrite().ExecContext(ctx, m.effectiveDialect().rebind(sb.String()), args...); err != nil {
				return err
			}
		}
		return nil
	}
	if len(ids) <= batchSize {
		return run(m)
	}
	if m.tx == nil {
		return m.withAutoTx(ctx, run)
	}

	// Keep a multi-statement Attach as atomic as the original single INSERT,
	// without rolling back unrelated work in a caller-owned transaction.
	const savepoint = "zorm_pivot_attach"
	if _, err := m.tx.ExecContext(ctx, "SAVEPOINT "+savepoint); err != nil {
		return err
	}
	completed := false
	defer func() {
		cleanupCtx := context.WithoutCancel(ctx)
		if !completed || err != nil {
			if _, rbErr := m.tx.ExecContext(cleanupCtx, "ROLLBACK TO SAVEPOINT "+savepoint); rbErr != nil {
				err = errors.Join(err, fmt.Errorf("%w: %w", ErrRollbackFailed, rbErr))
				return
			}
		}
		if _, releaseErr := m.tx.ExecContext(cleanupCtx, "RELEASE SAVEPOINT "+savepoint); releaseErr != nil {
			err = errors.Join(err, releaseErr)
		}
	}()
	err = run(m)
	completed = true
	return err
}

// Detach deletes rows from the pivot table.
func (m *Model[T]) Detach(ctx context.Context, entity *T, relation string, ids []any) error {
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	if entity == nil {
		return ErrNilPointer
	}
	// 1. Get Relation Config (Same as Attach)
	var t T
	methodVal := reflect.ValueOf(&t).MethodByName(relation)
	if !methodVal.IsValid() {
		methodVal = reflect.ValueOf(&t).MethodByName(relation + "Relation")
	}
	relConfig, err := callRelationConfig(methodVal, relation, m.modelInfo.Type.Name())
	if err != nil {
		return err
	}

	valConfig := reflect.ValueOf(relConfig)
	if valConfig.Kind() == reflect.Ptr {
		valConfig = valConfig.Elem()
	}
	if valConfig.Type().Name() != "BelongsToMany" {
		// Strict check might fail if package name included? "zorm.BelongsToMany"
		if !strings.Contains(valConfig.Type().String(), "BelongsToMany") {
			return WrapRelationError(relation, m.modelInfo.Type.Name(), ErrInvalidRelation)
		}
	}

	pivotTable := valConfig.FieldByName("PivotTable").String()
	foreignKey := valConfig.FieldByName("ForeignKey").String()
	relatedKey := valConfig.FieldByName("RelatedKey").String()

	if pivotTable == "" {
		return fmt.Errorf("pivot table not defined")
	}

	// Validate relation identifiers to prevent SQL injection
	if err := validateColumnIdentifier(pivotTable); err != nil {
		return fmt.Errorf("invalid pivot table name: %w", err)
	}

	// 2. Get Parent ID
	parentID, err := m.pivotParentID(entity, valConfig.FieldByName("LocalKey").String())
	if err != nil {
		return err
	}

	if foreignKey == "" {
		foreignKey = ToSnakeCase(m.modelInfo.Type.Name()) + "_id"
	}

	// Validate foreign key column
	if err := validateColumnIdentifier(foreignKey); err != nil {
		return fmt.Errorf("invalid foreign key name: %w", err)
	}

	// 3. Delete
	var sb strings.Builder
	sb.WriteString("DELETE FROM ")
	sb.WriteString(pivotTable)
	sb.WriteString(" WHERE ")
	sb.WriteString(sqlColumn(foreignKey))
	sb.WriteString(" = ?")
	args := []any{parentID}

	if len(ids) > 0 {
		if relatedKey == "" {
			return fmt.Errorf("RelatedKey must be defined for Detach with IDs")
		}
		// Validate related key column
		if err := validateColumnIdentifier(relatedKey); err != nil {
			return fmt.Errorf("invalid related key name: %w", err)
		}
		sb.WriteString(" AND ")
		inFrag, inArgs, err := buildInClause(relatedKey, ids, m.effectiveDialect())
		if err != nil {
			return err
		}
		sb.WriteString(inFrag)
		args = append(args, inArgs...)
	}

	// Pivot deletes are writes: always route to the primary.
	if err := m.validateDatabase(true); err != nil {
		return err
	}
	_, err = m.queryerForWrite().ExecContext(ctx, m.effectiveDialect().rebind(sb.String()), args...)
	return err
}

// Sync synchronizes the association with the given IDs.
// It attaches missing IDs and detaches IDs that are not in the new list.
// pivotData: map[any]map[string]any (RelatedID -> {Column: Value})
//
// Sync reads the current pivot state and then issues a DELETE and an INSERT.
// Those three statements run in a single transaction so a failing attach cannot
// leave the association half-synced, and so the diff cannot be invalidated by a
// concurrent writer between the read and the writes. When the model is already
// bound to a transaction, a savepoint protects the caller's work.
func (m *Model[T]) Sync(ctx context.Context, entity *T, relation string, ids []any, pivotData map[any]map[string]any) (err error) {
	if err := m.GetBuildErr(); err != nil {
		return err
	}
	if entity == nil {
		return ErrNilPointer
	}
	if m.tx == nil {
		return m.Transaction(ctx, func(tx *Tx) error {
			return m.WithTx(tx).syncPivot(ctx, entity, relation, ids, pivotData)
		})
	}

	const savepoint = "zorm_pivot_sync"
	if _, err := m.tx.ExecContext(ctx, "SAVEPOINT "+savepoint); err != nil {
		return err
	}
	completed := false
	defer func() {
		cleanupCtx := context.WithoutCancel(ctx)
		if !completed || err != nil {
			if _, rbErr := m.tx.ExecContext(cleanupCtx, "ROLLBACK TO SAVEPOINT "+savepoint); rbErr != nil {
				err = errors.Join(err, fmt.Errorf("%w: %w", ErrRollbackFailed, rbErr))
				return
			}
		}
		if _, releaseErr := m.tx.ExecContext(cleanupCtx, "RELEASE SAVEPOINT "+savepoint); releaseErr != nil {
			err = errors.Join(err, releaseErr)
		}
	}()
	err = m.syncPivot(ctx, entity, relation, ids, pivotData)
	completed = true
	return err
}

// syncPivot performs the read-diff-write of Sync on the receiver's connection.
// The receiver is expected to be transaction-bound; Sync arranges that.
func (m *Model[T]) syncPivot(ctx context.Context, entity *T, relation string, ids []any, pivotData map[any]map[string]any) error {
	// 1. Get Relation Config
	var t T
	methodVal := reflect.ValueOf(&t).MethodByName(relation)
	if !methodVal.IsValid() {
		// Try with "Relation" suffix
		methodVal = reflect.ValueOf(&t).MethodByName(relation + "Relation")
	}
	relConfig, err := callRelationConfig(methodVal, relation, m.modelInfo.Type.Name())
	if err != nil {
		return err
	}

	valConfig := reflect.ValueOf(relConfig)
	if valConfig.Kind() == reflect.Ptr {
		valConfig = valConfig.Elem()
	}
	if !strings.Contains(valConfig.Type().String(), "BelongsToMany") {
		return WrapRelationError(relation, m.modelInfo.Type.Name(), ErrInvalidRelation)
	}

	pivotTable := valConfig.FieldByName("PivotTable").String()
	foreignKey := valConfig.FieldByName("ForeignKey").String()
	relatedKey := valConfig.FieldByName("RelatedKey").String()

	if pivotTable == "" {
		return fmt.Errorf("pivot table not defined")
	}

	// Validate relation identifiers to prevent SQL injection
	if err := validateColumnIdentifier(pivotTable); err != nil {
		return fmt.Errorf("invalid pivot table name: %w", err)
	}

	// 2. Get Parent ID
	parentID, err := m.pivotParentID(entity, valConfig.FieldByName("LocalKey").String())
	if err != nil {
		return err
	}

	if foreignKey == "" {
		foreignKey = ToSnakeCase(m.modelInfo.Type.Name()) + "_id"
	}
	if relatedKey == "" {
		return fmt.Errorf("RelatedKey must be defined for Sync")
	}

	// Validate key columns
	if err := validateColumnIdentifier(foreignKey); err != nil {
		return fmt.Errorf("invalid foreign key name: %w", err)
	}
	if err := validateColumnIdentifier(relatedKey); err != nil {
		return fmt.Errorf("invalid related key name: %w", err)
	}

	if m.effectiveDialect() == DialectPostgres {
		// Lock the parent even when it has no pivot rows yet. Locking only
		// existing pivot rows leaves concurrent initial Sync calls unprotected.
		localKey := valConfig.FieldByName("LocalKey").String()
		if localKey == "" {
			localKey = m.modelInfo.PrimaryKey
		}
		if field, ok := m.modelInfo.Fields[localKey]; ok {
			localKey = field.Column
		}
		if err := validateColumnIdentifier(localKey); err != nil {
			return err
		}
		query := "SELECT " + sqlColumn(localKey) + " FROM " + m.TableName() + " WHERE " + sqlColumn(localKey) + " = ? FOR UPDATE"
		if _, err := m.queryerForWrite().ExecContext(ctx, m.effectiveDialect().rebind(query), parentID); err != nil {
			return err
		}
	}

	// 3. Get Current IDs
	var sb strings.Builder
	sb.WriteString("SELECT ")
	sb.WriteString(sqlColumn(relatedKey))
	sb.WriteString(" FROM ")
	sb.WriteString(pivotTable)
	sb.WriteString(" WHERE ")
	sb.WriteString(sqlColumn(foreignKey))
	sb.WriteString(" = ?")
	query := sb.String()
	// Read current pivot state from the primary: the subsequent attach/detach
	// diff must not be computed against a lagging replica.
	rows, err := m.queryerForWrite().QueryContext(ctx, m.effectiveDialect().rebind(query), parentID)
	if err != nil {
		return err
	}
	defer rows.Close()

	currentIDs := make(map[string]any) // string key -> original value
	for rows.Next() {
		var id any
		if err := rows.Scan(&id); err != nil {
			return err
		}
		key := anyToKeyString(id)
		currentIDs[key] = id
	}
	if err := rows.Err(); err != nil {
		return err
	}

	// 4. Determine Attach and Detach
	var toAttach []any
	var toDetach []any

	// Normalize input IDs to map for lookup
	newIDsMap := make(map[string]any, len(ids)) // string key -> original value
	for _, id := range ids {
		key := anyToKeyString(id)
		newIDsMap[key] = id
	}

	// Find toAttach (in new but not in current) - O(n) instead of O(n²)
	for key, id := range newIDsMap {
		if _, exists := currentIDs[key]; !exists {
			toAttach = append(toAttach, id)
		}
	}

	// Find toDetach (in current but not in new) - O(n) instead of O(n²)
	for key, curID := range currentIDs {
		if _, exists := newIDsMap[key]; !exists {
			toDetach = append(toDetach, curID)
		}
	}

	// 5. Execute
	if len(toDetach) > 0 {
		if err := m.Detach(ctx, entity, relation, toDetach); err != nil {
			return err
		}
	}

	if len(toAttach) > 0 {
		if err := m.Attach(ctx, entity, relation, toAttach, pivotData); err != nil {
			return err
		}
	}

	return nil
}
