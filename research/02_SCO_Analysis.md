# 02 — Schema Change Operation (SCO) Analysis

**Scope Note:** All source code observations apply strictly to the **inspected repository snapshot** (`uschema-engineering-main`). This report analyzes the four target Orion SCOs (**ADD attribute**, **DELETE feature**, **RENAME feature**, and **CAST attribute**) and defines the refined scope for the initial research prototype.

---

## 1. Operation-by-Operation Analysis

### 1.1 `ADD ATTR` (Attribute Add)

| Dimension | Details & Source Evidence |
|---|---|
| **Grammar & Syntax** | `Orion.xtext` lines 75, 154–156:<br>`AttributeAddOp: 'ADD' 'ATTR' spec=AttributeAddSpec;`<br>`AttributeAddSpec: ( key?='+' \| ( ( optional?='?' )? ( unique?='!' )? ) ) selector=SingleFeatureSelector ( ':' type=DataType ( '(' defaultValue=DefaultValue ')' )? )?;` |
| **Internal Representation** | `AttributeAddOp` → `AttributeAddSpec` containing `key` (boolean), `optional` (boolean), `unique` (boolean), `selector` (`SingleFeatureSelector`: `ref` or `forAll='*'`, optional `variations[]`, single `target`), `type` (`DataType`), `defaultValue` (`String`). |
| **Input Parameters** | Target entity/relationship (or `*`) + optional variation IDs, attribute name (supports dot-path `aggr.attr`), optional modifiers (`+`, `?`, `!`), optional `DataType`, optional `DefaultValue`. |
| **Schema Preconditions** | Paper Table I: $t \in T$, $at \notin C^t$.<br>Code (`AthenaSchemaUpdaterValidator.xtend` lines 415–424): If not `*`, `sourceSchemaT` must exist in `schema`. **Does not throw an error if the attribute already exists**; `AthenaSchemaUpdater` silently skips adding it if `getSimpleFeatureInSchemaType` is non-null (lines 735, 739, 747). |
| **Schema Postconditions** | Paper Table I: $at \in C^t$ (or in specified variations).<br>Code (`AthenaSchemaUpdater.xtend` lines 719–752): If `target` contains `.`, recursively shifts to `ADD ATTR <AggrEntity>::<innerAttr>`. Otherwise creates `SimpleFeature` and adds it to common structure (or specified variations, removing from variations if added to common). |
| **MongoDB Code Generation** | `Orion2MongoDB.xtend` lines 410–417:<br>• **In bulk:** `{updateMany: {filter: {}, update: [{$addFields: { <feature>: <defaultVal>}}], "upsert": true}}`<br>• **Single:** `.updateMany({}, [{$addFields: { <feature>: <defaultVal>}}], {upsert: true})` |
| **Default Values & Filters** | • **Filter:** Always `{}` (even when variations are specified in the selector).<br>• **Default values** (`Orion2MongoDB.xtend` lines 570–615): If `defaultValue` is provided, parsed as `Integer`, `Double`, `Boolean`, or `String`; otherwise: `NumberInt(0)` (Integer/Int/Number), `0.0` (Float/Double), `false` (Bool/Boolean), `""` (String), `ObjectId()` (Identifier), `[]` (List/Set/Tuple), `{$literal: {}}` (Map), `null` (Null or untyped). |
| **Test Cases** | `AttributeOpTest.java` (`ImportAttribute_Ops.orion`, `ScriptAttribute_Ops.orion`); `models/mongodb/ScriptAttribute_Ops.orion` → `MongoDBScriptAttribute_Ops.js`. |
| **Edge Cases & Limitations** | 1. **Variation filter ignored in MongoDB:** `filter: {}` updates *all* documents in the collection even if `Entity(1)::attr` is specified.<br>2. **`upsert: true`:** Inserts a new document containing only the added field if the collection is empty.<br>3. **String default values:** `generateDefValue` (line 593) returns `new String(defValue)` directly without adding quotes; in `MongoDBScriptAttribute_Ops.js` line 33, `"initValue"` appears quoted because the Xtext `EString` token preserves/provides the string value as serialized.<br>4. **Duplicate add:** Silently ignored at schema level, but **still emits** an `$addFields` MongoDB update (which overwrites the field in existing documents if already present!). |

**Example:**
```orion
ADD ATTR EntityToAdd::addAttrNumVal: Number (33)
```
Generated MongoDB command (`MongoDBScriptAttribute_Ops.js` line 35):
```javascript
{updateMany: {filter: {}, update: [{$addFields: { "addAttrNumVal": NumberInt(33)}}], "upsert": true}}
```

---

### 1.2 `DELETE` (Feature Delete)

| Dimension | Details & Source Evidence |
|---|---|
| **Grammar & Syntax** | `Orion.xtext` lines 69, 130–132:<br>`FeatureDeleteOp: 'DELETE' spec=FeatureDeleteSpec;`<br>`FeatureDeleteSpec: selector=MultipleFeatureSelector;` |
| **Internal Representation** | `FeatureDeleteOp` → `FeatureDeleteSpec` → `MultipleFeatureSelector` (`ref` or `forAll='*'`, optional `variations[]`, `targets[]` list of `QualifiedName`). |
| **Input Parameters** | Schema type (or `*`), optional variation IDs, one or more feature names (comma-separated, may include dot-paths). |
| **Schema Preconditions** | Paper Table I: $t \in T \land f \in F^t$.<br>Code (`AthenaSchemaUpdaterValidator.xtend` lines 280–296): If not `*`, `sourceSchemaT` must exist. If short entity or no variations specified, every target in `targets` must exist in `sourceSchemaT`. If variations *are* specified, existence per variation is **not** checked (comment on line 295). |
| **Schema Postconditions** | Paper Table I: $f \notin F^t$.<br>Code (`AthenaSchemaUpdater.xtend` lines 554–564): Calls `aHandler.removeSimpleFeatureInSchemaType` (removes from common and all variations) or `removeSimpleFeatureInVariation` for specified variations. |
| **MongoDB Code Generation** | `Orion2MongoDB.xtend` lines 363–370:<br>• **In bulk:** `{updateMany: {filter:{}, update: {$unset: { "t1": 1, "t2": 1 }}}}`<br>• **Single:** `.updateMany({}, {$unset: { "t1": 1, "t2": 1 }})` |
| **Default Values & Filters** | No default values. **Filter:** Always `{}` (ignores variation selectors). |
| **Test Cases** | `FeatureOpTest.java` (`ImportFeature_Ops.orion`, `ScriptFeature_Ops.orion`); `models/mongodb/ScriptFeature_Ops.orion` → `MongoDBScriptFeature_Ops.js`. |
| **Edge Cases & Limitations** | 1. **Variation filter ignored:** `filter: {}` deletes the field from *all* documents in the collection.<br>2. **Wildcard `*`:** Generates `db.getCollectionNames().forEach(...)`, which executes `$unset` on every collection.<br>3. **Deleting a key:** No guard prevents deleting a `+id` / `_id` key attribute in `AthenaSchemaUpdaterValidator`, though MongoDB itself forbids unsetting `_id`. |

**Example:**
```orion
DELETE EntityToRemove::attrToDel, attrToDelStr
```
Generated MongoDB command (`MongoDBScriptFeature_Ops.js` line 12):
```javascript
{updateMany: {filter:{}, update: {$unset: { "attrToDel": 1, "attrToDelStr": 1 }}}}
```

---

### 1.3 `RENAME` (Feature Rename)

| Dimension | Details & Source Evidence |
|---|---|
| **Grammar & Syntax** | `Orion.xtext` lines 70, 134–136:<br>`FeatureRenameOp: 'RENAME' spec=FeatureRenameSpec;`<br>`FeatureRenameSpec: selector=SingleFeatureSelector 'TO' name=QualifiedName;` |
| **Internal Representation** | `FeatureRenameOp` → `FeatureRenameSpec` → `selector` (`SingleFeatureSelector`), `name` (`String` via `QualifiedName`). |
| **Input Parameters** | Schema type (or `*`), optional variation IDs, single source feature name, target feature name. |
| **Schema Preconditions** | Paper Table I: $t \in T, f \in F^t, n \notin t.\text{features.names}$.<br>Code (`AthenaSchemaUpdaterValidator.xtend` lines 298–316): If not `*`, `sourceSchemaT` must exist; if no variations specified, `selector.target` must exist; `op.spec.name` must **not** already exist in `getFeaturesInSchemaTypeAndVariations(sourceSchemaT)`. |
| **Schema Postconditions** | Paper Table I: $f.\text{name} = n$.<br>Code (`AthenaSchemaUpdater.xtend` lines 566–584): Updates feature name in specified variations (or all variations + common if no variations specified) via `aHandler.setNameOfSimpleFeatureInVariation` / `setNameOfSimpleFeatureInSchemaType`. |
| **MongoDB Code Generation** | `Orion2MongoDB.xtend` lines 372–379:<br>• **In bulk:** `{updateMany: {filter: {}, update: {$rename: {"old": "new" }}}}`<br>• **Single:** `.updateMany({}, {$rename: {"old": "new"}})` |
| **Default Values & Filters** | No default values. **Filter:** Always `{}`. |
| **Test Cases** | `FeatureOpTest.java`; `models/mongodb/ScriptFeature_Ops.orion` → `MongoDBScriptFeature_Ops.js`. |
| **Edge Cases & Limitations** | 1. **MongoDB `$rename` semantics:** In MongoDB, `$rename` is a no-op if the source field does not exist in a document, and overwrites the target field if it already exists in a document (though `AthenaSchemaUpdaterValidator` blocks renaming to an existing schema feature).<br>2. **Nested/array limitation:** MongoDB's `$rename` operator cannot rename fields inside arrays of embedded documents.<br>3. **Variation filter ignored:** `filter: {}` renames the field across all documents in the collection. |

**Example:**
```orion
RENAME EntityToRemove::attrToRen TO attrTrue1
```
Generated MongoDB command (`MongoDBScriptFeature_Ops.js` line 14):
```javascript
{updateMany: {filter: {}, update: {$rename: {"attrToRen": "attrTrue1" }}}}
```

---

### 1.4 `CAST ATTR` (Attribute Cast)

| Dimension | Details & Source Evidence |
|---|---|
| **Grammar & Syntax** | `Orion.xtext` lines 76, 158–160:<br>`AttributeCastOp: 'CAST' 'ATTR' spec=AttributeOrReferenceCastSpec;`<br>`AttributeOrReferenceCastSpec: selector=MultipleFeatureSelector 'TO' type=SinglePrimitiveType;` |
| **Internal Representation** | `AttributeCastOp` → `AttributeOrReferenceCastSpec` → `selector` (`MultipleFeatureSelector`), `type` (`SinglePrimitiveType`). |
| **Input Parameters** | Schema type (or `*`), optional variation IDs, one or more attribute names, target `SinglePrimitiveType` (`String`, `Number`, `Integer`, `Int`, `Float`, `Double`, `Bool`, `Boolean`, `Identifier`, `Timestamp`). |
| **Schema Preconditions** | Paper Table I: $t \in T, at \in F^t$, scalar type $st$.<br>Code (`AthenaSchemaUpdaterValidator.xtend` lines 426–442): If not `*`, `sourceSchemaT` must exist; if short or no variations specified, all `targets` must exist in `sourceSchemaT`. |
| **Schema Postconditions** | Paper Table I: $at.\text{type} = st$.<br>Code (`AthenaSchemaUpdater.xtend` lines 754–758, 1063–1079): Calls `processTypeCast(selector, type)`, which updates feature types in specified variations and/or common body via `aHandler.setTypeOfSimpleFeatureInSchemaType` / `setTypeOfSimpleFeatureInVariation`. |
| **MongoDB Code Generation** | `Orion2MongoDB.xtend` lines 419–422, 510–517:<br>• **In bulk:** `{updateMany: {filter: {}, update: [{$set: { "t": { $convert: { input: "$t", to: <bsonType> }} }}]}}`<br>• **Single:** `.updateMany({}, [{$set: { "t" : { $convert: { input: "$t", to: <bsonType> }} }}])`<br>Uses `TypeConverter.typeToNumericBSONType` (`TypeConverter.xtend` lines 34–45): Int/Number→`16`, Float/Double→`1`, Bool→`8`, Identifier→`7`, Timestamp→`17`, String/default→`2`. |
| **Default Values & Filters** | No default values. **Filter:** Always `{}`. |
| **Test Cases** | `AttributeOpTest.java`; `models/mongodb/ScriptAttribute_Ops.orion` → `MongoDBScriptAttribute_Ops.js`. |
| **Edge Cases & Limitations** | 1. **No `onError` or `onNull` in `$convert`:** If *any* document contains an unconvertible value (e.g., `"abc"` cast to `Number` / BSON `16`), MongoDB's `$convert` throws a runtime error and aborts the `updateMany` / `bulkWrite`.<br>2. **Missing fields:** `$convert` on a missing field (`$missing`) returns `null`, meaning **`$set` materializes the missing field with value `null`** on documents that previously lacked it.<br>3. **Update pipeline syntax:** Uses `[{$set: ...}]` (aggregation pipeline update), whereas `DELETE` and `RENAME` use standard update operators (`$unset`, `$rename`). |

**Example:**
```orion
CAST ATTR EntityToCast::attrToCastNull TO Number
```
Generated MongoDB command (`MongoDBScriptAttribute_Ops.js` line 53):
```javascript
{updateMany: {filter: {}, update: [{$set: { "attrToCastNull": { $convert: { input: "$attrToCastNull", to: 16 }}  }}]}}
```

---

## 2. Refined Prototype Scope & Exclusions

To ensure semantic rigor and experimental tractability for the initial research prototype:

### Included in Initial Prototype Scope
- **Target System & Stack:** MongoDB via Python and PyMongo.
- **Operations:** `ADD ATTR`, `DELETE`, `RENAME`, `CAST ATTR` on **top-level fields** across **multiple non-empty collections**.
- **Defaults:** Deterministic default values (matching Orion's `generateDefValue` / `generateBaseValue`, excluding non-deterministic `ObjectId()` generation in fused comparisons unless seeded/deterministic).
- **Optimizations:** Dependency analysis, DAG-based reordering, and compatible operation fusion.

### Excluded from Initial Implementation (Handled Conservatively)
- Wildcard (`*`) selectors (`forAll == true`).
- Structural variation-specific operations (`Entity(v1)::attr`).
- Complex nested paths (`aggr.attr` or array-element paths).
- Concurrent client writes during migration.
- Cross-collection references (`ReferenceOp`, `Copy`, `Move`, `Morph`).
- Redundant / dead operation elimination (e.g., `ADD`→`DELETE` or `CAST`→`DELETE`), because eliminating `CAST` can alter error-abort behavior on invalid data.

Any unsupported or uncertain operation encountered in a script will be handled **conservatively** by preserving its original execution order and refusing fusion across it.
