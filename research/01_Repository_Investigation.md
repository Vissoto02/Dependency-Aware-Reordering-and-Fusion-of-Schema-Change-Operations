# 01 — Repository Investigation: U-Schema, Athena, and Orion

**Investigation Date:** 2026-11-26  
**Workspace:** `c:\DBMS`  
**Scope Note:** All findings in this report apply strictly to the **inspected repository snapshot** extracted from local ZIP archives.  
**Reference Paper:** A. Hernández Chillón, M. Klettke, D. Sevilla Ruiz, and J. García Molina, *"A Generic Schema Evolution Approach for NoSQL and Relational Databases"*, IEEE Transactions on Knowledge and Data Engineering (TKDE), Vol. 36, No. 7, July 2024, pp. 2774–2789. DOI: [10.1109/TKDE.2024.3362273](https://doi.org/10.1109/TKDE.2024.3362273) (`paper/Paper_01_Generic_Schema_Evolution_2024.pdf`).

---

## 1. Workspace Structure, Version Information, and Licensing

The workspace contains the paper, the `research/` output directory, and three extracted GitHub repositories, each exhibiting an extra nested directory of the same name due to ZIP extraction:

| Directory | Contents | Nested Root |
|---|---|---|
| `paper/` | Original 2024 IEEE TKDE paper (`Paper_01_Generic_Schema_Evolution_2024.pdf`) | — |
| `research/` | Destination for investigation reports | — |
| `uschema-main/` | Core U-Schema Ecore metamodel, utilities, and Sirius viewer | `uschema-main/uschema-main/` |
| `uschema-inference-main/` | Schema inference/extractors for MongoDB, Cassandra, Neo4j, Redis, HBase, MySQL | `uschema-inference-main/uschema-inference-main/` |
| `uschema-engineering-main/` | Athena, Orion, SkiQL, Alloy validation, CodeQL integration, and Subtypes (*Eirene*) | `uschema-engineering-main/uschema-engineering-main/` |

### Git History & Repository Version Availability
- **Verified Finding:** A recursive search for `.git` directories across `C:\DBMS` returned **no results**. All three repositories were downloaded as ZIP archives (`*-main.zip`), so Git commit history, branch metadata, tags, and exact commit hashes are **unavailable**. Comparisons between the repository snapshot and the 2024 TKDE paper are therefore based strictly on direct inspection of the source files and timestamps/comments embedded in the snapshot (e.g., `Orion.ebnf` header timestamp `Fri May 20, 2022`).

### License Information & Reproducibility Limitations
- **License Status:** A recursive search for `*LICENSE*` files across `C:\DBMS` returned **no results**, and none of the three repository `README.md` files declare a software license. (Note: `Paper_01_Generic_Schema_Evolution_2024.pdf` page 1 carries a CC BY-NC-ND 4.0 notice for the article itself, not the source code.)
- **Reproducibility Limitations:**
  - `RunningExampleMain.xtend` (line 11) references `../../es.um.uschema.xtext.athena.parent/es.um.uschema.xtext.athena/models/running_examples/tkde/performance/mongodb/`, which is **not present** in the inspected snapshot.
  - The large StackOverflow and Reddit datasets evaluated in Section VII of the 2024 TKDE paper are not included in the snapshot.
  - On the current workstation, `java.exe` and `python.exe` (Python 3.13) are on `PATH`, whereas `mvn`, `mongosh`, and `mongod` are not currently installed on `PATH`.

---

## 2. Relationships Between the Three Repositories

```
uschema-main (Core Metamodel)
 ├── es.um.uschema (Ecore metamodel + generated EMF Java classes)
 └── es.um.uschema.utils (Model I/O, USchemaFactory, USchemaHandler, comparators)
        ▲
        ├───────────────────────────────────────┐
        │ (Bundle / Maven dependency)           │ (Bundle / Maven dependency)
        │                                       │
uschema-inference-main                  uschema-engineering-main
 ├── es.um.uschema.doc2uschema          ├── es.um.uschema.xtext.athena (Athena DSL)
 ├── es.um.uschema.mongodb2uschema      │     └── depends on es.um.uschema & .utils
 ├── es.um.uschema.cassandra2uschema    ├── es.um.uschema.xtext.orion (Orion DSL & Engine)
 ├── es.um.uschema.neo4j2uschema        │     └── depends on es.um.uschema.xtext.athena
 ├── es.um.uschema.redis2uschema        ├── es.um.uschema.alloy (Alloy taxonomy validation)
 ├── es.um.uschema.hbase2uschema        ├── es.um.uschema.codeql (CodeQL co-evolution)
 └── es.um.uschema.sql2uschema          ├── es.um.uschema.subtypes (Eirene)
                                        └── es.um.uschema.xtext.skiql (SkiQL query DSL)
```

- **`uschema-main`** defines the foundational `USchema` Ecore metamodel (`es.um.uschema/model/uschema.ecore`) and model manipulation utilities (`es.um.uschema.utils`).
- **`uschema-inference-main`** extracts implicit/explicit schemas from running databases (e.g., `es.um.uschema.mongodb2uschema`, `META-INF/MANIFEST.MF` lines 8–12) into `USchema` Ecore models.
- **`uschema-engineering-main`** builds the Model-Driven Engineering (MDE) languages and engines on top of `USchema`:
  - `es.um.uschema.xtext.athena` depends on `es.um.uschema` and `es.um.uschema.utils` (`META-INF/MANIFEST.MF` lines 18–19) and provides bidirectional M2M transformations (`Athena2USchema.xtend`, `USchema2Athena.xtend`).
  - `es.um.uschema.xtext.orion` extends the Athena grammar (`grammar es.um.uschema.xtext.orion.Orion with es.um.uschema.xtext.athena.Athena`, `Orion.xtext` line 1) and depends on `es.um.uschema.xtext.athena` (`META-INF/MANIFEST.MF` line 12).

---

## 3. Programming Languages, Frameworks, and Build Tools

From `es.um.uschema.xtext.orion.parent/pom.xml`, `es.um.uschema.xtext.orion/META-INF/MANIFEST.MF`, and `es.um.uschema/pom.xml`:

- **Languages:**
  - **Xtend** (primary implementation language for Orion and Athena compilers, validators, updaters, and code generators)
  - **Java** (generated EMF/Xtext classes, JUnit 5 tests, U-Schema core)
  - **Xtext** (`2.25.0`) & **ANTLR** (`3.2.0`) for DSL grammar and parser generation
  - **MWE2** (`2.12.1`) for Xtext workflow generation (`GenerateOrion.mwe2`)
  - **Python** (only in `es.um.uschema.subtypes/python/src/` for matplotlib Gantt/Time chart plotting; not part of Orion)
  - **Alloy** (`alloy_5.jar`, `alloy_6.jar` in `es.um.uschema.alloy/`) for formal taxonomy verification
- **Build & Runtime:**
  - **Maven + Eclipse Tycho** (`tycho-version: 1.7.0`) for Eclipse OSGi plugin builds (`packaging: eclipse-plugin`)
  - **Java 11 / Java 17**: `pom.xml` sets `maven.compiler.source`/`target` to `11` (`es.um.uschema.xtext.orion.parent/pom.xml` lines 13–14), while `MANIFEST.MF` specifies `Bundle-RequiredExecutionEnvironment: JavaSE-17` (`MANIFEST.MF` line 19).
  - **Eclipse Modeling Framework (EMF)** (`org.eclipse.emf.ecore`, `EcoreUtil2`)
  - **Testing:** JUnit 5 (`org.junit.jupiter.api;version="5.7.1"`)
  - **CLI Parsing:** Apache Commons CLI (`Orion2MongoDBConfig.xtend` lines 5–10)

---

## 4. Core Components in Orion and Athena

### 4.1 How Athena Defines a Schema
- **Grammar:** `es.um.uschema.xtext.athena.parent/es.um.uschema.xtext.athena/src/es/um/uschema/xtext/athena/Athena.xtext` (lines 6–100).
- An `AthenaSchema` consists of a `SchemaId` (`name:version`), optional `Import`s, `FeatureSetDecl` (`fset`), `EntityDecl` (`ShortEntityDecl` or `RegularEntityDecl`), and `RelationshipDecl` (`ShortRelationshipDecl` or `RegularRelationshipDecl`).
- **`ShortEntityDecl`** (lines 38–41) defines a flat `StructureExpr` (used when there are no structural variations, or variations are expressed via optional `?` features).
- **`RegularEntityDecl`** (lines 43–48) explicitly separates `common` features (`CommonSpec`) and numbered `variations` (`VariationDecl` blocks).
- **M2M Interoperability:** `Athena2USchema.xtend` and `USchema2Athena.xtend` convert between `AthenaSchema` and `USchema` models. Before schema evolution, `AthenaNormalizer` flattens/normalizes `StructureExpr` compositions (unions, feature sets, parent inheritance).

### 4.2 How Orion Represents, Parses, and Validates Migration Scripts
- **Grammar & Metamodel:** `es.um.uschema.xtext.orion.parent/es.um.uschema.xtext.orion/src/es/um/uschema/xtext/orion/Orion.xtext` (lines 1–254).
  - Root rule `OrionOperations` (lines 6–10): `<name> OPERATIONS ( USING <AthenaSchema> | SCRIPT MODE ) ( BasicOperation+ | EvolBlock+ )`.
  - `BasicOperation` (lines 19–21) is partitioned into `SchemaTypeOp`, `FeatureOp`, `AttributeOp`, `ReferenceOp`, and `AggregateOp`.
  - `OrionIO.load(Path)` (`utils/io/OrionIO.xtend`, lines 41–51) initializes `OrionStandaloneSetup`, loads the `.orion` file into an `XtextResourceSet`, resolves cross-references (`OPTION_RESOLVE_ALL`), and resolves any imported `AthenaSchema` via `AthenaIO.resolve(...)`.
- **Validation Layers:**
  1. **Static Xtext AST Checks:** `OrionErrorValidator.xtend` (`validation/OrionErrorValidator.xtend`, lines 14–114) validates syntax-level rules (e.g., `Copy`/`Move`/`Nest`/`Unnest` cannot use `*` or variations; `ReferenceAddSpec` type must be a primitive identifier/string/int/number/timestamp). `OrionValidator.xtend` itself is an empty stub extending `AbstractOrionValidator`.
  2. **Dynamic Schema Precondition Validation:** `AthenaSchemaUpdaterValidator.xtend` (`validation/m2m/AthenaSchemaUpdaterValidator.xtend`, lines 45–588) validates each `BasicOperation` against the *current* `AthenaSchema` state right before it is applied. When `USING <schema>` is specified, `enable_validation` is `true`; in `SCRIPT MODE` (no initial schema), `enable_validation` is `false` (`Orion2MongoDB.xtend` line 106).
  3. **Target-Specific Validation:** `MongoDBValidator.xtend` (`validation/m2t/MongoDBValidator.xtend`, lines 14–59) checks target-database compatibility. For MongoDB, `RelationshipOp`, `AttributePromoteOp`, and `AttributeDemoteOp` emit warnings (`registerWarningMessage`) and are ignored in code generation (lines 34–47).

### 4.3 How the Schema Updater Works
- **Class:** `AthenaSchemaUpdater` (`utils/updater/AthenaSchemaUpdater.xtend`, lines 60–1098), orchestrated for schema-only evolution by `Orion2Athena` (`m2m/Orion2Athena.xtend`, lines 12–67).
- It maintains a mutable `AthenaSchema` instance in memory. For each `BasicOperation`, `processOperation(op)` calls `validator.validateOperation(this.schema, op)` and mutates the `AthenaSchema` Ecore model in-place using `AthenaHandler` and `AthenaFactory`.
- **Paper vs. Inspected Source Code:** The 2024 paper (Section V-B, Fig. 7) describes the Schema Updater as operating on a U-Schema model; in the inspected snapshot, `AthenaSchemaUpdater` operates directly on the normalized **`AthenaSchema`** Ecore model rather than converting to/from `USchema` on each step.

### 4.4 How the Data Updater Works & MongoDB Code Generation
- **Entry Point:** `Orion2MongoDBMain.xtend` (`main/Orion2MongoDBMain.xtend`, lines 9–61) parses CLI args via `Orion2MongoDBConfig` (`-i`, `-f`, `-o`, `-t`) and invokes `Orion2MongoDB.m2t(OrionOperations)` (`m2t/Orion2MongoDB.xtend`, lines 92–155).
- **MongoDB Data Updater (`Orion2MongoDB.xtend`):**
  1. Loads and normalizes the imported `AthenaSchema` via `AthenaNormalizer.m2m(...)`, or creates an empty `AthenaSchema` (version `0`) in `SCRIPT MODE` (lines 98–106).
  2. Instantiates `AthenaSchemaUpdater(schema, orion.imports !== null)`.
  3. Iterates sequentially over `orion.operations` (or each `EvolBlock` in `orion.evolBlocks`).
  4. Calls `generateOperations(List<BasicOperation>)` (lines 169–208), which performs **consecutive same-selector `bulkWrite` batching** (detailed in `03_Existing_Optimization_Analysis.md`).
  5. Inside `generateBatchOps` (lines 227–254), for each operation `op`:
     - Calls `validator.checkBasicOperation(schemaUpdater.schema, op)` (`MongoDBValidator`)
     - Emits the MongoDB JavaScript command(s) via `generateBasicOp(op, inBulk)` (lines 281–508)
     - Immediately updates the schema via `schemaUpdater.processOperation(op)` (lines 240, 248) so subsequent operations see the evolved schema
     - Records cost category in `MongoDBModelCost` (lines 241, 249).
  6. Increments schema version, stores evolved schema and generated JS script, prints `validator.summary` and `modelCost.showCostMap`, and writes `.athena` and `.js` output files (`Orion2MongoDBMain.xtend` lines 50–51).
- **Sibling Data Updaters:** `Orion2Cassandra.xtend` (generates CQL; avoids `BATCH` due to ordering guarantees, matching Paper Section V-B) and `Orion2Neo4j.xtend` (generates Cypher; processes operations sequentially in `generateOperations`, lines 144–152).

---

## 5. Complete Execution Flow & Architecture Diagram

```mermaid
flowchart TD
    A["Input: .orion script + optional .athena schema"] --> B["OrionIO.load() (Xtext Parser + AthenaIO)"]
    B --> C["OrionOperations AST / Ecore Model"]
    C --> D["OrionErrorValidator (Static Xtext @Check)"]
    C --> E["Orion2MongoDB.m2t()"]
    E --> F{"USING schema or SCRIPT MODE?"}
    F -- "USING" --> G["AthenaNormalizer.m2m() + enable_validation=true"]
    F -- "SCRIPT MODE" --> H["AthenaFactory.createAthenaSchema(v0) + enable_validation=false"]
    G --> I["AthenaSchemaUpdater"]
    H --> I
    E --> J["generateOperations(): Consecutive same-selector batching into opBatch"]
    J --> K["generateBatchOps()"]
    K --> L["1. MongoDBValidator.checkBasicOperation()"]
    K --> M["2. generateBasicOp(op, inBulk) -> MongoDB JS"]
    K --> N["3. AthenaSchemaUpdater.processOperation(op) -> AthenaSchemaUpdaterValidator"]
    K --> O["4. MongoDBModelCost.addToCosts(op)"]
    M --> P["Optional: MongoDBTransactionModule (startSession / startTransaction)"]
    N --> Q["Output: Evolved .athena schema + MongoDB .js script"]
    P --> Q
```

---

## 6. Existing Test Cases, Datasets, and Example Migration Scripts

- **Unit Tests (Schema-level M2M):** Located in `es.um.uschema.xtext.orion/test/es/um/uschema/xtext/orion/`:
  - `ModelLoaderTest.java`, `SerializerTest.java`
  - `m2m/EntityOpTest.java`, `m2m/FeatureOpTest.java`, `m2m/AttributeOpTest.java`, `m2m/ReferenceOpTest.java`, `m2m/AggregateOpTest.java`, `m2m/RelationshipOpTest.java`
- **Example Scripts & Generated MongoDB Outputs:** Located in `es.um.uschema.xtext.orion/models/mongodb/`:
  - `ScriptAttribute_Ops.orion` → `gen/MongoDBScriptAttribute_Ops.js`
  - `ScriptFeature_Ops.orion` → `gen/MongoDBScriptFeature_Ops.js`
  - `ScriptEntity_Ops.orion` → `gen/MongoDBScriptEntity_Ops.js`
  - `ScriptReference_Ops.orion` → `gen/MongoDBScriptReference_Ops.js`
  - `ScriptAggregate_Ops.orion` → `gen/MongoDBScriptAggregate_Ops.js`
  - `EntityVariationSchema.athena` + `ImportEntityVariation_Ops.orion` → `gen/MongoDBEntityVariationSchema.js`
