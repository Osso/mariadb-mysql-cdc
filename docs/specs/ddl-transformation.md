# MariaDB to MySQL 8 DDL Transformation

The CDC stream must convert production MariaDB DDL syntax into deterministic
MySQL 8 DDL syntax. This translator is not responsible for reconciling
preexisting source/target schema or data differences. This is the authoritative
DDL transformation contract. Journal and checkpoint mechanics are described in
[DDL resolution and recovery](../ddl-resolution.md), but they must serve this
transformation pipeline rather than restrict automatic handling to a small DDL
allowlist.

## What it must do

### Transformation contract

- [ ] Parse every production MariaDB DDL event into a canonical representation
      before target execution.
- [ ] Transform MariaDB syntax, defaults, identifiers, data types, collations,
      indexes, constraints, generated columns, table options, partitioning,
      views, routines, triggers, and events into MySQL 8-compatible DDL.
- [ ] Preserve the meaning expressed by the parsed DDL statement while converting
      syntax; reject unsupported clauses instead of dropping or approximating
      them.
- [ ] Preserve object qualification and dependency relationships without
      allowing writes outside the configured application schema.
- [ ] Produce deterministic MySQL 8 SQL from the parsed source statement.
- [ ] Make transformations observable through journal evidence appropriate to
      the statement; credential-bearing CREATE USER uses the restricted evidence
      and recovery contract below.

### Missing MariaDB Query end position

- [x] For a zero-ended Query, recover the physical range only from an immediately preceding real MariaDB GTID with a valid nonzero end position and the same server ID. Stop without creating a journal record if that range cannot be proven.
- [x] Journal a zero-ended `CREATE TABLE` that may affect the configured source schema at the recovered range without executing it as standalone DDL or checkpointing within its source group. Block other zero-ended DDL without persisting the statement. Preserve the immutable identity of any previously persisted malformed row.
- [x] An exact position-only approval permits recording the corrected pending range for a matching legacy `0:0` row under the existing stream lease. Prove the range from the source at the durable checkpoint. Stop before processing or checkpointing the group; preserve the original barrier and reject mismatches without journal writes.

### Generic replicated CTAS group

- [x] For a modeled, unqualified `CREATE TABLE` Query immediately after the
      source GTID, use a CTAS-only CREATE parser surface, then collect and validate
      the complete row-binlog group before any target change: optional omitted row
      annotation, one matching table map,
      `Write_rows` events for that table only, and the XID at the exact group end.
      Require nonempty table-map type-family and nullability matches to the
      CREATE definition; validate per-type metadata and each row-cell type.
      Require explicit source charset/collation for `CHAR`/`VARCHAR` byte widths.
      Reject extra tables, updates, deletes, unexpected packets,
      invalid flags, and inconsistent physical positions.
- [x] Require the destination table to be absent in the fenced target pre-state.
      The CTAS-only parser may admit the observed keyless CREATE with no table
      options; the shared standalone CREATE grammar remains strict. For keyed
      definitions, execute only translator-generated MySQL DDL; do not execute
      source SQL. For keyless definitions, validate the full group, record
      source-only evidence with `generated_sql = NULL`, skip the target CREATE
      and grouped rows, and checkpoint with the journal transition at the XID.
- [x] Persist the CTAS parser marker and source SQL mode in evidence. Resume
      observation and expected-state checks must reparse in that same mode.
- [x] After a crash following CREATE, require the exact journaled target
      definition and an empty table before replaying inserts. Block a divergent
      definition or non-empty table.
- [x] Apply the inserts, journal transition, and checkpoint in one target
      transaction. Advance the checkpoint only to the group's XID end, never to
      the CREATE Query or Table_map position.

Focused behavioral tests in `src/live/structured_stream/tests/ddl_replay.rs`
cover keyed replay, fresh keyless source-only resolution, recovery of prepared
and blocked keyless rows from the old image, evidence-mismatch rejection, XID
checkpoint placement, restart after CREATE, a non-empty restart target, and
target-present/extra-table rejection. Old evidence is accepted only when its
translated SQL is a keyless CREATE for the same table and the target still
matches its recorded absent pre-state. Recovery uses the existing guard:
`prepared -> blocked` preserves old evidence, `blocked -> applied` writes
source-only evidence, and `applied -> checkpointed` shares the XID checkpoint
transaction. Mismatches fail closed; no manual journal edit is allowed. These
tests use recording target services; they do not claim a live database replay.

### DROP of a source-only CTAS table

- A plain unqualified `DROP TABLE` for exactly one name, including MariaDB's
  trailing `/* generated by server */`, can checkpoint without target SQL only
  if the fenced target inventory proves the name absent and an earlier journal
  row proves that the same source stream and schema checkpointed a source-only
  keyless CTAS CREATE for that exact name. A later journal event that could
  have created or renamed a target object to that name invalidates the proof.
- Require the keyless CTAS source-only transformation and AST markers, not
  merely an empty `generated_sql`. Record the matching CREATE coordinate and
  identical absent pre/post target evidence on the DROP. Promote an existing
  `translation_pending` DROP automatically when replay proves the same conditions.
- Without proof, a plain DROP of an absent target remains `translation_pending`.
  The rule does not admit qualified or multi-table DROP, RENAME or TRUNCATE of
  a missing table. It does not change existing target-present DROP or `IF EXISTS`.

Focused admission and history tests cover those boundaries. The disposable
MariaDB 11.8.8 → MySQL 8.4.11 replay in `tests/zero_ddl_position_native.rs`
checks both fresh and already-pending DROPs, including following row events.

### One approved source-only CREATE group

- [x] An exact approval binds the source identity, predecessor checkpoint, physical DDL range, statement hash, schema/table, omitted annotation size, insert packet count and XID. Require a zero-ended `CREATE TABLE`, exactly one matching table map, only inserts for that map, and the exact real XID. Reject unexpected packets, positions or flags before target writes.
- [x] Under the stream lease and a target transaction, lock the exact predecessor checkpoint and require only the original `0:0` and corrected pending rows before the XID. Keep the target backup absent. Resolve both journal rows with source-only evidence and the XID checkpoint in the same commit, with no generated target SQL. Only then resume normal replication. Do not make this an ongoing table-name exclusion.

### Bounded CREATE USER translation

- [x] A pure translator accepts exactly one MariaDB account in the form
      `CREATE USER 'account'@'host' IDENTIFIED VIA mysql_native_password USING
      '<native verifier>' REQUIRE SSL ACCOUNT LOCK` and deterministically emits
      MySQL 8.4 `CREATE USER` with `IDENTIFIED WITH mysql_native_password AS`,
      preserving the account, host, verifier, `REQUIRE SSL`, and `ACCOUNT LOCK`
      exactly in meaning.
- [x] Reject malformed or unsupported verifiers, account syntax, authentication
      plugins, clauses, multiple accounts or statements, and any input whose
      meaning cannot be preserved. Do not silently discard or approximate input.
- [ ] Diagnostics and fixtures must not contain credentials, except explicitly
      public synthetic samples. No production principals, credentials, or
      hostnames belong in examples or tests.
- [ ] Dispatch this exact supported form as ordered automatic DDL, not a no-op.
      The approved operational guard now permits global `CREATE USER` on the CDC
      worker without grant option; production privilege readback was verified.
- [ ] Do not persist generated credential-bearing SQL in the journal. For newly
      supported events, store a safe SHA-256 source-identity fingerprint in the
      journal payload. Retain and validate a legacy pending row on replay.
- [ ] Execute strict target `CREATE USER`: never use `IF NOT EXISTS` or overwrite
      an account. Only acknowledged success can mark the event applied. Prepared
      replay may retry strict creation, but duplicate or unknown outcomes must
      fail closed rather than treat an existing account as equivalent. An applied
      event uses existing journal/checkpoint finalization without re-execution.
- [ ] Verify live dispatch, restricted journal evidence, legacy pending replay,
      strict duplicate/unknown handling, and applied-state finalization before
      marking these requirements tested.

The focused tests in `src/account_ddl.rs` cover exact translation and rejection.
`tests/account_ddl_native.rs` verifies the translated account on MySQL 8.4.11:
the host, lock, TLS requirement, and credential still work as intended, and the
new account has only `USAGE`.

The approved `CREATE USER` privilege does not include grant option.

### One authorized account unlock

- [x] Accept only the exact plain, single-account `ALTER USER 'account'@'host'
      ACCOUNT UNLOCK` grammar. Reject additional clauses, multiple accounts or
      statements, and all other account mutations without applying them.
- [x] Require `CDC_APPROVED_ACCOUNT_UNLOCK` in the format
      `<source-identity-sha256>:<binlog-file>:<event-start>:<sql-sha256>`.
      Hashes are lowercase hexadecimal SHA-256 of the journal's fully qualified
      source identity and original SQL bytes. A different source, coordinate or
      SQL must fail closed. Verify the target grant before setting the approval
      and remove the approval after the event is durably checkpointed.
- [x] Replay the authorized event through the normal ordered journal and checkpoint
      flow. Do not manually skip the event or advance its checkpoint independently.
- [x] A Prepared retry of the unchanged authorized event must be idempotent. An
      applied event must finalize through the normal journal/checkpoint flow without
      re-execution. Ambiguous or mismatched event identity must fail closed.
- [x] The target account's `SELECT` grant on the configured application schema is
      administered separately. The CDC worker must not replay `GRANT`, obtain
      grant option, or use new target worker credentials. Verify the schema grant
      at runtime if possible; runtime grant verification is optional, not a
      substitute for separate administration.
- [x] Do not output credentials or production account details in diagnostics,
      fixtures, or new journal evidence. Existing pending rows retain their
      original event identity. Examples must use public synthetic accounts only.

| Boundary | Proof |
|---|---|
| Exact plain unlock; extra clauses, accounts or trailing statements rejected | Focused parser tests. |
| Missing approval; wrong source, file, offset or SQL hash | Replay tests: the account remains locked and the checkpoint does not advance. |
| Existing pending event; target acknowledgment loss; journal write failure | Replay tests: the matching event checkpoints after confirmed execution, including an idempotent Prepared retry. |
| Native MySQL 8.4.11 | A synthetic worker with `CREATE USER` and no grant option can repeat the approved SQL. TLS and grants remain unchanged; non-TLS login and writes are denied. |
| Production | Image `d1e0029` replayed the approved event. Direct readback showed `checkpointed`, the approved TLS-only account state and continued checkpoint progress after approval removal. |

Other account mutations, `GRANT` replay, manual skips, new target worker
credentials, and archival changes are out of scope.

### Atomic multi-pair table rename contract

The observed event contains two independent renames and an ordinary client
comment. Targeted semantic tests and the native `atomic-multi-table-rename`
scenario passed. These claims describe test coverage, not current deployment state.

| Feature | Required boundary | Proof state |
|---|---|---|
| Parsing and representation | [x] Accept unqualified ordered `RENAME TABLE old TO new [, old TO new ...]` pairs and the observed inert client comment. `DdlOperation.primary_object` and `secondary_object` identify the first pair; `TableOperation::Rename` carries all pairs in order. Reject malformed or qualified names, multiple statements, and executable comments. Other unsupported grammar remains blocked. | VERIFIED: focused translation and rejection tests. |
| Atomic execution | [x] Execute all pairs in one target SQL statement. Do not split them into separate statements. | VERIFIED: generated SQL contract and native two-table replay. |
| State and safety | [x] Snapshot every old and new name. Derive expected metadata left to right from target pre-state. Each source must be an InnoDB base table with exact runtime metadata. Missing origins or collisions at any step block without changes. | VERIFIED: concrete semantic snapshots, ordered temporary-name swap, and native collision rejection preserving rows, indexes and sequence. |
| Recovery | [x] Use normal journal and checkpoint reconciliation; do not manually skip checkpoints or override journal state. No migration fallback is permitted. | VERIFIED: native crash/restart replay; conflicting destination retains `translation_pending` and the prior checkpoint. |

### Conditional column rename evidence

`RENAME COLUMN IF EXISTS` retains its existing pure-rename grammar and target-column
selection. Its typed clauses retain the conditional flag. Expected metadata derives
from the fenced target pre-state, not the current MariaDB source: preserve target
types, encoding, collation and column position, and update modeled key references.
A missing source column is a no-op; an occupied destination or generated-column
dependency still blocks. Source/target type or default-collation differences are not
rewritten as part of a rename. Crash recovery compares the observed target with the
same immutable pre-state and expected post-state.

### Instant ADD COLUMN proof and deployment record

Source revision `1242692` contains the bounded admission change and tests. The normal deployment
gates passed the full project test path (including six Python tests), formatting,
Clippy, 11 runtime image checks, and the security scan. GitOps commit `8fabf4cd7`
records desired image `1242692` with digest
`sha256:56ff74910dfff230fddca04de2117b51b818a82cfa30a1ae41c96979ab573955`.
VERIFIED on November 17, 2026: rollout generation 334 completed, the original
journal event reached `checkpointed` with its raw identity unchanged, both added
nullable DATETIME columns existed, and the durable checkpoint advanced beyond the
event. A later 10-minute sample through 07:26 UTC continued to advance with zero
reported quarantines or reconnect errors. The stream was still behind a fixed
source-head snapshot; catch-up and full source-target parity are not established.
The operator incident record owns private coordinates and current monitoring.
The capability and native replay proof are bounded as described below.

### Statement execution protocol

Statements without bound parameters use MySQL's text protocol; statements with
parameters use the prepared-statement protocol. Selection occurs before execution,
not as an error-triggered fallback. This lets admitted `DROP PROCEDURE` execute on
MySQL, which rejects that command through the prepared-statement protocol. DDL
admission, generated SQL, semantic verification and checkpoint ordering do not change.

### Current implemented slice

#### Basic common DDL expansion

The bounded common family below replaces the former one-observed-shape-at-a-time
approach for basic column DDL. It does **not** claim all DDL. Historical records
below remain applicable where they add a narrower exception; their narrower type
exclusions are superseded by this matrix.

The basic family is a required capability, not an exclusion. Native
MariaDB/MySQL replay harnesses prove bounded slices below, including
crash/restart reconciliation. Code `81fde02` is deployed after the runtime image
gate (11 checks, zero qualifying HIGH/CRITICAL scan findings) and Flux rollout
confirmation; the live sample passed with no pod restarts or quarantines.
This does not claim all types, all
clause combinations, full `ALTER TABLE`, or all `CREATE TABLE` syntax.

| Area | Required basic family implemented now | Runtime safety boundary | Proof level |
|---|---|---|---|
| Shared column types (`CREATE TABLE`, `ADD COLUMN`) | Signed/unsigned `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`/`INTEGER`, `BIGINT`; `BOOL`/`BOOLEAN` as `TINYINT`; `DECIMAL`/`NUMERIC`; `FLOAT`; `DOUBLE`/`DOUBLE PRECISION`; `CHAR`, `VARCHAR`, `BINARY`, `VARBINARY`; text/blob families; `DATE`, `TIME`, `DATETIME`, `TIMESTAMP`, `YEAR`, and `JSON`. | Parsed type parameters must be canonical and bounded. `REAL`, `ZEROFILL`, and other mode-dependent qualifiers remain runtime barriers until modeled. | Existing bounded coverage; not requalified here. |
| Definitions and defaults | `NULL`/`NOT NULL`, modeled literal defaults, comments, character-set/collation handling; source literal decoding uses captured standard or `NO_BACKSLASH_ESCAPES` SQL mode. `ALTER COLUMN SET DEFAULT <literal>` and `DROP DEFAULT` derive compatibility from the existing target column. For `TEXT`/`MEDIUMTEXT` string defaults, source `ALTER TABLE t ALTER COLUMN body SET DEFAULT '{}'` emits a complete target-derived `MODIFY COLUMN` definition with MySQL expression default `(_utf8mb4'{}')`, rather than `ALTER COLUMN ... SET DEFAULT`. Nullable ordinary-scalar default removal renders `SET DEFAULT NULL`; nullable TEXT removal renders a full target-derived `MODIFY COLUMN` definition with `DEFAULT NULL`. | Captured source SQL mode is immutable; absent, malformed, unsupported, or replay-mismatched required context blocks before target SQL. The `MODIFY COLUMN` renderer requires an ordinary existing target column and preserves its type, nullability, character set, collation, comment, and position. Generated or otherwise unmodeled column attributes, expressions, type-mismatched/out-of-range literals, and `NOT NULL SET DEFAULT NULL` block before target SQL. | Native source-mode harness proves exact bytes, raw identity, mode evidence, and restart; native default harness proves values/metadata, `SET/DROP DEFAULT`, and restart. |
| `ALTER TABLE` columns | `ADD`, `MODIFY`, `CHANGE [COLUMN] old new definition`, `RENAME COLUMN`, `DROP COLUMN`; `FIRST` or `AFTER` positioning where modeled. Same-event `ADD COLUMN` plus `ALTER COLUMN SET/DROP DEFAULT` folds the final default into one atomic target `ADD`. `CHANGE` updates affected primary-key, index, and FK references in derived post-state. | Existing ordinary column and unambiguous fenced target state required; generated/JSON/`AUTO_INCREMENT` modification and unmodeled clause combinations remain runtime barriers. | Native default harness proves MariaDB final-default-before-backfill behavior, old rows and future inserts for TEXT, integer, NOT NULL VARCHAR default removal, and nullable defaults, plus restart. |
| Row-binlog `CREATE TABLE ... SELECT` event shape | Admit only a modeled, unqualified CREATE Query followed by one same-table `Table_map`, same-table inserts, and the exact group-ending XID. | Validate the full group before target changes; require absent destination and modeled definitions; do not run source SQL. Keyless inserts are limited to this path. | Focused recording-service tests cover group rejection, restart after CREATE, and checkpoint at XID; no live database replay is claimed. |
| `ALTER TABLE` options | Modeled common clauses admit no options, final `ALGORITHM=INPLACE, LOCK=NONE`, or explicit final source `ALGORITHM=COPY, LOCK=SHARED`. Source options remain typed in AST/canonical evidence and generated MySQL SQL except for the exact approved `llm_audit_log` target-only exception below. Ordinary leading line/block comments are inert for all modeled ALTER clauses; the raw journal statement remains unchanged. Leading `-- ` comments retain their existing generated-SQL preservation. Guarded column/key additions remain all-absent or all-exact-present under the existing semantic fence; an accompanying `MODIFY` still requires execution. | Other source option pairs, unmodeled clauses, and partially present or divergent guarded objects block. The only option that permits interior `-- ` line comments is `ALGORITHM=INSTANT` without `LOCK`, for a nonempty list of fully modeled `ADD COLUMN` clauses. Mixed non-ADD, index, default, modify or drop clauses, any `LOCK` with `INSTANT`, and executable/version comments or optimizer hints remain blocked. | Exact event has targeted translation and semantic-state proof; real MySQL 8.4.8 replay of the previous rendering failed with 1845. Target-only COPY/SHARED translation has targeted tests; its historical full replay remains unclaimed here. Explicit source COPY/SHARED has native `f147c53` exact-event PASS and final `48c775d` deployment/progress proof below. |
| Table lifecycle | Strict unqualified single-table `DROP TABLE [IF EXISTS]`, ordered atomic `RENAME TABLE old TO new [, old TO new ...]`, and `TRUNCATE [TABLE] name`. Ordinary leading or trailing comments, including MariaDB's server-rewritten trailing `DROP TABLE \`name\` /* generated by server */` form, are inert syntax; target SQL uses the parsed identifier. Evidence includes affected table definitions, row count, auto-increment, indexes, FKs, and triggers; truncate derives row count zero and auto-increment reset when present. Target inventory disables `information_schema` statistics caching so post-`TRUNCATE`/restart `AUTO_INCREMENT` evidence is fresh. | InnoDB base table and complete runtime metadata required. Rename requires an unoccupied destination and preserves incoming/outgoing FK bindings. DROP/TRUNCATE require no references from other tables in the configured schema. Semantically active executable/version comments, optimizer hints, multi-table DROP, qualified, temporary, cascade, or extra-token forms block. | Real replay covers rename with generated/named and inbound/self FKs, indexes, and triggers; truncate row clearing/auto-increment reset and restart; drop and restart; and absent `IF EXISTS` no-op followed by DML. |
| Indexes | Existing admitted named ordinary/unique key additions and strict standalone `CREATE INDEX`/`DROP INDEX` rules; ordinary leading `--`, `#`, and `/* ... */` comments are inert for supported standalone forms. Ordinary `DROP INDEX` in ALTER is target-derived. | Existing grammar, qualification and interior/active-comment guards remain; new index/constraint grammar, FK-dependent index changes, and unmodeled key parts/options remain runtime barriers. | VERIFIED: focused comment regression and native five-path crash/restart replay; deployment state is recorded separately. |


#### Bounded ALTER ENUM definitions

`ALTER TABLE` column definitions admit `ENUM` through the same bounded grammar
as observed CREATE: one or more nonempty decoded ASCII alphanumeric/underscore
labels. Preserve label order and case in typed AST, canonical evidence, expected
metadata, and generated SQL. This qualifies generic MODIFY coverage above;
it does not admit arbitrary ENUM syntax. The shared column-definition path also
admits this grammar for ADD and CHANGE, subject to their existing semantic fences.
Explicit `CHARACTER SET ... COLLATE ...` pairs retain existing validation and
semantic evidence; omitted encoding uses the existing table-default derivation.
Consume ENUM literals before subsequent COMMENT/default/clause literals.

The exact fixture `fixtures/ddl/modify-release-top-statistic-enum.sql` adds
`revenue` after `views`, `popularity`, `likes`, and `purchases` via typed MODIFY,
with an inert leading DBeaver comment and NOT NULL. No raw SQL fallback or
per-table exception is admitted. Empty, punctuation/whitespace/non-ASCII labels,
unquoted members, malformed lists, SET, and unmodeled qualifiers remain barriers.
ALTER ENUM column definitions admit quoted ASCII string defaults; existing NULL handling is unchanged. On November 10, the `comics.preview_context` event replayed in production and reached `checkpointed`; the target retained its `pages` default.

| Capability | Boundary | Proof level |
|---|---|---|
| Exact ENUM MODIFY | Preserve typed labels and render one atomic ALTER; derive expected post-state without changing unrelated metadata. | Targeted regression tests and native MySQL 8.4.8 PASS for the exact append-only fixture. |
| ENUM string default | Quoted ASCII default in a bounded ENUM column definition. | Exact `comics.preview_context` MODIFY translation and semantic-state regression; production journal and target metadata verify replay. Dedicated native harness replay is not yet proven. |
| Case/order, encoding, literal consumption | Preserve mixed-case ordered labels, explicit encoding, COMMENT and later-column literals; reject unmodeled grammar. | Targeted parser/rendering/semantic-state tests. |
| Composite-PK queued rows and restart | Exact append-only MODIFY preserves old labels, ordinals, data, inherited utf8mb3, composite primary key, and secondary indexes. | Native `statistic-enum-modify-pending-replay` PASS: queued INSERT, primary-key-changing UPDATE, DELETE; invalid ENUM, NULL, and duplicate rejection; post-DDL/pre-applied crash recovery and final checkpointed restart no-op. |
| Reorder/removal/conversion | No broader runtime compatibility claim from accepting bounded syntax. | Native data/recovery proof not established. |

Native execution used the binary built at `3e59295` and harness `f861d19`;
deployed source `221b27a` has identical Rust and harness trees. This proof is not
attributed to a later documentation revision. The scenario extracted the genuine
previously deployed `48c775d` binary from its pinned image digest, reproduced its
pending event, then upgraded while preserving the raw comment and the same durable
journal identity and `created_at`. It observed exactly one atomic ALTER with
production grouping of 100 rows / 200 ms.

The first native attempt failed because the harness counter matched two journal
writes as well as the actual ALTER. The harness-only statement-prefix correction
changed no Rust code; the second native run passed. This proves only the exact
append-only slice above, not reordering, removal, conversion, ENUM string defaults,
or unmodeled labels. Parser support for ADD/CHANGE is not native recovery proof.
Final independent verification at `e6df93a` passed 954 Rust tests (18 existing
ignored), formatting, compilation, strict Clippy, and changed-line readability.
Six Python tests retain their passing proof at `221b27a`: the deployment-script
proof scope is unchanged. The ENUM native proof above remains scoped to Rust
`3e59295` / harness `f861d19`; the subsequent timestamp correction does not
invalidate that bounded proof. No later native execution is claimed. Capability
proof does not establish overall restoration or live catch-up completion.

#### Zero-precision CURRENT_TIMESTAMP spellings

Observed CREATE defaults and ON UPDATE clauses on zero-precision TIMESTAMP or
DATETIME accept `CURRENT_TIMESTAMP`, `CURRENT_TIMESTAMP()` and
`CURRENT_TIMESTAMP(0)` as the same typed value. Render and compare canonical
`CURRENT_TIMESTAMP`; preserve the source statement as journal identity.
Nonzero column precision still requires the matching explicit argument;
empty parentheses on precision-six columns and mismatched/malformed arguments
remain barriers. Exact commented `create-rank-snapshot-runs.sql` covers this
CREATE with ENUM/composite primary key and unsigned integer display widths.
Focused regression tests cover the spellings and rejection boundaries. Native
MySQL 8.4.8 `rank-snapshot-create-pending-replay` passed at `03068fb` using the
previously deployed `221b27a` binary: authentic pending promotion, one CREATE,
composite ENUM primary key, omitted count/timestamp defaults, queued INSERT,
UPDATE and DELETE, post-DDL/pre-applied crash recovery and checkpointed restart
without repeated CREATE. Final `e6df93a` has the same corresponding Rust,
fixture, and harness trees as native-tested `03068fb`; native execution is not
attributed to that later revision. Native proof covers the exact fixture's
`CURRENT_TIMESTAMP()` default, not every admitted DEFAULT/ON UPDATE spelling
combination. Final independent verification at `e6df93a` passed 954 Rust tests
(18 existing ignored), formatting, compilation, strict Clippy, and changed-line
readability; six Python tests retain their passing `221b27a` proof under unchanged
deployment-script scope. Both exact native scenarios passed on MySQL 8.4.8.
The final code gate is PASS. Operational catch-up is a separate incident-history
gate; neither bounded capability proof nor this code gate claims whole-goal
completion.

#### Explicit source COPY/SHARED ALTER (bounded native and deployment proof)

The common modeled ALTER family admits the explicit final source pair
`ALGORITHM=COPY, LOCK=SHARED` generically, not by table name. The reader evaluation
statement adds nullable `evaluation_context_json MEDIUMTEXT` and nullable
`evaluation_context_expires_at DATETIME(6)`, the ordinary
`reader_memory_evaluation_retention` index on the expiry column, and two named
CHECKs: payload IS NULL OR JSON_VALID(payload), and payload IS NULL OR
OCTET_LENGTH(payload) <= 1048576. Preserve both columns, microsecond precision,
index, nullable CHECK semantics, byte limit, and one atomic ALTER.
MySQL CHECK metadata `LENGTH(column)` normalizes to the modeled byte-counting
`OCTET_LENGTH(column)` only during metadata canonicalization; metadata
`CHAR_LENGTH` and source `LENGTH` remain unsupported.

Source options are typed `ParsedAlterAlgorithm::Copy` and
`ParsedAlterLock::Shared`; canonical evidence retains `copy`/`shared`, and normal
target-aware rendering retains `ALGORITHM=COPY, LOCK=SHARED`. Existing fenced
column/index/CHECK pre-state and expected-post-state derivation remain required.
No raw SQL fallback, per-table admission, new flag, or recovery control is added.
The exact `llm_audit_log` target-only exception remains separate and unchanged;
ordinary source `INPLACE/NONE` is never generically rewritten to `COPY/SHARED`.
No-options and `INPLACE/NONE` remain unchanged; the bounded generic `INSTANT` expansion is implemented. `COPY/NONE`, `INPLACE/SHARED`, COPY alone, and other unmodeled
option pairs remain barriers, as do unmodeled clauses and missing/divergent
semantic metadata.

Inherent source risk: COPY rebuilds the table and SHARED can block writes for
the ALTER duration; this capability does not make that duration short or remove
source write-blocking risk.

| Capability | Supported / unsupported boundary | Proof level |
|---|---|---|
| Explicit source options and atomic ALTER | Preserve typed/canonical COPY/SHARED and render one ALTER with both nullable columns, retention index, and two enforced CHECKs. No generic INPLACE→COPY override; former exact `llm_audit_log` exception remains separate. Other option pairs and unmodeled clauses remain blocked. | Exact fixture, generic identifier, rendered contract, canonical evidence, rejected pairs, and semantic-fence tests; native exact event at `f147c53`. |
| CHECK metadata alias | Only unquoted metadata LENGTH followed by `(` normalizes to OCTET_LENGTH. Retain literal case, grouping, quote flags, and enforcement. Metadata CHAR_LENGTH and source LENGTH are not added. | Five CHECK tests cover alias equivalence, literal/grouping divergence, and unsupported forms; native byte-boundary enforcement at `f147c53`. |
| Persisted replay and data | Authentic old `9b23035` pending journal → `f147c53`; one atomic ALTER, post-DDL/pre-applied crash reconciliation, and restart without a second ALTER. | Native MySQL 8.4.8 exact-scenario PASS: 17 columns, original 15-column metadata/indexes/rows preserved, nullable backfill, two enforced CHECKs, SQL NULL/JSON null/invalid JSON, 1MiB vs 1MiB+1 byte limits including four-byte UTF-8, queued 1MiB row, INSERT/UPDATE/DELETE, microseconds/defaults/on-update/uniqueness, and 100/200ms grouping. Not arbitrary ALTER coverage. |
| Final representation-only delta | `48c775d` names pure typed option-pair matches and LENGTH-function normalization predicates; identical accepted pairs and normalization truth table, no parser/renderer/data/persistence changes. | Independent exact-source semantic-equivalence proof plus 14 current focused tests (9 COPY/SHARED including former override, 5 CHECK); both readability findings closed. No native execution at `48c775d` claimed. |

Proof ledger (October 4, 2026):

- `f147c53`: `cargo test` **949 passed, 18 ignored**; fmt/check/strict
  Clippy PASS. Original verifier overall FAIL was solely two readability
  findings, resolved by `48c775d`. Full-suite/native evidence remains scoped to
  `f147c53`; six retained Python tests retain their earlier revision/scope.
- `48c775d`: **14 focused tests passed**; fmt/check/strict Clippy PASS;
  independent delta/readability gate PASS. No full 949-test or native rerun at
  this revision is claimed.
- Original barrier `.003156:672923999..672924616` checkpointed at
  **21:04:10 UTC under `f147c53`**. Stable 128-UUID source-before/target/source-after
  comparison matched all 17 columns, six-digit microseconds, payload byte
  lengths and SHA256; original indexes and both enforced CHECKs preserved.
- Final `48c775d` deployed; recorded image gate passed 11 checks with zero
  qualifying HIGH/CRITICAL findings, Flux/rollout passed, replacement Ready
  with zero restarts. Fresh head at **21:22:59 UTC** `.003156:914591750` was
  surpassed by target at **21:23:02 UTC** `914674415`. Continued fresh head at
  **21:25:40 UTC** `920255328` was surpassed at **21:25:42 UTC** `920370917`;
  checkpoint advanced, both CHECKs remained enforced, retention/original indexes
  present, and two historical pending rows untouched. These are recorded
  deployment/progress observations, not fresh queries by the delta verifier.

Evidence: `/tmp/cdc-reader-evaluation-proof.md`,
`/tmp/cdc-reader-evaluation-native2.log`,
`/tmp/cdc-reader-evaluation-verifier-report.md`, and
`/tmp/cdc-reader-evaluation-final-report.md`. Native server/binary revision
provenance comes from the proof ledger; the native log records scenario PASS
but does not itself print MySQL version or Git revisions.

#### Guarded verdict sample-slot ALTER (native exact-event proof)

Code `420380f`, including runtime metadata fix `9c8c8c6`, implements the bounded shapes exercised by
`fixtures/ddl/alter-assistant-quality-verdicts-sample-slot.sql`. Admission is by
typed clause/type/expression shapes, not a table-name allowlist. This subsection
supersedes earlier non-unique-only guards, OR-only CHECKs, IF-only stored
expressions, and CHECK-excluded ALTER evidence **only for these bounded
capabilities**. Earlier event history, native proofs, and all other exclusions
remain intact. Correction `9b23035` is deployed; source acceptance, fresh-head
catch-up, and continued progress are recorded in the proof ledger below.
Its pure `is_guarded_addition` predicate selects `AddColumn.if_not_exists` and
`AddKey`/`AddCheck` guard flags, returning false for other clauses. Final-present
validation applies only those additions to a cloned snapshot and requires it to
remain equal to target. Remaining clauses still derive their distinct effects;
an unfinished unguarded `MODIFY` cannot become a guarded-addition no-op. Current
mixed guarded-addition/unfinished-MODIFY proof is semantic/test-boundary evidence,
not native execution at `9b23035`.

Required source semantics: execute one atomic ALTER, retaining source clause
order and every `AFTER` placement. The fixture adds `user_id`,
`conversation_start`, `account_age_bucket`, `gold_status`, `sample_kind`,
`experiment_key`, `variant`, `rubric_version`, and stored `sample_slot`; adds
`uk_run_slot_conversation` and `uk_experiment_conversation`; drops
`uk_run_conversation`; then adds `chk_aqv_sample_kind_experiment_key`. Preserve
existing fields, SQL NULL, JSON aliases, indexes, FKs/actions, and constraints.
The generated slot maps NULL experiment keys to the empty string; it must not
become an ordinary column, remove nullability, or weaken either unique key or
CHECK. Do not split the ALTER, execute raw source guards, or bypass dependencies.

| Capability | Exact supported shape and safety boundary | Proof / missing coverage |
|---|---|---|
| Guarded atomic ALTER | Modeled `ADD COLUMN IF NOT EXISTS`, named ordinary/unique `ADD KEY/INDEX IF NOT EXISTS`, `DROP KEY/INDEX IF EXISTS`, and `ADD CONSTRAINT IF NOT EXISTS ... CHECK`. Execute only with all guarded additions absent; omit an absent guarded drop. Final no-op requires all additions exactly present (including positions and enforced CHECK) **and the dropped old key absent**. Partial/divergent state, retained old key in final state, disabled CHECK, missing metadata, and unsupported dependencies reject before SQL. Unguarded additions still require absence; unguarded drops require presence. | `verdict_guards`: 11 passing targeted tests at `4e2d2a8`, including atomic rendering, modeled restart no-op, rejection, observation, and metadata drift. Native MySQL 8.4.8 exact-event PASS at `420380f` proves persisted pending promotion, atomic execution, crash reconciliation, restart, and guarded final-state no-op. |
| Stored empty-VARCHAR COALESCE | ALTER `ADD COLUMN [IF NOT EXISTS] name VARCHAR(n) [GENERATED ALWAYS] AS (COALESCE(column, '')) PERSISTENT|STORED`, with modeled COMMENT/AFTER. Bind case-insensitively to an ordinary non-AUTO_INCREMENT VARCHAR reference in fenced pre-state or an earlier same-ALTER addition; preserve declared spelling. Require identical VARCHAR length, charset, and collation. Render `GENERATED ALWAYS AS (COALESCE(..., _utf8mb4'')) STORED`; evidence retains nullable, no default, comment, encoding, position, and generation metadata. | `coalesce_generation`: 5 passing targeted tests; standalone verdict clauses, earlier reference, metadata, generic names, and rejection. Native exact-event proof covers generation metadata, existing-row backfill, NULL/empty values, and updates with the generated column in the middle of the column order. CREATE COALESCE, VIRTUAL, nonempty fallback, other types/functions/arity, later or generated references, explicit generated defaults/nullability remain excluded. Existing bounded IF support is unchanged. |
| Compound typed CHECK | Existing atoms/OR plus bounded string equality, parenthesized AND/OR, and Boolean equality specifically `(column = '<bounded literal>') = (column IS NULL)`. Fixture: `(sample_kind IN ('random','experiment')) AND ((sample_kind = 'random') = (experiment_key IS NULL))`. Referenced columns must exist after preceding clauses. Retain literal case and Boolean grouping; emit an enforced named CHECK. | `verdict_check`: 5 passing targeted tests with subsequent focused missing-reference proof. Arbitrary comparisons, numeric equality, IS NOT NULL, Boolean inequality, arbitrary equality between predicates, malformed/unbounded literals remain rejected. Native exact-event proof exercises nine kind/key CHECK cases and NULL-kind rejection; this is not universal CHECK grammar. |
| Affected CHECK evidence | Capture named `CHECK_CLAUSE` plus `ENFORCED` from joined `information_schema.TABLE_CONSTRAINTS`/`CHECK_CONSTRAINTS` in fenced target snapshots. Compare only affected names with structural normalization of modeled expressions, including MySQL `_utf8mb4` literal introducers, escaped quote delimiters, and inert keyword/identifier formatting; retain literal case and operator grouping. Quote-delimiter normalization is bounded to modeled literals containing no quotes, not general SQL unescaping. Expected/observed state must include enforcement. Operations without CHECK clauses retain their prior canonical state unchanged; unrelated CHECKs do not enter that state. | Targeted guard/CHECK tests prove structural equivalence, literal/grouping divergence, disabled/missing constraints, unchanged non-CHECK observation, and snapshot drift rejection. Native MySQL 8.4.8 exact-event proof includes server metadata equivalence across post-DDL/pre-applied crash reconciliation and restart. Reader evaluation at `f147c53` additionally proves metadata LENGTH→OCTET_LENGTH byte semantics; five current CHECK tests and semantic-equivalence inspection at `48c775d` retain that bounded alias. Metadata CHAR_LENGTH and source LENGTH remain unsupported; no native `48c775d` execution claimed. |
| Exact event and operational completion | `scripts/cdc-integration-harness.py --scenario assistant-verdict-slot-pending-replay` is implemented to exercise old-binary pending promotion, one ALTER, post-DDL/pre-applied crash, metadata/FK preservation, old-row backfill, constraints, following DML, and restart without repeated ALTER. | **PASS:** retained native MySQL 8.4.8 exact event at `420380f` with runtime fix `9c8c8c6`; historical `b732d1f` persists `translation_pending`, then the new binary resumes that barrier. One atomic 13-clause ALTER yields 26 columns, four CHECKs, and two preserved FKs. Final `9b23035` source gate and deployment, fresh-head catch-up, and continued progress are recorded below; no native `9b23035` execution is claimed. |

Proof ledger: `/tmp/cdc-verdict-coalesce-dev.log` records 5 COALESCE tests
and 13 existing assistant-quality tests passing; `/tmp/cdc-verdict-check-dev.log`
records 5 CHECK tests, 15 reader-memory tests, and the later focused
missing-reference test passing on their recorded component revisions;
`/tmp/cdc-verdict-guards-dev.log` records 11 guard tests passing at `4e2d2a8`.
These are targeted development proofs, not a full-suite result on this baseline.
The guards log also contains a later `dddd845` exact-event test failure at the
FK-dependent index boundary; it is not passing evidence. Superseding native
proof: `/tmp/cdc-verdict-slot-native4.log` records exact-event PASS at `420380f`
with runtime fix `9c8c8c6`: both unique keys, NULL/empty defaults and backfill,
nine CHECK cases, preserved JSON CHECKs/FK actions, generated-middle-column
updates, and queued DML after DDL while stopped at the post-DDL/pre-applied
crash boundary. Resume, checkpointed restart, and guarded source rerun preserve
state and execute exactly one target ALTER, counted without journal SQL literals.
Native coverage is this exact event, not arbitrary clause combinations or
universal CHECK grammar.

Harness `--binary` is honored for failpoint runs too; supplied binaries must
already be compiled with `integration-failpoints`. The default source-based
build path is unchanged.

- [x] Implement the bounded guarded atomic ALTER, stored COALESCE, compound CHECK,
      and affected enforced-CHECK evidence in the capability matrix above.
- [x] Prove exact-event atomic execution, constraints/backfill, following DML,
      crash reconciliation, restart, and guarded rerun with retained native4 proof
      at `420380f` / runtime `9c8c8c6`, not a native `9b23035` run.
- [x] Preserve mixed guarded additions plus unfinished unguarded MODIFY with
      current semantic/test-boundary proof at `9b23035`.
- [x] Complete `9b23035` source acceptance: 941 Rust tests passed, 18 ignored;
      fmt, check, and strict all-target/all-feature Clippy passed without warnings.
      Python 6/6 proof at `420380f` is retained for unchanged harness/test files.
- [x] Deploy `9b23035` and record fresh-head catch-up plus continued progress.

Evidence: `/tmp/cdc-verdict-slot-final-report.md` records source gates and retained
native/Python proof; its then-pending rollout is superseded by the later
`/tmp/cdc-verdict-slot-proof.md` ledger. That ledger records correction deployment
and stable `id <= 222` parity (220 rows, all 26 columns), not whole-live-table
parity. `/tmp/cdc-verdict-slot-correction-head1.json` records fresh-head catch-up
on October 1, 2026 at 21:20:36 UTC; `head2` at
`/tmp/cdc-verdict-slot-correction-head2.json` records catch-up and advancement at
21:24:13 UTC. These are recorded-time observations, not ongoing health guarantees.
Original inherited maintainability observations are not runtime failures or
additional implemented capabilities; adjacent redesign remains outside this slice.

#### Approved `llm_audit_log` target rebuild

For only the source event in `fixtures/ddl/alter-llm-audit-log-turn-attribution.sql`, matching exactly except for trailing whitespace, render the target ALTER with `ALGORITHM=COPY, LOCK=SHARED` instead of the source's `ALGORITHM=INPLACE, LOCK=NONE`. A native MySQL 8.4.8 probe found that INPLACE fails with error 1845 when the existing table has a `JSON_VALID` CHECK; explicit charset and atomic CHECK drop/re-add do not fix it. COPY/SHARED succeeded while retaining constraints. The approved target rebuild holds a transient write lock; it does not change source SQL, its canonical AST, SQL mode, journal identity, CHECKs, index, or clause order. No INPLACE attempt, retry, constraint removal, split DDL, source COPY grammar, or generic CHECK/COPY fallback is authorized. Other modeled INPLACE/NONE statements keep their existing rendering. Retire this exception only when a supported MySQL version passes this exact CHECK-preserving replay with INPLACE/NONE.

#### Source SQL-mode-aware literals

The event's tag-1 source `SQL_MODE` is captured with the source SQL and decoded
under standard escaping or `NO_BACKSLASH_ESCAPES`; the decoded value, raw SQL
identity, and mode context are retained in immutable canonical evidence. Replay
blocks before target SQL if required context is absent, malformed, unsupported,
or mismatches the stored evidence. Rendering uses the known target mode. Native `/tmp/cdc-context-mode-harness-final.log` proves canonical metadata,
raw identity, and exact-byte standard-versus-`NO_BACKSLASH_ESCAPES` values
through restart, including controls, odd trailing backslashes, dotted literals,
and leading comments. This supports only
currently modeled source SQL-mode literal features; it does not claim all SQL
modes, Unicode/charset expansion, or additional identifier forms. No fallback
path decodes missing context.

#### Same-event dependent defaults

MariaDB resolves the final default before backfilling rows. Therefore an admitted
`ADD COLUMN` plus `ALTER COLUMN ... SET/DROP DEFAULT` event folds into one atomic
MySQL `ADD COLUMN` whose definition carries the final default; it is not split
into ordered target DDL. Native `/tmp/cdc-context-fold-harness3.log` proves all four folds:
TEXT, integer, NOT NULL VARCHAR default removal, and nullable TEXT default
removal; it verifies source/target old rows, future inserts, and restart. MySQL direct `DROP DEFAULT` cannot express nullable
default removal in this path, so ordinary scalar columns render `SET DEFAULT
NULL`; MySQL error 1101 requires nullable TEXT removal to use the complete
preserved-definition `MODIFY COLUMN` renderer. This is bounded to the admitted
AST and literal/default forms; other combinations remain runtime barriers.

The `TEXT`/`MEDIUMTEXT` `MODIFY COLUMN` rendering above is a temporary MySQL
8.4 workaround for error 1101 from `ALTER COLUMN ... SET DEFAULT
(_utf8mb4'...')`. It is not a runtime fallback. Retire it only after a real
MySQL engine probe shows the direct `SET DEFAULT` expression form works and
preserves the required metadata; then replace the renderer rather than keeping
both paths. Until then, error 1101 makes this single renderer the required
compatibility path, not an optional alternate.

- [x] Token-parse the production-observed unqualified multi-clause `ALTER TABLE` form with `ADD COLUMN`, named `ADD KEY`, MariaDB-syntax `ADD INDEX` normalized to the same AST, and named `ADD UNIQUE KEY` clauses; preserve clause order and render deterministic MySQL 8 SQL with source `ADD INDEX` emitted as target `ADD KEY`.
- [x] Admit the exact production event at `mysqld-bin.002778:750897987-750898224` (150 raw bytes with CRLF line endings; SHA-256 `ea9f789b158dca0146715bafe9f2712b5945b9c6626411b382347e60e52eb85f`) when its otherwise-supported ALTER has exactly one leading ordinary MySQL `-- ` line comment. Strip that comment only for parsing, then preserve its exact source prefix, including the source line ending, in generated SQL. Modeled ADD COLUMN and MODIFY clauses also admit ordinary block and inline line comments; executable/version comments and optimizer hints remain rejected.
- [x] Convert MariaDB `ALTER TABLE ... DROP COLUMN IF EXISTS ...` into MySQL 8 `DROP COLUMN` clauses by matching target identifiers ASCII-case-insensitively, emitting each matched target spelling once, and treating absent or repeated case-variant clauses as proven no-ops. A leading ordinary client block comment is removed before deterministic target rendering; embedded ordinary comments, executable/version comments, and optimizer hints remain rejected.
- [x] Use the same effective clauses for MySQL SQL and expected post-state. For supported column and index ADD/DROP clauses, evaluate guards against the fenced pre-statement schema in any clause order. Match names ASCII-case-insensitively and omit repeated guarded clauses as MariaDB does. Keep the existing convergence checks for independent guarded additions. An absent unguarded DROP, conflicting additions, or an unmodeled definition blocks the whole ALTER.
- [x] Admit a same-column DROP and ADD only when every clause is a column ADD, DROP, MODIFY, or CHANGE. Block all other mixes before executing target SQL. Keep an effective same-column DROP and ADD in one MySQL ALTER. Use the target name spelling for the DROP and execute even if the final schema is unchanged, because this resets existing values. Verify the recorded expected post-state and the plan's JSON alias requirements before checkpointing. A skipped guarded JSON ADD for the reset column must not require a JSON check. If a reset with equal pre- and post-state restarts from `prepared`, block it without re-execution or checkpoint advancement. Keep it blocked on subsequent restarts.
  - MariaDB 11.8.8: on `t(id,c)`, `ALTER TABLE t DROP COLUMN IF EXISTS c, ADD COLUMN IF NOT EXISTS c VARCHAR(16) NULL` reports note 1060 (`Duplicate column name 'c'`) and leaves only `id`. The ROW binlog Query event keeps both clauses.
- [ ] Transform the generic exact unqualified, unquoted `DROP PROCEDURE IF EXISTS <identifier>` form and the exact unqualified, unquoted plain `DROP PROCEDURE apply_release_move_purchase_repair` form using target-local routine inventory. An existing target routine emits deterministic MySQL `DROP PROCEDURE` with the target spelling backtick-quoted; an absent target records a proven no-op. Ordinary leading `--`, `#`, and `/* ... */` comments are inert. Qualified, quoted, interior or active-commented, and other plain-name variants remain `translation_pending` barriers. VERIFIED: focused regression and native `shared-leading-comments-replay` crash/restart proof; deployment recorded separately.
- [ ] Transform only the exact unqualified, unquoted `DROP TRIGGER IF EXISTS prevent_deactivating_cloned_archives` form, with an optional trailing semicolon and inert ordinary leading `--`, `#`, or `/* ... */` comments. Stable target trigger evidence matches the name case-insensitively; a present target emits deterministic quoted MySQL `DROP TRIGGER`, while an absent target records `generated_sql = NULL` as a proven no-op. Qualified, quoted, interior or active-commented, differently named, extra-token, and all other trigger forms remain `translation_pending` barriers. VERIFIED: focused regression and native `shared-leading-comments-replay` crash/restart proof; deployment recorded separately.
- [x] Admit the source-only `CREATE PROCEDURE` form only when the complete statement matches one of two private exact hashes for the exact unqualified routine identity `apply_release_move_purchase_repair`. The exact admitted bodies are tracked as `fixtures/ddl/create-apply-release-move-purchase-repair.sql` and `fixtures/ddl/create-apply-release-move-purchase-repair-95.sql`; fixture tests exercise both bodies, and adding a comment or changing any body text remains rejected. Admission precedes generic qualified-identifier rejection because the admitted statements contain qualified tokens. Require the target routine to be absent before and after evidence capture, execute no target SQL, and record a proven no-op. The body is never executed; data effects may arrive only through subsequent source ROW/FULL events in source order. An existing `translation_pending` row promotes automatically after exact-hash admission. Every other body, name, and routine DDL remains a `translation_pending` barrier. Raw production procedure bodies, `DEFINER` hosts, and event coordinates are intentionally excluded from public documentation.
- [ ] Transform the production-observed unqualified multi-clause `ALTER TABLE ... RENAME COLUMN IF EXISTS ...` form from target column pre-state into deterministic MySQL 8 SQL. Ordinary leading `--`, `#`, and `/* ... */` comments are inert; preserve the existing generated-SQL contract for a leading ordinary MySQL `-- ` prefix, including its line ending. Interior and active comments remain rejected into the durable `translation_pending`/`blocked` DDL path. Absent rename clauses remain proven no-ops and emit no target SQL. VERIFIED: focused target-state regression and native `shared-leading-comments-replay` crash/restart proof under different source/target metadata; deployment recorded separately.
- [x] Transform the general observed `ADD COLUMN` forms only under the exact unquoted type grammar `CHAR(canonical decimal length 1..255)`, `VARCHAR(positive canonical decimal length)`, `DATETIME`, `SMALLINT UNSIGNED`, or `FLOAT UNSIGNED`. The first four retain the observed `DEFAULT NULL`, explicit `NULL`, `COMMENT`, and `AFTER` options; `FLOAT UNSIGNED` additionally admits the observed `NOT NULL DEFAULT 0` form. Expected post-state for added character columns records the table-inherited character set and collation so live inventory comparison matches MySQL metadata. Type keywords, `CHAR`/`VARCHAR` parentheses and length, and `UNSIGNED` must be unquoted; `DATETIME` precision, `SMALLINT` display width, `FLOAT` parameters, and other numeric defaults remain unsupported.
- [x] Admit `ALGORITHM=INSTANT` without `LOCK` for a nonempty list of fully modeled `ADD COLUMN` clauses, independent of table and column names. Preserve the typed AST, generated SQL, semantic fences, raw journal identity, checkpoint order, and existing source SQL-mode and default checks. Mixed non-ADD, index, default, modify or drop clauses, a column name repeated within the statement, any `LOCK`, and unmodeled syntax remain blocked. VERIFIED at `1242692`: five focused tests passed. Native `instant-add-columns-pending-replay` proved promotion of an actual `translation_pending` barrier created by the old `289` binary, immutable identity, instant AST, two nullable DATETIME additions with an inert leading comment, old NULL rows, following DML, post-DDL crash/restart, one DDL execution, and checkpoint advancement.
- [x] Admit interior `-- ` line comments in that bounded `INSTANT` form, including the [five guarded additions to `pass_it_on_posts`](../../fixtures/ddl/alter-pass-it-on-posts.sql). Interior `#` and `/* ... */` comments remain blocked. Keep raw journal SQL, `ALGORITHM=INSTANT`, and every `AFTER` position. If all guarded columns already exist, emit no SQL only if their definitions and positions match the result of applying the clauses in order. A position mismatch remains `translation_pending`. Do not drop or substitute the algorithm: MySQL 8.4.11 executed all five ordinary additions while the existing indexed `STORED` generated column remained in place. The native replay verifies one instant row version, matching column order, defaults on the existing row, and subsequent INSERT and UPDATE with the generated value computed by MySQL.
- [x] Admit `DECIMAL[(p[,s])] UNSIGNED` (and redundant `SIGNED`) in the shared column-type grammar, including the [`comics_assets_files.nsfw_score` INSTANT addition](../../fixtures/ddl/alter-comics-assets-files-nsfw-score.sql) at `mysqld-bin.003816:581119478-581119829`. Render `DECIMAL(p,s) UNSIGNED` and record `decimal(p,s) unsigned` in the expected post-state. MySQL 8.4 deprecates `UNSIGNED` on `DECIMAL` (warning 1681) but still enforces it; keep it, because schema sync treats a signedness mismatch as drift and existing targets already hold `decimal(5,2) unsigned` columns. Negative defaults for unsigned decimals and `ZEROFILL` remain blocked. VERIFIED: focused type, transform/post-state, and `translation_pending` promotion tests; on MySQL 8.4.11 the generated SQL ran as INSTANT with only warning 1681, `COLUMN_TYPE` was `decimal(5,4) unsigned`, existing rows read NULL, and a negative value was rejected (1264). No MariaDB→MySQL harness replay.
- [x] Admit the production-observed signed `TINYINT(1) NOT NULL DEFAULT 0` and unsigned `TINYINT(1) UNSIGNED NOT NULL DEFAULT 0` `ADD COLUMN` forms. Emit deterministic MySQL 8 `TINYINT` or `TINYINT UNSIGNED`, respectively, preserving signed range, nullability, default, and requested column position. When the target already contains the exact column definition at the requested position, promote the same `translation_pending` journal row as a proven no-op with `generated_sql = NULL`; any definition or position mismatch remains blocked.
- [x] Admit the production-observed `reader_memory` ALTER forms: `ADD COLUMN <name> TEXT|MEDIUMTEXT NOT NULL DEFAULT '<literal>'` whose literal is non-empty printable ASCII without quotes or backslashes, rendered as the MySQL 8 expression default `(_utf8mb4'<literal>')` because MySQL rejects literal TEXT defaults; the expected post-state records `COLUMN_DEFAULT` as `_utf8mb4\'<literal>\'` with `DEFAULT_GENERATED`. A required TEXT column without a modeled default remains blocked. `ADD COLUMN CHAR(n) CHARACTER SET <charset> COLLATE <charset>_<suffix>` records the explicit column encoding in the AST and expected post-state. `ADD CONSTRAINT <name> CHECK (...)` admits only the bounded CHECK grammar: predicates `<column> IS NULL`, `JSON_VALID(<column>)`, `OCTET_LENGTH(<column>) <= <positive integer>`, and `<column> IN ('<[A-Za-z0-9_]+>', ...)`, joined only by `OR` in this historical slice (the bounded compound extension above supersedes that restriction). CHECK constraints were outside the compared schema inventory for this historical proof; affected named ALTER CHECK evidence is now required as specified above; the expected post-state proves each referenced column exists after preceding clauses apply, and the real-database harness proves MySQL's stored `CHECK_CLAUSE` text and enforcement.
- [x] Admit the production-observed guarded `reader_memory_profiles` ALTER at `mysqld-bin.003062:888678037-888678577` (`fixtures/ddl/alter-reader-memory-profiles-suggestions.sql`): generic `ADD COLUMN IF NOT EXISTS` for every modeled column type, `ADD INDEX IF NOT EXISTS` for named non-unique composite keys, `DATETIME(6)` columns (other precisions and `TIMESTAMP` precision remain blocked), and `CHAR`/`VARCHAR` `NOT NULL DEFAULT '<literal>'` string defaults rendered as quoted MySQL literals (a required string column without a modeled default remains blocked). MySQL 8 has no `IF NOT EXISTS` for these clauses, so the AST records `if_not_exists` on each guarded column and key, rendered SQL drops the guards, and the expected post-state executes them only when every guarded object is absent from the fenced target pre-state. When every guarded object already exists with its exact definition the expected post-state equals the pre-state, so the event is a proven no-op with `generated_sql = NULL` and a normal checkpoint. Partial presence or a divergent existing column/index definition fails closed as `translation_pending`. The bounded generic INSTANT capability is documented above.
- [x] Admit nullable `ADD COLUMN [IF NOT EXISTS] <name> JSON DEFAULT NULL [AFTER <column>]` using MariaDB's `LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin` alias plus an enforced `JSON_VALID` CHECK with a MySQL-assigned table-specific name, avoiding MariaDB/MySQL constraint-name scope differences. Preserve JSON text bytes, SQL NULL, defaults and column order; never substitute native MySQL JSON. Validate the CHECK before checkpointing, including an existing-column guarded no-op. Non-NULL JSON defaults, required JSON columns and explicit JSON encodings remain unsupported.
- [x] Recover only the exact second source-layout JSON ALTER on `releases_pages_history` and the exact `home_feed_contributor_cards` CREATE at `mysqld-bin.003091:322779514` (`fixtures/ddl/create-home-feed-contributor-cards.sql`) from the legacy named-CHECK translation: recorded generated SQL must differ solely by explicit CHECK naming, recorded canonical/pre/post evidence must match the corrected translation, and the target must match recorded pre-state or verified post-state. Execute corrected SQL only from proven pre-state, preserve journal event identity, reject divergence, and recover a post-DDL crash without reexecuting the ALTER. This is not generic retry permission for prepared or blocked DDL.
- [x] Reject quoted type keywords, quoted `VARCHAR` lengths, and quoted `UNSIGNED` forms as unsupported syntax. These variants remain `translation_pending` with no target DDL or checkpoint advance.
- [x] Transform named composite `ADD KEY`, MariaDB-syntax `ADD INDEX`, and `ADD UNIQUE KEY` clauses over ordinary columns as BTREE indexes; multiple admitted clauses remain ordered, source `ADD INDEX` emits as target `ADD KEY`, and broader index and clause options remain outside this slice.
- [x] The observed `releases` index rebuild retains typed drop/add clauses, key-part direction and fenced target state. Its former table/index-specific `ALGORITHM=INPLACE, LOCK=NONE` exception is superseded by the common options row above: other modeled tables and key-part orders are admitted; unsupported algorithms, locks, and clauses remain blocked.
- [x] Encode a canonical typed clause AST: `add_column` records name/type/nullability/default/comment/position, records `if_not_exists` only for the admitted guarded form, and records `character_set`/`collation` only when the source names them; `add_key` records the typed index AST and ordered key parts; `add_check` records the constraint name and ordered typed predicates; an admitted instant ALTER records `algorithm=instant`. Statements without these optional parts keep their previous canonical encoding byte for byte.
- [x] Record expected target object state for crash/replay verification without treating that evidence as source/target reconciliation.
- [x] Fail closed as `translation_pending` before target execution when syntax, context, dependencies, or semantics fall outside that explicit slice; the stream checkpoint and later-event barrier must remain unchanged, and the durable DDL block retries in-process without skipping or executing raw source SQL.
- [x] Carry `TIMESTAMP` column types across unchanged. The former unconditional `TIMESTAMP` to `DATETIME` rewrite is removed: MySQL rejects values past 2038-01-19 that MariaDB 11 accepts, but no source column holds one, so the rewrite bought nothing and would have required rebuilding 384 tables and about 864 GB with `ALGORITHM=COPY`.
- [x] Emit deterministic MySQL 8 SQL and record transformation version `mariadb-mysql8-v1`.
- [x] Set journal `transformation_version` and nullable `generated_sql` from the actual transformation before `prepared`; proven no-ops persist `generated_sql = NULL`.
- [x] Execute generated SQL in the automatic stream path instead of the MariaDB source SQL.
- [x] Keep unsupported or semantically blocked DDL durable and observable: persist the journal barrier, leave the checkpoint unchanged, and retry in-process indefinitely without consuming transport retry budget, skipping the event, or falling back to raw source SQL.

This is a production-derived ALTER TABLE slice plus bounded typed CREATE TABLE
admissions, one exact production `assistant_reply_reports` CREATE recovery, one
identity-scoped source-only CREATE PROCEDURE form, two exact procedure-drop
admissions, and one exact trigger-drop admission. It is not full ALTER TABLE,
generic CREATE TABLE, general routine/trigger DDL, or the full
MariaDB-to-MySQL 8 transformation pipeline. The translator may use only
semantics represented by the admitted event AST, captured QueryEvent context,
and fenced target pre-state; it must not infer historical source state from the
current source schema.

Unsupported or ambiguous DDL syntax enters the durable journal as
`translation_pending` with sentinel/no execution evidence. It performs no target
DDL, does not advance the stream checkpoint, and blocks later events from
overtaking it. After that barrier is durable, the live reconnect loop retries the
same source coordinate in-process indefinitely without consuming the ordinary
transport retry budget. It never skips the statement or executes raw source SQL.
When translator code later supports the exact syntax, the same row may promote
once to `prepared`, fill immutable evidence, execute generated SQL, and
checkpoint automatically. An exact target pre-state that already equals the
modeled post-state is a proven no-op; divergent preexisting target schema or
data remains an execution/reconciliation failure, not a translator-unavailable
event.
The retired manual ledger is absent from runtime, configuration, bootstrap,
grants, and harness behavior. This contract remains deployment-blocked by the
broader DDL coverage and operational proof gaps listed below.

### Fixture-backed CREATE TABLE boundary

- [x] The strict unqualified fixture `CREATE TABLE` grammar (the harness
      exercises `accounts`) accepts identifiers matching
      `[A-Za-z_][A-Za-z0-9_]*` after tokenization, with backtick quoting allowed,
      comments/double quotes/qualification rejected, one or more `BIGINT` or
      `VARCHAR(positive canonical decimal length)` `NOT NULL` columns with at
      least one inline `PRIMARY KEY`, zero or more one-column named ordinary
      `KEY` items, and `ENGINE=InnoDB` with an optional semicolon. It records a
      typed AST and deterministic MySQL 8 SQL.
- [x] The exact production-observed unqualified
      `CREATE TABLE IF NOT EXISTS home_feed_artist_blacklist` form is admitted
      with its observed `INT`/`MEDIUMINT`/`VARCHAR`/`TIMESTAMP` columns,
      nullability/defaults, auto-increment inline primary key, unique artist
      index, `ENGINE=InnoDB`, and `utf8mb4` charset/collation. This is an exact
      modeled form, not generalized CREATE TABLE support.
- [x] Leading ordinary `--`, `#`, and `/* ... */` comments are stripped before
      that exact production CREATE admission. Executable comments, MariaDB
      executable comments, optimizer hints, embedded comments, and all other
      commented or unmodeled CREATE forms remain rejected.
- [x] Production `LiveDdlSemanticInventory` captures source schema
      charset/collation only between fences whose before/after source master
      coordinate exactly equals the event file/end position; the target
      inventory proves the table is absent before and after capture.
- [x] The evidence persists source `character_set` and `collation`, renders
      explicit `DEFAULT CHARACTER SET ... COLLATE ...` SQL, and derives a
      deterministic expected post-state from the typed AST and captured defaults;
      canonical table evidence sorts indexes by index name.
- [x] Runtime admission executes an admitted grammar form only after the evidence
      gates, validates the exact observed post-state, and checkpoints it.
      Unsupported `CREATE TABLE` variants remain `translation_pending` with zero
      target DDL and zero checkpoint execution.
- [x] The observed generic `CREATE TABLE IF NOT EXISTS` family accepts ordinary
      leading block comments and inline `--` comments; `MEDIUMINT`, `SMALLINT`,
      and `TINYINT UNSIGNED`; canonical `VARCHAR(n)`; exactly `DECIMAL(4,3)`;
      unquoted nonnegative `DECIMAL(4,3)` defaults with one integer digit and
      exactly three fractional digits, preserved without floating-point conversion;
      named single-column same-schema foreign keys with `ON DELETE CASCADE`
      and implicit update restriction, requiring an explicit supporting index;
      observed foreign-key identity and referential actions must match before checkpointing;
      `TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP`;
      a composite primary key; named composite ordinary keys; `ENGINE=InnoDB`;
      and `DEFAULT CHARSET=utf8mb4`. It preserves the event definition, including
      historical `VARCHAR(80)`, rather than reading a later source definition.
- [x] The observed storefront CREATE additionally models `INT UNSIGNED` with non-null `AUTO_INCREMENT`, signed `TINYINT(1)`, `ENUM` members containing only ASCII letters/digits/underscores, nullable columns, explicit `DEFAULT NULL`, integer `DEFAULT 0`, signed-tinyint `DEFAULT 1`, optional timestamp default/on-update clauses, and named composite `UNIQUE KEY`. Enum value spelling is retained; strings with backslash escapes and unmodeled defaults/options remain blocked. Historical charset evidence and target-absent preconditions are unchanged. The concrete parser fixture is `fixtures/ddl/create-storefront-chips.sql`; integration/deployment proof is recorded separately.
- [x] The observed `assistant_rec_experiments` CREATE admits ASCII string `ENUM DEFAULT 'draft'` through existing SQL-mode literal decoding and quoting, preserving declared member order/case and default literal case in the AST, rendered SQL, and expected canonical metadata. ENUM domain validation remains with source/target databases; the parser imposes no case-sensitive membership check on case-insensitive collations. ENUM is not globally classified as a character type: column encoding and generated-reference grammar are unchanged. Numeric/expression ENUM defaults, non-ASCII defaults, and previously unmodeled member syntax remain blocked. Targeted Rust tests cover the exact newline-bearing event, full rendered SQL, status metadata, mixed-case literals, and rejected syntax; mixed-case AST/literal preservation is not native metadata proof. Native MySQL 8.4.8 `c4b8091` → `b732d1f` persisted-pending exact replay proves 18-column metadata/comments/defaults, four ENUM values and default `draft`, two `JSON_VALID` CHECKs, unique key, decimal/date/NULL rows, UPDATE/DELETE, and restart without an extra CREATE. Runtime is deployed and the barrier checkpointed. Evidence: `/tmp/cdc-experiments-native.log`, ledger `/tmp/cdc-experiments-proof.md`, independent report `/tmp/cdc-experiments-verifier-report.md`. Native scope is this exact event, not every collation/default variation.
- [x] The storefront pending-replay harness reproduces the historical CREATE, durable pending-journal promotion, and following ENUM row event. MariaDB emits that ENUM in `TABLE_MAP` as raw `STRING` with metadata high byte `ENUM`; its optional ENUM-label metadata binds to that column exactly as for a direct raw `ENUM`, so the subsequent ordinal is applied as its declared label. The harness separately proves that metadata for an omitted non-null ENUM default remains `NULL` while an omitted INSERT uses the first label. No other `STRING` reinterpretation or metadata family is admitted by this requirement.
- [x] For a charset-only CREATE, runtime decodes MariaDB QueryEvent status
      variables `Q_CHARACTER_SET_COLLATIONS` and resolves the historical
      `utf8mb4` collation through the source collation-ID catalog. The canonical
      AST records that context and target SQL renders an explicit MySQL-compatible
      collation. An absent, malformed, or unsupported context remains
      `translation_pending`. When both table charset and collation are omitted,
      MariaDB's CREATE-in-database behavior is modeled by stable target-database
      defaults, captured twice around the fenced target pre-state and recorded as
      `inherited_database_defaults`; no source-head query or source-coordinate
      charset/default fence is required. Source/target default drift is out of
      scope.
- [x] Parser/admission proof covers the observed `kg_comic_facets` CREATE at
      `mysqld-bin.002994:1005806835-1005808327`: 98 targeted tests and a real
      historical `VARCHAR(80)` crash/restart/row-replay harness passed. Production
      deployment remains pending; its target pre-state must be absent. Existing-target
      `CREATE TABLE IF NOT EXISTS` is not admitted as a no-op.
- [x] The observed `reader_memory` CREATEs at `mysqld-bin.003058:312414813-312418004` extend the generic `CREATE TABLE IF NOT EXISTS` family with: an inline `NOT NULL PRIMARY KEY` column (exactly one primary key definition, inline or table-level); `BIGINT UNSIGNED`; `DATETIME` and `DATETIME(6)` with `DEFAULT CURRENT_TIMESTAMP(6)` and `ON UPDATE CURRENT_TIMESTAMP(6)` whose precision must match the column; `TEXT` and `MEDIUMTEXT`, whose literal default renders as the MySQL 8 expression default `(_utf8mb4'<literal>')` and whose expected post-state records `_utf8mb4\'<literal>\'` with `DEFAULT_GENERATED`; `CHAR(1..255)`; quoted string defaults for `CHAR`/`VARCHAR`; integer defaults `0`/`1` for every unsigned integer kind and `TINYINT(1)`; per-column `CHARACTER SET <charset> COLLATE <charset>_<suffix>` on character types; table-level `CONSTRAINT <name> CHECK (...)` under the bounded CHECK grammar with distinct names and known columns; and an explicit `COLLATE=utf8mb4_<suffix>` table option, which makes the charset/collation evidence explicit so no source fence or QueryEvent charset context is required. Table definitions after the columns may appear in any order. The concrete fixtures are `fixtures/ddl/create-reader-memory-{profiles,items,operations}.sql`.
- [x] The observed `recsys_rail_experiments` CREATE at `mysqld-bin.003115:343945739-343946855` admits explicit `DEFAULT CHARSET=utf8mb3 COLLATE=utf8mb3_general_ci` on any otherwise modeled CREATE table; ordinary character columns inherit utf8mb3, while `JSON DEFAULT NULL` remains an independent `LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin` alias with an enforced `JSON_VALID` CHECK. An explicit table pair needs no historical default resolution; mismatched pairs, unsupported collations/charsets, and utf8mb3 charset-only CREATE (no modeled historical collation resolver) remain blocked. The fixture is `fixtures/ddl/create-recsys-rail-experiments.sql`. Targeted parser, rendering, and expected-metadata tests pass. The MySQL 8.4.8 `recsys-rail-create-pending-replay` harness proves old-binary pending promotion, both charset families, Unicode/JSON bytes, defaults, constraints, following DML, and restart without another CREATE. Production journal replay and target metadata are recorded in the ops incident history.
- [x] The observed `sales_placements` CREATE at `mysqld-bin.003100:246478320-246479621` admits `LONGTEXT NOT NULL` without a default and preserves inline comments, nullable columns, numeric and timestamp defaults, the primary key, three ordinary indexes, and explicit utf8mb4 collation. Other unmodeled LONGTEXT options remain blocked; runtime evidence gates are unchanged. Fixture: `fixtures/ddl/create-sales-placements.sql`.
- [x] The observed `home_feed_mantle_spotlights` CREATE form additionally admits non-null `BIGINT UNSIGNED AUTO_INCREMENT` columns. It preserves nullable `JSON DEFAULT NULL` as MariaDB's `LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL` plus a `JSON_VALID(column)` CHECK; it does not substitute native MySQL `JSON`. Other JSON defaults and unmodeled JSON options remain blocked. This does not claim a general CREATE grammar.
- [x] The production `home_feed_mantle_spotlights` event at `mysqld-bin.003082:611189718-611194695` was faithfully replayed from a persisted `translation_pending` row and checkpointed on 2026-09-22. The real MariaDB → MySQL harness proves all 39 columns, five JSON aliases and their validation/text preservation, keys, defaults, collation, unsigned identities above 32-bit range, timestamp update behavior, durable journal identity/promotion, and subsequent DML. This proof applies only to the observed form; it does not claim general CREATE coverage.
- [x] The observed `assistant_quality` migration at `mysqld-bin.003089:956542848-957585602` (`fixtures/ddl/{create-assistant-quality-runs,create-assistant-quality-verdicts,alter-assistant-quality-runs-in-flight-lock,alter-assistant-quality-verdicts-conversation-key,alter-assistant-quality-verdicts-conversation-fk}.sql`) extends the generic CREATE family with canonical positive integer display widths on unsigned `INT`/`MEDIUMINT`/`SMALLINT`/`BIGINT` (dropped; MySQL 8 has none), a trailing column `COMMENT '<literal>'` of 1..1024 printable ASCII characters without quotes or backslashes (rendered and recorded in the expected post-state), and CREATE foreign keys with `ON DELETE RESTRICT` as well as `CASCADE`. The `assistant_reply_reports` CREATE stays on its exact-hash admission. CREATE renders JSON alias CHECKs anonymously because MySQL CHECK names are schema-wide; user-named CHECKs keep their names. Production ALTER admits:
      - `ADD COLUMN <name> TINYINT[(1)] UNSIGNED [GENERATED ALWAYS] AS (IF(<column> = <operand> [AND ...], <0..255>, NULL)) PERSISTENT|STORED`, operands being canonical unsigned integers or `[A-Za-z0-9_]+` string literals, followed only by `COMMENT`/`AFTER`. It renders as a MySQL `STORED` generated column whose string literals carry an explicit `_utf8mb4` introducer; the expected post-state records `STORED GENERATED`, nullable, no default, and the exact MySQL 8.4 `GENERATION_EXPRESSION` (`if((<p>),v,NULL)` for one predicate, `if(((<p1>) and (<p2>)…),v,NULL)` otherwise). References must name existing ordinary columns; generated or `AUTO_INCREMENT` references (which MySQL rejects) block. Keys may cover STORED generated columns; VIRTUAL remains blocked.
      - `ADD CONSTRAINT <name> FOREIGN KEY (<column>) REFERENCES <table> (<column>) ON DELETE CASCADE|RESTRICT`, same schema, single column, only when an existing index or the primary key leads with the child column (MySQL would otherwise create an unmodeled index) and the name is unused. The observed target state verifies the key's rules once present.
      The real MariaDB 11.4 → MySQL 8.4 harness scenario `assistant-quality-pending-replay`, with the previously deployed `35c6f88` binary persisting the barrier, proves promotion of the same journal row, checkpointing of all five events, exact column/comment/generation metadata, index parity, FK rules, post-ALTER DML with computed `in_flight_lock`, unique-slot rejection, RESTRICT rejection, and CASCADE deletion.
- [x] The generic CREATE path admits the same bounded nullable `TINYINT UNSIGNED AS (IF(<column> = <operand> [AND ...], <0..255>, NULL)) PERSISTENT|STORED` grammar, with optional `GENERATED ALWAYS` and trailing modeled `COMMENT`, including the observed `assistant_rec_quality_runs` CREATE at `mysqld-bin.003119:113833800-113835330` (`fixtures/ddl/create-assistant-rec-quality-runs.sql`). It drops the integer display width, renders MySQL `STORED`, retains the nullable unique generated key and the other modeled JSON aliases/comments, and records the generation expression, kind, default, and extra in canonical and expected post-state. Generated-expression references bind case-insensitively against the full CREATE definition and use the declared column spelling in rendered SQL, canonical metadata, and expected post-state; source SQL remains unchanged. References must be ordinary, non-`AUTO_INCREMENT` columns with operand-compatible integer or character types. Unsupported functions, VIRTUAL, missing or non-NULL false branches, explicit generated defaults/nullability, generated-column chains/cycles, and unmodeled types block. Targeted Rust tests prove parsing, translation, canonical and expected metadata, generic renaming, rejection, and case-insensitive reference binding. The MySQL 8.4.8 `assistant-rec-quality-create-pending-replay` and `assistant-rec-quality-create-mixed-case-pending-replay` harnesses prove old-binary pending promotion, generated row values, JSON validation, unique-slot insert/update rejection, multiple NULL slots, release/reacquisition, and restart without repeated CREATE or changed journal/data. Production replay and rollout evidence are recorded in the ops incident history.
- [x] Standalone CREATE also admits nullable `INT UNSIGNED AS (IF(\`predicate\` = n, \`value\`, NULL)) PERSISTENT|STORED` with a single ordinary integer predicate, a canonical nonnegative integer literal, and an ordinary `INT UNSIGNED` result column. Both references are quoted, bind case-insensitively to the declared names, and must not be generated or `AUTO_INCREMENT`. Preserve the expression in MySQL `STORED` SQL and record the server-normalized expression in evidence. An unsupported shape blocks with the CREATE parser error; it does not execute source SQL. This form does not add VIRTUAL or ALTER support.
- [x] For the exact [`pass_it_on_posts` CREATE](../../fixtures/ddl/create-pass-it-on-posts.sql), keep ordinary inline line comments in source journal evidence and the nullable unique key in target DDL. Native MariaDB 11.8.8 → MySQL 8.4.11 replay (`tests/zero_ddl_position_native.rs`) verifies the journal checkpoint and that the target computes `live_user_id` on INSERT, then changes it to `NULL` on UPDATE while replaying ordinary columns on both sides of the generated column. Structured row apply excludes generated columns from writes; omitted ordinary columns still fail the FULL row-image check.
- [ ] The bounded `MODIFY COLUMN <name> VARCHAR(positive canonical n) NOT NULL`
      renderer preserves target column order and existing indexes/FKs without drops.
      Unit/renderer proof exists, but the historical CREATE harness's later widening
      still needs its real integration gate; no deployment is claimed.

The exact production `assistant_reply_reports` CREATE event is a bounded
convergence recovery, not generic `CREATE TABLE` support. Its target table must
be provisioned out of band from the recorded source definition before replay is
retried; runtime emits no CREATE. The raw event hash is the admission boundary,
and a stable source inventory must exactly match the target table, indexes, and
foreign-key metadata. Equality records a proven no-op with `generated_sql = NULL`
and permits the normal journal/checkpoint sequence. A changed statement, absent
target, moving source fence, or schema mismatch remains `translation_pending`
with no checkpoint advance; operator-authored SQL and manual journal mutation
are not resolution paths.

Beyond the basic matrix and separately listed observed extensions, unsupported
`CREATE TABLE` syntax remains a durable barrier. This includes executable/version
comments, optimizer hints, unmodeled table/index/constraint grammar, CHECK
predicates outside the bounded grammar, string defaults with quotes or
backslashes, cross-schema forms, and an existing target table.

### Execution and recovery

- [x] Execute transformed DDL through the durable replay journal before advancing
      the stream checkpoint.
- [x] Reconcile crashes after prepare, target implicit commit, journal update, and
      checkpoint update without blind duplicate execution; ambiguous evidence
      becomes a durable barrier.
- [x] Block checkpoint advancement when required syntax transformation is
      unsupported or ambiguous, or when target execution/recovery fails.
- [x] When translator code becomes available, automatically promote the same
      `translation_pending` event to `prepared`, fill evidence, execute generated
      SQL, and checkpoint without operator-authored SQL or status transition.
- [x] Prevent later row or statement events from overtaking a
      `translation_pending`, `prepared`, or `blocked` DDL event.
- [ ] Keep runtime grants exact: application DML and required application DDL
      privileges only, exact CDC control-plane table privileges, and no global
      administration or grant delegation.

### Compatibility proof

- [ ] Maintain a production-derived MariaDB DDL corpus covering every observed
      DDL family and MariaDB-specific construct.
- [ ] Run each corpus case against real MariaDB and MySQL 8 instances and compare
      canonical schema objects and behavior after transformation.
- [ ] Cover versioned comments, SQL modes, quoted and qualified identifiers,
      implicit defaults, definers/security context, composite constraints,
      expression indexes, generated columns, partition clauses, and engine or
      charset differences.
- [ ] Prove retry, crash, mismatch, dependency, and unsupported-transformation
      behavior at real database boundaries.

## How it works

- [DDL recovery journal and upgrade runbook](../ddl-resolution.md)
- [Checkpoint ordering](../checkpoints.md)
- [Schema inventory](../schema-inventory.md)
- [System design](../design.md)

## Implementation inventory

- `src/live/structured_stream.rs` — reads ordered QueryEvents and enforces the
  checkpoint barrier.
- `src/live/structured_stream/replicated_ctas_group.rs` — validates the complete
  row-binlog CREATE group and its physical XID boundary before target changes.
- `src/live/ddl_semantics.rs` — dispatches current DDL transformations and
  captures semantic evidence.
- `src/live/query_charset_context.rs` — fail-closed MariaDB QueryEvent status
  variable decoder for historical charset/collation context.
- `src/live/ddl_semantics/transform.rs` — bounded CREATE TABLE definitions (including keyless tables) and production-derived `ADD COLUMN`,
  the bounded generic `ALGORITHM=INSTANT` ADD COLUMN admission,
  `ADD KEY`/MariaDB `ADD INDEX`, `ADD UNIQUE KEY`, generic and exact `DROP PROCEDURE`,
  exact `DROP TRIGGER IF EXISTS`, and `RENAME COLUMN IF EXISTS` translators,
  including deterministic SQL emission.
- `src/live/ddl_semantics/canonical.rs` — typed ALTER clause AST encoding and
  expected post-state derivation from the fenced target pre-state.
- `src/live/structured_stream/ddl.rs` — prepares the journal, executes generated
  target SQL, and preserves checkpoint ordering.
- `src/live/ddl_replay_journal.rs` — durable evidence, crash reconciliation, and
  checkpoint ordering.
- `scripts/cdc-integration-harness.py` — real MariaDB/MySQL compatibility and
  crash matrix.

## Tests asserting this spec

The current slice is covered by:

- [x] `src/row/tests.rs` — keyless INSERT is limited to the CTAS-specific row applier; ordinary INSERT, UPDATE, and DELETE retain primary-key checks.
- [x] `src/live/ddl_semantics/tests.rs` — deterministic production `ADD COLUMN`,
      `ADD KEY`/MariaDB `ADD INDEX`, `ADD UNIQUE KEY`, generic and exact `DROP PROCEDURE`,
      and exact `DROP TRIGGER IF EXISTS` SQL/no-op behavior, plus the exact-hash source-only
      `CREATE PROCEDURE apply_release_move_purchase_repair` form, target-absence
      evidence, and proven no-op behavior,
      typed ALTER AST/post-state behavior and rename boundaries, plus the shared
      observed CREATE TABLE grammar/typed AST/rendering, historical QueryEvent
      charset-context decoding where a table charset is explicit, inherited
      target-database defaults recorded as `inherited_database_defaults` when
      both table defaults are omitted, explicit charset/collation SQL,
      deterministic post-state with sorted indexes, exact-grammar rejection, and
      runtime-admission contract.
- [x] `src/live/structured_stream/tests/ddl_replay.rs` — the stream executes
      generated SQL and preserves journal/checkpoint ordering for supported
      fixtures; the exact `content_sections_events_raw` barrier emits one unguarded
      atomic ALTER when both columns are absent, suppresses SQL when both exact
      columns are present, and blocks partial or divergent pre-state; its
      `ALGORITHM=INPLACE` and other near-misses remain pending; unsupported CREATE
      remains pending without target/checkpoint execution. Replicated CTAS tests
      cover full-group admission, target-present/extra-table rejection, restart
      after CREATE, non-empty-target rejection, keyless row replay, and checkpoint
      placement at XID. `unsupported_ddl_keeps_replicator_alive_at_unchanged_checkpoint`
      proves the durable block loop retries from the unchanged checkpoint.
- [x] `production_tinyint_unsigned_add_column_normalizes_display_width`,
      `already_present_tinyint_add_column_has_equal_pre_and_post_state`,
      `divergent_existing_tinyint_add_column_remains_blocked`, and
      `existing_translation_pending_tinyint_add_column_is_proven_and_checkpointed`
      assert production translation, exact converged-target proof, divergent
      definition/position rejection, and same-barrier checkpoint recovery.
- [ ] `scripts/cdc-integration-harness.py --scenario create-facets-historical-crash-restart` —
      pending final integration proof for the recorded `kg_comic_facets` CREATE:
      a historical `VARCHAR(80)` despite a later source `VARCHAR(128)`, prepared
      crash/restart, exact journal-coordinate promotion, target CREATE once, and
      later DDL in source order.
- [x] `scripts/cdc-integration-harness.py --scenario create-table-crash-restart` —
      real differing-default MariaDB/MySQL fixture admission, target-absence
      evidence, explicit charset/collation SQL, exact observed post-state,
      post-DDL/pre-applied crash, prepared-state restart, exact checkpoint, and
      idempotent replay with one target CREATE execution.
- [x] `scripts/cdc-integration-harness.py --scenario production-alter-table` —
      real MariaDB/MySQL replay of five checkpointed ALTER events, including
      VARCHAR/DATETIME/SMALLINT column parity, comments, non-unique and unique
      composite-index metadata, duplicate-row rejection parity, translated
      column removal and its absent-column no-op, journal evidence/version, and
      final supported-event checkpoint; an unsupported
      unique-prefix option remains `translation_pending` with zero target
      execution and unchanged checkpoint.
- [x] `scripts/cdc-integration-harness.py --scenario curated-strip-sale-alter-pending-replay` —
      real MariaDB 11.4/MySQL 8 pending-row promotion with immutable identity,
      crash/restart, schema order/default checks, JSON CHECK enforcement, and
      following DML.
- [x] `scripts/cdc-integration-harness.py --scenario basic-scalar-create-add-pending-replay` —
      real MariaDB 11.4/MySQL 8 replay of 32 shared scalar definitions across
      CREATE and ADD, with default/width/fractional-time/binary-text-blob metadata
      and following DML.
- [x] `scripts/cdc-integration-harness.py --scenario basic-column-operations-pending-replay` —
      real MariaDB 11.4/MySQL 8 pending-row promotion through MODIFY, RENAME, and
      DROP column/index operations, crash/restart, persisted journal evidence,
      metadata/default/order/index checks, and following DML.
- [x] `src/live/ddl_semantics/transform/observed_create.rs` tests and the
      `reader_memory_*` tests in `src/live/ddl_semantics/tests.rs` — typed AST for
      the three `reader_memory` CREATE fixtures (inline primary key, `BIGINT
      UNSIGNED`, `DATETIME(6)` defaults/on-update, TEXT expression defaults,
      ascii `CHAR`, quoted string defaults, bounded CHECK predicates, explicit
      collation), exact MySQL 8 SQL for all five fixtures, expected post-state
      matching MySQL's `COLUMN_DEFAULT`/`EXTRA`/encoding metadata, canonical AST
      encoding of checks and column encoding without changing older statements,
      ALTER post-state for the TEXT expression default and ascii column,
      rejection of unknown CHECK columns, and rejection of unmodeled precisions,
      functions, operators, literals, encodings, and duplicate definitions.
- [x] `scripts/cdc-integration-harness.py --scenario reader-memory-create-pending-replay`
      (`real_reader_memory_create_pending_replay_promotes_and_replays_following_ddl`) —
      real MariaDB 11.4/MySQL 8 replay of the durable `translation_pending`
      `reader_memory_profiles` CREATE followed by two CREATEs, two ALTERs, and
      DML: pending-row promotion with immutable identity, five checkpointed
      journal rows with evidence, exact column/key/CHECK/collation metadata,
      identical source and target rows including `DATETIME(6)` microseconds,
      CHECK enforcement on both endpoints, target implicit defaults, and exact
      final checkpoint.
- [x] `reader_memory_guarded_alter_*` tests in `src/live/ddl_semantics/tests.rs` —
      unguarded MySQL 8 SQL for the guarded fixture, absent-target post-state with
      appended `DATETIME(6)`/`VARCHAR` columns and both keys, all-present target
      proven as a no-op (pre-state equals post-state), partial and divergent
      pre-state rejection, and rejection of other precisions, required string
      columns without defaults, quoted defaults, guarded unique keys (historical
      rejection superseded only by the bounded guard extension above), and index
      options.
- [x] `scripts/cdc-integration-harness.py --scenario reader-memory-guarded-alter-pending-replay`
      (`real_reader_memory_guarded_alter_replays_then_proves_noop`) — real
      MariaDB 11.4/MySQL 8 promotion of the durable pending guarded ALTER, exact
      column/key metadata, identical rows with `DATETIME(6)` values, then the
      same statement re-run on the source journaled as a checkpointed no-op with
      `generated_sql = NULL` and an advanced checkpoint.
- [x] `src/live/ddl_semantics/tests.rs` and
      `src/live/structured_stream/tests/ddl_replay.rs` — exact `releases`
      `idx_downloads_sort` DROP/ADD directional-index AST, deterministic target
      SQL/evidence, rejection of changed shape, and replay promotion from the
      durable pending row.

Existing proof covers earlier observed ALTER/CREATE slices and narrow DDL paths.
The newly implemented common operations have semantic unit proof only. They do
not yet have disposable-database replay, crash/restart, deployment, or live
catch-up proof.

## Known gaps (current cycle)

- [x] Implement required basic operations: `CHANGE [COLUMN]`, `FIRST`, literal
      `ALTER COLUMN SET/DROP DEFAULT`, and same-schema table rename/drop/truncate.
- [ ] Complete disposable MariaDB/MySQL replay and crash/restart proof for those
      implemented operations. This is the current gate; no deployment is claimed.
- [ ] Complete remaining column/constraint forms, type qualifiers, expression
      defaults and `ALGORITHM`/`LOCK` variants under the transformation contract.
      Current rejections must remain explicit until each form has semantic proof.
- [x] Remove runtime/config/bootstrap/grant/harness/test dependencies on the
      retired manual DDL ledger without restoring manual replay.
- [ ] Restore the pre-existing `production-alter-table` harness path, then run
      its new exact `releases` directional-index case against disposable
      MariaDB/MySQL. Current unit/structured-stream proof passes; the integration
      extension times out before its new assertions and proves neither deployment
      nor recovery.
- [ ] Build the broader production-derived DDL corpus and real MariaDB/MySQL 8
      parity matrix; the current five-event ALTER scenario plus one exact CREATE
      fixture crash/restart scenario remains only a slice proof.
- [ ] Define transformation-version compatibility for persisted journal entries
      before production deployment establishes a schema upgrade boundary.
- [ ] Extend beyond the basic matrix only with a bounded grammar and proof that
      unsupported variants remain `translation_pending`, execute no target SQL,
      leave the checkpoint unchanged, and cannot be overtaken.

## Product exclusions

Implementation gaps belong in the coverage matrix and known gaps above. Missing
basic DDL support must not be described as a product exclusion. An unsupported
statement remains a runtime barrier until its semantics are implemented and
verified; that safety behavior does not remove the requirement to support it.

- Manual target-SQL authoring or operator resolution as a CDC fallback.
- Index-only automatic replay as the target DDL architecture.
- Silently dropping, weakening, or approximating parsed DDL clauses.
- Cross-schema mutation outside the configured application schema.
- Detecting or reconciling preexisting source/target schema differences,
  including column type, charset, collation, defaults, or existing indexes.
- Detecting or repairing preexisting source/target data differences, including
  duplicate target rows before `ADD UNIQUE KEY` execution.
- Treating target execution failure caused by schema/data drift as unsupported
  translation; those failures remain observable recovery/reconciliation blocks.
- Coordinate-anchored historical source semantic lineage reconstruction or a
  durable source-model head in the current cycle. Events needing that history
  remain `translation_pending` rather than guessed from current source or target
  state.
