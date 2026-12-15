# DDL Resolution Runbook

The event handler uses one durable DDL control plane:
`cdc.ddl_replay_journal`. Unsupported DDL never routes through a manual ledger.

Automatic admission, runtime barriers, and proof levels are maintained in the
[DDL transformation matrix](specs/ddl-transformation.md#basic-common-ddl-expansion).
Native MariaDB/MySQL replay harnesses prove bounded column and table-lifecycle
slices, including crash/restart reconciliation. Code `81fde02` is deployed after
the runtime image gate (11 checks, zero qualifying HIGH/CRITICAL scan findings) and Flux
rollout confirmation; the live sample passed with no pod restarts or quarantines.
The matrix distinguishes that proof
from unmodeled forms, which remain runtime barriers. Historical details
below describe additional narrow slices, including
strict named, unqualified, visible,
non-unique secondary BTREE `CREATE INDEX`/`DROP INDEX` with complete parsed
metadata and no FK dependency; the production-observed unqualified multi-clause
`ALTER TABLE` form with general `ADD COLUMN` under the exact unquoted type grammar
`CHAR(canonical decimal length 1..255)`, `VARCHAR(positive canonical decimal length)`,
`DATETIME`, signed `TINYINT(1)`, `TINYINT(1) UNSIGNED`, `SMALLINT UNSIGNED`, or `FLOAT UNSIGNED`; plus the exact
`content_sections_events_raw` two-column `ADD COLUMN IF NOT EXISTS ... TIMESTAMP
NULL DEFAULT NULL COMMENT ..., ALGORITHM=INSTANT` recovery shape. Quoted type
keywords, quoted character-type lengths, quoted `UNSIGNED` forms, `DATETIME`
precision, noncanonical `TINYINT` display widths, `SMALLINT` display width, `FLOAT` parameters, and every other guarded
`TIMESTAMP` or algorithm variant are rejected. Modeled ADD COLUMN clauses admit
ordinary block and inline line comments; executable/version comments and optimizer
hints remain rejected. The observed `NULL` or `NOT NULL`, `DEFAULT NULL` or
`DEFAULT 0`, `COMMENT`, and `AFTER` options, named composite `ADD KEY`,
MariaDB-syntax `ADD INDEX` normalized to the same AST, or `ADD UNIQUE KEY` clauses
are admitted. Signed `TINYINT(1) NOT NULL DEFAULT 0` renders as MySQL `TINYINT NOT
NULL DEFAULT 0`, preserving the signed `-128..127` range; its `UNSIGNED` variant
remains `TINYINT UNSIGNED`. Multiple admitted clauses render in source order as deterministic MySQL
8 SQL; source `ADD INDEX` emits as target `ADD KEY`. The slice also admits
`DROP COLUMN IF EXISTS`
with ASCII-case-insensitive target matching, one emitted drop per matched target spelling, and absent or repeated case-variant no-ops; the source-only
`CREATE PROCEDURE` statements matching either private exact hash for the exact
routine identity `apply_release_move_purchase_repair`; public documentation
omits raw production procedure bodies, `DEFINER` hosts, and event coordinates;
the generic exact
unqualified, unquoted `DROP PROCEDURE IF EXISTS <identifier>` form; and the
exact unqualified, unquoted plain `DROP PROCEDURE apply_release_move_purchase_repair`
form; plus the existing `ALTER TABLE ... RENAME COLUMN IF EXISTS ...` translator
slice. The source-only CREATE admission occurs before generic
qualified-identifier rejection because the admitted statement contains qualified
tokens. Every other body, name, qualified, quoted, commented,
other plain-name, or routine DDL variant remains unsupported. The two admitted
source bodies are tracked as exact fixtures at
`fixtures/ddl/create-apply-release-move-purchase-repair.sql` and
`fixtures/ddl/create-apply-release-move-purchase-repair-95.sql`; adding a
comment or changing any body text changes the hash and remains rejected.
Every other DDL form enters the same journal as `translation_pending`; no operator-authored
target SQL is accepted as a resolution path.

### MariaDB Query events without an end position

For a zero-ended Query immediately following a physical MariaDB GTID from the
same server, the GTID's nonzero end is the Query's start. Both events must
have nonzero timestamps, no artificial flag, and a length of at least 19 bytes.
The GTID must start at or after byte 4. Add the Query's length with checked
arithmetic. Never use a fake Rotate, a resent Format Description, or lengths
inferred from omitted row annotations as an anchor.
If the position is not proven, stop before writing a journal row.

A zero-ended `CREATE TABLE` that may affect the configured source schema is
not executed as standalone DDL. Other zero-ended DDL blocks without writing a
journal row. A position does not prove that a Query is standalone DDL: a grouped
CREATE can be followed by row events and an XID. The automatic replicated CTAS
path below admits only a fully validated group and checkpoints at its XID; if
that path cannot prove the whole group, keep the DDL barrier and do not change
the target.

For an existing `0:0` pending row, `CDC_APPROVED_DDL_POSITION_REPAIR` permits a
position-only startup attempt. Its value is
`<sha256(journal source identity)>:<file>:<checkpoint>:<start>:<end>:<sha256(raw Query)>`.
The journal source identity includes `#server-id=<id>`. Under the ordinary stream
lease, read only the startup Rotate, resent Format Description, checkpoint GTID,
and immediately following Query. Compare the real range and exact statement with
both the approval and the immutable legacy journal row. Insert or confirm one
`translation_pending` row at the correct range and stop. The original row stays
unchanged; neither row authorizes table replay or checkpoint advancement. An
absent or mismatched approval does not change journal state.

### Automatic replicated `CREATE TABLE ... SELECT` group

This path needs no operator approval and writes the materialized source rows to
the target. It uses a CTAS-only CREATE parser surface for one modeled,
unqualified `CREATE TABLE` definition in the configured source schema. That
surface permits the observed keyless definition with no table-options tail;
the shared standalone CREATE grammar still requires its modeled primary key
and `ENGINE=InnoDB` tail. The target destination must be absent from the fenced target
pre-state, one matching `Table_map`, inserts for that table only, and the
physical XID that ends the group. Validate every event, table identity, column
type family, nullability, per-type metadata, row-cell type, flag, and boundary
before target DDL or row changes. A `CHAR`/`VARCHAR` column needs an explicit
source charset or collation so the table-map byte width can be proven; otherwise
block the group. Persist the CTAS parser marker and source SQL mode in evidence
so restart observation and expected-state checks reparse the statement in the
same CTAS-only mode. Reject other table maps,
updates, deletes, unexpected events, malformed positions, and an XID that does
not end the captured group. Never execute the source Query SQL; execute only the
SQL produced by the DDL translator.

For a CREATE definition with a primary key, the target CREATE is an
implicit-commit boundary. After it succeeds, journal evidence records the
expected target definition. If the process restarts before the row transaction
commits, require that exact definition and an empty target table, then replay
the buffered inserts. Apply the rows and journal-to-checkpoint transition in
the target transaction; persist the source checkpoint only at the group's XID
end. A target CREATE error leaves the journal `prepared` with unchanged
evidence and returns an error. On restart, an absent target is retried; an exact
empty table matching the expected post-state resumes row replay.

For a validated keyless CREATE, record source-only evidence with
`generated_sql = NULL`, and require the target table to be absent in the
captured pre-state and expected post-state. Do not create the target or apply
the group's rows. Transition the journal and checkpoint at the XID in one
target transaction. This source-only resolution does not create an ongoing
table exclusion: a later row event for that absent table reaches normal row
application and fails as a target error. Keyless UPDATE/DELETE handling remains
blocked by the existing group validator.

A replay can recover a keyless CTAS row prepared by an older image, whose
`generated_sql` contains a translated CREATE. It must match the full journal
identity, raw SQL, and positions; the saved SQL must parse as a keyless CREATE
for the same table; and the target must still match the recorded absent
pre-state. Recovery changes `prepared` to `blocked` with the old evidence
unchanged when needed, then changes `blocked` to `applied` with source-only
evidence (`generated_sql = NULL`, absent pre-state and expected post-state).
The normal XID transaction changes `applied` to `checkpointed` and saves the
checkpoint at the XID end atomically. Any identity, evidence, or target mismatch
fails closed and keeps the barrier. This uses the existing journal guard; do not
edit the journal or checkpoint by hand.

### Approved source-only CREATE group

`CDC_APPROVED_SOURCE_ONLY_CREATE_GROUP` is an operator-approved JSON object
with `position` (the original exact position approval string), `table`,
`write_events`, `annotation_bytes`, and `xid_end`. Derive `annotation_bytes`
from the source file's `Annotate_rows` and next physical event, not a guess from
the wire: current dump flags omit this annotation. Row-format MariaDB logs a
`CREATE TABLE … AS SELECT` as a materialized `CREATE TABLE` and subsequent
row events, so the Query itself need not contain `SELECT`. The checked physical lengths
and real XID header must agree with the approved end. A second table, unexpected
packet, wrong number of writes, or bad boundary blocks without changing the target.

The stream holds its normal lease. It requires the original and corrected
pending barriers and no other unresolved barrier before the XID. It writes no
backup DDL or data. Both journal records retain source-only evidence with no
generated SQL and transition atomically with the XID checkpoint. Normal replay
then starts from that durable XID; a restart does not repeat the finished group.
Remove the approval after verified production replay. It does not exclude other
transactions for this or any other table. Never edit the journal or checkpoint
by hand.

### Current common-operation constraints

For source `ALTER TABLE t ALTER COLUMN body SET DEFAULT '{}'` on `TEXT` or
`MEDIUMTEXT`, MySQL 8.4 rejects the direct expression form
`ALTER COLUMN body SET DEFAULT (_utf8mb4'{}')` with error 1101. The translator
uses one target-derived `MODIFY COLUMN` definition instead, retaining type,
nullability, character set, collation, comment, and position while rendering
the expression default. It requires an ordinary existing column with fully
modeled attributes; there is no fallback execution path. This workaround is
retired only when a real-engine probe proves direct expression `SET DEFAULT`
works with the required metadata preservation.

An admitted `ALTER TABLE t ADD COLUMN c ..., ALTER COLUMN c SET/DROP DEFAULT
...` folds into one atomic target `ADD COLUMN` carrying MariaDB's final default;
it is not split into ordered target DDL. MariaDB resolves that final default
before backfilling rows. Native `/tmp/cdc-context-fold-harness3.log` proves all four folds:
TEXT, integer, NOT NULL VARCHAR default removal, and nullable TEXT default
removal; it verifies source/target old rows, future inserts, and restart. For nullable default removal, ordinary scalar target
SQL uses `SET DEFAULT NULL`; nullable TEXT uses the complete target-derived
`MODIFY COLUMN` definition because direct omission is forbidden and `SET DEFAULT
NULL` hits MySQL error 1101. Unmodeled combinations remain
`translation_pending` barriers.

Source DDL literal decoding captures tag-1 `SQL_MODE` as immutable context and
decodes currently modeled strings under standard escaping or
`NO_BACKSLASH_ESCAPES`. Missing, malformed, unsupported, or replay-mismatched
required context blocks before target SQL; known target mode controls rendering.
Native `/tmp/cdc-context-mode-harness-final.log` proves canonical metadata,
exact bytes, raw identity, source-mode evidence, and restart, including standard
and `NO_BACKSLASH_ESCAPES` controls, odd trailing backslashes, dotted literals,
and leading comments. This does not claim all source SQL modes,
Unicode/charset expansion, or identifier forms.

For lifecycle DDL, ordinary leading or trailing comments are inert syntax; This
includes MariaDB's server-rewritten trailing `DROP TABLE \`name\` /* generated by
server */` form, whose identifier is normalized into deterministic target SQL.
Executable/version comments and optimizer hints remain blocked. Real lifecycle
replay covers rename with generated/named and inbound/self foreign keys, indexes,
and triggers; truncate row clearing/auto-increment reset and restart; drop and
restart; and absent `IF EXISTS` no-op followed by DML. Target inventory
initializes `SET SESSION information_schema_stats_expiry=0`: cached
`AUTO_INCREMENT` metadata can survive `TRUNCATE` and a stream restart, while
uncached engine metadata is required for restart reconciliation.

A plain unqualified single-table DROP can also resolve as a no-op when the
fenced target inventory proves absence and the journal proves an earlier
checkpointed source-only keyless CTAS CREATE for the exact name, with no later
possible target creation or rename to that name. The DROP records the CREATE
coordinate and no target SQL. Restart promotes an existing `translation_pending`
DROP automatically when this proof succeeds; do not edit the journal or
checkpoint. See the [DROP contract](specs/ddl-transformation.md#drop-of-a-source-only-ctas-table).

### Historical `CREATE TABLE` charset context

The basic-matrix type/definition coverage is specified once in the
[DDL transformation contract](specs/ddl-transformation.md#basic-common-ddl-expansion).
This section records historical charset evidence and observed extensions; its
narrower type exclusions do not reduce the matrix.

The shared observed `CREATE TABLE` grammar is the sole generic CREATE parser;
the former fixture/table-specific parser was deleted. The legacy exact-hash
`assistant_reply_reports` no-op admission remains a separate bounded exception.
The shared grammar admits the basic matrix and separately listed observed
extensions. It uses the event AST, so a historical `VARCHAR(80)` remains
`VARCHAR(80)` even if the current source table is later `VARCHAR(128)`.

When a CREATE supplies `DEFAULT CHARSET=utf8mb4` but omits `COLLATE`, runtime
decodes MariaDB QueryEvent `Q_CHARACTER_SET_COLLATIONS` and resolves the
historical utf8mb4 collation through the source collation-ID catalog before
rendering explicit MySQL-compatible SQL. Missing, malformed, or unsupported
context fails closed. When both table charset and collation are omitted, MariaDB
CREATE-in-database semantics resolve them from stable target-database defaults;
runtime captures those defaults twice around the fenced target pre-state, rejects
changes during capture, and records `inherited_database_defaults` in canonical
evidence. It does not query an unfenced source head or require a source-coordinate
charset/default fence. Source/target default drift remains out of scope. The
target table must be absent. An existing target `CREATE TABLE IF NOT EXISTS` is
not a converged no-op in this slice.

The basic DDL matrix is the source of truth for current capability and proof.
Unsupported CREATE statements remain `translation_pending`; their journal row,
coordinate, and checkpoint must not be edited manually. For the bounded stored
`IF` with a column result, see the [CREATE contract](specs/ddl-transformation.md#current-implemented-slice).
The local fixture exercises the normal CREATE journal path and the structured
INSERT and UPDATE paths. Use the CREATE parser error in the stream log to
diagnose an unsupported expression; the durable pending marker is unchanged.

For the subsequent `pass_it_on_posts` ALTER, the same marker meant the ALTER
parser rejected ordinary interior comments in combination with an explicit
algorithm. The refusal happened before a target schema read or SQL execution.
The [bounded INSTANT ADD contract](specs/ddl-transformation.md#current-implemented-slice)
now admits that combination without relaxing any algorithm or guard. Do not
strip or substitute `ALGORITHM=INSTANT` to recover the event.

The `comics_assets_files.nsfw_score` ALTER at `mysqld-bin.003816:581119478`
had the same marker because the shared column-type parser rejected
`decimal(5,4) unsigned` (`unsupported column type qualifier unsigned`); the
`ALGORITHM=INSTANT`, multiline `COMMENT`, and `AFTER` parts were already
modeled. The [DECIMAL UNSIGNED contract](specs/ddl-transformation.md#current-implemented-slice)
now keeps `UNSIGNED` in target SQL. The existing `translation_pending` row is
promoted automatically when the new image reprocesses the event.

### Row-binlog `CREATE TABLE ... SELECT` recovery

The automatic replicated CTAS contract, full-group validation, restart behavior,
and focused test proof are documented in the [DDL transformation contract](specs/ddl-transformation.md#generic-replicated-ctas-group). Ordinary row replay still requires primary-key metadata and values; only the validated CTAS group path can insert into its newly created keyless destination.

### Curated-strip persisted-pending replay harnesses

`curated-strip-create-pending-replay` and
`curated-strip-slides-create-pending-replay` each require an explicit
`--old-binary` that predates the admitted translation; neither runs by default.
They prove a real `translation_pending` row is promoted without identity change.
The first covers `DECIMAL(4,3) DEFAULT 0.650`, omitted-default inserts, and
later decimal DML. The second covers the bounded named single-column same-schema
foreign key, its explicit supporting index, `ON DELETE CASCADE`, implicit update
`RESTRICT`, later child DML, orphan rejection, and cascade behavior.

### Source-layout JSON persisted-pending replay harness

`source-layout-json-pending-replay` requires an explicit `--old-binary` before
nullable JSON ADD support and is excluded from default scenarios. Its optional
`--failed-binary` exercises the September 22, 2026 legacy generated-SQL failure:
MariaDB allows the same CHECK name on separate tables, while MySQL requires
schema-wide uniqueness. The corrected renderer emits an anonymous enforced
`JSON_VALID` CHECK, whose table-specific name is deliberately not part of the
semantic contract. The scenario covers pending → prepared → blocked recovery,
divergent-prestate rejection, post-DDL crash/restart, journal identity, both
migration tables, alias metadata, SQL NULL distinct from JSON `null`, exact JSON
bytes, later DML, invalid-JSON rejection, and guarded converged no-ops. This
document does not claim a completed run or live recovery proof.

### Exact production ALTER recovery target

The active recovery target is the exact source event at
`mysqld-bin.002893:7899326-7899792`:

```sql
ALTER TABLE `content_sections_events_raw`
    ADD COLUMN IF NOT EXISTS `direct_seen_at` timestamp NULL DEFAULT NULL
        COMMENT 'When CmsEventsBufferManager (direct write) first saw this event',
    ADD COLUMN IF NOT EXISTS `sync_seen_at` timestamp NULL DEFAULT NULL
        COMMENT 'When ContentSectionsEventSyncService (Mixpanel Export) first saw it',
    ALGORITHM=INSTANT
```

Admission is limited to this table, the two ordered column identities and exact
comments, nullable `TIMESTAMP DEFAULT NULL`, both source `IF NOT EXISTS` guards,
and the final `ALGORITHM=INSTANT` option. The guards are modeled but not emitted:
MySQL 8 target SQL is one unguarded, atomic two-column ALTER after fenced pre-state
proves both columns absent. When both exact columns are present, normal converged-
state suppression records a proven no-op. Partial presence or any divergent
column definition blocks before target execution. `ALGORITHM=INPLACE` and every
other table, column, comment, type, clause count/order, or algorithm variant remain
`translation_pending`; they execute no target SQL and do not advance the
checkpoint. The runtime records or preserves the durable journal barrier; no
manual journal or checkpoint edit is required.

The stream does not create or repair control-plane objects. Bootstrap must run
with admin/resolver credentials while the stream is stopped:

```bash
mariadb --defaults-extra-file=/path/admin.cnf < docs/ddl-control-plane-bootstrap.sql
mariadb --defaults-extra-file=/path/admin.cnf < docs/ddl-replay-journal-bootstrap.sql
```

The contract provisions checkpoint, historical row-conflict, and automatic DDL
journal objects. Live stream startup validates only checkpoint and DDL-journal
state; row-conflict objects remain independent evidence storage.

Before deploying the independent-ledger stream against an account provisioned by
the older contract, run `docs/live-stream-runtime-grants-migration-20260818.sql`
with target admin credentials. It revokes only obsolete `cdc_stream` access to
`cdc.row_conflicts`, its inventory procedure, and `cdc.table_sync_runs`; it does
not delete historical objects or resolver access.

For an existing populated `cdc.row_conflicts` table, run
`docs/row-conflicts-source-row-identity-migration.sql` once with stream and repair
writers stopped, before startup validation. Fresh installations use the bootstrap
file directly. This supported transition adds the generated source-row identity
and lookup index; obsolete development migrations are still deleted rather than
maintained as compatibility paths.

## Startup/bootstrap validation boundary

Bootstrap and startup validate live external administrative state once, before
source replication: journal/checkpoint columns, keys, checks, guards, the DDL
journal trigger-inventory procedure call result, and the single-writer `GET_LOCK`
prerequisite. Startup does not inspect effective grants or query `SHOW GRANTS`;
authorization failures surface from the operation that requires the privilege.
Independent conflict-ledger state is not a live startup dependency.
Admin/resolver bootstrap separately reviews its objects. A live-contract mismatch
is deployment drift and fails fast. Runtime does not create or repair that state.

Binlog DDL is untrusted source input and is classified per event against the
admission policy. After translation, CDC-generated SQL is trusted internal
program behavior. Event handling executes known internal operations, performs
only event-specific state/evidence checks, and surfaces database errors. It does
not maintain a grant/control-plane allowlist.

The removed manual ledger is absent from runtime, configuration, startup
validation, bootstrap, grants, and harness behavior.

## Automatic journal state machine

The expected journal row is:

```text
(source_identity, source_server_id, binlog_file, event_start_position,
 event_end_position, schema_name, raw_sql, transformation_version, generated_sql,
 canonical_ast, pre_state, expected_post_state, status)
```

The allowed transitions are:

```text
translation_pending -> prepared -> applied -> checkpointed
prepared -> blocked
```

### Translator unavailable

When an event has no available translator, the stream flushes earlier grouped
DML and inserts one immutable journal row containing the exact source identity,
coordinates, schema, and raw SQL. It stores:

- `status = 'translation_pending'`;
- `transformation_version = 'translator-unavailable'`;
- `generated_sql = NULL`;
- empty canonical AST, pre-state, and expected post-state evidence.

The event-end checkpoint does not advance. The earliest
`translation_pending`, `prepared`, or `blocked` row for the source identity is a
startup barrier, so later source coordinates cannot overtake it. Once the
journal barrier is durable, the live reconnect loop retries the same source
coordinate in-process indefinitely without consuming the ordinary transport
retry budget. It does not skip the event, advance the checkpoint, or execute raw
source SQL.

### Translator becomes available

Reprocess the same source event. The stream captures a fenced target pre-state
and the canonical AST, derives the expected post-state by applying that AST to
the pre-state, and promotes the existing `translation_pending` row exactly once
to `prepared`. For the implemented production ALTER slice, this derivation is
purely target-pre-state-plus-event-AST; historical replay does not require a live
source snapshot or source head at the event coordinate. For the identity-scoped source-only procedure CREATE, target evidence must prove
the routine is absent before and after capture; it executes no target SQL and
records `generated_sql = NULL`. Identity/header admission precedes the
qualification bypass. For either admitted procedure DROP form, target-local
routine pre/post evidence determines whether to emit the quoted target procedure
name or record a proven no-op. The promotion fills immutable transformation evidence. It then executes the generated MySQL SQL,
or records a proven no-op with `generated_sql = NULL`, validates the complete
affected target state, marks `applied`, and atomically checkpoints the event. The
admitted CREATE bodies are never executed: ROW/FULL effects replicate only through
subsequent source events in source order.

No operator-authored target SQL, `resolution_note`, or manual status transition
is part of this flow. An existing `translation_pending` row for the exact
procedure event is promoted automatically; no replacement journal row is
created.

### Exact `assistant_reply_reports` CREATE convergence recovery

The exact production `assistant_reply_reports` CREATE event has a bounded
convergence recovery, not generic `CREATE TABLE` support. Before retrying its
barrier, an operator must provision the target table out of band from the
recorded source definition; the CDC runtime never executes this CREATE. Replay
then admits only the exact raw-event hash, fences a stable current source
inventory, and requires complete equality of the source and target table,
indexes, and foreign-key metadata. A successful equality proof records a
proven no-op (`generated_sql = NULL`) and advances through the normal journal
and checkpoint sequence. A changed statement, absent target, moving source
fence, or semantic mismatch remains `translation_pending` with no checkpoint
advance. Do not clear the barrier with operator-authored SQL or a manual journal
status change.

### Identity-scoped source-only CREATE PROCEDURE

The source-only `CREATE PROCEDURE` form is admitted only when the complete
statement matches one of two recorded hashes for unqualified routine identity
`apply_release_move_purchase_repair`. The exact admitted bodies are the two
tracked DDL fixtures named above. Admission is exact-statement scoped, not
generalized procedure grammar. Qualified tokens are allowed only after this
admission. Target evidence must prove the routine absent
before and after capture; a present target procedure fails closed. The target
receives no CREATE, the body never runs, and later source ROW/FULL events carry
any data changes in source order. Any existing `translation_pending` row for an
admitted event is promoted automatically; no operator SQL or replacement journal
row is used. Every other body, name, and routine DDL remains
`translation_pending`.

### Procedure DROP proof

Two routine-drop forms are admitted. The generic form is exact unqualified,
unquoted `DROP PROCEDURE IF EXISTS <identifier>`. The additional plain form is
only exact unqualified, unquoted `DROP PROCEDURE apply_release_move_purchase_repair`.
Target-local routine inventory determines the operation: an existing target
routine emits deterministic MySQL `DROP PROCEDURE` with the target inventory
spelling backtick-quoted; an absent routine emits no target SQL as a proven
no-op. Qualified, quoted, commented, and other plain-name forms remain
`translation_pending` barriers with no target execution or checkpoint advance.

### Exact DROP PROCEDURE IF EXISTS proof

The generic routine-drop form is exact unqualified, unquoted
`DROP PROCEDURE IF EXISTS <identifier>`, with no comments and an optional
semicolon. Target-local routine inventory is the evidence source. When the named
procedure exists, the translator emits deterministic MySQL `DROP PROCEDURE`
with the target name backtick-quoted, using the target inventory spelling. When
it is absent, it emits no target SQL and records the expected routine state as
absent, which is a proven no-op.

The additional plain routine-drop form is exact unqualified, unquoted
`DROP PROCEDURE apply_release_move_purchase_repair`, without `IF EXISTS`.
Target-local routine inventory determines the same deterministic drop versus
proven no-op. Qualified, quoted, commented, and other plain-name variants remain
`translation_pending` barriers with no target execution or checkpoint advance.

### Production ALTER proof

The real MariaDB 11.4/MySQL 8.0 harness scenario `production-alter-table`
replays five source ALTER events. It verifies `VARCHAR(64)`, `DATETIME`, and
`SMALLINT UNSIGNED` column metadata, comments and placement, named composite
non-unique and unique BTREE indexes, duplicate-row rejection parity, translated
column removal and its absent-column no-op, five `checkpointed` journal rows with transformation evidence/version, and the final
stream checkpoint. Focused parser and structured-stream replay tests cover the
production `FLOAT UNSIGNED NOT NULL DEFAULT 0` form. A neighboring unique-prefix
option remains `translation_pending` with no target index and no checkpoint
advancement. Targeted unit and structured-stream tests also cover the exact
`releases` `idx_downloads_sort` DROP/ADD rebuild with directional key parts and
`ALGORITHM=INPLACE, LOCK=NONE`. The green `curated-strip-sale-alter-pending-replay`,
`basic-scalar-create-add-pending-replay`, and
`basic-column-operations-pending-replay` scenarios add bounded real
MariaDB/MySQL pending-row promotion, crash/restart, metadata/defaults, and
following-DML proof for the common matrix. Deployment and final integration gates
remain pending; this does not establish full `ALTER TABLE`, a complete
compatibility matrix, deployment, or live recovery.

## Transformation/evidence failure

Translation failure and evidence-capture failure use the same
`translation_pending` journal insert and no-overtake barrier. Retry only by
reprocessing the same source event after the required translator/evidence code is
available. Do not create a second row or edit sentinel/evidence fields manually.

### Crash after preparation

A restart never blindly re-executes a `prepared` DDL. Reconciliation can finalize
only when observed target state exactly equals a unique expected post-state and
differs from the recorded pre-state. Observed pre-state, both/neither states,
mixed/unavailable proof, or any mismatch transitions the row to `blocked` and
halts progress at that source coordinate. The durable block keeps the process
alive while the reconnect loop retries in-process without consuming the ordinary
transport retry budget. Target-binlog receipt is unavailable; this is semantic
proof only.

### Journal inspection

```sql
SELECT
    source_identity,
    source_server_id,
    binlog_file,
    event_start_position,
    event_end_position,
    schema_name,
    raw_sql,
    transformation_version,
    generated_sql,
    canonical_ast,
    pre_state,
    expected_post_state,
    status,
    created_at,
    updated_at
FROM cdc.ddl_replay_journal
WHERE status IN ('translation_pending', 'prepared', 'blocked')
ORDER BY binlog_file, event_start_position;
```

Treat every returned row as a replication and cutover blocker. Inspect the
immutable evidence and target state. Do not apply an operator-authored SQL
statement or mutate the journal to bypass the barrier. A `translation_pending`
row is cleared only by translator code becoming available and automatic
promotion; a `blocked` row requires an explicitly reviewed product/operations
resolution outside this runtime slice, except the UCA-1400 CREATE TABLE form
described below. Until that resolution is proven, the
process remains alive at the unchanged checkpoint and retries the barrier; it
never skips the source event or falls back to raw SQL.

### Blocked CREATE TABLE with a UCA-1400 collation

One `blocked` form recovers automatically. Its recorded `generated_sql` is a
modeled CREATE TABLE that names a MariaDB-only UCA-1400 collation, which MySQL 8
rejects (ERROR 1273), so that SQL cannot have created the table. The runtime
rebuilds the corrected SQL and expected post-state from the raw statement and
the recorded `source_schema_defaults` only, with no source read, and admits the
row only when the recorded SQL differs from the corrected SQL in exactly its
parsed UCA-1400 `COLLATE` clauses. When the target
still equals the recorded pre-state (CREATE TABLE is atomic), it runs the
corrected SQL and requires the corrected post-state. When the target already
equals the corrected post-state (a restart after that CREATE), it runs nothing.
Both cases store the corrected evidence through the `blocked` → `applied`
recovery and checkpoint. Any other target state stays `blocked`.

Explicit MariaDB UCA-1400 table or column collations render as their MySQL 8
equivalents (`utf8mb4_uca1400_ai_ci` → `utf8mb4_0900_ai_ci`), the same mapping
the resolved source defaults use.

## Runtime grant contract

Required live-stream control-plane scopes are separate from the application-schema
grant:

- global `USAGE` only;
- `SELECT, INSERT, UPDATE` on `cdc.stream_checkpoint`;
- `SELECT, INSERT, UPDATE` on `cdc.ddl_replay_journal`;
- `EXECUTE` only on the exact definer-safe
  `cdc.ddl_replay_journal_trigger_inventory` procedure.

The historical `cdc.row_conflicts` table and
`cdc.row_conflicts_trigger_inventory` procedure remain available to the
independent evidence/resolution workflow, but the live stream has no grants on
them and does not validate them at startup. Accounts provisioned under the old
contract must first run
`docs/live-stream-runtime-grants-migration-20260818.sql` with target admin
credentials before deploying the new image. That one-time migration revokes
only obsolete live-stream access; it does not delete historical ledger objects
or alter resolver access.

Reject control-plane/global/admin mutation, `ALL`, `GRANT OPTION`, `PROXY`,
roles, broad `cdc.*`, historical sync-progress access, and conflict-ledger
access. The startup/bootstrap validator fails before source streaming when the
live tables, guards, journal procedure, or effective exact grant is missing or
widened. Application-schema privileges remain a separate reviewed bootstrap
contract. Runtime calls only the DDL-journal inventory procedure during startup
validation and does not rerun grant policy validation during event handling.

## Monitoring and bounded stops

A bounded stream uses an inclusive event-end stop position. It dispatches and
checkpoints the event whose `end_log_pos` equals `--stop-position`, then exits.
A stop inside an event or open row transaction, or a stop not reached before EOF,
fails explicitly rather than partially applying a transaction.

## Unchecked gates

- [ ] Real-MySQL bootstrap/schema/guard/routine/grant validation.
- [ ] Process crash after prepare, apply, and transactional checkpoint transition.
- [ ] Qualifier/comment/ANSI_QUOTES/incomplete-form integration matrix.
- [ ] Recurring conflict-to-repair scheduling and live convergence proof; the
      durable observation ledger and FK-aware phased repair are wired and covered
      by the Docker harness.

## Retired manual ledger

The manual ledger is absent from runtime, configuration, bootstrap, grants,
harness behavior, and tests. It must not be recreated or used to provision,
grant, or clear a production DDL barrier.
