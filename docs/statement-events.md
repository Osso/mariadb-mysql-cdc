# Statement Events

Offline MariaDB `MIXED` fixtures can emit statement events. Production
`stream-binlog` preflights `binlog_format=ROW` and `binlog_row_image=FULL`; any
statement DML QueryEvent is a contract violation.

## Replay policy

Statement DML is never replayed in the production stream. The removed
`apply-binlog` text path is not a supported health check. For statement events
that reach the shared `StatementApplier`, normalization is classification-only:
`Replay` executes the exact source `event.sql`, preserving comments, outer
whitespace, trailing semicolons, line endings, and other source components;
`Skip` and quarantine decisions remain based on the normalized copy. The current
strip, skip, normalization, rejection, and process-lifecycle behavior is
cataloged in the [query preservation audit](query-preservation-audit.md).

Automatic DDL admission has the bounded slices in the authoritative
[DDL transformation matrix](specs/ddl-transformation.md#basic-common-ddl-expansion),
including required `CHANGE [COLUMN]`, `FIRST`/`AFTER`, literal `ALTER COLUMN
SET/DROP DEFAULT`, strict single-table `DROP [IF EXISTS]`, atomic ordered-pair `RENAME`,
and `TRUNCATE [TABLE]` operations. Native MariaDB/MySQL replay harnesses prove
bounded column and table-lifecycle slices, including crash/restart
reconciliation. The historical `81fde02` deployment followed the runtime image gate (11
findings, zero HIGH/CRITICAL scan findings) and Flux rollout confirmation; the
live sample passed with no pod restarts or quarantines. Source literals use
immutable tag-1 `SQL_MODE` context for
standard and
`NO_BACKSLASH_ESCAPES` decoding; absent, malformed, unsupported, or
replay-mismatched required context blocks. Admitted same-event `ADD COLUMN` plus
`ALTER COLUMN SET/DROP DEFAULT` folds into one atomic target ADD with MariaDB's
final default. These claims are limited to current source SQL-mode literal
features and admitted AST forms; unsupported forms remain runtime barriers.
The intended atomic unqualified multi-pair `RENAME TABLE` contract is described
in the [multi-pair matrix](specs/ddl-transformation.md#atomic-multi-pair-table-rename-contract).
Its implementation, tests, and deployment are not established by the historical
single-pair proof above. Other unsupported forms remain blocked.

Additional historical slices:

- explicitly named, unqualified, visible, non-unique secondary BTREE `CREATE
  INDEX` or `DROP INDEX` whose key parts and options are completely modeled and
  whose FK dependency is disproven from the fenced target inventory;
- the production-observed unqualified multi-clause `ALTER TABLE` form with
  `ADD COLUMN` under the exact unquoted type grammar
  `VARCHAR(positive canonical decimal length)`, `DATETIME`, `SMALLINT UNSIGNED`,
  `FLOAT UNSIGNED`, `DATETIME(6)`, `TEXT`/`MEDIUMTEXT`, or nullable `JSON
  DEFAULT NULL`; quoted type keywords,
  quoted `VARCHAR` lengths, and quoted `UNSIGNED` forms are rejected, as are other
  `DATETIME` precisions, `SMALLINT` display width, and `FLOAT` parameters. The
  observed `NULL` or `NOT NULL`, `DEFAULT NULL` or `DEFAULT 0`, `COMMENT`, and
  `AFTER` options; `CHAR`/`VARCHAR` `NOT NULL DEFAULT '<literal>'`; a TEXT `NOT
  NULL DEFAULT '<literal>'` rendered as the MySQL 8 expression default
  `(_utf8mb4'<literal>')`; nullable JSON is rendered as MariaDB's validated
  `LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin` alias with an enforced
  `JSON_VALID` CHECK rather than native MySQL JSON. The CHECK is anonymous in
  generated MySQL so MySQL assigns a table-specific name; semantic validation
  matches its exact expression and enforcement, not its generated name. `CHAR(n) CHARACTER
  SET <charset> COLLATE <collation>`;
  named composite `ADD KEY`, MariaDB-syntax `ADD INDEX` normalized to the same
  AST, or `ADD UNIQUE KEY` clauses; `ADD COLUMN IF NOT EXISTS` and `ADD INDEX IF
  NOT EXISTS` guards, executed unguarded when every guarded object is absent and
  proven a no-op when every one exists exactly; and `ADD CONSTRAINT <name> CHECK
  (...)` under the bounded CHECK grammar in
  [the DDL transformation spec](specs/ddl-transformation.md). Multiple admitted clauses are rendered in source order
  as deterministic MySQL 8 SQL; source `ADD INDEX` is emitted as target `ADD
  KEY`. One exact `releases` index-rebuild form also admits `DROP INDEX
  idx_downloads_sort`, the observed eight-part replacement with `published_time
  DESC`, `comic_id ASC`, and `id ASC`, then `ALGORITHM=INPLACE, LOCK=NONE`.
  It preserves typed clauses, key-part direction, and options; every variation
  remains a translation boundary. The slice also admits `DROP COLUMN IF EXISTS`
  with ASCII-case-insensitive target matching, one emitted drop per matched target
  spelling, and absent or repeated case-variant no-ops; this path records a
  canonical typed clause AST,
  emits deterministic MySQL 8 SQL, and derives expected post-state from fenced
  target pre-state plus the event AST without requiring the historical source
  head. The exact production event at
  `mysqld-bin.002778:750897987-750898224`, whose raw SQL SHA-256 is
  `ea9f789b158dca0146715bafe9f2712b5945b9c6626411b382347e60e52eb85f`, is
  admitted when this otherwise-supported ALTER has exactly one leading ordinary
  MySQL `-- ` line comment. The renderer strips that comment for parsing and
  prepends its exact source prefix, including the source line ending, to the
  generated SQL. Embedded comments, executable/version comments, optimizer
  hints, and unsupported interior comment forms remain rejected; and
- the bounded observed `CREATE TABLE IF NOT EXISTS` grammar with ordinary
  leading block comments and inline `--` comments; `MEDIUMINT`, `SMALLINT`, and
  `TINYINT UNSIGNED`; canonical `VARCHAR(n)`; exactly `DECIMAL(4,3)` with
  exact-scale `NOT NULL DEFAULT <digits>.<three digits>` values; named
  single-column same-schema foreign keys with an explicit supporting index,
  `ON DELETE CASCADE`, and implicit update `RESTRICT`; `TIMESTAMP NOT NULL
  DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP`;
  a composite primary key; named composite ordinary keys; `ENGINE=InnoDB`; and
  `DEFAULT CHARSET=utf8mb4`. The event definition is authoritative: historical
  `VARCHAR(80)` is not widened from later source metadata. A charset-only CREATE
  requires MariaDB QueryEvent `Q_CHARACTER_SET_COLLATIONS` context, resolved
  through the collation-ID catalog and rendered as an explicit MySQL-compatible
  collation. Missing, malformed, or unsupported context, an existing target
  table, executable/version comments, hints, embedded block comments, and every
  unmodeled syntax remain pending; and
- the exact production `assistant_reply_reports` `CREATE TABLE` event, which
  is admitted only by its exact raw-event hash after the target table has been
  provisioned out of band from the recorded source definition. Replay fences a
  stable current source inventory and requires complete table, index, and
  foreign-key equality; equality is a proven no-op, while absent/mismatched
  target state or a moving source fence remains `translation_pending` with no
  checkpoint advance; and
- the exact `ALTER TABLE <table> MODIFY COLUMN <column> VARCHAR(n) NOT NULL`
  grammar, with a positive canonical length and unquoted keywords. It derives
  state from the existing target column, preserves position and existing
  indexes/FKs, and never drops constraints. Other types/options remain pending;
  the historical CREATE harness's later widening still awaits its real integration
  gate; and
- the production-observed unqualified multi-clause `ALTER TABLE ... RENAME
  COLUMN IF EXISTS ...` form, which is token-parsed and transformed from target
  column pre-state into deterministic MySQL 8 SQL. Exactly one leading ordinary
  MySQL `-- ` line comment retains its existing generated-SQL prefix and line
  ending. Ordinary leading `--`, `#`, and `/* ... */` comments are inert;
  interior and active comments remain rejected into the durable DDL block path. Absent
  rename clauses remain proven no-ops and emit no target SQL;
- the exact production-observed unqualified `CREATE TABLE IF NOT EXISTS
  home_feed_artist_blacklist` form, including its modeled columns, inline
  primary key, unique artist index, InnoDB engine, and observed charset/collation.
  Leading ordinary `--`, `#`, and `/* ... */` comments are ignored before this
  exact admission; executable comments, MariaDB executable comments, optimizer
  hints, embedded comments, and other CREATE TABLE forms remain rejected;
- the source-only `CREATE PROCEDURE` statements matching either recorded hash
  for the exact unqualified routine identity
  `apply_release_move_purchase_repair`. Admission precedes generic
  qualified-identifier rejection because the admitted statements contain
  qualified tokens. It requires
  target absence, executes no target SQL, and relies on subsequent source ROW/FULL
  events for data effects in source order. This exact raw-digest allowlist is
  excluded from leading-comment normalization; prefix variants are not admitted;
- the generic exact unqualified, unquoted `DROP PROCEDURE IF EXISTS <identifier>`
  form; and
- the additional exact unqualified, unquoted plain
  `DROP PROCEDURE apply_release_move_purchase_repair` form. Both use target-local
  routine existence evidence: an existing target routine is dropped with
  deterministic quoted MySQL SQL, while an absent routine is a proven no-op; and
- the exact unqualified, unquoted
  `DROP TRIGGER IF EXISTS prevent_deactivating_cloned_archives` form, with an
  optional trailing semicolon. The source trigger name is admitted only in that
  exact spelling. Stable target trigger evidence matches the name
  case-insensitively; a present target emits deterministic quoted MySQL `DROP
  TRIGGER`, while an absent target persists `generated_sql = NULL` as a proven
  no-op and follows the normal journal/checkpoint sequence. Qualified, quoted,
  interior or active-commented, differently named, extra-token, and other trigger
  forms remain unsupported; and
- `CREATE TABLE [IF NOT EXISTS] <new> LIKE <existing>` with unqualified or
  same-schema-qualified identifiers, including backtick-quoted names and ordinary
  leading comments. Runtime requires the source and target template table
  definitions to agree on columns, indexes, primary key, engine, and collation;
  target `CREATE TABLE ... LIKE ...` copies the target's definition. Foreign keys
  are intentionally not copied, matching MariaDB and MySQL LIKE behavior. An
  existing destination is a no-op only with `IF NOT EXISTS` and an identical
  target definition. Missing template tables, mismatched definitions, a different
  qualified schema, and a conflicting destination remain `translation_pending`.
  The native MariaDB 11.4/MySQL 8 scenario proves prepared-state crash/restart,
  row replay, two-pair rename, drop, per-step checkpoints, and final schema/row equality;
  parser/evidence tests cover definition mismatch and schema rejection.
  Partitioned, TEMPORARY, and `CREATE TABLE ... SELECT` forms remain unsupported.

Supported standalone index, procedure DROP, and trigger DROP forms accept inert
ordinary leading `--`, `#`, and `/* ... */` comments without changing their
existing grammar or name allowlists. Raw journal SQL and its identity/digests
remain unchanged. Regression, native replay, and new deployment proof for this
normalization are pending.

The index parser rejects interior and active comments, ambiguous/incomplete syntax, double-quoted
identifiers when ANSI_QUOTES mode is not captured, qualified names (including
backtick-qualified names), generated names, `IF EXISTS`, unique/fulltext/spatial/
invisible forms, and unmodeled options. Unqualified backtick identifiers are
tokenized; their real-MySQL coverage remains unchecked. The production ALTER
parser does not imply broader `ALTER TABLE` support: types, defaults, clauses,
and index options outside the observed slice remain translation boundaries.
Targeted unit and structured-stream coverage for the exact directional-index
shape passes. Its disposable MariaDB/MySQL `production-alter-table` extension
is blocked by a pre-existing scenario timeout, so it is not integration,
deployment, recovery, or live-stream proof. The rename translator removes
`IF EXISTS`; absent old columns become a proven no-op,
while old/new coexistence fails closed.

Unmodeled table DDL and unsupported `ALTER TABLE` forms, views, other routine
DDL, events, unsupported trigger DDL, unmodeled rename/truncate/drop variants,
database/schema DDL, all other procedure bodies or names, plain drops for other names,
qualified/cross-schema references, unmodeled quoted forms or comments,
other definer/security clauses, MariaDB-only syntax, unsupported multi-object
forms other than the admitted table renames, and multi-statement forms are translation
boundaries in the stream event path. The intended behavior flushes earlier DML,
records exact SQL/coordinates in `cdc.ddl_replay_journal` as `translation_pending`,
leaves the checkpoint unchanged, and retries that same source coordinate
in-process indefinitely without skipping or executing raw source SQL. The
retired manual ledger has no remaining runtime, configuration, bootstrap, grant,
or harness dependency.

Qualifier handling is fail-closed outside the identity-scoped source-only
procedure CREATE form and the exact production blacklist CREATE form. The
blacklist CREATE path strips leading ordinary `--`, `#`, and `/* ... */`
comments before exact admission. Supported ALTER paths use ordinary leading
comment normalization; the existing generated `-- ` prefix contract remains.
Executable/version comments and optimizer hints remain rejected, as do interior
comments where the relevant grammar does not already support them.
Tokenization removes comments from syntax but preserves identifier/dot/identifier
detection across inline comments; index parsing rejects interior and active comments. Backticks and ANSI_QUOTES double-quoted
identifiers are not admitted when their mode is unavailable, except for the
private exact-hash source-only procedure admission. Trigger `ON` and index `ON`
references are
qualified checks, not automatic exceptions.

## Automatic journal

Admitted DDL writes immutable pre-state/AST evidence plus the actual
transformation version and nullable generated SQL to `cdc.ddl_replay_journal` as
`prepared` before execution. A proven no-op stores NULL generated SQL; otherwise
that field is the exact transformed SQL executed. The stream validates the
complete affected target state, transitions to `applied`, and atomically
transitions to `checkpointed` with the exact predecessor checkpoint.
`translation_pending`, `prepared`, and `blocked` rows stop startup from
overtaking the event. Translation and evidence-capture failures use the same
`translation_pending` barrier. Only a unique exact expected post-state can
reconcile a crash; otherwise the row blocks. Once the barrier is durably
persisted, the live reconnect loop keeps the process alive and retries the same
coordinate indefinitely without consuming the ordinary transport retry budget.
The loop never advances the checkpoint, skips the source event, or executes raw
source SQL.

No operator-authored target SQL or manual journal status transition is a
supported DDL resolution path in the event handler. The retired manual-ledger
runtime, configuration, bootstrap, grants, and harness paths have been removed.

## Quarantine

Unsupported non-DDL statements are quarantined with source coordinates, raw SQL,
and a reason. Quarantine is not silent data loss and remains a cutover blocker;
it is still a fatal non-DDL path, not the durable automatic-DDL block loop.
