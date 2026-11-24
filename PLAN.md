# CREATE TABLE LIKE CDC support

- [x] Add a typed, bounded parser for unqualified and schema-qualified `CREATE TABLE [IF NOT EXISTS] new LIKE existing` statements, backticks, and ordinary leading comments.
- [x] Render deterministic MySQL 8 `CREATE TABLE new LIKE existing` SQL and reject temporary, partitioned, SELECT, and extra-clause forms.
- [x] Fence source and target template definitions; require matching columns, indexes, primary key, engine, and collation; reject missing templates, schema mismatch, and conflicting destinations. Do not copy foreign keys.
- [x] Add parser behavior coverage and the native swap/restart scenario.
- [x] Run the native MariaDB 11.4/MySQL 8 harness for CREATE LIKE → row events → two-pair RENAME → DROP; confirm prepared crash/restart, per-event checkpoint progress, foreign-key omission, and final source/target equality.
- [ ] Run formatting and Clippy; review the final change and push the feature branch with an explicit refspec.

Generic plain `CREATE TABLE` expansion, deployment, source writes, production database access, and operations changes are out of scope.
