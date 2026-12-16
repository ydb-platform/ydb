# Stored generated backfill compatibility checks

Deploy compatible SchemeShard, DataShard and SQL nodes before enabling backfill admission.
Older shards lack the no-scheme-snapshot scan protocol. Older coordinators lack persistence
for the generated expression, assigned column ID and executable program across restart.
These actor tests use a single binary, including tablet restarts. A mixed-binary environment
is unavailable here. A real mixed-version deployment must verify that old ordinary builds
continue during upgrade. Admit generated builds after every participating node is compatible.

`EnableGeneratedStored` enables stored generated columns. `EnableAddColumnGeneratedStored`
admits their backfill builds. `EnableAddColumsWithDefaults` governs the legacy DEFAULT path.
Generated backfill admission requires both generated-column flags. Disabling admission keeps
previously admitted builds active, including after a restart. Disable admission and drain
active builds before downgrading a coordinator or shard to a version lacking the protocol or
persisted fields.

The checked-out SQL producer rejects ADD STORED GENERATED before program compilation in
`yql_kikimr_exec.cpp`. The internal CreateRequest accepts description and bytecode separately.
Matching result types cannot prove that they implement the same expression. Keep public SQL
ADD admission disabled until the SQL producer in [#62286](https://github.com/ydb-platform/ydb/issues/62286)
and the following integration regression are available.

1. Derive description, ordered dependencies and bytecode from the same parsed `g = a + 1` expression.
2. Insert equal non-NULL and explicit NULL dependencies before ADD. Insert equal rows after ADD,
   then rewrite dependencies through ordinary UPDATE and UPSERT. Compare typed generated values
   across backfilled, inserted and rewritten rows, including explicit NULL and exact row counts.
3. Deliberately pair metadata `a + 1` with bytecode `a + 2` at the producer boundary. Verify that
   the supported compiler path prevents this pairing. Require expression correspondence in
   addition to equal output types.
4. Repeat with supported mixed SQL/SchemeShard/DataShard versions and flags off after admission.

`ActiveGeneratedBackfillPreservesOrdinaryCommittedWrites` exercises real KQP UPDATE, UPSERT
and DELETE against an internal build, including explicit NULL, conditional-upload retries and
publication. Public SQL ADD producer coverage requires the upstream integration regression.
`OldDefaultBuildRowsSurviveRestart` in the neighboring column-build suite restores ordinary
DEFAULT builds with generated-only persisted cells absent, then checks terminal Get/List and
the original typed literal.

The canonical schema test is `ydb/tests/functional/scheme_tests/tablet_scheme_tests.py`.
Compare its live tablet schema with canondata. Regenerate canondata only for an intentional
schema change. The generated expression protobuf retains its package, message name and wire
fields through a public import. Independently generated Java consumers must regenerate from
`GeneratedColumn` and adapt references to the nested type moved from `FlatSchemeOp`. This
changes downstream Java source and binary names. The repository's core proto target generates
C++. There are no tracked Java targets or Java consumers of this internal proto here.
