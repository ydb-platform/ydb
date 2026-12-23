# ydbd command migration map

**Now** describes this exact command path in the checkout. **Target** is either `visible` or `removed`. Removing a path does not imply removing its functionality.

- `visible` — listed in public help. `removed` — the path is no longer registered.
- Intermediate states (**Now** only): `hidden` — callable but absent from public help, possibly because a parent is hidden; `disabled` — still registered but no longer runs by default.

| Progress | How to read it |
| --- | --- |
| 🟢 Done | Now matches Target. |
| ⚪ Planned | The next change to the old path can be made; it has not happened yet. |
| 🟡 In progress | The old path is already at an intermediate stage, e.g. hidden on its way to removal. |
| 🔴 Blocked | A known dependency prevents the next change to this path. The comment names it. |
| ❔ Open | The old path will go away, but whether or how to replace it is still open. |

Update the row **in the same PR** as the command. In **Comment**, give the replacement or the reason for waiting; link a public PR or issue when useful. No issue is required per row. If hiding can proceed but removal cannot, say so: the row is not blocked until that dependency prevents the *next* step. Do not infer active work just because a command was historically hidden.

For removal, normally hide and warn first, then disable ordinary invocation before removing the implementation. Before disabling a needed command, ship its replacement in the same server distribution and migrate callers.

Paths omit `ydbd`. An alias in parentheses replaces the last word; descendants inherit it. Groups are listed too. Inventory: `ydbd -hh` plus hidden registrations in [the root](../../core/driver_lib/cli_utils/cli_cmds_root.cpp) and [the disk subtree](../../core/driver_lib/cli_utils/cli_cmds_disk.cpp).

## Top level

The public root contains `server`, `client` and `tools`. Legacy commands still accept their original arguments and root connection options. Deprecated commands warn on stderr. The warning suggests a replacement when available, otherwise it directs users to YDB support. The deprecated Interconnect diagnostics only warn about removal. The hidden PDisk metadata commands do not currently warn.

For `ydb` replacements below, use either `ydb [options] ...` or `ydbd client [options] ...`. The embedded client omits `version`, `update` and `config completion`. For `ydbd tools scheme execute`, specify the legacy connection options **after `execute`**.

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `server` | visible | visible | 🟢 Done | Server entry point. |
| `client` | visible | visible | 🟢 Done | Embedded YDB CLI. |
| `tools` | visible | visible | 🟢 Done | Local tools and server-specific operations. |
| `tools config` | visible | visible | 🟢 Done | Local configuration tools. |
| `tools config validate` | visible | visible | 🟢 Done | Compare local static group configurations. |
| `tools disk` | visible | visible | 🟢 Done | Local disk operations. |
| `tools disk info` | visible | visible | 🟢 Done | Inspect a local disk. |
| `tools disk format` | visible | visible | 🟢 Done | Format a local disk. |
| `tools disk obliterate` | visible | visible | 🟢 Done | Clear YDB metadata from a local disk. |
| `tools scheme` | visible | visible | 🟢 Done | SchemeShard service operations. |
| `tools scheme execute` | visible | visible | 🟢 Done | Submit an internal SchemeShard protobuf. The format is not part of the public API. |
| `tools admin` | visible | removed | 🔴 Blocked | Remove once both temporary mirrors are retired. |
| `tools admin bs` | visible | removed | 🔴 Blocked | Keep `config init`, `config invoke` and `genconfig static` until their callers migrate. |
| `tools admin console` | visible | removed | 🔴 Blocked | Keep while v1 configuration is supported and callers depend on Console. |
| `admin` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `cms` | hidden | removed | 🟡 In progress | Keep old calls for outstanding requests and for modes without an agreed replacement. |
| `config` | hidden | removed | 🟡 In progress | Use `ydbd tools config`. Migrate callers before removal. |
| `config validate` | hidden | removed | 🟡 In progress | Use `ydbd tools config validate` for local server configuration. |
| `discovery` | hidden | removed | 🟡 In progress | Remove after the last old call is retired. |
| `discovery list` | hidden | removed | 🟡 In progress | Use `ydb discovery list --show-discovery-location` to include `self_location`; default output is unchanged. |
| `whoami` | hidden | removed | 🟡 In progress | Migrate callers to `ydb discovery whoami` before removal. |

Retire each command under `tools admin` together with its hidden legacy path after callers migrate or the feature is no longer needed.

## admin blobstorage

`admin blobstorage disk` and `tools disk` share the hidden `metadata` subtree. Check which operations are needed outside tests. Make those visible under `tools disk metadata` and retire the rest.

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `admin blobstorage` (bs) | hidden | removed | 🟡 In progress | Retire the `bs` alias with this group after the last subcommand is removed. |
| `admin blobstorage config` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `admin blobstorage config init` | hidden | removed | 🟡 In progress | In v2, `kikimr_slice` calls `BootstrapCluster` (CLI: `ydb admin cluster bootstrap`); [adding static nodes and their disks](https://ydb.tech/docs/en/devops/configuration-management/configuration-v2/cluster-expansion#add-static-node) uses `ydb admin cluster config replace`. Keep `tools admin bs config init` for v1; confirm coverage of other topology changes and migrate callers, including the Kubernetes operator, before removal. |
| `admin blobstorage config invoke` | hidden | removed | 🟡 In progress | Keep `tools admin bs config invoke` until the BlobStorage controller public API work is complete. Draft `ReassignVDisk` covers VDisk relocation only; adding `ydb admin bs vdisk evict` is out of scope for this migration. Before retiring `invoke`, identify supported alternatives for `DefineBox`, `DefineStoragePool` and `DefineDDiskPool`. |
| `admin blobstorage config propose` | hidden | removed | 🟡 In progress | Obsolete storage-pool proposal; check for callers before removal. |
| `admin blobstorage config propose storage-pools` (sp) | hidden | removed | 🟡 In progress | Obsolete storage-pool proposal; check for callers before removal. |
| `admin blobstorage disk` | hidden | removed | 🟡 In progress | Use `ydbd tools disk` for local operations. Retire this group after the metadata callers migrate. |
| `admin blobstorage disk format` | hidden | removed | 🟡 In progress | Use `ydbd tools disk format`. Keep the old path hidden until callers migrate. |
| `admin blobstorage disk info` | hidden | removed | 🟡 In progress | Use `ydbd tools disk info`. Keep the old path hidden until callers migrate. |
| `admin blobstorage disk obliterate` | hidden | removed | 🟡 In progress | Use `ydbd tools disk obliterate`. Keep the old path hidden until callers migrate. |
| `admin blobstorage genconfig` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `admin blobstorage genconfig static` | hidden | removed | 🟡 In progress | kikimr_slice still calls this. Move generation into the server (distconf), then migrate the caller. |
| `admin blobstorage disk metadata` | hidden | removed | ❔ Open | Remove once all three legacy paths below are retired. |
| `admin blobstorage disk metadata read` | hidden | removed | ❔ Open | Migrate `test_distconf.py` and `test_pdisk_metadata_cli.py` before removal. |
| `admin blobstorage disk metadata write` | hidden | removed | ❔ Open | Migrate `test_pdisk_metadata_cli.py` before removal. |
| `admin blobstorage disk metadata clean` | hidden | removed | ❔ Open | Migrate `test_pdisk_metadata_cli.py` before removal. |

## admin console

Keep these commands available under `ydbd tools admin console` while v1 configuration is supported. No new `ydb admin console` branch is proposed. The v2 configuration commands below are possible replacements, not a reason to retire an old command before its callers migrate.

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `admin console` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `admin console config` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `admin console config get` | hidden | removed | 🟡 In progress | Reads the Console tablet’s own settings, not the cluster YAML returned by `ydb admin cluster config fetch`. Keep for v1; check whether the settings still matter on v2. |
| `admin console config set` | hidden | removed | 🟡 In progress | Keep for v1. Before removal, determine whether per-database, host or node-type config rules are still needed on v2 and how callers set them. |
| `admin console configs` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `admin console configs convert-from-yaml` | hidden | removed | 🟡 In progress | Keep the local file converter for the v1 migration; no new public RPC is proposed. |
| `admin console configs convert-to-yaml` | hidden | removed | 🟡 In progress | Keep the local file converter for the v1 migration; no new public RPC is proposed. |
| `admin console configs dump-yaml` | hidden | removed | 🟡 In progress | Exports legacy Console rules. Keep during the transition from v1 to v2. |
| `admin console configs load` | hidden | removed | 🟡 In progress | Compare the effective settings with `ydb admin cluster config resolve` on v2 before migrating callers. |
| `admin console configs update` | hidden | removed | 🟡 In progress | `config replace --dry-run` validates YAML but does not show the old and new settings per database and node type. `--show-changes` is a possible API and CLI extension only if needed on v2. |
| `admin console execute` (exec) | hidden | removed | 🟡 In progress | Use `ydb admin database create dedicated`, `shared` or `serverless` for database creation. Whether unrestricted Console requests are still needed is open. |
| `admin console validator` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `admin console validator disable` | hidden | removed | 🟡 In progress | Keep on v1. Confirm whether v2 needs named validators before proposing a ConfigService method or CLI command. |
| `admin console validator enable` | hidden | removed | 🟡 In progress | Keep on v1. Confirm whether v2 needs named validators before proposing a ConfigService method or CLI command. |
| `admin console validator list` | hidden | removed | 🟡 In progress | Keep on v1. Confirm whether v2 needs named validators before proposing a ConfigService method or CLI command. |

## admin database

Migrate scripts that parse legacy output before removal. Both `ydb` and `ydbd client` require `--database-path PATH` for creation and database removal. Storage changes, quotas and status default to the connection database; `--database-path` overrides it. Cluster-wide `list` and `options` do not take a target.

For `create dedicated` and `create shared`, repeat `--storage-units KIND:COUNT` for multiple kinds. Only dedicated supports `--no-tx`. For `create serverless`, use `--shared-database-path PATH` instead. For existing databases, use `storage-units add ssd:2 hdd:1` or `storage-units remove ssd:1`. Shared databases can only expand existing pools; serverless databases have no storage of their own.

The CLI reuses the same idempotency key when retrying a create, storage or quota change within one invocation. A new invocation is a new request. For storage and quota changes, scripts can pass `--expected-generation N` from `admin database status` to reject changes made against stale settings.

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `admin database` (db, tenant) | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `admin database <path>` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `admin database <path> create` | hidden | removed | 🟡 In progress | Use `ydb admin database create dedicated` (default legacy mode), `create shared` (old `--shared`) or `create serverless` (old `--serverless`). Migrate scripts before removal. |
| `admin database <path> pools` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `admin database <path> pools add` | hidden | removed | 🟡 In progress | Use `ydb admin database storage-units add KIND:COUNT...`. To decrease the number of groups use `storage-units remove KIND:COUNT...`. Counts are deltas. One `AlterDatabase` per list. The CLI verifies the requested counts after removal: older servers can silently ignore it. |
| `admin database <path> quotas` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `admin database <path> quotas change` | hidden | removed | 🟡 In progress | Use `ydb admin database quotas set --database-path PATH` with either or both quota thresholds. |
| `admin database <path> remove` | hidden | removed | 🟡 In progress | Use `ydb admin database remove --database-path PATH`. |
| `admin database <path> status` | hidden | removed | 🟡 In progress | Use `ydb admin database status --database-path PATH`; use `quotas get` for quota values only. |
| `admin database <path> units` | hidden | removed | 🟡 In progress | Deprecated; no replacement. Keep old calls working until we confirm there are no remaining callers. |
| `admin database <path> units add` | hidden | removed | 🟡 In progress | Deprecated TenantSlotBroker slot allocation. No replacement; verify there are no callers before removal. |
| `admin database <path> units deregister` | hidden | removed | 🟡 In progress | Deprecated deregistration of external compute resources. No replacement; check for remaining callers before removal. |
| `admin database <path> units register` | hidden | removed | 🟡 In progress | Deprecated registration of external compute resources. No replacement; check for remaining callers before removal. |
| `admin database <path> units remove` | hidden | removed | 🟡 In progress | Deprecated TenantSlotBroker slot deallocation. No replacement; verify there are no callers before removal. |
| `admin database list` | hidden | removed | 🟡 In progress | Use `ydb admin database list`. |
| `admin database options` | hidden | removed | 🟡 In progress | Use `ydb admin database options`. Lists configured storage and compute types and zones via `CmsService.DescribeDatabaseOptions`, not free capacity. |

## admin debug

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `admin debug` | hidden | removed | 🟡 In progress | Remove with its last subcommand. |
| `admin debug interconnect` (ic) | hidden | removed | 🟡 In progress | Keep both names callable until the remaining callers have migrated. |
| `admin debug interconnect closeinputsession` | hidden | removed | 🟡 In progress | Migrate or retire the [YDS recovery test](../../tests/fq/yds/test_recovery.py) before disabling. |
| `admin debug interconnect closepeersocket` | hidden | removed | 🟡 In progress | Check for callers before disabling. |
| `admin debug interconnect load` | hidden | removed | 🟡 In progress | Migrate [icv2_load](../../tests/stability/icv2_load/icv2_load.py) before disabling. |
| `admin debug interconnect poisonsession` | hidden | removed | 🟡 In progress | Check for callers before disabling. |
| `admin debug interconnect slowpoke` | hidden | removed | 🟡 In progress | Migrate or retire the [YDS recovery test](../../tests/fq/yds/test_recovery.py) before disabling. |

## admin node

The node and maintenance commands in [#63833](https://github.com/ydb-platform/ydb/pull/63833) use the public Maintenance API. `drain` and `cordon` return a task ID. Use `ydb admin cluster maintenance drop TASK` to cancel the task. `drain --wait` waits for the drain attempt, not an empty node. Placement can resume on restart if it was previously enabled.

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `admin node` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `admin node <node>` | hidden | removed | 🟡 In progress | `ydb admin node get ID` or `list --host HOST [--type TYPE]` (`storage` or `dynamic`). Neither identifies the node that answered the request (`.`); resolve that use case before disabling it. |
| `admin node <node> drain` | hidden | removed | 🟡 In progress | `ydb admin node drain ID --wait` or `ydb admin node drain --host HOST --wait` if exactly one node matches. Check callers of the old `.` selector separately. |
| `admin node <node> fill` | hidden | removed | 🟡 In progress | Do not port active tablet placement to the public API or CLI. Dropping a drain or cordon task allows placement again; it does not move tablets back. |

## admin tablet

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `admin tablet` | hidden | removed | 🟡 In progress | Keep routing old calls until callers have migrated. |
| `admin tablet <id>` | hidden | removed | 🟡 In progress | Keep routing old calls until callers have migrated. |
| `admin tablet <id> execute` | hidden | removed | 🟡 In progress | Use `ydb admin tablet execute ID` with `--program TEXT` or `--file PATH`. Add `--dry-run` to compile without executing. |
| `admin tablet <id> kill` | hidden | removed | 🟡 In progress | Use `ydb admin tablet restart ID` (`TabletService.RestartTablet`). |
| `admin tablet <id> scheme-tx` (scheme) | hidden | removed | 🟡 In progress | No known use cases. No CLI replacement or public API changes planned: draft `TabletService.ChangeTabletSchema` already exists. Check for remaining callers before removal. |
| `admin tablet drain` | hidden | removed | 🟡 In progress | The argument is a node ID, not a tablet ID. This sends the same Hive request as `admin node ID drain`; use `ydb admin node drain ID --wait`. |
| `admin tablet fill` | hidden | removed | 🟡 In progress | Same active placement as `admin node ID fill`. No public replacement is planned. |

## cms config

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `cms config` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `cms config get` | hidden | removed | 🟡 In progress | Compare cluster YAML with the CMS tablet’s effective settings; verify read semantics and required access. |
| `cms config set` | hidden | removed | 🟡 In progress | Compare cluster YAML with the CMS tablet’s effective settings; verify write semantics and required access. |

## cms log

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `cms log` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `cms log tail` | hidden | removed | 🟡 In progress | Agree on a source of CMS event history for operators; listing current maintenance tasks is not equivalent. |

## cms marker

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `cms marker` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `cms marker reset` | hidden | removed | 🟡 In progress | The server returns `Unsupported action`. Check supported older servers and notify callers before removal. |
| `cms marker set` | hidden | removed | 🟡 In progress | The server returns `Unsupported action`. Check supported older servers and notify callers before removal. |

## cms notify

The proposal does not add advance maintenance windows to the new CLI. Confirm that external work does not need to be announced before retiring the legacy commands.

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `cms notify` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `cms notify get` | hidden | removed | 🟡 In progress | Agree with operators how to track advance notice of external work, or explicitly retire this use case. |
| `cms notify list` | hidden | removed | 🟡 In progress | Agree with operators how to track advance notice of external work, or explicitly retire this use case. |
| `cms notify reject` | hidden | removed | 🟡 In progress | Agree with operators how to track advance notice of external work, or explicitly retire this use case. |
| `cms notify replace` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `cms notify replace device` | hidden | removed | 🟡 In progress | Agree with operators how to track advance notice of external work, or explicitly retire this use case. |
| `cms notify restart` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `cms notify restart host` | hidden | removed | 🟡 In progress | Agree with operators how to track advance notice of external work, or explicitly retire this use case. |
| `cms notify restart service` | hidden | removed | 🟡 In progress | Agree with operators how to track advance notice of external work, or explicitly retire this use case. |

## cms permission

The CMS rows below use `ydb admin cluster maintenance` as the prefix for commands from [#63833](https://github.com/ydb-platform/ydb/pull/63833). Finish legacy requests and permissions with the old CLI: their IDs are not maintenance task IDs.

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `cms permission` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `cms permission done` | hidden | removed | 🟡 In progress | `complete TASK` requires at least one of `--host HOST`, `--node NODE_ID` or `--action-id ID` (use the ID for a disk). Repeat the options to release multiple permissions. A host selector does not match individual node locks. |
| `cms permission get` | hidden | removed | 🟡 In progress | `get TASK` shows the actions and their granted permissions. |
| `cms permission list` | hidden | removed | 🟡 In progress | `list [--user SID]` shows targets, status and deadlines without requiring a task ID. It defaults to your own tasks. |
| `cms permission reject` | hidden | removed | 🟡 In progress | Use the same `complete` selectors to release permissions for cancelled work. Other permissions and pending actions are unaffected. |

## cms request

2026Q4: `lock host`, `lock node` and `lock pdisk` require `--duration TIME` (e.g. `1h`). The CLI generates a task ID and reports the first attempt. Targets are independent by default within one task (like legacy `--allow-partial`). Use `--require-all` for the old all-or-nothing behavior; multiple targets then require server support for a composite group. Retry pending permissions with `refresh TASK`.

Use `--dry-run` to check without creating a task or obtaining permission. All three commands also accept `--priority N`, `--availability-mode MODE` and `--reason TEXT`. Manual approval and moving VDisks off a host before granting permission require public API extensions and are **not** in 2026Q4.

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `cms request` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `cms request approve` | hidden | removed | 🟡 In progress | Target only: `ydb admin cluster maintenance approve TASK` requires a new public method for manual approval. `refresh` retries normal checks and cannot override them. |
| `cms request check` | hidden | removed | 🟡 In progress | `refresh TASK` retries pending permissions and returns the result immediately. |
| `cms request get` | hidden | removed | 🟡 In progress | `get TASK` reads action status; it does not retry pending permissions. |
| `cms request list` | hidden | removed | 🟡 In progress | `list` shows your tasks; `list --user SID` shows the specified user's tasks. For legacy requests, keep using the old CLI. |
| `cms request reject` | hidden | removed | 🟡 In progress | `drop TASK` closes the entire task, releasing granted permissions and cancelling pending actions. Use separate tasks for independently cancellable work. |
| `cms request replace` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `cms request replace device` | hidden | removed | 🟡 In progress | `lock pdisk --host HOST PATH... --duration TIME` for one or more physical disks on one host. No public lock for a single VDisk; confirm whether it is needed before disabling the old mode. |
| `cms request restart` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `cms request restart host` | hidden | removed | 🟡 In progress | `lock host HOST... --duration TIME` for host names or `lock node NODE_ID... --duration TIME` for numeric node IDs. Target only: `lock host --evict-vdisks` needs public API support to move VDisks before permission is granted. No equivalent of `--tenant-policy none` is proposed. |
| `cms request restart service` | hidden | removed | 🟡 In progress | For `storage` on a named host, `lock host HOST --node-type storage --require-all --duration TIME` requests permission for all matching nodes together. Check numeric `--host` values separately. |
| `cms request restart tenant` | hidden | removed | 🟡 In progress | List the database’s nodes, show the distinct physical hosts, then use `lock host HOST... --duration TIME`. Confirm that selecting hosts at request time is sufficient. |

## cms state

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `cms state` | hidden | removed | 🟡 In progress | Candidate: `ydb admin cluster state`. A node list omits disks and CMS markers. Agree how to get required markers and whether operators need a single snapshot. |

## db

The proposed `ydb scheme user-attributes` commands work on any scheme path. Hide `ydb table attribute` and `ydb admin database attribute` when the replacement ships, but keep them callable. Once the new API is available on all supported clusters, find and migrate callers before disabling the old commands. For database attributes, check each script's behavior: the old command goes through CMS.

SchemeShard will decide separately whether `ls` and `describe` should hide objects still being created or mark them as such, and whether an existence check or a wait mode is needed. Object ID support does not depend on that decision.

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `db` | hidden | removed | 🟡 In progress | Keep routing old calls until their replacements and callers have migrated. |
| `db minikql` (execute, exec, mkql) | hidden | removed | 🟡 In progress | No replacement planned. Check remaining callers before removal. |
| `db schema` | hidden | removed | 🟡 In progress | Keep lookup by ID and path attributes callable until the new SchemeService API is deployed and callers migrate. |
| `db schema access` (acl) | hidden | removed | 🟡 In progress | Use the public API permission model in `ydb scheme permissions`. Deny and per-rule inheritance flags such as `:C` come from the internal ACL library and will not be ported. |
| `db schema access add` | hidden | removed | 🟡 In progress | Use `ydb scheme permissions grant` only for an Allow entry matching one named permission with the same inheritance. |
| `db schema access clear-inheritance` | hidden | removed | 🟡 In progress | Use `ydb scheme permissions clear-inheritance` to stop the object from inheriting permissions from its parent. |
| `db schema access remove` | hidden | removed | 🟡 In progress | Use `ydb scheme permissions revoke` only for an exact match. Separate permissions do not revoke a combined ACL entry. Revoking CONNECT also removes legacy non-inheriting grants. |
| `db schema access set-inheritance` | hidden | removed | 🟡 In progress | Use `ydb scheme permissions set-inheritance` to let the object inherit permissions from its parent. |
| `db schema attribute` (user-attribute, ua) | hidden | removed | 🟡 In progress | The replacement needs SchemeService to read and change user attributes on any path, including CDC streams. Treat `__` keys as system attributes and enforce write permissions on the server. |
| `db schema attribute del` | hidden | removed | 🟡 In progress | Planned: `ydb scheme user-attributes delete PATH KEY` removes the key. |
| `db schema attribute get` | hidden | removed | 🟡 In progress | The old command prints all keys: replace it with `ydb scheme user-attributes list PATH`. Use `get PATH KEY` for one value; `ydb scheme describe PATH` will also show user attributes. |
| `db schema attribute set` | hidden | removed | 🟡 In progress | Planned: `ydb scheme user-attributes set PATH KEY=VALUE`. An empty value does not delete the key. |
| `db schema chown` | hidden | removed | 🟡 In progress | Replace `db schema chown USER PATH` with `ydb scheme permissions chown PATH USER`. Add `--recursive` only if the old command used `-R` or `--recursive`. Earlier changes are not rolled back on failure. |
| `db schema describe` (desc) | hidden | removed | 🟡 In progress | Extend `SchemeService.DescribePath` and `ydb scheme describe`: `--show-id` prints `[OWNER:LOCAL]`; `--id OWNER:LOCAL` or `--id '[OWNER:LOCAL]'` returns the path and its description. Keep the old ID lookup until rollout and caller migration. |
| `db schema drop` | hidden | removed | 🟡 In progress | Use `ydb scheme rm PATH` or `rm -r` for a tree. Confirm by default; `--force` skips the prompt. |
| `db schema execute` (exec) | hidden | removed | 🟡 In progress | Replace `ydbd -s HOST db schema execute FILE` with `ydbd tools scheme execute -s HOST FILE`. Keep the old path callable until scripts migrate. |
| `db schema init` | hidden | removed | 🟡 In progress | Retire legacy schema initialization after callers migrate. |
| `db schema ls` | hidden | removed | 🟡 In progress | Extend `SchemeService.ListDirectory` to return each object's ID (SchemeShard tablet ID and local path ID). `ydb scheme ls --show-id` will print `[OWNER:LOCAL]`; default output stays unchanged. |
| `db schema mkdir` | hidden | removed | 🟡 In progress | Use `ydb scheme mkdir`. |
| `db schema table` | hidden | removed | 🟡 In progress | Remove once all legacy subcommands have been retired. |
| `db schema table copy` | hidden | removed | 🟡 In progress | Use `ydb scheme cp` for a table or `ydb scheme cp -r` for a directory tree of row tables. Use `ydb tools copy` for atomic multi-table copies. |
| `db schema table options` | hidden | removed | 🟡 In progress | No CLI replacement planned. No callers were found in the scripts checked; the public `TableService.DescribeTableOptions` remains available if a use case appears. |

## Hidden legacy entry points

| Path (aliases) | Now | Target | Progress | Comment |
| --- | --- | --- | --- | --- |
| `run` | hidden | removed | 🟡 In progress | Legacy entry point for `ydbd server`. Verify old flags and migrate startup scripts before removal. |
| `format-info` | hidden | removed | ❔ Open | Check disk-format inspection scripts. |
| `format-util` | hidden | removed | ❔ Open | Check users of the format-config query. |
| `node-by-host` | hidden | removed | ❔ Open | Check users of legacy host lookup. |
| `scheme-initroot` | hidden | removed | ❔ Open | Agree on a replacement for bootstrap procedures. |
| `persqueue-request` | hidden | removed | ❔ Open | Agree on recovery tooling with Topic owners. |
| `persqueue-stress` | hidden | removed | ❔ Open | Move required load tests before retiring this path. |
| `persqueue-discover-clusters` | hidden | removed | ❔ Open | Verify legacy federation discovery clients. |
| `actorsys-perf-test` | hidden | removed | ❔ Open | Provide a target for required actor-system benchmarks. |
