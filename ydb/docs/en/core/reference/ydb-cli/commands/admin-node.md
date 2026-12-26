# Managing nodes

Use `admin node list` and `admin node get` to inspect cluster [nodes](../../../concepts/glossary.md#node). Use `admin node drain` and `admin node cordon` to control [tablet](../../../concepts/glossary.md#tablet) placement. To request permission to perform maintenance on a node, use [`admin cluster maintenance lock node`](maintenance.md#lock-node).

{% include [experimental-commands](_includes/experimental-commands.md) %}

All four commands, including `list` and `get`, require [cluster administrator privileges](../../configuration/security_config.md#security-access-levels). If `security_config.administration_allowed_sids` is not empty, it must include the SID of the user or one of their groups.

Specify [connection parameters](../connect.md) explicitly or select a profile with `-p`. These commands apply to the entire cluster. Omit the database path or specify the root domain, for example `-d /Root`. Use `--timeout DURATION` to set the timeout for each request (default: `30s`). A value without a unit is in milliseconds.

## Listing nodes {#list}

The `list` command shows nodes known to [CMS](../../../concepts/glossary.md#cms) in ascending order of node ID. By default, it lists all nodes. You can apply one or both filters:

- `--host HOST`: only nodes on the specified host.
- `--type TYPE`: only [static nodes](../../../concepts/glossary.md#static-node) (`storage`) or only [dynamic nodes](../../../concepts/glossary.md#dynamic) (`dynamic`).

In these examples, the `demo` profile points to a test cluster with eight static nodes on one host.

```bash
{{ ydb-cli }} -p demo admin node list --host localhost --type storage
```

```text
┌─────────┬───────────┬───────┬───────┬─────────┐
│ NODE ID │ HOST      │ PORT  │ STATE │ TYPE    │
├─────────┼───────────┼───────┼───────┼─────────┤
│ 1       │ localhost │ 10845 │ UP    │ storage │
│ 2       │ localhost │ 4003  │ UP    │ storage │
│ 3       │ localhost │ 22660 │ UP    │ storage │
│ 4       │ localhost │ 11384 │ UP    │ storage │
│ 5       │ localhost │ 13050 │ UP    │ storage │
│ 6       │ localhost │ 17906 │ UP    │ storage │
│ 7       │ localhost │ 7382  │ UP    │ storage │
│ 8       │ localhost │ 14799 │ UP    │ storage │
└─────────┴───────────┴───────┴───────┴─────────┘
```

## Inspecting a node {#get}

Pass the numeric ID from the `NODE ID` column to `get`. If the node is not found, the command returns a nonzero exit code.

```bash
{{ ydb-cli }} -p demo admin node get 1
```

```text
┌─────────┬───────────┬───────┬───────┬─────────┐
│ NODE ID │ HOST      │ PORT  │ STATE │ TYPE    │
├─────────┼───────────┼───────┼───────┼─────────┤
│ 1       │ localhost │ 10845 │ UP    │ storage │
└─────────┴───────────┴───────┴───────┴─────────┘
```

## Tablet placement {#placement}

The `drain` and `cordon` commands create a [maintenance task](maintenance.md). The CLI first identifies the current user. If this requires a database path, specify the root domain. Use the [global option](global-options.md) `-y` (`--assume-yes`) to skip the confirmation prompt.

The CLI prints the new task ID to standard output. Pass this ID to [`maintenance get`](maintenance.md#get) to check the task status. To cancel the task and allow tablet placement again, use [`maintenance drop`](maintenance.md#drop).

### Moving tablets off a node {#drain}

The `drain` command requests that tablets be moved off a node. Specify either a node ID or `--host HOST`. The host name uniquely identifies a node only if the host has exactly one node. Use [`list --host HOST`](#list) to check.

```bash
{{ ydb-cli }} -p demo admin node drain 1 --wait
```

By default, the command returns after creating the task. With `--wait`, the CLI retries a pending request and waits for the drain attempt to finish. Some tablets may remain on the node even if the command succeeds. Tablet placement may resume when the node restarts.

### Preventing new tablet placement {#cordon}

The `cordon` command requests that no new tablets be placed on the specified node. Unlike `drain`, it does not request that existing tablets be moved.

```bash
{{ ydb-cli }} -p demo admin node cordon 2
```
