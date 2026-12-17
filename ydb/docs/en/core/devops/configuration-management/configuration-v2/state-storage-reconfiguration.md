# Configuring the State Storage, Board, and Scheme Board metadata distribution subsystems

This guide explains how to change the [metadata distribution subsystem configuration](../../../reference/configuration/domains_config.md#domains-state) in a {{ ydb-short-name }} cluster that uses a single `config.yaml` file. The subsystems are [State Storage](../../../concepts/glossary.md#state-storage), [Board](../../../concepts/glossary.md#board), and [Scheme Board](../../../concepts/glossary.md#scheme-board).

With configuration V2, [Metadata Distribution SelfHeal](../../concepts/selfheal-metadata-distribution.md) moves and adds replicas when the cluster topology changes. You can leave SelfHeal enabled for routine topology changes. To turn off SelfHeal globally, set `cms_config.sentinel_config.state_storage_self_heal_config.enable` to `false`. For a [rollback to a version without ring-index selection](#ring-index-rollback), pause automatic management for the affected subsystems first.

{% include [warning-configuration-error](../configuration-v1/_includes/warning-configuration-error.md) %}

In the examples, replace `[global options...]` with the connection options for your cluster, for example `-e grpc://localhost:2135`.

1. [Fetch the configuration](../../../reference/ydb-cli/commands/configuration/cluster/fetch.md) before each change. The `--v2-explicit-sections` option adds the current groups for each subsystem to `domains_config`.

   ```bash
   ydb [global options...] admin cluster config fetch --v2-explicit-sections > config.yaml
   ```

2. Edit the `domains_config` section of `config.yaml` following the [configuration rules](#metadata-subsystems-reconfig-rules).

3. [Apply the configuration](../../../reference/ydb-cli/commands/configuration/cluster/replace.md) and [verify the result](#verify-result).

   ```bash
   ydb [global options...] admin cluster config replace -f config.yaml
   ```

## State Storage configuration rules {#metadata-subsystems-reconfig-rules}

The rules listed below apply to [`state_storage`](../../../reference/configuration/domains_config.md#domains-state) and to the separate fields `explicit_state_storage_config`, `explicit_state_storage_board_config`, `explicit_scheme_board_config` in the section [`domains_config`](../../../reference/configuration/domains_config.md) of the file `config.yaml` (see [State Storage configuration](../../../reference/configuration/domains_config.md#domains-state)). The `explicit_*` keys correspond individually to [State Storage](../../../concepts/glossary.md#state-storage), [Board](../../../concepts/glossary.md#board), and [Scheme Board](../../../concepts/glossary.md#scheme-board).

Each `ring_groups` entry can contain a list of rings named `ring`. If you specify a `node` list instead, each node forms a separate ring with one replica. Selection within a ring only matters when it has multiple replicas.

By default, the record key determines [which replica is selected in a ring](../../../contributor/metadata-distribution.md#ring-definition). Both selection settings default to `false`.

- On an individual `ring` entry, `use_ring_specific_node_selection: true` includes the ordered list of replica identifiers for that ring in the hash.
- On a `ring_groups` entry, `use_ring_index_for_node_selection: true` selects replicas by the record key and the zero-based index of the ring in its group. It applies to all rings in the group and takes precedence over individual ring settings. Before enabling it, [check support on all nodes](#ring-index-compatibility).

### Migrating a ring group {#ring-group-migration}

To change the replica selection mode, replace the group. Choose nodes for the replacement according to the failure model. If the groups share nodes, assign the replacement a unique `ring_group_actor_id_offset` to prevent replica ID collisions.

You can only add or remove groups marked `write_only: true`. These groups accept writes and do not serve reads. Keep a group that also served reads in the previous configuration first in the list.

Apply each change separately. Wait at least one minute between steps and [verify that the configuration has propagated](#verify-result).

1. Append the new group to the list with `write_only: true`.
2. [Check synchronization](#check-sync) and clear the `write_only` flag on the new group. Both groups now serve reads.
3. Move the new group to the start of the list and set `write_only: true` on the old group.
4. Remove the old group.

## Example

Consider the current configuration as an example:


  ```yaml
  config:
    domains_config:
      explicit_scheme_board_config:
        ring:
          nto_select: 5
          node: [1,2,3,4,5,6,7,8]
  ```


and the target configuration:


  ```yaml
  config:
    domains_config:
      explicit_scheme_board_config:
        ring:
          nto_select: 5
          node: [10,20,30,40,5,6,7,8]
  ```


We want to move some replicas to other cluster nodes.

**Step 1**
Keep the current group first in the [`ring_groups`](../../../reference/configuration/domains_config.md#domains-state) list. Add the target group with `write_only: true`. The two groups share nodes 5, 6, 7, and 8, so set [`ring_group_actor_id_offset: 1`](#ring-group-migration) on the new group.


```yaml
config:
  domains_config:
    explicit_scheme_board_config:
      ring_groups:
        - nto_select: 5
          node: [1,2,3,4,5,6,7,8]
        - nto_select: 5
          node: [10,20,30,40,5,6,7,8]
          write_only: true
          ring_group_actor_id_offset: 1
```


**Step 2**
After [checking synchronization](#check-sync), clear the `write_only` flag on the new group.


```yaml
config:
  domains_config:
    explicit_scheme_board_config:
      ring_groups:
        - nto_select: 5
          node: [1,2,3,4,5,6,7,8]
        - nto_select: 5
          node: [10,20,30,40,5,6,7,8]
          ring_group_actor_id_offset: 1
```


**Step 3**
Move the new group to the beginning of the list. Set `write_only: true` on the old group.


```yaml
config:
  domains_config:
    explicit_scheme_board_config:
      ring_groups:
        - nto_select: 5
          node: [10,20,30,40,5,6,7,8]
          ring_group_actor_id_offset: 1
        - nto_select: 5
          node: [1,2,3,4,5,6,7,8]
          write_only: true
```


**Step 4**
Apply the target configuration to the cluster:


```yaml
config:
  domains_config:
    explicit_scheme_board_config:
      ring_groups:
        - nto_select: 5
          node: [10,20,30,40,5,6,7,8]
          ring_group_actor_id_offset: 1
```


## Verifying the result {#verify-result}

After each change, verify that the nodes received the expected configuration. Open `/actors/nodewarden?page=distconf&json=1` on the monitoring port of each node (default `8765`). The `self_node_id` field identifies the responding node.

1. Find the root node by its non-null `scepter` field. Wait for `root_state: RELAX` and matching `generation` and `fingerprint` values in `configs.effective` and `configs.committed` on that node. No configuration change is in progress at that instant. This state can also occur between SelfHeal steps.
2. Record both values. Run `ydb [global options...] admin cluster config fetch --v2-explicit-sections` and compare the groups and their settings in `domains_config` with the expected layout for the current step.
3. On every static and dynamic node, compare both fields in `configs.effective` with the recorded values. Check the root node again. If the root or configuration changed, repeat the check from the start. If a node is unreachable, a field is missing, or the values differ, defer the next step.

Matching values confirm that the local Distributed Config Keeper on each node received the configuration. The local proxy update and replica data synchronization are separate operations.

### Checking synchronization of the new group {#check-sync}

Before clearing `write_only` on the replacement, use your cluster's operational procedure to confirm that its replicas have received up-to-date data for the subsystem. {{ ydb-short-name }} has no single synchronization indicator for all three subsystems. Waiting one minute, seeing replicas in [`CMS`](../../../reference/ydb-ui/index.md), and matching node configurations do not guarantee synchronization. If you cannot confirm synchronization, pause the migration before switching reads or removing any groups.

## Checking support for selection by ring index {#ring-index-compatibility}

{% include [state-storage-ring-index-experimental-warning](../../../_includes/state-storage-ring-index-experimental-warning.md) %}

Selection by ring index requires a server build that includes [the implementation of ring-index selection and SelfHeal support](https://github.com/ydb-platform/ydb/pull/61733). In a {{ ydb-short-name }} source checkout with up-to-date release tags, `git tag --contains 9b32a13904083007ce2c7dfc198c18ec5e356d06` lists the tags that include this change. For a build with a backport, verify the change against the build's source revision.

Before enabling [`enable_state_storage_self_heal_ring_index_selection`](../../../contributor/metadata-distribution.md#self-heal) or setting `use_ring_index_for_node_selection` manually, open the [Nodes page in Monitoring](../../deployment-options/manual/update-executable.md#upgrade_check). Verify that every static and dynamic node runs a build with this support. Check the images and packages used to start or replace nodes as well.

## Rolling back to a version without ring-index selection {#ring-index-rollback}

Complete these steps while all nodes still run a version that supports selection by ring index.

1. Fetch a fresh `config.yaml` with `ydb [global options...] admin cluster config fetch > config.yaml`. In the [`feature_flags`](../../../reference/configuration/feature_flags.md#configuration) section, set `enable_state_storage_self_heal_ring_index_selection: false`. In `self_management_config`, set the [automatic management option](../../concepts/selfheal-metadata-distribution.md#automatic-management) to `false` for each affected subsystem. Use `automatic_state_storage_management` for State Storage, `automatic_state_storage_board_management` for Board, and `automatic_scheme_board_management` for Scheme Board. Run [`ydb admin cluster config replace`](../../../reference/ydb-cli/commands/configuration/cluster/replace.md) with `-f config.yaml`.
2. After the command succeeds, [verify the configuration](#verify-result). Confirm that all the settings you changed are `false`. SelfHeal will skip subsequent steps for those subsystems. A previously committed step may have left two groups in place, including a group with `write_only: true`. Resume from the committed migration stage. If you cannot determine which group serves reads and which one to replace, defer the downgrade.
3. For each group with `use_ring_index_for_node_selection: true`, follow the [ring group migration procedure](#ring-group-migration). Omit `use_ring_index_for_node_selection` from the replacement. If a group is already marked `write_only` for removal, [verify that its replacement has synchronized](#check-sync) before removing it.
4. After removing the old groups, [repeat the check on all nodes](#verify-result). In `domains_config`, inspect `explicit_state_storage_config`, `explicit_state_storage_board_config`, and `explicit_scheme_board_config`. Check every `ring_groups` entry, including groups marked `write_only`. If a subsystem stores its only group in its top-level `ring` field, check that field as well. Start the rolling downgrade only when `use_ring_index_for_node_selection` is absent or `false` in every group and all nodes have received the final configuration.
