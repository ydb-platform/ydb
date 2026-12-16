# Safe restart and shutdown of nodes

## Stopping/restarting a {{ ydb-short-name }} process on a node {#restart_process}

To make sure that the process is stoppable, follow these steps.

1. Access the node via SSH.

1. Execute the command

   ```bash
   ydbd cms request restart host {node_id} --user {user} --duration 60 --dry --reason 'some-reason'
   ```

   If the process is stoppable, you'll see `ALLOW`.

1. Stop the process

   ```bash
   sudo service ydbd stop
   ```

1. Restart the process if needed

   ```bash
    sudo service ydbd start
   ```

## Replacing equipment {#replace-hardware}

Before replacing equipment, [check whether the {{ ydb-short-name }} process can be stopped](#restart_process). In the command with the `--dry` flag, replace `{node_id}` with the host name registered in CMS. This lets CMS check all nodes on the host. A numeric node ID limits the check to a single node. A request with `--dry` performs a preliminary check only and does not grant permission to shut down the host.

The default mode for [planned VDisk relocation](../../devops/concepts/selfheal-storage.md#planned-maintenance) is `FAULTY`. In this mode, [Sentinel](../../concepts/glossary.md#cms) marks even healthy [PDisks](../../concepts/glossary.md#pdisk) as faulty. If you schedule maintenance for several PDisks in the same storage group at once, the number of disks marked as faulty may exceed the limit set by the [failure model](../../concepts/topology.md#cluster-config). This can block VDisk relocation.

To avoid this situation, set [`cms_config.sentinel_config.evict_vdisks_status`](../../reference/configuration/cms_config.md#evict-vdisks-status) to `MAINTENANCE`. Healthy PDisks remain `ACTIVE` and do not count as faulty in failure model checks. [SelfHeal](../../devops/concepts/selfheal-storage.md) relocates VDisks within a group one at a time, checking fault tolerance before each relocation.

If you need to move VDisks off the host before replacing equipment, follow these steps.

1. Before starting relocation, identify the affected storage groups using [{{ ydb-short-name }} DSTool](../../reference/ydb-dstool/index.md). This command lists VDisks of [dynamic groups](../../concepts/glossary.md#dynamic-group) only.

   ```bash
   ydb-dstool -e grpcs://ydb-02.example.com:2135 vdisk list --columns GroupId FQDN VSlotStatus
   ```

   Replace `grpcs://ydb-02.example.com:2135` with the [endpoint](../../reference/ydb-dstool/connect.md#endpoints) of a storage node in your cluster. Find all rows where `FQDN` matches the host scheduled for maintenance (`ydb-01.example.com` in this example) and record their `GroupId` values.

1. Request permission from CMS to perform maintenance on the host. The `--evict-vdisks` flag starts VDisk relocation.

   ```bash
   ydbd cms request restart host ydb-01.example.com --user admin --duration 60 --evict-vdisks
   ```

   Replace `ydb-01.example.com` with the name of the host scheduled for maintenance and `admin` with your CMS username. In this example, the permission is valid for 60 minutes from the time CMS grants it (`--duration 60`).

1. If CMS returns `DISALLOW_TEMP` and a `RequestId`, save the request ID. Check the request using the same username until CMS returns `ALLOW`.

   ```bash
   ydbd cms request check admin-r-123 --user admin
   ```

   Replace `admin-r-123` with the returned `RequestId`.

1. After receiving `ALLOW`, run the `vdisk list` command from the first step again. CMS permission does not guarantee that replication has finished. For each recorded `GroupId`, check the rows across all hosts and wait until every row shows `VSlotStatus = READY`. A status of `REPLICATING` means replication is still in progress.

1. If the host runs dynamic nodes, open the [Hive web-viewer](../../reference/ydb-ui/hive.md) and click **View Nodes**. Turn off **Active** for all dynamic nodes on this host to prevent new [tablets](../../concepts/glossary.md#tablet) from being placed on them. Then click **Drain** for each of these nodes and wait for all tablets to move to other nodes.

1. Verify that the CMS permission is still valid, then shut down the host.
