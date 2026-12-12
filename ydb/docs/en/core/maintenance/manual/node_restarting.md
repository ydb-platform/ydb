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

Before replacing equipment, [check whether the {{ ydb-short-name }} process can be stopped](#restart_process). A request with the `--dry` flag performs a preliminary check only.

If you need to move VDisks off the host before replacing equipment, set [`cms_config.sentinel_config.evict_vdisks_status`](../../reference/configuration/cms_config.md#evict-vdisks-status) to `MAINTENANCE`. In this mode, healthy PDisks remain `ACTIVE` during [planned VDisk relocation](../../devops/concepts/selfheal-storage.md#planned-maintenance).

1. Run the command with the `--evict-vdisks` flag to start relocation and request maintenance permission for one host.

   ```bash
   ydbd cms request restart host <node_id> --user <user> --duration 60 --evict-vdisks
   ```

   Replace `<node_id>` with the ID of the node on that host and `<user>` with your CMS username. The `--duration 60` option sets the permission duration in minutes.

1. If CMS returns `DISALLOW_TEMP` and a `RequestId`, save the ID and check the same request using the same username.

   ```bash
   ydbd cms request check <request_id> --user <user>
   ```

   Replace `<request_id>` with the returned `RequestId`.

1. Wait for `ALLOW` and for replication to complete. Shut down the host while the CMS permission is valid.

To make sure that disabling the dynamic node doesn't affect query handling, drain the tablets from this node first.

Go to the [Hive web-viewer](../../reference/ydb-ui/hive.md) page.
Click "View Nodes" to see a list of all nodes.

Before disabling the node, first disable the transfer of tablets through the Active button, then click Drain, and wait for all the tablets to be moved away.
