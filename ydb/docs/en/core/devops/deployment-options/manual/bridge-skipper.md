# Managing a cluster with YDB Bridge Skipper

{% include [feature_enterprise.md](../../../_includes/feature_enterprise.md) %}

YDB Bridge Skipper is a separate service that monitors one {{ ydb-short-name }} cluster in [bridge mode](../../../concepts/bridge.md). Use its web interface to check each part of the cluster (a [pile](../../../concepts/glossary.md#pile)), move the primary role (`PRIMARY`), take a pile offline, or rejoin it. Skipper can also perform automatic failover when it confirms a failure.

## Check cluster health {#observe}

Open the URL your administrator provided. On the Skipper host, the default is `http://127.0.0.1:8080/`. Check the cluster ID and pile names against your deployment. If the displayed state is stale, use [bridge list](bridge-management.md#list) to check the state through reachable nodes.

Each pile card displays both the [pile state](../../../concepts/bridge.md#pile-states) in the cluster and Skipper's health assessment. For example, `SYNCHRONIZED` describes replication at the pile level. A planned switchover to that pile also requires a current **Healthy** assessment.

| Assessment | What to check |
| --- | --- |
| **Healthy** | Skipper has enough recent evidence of pile health. Check the availability of individual databases as well. |
| **Replicating** | Replication is in progress. Wait for it to finish before moving the primary role to this pile. |
| **Failed** or **Lost** | Skipper has detected evidence of storage failure or loss of connectivity to a quorum of nodes. Check the reason and wait for confirmation. |
| **Unknown** | Skipper lacks enough evidence. Check the age of observations and look for errors in **Logs**. The card may still show the last known assessment. |

In **Databases**, check the [storage mode](../../../concepts/bridge.md#storage-pools) and synchronization status of each critical database by pile. For example, if an ordinary database stores all its data in `pile-a`, taking that pile offline makes the database unavailable even if `pile-b` is `SYNCHRONIZED`.

## Select a mode {#modes}

The mode applies to all operators and persists across restarts.

- **Observe** is the initial mode when Skipper starts with an empty state directory. Skipper collects observations and calculates a failover plan. To return to this mode, turn off the active switch and wait for **Observe** with both switches off. Previously submitted requests can still complete.
- **Manual** lets you review and approve each operation. Each approval authorizes one submission.
- **Auto** performs failover only and can retry requests. Review the current plan before clicking **Enable Auto**. Skipper can submit it immediately, even when database diagnostics are unavailable. Use this mode only after validating the deployed builds under load and during failures.

{% note warning %}

Use a single controller. During a network partition, two controllers could disconnect opposite sides and cause [split brain](../../../concepts/bridge.md#split-brain). Before changing the cluster through the [CLI](bridge-management.md), switch Skipper to **Observe** and reconcile all earlier requests. Use the CLI to add or remove piles or convert the cluster.

{% endnote %}

## Review and execute a plan {#review}

Enable **Manual** and choose an action from the [maintenance example](#maintenance) or [failover procedure](#failover). Follow these steps for each operation.

1. Compare the pile states before and after the change. Open **Exact update / Copy CLI** and check the full list of changes and the receiving endpoint. Compare the expected generation in the plan with `Generation` in the latest [bridge list](bridge-management.md#list) output. The generation identifies the version of the bridge cluster state. If the values differ, refresh the plan. Check whether another synchronized pile will remain available for failover.
1. Read the database warnings. If Skipper reports a risk or cannot verify all databases, assess the impact on applications. Cancel if you cannot confirm that an interruption is acceptable. Otherwise, select **I accept the database availability risk for this plan**.
1. Click the **Execute** button for the action you reviewed. A plan is valid for up to 120 seconds. If the plan expires or the database impact changes, click **Refresh plan** and review the new plan.
1. Wait for the expected states on the pile cards and check **Transition history**. A handoff message means Skipper submitted the request. After the transition, verify that your application can read and write data.

After a timeout or an `AMBIGUOUS` outcome, the request might still take effect. Compare the latest attempt in **Logs**, the generation, and pile roles with [bridge list](bridge-management.md#list). Resolve the outcome before retrying.

If a planned action is unavailable, check the reason on the pile card. Skipper blocks planned operations while confirming a failure or when a failover plan is ready. For planned operations, Skipper must establish which piles participate in the cluster and assess each participant as **Healthy** or **Replicating**.

## Example of planned maintenance on the primary pile {#maintenance}

Suppose `pile-a` is `PRIMARY` and `pile-b` is `SYNCHRONIZED` and **Healthy**. To stop the nodes in `pile-a` for maintenance, [review and execute a separate plan](#review) for each change.

1. On the `pile-b` card, click **Switchover here**. Wait for `pile-b` to transition through `PROMOTED` to `PRIMARY` and for `pile-a` to become `SYNCHRONIZED`.
1. On the `pile-a` card, click **Take offline**. Wait for `DISCONNECTED` before stopping the nodes. In the intermediate `SUSPENDED` state, the cluster still needs those nodes to commit configuration changes. In this example, no alternate pile remains during maintenance.
1. After maintenance, start the nodes in `pile-a` and restore network connectivity. Click **Rejoin** for `pile-a`. Wait for it to move from `NOT_SYNCHRONIZED` to `SYNCHRONIZED`. Repeating a rejoin request can restart synchronization.
1. Check **Databases** and verify application access. To move `PRIMARY` back to `pile-a`, wait for **Healthy** and click **Switchover here** on that pile.

## Failover {#failover}

If a pile failure stalls writes, check Skipper's assessment and **Logs**. A single unreachable node is insufficient evidence of a pile failure.

1. In **Manual**, verify that the failed piles are stopped or isolated and cannot resume serving requests independently. If you see **Confirming failure**, wait for a decision. When **Plan ready** appears, click **Review failover**. Expand **Evidence and reasons** to check why Skipper proposes disconnecting each pile.
1. [Review the plan](#review). All failed piles must transition to `DISCONNECTED` in a single request. If the primary pile failed, also check which synchronized pile will become `PRIMARY`. Execute the plan.
1. After either manual or automatic failover, check the roles, database availability, and application access. Once you have repaired the disconnected piles, use **Rejoin** as in the [maintenance example](#maintenance).

If no pile qualifies to become primary (`NO_CANDIDATE`) or nodes report conflicting states at the same generation (`VIEW_CONFLICT`), send the blocker, generation, and relevant **Logs** entries to your administrator. **Manual** and **Auto** apply the same failover checks.
