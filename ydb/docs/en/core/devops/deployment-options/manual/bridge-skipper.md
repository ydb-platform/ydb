# Managing a cluster with YDB Bridge Skipper

{% include [feature_enterprise.md](../../../_includes/feature_enterprise.md) %}

YDB Bridge Skipper manages one {{ ydb-short-name }} cluster in [bridge mode](../../../concepts/bridge.md). Use its web interface to change the primary [pile](../../../concepts/glossary.md#pile), take a pile offline for maintenance, and rejoin it.

## Cluster health {#observe}

On the Skipper host, open `http://127.0.0.1:8080/`. If you configured a different address, use the value of `http.listen`. If **State stale** appears, run [bridge list](bridge-management.md#list) to get the current roles and generation.

For a planned switchover, choose a pile whose card shows both the `SYNCHRONIZED` [state](../../../concepts/bridge.md#pile-states) and a **Healthy** assessment. This pile will take over the primary role (`PRIMARY`).

| Assessment | Meaning |
| --- | --- |
| **Healthy** | Skipper has detected no storage issues in the pile. |
| **Replicating** | Replication is in progress. The pile cannot take over as primary yet. |
| **Failed** | Skipper has detected signs of a storage failure. |
| **Lost** | Connectivity reports indicate that a quorum of nodes is unreachable. |
| **Unknown** | Skipper lacks enough recent data to assess the pile. |

Click **Details** on the pile card. **Current assessment** explains the verdict and shows how long ago Skipper sent the latest request (**Last sample**). **Endpoint observations** lists errors by node.

The **Databases** table shows each database's [storage mode](../../../concepts/bridge.md#storage-pools) (**Mode**), copy locations (**Pile**), and **Sync status**. If a database stores all its data in `pile-a`, taking that pile offline makes the database unavailable.

## Operating modes {#modes}

Changing the mode affects all sessions. Skipper retains the selected mode across restarts.

- **Observe**. Skipper prepares plans without submitting changes. This is the initial mode when Skipper starts with an empty state directory. To return to **Observe**, turn off the active switch.
- **Manual**. [Approve each submission](#review) in the web interface.
- **Auto**. Skipper performs failover automatically and may retry requests. Clicking **Enable Auto** can immediately submit the **Current Ready plan**, even if database information is unavailable. Use **Auto** only on configurations tested under load and during failures.

{% note warning %}

Use one controller. During a network partition, two controllers could disconnect opposite sides and cause [split brain](../../../concepts/bridge.md#split-brain). Switch to **Observe** before making changes through the [CLI](bridge-management.md). Previously submitted requests may still complete.

{% endnote %}

## Review and execute a plan {#review}

Enable **Manual**. To open a plan, select an action under **More** on a pile card or click **Review failover** during an incident.

1. **Before** shows the current pile state. **Submitted / after overlay** shows the proposed update. For example, when you select `pile-b` as the new primary, its row shows `SYNCHRONIZED` → `PROMOTED`.
1. Compare `expected_generation` in **Exact update / Copy CLI** with `Generation` in the [bridge list](bridge-management.md#list) output. If the values differ, the plan is stale.
1. If Skipper warns about database availability, click **Cancel** if an interruption is unacceptable. Otherwise, select **I accept the database availability risk for this plan**.
1. If the plan is stale, 120 seconds have elapsed, or the warnings have changed, click **Refresh plan** and start over. Otherwise, click **Execute** for the selected action.

After submission, track changes in **Transition history**. The pile cards show the final states.

### If the outcome is unknown {#pending}

After a timeout or an `AMBIGUOUS` outcome, switch to **Observe**. Do not repeat the command. The original request may still take effect.

1. In **Exact request and attempt status**, locate `expected_generation` and `update` for this operation. If the attempt details are unavailable, use the original plan.
1. Run [bridge list](bridge-management.md#list) for each reachable pile. Specify a node address from that pile before `admin`, for example, `-e grpcs://ydb-a1.example:2135`.
1. If `Generation` does not exceed `expected_generation` or the responses disagree, keep Skipper in **Observe** and do not change the configuration.
1. If the nodes agree on a newer generation, compare the roles with the expected outcome. For example, during a planned switchover, the new primary moves from `PROMOTED` to `PRIMARY`. **Transition history** shows these changes. If you cannot confirm the outcome, stay in **Observe**. A higher generation alone does not confirm that the request took effect.

## Planned maintenance on the primary pile {#maintenance}

In this two-pile cluster, `pile-a` is `PRIMARY`, and `pile-b` is `SYNCHRONIZED` and **Healthy**. [Approve a separate plan](#review) for each action.

1. On the `pile-b` card, select **Switchover here**. Wait for `pile-b` to move from `PROMOTED` to `PRIMARY` and for `pile-a` to become `SYNCHRONIZED`.
1. On the `pile-a` card, select **Take offline**. Stop its nodes only after the state changes to `DISCONNECTED`. While the pile is `SUSPENDED`, the cluster still needs those nodes to complete the operation. During maintenance, `pile-b` has no standby.
1. After maintenance, start the nodes in `pile-a`, restore connectivity, and select **Rejoin**. Wait for `NOT_SYNCHRONIZED` to change to `SYNCHRONIZED`. Repeating **Rejoin** can restart synchronization.
1. To return the `PRIMARY` role to `pile-a`, wait for **Healthy** and select **Switchover here** on its card.

## Failover {#failover}

While **Confirming failure** is displayed, Skipper collects evidence and blocks planned operations. In **Auto**, Skipper submits the plan as soon as it is ready. For manual failover, enable **Manual**.

1. When **Plan ready** appears, click **Review failover**. Expand **Evidence and reasons** to see each pile's assessment (`verdict`) and the evidence behind it (`reasons`).
1. **Submitted / after overlay** must show `DISCONNECTED` for all failed piles. If the primary failed, the same request must assign `PRIMARY` to a synchronized pile.
1. [Approve the plan](#review) only after the failed piles have stopped or been isolated. Otherwise, they could resume serving requests independently.

After failover, run [bridge list](bridge-management.md#list). The output should show one `PRIMARY` and `DISCONNECTED` for each failed pile. After repairs, use [Rejoin](#maintenance) to bring each pile back online.

| Blocker | Action |
| --- | --- |
| `NO_CANDIDATE` | Skipper could not select a new primary. Click **Details** on the standby pile card. **Current assessment** explains the verdict. **Endpoint observations** lists `SelfCheck` errors. Restore connectivity to unreachable nodes. Do not disconnect the primary without a ready plan. |
| `VIEW_CONFLICT` | Nodes report different states at the same generation. Switch to **Observe** and run [bridge list](bridge-management.md#list) against nodes in different piles, specifying each address in turn with `-e`. Do not change the configuration until the generations and roles agree. |
