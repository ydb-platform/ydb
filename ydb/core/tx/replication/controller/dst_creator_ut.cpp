#include "dst_creator.h"
#include "dst_alterer.h"
#include "private_events.h"
#include "target_discoverer.h"
#include "topic_mirror.h"


#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/persqueue/public/cluster_tracker/cluster_tracker.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/public/partition_key_range/partition_key_range.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/replication/ut_helpers/mock_service.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_table.h>
#include <ydb/core/tx/replication/ut_helpers/test_topic.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/scope.h>

#include <atomic>
#include <functional>

namespace NKikimr::NReplication::NController {

namespace {

class TAttachmentAllocator: public TActorBootstrapped<TAttachmentAllocator> {
public:
    TAttachmentAllocator(TActorId txProxy, TActorId allocator)
        : TxProxy(txProxy)
        , Allocator(allocator)
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
    }

    STFUNC(StateWork) {
        Send(ev->Forward(ev->GetTypeRewrite() == TEvTxUserProxy::TEvAllocateTxId::EventType
            ? Allocator : TxProxy));
    }

private:
    const TActorId TxProxy;
    const TActorId Allocator;
};

class TAttachmentEventCounter: public TActorBootstrapped<TAttachmentEventCounter> {
public:
    TAttachmentEventCounter(TActorId recipient, ui32 type, std::shared_ptr<std::atomic<ui32>> count)
        : Recipient(recipient)
        , Type(type)
        , Count(std::move(count))
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
    }

    STFUNC(StateWork) {
        if (ev->GetTypeRewrite() == Type) {
            ++*Count;
        }
        Send(ev->Forward(Recipient));
    }

private:
    const TActorId Recipient;
    const ui32 Type;
    const std::shared_ptr<std::atomic<ui32>> Count;
};

} // anonymous namespace

Y_UNIT_TEST_SUITE(DstCreator) {
    using namespace NTestHelpers;

    Y_UNIT_TEST_TWIN(TopicRootPartitionCount, EmptyGraph) {
        TEnv env;
        auto& runtime = env.GetRuntime();
        const auto proxy = runtime.AllocateEdgeActor();
        TTopicMirrorSettings mirror;
        mirror.Config->SetConsumer("replicator");
        const auto creator = runtime.Register(CreateDstTopicCreator(
            env.GetSender(), env.GetSchemeshardId("/Root"), proxy,
            "/Root", env.GetPathId("/Root"), 1, 1, "/Root/Source", "/Root/Dst",
            std::move(mirror)));
        const auto request = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTopicRequest>(proxy);

        Ydb::Topic::DescribeTopicResult source;
        source.mutable_retention_period()->set_seconds(TDuration::Days(1).Seconds());
        auto* settings = source.mutable_partitioning_settings();
        settings->set_min_active_partitions(3);
        settings->set_max_active_partitions(8);
        settings->mutable_auto_partitioning_settings()->set_strategy(
            Ydb::Topic::AutoPartitioningStrategy::AUTO_PARTITIONING_STRATEGY_SCALE_UP);
        if (!EmptyGraph) {
            // Roots 0 and 1; root 0 has already split into 2 and 3.
            // Neither the active partition count nor min_active_partitions is the root count.
            auto* root = source.add_partitions();
            root->set_partition_id(0);
            root->set_active(false);
            root->add_child_partition_ids(2);
            root->add_child_partition_ids(3);
            auto* otherRoot = source.add_partitions();
            otherRoot->set_partition_id(1);
            otherRoot->set_active(true);
            for (ui32 id : {2, 3}) {
                auto* child = source.add_partitions();
                child->set_partition_id(id);
                child->set_active(true);
                child->add_parent_partition_ids(0);
            }
        }
        runtime.Send(new IEventHandle(creator, proxy, new TEvYdbProxy::TEvDescribeTopicResponse(
            NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), std::move(source)), 0, request->Cookie));

        const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        if (EmptyGraph) {
            UNIT_ASSERT(!result->Get()->IsSuccess());
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Source topic has no root partitions");
            return;
        }
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
        const auto description = env.GetDescription("/Root/Dst");
        const auto& topic = description.GetPathDescription().GetPersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(topic.GetTotalGroupCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(topic.PartitionsSize(), 2);
        THashSet<ui32> ids;
        for (const auto& partition : topic.GetPartitions()) {
            ids.insert(partition.GetPartitionId());
            UNIT_ASSERT_VALUES_EQUAL(partition.ParentPartitionIdsSize(), 0);
        }
        UNIT_ASSERT(ids.contains(0));
        UNIT_ASSERT(ids.contains(1));
        const auto& strategy = topic.GetPQTabletConfig().GetPartitionStrategy();
        UNIT_ASSERT_VALUES_EQUAL(strategy.GetMinPartitionCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(strategy.GetMaxPartitionCount(), NPQ::MAX_TOPIC_PARTITIONS);

        NKikimrReplication::TConnectionParams connection;
        connection.SetEndpoint(env.GetEndpoint());
        connection.SetDatabase("/Root");
        runtime.Register(CreateDstTopicAlterer(env.GetSender(), env.GetSchemeshardId("/Root/Dst"),
            1, 1, env.GetPathId("/Root/Dst"), TReplication::EState::Ready,
            TTopicMirrorSettings(connection, "/Root/Source", "replicator")));
        const auto activated = runtime.GrabEdgeEvent<TEvPrivate::TEvAlterDstResult>(env.GetSender());
        UNIT_ASSERT_C(activated->Get()->IsSuccess(), activated->Get()->Error);

        const auto afterActivation = env.GetDescription("/Root/Dst");
        const auto& activatedTopic = afterActivation.GetPathDescription().GetPersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(activatedTopic.PartitionsSize(), 2);
        for (const auto& partition : activatedTopic.GetPartitions()) {
            UNIT_ASSERT(ids.contains(partition.GetPartitionId()));
            UNIT_ASSERT_VALUES_EQUAL(partition.ParentPartitionIdsSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(partition.ChildPartitionIdsSize(), 0);
            UNIT_ASSERT(partition.GetStatus() == NKikimrPQ::ETopicPartitionStatus::Active);
        }
        const auto& activatedConfig = activatedTopic.GetPQTabletConfig();
        UNIT_ASSERT(activatedConfig.GetPartitionConfig().HasMirrorFrom());
        UNIT_ASSERT_VALUES_EQUAL(activatedConfig.GetPartitionStrategy().GetMinPartitionCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(activatedConfig.GetPartitionStrategy().GetMaxPartitionCount(), NPQ::MAX_TOPIC_PARTITIONS);
    }

    Y_UNIT_TEST(TopicSwitchoverChecksStrategyAndGraph) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableTopicReplication(true);
        TEnv env(flags);
        auto& runtime = env.GetRuntime();
        auto topic = MakeTopicDescription({.Name = "Dst"});
        topic->SetTotalGroupCount(2);
        auto* strategy = topic->MutablePQTabletConfig()->MutablePartitionStrategy();
        strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
        strategy->SetMinPartitionCount(2);
        strategy->SetMaxPartitionCount(8);
        UNIT_ASSERT_VALUES_EQUAL(env.CreateTopic("/Root", *topic), NMsgBusProxy::MSTATUS_OK);
        topic->SetName("Unsplit");
        UNIT_ASSERT_VALUES_EQUAL(env.CreateTopic("/Root", *topic), NMsgBusProxy::MSTATUS_OK);

        const auto schemeShard = env.GetSchemeshardId("/Root/Dst");
        const auto beforeSplit = env.GetDescription("/Root/Dst");
        const auto& roots = beforeSplit.GetPathDescription().GetPersQueueGroup().GetPartitions();
        const auto root = FindIf(roots, [](const auto& partition) { return partition.GetPartitionId() == 0; });
        UNIT_ASSERT(root != roots.end());
        constexpr ui64 txId = 300500;
        auto splitRequest = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShard);
        auto& tx = *splitRequest->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup);
        tx.SetWorkingDir("/Root");
        tx.SetInternal(true);
        auto* alter = tx.MutableAlterPersQueueGroup();
        alter->SetName("Dst");
        auto* split = alter->AddSplit();
        split->SetPartition(0);
        split->SetSplitBoundary(NPQ::MiddleOf(root->GetKeyRange().GetFromBound(), root->GetKeyRange().GetToBound()));
        split->AddChildPartitionIds(2);
        split->AddChildPartitionIds(3);
        const auto splitResult = env.Send<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(
            schemeShard, std::move(splitRequest));
        UNIT_ASSERT_VALUES_EQUAL_C(splitResult->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
            splitResult->Get()->Record.GetReason());
        env.Send<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(schemeShard,
            new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(txId));

        // Only /Root/Dst has split partition 0 into 2 and 3. The unsplit topic can
        // catch up by replaying the split, but the reverse would require undoing it.
        const auto checkSwitchover = [&](const TString& src, const TString& dst) {
            TTopicMirrorSettings mirror;
            mirror.Config->SetConsumer("replicator");
            runtime.Register(CreateDstTopicCreator(env.GetSender(), schemeShard, env.GetYdbProxy(),
                "/Root", env.GetPathId("/Root"), 1, 1, src, dst, std::move(mirror), true));
            return runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        };
        const auto behind = checkSwitchover("/Root/Dst", "/Root/Unsplit");
        UNIT_ASSERT_C(behind->Get()->IsSuccess(), behind->Get()->Error);
        const auto ahead = checkSwitchover("/Root/Unsplit", "/Root/Dst");
        UNIT_ASSERT(!ahead->Get()->IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(ahead->Get()->Error, "unexpected destination partition");

        auto fixed = MakeTopicDescription({.Name = "FixedDst"});
        UNIT_ASSERT_VALUES_EQUAL(env.CreateTopic("/Root", *fixed), NMsgBusProxy::MSTATUS_OK);
        fixed->SetName("FixedSrc");
        fixed->SetTotalGroupCount(2);
        UNIT_ASSERT_VALUES_EQUAL(env.CreateTopic("/Root", *fixed), NMsgBusProxy::MSTATUS_OK);
        const auto missingRoot = checkSwitchover("/Root/FixedSrc", "/Root/FixedDst");
        UNIT_ASSERT(!missingRoot->Get()->IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(missingRoot->Get()->Error, "missing root partition 1");

        // Discovery must let a switchover graph reach the creator's compatibility check.
        for (const bool switchover : {false, true}) {
            NKikimrReplication::TReplicationConfig config;
            config.MutableConsistencySettings()->MutableRow();
            if (switchover) {
                config.SetBootstrap(NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER);
            }
            auto* target = config.MutableSpecific()->AddTargets();
            target->SetSrcPath("/Root/Dst");
            target->SetDstPath("/Root/Replica");
            runtime.Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(), config));
            const auto discovered = runtime.GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL(discovered->Get()->IsSuccess(), switchover);
        }

        const auto described = env.Send<TEvYdbProxy::TEvDescribeTopicResponse>(env.GetYdbProxy(),
            new TEvYdbProxy::TEvDescribeTopicRequest("/Root/Dst", {}));
        UNIT_ASSERT_C(described->Get()->Result.IsSuccess(), described->Get()->Result.GetIssues().ToString());
        const auto baseline = NYdb::TProtoAccessor::GetProto(described->Get()->Result.GetTopicDescription());
        UNIT_ASSERT_VALUES_EQUAL(baseline.partitions_size(), 4);
        const auto partition = [](Ydb::Topic::DescribeTopicResult& description, i64 id) {
            for (auto& part : *description.mutable_partitions()) {
                if (part.partition_id() == id) {
                    return &part;
                }
            }
            UNIT_FAIL("Missing partition " << id);
            return description.mutable_partitions(0);
        };
        struct TCase {
            TString Name;
            std::function<void(Ydb::Topic::DescribeTopicResult&)> Change;
            TString Error;
        };
        const TVector<TCase> cases = {
            {"matching", [](auto&) {}, {}},
            {"order", [&](auto& source) {
                source.mutable_partitions()->SwapElements(0, 3);
                partition(source, 0)->mutable_child_partition_ids()->SwapElements(0, 1);
            }, {}},
            {"different limits", [](auto& source) {
                source.mutable_partitioning_settings()->set_min_active_partitions(3);
                source.mutable_partitioning_settings()->set_max_active_partitions(16);
            }, {}},
            {"strategy", [](auto& source) {
                source.mutable_partitioning_settings()->mutable_auto_partitioning_settings()->set_strategy(
                    Ydb::Topic::AUTO_PARTITIONING_STRATEGY_PAUSED);
            }, "matching auto-partitioning strategies"},
            {"id", [&](auto& source) { partition(source, 3)->set_partition_id(17); }, "unexpected destination partition"},
            {"parents", [&](auto& source) {
                partition(source, 0)->clear_child_partition_ids();
                partition(source, 1)->add_child_partition_ids(2);
                partition(source, 1)->add_child_partition_ids(3);
                partition(source, 2)->set_parent_partition_ids(0, 1);
                partition(source, 3)->set_parent_partition_ids(0, 1);
            }, "partition graph mismatch"},
            {"different split boundary", [&](auto& source) {
                partition(source, 2)->mutable_key_range()->set_to_bound("different");
                partition(source, 3)->mutable_key_range()->set_from_bound("different");
            }, "key range mismatch"},
            {"missing lower bound", [&](auto& source) {
                partition(source, 3)->mutable_key_range()->clear_from_bound();
            }, "key range mismatch at partition 3"},
            {"missing upper bound", [&](auto& source) {
                partition(source, 2)->mutable_key_range()->clear_to_bound();
            }, "key range mismatch at partition 2"},
            {"duplicate", [&](auto& source) { partition(source, 1)->set_partition_id(0); }, "duplicate source partition ID"},
        };
        for (const auto& test : cases) {
            auto source = baseline;
            test.Change(source);
            const auto proxy = runtime.AllocateEdgeActor();
            TTopicMirrorSettings mirror;
            mirror.Config->SetConsumer("replicator");
            const auto creator = runtime.Register(CreateDstTopicCreator(env.GetSender(), schemeShard, proxy,
                "/Root", env.GetPathId("/Root"), 1, 1, "/Root/Source", "/Root/Dst", std::move(mirror), true));
            const auto request = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTopicRequest>(proxy);
            runtime.Send(new IEventHandle(creator, proxy, new TEvYdbProxy::TEvDescribeTopicResponse(
                NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), std::move(source)), 0, request->Cookie));
            const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->IsSuccess(), test.Error.empty(), test.Name << ": " << result->Get()->Error);
            if (!test.Error.empty()) {
                UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, test.Error);
            }
        }

        // Switchover skips creation: activation must initialize limits on the existing graph.
        const auto beforeActivation = env.GetDescription("/Root/Dst");
        NKikimrReplication::TConnectionParams connection;
        connection.SetEndpoint(env.GetEndpoint());
        connection.SetDatabase("/Root");
        runtime.Register(CreateDstTopicAlterer(env.GetSender(), schemeShard, 1, 1,
            env.GetPathId("/Root/Dst"), TReplication::EState::Ready,
            TTopicMirrorSettings(connection, "/Root/Source", "replicator"), true));
        const auto activated = runtime.GrabEdgeEvent<TEvPrivate::TEvAlterDstResult>(env.GetSender());
        UNIT_ASSERT_C(activated->Get()->IsSuccess(), activated->Get()->Error);
        const auto afterActivation = env.GetDescription("/Root/Dst");
        const auto& activatedTopic = afterActivation.GetPathDescription().GetPersQueueGroup();
        const auto& activatedConfig = activatedTopic.GetPQTabletConfig();
        UNIT_ASSERT(activatedConfig.GetPartitionConfig().HasMirrorFrom());
        UNIT_ASSERT_VALUES_EQUAL(activatedConfig.GetPartitionStrategy().GetMinPartitionCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(activatedConfig.GetPartitionStrategy().GetMaxPartitionCount(), NPQ::MAX_TOPIC_PARTITIONS);
        const auto& oldPartitions = beforeActivation.GetPathDescription().GetPersQueueGroup().GetPartitions();
        UNIT_ASSERT_VALUES_EQUAL(activatedTopic.PartitionsSize(), oldPartitions.size());
        for (const auto& p : activatedTopic.GetPartitions()) {
            const auto old = FindIf(oldPartitions, [&](const auto& item) { return item.GetPartitionId() == p.GetPartitionId(); });
            UNIT_ASSERT(old != oldPartitions.end());
            UNIT_ASSERT_VALUES_EQUAL(p.SerializeAsString(), old->SerializeAsString());
        }
    }

    void SetImportState(TEnv<>& env, const TString& path,
            NKikimrSchemeOp::TTableReplicationConfig::EImportState state,
            EConsistencyLevel consistency = EConsistencyLevel::Row) {
        const auto schemeShardId = env.GetSchemeshardId(path);
        static std::atomic<ui64> nextTxId{100500};
        const ui64 txId = nextTxId++;
        auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShardId);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        tx.SetInternal(true);
        env.GetPathId(path).ToProto(tx.MutableAlterTable()->MutablePathId());
        auto& config = *tx.MutableAlterTable()->MutableReplicationConfig();
        FillReplicationConfig(config, EReplicationMode::ReadOnly, consistency);
        config.SetImportState(state);
        auto result = env.Send<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(schemeShardId, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted, result->Get()->Record.GetReason());
        env.Send<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(schemeShardId,
            new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(txId));
    }

    void CheckTableReplica(
            const TTestTableDescription& tableDesc,
            const NKikimrSchemeOp::TTableDescription& replicatedDesc,
            EReplicationMode mode = EReplicationMode::ReadOnly,
            EConsistencyLevel consistency = EConsistencyLevel::Row)
    {
        UNIT_ASSERT_VALUES_EQUAL(replicatedDesc.KeyColumnNamesSize(), tableDesc.KeyColumns.size());
        for (ui32 i = 0; i < replicatedDesc.KeyColumnNamesSize(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(replicatedDesc.GetKeyColumnNames(i), tableDesc.KeyColumns[i]);
        }

        UNIT_ASSERT_VALUES_EQUAL(replicatedDesc.ColumnsSize(), tableDesc.Columns.size());
        for (ui32 i = 0; i < replicatedDesc.ColumnsSize(); ++i) {
            auto pred = [name = replicatedDesc.GetColumns(i).GetName()](const auto& column) {
                return name == column.Name;
            };

            UNIT_ASSERT(FindIfPtr(tableDesc.Columns, pred));
        }

        TString error;
        UNIT_ASSERT_C(CheckReplicationConfig(replicatedDesc.GetReplicationConfig(), mode, consistency, error), error);
    }

    // BOOTSTRAP = 'SWITCHOVER': the destination is an ordinary writable table, as the old primary's
    // the controller turns it into a replica in place instead of creating one.
    TTestTableDescription PlainTable(const TString& name) {
        return TTestTableDescription{
            .Name = name,
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
            .ReplicationConfig = Nothing(),
        };
    }

    NKikimrScheme::EStatus RunSwitchover(TEnv<>& env, bool switchover) {
        const auto src = PlainTable("Table");
        env.CreateTable("/Root", *MakeTableDescription(src));
        env.CreateTable("/Root", *MakeTableDescription(PlainTable("Replica")));
        UNIT_ASSERT_VALUES_EQUAL(
            env.GetDescription("/Root/Replica").GetPathDescription().GetTable().GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Table"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"),
            1 /* rid */, 1 /* tid */, TReplication::ETargetKind::Table, "/Root/Table", "/Root/Replica",
            EReplicationMode::ReadOnly, EConsistencyLevel::Row, false /* initialScan */,
            TReplication::EState::Ready, switchover
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        return ev->Get()->Status;
    }

    Y_UNIT_TEST(SwitchoverDemotesTableInPlace) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        UNIT_ASSERT_VALUES_EQUAL(RunSwitchover(env, true), NKikimrScheme::StatusSuccess);

        // Keep the description alive: GetDescription returns by value.
        auto desc = env.GetDescription("/Root/Replica");
        const auto& replica = desc.GetPathDescription().GetTable();
        CheckTableReplica(PlainTable("Table"), replica, EReplicationMode::ReadOnly, EConsistencyLevel::Row);
        // The attach path requires a completed import of a table it did not create; taking over
        // one that already holds its data satisfies that by definition.
        UNIT_ASSERT_VALUES_EQUAL(replica.GetReplicationConfig().GetImportState(),
            NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
    }

    Y_UNIT_TEST(SwitchoverAcceptsAnAlreadyDemotedTable) {
        // The demote may commit while its reply is lost on a broken pipe. The retry must not
        // replay it -- its ApplyIf names the path version from before the demote bumped it, so a
        // replay is refused and would leave the destination a read-only replica with no
        // replication. Instead the creator describes the destination again, which has to accept a
        // demote that is already done. This is that acceptance, reached directly.
        TEnv env;
        env.CreateTable("/Root", *MakeTableDescription(PlainTable("Table")));

        auto demoted = PlainTable("Replica");
        demoted.ReplicationConfig = TTestTableDescription::TReplicationConfig::Default();
        env.CreateTable("/Root", *MakeTableDescription(demoted));
        SetImportState(env, "/Root/Replica",
            NKikimrSchemeOp::TTableReplicationConfig::IMPORTED, EConsistencyLevel::Row);

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Replica"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"),
            1 /* rid */, 1 /* tid */, TReplication::ETargetKind::Table, "/Root/Table", "/Root/Replica",
            EReplicationMode::ReadOnly, EConsistencyLevel::Row, false /* initialScan */,
            TReplication::EState::Ready, true /* switchover */
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSuccess);

        auto desc = env.GetDescription("/Root/Replica");
        const auto& replica = desc.GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(replica.GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        UNIT_ASSERT_VALUES_EQUAL(replica.GetReplicationConfig().GetImportState(),
            NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
    }

    Y_UNIT_TEST(SwitchoverReportsAPermanentlyRefusedDemote) {
        // A demote can be refused for good -- a destination that is part of a backup collection,
        // say -- and not because its ApplyIf version moved. Reconciling such a refusal by
        // describing the destination and preparing the same alter again would spin forever, so an
        // unchanged destination ends the attempt with the reason the operator has to act on.
        // Simulated: the refusal is injected through an observer, which real threads do not run.
        TEnv env(true, ERuntimeMode::Simulated);
        env.CreateTable("/Root", *MakeTableDescription(PlainTable("Table")));
        env.CreateTable("/Root", *MakeTableDescription(PlainTable("Replica")));

        ui32 demotes = 0;
        auto& runtime = env.GetRuntime();
        auto observer = runtime.AddObserver<TEvPipeCache::TEvForward>(
            [&](TEvPipeCache::TEvForward::TPtr& ev) {
                auto* forwarded = ev->Get()->Ev.Get();
                if (!forwarded || forwarded->Type()
                        != NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType) {
                    return;
                }
                const auto& record = static_cast<
                    NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction*>(forwarded)->Record;
                if (!record.TransactionSize()
                        || !record.GetTransaction(0).GetAlterTable().HasReplicationConfig()) {
                    return;
                }
                if (++demotes > 1) {
                    // Let a second attempt through: a spin then ends in success and fails the
                    // assertions below at once, instead of hanging until the runner gives up.
                    return;
                }
                // Answer as SchemeShard does for a table it will not alter at all.
                runtime.Send(new IEventHandle(ev->Sender, ev->Recipient,
                    new NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult(
                        NKikimrScheme::StatusPreconditionFailed, record.GetTxId(), 0,
                        "Alter schema forbidden: table is part of a backup collection"),
                    0, ev->Cookie));
                ev.Reset();
            });

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Replica"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"),
            1 /* rid */, 1 /* tid */, TReplication::ETargetKind::Table, "/Root/Table", "/Root/Replica",
            EReplicationMode::ReadOnly, EConsistencyLevel::Row, false /* initialScan */,
            TReplication::EState::Ready, true /* switchover */
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusPreconditionFailed);
        UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, "backup collection");
        UNIT_ASSERT_VALUES_EQUAL(demotes, 1);
        UNIT_ASSERT_VALUES_EQUAL(
            env.GetDescription("/Root/Replica").GetPathDescription().GetTable().GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
    }

    Y_UNIT_TEST(WithoutSwitchoverAPlainTableIsRefused) {
        // Without the mode the same destination is rejected, which is what makes the demote the
        // operator's explicit decision rather than a side effect of creating a replication.
        TEnv env;
        UNIT_ASSERT_VALUES_EQUAL(RunSwitchover(env, false), NKikimrScheme::StatusSchemeError);
        UNIT_ASSERT_VALUES_EQUAL(
            env.GetDescription("/Root/Replica").GetPathDescription().GetTable().GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
    }

    void Basic(
            const TString& replicatedPath,
            EReplicationMode mode = EReplicationMode::ReadOnly,
            EConsistencyLevel consistency = EConsistencyLevel::Row)
    {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        const auto tableDesc = TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
            .ReplicationConfig = Nothing(),
        };

        env.CreateTable("/Root", *MakeTableDescription(tableDesc));
        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Table"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"),
            1 /* rid */, 1 /* tid */, TReplication::ETargetKind::Table, "/Root/Table", replicatedPath, mode, consistency
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSuccess);

        auto desc = env.GetDescription(replicatedPath);
        const auto& replicatedDesc = desc.GetPathDescription().GetTable();

        CheckTableReplica(tableDesc, replicatedDesc, mode, consistency);
        UNIT_ASSERT(!replicatedDesc.GetReplicationConfig().HasImportState());
    }

    // The destination of a table with a serial column has to get the sequence as well: the column
    // default references it, and the sequence position is then advanced by replication.
    void WithSerialColumn(bool withLiteralDefault) {
        TEnv env;

        NKikimrSchemeOp::TIndexedTableCreationConfig config;
        auto& tableDesc = *config.MutableTableDescription();
        tableDesc.SetName("Table");
        {
            auto* column = tableDesc.AddColumns();
            column->SetName("id");
            column->SetType("Int64");
            column->SetDefaultFromSequence("_serial_column_id");
        }
        {
            auto* column = tableDesc.AddColumns();
            column->SetName("value");
            column->SetType("Utf8");
            if (withLiteralDefault) {
                auto* literal = column->MutableDefaultFromLiteral();
                literal->mutable_type()->set_type_id(Ydb::Type::UTF8);
                literal->mutable_value()->set_text_value("default message");
            }
        }
        tableDesc.AddKeyColumnNames("id");
        {
            auto* sequence = config.AddSequenceDescription();
            sequence->SetName("_serial_column_id");
            sequence->SetMinValue(1);
            sequence->SetDataType("Int64");
            sequence->MutableSetVal()->SetNextValue(42);
            sequence->MutableSetVal()->SetNextUsed(true);
        }

        env.CreateIndexedTable("/Root", config);
        UNIT_ASSERT(env.GetDescription("/Root/Table").GetPathDescription().HasTable());

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Table"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"),
            1 /* rid */, 1 /* tid */, TReplication::ETargetKind::Table, "/Root/Table", "/Root/Table_replica",
            EReplicationMode::ReadOnly, EConsistencyLevel::Row
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSuccess);

        auto desc = env.GetDescription("/Root/Table_replica");
        const auto& replicatedDesc = desc.GetPathDescription().GetTable();

        const auto* idColumn = FindIfPtr(replicatedDesc.GetColumns(), [](const auto& column) {
            return column.GetName() == "id";
        });
        UNIT_ASSERT(idColumn);
        UNIT_ASSERT_VALUES_EQUAL(idColumn->GetDefaultFromSequence(), "_serial_column_id");

        UNIT_ASSERT_VALUES_EQUAL(replicatedDesc.SequencesSize(), 1);
        const auto& sequence = replicatedDesc.GetSequences(0);
        UNIT_ASSERT_VALUES_EQUAL(sequence.GetName(), "_serial_column_id");
        UNIT_ASSERT_VALUES_EQUAL(sequence.GetDataType(), "Int64");

        if (withLiteralDefault) {
            const auto* valueColumn = FindIfPtr(replicatedDesc.GetColumns(), [](const auto& column) {
                return column.GetName() == "value";
            });
            UNIT_ASSERT(valueColumn);
            UNIT_ASSERT(valueColumn->HasDefaultFromLiteral());
            UNIT_ASSERT_VALUES_EQUAL(valueColumn->GetDefaultFromLiteral().SerializeAsString(),
                tableDesc.GetColumns(1).GetDefaultFromLiteral().SerializeAsString());
        }

        // The sequence position is only returned by a table describe asked for it, the scheme
        // description above never has it.
        env.RunCall([&] {
            NYdb::NTable::TTableClient client(env.GetDriver());
            auto session = client.CreateSession().GetValueSync().GetSession();
            auto result = session.DescribeTable("/Root/Table_replica",
                NYdb::NTable::TDescribeTableSettings().WithSetVal(true)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            const auto columns = result.GetTableDescription().GetTableColumns();
            const auto* column = FindIfPtr(columns, [](const auto& column) {
                return column.Name == "id";
            });
            UNIT_ASSERT(column);
            UNIT_ASSERT(column->SequenceDescription);
            UNIT_ASSERT(column->SequenceDescription->SetVal);
            UNIT_ASSERT_VALUES_EQUAL(column->SequenceDescription->SetVal->NextValue, 42);
            UNIT_ASSERT(column->SequenceDescription->SetVal->NextUsed);
        });
    }

    Y_UNIT_TEST(CreateTableWithSerialColumn) {
        WithSerialColumn(false);
    }

    Y_UNIT_TEST(CreateTableWithSerialColumnAndLiteralDefault) {
        WithSerialColumn(true);
    }

    Y_UNIT_TEST(Basic) {
        Basic("/Root/Replicated");
    }

    Y_UNIT_TEST(CreateTableWithLiteralDefaults) {
        TEnv env;
        auto source = MakeTableDescription(TTestTableDescription{
            .Name = "Source",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint64"},
                {.Name = "count", .Type = "Uint64"},
                {.Name = "message", .Type = "Utf8"},
                {.Name = "bytes", .Type = "String"},
                {.Name = "value", .Type = "Int32"},
            },
            .ReplicationConfig = Nothing(),
        });
        auto* count = source->MutableColumns(1);
        count->SetNotNull(true);
        count->MutableDefaultFromLiteral()->mutable_type()->set_type_id(Ydb::Type::UINT64);
        count->MutableDefaultFromLiteral()->mutable_value()->set_uint64_value(0);
        auto* message = source->MutableColumns(2)->MutableDefaultFromLiteral();
        message->mutable_type()->set_type_id(Ydb::Type::UTF8);
        message->mutable_value()->set_text_value("default message");
        auto* bytes = source->MutableColumns(3)->MutableDefaultFromLiteral();
        bytes->mutable_type()->set_type_id(Ydb::Type::STRING);
        bytes->mutable_value()->set_bytes_value(std::string("\0\xff", 2));
        auto* value = source->MutableColumns(4)->MutableDefaultFromLiteral();
        value->mutable_type()->set_type_id(Ydb::Type::INT32);
        value->mutable_value()->set_int32_value(-42);
        env.CreateTable("/Root", *source);

        for (const auto consistency : {EConsistencyLevel::Row, EConsistencyLevel::Global}) {
            const TString dstPath = consistency == EConsistencyLevel::Row ? "/Root/Row" : "/Root/Global";
            // Repeating creation also exercises validation of an existing destination.
            for (ui32 attempt = 0; attempt < 2; ++attempt) {
                env.GetRuntime().Register(CreateDstCreator(
                    env.GetSender(), env.GetSchemeshardId("/Root/Source"), env.GetYdbProxy(),
                    "/Root", env.GetPathId("/Root"), 1, 1, TReplication::ETargetKind::Table,
                    "/Root/Source", dstPath, EReplicationMode::ReadOnly, consistency));
                auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
                UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);

                const auto description = env.GetDescription(dstPath);
                const auto& destination = description.GetPathDescription().GetTable();
                for (const auto& expected : source->GetColumns()) {
                    const auto* actual = FindIfPtr(destination.GetColumns(), [&](const auto& column) {
                        return column.GetName() == expected.GetName();
                    });
                    UNIT_ASSERT(actual);
                    UNIT_ASSERT_VALUES_EQUAL(actual->GetNotNull(), expected.GetNotNull());
                    UNIT_ASSERT_VALUES_EQUAL(actual->HasDefaultFromLiteral(), expected.HasDefaultFromLiteral());
                    UNIT_ASSERT_VALUES_EQUAL(actual->GetDefaultFromLiteral().SerializeAsString(),
                        expected.GetDefaultFromLiteral().SerializeAsString());
                }
            }
        }
    }

    void ExistingDstLiteralDefault(const TMaybe<ui64>& sourceDefault, const TMaybe<ui64>& destinationDefault) {
        for (const auto consistency : {EConsistencyLevel::Row, EConsistencyLevel::Global}) {
            for (const bool notNull : {false, true}) {
                TEnv env;
                auto source = MakeTableDescription({
                    .Name = "Src",
                    .KeyColumns = {"key"},
                    .Columns = {
                        {.Name = "key", .Type = "Uint64"},
                        {.Name = "count", .Type = "Uint64"},
                    },
                    .ReplicationConfig = Nothing(),
                });
                auto* column = source->MutableColumns(1);
                column->SetNotNull(notNull);
                if (sourceDefault) {
                    column->MutableDefaultFromLiteral()->mutable_type()->set_type_id(Ydb::Type::UINT64);
                    column->MutableDefaultFromLiteral()->mutable_value()->set_uint64_value(*sourceDefault);
                }
                env.CreateTable("/Root", *source);

                auto destination = *source;
                destination.SetName("Dst");
                FillReplicationConfig(*destination.MutableReplicationConfig(), EReplicationMode::ReadOnly, consistency);
                column = destination.MutableColumns(1);
                column->ClearDefaultFromLiteral();
                if (destinationDefault) {
                    column->MutableDefaultFromLiteral()->mutable_type()->set_type_id(Ydb::Type::UINT64);
                    column->MutableDefaultFromLiteral()->mutable_value()->set_uint64_value(*destinationDefault);
                }
                env.CreateTable("/Root", destination);

                env.GetRuntime().Register(CreateDstCreator(
                    env.GetSender(), env.GetSchemeshardId("/Root/Src"), env.GetYdbProxy(),
                    "/Root", env.GetPathId("/Root"), 1, 1, TReplication::ETargetKind::Table,
                    "/Root/Src", "/Root/Dst", EReplicationMode::ReadOnly, consistency));
                const auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
                UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusSchemeError, result->Get()->Error);
                UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Column literal default mismatch: name: count");
            }
        }
    }

    Y_UNIT_TEST(ColumnLiteralDefaultMissing) {
        ExistingDstLiteralDefault(ui64(0), Nothing());
    }

    Y_UNIT_TEST(ColumnLiteralDefaultMismatch) {
        ExistingDstLiteralDefault(ui64(0), ui64(1));
    }

    Y_UNIT_TEST(ColumnLiteralDefaultUnexpected) {
        ExistingDstLiteralDefault(Nothing(), ui64(0));
    }

    Y_UNIT_TEST(CreateWaitingImportTable) {
        TEnv env;
        env.CreateTable("/Root", *MakeTableDescription(TTestTableDescription{
            .Name = "Source",
            .KeyColumns = {"key"},
            .Columns = {{.Name = "key", .Type = "Uint32"}},
            .ReplicationConfig = Nothing(),
        }));
        for (ui32 attempt = 0; attempt < 2; ++attempt) {
            env.GetRuntime().Register(CreateDstCreator(
                env.GetSender(), env.GetSchemeshardId("/Root/Source"), env.GetYdbProxy(),
                "/Root", env.GetPathId("/Root"), 1, 1, TReplication::ETargetKind::Table,
                "/Root/Source", "/Root/Dst", EReplicationMode::ReadOnly, EConsistencyLevel::Global,
                false, TReplication::EState::Paused));
            auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
            UNIT_ASSERT(result->Get()->WaitingImport);
        }
        const auto desc = env.GetDescription("/Root/Dst");
        const auto& config = desc.GetPathDescription().GetTable().GetReplicationConfig();
        UNIT_ASSERT_VALUES_EQUAL(config.GetMode(), NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        UNIT_ASSERT_VALUES_EQUAL(config.GetImportState(), NKikimrSchemeOp::TTableReplicationConfig::WAITING_IMPORT);
    }

    Y_UNIT_TEST(RejectIncompleteImport) {
        for (const auto state : {NKikimrSchemeOp::TTableReplicationConfig::IMPORT_STATE_NONE,
                NKikimrSchemeOp::TTableReplicationConfig::WAITING_IMPORT,
                NKikimrSchemeOp::TTableReplicationConfig::IMPORTING}) {
            TEnv env;
            auto table = TTestTableDescription{
                .Name = "Source",
                .KeyColumns = {"key"},
                .Columns = {{.Name = "key", .Type = "Uint32"}},
                .ReplicationConfig = Nothing(),
            };
            env.CreateTable("/Root", *MakeTableDescription(table));
            table.Name = "Dst";
            env.CreateTable("/Root", *MakeTableDescription(table));
            SetImportState(env, "/Root/Dst", state);
            env.GetRuntime().Register(CreateDstCreator(
                env.GetSender(), env.GetSchemeshardId("/Root/Source"), env.GetYdbProxy(),
                "/Root", env.GetPathId("/Root"), 1, 1, TReplication::ETargetKind::Table,
                "/Root/Source", "/Root/Dst", EReplicationMode::ReadOnly, EConsistencyLevel::Row, false));
            auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            UNIT_ASSERT(!result->Get()->IsSuccess());
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "expected IMPORTED");
        }
    }

    Y_UNIT_TEST_TWIN(ReplicaOwnership, TableOwnership) {
        enum class EOwner { Fresh, Legacy, Current, Foreign };
        struct TCase { EOwner Owner; bool InitialScan; };
        UNIT_ASSERT(!NKikimrConfig::TFeatureFlags().GetEnableAsyncReplicationTableOwnership());
        const TCase cases[] = {
            {EOwner::Fresh, true}, {EOwner::Fresh, false},
            {EOwner::Legacy, true}, {EOwner::Legacy, false},
            {EOwner::Current, true}, {EOwner::Current, false},
            {EOwner::Foreign, true}, {EOwner::Foreign, false},
        };
        for (const auto& test : cases) {
            TFeatureFlags flags;
            flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(TableOwnership);
            TEnv env(flags);
            const auto owner = env.GetPathId("/Root");
            auto table = MakeTableDescription({.Name = "Source", .KeyColumns = {"key"},
                .Columns = {{.Name = "key", .Type = "Uint32"}}, .ReplicationConfig = Nothing()});
            env.CreateTable("/Root", *table);
            if (test.Owner != EOwner::Fresh) {
                table->SetName("Dst");
                FillReplicationConfig(*table->MutableReplicationConfig(), EReplicationMode::ReadOnly, EConsistencyLevel::Row);
                if (test.Owner != EOwner::Legacy) {
                    owner.ToProto(table->MutableReplicationConfig()->MutableOwnerPathId());
                }
                env.CreateTable("/Root", *table);
            }
            // A non-initial-scan replication starts paused and waits for import into a placeholder.
            env.GetRuntime().Register(CreateDstCreator(env.GetSender(), owner.OwnerId, env.GetYdbProxy(),
                "/Root", test.Owner == EOwner::Foreign ? env.GetPathId("/Root/Source") : owner,
                1, 1, TReplication::ETargetKind::Table, "/Root/Source", "/Root/Dst",
                EReplicationMode::ReadOnly, EConsistencyLevel::Row, test.InitialScan, TReplication::EState::Paused));
            const auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            if (test.Owner == EOwner::Foreign) {
                UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusPreconditionFailed, result->Get()->Error);
                UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "owned by another replication");
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusSuccess, result->Get()->Error);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->DstPathId, env.GetPathId("/Root/Dst"));
            }
            const auto config = env.GetDescription("/Root/Dst").GetPathDescription().GetTable().GetReplicationConfig();
            const bool owned = test.Owner == EOwner::Fresh ? TableOwnership : test.Owner != EOwner::Legacy;
            UNIT_ASSERT_VALUES_EQUAL(config.HasOwnerPathId(), owned);
            if (owned) {
                UNIT_ASSERT_VALUES_EQUAL(TPathId::FromProto(config.GetOwnerPathId()), owner);
            }
            UNIT_ASSERT_VALUES_EQUAL(config.GetMode(), NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        }
    }

    Y_UNIT_TEST(AttachTable) {
        TEnv env;
        const auto table = TTestTableDescription{
            .Name = "Source",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
            .ReplicationConfig = Nothing(),
        };
        env.CreateTable("/Root", *MakeTableDescription(table));
        auto dst = table;
        dst.Name = "Dst";
        env.CreateTable("/Root", *MakeTableDescription(dst));
        SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED, EConsistencyLevel::Global);
        const auto pathId = env.GetPathId("/Root/Dst");

        auto observer = env.GetRuntime().AddObserver([](IEventHandle::TPtr& ev) {
            UNIT_ASSERT_C(ev->GetTypeRewrite() != NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType,
                "Attaching an imported table must not modify its schema");
        });

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Source"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"), 1, 1, TReplication::ETargetKind::Table,
            "/Root/Source", "/Root/Dst", EReplicationMode::ReadOnly, EConsistencyLevel::Global, false));


        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->DstPathId, pathId);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Dst").GetPathDescription().GetTable()
            .GetReplicationConfig().GetImportState(), NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
        CheckTableReplica(table, env.GetDescription("/Root/Dst").GetPathDescription().GetTable(),
            EReplicationMode::ReadOnly, EConsistencyLevel::Global);
    }

    void CreateTableWithVectorIndexes(TEnv<>& env, const TString& path, bool withSyncIndex = false) {
        using namespace NYdb::NTable;
        auto builder = TTableBuilder()
            .AddNullableColumn("key", NYdb::EPrimitiveType::Uint64)
            .AddNullableColumn("embedding", NYdb::EPrimitiveType::String)
            .SetPrimaryKeyColumn("key");
        for (const auto* name : {"vector_idx", "other_vector_idx"}) {
            builder.AddVectorKMeansTreeIndex(name, {"embedding"}, {TVectorIndexSettings{
                TVectorIndexSettings::EMetric::CosineDistance,
                TVectorIndexSettings::EVectorType::Float,
                2,
            }, 2, 1});
        }
        if (withSyncIndex) {
            builder.AddSyncSecondaryIndex("by_embedding", "embedding");
        }
        auto created = env.Send<TEvYdbProxy::TEvCreateTableResponse>(env.GetYdbProxy(),
            new TEvYdbProxy::TEvCreateTableRequest(path, builder.Build(), TCreateTableSettings()));
        UNIT_ASSERT_C(created->Get()->Result.IsSuccess(), created->Get()->Result.GetIssues().ToString());
    }

    TActorId StartVectorIndexAttachment(TEnv<>& env) {
        return env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Source"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"), 1, 1, TReplication::ETargetKind::Table,
            "/Root/Source", "/Root/Dst", EReplicationMode::ReadOnly, EConsistencyLevel::Global,
            false /* initialScan */));
    }

    TActorId StartVectorIndexAttachment(TEnv<>& env, const TPathId& pendingDstPathId, bool cleanup = false) {
        return env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Source"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"), 1, 1, TReplication::ETargetKind::Table,
            "/Root/Source", "/Root/Dst", EReplicationMode::ReadOnly, EConsistencyLevel::Global,
            false /* initialScan */, TReplication::EState::Ready, false /* switchover */,
            pendingDstPathId, cleanup));
    }

    void PrepareAttachDst(TEnv<>& env) {
        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvPrepareAttachDst>(env.GetSender());
        UNIT_ASSERT(ev->Get()->DstPathId);
        env.GetRuntime().Send(ev->Sender, env.GetSender(), new TEvPrivate::TEvPrepareAttachDstResult());
    }

    void AssertVectorIndexAttachment(TEnv<>& env, const TPathId& pathId) {
        const auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusSuccess, result->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->DstPathId, pathId);

        const auto desc = env.GetDescription("/Root/Dst");
        TString error;
        UNIT_ASSERT_C(CheckReplicationConfig(desc.GetPathDescription().GetTable().GetReplicationConfig(),
            EReplicationMode::ReadOnly, EConsistencyLevel::Global, error), error);
    }

    void AttachTableWithVectorIndex(bool withSyncIndex) {
        TEnv env;
        // A backup restores the source schema, including its vector indexes: the restored impl
        // tables are attached and replicated instead of the indexes being dropped.
        CreateTableWithVectorIndexes(env, "/Root/Source", withSyncIndex);
        CreateTableWithVectorIndexes(env, "/Root/Dst", withSyncIndex);
        const auto pathId = env.GetPathId("/Root/Dst");
        SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED, EConsistencyLevel::Global);

        StartVectorIndexAttachment(env);
        AssertVectorIndexAttachment(env, pathId);

        const auto dst = env.GetDescription("/Root/Dst");
        const auto& indexes = dst.GetPathDescription().GetTable().GetTableIndexes();
        UNIT_ASSERT_VALUES_EQUAL(indexes.size(), withSyncIndex ? 3 : 2);
        THashSet<TString> names;
        for (const auto& index : indexes) {
            names.insert(index.GetName());
        }
        UNIT_ASSERT(names.contains("vector_idx"));
        UNIT_ASSERT(names.contains("other_vector_idx"));
        UNIT_ASSERT_VALUES_EQUAL(names.contains("by_embedding"), withSyncIndex);
        const auto src = env.GetDescription("/Root/Source");
        UNIT_ASSERT_VALUES_EQUAL(src.GetPathDescription().GetTable().TableIndexesSize(), withSyncIndex ? 3 : 2);
        UNIT_ASSERT_VALUES_EQUAL(src.GetPathDescription().GetTable().GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
    }

    Y_UNIT_TEST(AttachTableWithVectorIndex) {
        AttachTableWithVectorIndex(false);
    }

    Y_UNIT_TEST(AttachTableWithVectorAndSyncIndexes) {
        AttachTableWithVectorIndex(true);
    }

    Y_UNIT_TEST(IncompatibleAttachmentPreservesVectorIndexes) {
        TEnv env;
        CreateTableWithVectorIndexes(env, "/Root/Source");
        CreateTableWithVectorIndexes(env, "/Root/Dst");
        const auto altered = env.Send<TEvYdbProxy::TEvAlterTableResponse>(env.GetYdbProxy(),
            new TEvYdbProxy::TEvAlterTableRequest("/Root/Dst", NYdb::NTable::TAlterTableSettings()
                .AppendAddColumns({"extra", NYdb::TTypeBuilder().BeginOptional()
                    .Primitive(NYdb::EPrimitiveType::Uint64).EndOptional().Build()})));
        UNIT_ASSERT_C(altered->Get()->Result.IsSuccess(), altered->Get()->Result.GetIssues().ToString());

        SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED, EConsistencyLevel::Global);
        StartVectorIndexAttachment(env);
        const auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusSchemeError);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Columns size mismatch");
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Dst").GetPathDescription().GetTable().TableIndexesSize(), 2);
    }

    Y_UNIT_TEST(RecoverAttachmentWithVectorIndexes) {
        TEnv env;
        CreateTableWithVectorIndexes(env, "/Root/Source");
        CreateTableWithVectorIndexes(env, "/Root/Dst");
        const auto pathId = env.GetPathId("/Root/Dst");
        SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED, EConsistencyLevel::Global);

        StartVectorIndexAttachment(env);
        AssertVectorIndexAttachment(env, pathId);

        // Retry as if the controller restarted before persisting the result.
        StartVectorIndexAttachment(env);
        AssertVectorIndexAttachment(env, pathId);

        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Dst").GetPathDescription().GetTable().TableIndexesSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Source").GetPathDescription().GetTable().TableIndexesSize(), 2);
    }

    void SetVectorIndexImplTablesImported(TEnv<>& env) {
        for (const auto* index : {"vector_idx", "other_vector_idx"}) {
            for (const auto* implTable : {"indexImplLevelTable", "indexImplPostingTable"}) {
                SetImportState(env, TString(TStringBuilder() << "/Root/Dst/" << index << '/' << implTable),
                    NKikimrSchemeOp::TTableReplicationConfig::IMPORTED, EConsistencyLevel::Global);
            }
        }
    }

    Y_UNIT_TEST(StandbyKeepsRestoredVectorIndexes) {
        TEnv env(true, ERuntimeMode::Simulated);
        CreateTableWithVectorIndexes(env, "/Root/Source");
        env.GetRuntime().RegisterService(MakeReplicationServiceId(env.GetRuntime().GetNodeId(0)),
            env.GetRuntime().Register(CreateReplicationMockService(env.GetSender())));

        bool streamCreated = false;
        bool placeholderCreated = false;
        auto streamObserver = env.GetRuntime().AddObserver([&](IEventHandle::TPtr& ev) {
            if (ev->GetTypeRewrite() == TEvPrivate::EvCreateStreamResult && ev->HasEvent()) {
                if (const auto* result = dynamic_cast<TEvPrivate::TEvCreateStreamResult*>(ev->GetBase())) {
                    UNIT_ASSERT_C(result->IsSuccess(), result->Status.GetIssues().ToString());
                    streamCreated = true;
                }
            }
            if (ev->GetTypeRewrite() == TEvPrivate::EvCreateDstResult && ev->HasEvent()) {
                if (const auto* result = dynamic_cast<TEvPrivate::TEvCreateDstResult*>(ev->GetBase())) {
                    UNIT_ASSERT_C(result->IsSuccess(), result->Error);
                    placeholderCreated = result->WaitingImport;
                }
            }
        });
        NYdb::NTable::TTableClient client(env.GetDriver(), NYdb::NTable::TClientSettings()
            .DiscoveryEndpoint(env.GetEndpoint()).Database(env.GetDatabase()));
        const auto sessionResult = env.RunCall([&] { return client.CreateSession().GetValueSync(); });
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        const auto created = env.RunCall([&] {
            return session.ExecuteSchemeQuery(TStringBuilder() << R"(
                CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/Source` AS `/Root/Dst`
                WITH (INITIAL_SCAN = FALSE, CONSISTENCY_LEVEL = "GLOBAL", TOKEN = "root@builtin",
                    CONNECTION_STRING = "grpc://)" << env.GetEndpoint() << R"(/?database=/Root");
            )").GetValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        const auto desc = env.GetDescription("/Root/replication");
        const auto& replication = desc.GetPathDescription().GetReplicationDescription();
        UNIT_ASSERT(replication.GetState().HasPaused());
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvHandshake>(env.GetSender());
        env.SendAsync(replication.GetControllerId(), new TEvService::TEvStatus());
        // Bootstrap from backup starts after the source stream is ready.
        env.GetRuntime().WaitFor("source stream creation", [&] { return streamCreated; }, TDuration::Seconds(60));
        env.GetRuntime().WaitFor("destination placeholder", [&] { return placeholderCreated; }, TDuration::Seconds(60));
        UNIT_ASSERT_VALUES_EQUAL(
            env.GetDescription("/Root/Dst").GetPathDescription().GetTable().GetReplicationConfig().GetImportState(),
            NKikimrSchemeOp::TTableReplicationConfig::WAITING_IMPORT);
        const auto ssId = env.GetSchemeshardId("/Root/Dst");
        auto drop = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(200600, ssId);
        auto& tx = *drop->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropTable);
        tx.SetInternal(true);
        tx.SetWorkingDir("/Root");
        tx.MutableDrop()->SetName("Dst");
        const auto dropResult = env.Send<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(ssId, std::move(drop));
        UNIT_ASSERT_VALUES_EQUAL_C(dropResult->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
            dropResult->Get()->Record.GetReason());
        env.Send<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(ssId,
            new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(200600));
        CreateTableWithVectorIndexes(env, "/Root/Dst");
        SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED, EConsistencyLevel::Global);
        SetVectorIndexImplTablesImported(env);
        const auto pathId = env.GetPathId("/Root/Dst");

        const auto resumed = env.RunCall([&] {
            return session.ExecuteSchemeQuery(
                R"(ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = "STANDBY"))").GetValueSync();
        });
        UNIT_ASSERT_C(resumed.IsSuccess(), resumed.GetIssues().ToString());
        const auto worker = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender(), TDuration::Seconds(60));
        UNIT_ASSERT_C(worker, env.GetDescription("/Root/replication").DebugString());

        const auto dst = env.GetDescription("/Root/Dst");
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/Dst"), pathId);
        UNIT_ASSERT_VALUES_EQUAL(dst.GetPathDescription().GetTable().TableIndexesSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(dst.GetPathDescription().GetTable().GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Source").GetPathDescription().GetTable().TableIndexesSize(), 2);
    }

    enum class EAttachmentSchemaChange {
        None,
        Source,
        Destination,
    };

    void RecoverAttachment(EAttachmentSchemaChange schemaChange) {
        TEnv env;
        const auto table = TTestTableDescription{
            .Name = "Source",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
            .ReplicationConfig = Nothing(),
        };
        env.CreateTable("/Root", *MakeTableDescription(table));
        auto dst = table;
        dst.Name = "Dst";
        env.CreateTable("/Root", *MakeTableDescription(dst));

        SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED, EConsistencyLevel::Global);

        auto createDstCreator = [&] {
            return env.GetRuntime().Register(CreateDstCreator(
                env.GetSender(), env.GetSchemeshardId("/Root/Source"), env.GetYdbProxy(),
                "/Root", env.GetPathId("/Root"), 1, 1, TReplication::ETargetKind::Table,
                "/Root/Source", "/Root/Dst", EReplicationMode::ReadOnly, EConsistencyLevel::Global, false));
        };

        createDstCreator();
        const auto first = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL_C(first->Get()->Status, NKikimrScheme::StatusSuccess, first->Get()->Error);
        const auto dstPathId = first->Get()->DstPathId;

        // Retry as if the controller restarted before persisting the first result.
        if (schemaChange != EAttachmentSchemaChange::None) {
            const auto path = schemaChange == EAttachmentSchemaChange::Source ? "/Root/Source" : "/Root/Dst";
            const auto ssId = env.GetSchemeshardId(path);
            auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(200500, ssId);
            auto& tx = *request->Record.AddTransaction();
            tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
            tx.SetInternal(true);
            env.GetPathId(path).ToProto(tx.MutableAlterTable()->MutablePathId());
            tx.MutableAlterTable()->AddDropColumns()->SetName("value");
            auto result = env.Send<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(ssId, std::move(request));
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted, result->Get()->Record.GetReason());
            env.Send<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(ssId,
                new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(200500));
        }

        createDstCreator();
        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        const auto desc = env.GetDescription("/Root/Dst");
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/Dst"), dstPathId);
        if (schemaChange == EAttachmentSchemaChange::None) {
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusSuccess, ev->Get()->Error);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->DstPathId, dstPathId);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPathDescription().GetTable().GetReplicationConfig().GetImportState(),
                NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
            CheckTableReplica(table, desc.GetPathDescription().GetTable(),
                EReplicationMode::ReadOnly, EConsistencyLevel::Global);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSchemeError);
            UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, "Columns size mismatch");
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPathDescription().GetTable().GetReplicationConfig().GetMode(),
                NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        }
    }

    Y_UNIT_TEST(RecoverAttachment) {
        RecoverAttachment(EAttachmentSchemaChange::None);
    }

    Y_UNIT_TEST(RecoverAttachmentWithSourceSchemaDrift) {
        RecoverAttachment(EAttachmentSchemaChange::Source);
    }

    Y_UNIT_TEST(RecoverAttachmentWithDestinationSchemaDrift) {
        RecoverAttachment(EAttachmentSchemaChange::Destination);
    }

    Y_UNIT_TEST(MissingAttachmentTable) {
        TEnv env;
        env.CreateTable("/Root", *MakeTableDescription(TTestTableDescription{
            .Name = "Source",
            .KeyColumns = {"key"},
            .Columns = {{.Name = "key", .Type = "Uint32"}},
            .ReplicationConfig = Nothing(),
        }));
        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Source"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"), 1, 1, TReplication::ETargetKind::Table,
            "/Root/Source", "/Root/Dst", EReplicationMode::ReadOnly, EConsistencyLevel::Row, false));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusPathDoesNotExist);
        UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, "/Root/Dst");
    }

    Y_UNIT_TEST(IncompatibleAttachmentTable) {
        TEnv env;
        auto table = TTestTableDescription{
            .Name = "Source",
            .KeyColumns = {"key"},
            .Columns = {{.Name = "key", .Type = "Uint32"}},
            .ReplicationConfig = Nothing(),
        };
        env.CreateTable("/Root", *MakeTableDescription(table));
        table.Name = "Dst";
        table.Columns[0].Type = "Utf8";
        env.CreateTable("/Root", *MakeTableDescription(table));
        SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Source"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"), 1, 1, TReplication::ETargetKind::Table,
            "/Root/Source", "/Root/Dst", EReplicationMode::ReadOnly, EConsistencyLevel::Row, false));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSchemeError);
        UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, "Column type mismatch");
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Dst").GetPathDescription().GetTable()
            .GetReplicationConfig().GetImportState(), NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
    }

    Y_UNIT_TEST_TWIN(AttachIndexTable, ConcurrentRecovery) {
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        TEnv env(flags);
        auto table = TTestTableDescription{
            .Name = "Source",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Uint32"},
            },
            .ReplicationConfig = Nothing(),
        };
        env.CreateTableWithIndex("/Root", *MakeTableDescription(table),
            "by_value", TVector<TString>{"value"}, NKikimrSchemeOp::EIndexTypeGlobal);
        table.Name = "Dst";
        env.CreateTableWithIndex("/Root", *MakeTableDescription(table),
            "by_value", TVector<TString>{"value"}, NKikimrSchemeOp::EIndexTypeGlobal);

        SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
        SetImportState(env, "/Root/Dst/by_value/indexImplTable", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Source"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"), 1, 1, TReplication::ETargetKind::Table,
            "/Root/Source", "/Root/Dst", EReplicationMode::ReadOnly, EConsistencyLevel::Row, false));
        UNIT_ASSERT(env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender())->Get()->IsSuccess());

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Source"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"), 1, 2, TReplication::ETargetKind::IndexTable,
            "/Root/Source/by_value/indexImplTable", "/Root/Dst/by_value/indexImplTable",
            EReplicationMode::ReadOnly, EConsistencyLevel::Row, false));
        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusSuccess, ev->Get()->Error);
        const auto desc = env.GetDescription("/Root/Dst/by_value/indexImplTable");
        TString error;
        UNIT_ASSERT_C(CheckReplicationConfig(desc.GetPathDescription().GetTable().GetReplicationConfig(),
            EReplicationMode::ReadOnly, EConsistencyLevel::Row, error), error);

        if (ConcurrentRecovery) {
            const auto pathId = env.GetPathId("/Root/Dst/by_value/indexImplTable");
            const auto databasePathId = env.GetPathId("/Root");
            // Concurrent attachment retries must validate the same imported index.
            for (ui32 i = 0; i < 2; ++i) {
                env.GetRuntime().Register(CreateDstCreator(
                    env.GetSender(),
                    pathId.OwnerId,
                    env.GetYdbProxy(),
                    "/Root",
                    databasePathId,
                    1,
                    2,
                    TReplication::ETargetKind::IndexTable,
                    "/Root/Source/by_value/indexImplTable",
                    "/Root/Dst/by_value/indexImplTable",
                    EReplicationMode::ReadOnly,
                    EConsistencyLevel::Row,
                    false));
            }
            for (ui32 i = 0; i < 2; ++i) {
                const auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
                UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->DstPathId, pathId);
            }
        }
    }

    // An index built from the restored data (its impl table has no import state) may differ from the
    // source one (clustering, fulltext segment compaction), so it must not be attached.
    Y_UNIT_TEST(AttachBuiltIndexTable) {
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        TEnv env(flags);
        auto table = TTestTableDescription{
            .Name = "Source",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Uint32"},
            },
            .ReplicationConfig = Nothing(),
        };
        env.CreateTableWithIndex("/Root", *MakeTableDescription(table),
            "by_value", TVector<TString>{"value"}, NKikimrSchemeOp::EIndexTypeGlobal);
        table.Name = "Dst";
        env.CreateTableWithIndex("/Root", *MakeTableDescription(table),
            "by_value", TVector<TString>{"value"}, NKikimrSchemeOp::EIndexTypeGlobal);

        SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
        // An index built from the restored data is never marked as imported.
        SetImportState(env, "/Root/Dst/by_value/indexImplTable", NKikimrSchemeOp::TTableReplicationConfig::IMPORTING);

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Source"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"), 1, 1, TReplication::ETargetKind::Table,
            "/Root/Source", "/Root/Dst", EReplicationMode::ReadOnly, EConsistencyLevel::Row, false));
        UNIT_ASSERT(env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender())->Get()->IsSuccess());

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Source"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"), 1, 2, TReplication::ETargetKind::IndexTable,
            "/Root/Source/by_value/indexImplTable", "/Root/Dst/by_value/indexImplTable",
            EReplicationMode::ReadOnly, EConsistencyLevel::Row, false));
        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSchemeError);
        UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, "was built during the import");
    }

    Y_UNIT_TEST(AttachmentAlterRejectsDroppedIndexAfterRestart) {
        TEnv env;
        auto& runtime = env.GetRuntime();
        env.CreateTableWithIndex(
            "/Root",
            *MakeTableDescription(TTestTableDescription{
                .Name = "Dst",
                .KeyColumns = {"key"},
                .Columns = {{.Name = "key", .Type = "Uint32"}, {.Name = "value", .Type = "Uint32"}},
                .ReplicationConfig = Nothing(),
            }),
            "by_value",
            TVector<TString>{"value"},
            NKikimrSchemeOp::EIndexTypeGlobal);
        const auto pathId = env.GetPathId("/Root/Dst/by_value/indexImplTable");
        const auto drop = env.Send<TEvYdbProxy::TEvDropTableResponse>(
            env.GetYdbProxy(),
            new TEvYdbProxy::TEvDropTableRequest("/Root/Dst", NYdb::NTable::TDropTableSettings()));
        UNIT_ASSERT_C(drop->Get()->Result.IsSuccess(), drop->Get()->Result.GetIssues().ToString());

        const auto alterDropped = [&] {
            const auto allocated = env.Send<TEvTxUserProxy::TEvAllocateTxIdResult>(
                MakeTxProxyID(),
                new TEvTxUserProxy::TEvAllocateTxId());
            auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(
                allocated->Get()->TxId,
                pathId.OwnerId);
            auto& tx = *request->Record.AddTransaction();
            tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
            tx.SetInternal(true);
            pathId.ToProto(tx.MutableAlterTable()->MutablePathId());
            FillReplicationConfig(
                *tx.MutableAlterTable()->MutableReplicationConfig(),
                EReplicationMode::ReadOnly,
                EConsistencyLevel::Row);
            const auto result = env.Send<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(
                pathId.OwnerId,
                std::move(request));
            const auto status = result->Get()->Record.GetStatus();
            // A scavenged path is empty; a retained tombstone is deleted.
            UNIT_ASSERT_C(
                status == NKikimrScheme::StatusPathDoesNotExist
                    || status == NKikimrScheme::StatusNameConflict,
                result->Get()->Record.ShortDebugString());
        };
        alterDropped();

        // Tombstone paths remain resolved after restart, while their table and
        // index metadata may already be gone. Reject them before metadata lookup.
        const auto lookupEdge = runtime.AllocateEdgeActor();
        const auto generation = [&] {
            runtime.Send(new IEventHandle(
                MakeStateStorageProxyID(),
                lookupEdge,
                new TEvStateStorage::TEvLookup(pathId.OwnerId, 0)));
            const auto info = runtime.GrabEdgeEvent<TEvStateStorage::TEvInfo>(lookupEdge);
            return info->Get()->Status == NKikimrProto::OK ? info->Get()->CurrentGeneration : 0;
        };
        const auto oldGeneration = generation();
        UNIT_ASSERT_GT(oldGeneration, 0);
        env.SendAsync(pathId.OwnerId, new TEvents::TEvPoisonPill());
        for (ui32 attempt = 0; attempt < 100 && generation() <= oldGeneration; ++attempt) {
            Sleep(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_GT(generation(), oldGeneration);
        InvalidateTabletResolverCache(runtime, pathId.OwnerId);
        alterDropped();
    }

    Y_UNIT_TEST(WithIntermediateDir) {
        Basic("/Root/Dir/Replicated");
    }

    Y_UNIT_TEST(GlobalConsistency) {
        Basic("/Root/Replicated", EReplicationMode::ReadOnly, EConsistencyLevel::Global);
    }

    void WithIndex(const TString& replicatedPath, NKikimrSchemeOp::EIndexType indexType,
            bool enableAsyncIndexReplication = false, TMaybe<ui32> defaultValue = Nothing()) {
        TFeatureFlags featureFlags;
        featureFlags.SetEnableChangefeedsOnIndexTables(true);
        featureFlags.SetEnableAsyncIndexReplication(enableAsyncIndexReplication);
        TEnv env(featureFlags);
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        const auto tableDesc = TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Uint32"},
            },
            .ReplicationConfig = Nothing(),
        };

        const TString indexName = "index_by_value";

        auto source = MakeTableDescription(tableDesc);
        if (defaultValue) {
            auto* literal = source->MutableColumns(1)->MutableDefaultFromLiteral();
            literal->mutable_type()->set_type_id(Ydb::Type::UINT32);
            literal->mutable_value()->set_uint32_value(*defaultValue);
        }
        env.CreateTableWithIndex("/Root", *source,
             indexName, TVector<TString>{"value"}, indexType);
        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Table"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"),
            1 /* rid */, 1 /* tid */, TReplication::ETargetKind::Table, "/Root/Table", replicatedPath
        ));
        {
            auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSuccess);
        }

        auto desc = env.GetDescription(replicatedPath);
        const auto& replicatedDesc = desc.GetPathDescription().GetTable();

        CheckTableReplica(tableDesc, replicatedDesc);

        if (defaultValue) {
            const auto* valueColumn = FindIfPtr(replicatedDesc.GetColumns(), [](const auto& column) {
                return column.GetName() == "value";
            });
            UNIT_ASSERT(valueColumn);
            UNIT_ASSERT(valueColumn->HasDefaultFromLiteral());
            UNIT_ASSERT_VALUES_EQUAL(valueColumn->GetDefaultFromLiteral().SerializeAsString(),
                source->GetColumns(1).GetDefaultFromLiteral().SerializeAsString());
        }

        if (indexType == NKikimrSchemeOp::EIndexTypeGlobalAsync && !enableAsyncIndexReplication) {
            UNIT_ASSERT_VALUES_EQUAL(replicatedDesc.TableIndexesSize(), 0);
            return;
        }

        switch (indexType) {
        case NKikimrSchemeOp::EIndexTypeGlobal:
        case NKikimrSchemeOp::EIndexTypeGlobalUnique:
        case NKikimrSchemeOp::EIndexTypeGlobalAsync:
            UNIT_ASSERT_VALUES_EQUAL(replicatedDesc.TableIndexesSize(), 1);
            break;
        default:
            UNIT_ASSERT_VALUES_EQUAL(replicatedDesc.TableIndexesSize(), 0);
            return;
        }

        if (indexType != NKikimrSchemeOp::EIndexTypeGlobalAsync) {
            env.GetRuntime().Register(CreateDstCreator(
                env.GetSender(), env.GetSchemeshardId("/Root/Table"), env.GetYdbProxy(),
                "/Root", env.GetPathId("/Root"),
                1 /* rid */, 2 /* tid */, TReplication::ETargetKind::IndexTable,
                "/Root/Table/" + indexName + "/indexImplTable", replicatedPath + "/" + indexName + "/indexImplTable"
            ));
            auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSuccess);
        }

        {
            auto desc = env.GetDescription(replicatedPath + "/" + indexName);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPathDescription().GetTableIndex().GetName(), indexName);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPathDescription().GetTableIndex().GetType(), indexType);
        }

        {
            auto desc = env.GetDescription(replicatedPath + "/" + indexName + "/indexImplTable");
            Cerr << desc.DebugString() << Endl;
            const auto& indexTableDesc = desc.GetPathDescription().GetTable();
            UNIT_ASSERT_VALUES_EQUAL(indexTableDesc.KeyColumnNamesSize(), 2);
            if (indexType == NKikimrSchemeOp::EIndexTypeGlobalAsync) {
                UNIT_ASSERT(!indexTableDesc.HasReplicationConfig());
            }
        }
    }

    Y_UNIT_TEST(WithSyncIndex) {
        WithIndex("/Root/Replicated", NKikimrSchemeOp::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(WithSyncIndexAndLiteralDefault) {
        WithIndex("/Root/Replicated", NKikimrSchemeOp::EIndexTypeGlobal, false, ui32(42));
    }

    Y_UNIT_TEST(WithSyncIndexAndIntermediateDir) {
        WithIndex("/Root/Dir/Replicated", NKikimrSchemeOp::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(WithAsyncIndex) {
        WithIndex("/Root/Replicated", NKikimrSchemeOp::EIndexTypeGlobalAsync, true);
    }

    Y_UNIT_TEST(WithAsyncIndexAndLiteralDefault) {
        WithIndex("/Root/Replicated", NKikimrSchemeOp::EIndexTypeGlobalAsync, true, ui32(42));
    }

    Y_UNIT_TEST(WithAsyncIndexDisabled) {
        WithIndex("/Root/Replicated", NKikimrSchemeOp::EIndexTypeGlobalAsync);
    }

    Y_UNIT_TEST(SameOwner) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        env.ModifyOwner("/", "Root", "user@builtin");
        env.CreateTable("/Root", *MakeTableDescription({
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
            .ReplicationConfig = Nothing(),
        }));

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Table"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"),
            1 /* rid */, 1 /* tid */, TReplication::ETargetKind::Table, "/Root/Table", "/Root/Replicated"
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSuccess);

        auto desc = env.GetDescription("/Root/Replicated");
        const auto& replicatedSelf = desc.GetPathDescription().GetSelf();
        UNIT_ASSERT_VALUES_EQUAL(replicatedSelf.GetOwner(), "user@builtin");
    }

    Y_UNIT_TEST(SamePartitionCount) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        env.CreateTable("/Root", *MakeTableDescription({
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
            .ReplicationConfig = Nothing(),
            .UniformPartitions = 2,
        }));

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root/Table"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"),
            1 /* rid */, 1 /* tid */, TReplication::ETargetKind::Table, "/Root/Table", "/Root/Replicated"
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSuccess);

        auto originalDesc = env.GetDescription("/Root/Table");
        const auto& originalTable = originalDesc.GetPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(originalTable.TablePartitionsSize(), 2);

        auto replicatedDesc = env.GetDescription("/Root/Replicated");
        const auto& replicatedTable = replicatedDesc.GetPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(originalTable.TablePartitionsSize(), replicatedTable.TablePartitionsSize());
    }

    Y_UNIT_TEST(NonExistentSrc) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"),
            1 /* rid */, 1 /* tid */, TReplication::ETargetKind::Table, "/Root/Table", "/Root/Replicated"
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSchemeError);
    }

    template <typename T>
    void ExistingDst(NKikimrScheme::EStatus status, const TString& error, T&& mod, const TTestTableDescription& desc) {
        auto changeName = [](const TTestTableDescription& desc, const TString& name) {
            auto copy = desc;
            copy.Name = name;
            return copy;
        };

        auto clearConfig = [](const TTestTableDescription& desc) {
            auto copy = desc;
            copy.ReplicationConfig.Clear();
            return copy;
        };

        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        env.CreateTable("/Root", *MakeTableDescription(clearConfig(changeName(desc, "Src"))));
        env.CreateTable("/Root", *MakeTableDescription(mod(changeName(desc, "Dst"))));

        env.GetRuntime().Register(CreateDstCreator(
            env.GetSender(), env.GetSchemeshardId("/Root"), env.GetYdbProxy(),
            "/Root", env.GetPathId("/Root"),
            1 /* rid */, 1 /* tid */, TReplication::ETargetKind::Table, "/Root/Src", "/Root/Dst"
        ));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, status);
        if (error) {
            UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, error);
        }
    }

    Y_UNIT_TEST(ExistingDst) {
        auto nop = [](const TTestTableDescription& desc) {
            return desc;
        };

        ExistingDst(NKikimrScheme::StatusSuccess, "", nop, TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
        });
    }

    Y_UNIT_TEST(KeyColumnsSizeMismatch) {
        auto addKeyColumn = [](const TTestTableDescription& desc) {
            auto copy = desc;
            copy.KeyColumns.push_back("value");
            return copy;
        };

        ExistingDst(NKikimrScheme::StatusSchemeError, "Key columns size mismatch", addKeyColumn, TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
        });
    }

    Y_UNIT_TEST(KeyColumnNameMismatch) {
        auto changeKeyColumn = [](const TTestTableDescription& desc) {
            auto copy = desc;
            copy.KeyColumns = {"value"};
            return copy;
        };

        ExistingDst(NKikimrScheme::StatusSchemeError, "Key column name mismatch", changeKeyColumn, TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
        });
    }

    Y_UNIT_TEST(ColumnsSizeMismatch) {
        auto addColumn = [](const TTestTableDescription& desc) {
            auto copy = desc;
            copy.Columns.push_back({.Name = "extra", .Type = "Utf8"});
            return copy;
        };

        ExistingDst(NKikimrScheme::StatusSchemeError, "Columns size mismatch", addColumn, TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
        });
    }

    Y_UNIT_TEST(CannotFindColumn) {
        auto changeColumnName = [](const TTestTableDescription& desc) {
            auto copy = desc;
            copy.Columns[1] = {.Name = "value2", .Type = "Utf8"};
            return copy;
        };

        ExistingDst(NKikimrScheme::StatusSchemeError, "Cannot find column", changeColumnName, TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
        });
    }

    Y_UNIT_TEST(ColumnTypeMismatch) {
        auto changeColumnType = [](const TTestTableDescription& desc) {
            auto copy = desc;
            copy.Columns[1] = {.Name = "value", .Type = "Uint32"};
            return copy;
        };

        ExistingDst(NKikimrScheme::StatusSchemeError, "Column type mismatch", changeColumnType, TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
        });
    }

    Y_UNIT_TEST(EmptyReplicationConfig) {
        auto clearConfig = [](const TTestTableDescription& desc) {
            auto copy = desc;
            copy.ReplicationConfig.Clear();
            return copy;
        };

        ExistingDst(NKikimrScheme::StatusSchemeError, "replication configuration is missing", clearConfig, TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
        });
    }

    Y_UNIT_TEST(ReplicationModeMismatch) {
        auto changeMode = [](const TTestTableDescription& desc) {
            auto copy = desc;
            copy.ReplicationConfig->Mode = TTestTableDescription::TReplicationConfig::MODE_NONE;
            copy.ReplicationConfig->ConsistencyLevel = TTestTableDescription::TReplicationConfig::CONSISTENCY_LEVEL_UNKNOWN;
            return copy;
        };

        ExistingDst(NKikimrScheme::StatusSchemeError, "Replication mode mismatch", changeMode, TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
        });
    }

    Y_UNIT_TEST(ReplicationConsistencyLevelMismatch) {
        auto changeConsistency = [](const TTestTableDescription& desc) {
            auto copy = desc;
            copy.ReplicationConfig->ConsistencyLevel = TTestTableDescription::TReplicationConfig::CONSISTENCY_LEVEL_GLOBAL;
            return copy;
        };

        ExistingDst(NKikimrScheme::StatusSchemeError, "Replication consistency level mismatch", changeConsistency, TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
            .ReplicationConfig = TTestTableDescription::TReplicationConfig{
                .Mode = TTestTableDescription::TReplicationConfig::MODE_READ_ONLY,
                .ConsistencyLevel = TTestTableDescription::TReplicationConfig::CONSISTENCY_LEVEL_ROW,
            },
        });
    }

    void CheckTopicPreparation(bool federated, bool localClusterKnown = true, bool leadingSlash = true) {
        using namespace NPQ::NClusterTracker;

        TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        runtime.GetAppData().PQConfig.SetTopicsAreFirstClassCitizen(!federated);

        const auto parent = runtime.AllocateEdgeActor();
        const auto schemeCache = runtime.AllocateEdgeActor();
        const auto proxy = runtime.AllocateEdgeActor();
        const auto tracker = runtime.AllocateEdgeActor();
        const auto allocator = runtime.AllocateEdgeActor();
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeSchemeCacheID(), schemeCache);
        runtime.RegisterService(MakeClusterTrackerID(), tracker);
        runtime.RegisterService(MakeTxProxyID(), allocator);

        const TPathId domain(1, 1);
        NKikimrReplication::TConnectionParams connection;
        connection.SetEndpoint("source:2135");
        connection.SetDatabase("/Root/src");
        const auto creator = runtime.Register(CreateDstTopicCreator(parent, domain.OwnerId, proxy,
            "/Root/dst", domain, 1, 1, "/Root/src/topic",
            leadingSlash ? "/Root/dst/nested/topic" : "Root/dst/nested/topic",
            TTopicMirrorSettings(connection, "/Root/src/topic", "mirror-consumer")));

        auto navigate = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(schemeCache);
        auto request = std::move(navigate->Get()->Request);
        auto& entry = request->ResultSet.front();
        entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
        entry.DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(domain, domain);
        runtime.Send(creator, schemeCache, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(std::move(request)));

        auto describe = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTopicRequest>(proxy);
        Ydb::Topic::DescribeTopicResult topic;
        (*topic.mutable_attributes())["_federation_account"] = "account";
        topic.mutable_partitioning_settings()->set_min_active_partitions(2);
        for (ui32 id = 0; id < 2; ++id) {
            auto* partition = topic.add_partitions();
            partition->set_partition_id(id);
            partition->set_active(true);
        }
        topic.mutable_retention_period()->set_seconds(3600);
        topic.set_partition_write_speed_bytes_per_second(1048576);
        topic.set_partition_total_read_speed_bytes_per_second(2097152);
        topic.add_consumers()->set_name(federated ? "shared/application" : "application");
        const TString publicMirrorConsumer = federated ? "shared/mirror-consumer" : "mirror-consumer";
        auto* mirrorConsumer = topic.add_consumers();
        mirrorConsumer->set_name(publicMirrorConsumer);
        mirrorConsumer->set_important(true);
        (*topic.mutable_attributes())["_ydb_replication_consumer"] = publicMirrorConsumer;
        runtime.Send(new IEventHandle(creator, proxy,
            new TEvYdbProxy::TEvDescribeTopicResponse(NYdb::NTopic::TDescribeTopicResult(
                NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), std::move(topic))),
            0, describe->Cookie));

        if (federated) {
            auto getClusters = runtime.GrabEdgeEvent<TEvClusterTracker::TEvGetClustersList>(tracker);
            auto clusters = MakeIntrusive<TClustersList>();
            clusters->Clusters.push_back({.Name = "source-dc", .IsLocal = false});
            clusters->Clusters.push_back({.Name = "destination-dc", .IsLocal = true});
            if (localClusterKnown) {
                clusters->LocalCluster = &clusters->Clusters.back();
            }
            auto response = MakeHolder<TEvClusterTracker::TEvGetClustersListResponse>();
            response->ClustersList = std::move(clusters);
            runtime.Send(getClusters->Sender, tracker, response.Release());
        }

        if (!localClusterKnown) {
            auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(parent);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusInvalidParameter);
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Local DC option is mandatory");
            return;
        }

        runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(allocator);
        NTxProxy::TTxProxyServices services;
        services.LeaderPipeCache = pipeCache;
        runtime.Send(creator, allocator, new TEvTxUserProxy::TEvAllocateTxIdResult(100, services, {}));

        auto proposal = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
        UNIT_ASSERT_VALUES_EQUAL(proposal->Get()->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType);
        const auto& tx = static_cast<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction*>(
            proposal->Get()->Ev.Get())->Record.GetTransaction(0);
        UNIT_ASSERT_VALUES_EQUAL(tx.GetWorkingDir(), "/Root/dst");
        UNIT_ASSERT(tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreatePersQueueGroup);
        const auto& destination = tx.GetCreatePersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(destination.GetName(), "nested/topic");
        UNIT_ASSERT_VALUES_EQUAL(destination.GetTotalGroupCount(), 2);
        const auto& config = destination.GetPQTabletConfig();
        if (federated) {
            UNIT_ASSERT(config.GetLocalDC());
            UNIT_ASSERT_VALUES_EQUAL(config.GetDC(), "destination-dc");
        }
        UNIT_ASSERT_VALUES_EQUAL(config.GetReplicationSourceConsumer(), "mirror-consumer");
        UNIT_ASSERT_VALUES_EQUAL(config.ConsumersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config.GetConsumers(0).GetName(), "application");
        UNIT_ASSERT(!config.GetPartitionConfig().HasMirrorFrom());

        runtime.Send(creator, parent, new TEvents::TEvPoison());
    }

    Y_UNIT_TEST_TWIN(PrepareFederatedTopic, leadingSlash) {
        CheckTopicPreparation(true, true, leadingSlash);
    }

    Y_UNIT_TEST_TWIN(PrepareFirstClassTopic, leadingSlash) {
        CheckTopicPreparation(false, true, leadingSlash);
    }

    Y_UNIT_TEST(MissingLocalCluster) {
        CheckTopicPreparation(true, false);
    }

    Y_UNIT_TEST_TWIN(ExcludesReplicationConsumer, federated) {
        Ydb::Topic::DescribeTopicResult topic;
        const TString publicName = federated ? "shared/mirror-consumer" : "mirror-consumer";
        (*topic.mutable_attributes())["_ydb_replication_consumer"] = publicName;
        auto* replicationConsumer = topic.add_consumers();
        replicationConsumer->set_name(publicName);
        replicationConsumer->set_important(true);
        auto* applicationConsumer = topic.add_consumers();
        applicationConsumer->set_name("application");
        applicationConsumer->set_important(true);
        if (!federated) {
            // In first-class mode shared/ is a literal part of an unrelated name.
            topic.add_consumers()->set_name("shared/mirror-consumer");
        }

        const auto request = BuildTopicMirrorRequest(NYdb::NTopic::TTopicDescription(std::move(topic)), "mirror-consumer");
        UNIT_ASSERT(!request.attributes().contains("_ydb_replication_consumer"));
        UNIT_ASSERT_VALUES_EQUAL(request.consumers_size(), federated ? 1 : 2);
        UNIT_ASSERT_VALUES_EQUAL(request.consumers(0).name(), "application");
        UNIT_ASSERT(request.consumers(0).important());
        if (!federated) {
            UNIT_ASSERT_VALUES_EQUAL(request.consumers(1).name(), "shared/mirror-consumer");
        }
    }
    Y_UNIT_TEST(RecoverAttachmentAfterVectorIndexDrop) {
        TEnv env(true, ERuntimeMode::Simulated);
        CreateTableWithVectorIndexes(env, "/Root/Source");
        CreateTableWithVectorIndexes(env, "/Root/Dst");
        const auto pathId = env.GetPathId("/Root/Dst");
        const auto creator = StartVectorIndexAttachment(env);
        PrepareAttachDst(env);

        bool dropCompleted = false;
        auto observer = env.GetRuntime().AddObserver<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(
            [&](NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev) {
                if (ev->Recipient == creator) {
                    dropCompleted = true;
                    ev.Reset();
                }
            });
        env.GetRuntime().WaitFor("first vector index removal", [&] { return dropCompleted; }, TDuration::Seconds(60));
        env.SendAsync(creator, new TEvents::TEvPoison());
        observer.Remove();
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Dst").GetPathDescription().GetTable().TableIndexesSize(), 1);

        StartVectorIndexAttachment(env, pathId);
        AssertVectorIndexAttachment(env, pathId);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Dst").GetPathDescription().GetTable().TableIndexesSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Source").GetPathDescription().GetTable().TableIndexesSize(), 2);
    }


    Y_UNIT_TEST(DoneDuringAttachmentPreservesVectorIndexes) {
        TEnv env;
        CreateTableWithVectorIndexes(env, "/Root/Source");
        CreateTableWithVectorIndexes(env, "/Root/Dst");
        const auto pathId = env.GetPathId("/Root/Dst");

        StartVectorIndexAttachment(env, pathId, true /* cleanup */);
        AssertVectorIndexAttachment(env, pathId);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Dst").GetPathDescription().GetTable().TableIndexesSize(), 2);
    }


    Y_UNIT_TEST(CleanupBeforeVectorIndexDropPreservesIndexes) {
        TEnv env(true, ERuntimeMode::Simulated);
        CreateTableWithVectorIndexes(env, "/Root/Source");
        CreateTableWithVectorIndexes(env, "/Root/Dst");
        const auto pathId = env.GetPathId("/Root/Dst");
        const auto creator = StartVectorIndexAttachment(env);
        const auto prepare = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvPrepareAttachDst>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(prepare->Get()->DstPathId, pathId);

        // DONE/DROP can arrive while the controller persists the destination.
        // Finish attachment locally without submitting the prepared DROP INDEX.
        env.SendAsync(creator, new TEvPrivate::TEvCompleteDstAttachment());
        env.SendAsync(creator, new TEvPrivate::TEvPrepareAttachDstResult());
        AssertVectorIndexAttachment(env, pathId);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Dst").GetPathDescription().GetTable().TableIndexesSize(), 2);
    }


    Y_UNIT_TEST(StandbyDropsRestoredVectorIndexes) {
        TEnv env(true, ERuntimeMode::Simulated);
        CreateTableWithVectorIndexes(env, "/Root/Source");
        CreateTableWithVectorIndexes(env, "/Root/Dst");
        const auto pathId = env.GetPathId("/Root/Dst");
        env.GetRuntime().RegisterService(MakeReplicationServiceId(env.GetRuntime().GetNodeId(0)),
            env.GetRuntime().Register(CreateReplicationMockService(env.GetSender())));

        bool streamCreated = false;
        auto streamObserver = env.GetRuntime().AddObserver([&](IEventHandle::TPtr& ev) {
            if (ev->GetTypeRewrite() == TEvPrivate::EvCreateStreamResult && ev->HasEvent()) {
                if (const auto* result = dynamic_cast<TEvPrivate::TEvCreateStreamResult*>(ev->GetBase())) {
                    UNIT_ASSERT_C(result->IsSuccess(), result->Status.GetIssues().ToString());
                    streamCreated = true;
                }
            }
        });
        NYdb::NTable::TTableClient client(env.GetDriver(), NYdb::NTable::TClientSettings()
            .DiscoveryEndpoint(env.GetEndpoint()).Database(env.GetDatabase()));
        const auto sessionResult = env.RunCall([&] { return client.CreateSession().GetValueSync(); });
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        const auto created = env.RunCall([&] {
            return session.ExecuteSchemeQuery(TStringBuilder() << R"(
                CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/Source` AS `/Root/Dst`
                WITH (INITIAL_SCAN = FALSE, TOKEN = "root@builtin",
                    CONNECTION_STRING = "grpc://)" << env.GetEndpoint() << R"(/?database=/Root");
            )").GetValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        const auto desc = env.GetDescription("/Root/replication");
        const auto& replication = desc.GetPathDescription().GetReplicationDescription();
        UNIT_ASSERT(replication.GetState().HasPaused());
        env.GetRuntime().GrabEdgeEvent<TEvService::TEvHandshake>(env.GetSender());
        env.SendAsync(replication.GetControllerId(), new TEvService::TEvStatus());
        // Bootstrap from backup starts after the source stream is ready.
        env.GetRuntime().WaitFor("source stream creation", [&] { return streamCreated; }, TDuration::Seconds(60));
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Dst").GetPathDescription().GetTable().TableIndexesSize(), 2);

        const auto resumed = env.RunCall([&] {
            return session.ExecuteSchemeQuery(
                R"(ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = "STANDBY"))").GetValueSync();
        });
        UNIT_ASSERT_C(resumed.IsSuccess(), resumed.GetIssues().ToString());
        const auto worker = env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(env.GetSender(), TDuration::Seconds(60));
        UNIT_ASSERT_C(worker, env.GetDescription("/Root/replication").DebugString());

        const auto dst = env.GetDescription("/Root/Dst");
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/Dst"), pathId);
        UNIT_ASSERT_VALUES_EQUAL(dst.GetPathDescription().GetTable().TableIndexesSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(dst.GetPathDescription().GetTable().GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Source").GetPathDescription().GetTable().TableIndexesSize(), 2);
    }

    void RecoverAttachment(bool attached, EAttachmentSchemaChange schemaChange, bool doneWithoutSource = false) {
        TEnv env;
        const auto table = TTestTableDescription{
            .Name = "Source",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
            .ReplicationConfig = Nothing(),
        };
        env.CreateTable("/Root", *MakeTableDescription(table));
        auto dst = table;
        dst.Name = "Dst";
        env.CreateTable("/Root", *MakeTableDescription(dst));

        auto createDstCreator = [&](const TPathId& pendingDstPathId) {
            const bool finishWithoutSource = pendingDstPathId && doneWithoutSource;
            return env.GetRuntime().Register(CreateDstCreator(
                env.GetSender(), env.GetSchemeshardId("/Root/Source"),
                finishWithoutSource ? TActorId{} : env.GetYdbProxy(),
                "/Root", env.GetPathId("/Root"), 1, 1, TReplication::ETargetKind::Table,
                "/Root/Source", "/Root/Dst", EReplicationMode::ReadOnly, EConsistencyLevel::Global,
                false /* initialScan */, TReplication::EState::Ready, false, pendingDstPathId,
                finishWithoutSource));
        };

        const auto creator = createDstCreator({});
        auto prepare = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvPrepareAttachDst>(env.GetSender());
        const auto pendingDstPathId = prepare->Get()->DstPathId;
        UNIT_ASSERT_VALUES_EQUAL(pendingDstPathId, env.GetPathId("/Root/Dst"));

        if (attached) {
            env.SendAsync(creator, new TEvPrivate::TEvPrepareAttachDstResult());
            auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusSuccess, ev->Get()->Error);
        } else {
            // Restart after persisting the path ID, before SchemeShard alters the table.
            env.SendAsync(creator, new TEvents::TEvPoison());
        }

        if (schemaChange != EAttachmentSchemaChange::None) {
            const auto path = schemaChange == EAttachmentSchemaChange::Source ? "/Root/Source" : "/Root/Dst";
            auto ev = env.Send<TEvYdbProxy::TEvAlterTableResponse>(env.GetYdbProxy(),
                new TEvYdbProxy::TEvAlterTableRequest(path, NYdb::NTable::TAlterTableSettings()
                    .AppendDropColumns("value")));
            UNIT_ASSERT_C(ev->Get()->Result.IsSuccess(), ev->Get()->Result.GetIssues().ToString());
        }

        createDstCreator(pendingDstPathId);
        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        const auto desc = env.GetDescription("/Root/Dst");
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/Dst"), pendingDstPathId);
        if (schemaChange == EAttachmentSchemaChange::None) {
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusSuccess, ev->Get()->Error);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->DstPathId, pendingDstPathId);
            CheckTableReplica(table, desc.GetPathDescription().GetTable(),
                EReplicationMode::ReadOnly, EConsistencyLevel::Global);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSchemeError);
            UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, "Columns size mismatch");
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPathDescription().GetTable().GetReplicationConfig().GetMode(),
                attached ? NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY
                         : NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
        }
    }


    Y_UNIT_TEST(RecoverAttachedTable) {
        RecoverAttachment(true, EAttachmentSchemaChange::None);
    }


    Y_UNIT_TEST(RecoverAttachedTableWithSourceSchemaDrift) {
        RecoverAttachment(true, EAttachmentSchemaChange::Source);
    }


    Y_UNIT_TEST(RecoverAttachmentForDoneWithoutSource) {
        RecoverAttachment(false, EAttachmentSchemaChange::None, true);
    }


    Y_UNIT_TEST(RecoverAttachedTableForDoneWithoutSource) {
        RecoverAttachment(true, EAttachmentSchemaChange::None, true);
    }

    enum class EAttachmentStart {
        FreshWritable,
        FreshPublished,
        RecoveredPublished,
        RecoveredBeforeSubmission,
    };

    void CheckAttachmentCompletionBarrier(
            EAttachmentStart start,
            bool cleanup = false,
            bool acceptedBeforeRetry = false)
    {
        const bool recovery = start == EAttachmentStart::RecoveredPublished
            || start == EAttachmentStart::RecoveredBeforeSubmission;
        const bool beforeSubmission = start == EAttachmentStart::RecoveredBeforeSubmission;
        TEnv env;
        auto& runtime = env.GetRuntime();
        const auto table = TTestTableDescription{
            .Name = "Source",
            .KeyColumns = {"key"},
            .Columns = {{.Name = "key", .Type = "Uint32"}},
            .ReplicationConfig = Nothing(),
        };
        env.CreateTable("/Root", *MakeTableDescription(table));
        auto dst = table;
        dst.Name = "Dst";
        env.CreateTable("/Root", *MakeTableDescription(dst));
        const auto pathId = env.GetPathId("/Root/Dst");
        const auto databasePathId = env.GetPathId("/Root");
        auto description = env.GetDescription("/Root/Dst");

        const auto allocator = runtime.AllocateEdgeActor();
        const auto pipeCache = runtime.AllocateEdgeActor();
        const auto results = std::make_shared<std::atomic<ui32>>(0);
        const auto requests = std::make_shared<std::atomic<ui32>>(0);
        const auto parent = runtime.Register(new TAttachmentEventCounter(
            env.GetSender(),
            TEvPrivate::TEvCreateDstResult::EventType,
            results));
        const auto countedPipeCache = runtime.Register(new TAttachmentEventCounter(
            pipeCache,
            TEvPipeCache::TEvForward::EventType,
            requests));
        const auto txProxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TAttachmentAllocator(txProxy, allocator)));
        Y_DEFER {
            runtime.RegisterService(MakeTxProxyID(), txProxy);
        };
        const auto creator = runtime.Register(CreateDstCreator(
            parent,
            pathId.OwnerId,
            cleanup ? TActorId{} : env.GetYdbProxy(),
            "/Root",
            databasePathId,
            1,
            1,
            TReplication::ETargetKind::Table,
            "/Root/Source",
            "/Root/Dst",
            EReplicationMode::ReadOnly,
            EConsistencyLevel::Row,
            false,
            TReplication::EState::Ready,
            false,
            recovery ? pathId : TPathId{},
            cleanup));

        auto allocate = [&](ui64 txId) {
            for (;;) {
                const auto request = runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(allocator);
                if (request->Sender == creator) {
                    break;
                }
                runtime.Send(request->Forward(txProxy));
            }
            NTxProxy::TTxProxyServices services;
            services.LeaderPipeCache = countedPipeCache;
            runtime.Send(
                creator,
                allocator,
                new TEvTxUserProxy::TEvAllocateTxIdResult(txId, services, {}));
        };
        auto expectRequest = [&](ui32 type) {
            const auto request = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
            UNIT_ASSERT_VALUES_EQUAL(request->Get()->Ev->Type(), type);
        };
        auto describe = [&](bool published) {
            expectRequest(NSchemeShard::TEvSchemeShard::TEvDescribeScheme::EventType);
            auto result = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
            result->Record.SetStatus(NKikimrScheme::StatusSuccess);
            result->Record.SetPathId(pathId.LocalPathId);
            result->Record.SetPathOwnerId(pathId.OwnerId);
            *result->Record.MutablePathDescription() = description.GetPathDescription();
            if (published) {
                // SchemeShard has planned the ALTER but still awaits destination
                // shards. Its published mode alone cannot release workers.
                FillReplicationConfig(
                    *result->Record.MutablePathDescription()->MutableTable()->MutableReplicationConfig(),
                    EReplicationMode::ReadOnly,
                    EConsistencyLevel::Row);
                result->Record.MutablePathDescription()->MutableSelf()->SetPathState(
                    NKikimrSchemeOp::EPathStateAlter);
            }
            runtime.Send(creator, pipeCache, result.Release());
            Sleep(TDuration::MilliSeconds(100));
            UNIT_ASSERT_VALUES_EQUAL_C(results->load(), 0, "Attachment completed before shards");
        };
        auto proposeResult = [&](ui64 txId, NKikimrScheme::EStatus status) {
            expectRequest(NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType);
            runtime.Send(
                creator,
                pipeCache,
                new NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult(status, txId, pathId.OwnerId));
        };

        allocate(100);
        describe(start == EAttachmentStart::RecoveredPublished || start == EAttachmentStart::FreshPublished);
        if (!recovery) {
            runtime.GrabEdgeEvent<TEvPrivate::TEvPrepareAttachDst>(env.GetSender());
            env.SendAsync(creator, new TEvPrivate::TEvPrepareAttachDstResult());
        }
        allocate(101);
        if (!beforeSubmission) {
            if (!recovery) {
                // Lose the proposal response after it was submitted. The retry
                // must serialize behind that ALTER even after mode publication.
                if (acceptedBeforeRetry) {
                    proposeResult(101, NKikimrScheme::StatusAccepted);
                    expectRequest(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion::EventType);
                } else {
                    expectRequest(NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType);
                }
                runtime.Send(creator, pipeCache, new TEvPipeCache::TEvDeliveryProblem(pathId.OwnerId, false));
                env.SendAsync(creator, new TEvents::TEvWakeup());
                allocate(102);
            }
            proposeResult(recovery ? 101 : 102, NKikimrScheme::StatusMultipleModifications);
            env.SendAsync(creator, new TEvents::TEvWakeup());
            describe(true);
            allocate(103);
        }

        const ui64 txId = beforeSubmission ? 101 : 103;
        proposeResult(txId, NKikimrScheme::StatusAccepted);
        expectRequest(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion::EventType);
        const ui32 requestsBeforeStaleReplies = requests->load();
        // Replies to earlier proposals/subscriptions can survive a pipe retry.
        // Neither may replace the currently awaited transaction or complete it.
        runtime.Send(
            creator,
            pipeCache,
            new NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult(
                NKikimrScheme::StatusAccepted,
                101 - beforeSubmission,
                pathId.OwnerId));
        runtime.Send(
            creator,
            pipeCache,
            new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult(101 - beforeSubmission));
        Sleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(requests->load(), requestsBeforeStaleReplies);
        UNIT_ASSERT_VALUES_EQUAL(results->load(), 0);
        // DONE/DROP may arrive after submission. They must retain this barrier
        // and complete attachment locally before detaching the retained table.
        env.SendAsync(creator, new TEvPrivate::TEvCompleteDstAttachment());
        runtime.Send(
            creator,
            pipeCache,
            new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult(txId));
        expectRequest(NSchemeShard::TEvSchemeShard::TEvDescribeScheme::EventType);
        auto completed = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
        completed->Record.SetStatus(NKikimrScheme::StatusSuccess);
        completed->Record.SetPathId(pathId.LocalPathId);
        completed->Record.SetPathOwnerId(pathId.OwnerId);
        *completed->Record.MutablePathDescription() = description.GetPathDescription();
        FillReplicationConfig(
            *completed->Record.MutablePathDescription()->MutableTable()->MutableReplicationConfig(),
            EReplicationMode::ReadOnly,
            EConsistencyLevel::Row);
        runtime.Send(creator, pipeCache, completed.Release());
        const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->DstPathId, pathId);
    }


    Y_UNIT_TEST_TWIN(RecoveryWaitsForAttachmentShardCompletion, Cleanup) {
        CheckAttachmentCompletionBarrier(EAttachmentStart::RecoveredPublished, Cleanup);
    }


    Y_UNIT_TEST_TWIN(RecoveryBeforeAttachmentSubmission, Cleanup) {
        CheckAttachmentCompletionBarrier(EAttachmentStart::RecoveredBeforeSubmission, Cleanup);
    }


    Y_UNIT_TEST(AttachmentWaitsForCompletionAfterPipeRetry) {
        CheckAttachmentCompletionBarrier(EAttachmentStart::FreshWritable);
    }


    Y_UNIT_TEST(AttachmentIgnoresOldCompletionAfterPipeRetry) {
        CheckAttachmentCompletionBarrier(EAttachmentStart::FreshWritable, false, true);
    }


    Y_UNIT_TEST(FreshReadonlyAttachmentWaitsForShardCompletion) {
        CheckAttachmentCompletionBarrier(EAttachmentStart::FreshPublished);
    }



}

}
