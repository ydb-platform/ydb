#include "dst_cdc_creation.h"
#include "dst_cdc_creator.h"
#include "dst_creator.h"
#include "dst_alterer.h"
#include "private_events.h"
#include "target_discoverer.h"
#include "topic_mirror.h"


#include <ydb/core/base/table_index.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/persqueue/public/cluster_tracker/cluster_tracker.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/public/partition_key_range/partition_key_range.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tablet_flat/base/bloom_filter_defaults.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/replication/controller/protos/cdc_target.pb.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/replication/ut_helpers/mock_service.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_table.h>
#include <ydb/core/tx/replication/ut_helpers/test_topic.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/control_plane.h>

#include <contrib/libs/zstd/include/zstd.h>
#include <google/protobuf/text_format.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>

#include <atomic>
#include <functional>
#include <optional>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(DstCreator) {
    using namespace NTestHelpers;

    Y_UNIT_TEST_TWIN(TopicRootPartitionCount, EmptyGraph) {
        TEnv env;
        auto& runtime = env.GetRuntime();
        const auto proxy = runtime.AllocateEdgeActor();
        TTopicMirrorSettings mirror;
        mirror.Config->SetConsumer("replicator");
        const auto creator = runtime.Register(CreateDstTopicCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root"),
            .Proxy = proxy,
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = 1,
            .SrcPath = "/Root/Source",
            .DstPath = "/Root/Dst",
        }, std::move(mirror)));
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
        runtime.Send(IEventHandle::New(creator, proxy, NActors::NewEvent<TEvYdbProxy::TEvDescribeTopicResponse>(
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
        runtime.Register(CreateDstTopicAlterer({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Dst"),
            .ReplicationId = 1,
            .TargetId = 1,
            .DstPathId = env.GetPathId("/Root/Dst"),
            .DesiredState = TReplication::EState::Ready,
        }, TTopicMirrorSettings(connection, "/Root/Source", "replicator")));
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

    auto RunTopicCreator(TEnv<>& env, const TString& src, const TString& dst, ETopicBootstrap bootstrap) {
        auto& runtime = env.GetRuntime();
        TTopicMirrorSettings mirror;
        mirror.Config->SetConsumer("replicator");
        const auto creator = runtime.Register(CreateDstTopicCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = 1,
            .SrcPath = src,
            .DstPath = dst,
            .Bootstrap = bootstrap,
        }, std::move(mirror)));
        if (!runtime.IsRealThreads()) {
            runtime.EnableScheduleForActor(creator);
        }
        return runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
    }

    Y_UNIT_TEST(TopicImportRetriesBusySchemeShard) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableTopicReplication(true);
        TEnv env(flags, true, ERuntimeMode::Simulated);
        env.RunCall([&] {
            for (const auto* name : {"Src", "Dst"}) {
                auto topic = MakeTopicDescription({.Name = name});
                UNIT_ASSERT_VALUES_EQUAL(env.CreateTopic("/Root", *topic), NMsgBusProxy::MSTATUS_OK);
            }
        });
        const auto originalPath = env.GetPathId("/Root/Dst");

        auto& runtime = env.GetRuntime();
        ui32 claims = 0;
        auto observer = runtime.AddObserver<TEvPipeCache::TEvForward>([&](TEvPipeCache::TEvForward::TPtr& ev) {
            using namespace NSchemeShard::TEvSchemeShard;
            auto* forwarded = ev->Get()->Ev.Get();
            if (!forwarded || forwarded->Type() != TEvModifySchemeTransaction::EventType) {
                return;
            }
            const auto& record = static_cast<TEvModifySchemeTransaction*>(forwarded)->Record;
            if (!record.TransactionSize() || !record.GetTransaction(0).HasAlterPersQueueGroup()) {
                return;
            }
            if (++claims == 1) {
                runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, new TEvModifySchemeTransactionResult(
                    NKikimrScheme::StatusResourceExhausted, record.GetTxId(), originalPath.OwnerId, "in-flight limit")));
                ev.Reset();
            }
        });

        const auto result = RunTopicCreator(env, "/Root/Src", "/Root/Dst", ETopicBootstrap::Import);
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->DstPathId, originalPath);

        // A restart before the controller saves the id must reuse the committed claim.
        const auto replay = RunTopicCreator(env, "/Root/Src", "/Root/Dst", ETopicBootstrap::Import);
        UNIT_ASSERT_C(replay->Get()->IsSuccess(), replay->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(replay->Get()->DstPathId, originalPath);
        UNIT_ASSERT_VALUES_EQUAL(claims, 2);
        const auto desc = env.GetDescription("/Root/Dst");
        const auto& config = desc.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(config.GetReplicationSourceConsumer(), "replicator");
        UNIT_ASSERT(!config.GetPartitionConfig().HasMirrorFrom());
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
        const auto behind = RunTopicCreator(env, "/Root/Dst", "/Root/Unsplit", ETopicBootstrap::Switchover);
        UNIT_ASSERT_C(behind->Get()->IsSuccess(), behind->Get()->Error);
        const auto ahead = RunTopicCreator(env, "/Root/Unsplit", "/Root/Dst", ETopicBootstrap::Switchover);
        UNIT_ASSERT(!ahead->Get()->IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(ahead->Get()->Error, "unexpected destination partition");

        auto fixed = MakeTopicDescription({.Name = "FixedDst"});
        UNIT_ASSERT_VALUES_EQUAL(env.CreateTopic("/Root", *fixed), NMsgBusProxy::MSTATUS_OK);
        fixed->SetName("FixedSrc");
        fixed->SetTotalGroupCount(2);
        UNIT_ASSERT_VALUES_EQUAL(env.CreateTopic("/Root", *fixed), NMsgBusProxy::MSTATUS_OK);
        const auto missingRoot = RunTopicCreator(env, "/Root/FixedSrc", "/Root/FixedDst", ETopicBootstrap::Switchover);
        UNIT_ASSERT(!missingRoot->Get()->IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(missingRoot->Get()->Error, "missing root partition 1");

        // Both bootstrap modes accept a split source. The creator checks the destination on switchover.
        for (const bool switchover : {false, true}) {
            NKikimrReplication::TReplicationConfig config;
            config.MutableSrcConnectionParams()->SetEndpoint(env.GetEndpoint());
            config.MutableSrcConnectionParams()->SetDatabase(env.GetDatabase());
            config.MutableConsistencySettings()->MutableRow();
            if (switchover) {
                config.SetBootstrap(NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER);
            }
            auto* target = config.MutableSpecific()->AddTargets();
            target->SetSrcPath("/Root/Dst");
            target->SetDstPath("/Root/Replica");
            runtime.Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(), config));
            const auto discovered = runtime.GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
            UNIT_ASSERT_C(discovered->Get()->IsSuccess(),
                "switchover=" << switchover << " " << discovered->Get()->ToString());
            UNIT_ASSERT_VALUES_EQUAL(discovered->Get()->ToAdd.size(), 1);
            UNIT_ASSERT(discovered->Get()->ToAdd.front().Kind == TReplication::ETargetKind::Topic);
        }

        const auto described = env.Send<TEvYdbProxy::TEvDescribeTopicResponse>(env.GetYdbProxy(),
            NActors::NewEvent<TEvYdbProxy::TEvDescribeTopicRequest>("/Root/Dst", NYdb::NTopic::TDescribeTopicSettings{}));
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
            const auto creator = runtime.Register(CreateDstTopicCreator({
                .Parent = env.GetSender(),
                .SchemeShardId = schemeShard,
                .Proxy = proxy,
                .Database = "/Root",
                .PathId = env.GetPathId("/Root"),
                .ReplicationId = 1,
                .TargetId = 1,
                .SrcPath = "/Root/Source",
                .DstPath = "/Root/Dst",
                .Bootstrap = ETopicBootstrap::Switchover,
            }, std::move(mirror)));
            const auto request = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTopicRequest>(proxy);
            runtime.Send(IEventHandle::New(creator, proxy, NActors::NewEvent<TEvYdbProxy::TEvDescribeTopicResponse>(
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
        runtime.Register(CreateDstTopicAlterer({
            .Parent = env.GetSender(),
            .SchemeShardId = schemeShard,
            .ReplicationId = 1,
            .TargetId = 1,
            .DstPathId = env.GetPathId("/Root/Dst"),
            .DesiredState = TReplication::EState::Ready,
            .Switchover = true,
        }, TTopicMirrorSettings(connection, "/Root/Source", "replicator")));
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

    struct TFeed {
        TString Name;
        ui64 CreateStep = 0;
        ui64 CreateTxId = 0;
    };

    // Adds a changefeed on the source through the proxy and returns it as the export records it.
    TFeed AddFeed(TEnv<>& env, const TString& table, const TString& name) {
        const auto created = env.Send<TEvYdbProxy::TEvAlterTableResponse>(env.GetYdbProxy(),
            NActors::NewEvent<TEvYdbProxy::TEvAlterTableRequest>(table,
                NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(
                    NYdb::NTable::TChangefeedDescription(name, NYdb::NTable::EChangefeedMode::Updates,
                        NYdb::NTable::EChangefeedFormat::Json))));
        UNIT_ASSERT_C(created->Get()->Result.IsSuccess(), created->Get()->Result.GetIssues().ToString());
        const auto self = env.GetDescription(table + "/" + name).GetPathDescription().GetSelf();
        return {.Name = name, .CreateStep = self.GetCreateStep(), .CreateTxId = self.GetCreateTxId()};
    }

    void StampProvenance(TEnv<>& env, const TString& path, const TMaybe<TVector<TFeed>>& feeds) {
        const auto schemeShardId = env.GetSchemeshardId(path);
        static std::atomic<ui64> nextTxId{200500};
        const ui64 txId = nextTxId++;
        auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShardId);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        tx.SetInternal(true);
        env.GetPathId(path).ToProto(tx.MutableAlterTable()->MutablePathId());
        auto& config = *tx.MutableAlterTable()->MutableReplicationConfig();
        FillReplicationConfig(config, EReplicationMode::ReadOnly, EConsistencyLevel::Row);
        config.SetImportState(NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
        if (feeds) {
            config.SetSnapshotFeedsKnown(true);
            for (const auto& feed : *feeds) {
                auto& out = *config.AddSnapshotReplicationFeeds();
                out.SetName(feed.Name);
                out.SetCreateStep(feed.CreateStep);
                out.SetCreateTxId(feed.CreateTxId);
            }
        }
        auto result = env.Send<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(schemeShardId, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted, result->Get()->Record.GetReason());
        env.Send<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(schemeShardId,
            new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(txId));
    }

    // Attaches /Root/Dst, stamped with feeds, as a replica fed by stream-x on /Root/Source.
    TEvPrivate::TEvCreateDstResult::TPtr AttachStamped(TEnv<>& env,
            TReplication::ETargetKind kind, const std::function<TMaybe<TVector<TFeed>>(const TFeed&)>& feeds)
    {
        auto table = TTestTableDescription{
            .Name = "Source",
            .KeyColumns = {"key"},
            .Columns = {{.Name = "key", .Type = "Uint32"}},
            .ReplicationConfig = Nothing(),
        };
        env.CreateTable("/Root", *MakeTableDescription(table));
        const auto ours = AddFeed(env, "/Root/Source", "stream-x");
        table.Name = "Dst";
        env.CreateTable("/Root", *MakeTableDescription(table));
        StampProvenance(env, "/Root/Dst", feeds(ours));

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = kind,
            .SrcPath = "/Root/Source",
            .DstPath = "/Root/Dst",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = false,
            .DesiredState = TReplication::EState::Ready,
            .Switchover = false,
            .StreamName = "stream-x",
            .StreamPath = "/Root/Source/stream-x",
        }));
        return env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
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

    NKikimrScheme::EStatus RunSwitchover(TEnv<>& env, bool switchover, const TString& streamName = {}) {
        const auto src = PlainTable("Table");
        env.CreateTable("/Root", *MakeTableDescription(src));
        env.CreateTable("/Root", *MakeTableDescription(PlainTable("Replica")));
        UNIT_ASSERT_VALUES_EQUAL(
            env.GetDescription("/Root/Replica").GetPathDescription().GetTable().GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Table"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Table",
            .DstPath = "/Root/Replica",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = false /* initialScan */,
            .DesiredState = TReplication::EState::Ready,
            .Switchover = switchover,
            .StreamName = streamName,
        }));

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

    // The demote marks the table IMPORTED without a stamp, and the re-describe that follows sees a
    // read-only table; provenance must not refuse it.
    Y_UNIT_TEST(SwitchoverWithSnapshotProvenance) {
        NTestHelpers::TFeatureFlags flags;
        flags.FeatureFlags.SetEnableAsyncReplicationSnapshotProvenance(true);
        TEnv env(flags);
        UNIT_ASSERT_VALUES_EQUAL(RunSwitchover(env, true, "stream-x"), NKikimrScheme::StatusSuccess);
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

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Replica"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Table",
            .DstPath = "/Root/Replica",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = false /* initialScan */,
            .DesiredState = TReplication::EState::Ready,
            .Switchover = true /* switchover */,
        }));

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

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Replica"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Table",
            .DstPath = "/Root/Replica",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = false /* initialScan */,
            .DesiredState = TReplication::EState::Ready,
            .Switchover = true /* switchover */,
        }));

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

    // Serial and Int32 NOT NULL describe as the same Int32 column.
    void CreateIdTable(TEnv<>& env, const TString& name, bool serial) {
        NKikimrSchemeOp::TIndexedTableCreationConfig config;
        auto& table = *config.MutableTableDescription();
        table.SetName(name);
        auto* id = table.AddColumns();
        id->SetName("id");
        id->SetType("Int32");
        id->SetNotNull(true);
        auto* value = table.AddColumns();
        value->SetName("value");
        value->SetType("Utf8");
        table.AddKeyColumnNames("id");
        if (serial) {
            id->SetDefaultFromSequence("_serial_column_id");
            auto* sequence = config.AddSequenceDescription();
            sequence->SetName("_serial_column_id");
            sequence->SetMinValue(1);
            sequence->SetDataType("Int32");
        }
        env.CreateIndexedTable("/Root", config);
    }

    TEvPrivate::TEvCreateDstResult::TPtr AttachIdTable(bool srcSerial, bool dstSerial, bool switchover) {
        TEnv env;
        CreateIdTable(env, "Table", srcSerial);
        CreateIdTable(env, "Replica", dstSerial);
        if (!switchover) {
            SetImportState(env, "/Root/Replica", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
        }

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Table"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Table",
            .DstPath = "/Root/Replica",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = false /* initialScan */,
            .DesiredState = TReplication::EState::Ready,
            .Switchover = switchover,
        }));

        return env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
    }

    void SequenceDefaultMismatch(bool srcSerial, bool switchover) {
        const auto ev = AttachIdTable(srcSerial, !srcSerial, switchover);
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusSchemeError, ev->Get()->Error);
        UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, TStringBuilder()
            << "Column sequence default mismatch: name: id, expected: " << (srcSerial ? "sequence" : "none")
            << ", got: " << (srcSerial ? "none" : "sequence"));
    }

    Y_UNIT_TEST_TWIN(SerialSourceRefusesPlainDestination, Switchover) {
        SequenceDefaultMismatch(true, Switchover);
    }

    Y_UNIT_TEST_TWIN(PlainSourceRefusesSerialDestination, Switchover) {
        SequenceDefaultMismatch(false, Switchover);
    }

    Y_UNIT_TEST_TWIN(SerialSourceAcceptsSerialDestination, Switchover) {
        const auto ev = AttachIdTable(true, true, Switchover);
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusSuccess, ev->Get()->Error);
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
        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Table"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Table",
            .DstPath = replicatedPath,
            .Mode = mode,
            .Consistency = consistency,
        }));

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

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Table"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Table",
            .DstPath = "/Root/Table_replica",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
        }));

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

    Y_UNIT_TEST(RejectsExpressionDefaultBootstrap) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableDefaultFromExpression(true);
        TEnv env(flags);
        auto source = MakeTableDescription(TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {{.Name = "key", .Type = "Uint32"}, {.Name = "value", .Type = "Uint64"}},
            .ReplicationConfig = Nothing(),
        });
        auto* expression = source->MutableColumns(1)->MutableDefaultFromExpression();
        expression->SetExprText("RandomNumber(1)");
        expression->SetExprTextVersion(1);
        expression->SetStored(true);
        expression->SetWritable(true);
        env.CreateTable("/Root", *source);

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Table"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Table",
            .DstPath = "/Root/Replica",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
        }));
        auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusInvalidParameter, result->Get()->Error);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "replicating tables with DEFAULT expressions is not supported");
        const auto replica = env.GetDescription("/Root/Replica");
        UNIT_ASSERT_VALUES_EQUAL_C(replica.GetSchemeStatus(), NKikimrScheme::StatusPathDoesNotExist, replica.ShortDebugString());
        const auto describe = env.GetDescription("/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(describe.GetPathDescription().GetTable().GetColumns(1)
            .GetDefaultFromExpression().SerializeAsString(), expression->SerializeAsString());
    }

    using TReplicationConfig = NKikimrReplication::TReplicationConfig;

    TActorId StartBloomCreator(TEnv<>& env, const TActorId& proxy, TReplicationConfig::EBootstrapMode mode,
            const TString& streamName = {}, TReplication::EState desiredState = TReplication::EState::Ready)
    {
        const auto pathId = env.GetPathId("/Root");
        return env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = pathId.OwnerId,
            .Proxy = proxy,
            .Database = "/Root",
            .PathId = pathId,
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Source",
            .DstPath = "/Root/Dst",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = mode == TReplicationConfig::BOOTSTRAP_MODE_SCAN,
            .DesiredState = desiredState,
            .Switchover = mode == TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER,
            .StreamName = streamName,
        }));
    }

    TEvPrivate::TEvCreateDstResult::TPtr RunBloomCreator(TEnv<>& env,
            TReplicationConfig::EBootstrapMode mode, const TString& streamName = {})
    {
        StartBloomCreator(env, env.GetYdbProxy(), mode, streamName);
        return env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
    }

    void CreateTableWithBloomPrefix(TEnv<>& env, const TString& name, double fpp, bool named = false,
            const TString& indexName = "by_region") {
        auto table = MakeTableDescription(TTestTableDescription{
            .Name = name,
            .KeyColumns = {"k1", "k2", "k3"},
            .Columns = {
                {.Name = "k1", .Type = "Uint64"},
                {.Name = "k2", .Type = "Uint64"},
                {.Name = "k3", .Type = "Uint64"},
            },
            .ReplicationConfig = Nothing(),
        });
        auto* prefix = table->MutablePartitionConfig()->AddByKeyFilterPrefixes();
        prefix->SetPrefixLength(2);
        prefix->SetFalsePositiveProbability(fpp);
        if (!named) {
            env.CreateTable("/Root", *table);
            return;
        }

        // SQL creates both representations. DescribeTable only sends the named one to the controller.
        table->MutablePartitionConfig()->SetEnableFilterByKey(false);
        NKikimrSchemeOp::TIndexedTableCreationConfig create;
        create.MutableTableDescription()->Swap(table.Get());
        auto* index = create.AddIndexDescription();
        index->SetName(indexName);
        index->SetType(NKikimrSchemeOp::EIndexTypeLocalBloomFilter);
        index->AddKeyColumnNames("k1");
        index->AddKeyColumnNames("k2");
        index->MutableBloomFilterDescription()->SetFalsePositiveProbability(fpp);
        UNIT_ASSERT_VALUES_EQUAL(env.CreateIndexedTable("/Root", create), NMsgBusProxy::MSTATUS_OK);
    }

    void CheckDestinationBloomPrefix(TEnv<>& env, ui32 length, double fpp, bool named = false) {
        const auto dst = env.GetDescription("/Root/Dst");
        const auto& table = dst.GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL_C(table.TableIndexesSize(), named ? 1 : 0, table.ShortDebugString());
        const auto& prefixes = table.GetPartitionConfig().GetByKeyFilterPrefixes();
        UNIT_ASSERT_VALUES_EQUAL_C(prefixes.size(), 1, table.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(prefixes.Get(0).GetPrefixLength(), length);
        UNIT_ASSERT_VALUES_EQUAL(prefixes.Get(0).GetFalsePositiveProbability(), fpp);
        if (!named) {
            return;
        }

        UNIT_ASSERT(table.GetPartitionConfig().HasEnableFilterByKey());
        UNIT_ASSERT(!table.GetPartitionConfig().GetEnableFilterByKey());
        const auto& index = table.GetTableIndexes(0);
        UNIT_ASSERT_VALUES_EQUAL(index.GetName(), "by_region");
        UNIT_ASSERT_VALUES_EQUAL(index.GetType(), NKikimrSchemeOp::EIndexTypeLocalBloomFilter);
        UNIT_ASSERT_VALUES_EQUAL(index.GetState(), NKikimrSchemeOp::EIndexStateReady);
        UNIT_ASSERT_VALUES_EQUAL(index.IndexImplTableDescriptionsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(NTable::GetBloomFilterFpp(index.GetBloomFilterDescription()), fpp);

        const auto response = env.Send<TEvYdbProxy::TEvDescribeTableResponse>(env.GetYdbProxy(),
            new TEvYdbProxy::TEvDescribeTableRequest("/Root/Dst", {}));
        const auto& result = response->Get()->Result;
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto description = result.GetTableDescription();
        const auto& proto = NYdb::TProtoAccessor::GetProto(description);
        UNIT_ASSERT_VALUES_EQUAL(proto.indexes_size(), 1);
        const auto& described = proto.indexes(0);
        UNIT_ASSERT_VALUES_EQUAL(described.name(), "by_region");
        UNIT_ASSERT(described.status() == Ydb::Table::TableIndexDescription::STATUS_READY);
        UNIT_ASSERT_VALUES_EQUAL(described.index_columns_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(described.index_columns(0), "k1");
        UNIT_ASSERT_VALUES_EQUAL(described.index_columns(1), "k2");
        UNIT_ASSERT(described.has_local_bloom_filter_index());
        const auto& bloom = described.local_bloom_filter_index();
        UNIT_ASSERT_VALUES_EQUAL(bloom.has_false_positive_probability()
            ? bloom.false_positive_probability() : NTable::DefaultBloomFilterFpp, fpp);
    }

    Y_UNIT_TEST_TWIN(ReplicateNamedBloomFilter, UseDefaultFpp) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags);
        const double fpp = UseDefaultFpp ? NTable::DefaultBloomFilterFpp : 0.02;
        CreateTableWithBloomPrefix(env, "Source", fpp, true);

        TReplicationConfig config;
        config.MutableSrcConnectionParams()->SetDatabase("/Root");
        auto* target = config.MutableSpecific()->AddTargets();
        target->SetSrcPath("/Root/Source");
        target->SetDstPath("/Root/Dst");
        env.GetRuntime().Register(CreateTargetDiscoverer(env.GetSender(), 1, env.GetYdbProxy(), config));
        const auto discovered = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDiscoveryTargetsResult>(env.GetSender());
        UNIT_ASSERT(discovered->Get()->IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(discovered->Get()->ToAdd.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(discovered->Get()->ToAdd.front().Kind, TReplication::ETargetKind::Table);

        const auto result = RunBloomCreator(env, TReplicationConfig::BOOTSTRAP_MODE_SCAN);
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
        const auto retry = RunBloomCreator(env, TReplicationConfig::BOOTSTRAP_MODE_SCAN);
        UNIT_ASSERT_C(retry->Get()->IsSuccess(), retry->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get()->DstPathId, result->Get()->DstPathId);
        CheckDestinationBloomPrefix(env, 2, fpp, true);
    }

    Y_UNIT_TEST_QUAD(CreateNamedBloomFilterRequest, Placeholder, LegacyRejection) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags, true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const double fpp = Placeholder ? NTable::DefaultBloomFilterFpp : 0.02;
        CreateTableWithBloomPrefix(env, "Source", fpp, true);

        ui32 attempts = 0;
        auto observer = runtime.AddObserver<TEvPipeCache::TEvForward>([&](TEvPipeCache::TEvForward::TPtr& ev) {
            using TRequest = NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction;
            auto* forwarded = ev->Get()->Ev.Get();
            if (!forwarded || forwarded->Type() != TRequest::EventType) {
                return;
            }
            const auto& record = static_cast<TRequest*>(forwarded)->Record;
            if (!record.TransactionSize()) {
                return;
            }
            const auto& create = record.GetTransaction(0).GetCreateIndexedTable();
            if (create.GetTableDescription().GetName() != "Dst") {
                return;
            }
            // Inspect the wire request before the current SchemeShard can derive missing prefixes.
            UNIT_ASSERT_VALUES_EQUAL(create.IndexDescriptionSize(), 1);
            const auto& index = create.GetIndexDescription(0);
            UNIT_ASSERT_VALUES_EQUAL(index.GetName(), "by_region");
            UNIT_ASSERT_VALUES_EQUAL(index.GetBloomFilterDescription().GetFalsePositiveProbability(), fpp);
            const auto& config = create.GetTableDescription().GetPartitionConfig();
            UNIT_ASSERT(config.HasEnableFilterByKey() && !config.GetEnableFilterByKey());
            UNIT_ASSERT_VALUES_EQUAL(config.ByKeyFilterPrefixesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(config.GetByKeyFilterPrefixes(0).GetPrefixLength(), 2);
            UNIT_ASSERT_VALUES_EQUAL(config.GetByKeyFilterPrefixes(0).GetFalsePositiveProbability(), fpp);
            if (++attempts == 1) {
                runtime.Send(new IEventHandle(ev->Sender, ev->Recipient,
                    new NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult(
                        NKikimrScheme::StatusInvalidParameter, record.GetTxId(), 0, LegacyRejection
                            ? "Cannot disable KEY_BLOOM_FILTER and add bloom filter prefixes in the same operation"
                            : "Invalid table setting"), 0, ev->Cookie));
                ev.Reset();
            }
        });

        const auto creator = StartBloomCreator(env, env.GetYdbProxy(),
            Placeholder ? TReplicationConfig::BOOTSTRAP_MODE_IMPORT : TReplicationConfig::BOOTSTRAP_MODE_SCAN,
            {}, Placeholder ? TReplication::EState::Paused : TReplication::EState::Ready);
        runtime.EnableScheduleForActor(creator);
        const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        if (LegacyRejection) {
            UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->WaitingImport, Placeholder);
            UNIT_ASSERT_VALUES_EQUAL(attempts, 2);
            CheckDestinationBloomPrefix(env, 2, fpp, true);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusInvalidParameter);
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Invalid table setting");
            UNIT_ASSERT_VALUES_EQUAL(attempts, 1);
        }
    }

    Y_UNIT_TEST_TWIN(RejectInvalidNamedBloomBeforeCreate, Placeholder) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags, true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto proxy = runtime.AllocateEdgeActor();
        // A legacy SchemeShard could forward invalid physical prefixes to DataShard.
        auto observer = runtime.AddObserver<TEvPipeCache::TEvForward>([](TEvPipeCache::TEvForward::TPtr& ev) {
            auto* forwarded = ev->Get()->Ev.Get();
            UNIT_ASSERT(!forwarded || forwarded->Type() != NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType);
        });
        for (const auto* indexes : {
                R"(indexes { name: "ix" index_columns: ["key", "value"] local_bloom_filter_index {} })",
                R"(indexes { name: "ix" index_columns: "value" local_bloom_filter_index {} })",
                R"(indexes { name: "ix" local_bloom_filter_index {} })",
                R"(indexes { name: "ix" index_columns: "key" data_columns: "value" local_bloom_filter_index {} })",
                R"(indexes { name: "ix" index_columns: "key" local_bloom_filter_index { false_positive_probability: 1 } })",
                R"(indexes { name: "ix" index_columns: "key" local_bloom_filter_index {} }
                   indexes { name: "other" index_columns: "key" local_bloom_filter_index {} })"}) {
            const auto creator = StartBloomCreator(env, proxy,
                Placeholder ? TReplicationConfig::BOOTSTRAP_MODE_IMPORT : TReplicationConfig::BOOTSTRAP_MODE_SCAN,
                {}, Placeholder ? TReplication::EState::Paused : TReplication::EState::Ready);
            const auto request = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTableRequest>(proxy);
            Ydb::Table::DescribeTableResult source;
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(TStringBuilder() << R"(
                columns { name: "key" type { optional_type { item { type_id: UINT64 } } } }
                columns { name: "value" type { optional_type { item { type_id: UINT64 } } } }
                primary_key: "key"
            )" << indexes, &source));
            runtime.Send(new IEventHandle(creator, proxy, new TEvYdbProxy::TEvDescribeTableResponse(
                NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), std::move(source), NYdb::NTable::TDescribeTableSettings()),
                0, request->Cookie));
            const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusSchemeError, indexes);
        }
    }

    Y_UNIT_TEST_QUAD(RetryLegacyNamedBloomPlaceholder, InitialScan, ConflictingFpp) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags, true, ERuntimeMode::Simulated);
        CreateTableWithBloomPrefix(env, "Source", 0.02, true);
        auto create = [&](bool scan) {
            StartBloomCreator(env, env.GetYdbProxy(),
                scan ? TReplicationConfig::BOOTSTRAP_MODE_SCAN : TReplicationConfig::BOOTSTRAP_MODE_IMPORT,
                {}, scan ? TReplication::EState::Ready : TReplication::EState::Paused);
            return env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        };
        const auto first = create(false);
        UNIT_ASSERT_C(first->Get()->IsSuccess(), first->Get()->Error);
        auto observer = env.GetRuntime().AddObserver<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>(
            [&](const auto& ev) {
                if (ev->Get()->GetRecord().GetPathDescription().GetTable().GetName() == "Dst") {
                    auto* config = ev->Get()->MutableRecord()->MutablePathDescription()->MutableTable()->MutablePartitionConfig();
                    if (ConflictingFpp) {
                        config->MutableByKeyFilterPrefixes(0)->SetFalsePositiveProbability(0.01);
                    } else {
                        config->ClearByKeyFilterPrefixes();
                    }
                }
            });
        const auto retry = create(InitialScan);
        if (InitialScan || ConflictingFpp) {
            UNIT_ASSERT_VALUES_EQUAL(retry->Get()->Status, NKikimrScheme::StatusSchemeError);
            UNIT_ASSERT_STRING_CONTAINS(retry->Get()->Error, "Missing or incompatible physical Bloom filter");
        } else {
            UNIT_ASSERT_C(retry->Get()->IsSuccess(), retry->Get()->Error);
            UNIT_ASSERT(retry->Get()->WaitingImport);
            UNIT_ASSERT_VALUES_EQUAL(retry->Get()->DstPathId, first->Get()->DstPathId);
        }
    }

    Y_UNIT_TEST_QUAD(AttachNamedBloomFilter, Switchover, ConflictingFpp) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags);
        CreateTableWithBloomPrefix(env, "Source", 0.02, true);
        const double fpp = ConflictingFpp ? 0.01 : 0.02;
        CreateTableWithBloomPrefix(env, "Dst", fpp, true);
        if (!Switchover) {
            SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
        }
        const auto pathId = env.GetPathId("/Root/Dst");
        const auto result = RunBloomCreator(env, Switchover
            ? TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER : TReplicationConfig::BOOTSTRAP_MODE_IMPORT);
        if (ConflictingFpp) {
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusSchemeError);
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Bloom filter probability mismatch");
        } else {
            UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->DstPathId, pathId);
        }
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/Dst"), pathId);
        const auto dst = env.GetDescription("/Root/Dst");
        UNIT_ASSERT_VALUES_EQUAL(dst.GetPathDescription().GetTable().GetReplicationConfig().GetMode(),
            Switchover && ConflictingFpp ? NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE
                : NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        CheckDestinationBloomPrefix(env, 2, fpp, true);
    }

    Y_UNIT_TEST_QUAD(AttachPhysicalBloomWithChangefeed, Switchover, Renamed) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags);
        CreateTableWithBloomPrefix(env, "Source", 0.02);
        AddFeed(env, "/Root/Source", "idx_bloom_2");
        const TString name = Renamed ? "idx_bloom_2_1" : "idx_bloom_2";
        CreateTableWithBloomPrefix(env, "Dst", 0.02, true, name);
        if (Renamed) {
            AddFeed(env, "/Root/Dst", "idx_bloom_2");
        }
        if (!Switchover) {
            SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
        }
        const auto pathId = env.GetPathId("/Root/Dst");
        const auto result = RunBloomCreator(env, Switchover
            ? TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER : TReplicationConfig::BOOTSTRAP_MODE_IMPORT);
        if (Switchover && Renamed) {
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusSchemeError);
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Cannot find index");
        } else {
            UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
        }
        if (!Switchover && Renamed) {
            // The import can finish before a restarted controller records the placeholder creation.
            StartBloomCreator(env, env.GetYdbProxy(), TReplicationConfig::BOOTSTRAP_MODE_IMPORT, {}, TReplication::EState::Paused);
            const auto retry = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            UNIT_ASSERT_C(retry->Get()->IsSuccess(), retry->Get()->Error);
            UNIT_ASSERT_VALUES_EQUAL(retry->Get()->DstPathId, pathId);
        }
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/Dst"), pathId);
        const auto dst = env.GetDescription("/Root/Dst");
        const auto& table = dst.GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.GetTableIndexes(0).GetName(), name);
        UNIT_ASSERT_VALUES_EQUAL(table.GetPartitionConfig().GetByKeyFilterPrefixes(0).GetFalsePositiveProbability(), 0.02);
    }

    Y_UNIT_TEST_TWIN(AttachRejectsUnprovenBloomAlias, NamedSource) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags);
        CreateTableWithBloomPrefix(env, "Source", 0.02, NamedSource, "idx_bloom_2");
        if (!NamedSource) {
            AddFeed(env, "/Root/Source", "idx_bloom_2");
        }
        // A genuine name must match exactly. A synthetic one allows only the first free suffix.
        CreateTableWithBloomPrefix(env, "Dst", 0.02, true, NamedSource ? "idx_bloom_2_1" : "idx_bloom_2_2");
        AddFeed(env, "/Root/Dst", "idx_bloom_2");
        SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
        const auto result = RunBloomCreator(env, TReplicationConfig::BOOTSTRAP_MODE_IMPORT);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusSchemeError);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Cannot find index");
    }

    Y_UNIT_TEST_TWIN(AttachRejectsIncompleteNamedBloomFilter, MissingPhysicalFilter) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags, true, ERuntimeMode::Simulated);
        CreateTableWithBloomPrefix(env, "Source", 0.02, true);
        CreateTableWithBloomPrefix(env, "Dst", 0.02, MissingPhysicalFilter);
        SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);

        // Model the description of an older destination with only the named object.
        auto observer = env.GetRuntime().AddObserver<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>(
            [&](const auto& ev) {
                if (MissingPhysicalFilter && ev->Get()->GetRecord().GetPathDescription().GetTable().GetName() == "Dst") {
                    ev->Get()->MutableRecord()->MutablePathDescription()->MutableTable()
                        ->MutablePartitionConfig()->ClearByKeyFilterPrefixes();
                }
            });
        const auto result = RunBloomCreator(env, TReplicationConfig::BOOTSTRAP_MODE_IMPORT);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusSchemeError);
        if (MissingPhysicalFilter) {
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Missing or incompatible physical Bloom filter");
        } else {
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Indexes size mismatch: expected: 1, got: 0");
        }
    }

    Y_UNIT_TEST_TWIN(ReplicateLocalBloomFilterPrefix, UseDefaultFpp) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);
        TEnv env(flags);
        const double fpp = UseDefaultFpp ? NTable::DefaultBloomFilterFpp : 0.05;
        CreateTableWithBloomPrefix(env, "Source", fpp);

        const auto result = RunBloomCreator(env, TReplicationConfig::BOOTSTRAP_MODE_SCAN);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusSuccess, result->Get()->Error);
        CheckDestinationBloomPrefix(env, 2, fpp);
    }

    Y_UNIT_TEST(AttachPreservesImportedBloomProbability) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);
        TEnv env(flags);
        CreateTableWithBloomPrefix(env, "Source", 0.05);
        CreateTableWithBloomPrefix(env, "Dst", 0.01);
        SetImportState(env, "/Root/Dst", NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
        const auto importedPath = env.GetPathId("/Root/Dst");

        const auto result = RunBloomCreator(env, TReplicationConfig::BOOTSTRAP_MODE_IMPORT);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusSuccess, result->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->DstPathId, importedPath);
        CheckDestinationBloomPrefix(env, 2, 0.01);
    }

    // Reproduce a named index created before CreateTable started installing physical filters.
    void CreateLegacyBloomTable(TEnv<>& env, const NKikimrSchemeOp::TTableDescription& table,
            const TString& indexName, const TString& column, std::optional<double> fpp = 0.01)
    {
        const auto schemeShardId = env.GetSchemeshardId("/Root");
        constexpr ui64 txId = 300700;
        auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShardId);
        auto& tx = *request->Record.AddTransaction();
        tx.SetInternal(true);
        tx.SetWorkingDir("/Root");
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateIndexedTable);
        auto& create = *tx.MutableCreateIndexedTable();
        *create.MutableTableDescription() = table;
        auto* index = create.AddIndexDescription();
        index->SetType(NKikimrSchemeOp::EIndexTypeLocalBloomFilter);
        index->SetState(NKikimrSchemeOp::EIndexStateReady);
        index->SetName(indexName);
        index->AddKeyColumnNames(column);
        if (fpp) {
            index->MutableBloomFilterDescription()->SetFalsePositiveProbability(*fpp);
        }
        const auto response = env.Send<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(schemeShardId, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted, response->Get()->Record.GetReason());
        env.Send<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(schemeShardId,
            new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(txId));
    }

    Y_UNIT_TEST_TWIN(DumpAndReplicationDescribeOnlyReturnPhysicalBloom, Named) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);
        TEnv env(flags);
        if (Named) {
            // An internal CreateIndexedTable from an old controller has no FPP in the request.
            CreateLegacyBloomTable(env, *MakeTableDescription(PlainTable("Source")), "by_key", "key", std::nullopt);
            const auto source = env.GetDescription("/Root/Source");
            const auto& table = source.GetPathDescription().GetTable();
            UNIT_ASSERT_VALUES_EQUAL(table.GetPartitionConfig().ByKeyFilterPrefixesSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(table.TableIndexesSize(), 1);
            const auto& bloom = table.GetTableIndexes(0).GetBloomFilterDescription();
            UNIT_ASSERT(bloom.HasFalsePositiveProbability());
            UNIT_ASSERT_VALUES_EQUAL(bloom.GetFalsePositiveProbability(), NTable::DefaultBloomFilterFpp);
        } else {
            CreateTableWithBloomPrefix(env, "Source", NTable::DefaultBloomFilterFpp);
        }

        for (const char* requestType : {"", "dump", "replication"}) {
            const bool snapshot = requestType[0] != 0;
            NYdb::NTable::TDescribeTableSettings settings;
            if (snapshot) {
                settings.RequestType(requestType);
            }
            const auto response = env.Send<TEvYdbProxy::TEvDescribeTableResponse>(env.GetYdbProxy(),
                NActors::NewEvent<TEvYdbProxy::TEvDescribeTableRequest>("/Root/Source", std::move(settings)));
            const auto& result = response->Get()->Result;
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto description = result.GetTableDescription();
            const auto& proto = NYdb::TProtoAccessor::GetProto(description);
            if (Named && snapshot) {
                UNIT_ASSERT_VALUES_EQUAL(proto.indexes_size(), 0);
                continue;
            }
            UNIT_ASSERT_VALUES_EQUAL(proto.indexes_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(proto.indexes(0).name(), Named ? "by_key" : "idx_bloom_2");
            const auto& bloom = proto.indexes(0).local_bloom_filter_index();
            UNIT_ASSERT_VALUES_EQUAL(bloom.has_false_positive_probability(), snapshot);
            if (snapshot) {
                UNIT_ASSERT_VALUES_EQUAL(bloom.false_positive_probability(), NTable::DefaultBloomFilterFpp);
            }
        }
    }

    Y_UNIT_TEST_TWIN(ReplicatePhysicalBloomWithLegacyObject, WithPhysicalFilter) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);
        TEnv env(flags);
        auto source = MakeTableDescription(PlainTable("Source"));
        if (WithPhysicalFilter) {
            auto* prefix = source->MutablePartitionConfig()->AddByKeyFilterPrefixes();
            prefix->SetPrefixLength(1);
            prefix->SetFalsePositiveProbability(0.05);
        }
        // A non-prefix object used to hide a physical prefix of the same length.
        CreateLegacyBloomTable(env, *source, "idx_bloom_1", WithPhysicalFilter ? "value" : "key");

        const auto result = RunBloomCreator(env, TReplicationConfig::BOOTSTRAP_MODE_SCAN);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusSuccess, result->Get()->Error);
        const auto desc = env.GetDescription("/Root/Dst");
        const auto& table = desc.GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.TableIndexesSize(), 0);
        const auto& prefixes = table.GetPartitionConfig().GetByKeyFilterPrefixes();
        UNIT_ASSERT_VALUES_EQUAL(prefixes.size(), WithPhysicalFilter ? 1 : 0);
        if (WithPhysicalFilter) {
            UNIT_ASSERT_VALUES_EQUAL(prefixes.Get(0).GetPrefixLength(), 1);
            UNIT_ASSERT_VALUES_EQUAL(prefixes.Get(0).GetFalsePositiveProbability(), 0.05);
        }
    }

    Y_UNIT_TEST(ReplicateBloomFromOldDescribe) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);
        TEnv env(flags);
        auto& runtime = env.GetRuntime();
        const auto proxy = runtime.AllocateEdgeActor();
        const auto creator = StartBloomCreator(env, proxy, TReplicationConfig::BOOTSTRAP_MODE_SCAN);
        const auto request = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTableRequest>(proxy);
        Ydb::Table::DescribeTableResult source;
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
            columns { name: "k1" type { optional_type { item { type_id: UINT64 } } } }
            columns { name: "k2" type { optional_type { item { type_id: UINT64 } } } }
            columns { name: "k3" type { optional_type { item { type_id: UINT64 } } } }
            primary_key: ["k1", "k2", "k3"]
            indexes { name: "by_key" index_columns: "k1" status: STATUS_READY local_bloom_filter_index {} }
            indexes { name: "idx_bloom_2" index_columns: ["k1", "k2"] status: STATUS_READY
                      local_bloom_filter_index { false_positive_probability: 0.05 } }
            indexes { name: "idx_bloom_3" index_columns: ["k1", "k2", "k3"] status: STATUS_READY
                      local_bloom_filter_index { false_positive_probability: 0.01 } }
            indexes { name: "idx_bloom_3_1" index_columns: ["k1", "k2", "k3"] status: STATUS_READY
                      local_bloom_filter_index { false_positive_probability: 0.02 } }
        )", &source));
        runtime.Send(IEventHandle::New(creator, proxy, NActors::NewEvent<TEvYdbProxy::TEvDescribeTableResponse>(
            NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), std::move(source), NYdb::NTable::TDescribeTableSettings()),
            0, request->Cookie));

        const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
        CheckDestinationBloomPrefix(env, 2, 0.05);
    }

    Y_UNIT_TEST(SwitchoverWithLegacyBloomOnDestination) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
        TEnv env(flags);
        auto source = MakeTableDescription(PlainTable("Source"));
        source->MutablePartitionConfig()->SetEnableFilterByKey(false);
        source->MutablePartitionConfig()->AddByKeyFilterPrefixes()->SetPrefixLength(1);
        env.CreateTable("/Root", *source);
        AddFeed(env, "/Root/Source", "ours");
        CreateLegacyBloomTable(env, *MakeTableDescription(PlainTable("Dst")), "idx_bloom_1", "key");
        const auto attached = RunBloomCreator(env, TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER, "ours");
        UNIT_ASSERT_VALUES_EQUAL_C(attached->Get()->Status, NKikimrScheme::StatusSuccess, attached->Get()->Error);
        const auto dst = env.GetDescription("/Root/Dst");
        const auto& table = dst.GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        UNIT_ASSERT(!table.GetPartitionConfig().HasEnableFilterByKey());
        UNIT_ASSERT_VALUES_EQUAL(table.GetPartitionConfig().ByKeyFilterPrefixesSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(table.TableIndexesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(table.GetTableIndexes(0).GetName(), "idx_bloom_1");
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
                env.GetRuntime().Register(CreateDstCreator({
                    .Parent = env.GetSender(),
                    .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
                    .Proxy = env.GetYdbProxy(),
                    .Database = "/Root",
                    .PathId = env.GetPathId("/Root"),
                    .ReplicationId = 1,
                    .TargetId = 1,
                    .Kind = TReplication::ETargetKind::Table,
                    .SrcPath = "/Root/Source",
                    .DstPath = dstPath,
                    .Mode = EReplicationMode::ReadOnly,
                    .Consistency = consistency,
                }));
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

                env.GetRuntime().Register(CreateDstCreator({
                    .Parent = env.GetSender(),
                    .SchemeShardId = env.GetSchemeshardId("/Root/Src"),
                    .Proxy = env.GetYdbProxy(),
                    .Database = "/Root",
                    .PathId = env.GetPathId("/Root"),
                    .ReplicationId = 1,
                    .TargetId = 1,
                    .Kind = TReplication::ETargetKind::Table,
                    .SrcPath = "/Root/Src",
                    .DstPath = "/Root/Dst",
                    .Mode = EReplicationMode::ReadOnly,
                    .Consistency = consistency,
                }));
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

    Y_UNIT_TEST_TWIN(CreateWaitingImportTable, WithBloomPrefix) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);
        TEnv env(flags);
        auto source = MakeTableDescription(TTestTableDescription{
            .Name = "Source",
            .KeyColumns = {"key"},
            .Columns = {{.Name = "key", .Type = "Uint32"}},
            .ReplicationConfig = Nothing(),
        });
        if (WithBloomPrefix) {
            source->MutablePartitionConfig()->SetEnableFilterByKey(false);
            source->MutablePartitionConfig()->AddByKeyFilterPrefixes()->SetPrefixLength(1);
        }
        env.CreateTable("/Root", *source);
        for (ui32 attempt = 0; attempt < 2; ++attempt) {
            env.GetRuntime().Register(CreateDstCreator({
                .Parent = env.GetSender(),
                .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
                .Proxy = env.GetYdbProxy(),
                .Database = "/Root",
                .PathId = env.GetPathId("/Root"),
                .ReplicationId = 1,
                .TargetId = 1,
                .Kind = TReplication::ETargetKind::Table,
                .SrcPath = "/Root/Source",
                .DstPath = "/Root/Dst",
                .Mode = EReplicationMode::ReadOnly,
                .Consistency = EConsistencyLevel::Global,
                .InitialScan = false,
                .DesiredState = TReplication::EState::Paused,
            }));
            auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
            UNIT_ASSERT(result->Get()->WaitingImport);
        }
        const auto desc = env.GetDescription("/Root/Dst");
        const auto& table = desc.GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.TableIndexesSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(table.GetPartitionConfig().ByKeyFilterPrefixesSize(), 0);
        const auto& config = table.GetReplicationConfig();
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
            env.GetRuntime().Register(CreateDstCreator({
                .Parent = env.GetSender(),
                .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
                .Proxy = env.GetYdbProxy(),
                .Database = "/Root",
                .PathId = env.GetPathId("/Root"),
                .ReplicationId = 1,
                .TargetId = 1,
                .Kind = TReplication::ETargetKind::Table,
                .SrcPath = "/Root/Source",
                .DstPath = "/Root/Dst",
                .Mode = EReplicationMode::ReadOnly,
                .Consistency = EConsistencyLevel::Row,
                .InitialScan = false,
            }));
            auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            UNIT_ASSERT(!result->Get()->IsSuccess());
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "expected IMPORTED");
        }
    }

    Y_UNIT_TEST_TWIN(SnapshotProvenance, IndexTable) {
        using TFeeds = TMaybe<TVector<TFeed>>;
        struct TCase {
            std::function<TFeeds(const TFeed&)> Feeds;
            const char* Expect; // nullptr: the attach succeeds
        };
        const TCase cases[] = {
            // Nothing recorded: a check that passes when it cannot see anything is no check.
            {[](const TFeed&) { return TFeeds(); }, "records no async replication provenance"},
            // Looked and found no feed: the snapshot predates replication.
            {[](const TFeed&) { return TFeeds(TVector<TFeed>{}); }, "was not covered by changefeed"},
            {[](const TFeed& ours) { return TFeeds(TVector<TFeed>{ours}); }, nullptr},
            {[](const TFeed& ours) {
                return TFeeds(TVector<TFeed>{{.Name = "stream-y", .CreateStep = ours.CreateStep, .CreateTxId = ours.CreateTxId}});
            }, "was not covered by changefeed"},
            // Same name, another instance: the feed was recreated after this snapshot was taken.
            {[](const TFeed& ours) {
                return TFeeds(TVector<TFeed>{{.Name = ours.Name, .CreateStep = ours.CreateStep, .CreateTxId = ours.CreateTxId + 1}});
            }, "was not covered by changefeed"},
            // Fan-out: membership, not equality, so other targets' feeds are inert.
            {[](const TFeed& ours) {
                return TFeeds(TVector<TFeed>{{.Name = "stream-y", .CreateStep = 1, .CreateTxId = 1}, ours});
            }, nullptr},
        };

        for (const auto& [feeds, expect] : cases) {
            NTestHelpers::TFeatureFlags flags;
            flags.FeatureFlags.SetEnableAsyncReplicationSnapshotProvenance(true);
            TEnv env(flags);
            const auto kind = IndexTable ? TReplication::ETargetKind::IndexTable : TReplication::ETargetKind::Table;
            const auto result = AttachStamped(env, kind, feeds);
            if (expect) {
                UNIT_ASSERT_C(!result->Get()->IsSuccess(), result->Get()->Error);
                UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, expect);
            } else {
                UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
            }
        }
    }

    Y_UNIT_TEST(SnapshotProvenanceRetriedOnProxyUpdate) {
        NTestHelpers::TFeatureFlags flags;
        flags.FeatureFlags.SetEnableAsyncReplicationSnapshotProvenance(true);
        TEnv env(flags);
        auto& runtime = env.GetRuntime();
        auto table = TTestTableDescription{
            .Name = "Source",
            .KeyColumns = {"key"},
            .Columns = {{.Name = "key", .Type = "Uint32"}},
            .ReplicationConfig = Nothing(),
        };
        env.CreateTable("/Root", *MakeTableDescription(table));
        const auto ours = AddFeed(env, "/Root/Source", "stream-x");
        table.Name = "Dst";
        env.CreateTable("/Root", *MakeTableDescription(table));
        StampProvenance(env, "/Root/Dst", TVector<TFeed>{ours});

        const auto oldProxy = runtime.AllocateEdgeActor();
        const auto creator = runtime.Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
            .Proxy = oldProxy,
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Source",
            .DstPath = "/Root/Dst",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = false,
            .DesiredState = TReplication::EState::Ready,
            .Switchover = false,
            .StreamName = "stream-x",
            .StreamPath = "/Root/Source/stream-x",
        }));
        const auto stale = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribePathRequest>(oldProxy);

        runtime.Send(IEventHandle::New(creator, env.GetSender(), NActors::NewEvent<TEvPrivate::TEvUpdateYdbProxy>(env.GetYdbProxy())));
        runtime.Send(IEventHandle::New(creator, oldProxy, NActors::NewEvent<TEvYdbProxy::TEvDescribePathResponse>(
            NYdb::TStatus(NYdb::EStatus::UNAUTHORIZED, {}), NYdb::NScheme::TSchemeEntry()), 0, stale->Cookie));

        const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
    }

    Y_UNIT_TEST(SnapshotProvenanceIgnoredWhenDisabled) {
        TEnv env;
        const auto result = AttachStamped(env, TReplication::ETargetKind::Table,
            [](const TFeed&) { return TMaybe<TVector<TFeed>>(TVector<TFeed>{}); });
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
    }

    Y_UNIT_TEST_TWIN(ReplicaOwnership, TableOwnership) {
        enum class EOwner { Fresh, Legacy, Current, Foreign };
        struct TCase { EOwner Owner; bool InitialScan; EConsistencyLevel Consistency = EConsistencyLevel::Row; };
        UNIT_ASSERT(!NKikimrConfig::TFeatureFlags().GetEnableAsyncReplicationTableOwnership());
        const TCase cases[] = {
            {EOwner::Fresh, true}, {EOwner::Fresh, false},
            {EOwner::Legacy, true}, {EOwner::Legacy, false},
            {EOwner::Current, true}, {EOwner::Current, false},
            {EOwner::Foreign, true}, {EOwner::Foreign, false},
            {EOwner::Fresh, true, EConsistencyLevel::Global}, {EOwner::Fresh, false, EConsistencyLevel::Global},
            {EOwner::Legacy, true, EConsistencyLevel::Global}, {EOwner::Legacy, false, EConsistencyLevel::Global},
        };
        for (const auto& test : cases) {
            TFeatureFlags flags;
            flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(TableOwnership);
            TEnv env(flags);
            const auto owner = env.GetPathId("/Root");
            const bool ownMarkRequired = test.InitialScan && test.Consistency == EConsistencyLevel::Global;
            auto table = MakeTableDescription({.Name = "Source", .KeyColumns = {"key"},
                .Columns = {{.Name = "key", .Type = "Uint32"}}, .ReplicationConfig = Nothing()});
            env.CreateTable("/Root", *table);
            if (test.Owner != EOwner::Fresh) {
                table->SetName("Dst");
                FillReplicationConfig(*table->MutableReplicationConfig(), EReplicationMode::ReadOnly, test.Consistency);
                if (test.Owner != EOwner::Legacy) {
                    owner.ToProto(table->MutableReplicationConfig()->MutableOwnerPathId());
                }
                env.CreateTable("/Root", *table);
            }
            // A non-initial-scan replication starts paused and waits for import into a placeholder.
            env.GetRuntime().Register(CreateDstCreator({
                .Parent = env.GetSender(),
                .SchemeShardId = owner.OwnerId,
                .Proxy = env.GetYdbProxy(),
                .Database = "/Root",
                .PathId = test.Owner == EOwner::Foreign ? env.GetPathId("/Root/Source") : owner,
                .ReplicationId = 1,
                .TargetId = 1,
                .Kind = TReplication::ETargetKind::Table,
                .SrcPath = "/Root/Source",
                .DstPath = "/Root/Dst",
                .Mode = EReplicationMode::ReadOnly,
                .Consistency = test.Consistency,
                .InitialScan = test.InitialScan,
                .DesiredState = TReplication::EState::Paused,
            }));
            const auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            if (test.Owner == EOwner::Foreign || (test.Owner == EOwner::Legacy && ownMarkRequired)) {
                UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusPreconditionFailed, result->Get()->Error);
                UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "owned by another replication");
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusSuccess, result->Get()->Error);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->DstPathId, env.GetPathId("/Root/Dst"));
            }
            const auto config = env.GetDescription("/Root/Dst").GetPathDescription().GetTable().GetReplicationConfig();
            const bool owned = test.Owner == EOwner::Fresh ? TableOwnership || ownMarkRequired : test.Owner != EOwner::Legacy;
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

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Source",
            .DstPath = "/Root/Dst",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Global,
            .InitialScan = false,
        }));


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
            NActors::NewEvent<TEvYdbProxy::TEvCreateTableRequest>(path, builder.Build(), TCreateTableSettings()));
        UNIT_ASSERT_C(created->Get()->Result.IsSuccess(), created->Get()->Result.GetIssues().ToString());
    }

    TActorId StartVectorIndexAttachment(TEnv<>& env) {
        return env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Source",
            .DstPath = "/Root/Dst",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Global,
            .InitialScan = false /* initialScan */,
        }));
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
            NActors::NewEvent<TEvYdbProxy::TEvAlterTableRequest>("/Root/Dst", NYdb::NTable::TAlterTableSettings()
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
            return env.GetRuntime().Register(CreateDstCreator({
                .Parent = env.GetSender(),
                .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
                .Proxy = env.GetYdbProxy(),
                .Database = "/Root",
                .PathId = env.GetPathId("/Root"),
                .ReplicationId = 1,
                .TargetId = 1,
                .Kind = TReplication::ETargetKind::Table,
                .SrcPath = "/Root/Source",
                .DstPath = "/Root/Dst",
                .Mode = EReplicationMode::ReadOnly,
                .Consistency = EConsistencyLevel::Global,
                .InitialScan = false,
            }));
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

    Y_UNIT_TEST(CdcTopicSetupCopiesPartitionLimitsAndMetricsLevel) {
        NKikimrSchemeOp::TCreateCdcStream definition;
        NKikimrPQ::TPQTabletConfig source;
        constexpr ui64 storageLimitBytes = 8 * 1024 * 1024;
        auto& limits = *source.MutablePartitionConfig();
        limits.SetStorageLimitBytes(storageLimitBytes);
        limits.SetWriteSpeedInBytesPerSecond(2 * 1024 * 1024);
        limits.SetBurstSize(4 * 1024 * 1024);
        limits.SetWriteSpeedInMessagesPerSecond(1000);
        limits.SetBurstSizeInMessages(2000);
        source.SetMetricsLevel(0);

        NKikimrPQ::TPQTabletConfig saved;
        TCdcCreation creation(definition, saved);
        TString error;
        UNIT_ASSERT_C(creation.SetTopicSetup(source, error), error);
        UNIT_ASSERT(saved.HasMetricsLevel());
        UNIT_ASSERT_VALUES_EQUAL(saved.GetMetricsLevel(), 0);

        NKikimrScheme::TEvDescribeSchemeResult record;
        record.SetPath("/Root/Table/Feed/streamImpl");

        NKikimrSchemeOp::TModifyScheme setup;
        creation.FillTopicSetup(setup, record);
        const auto& config = setup.GetAlterPersQueueGroup().GetPQTabletConfig();
        const auto& applied = config.GetPartitionConfig();
        UNIT_ASSERT_VALUES_EQUAL(applied.GetStorageLimitBytes(), storageLimitBytes);
        UNIT_ASSERT_VALUES_EQUAL(applied.GetWriteSpeedInBytesPerSecond(), limits.GetWriteSpeedInBytesPerSecond());
        UNIT_ASSERT_VALUES_EQUAL(applied.GetBurstSize(), limits.GetBurstSize());
        UNIT_ASSERT_VALUES_EQUAL(applied.GetWriteSpeedInMessagesPerSecond(), limits.GetWriteSpeedInMessagesPerSecond());
        UNIT_ASSERT_VALUES_EQUAL(applied.GetBurstSizeInMessages(), limits.GetBurstSizeInMessages());
        UNIT_ASSERT(config.HasMetricsLevel());
        UNIT_ASSERT_VALUES_EQUAL(config.GetMetricsLevel(), 0);

        source.ClearMetricsLevel();
        UNIT_ASSERT_C(creation.SetTopicSetup(source, error), error);
        UNIT_ASSERT(!saved.HasMetricsLevel());
        record.MutablePathDescription()->MutablePersQueueGroup()->MutablePQTabletConfig()->SetMetricsLevel(1);
        creation.FillTopicSetup(setup, record);
        UNIT_ASSERT(!setup.GetAlterPersQueueGroup().GetPQTabletConfig().HasMetricsLevel());
    }

    Y_UNIT_TEST(RecoverCdcAttachmentAfterConsumerAlter) {
        NKikimrSchemeOp::TCreateCdcStream definition;
        NKikimrPQ::TPQTabletConfig source;
        TCdcCreation creation(definition, source);
        creation.InitialCreateTxId = 42;
        creation.Settings.TablePathId = TPathId(1, 1);
        creation.Settings.StreamPathId = TPathId(1, 2);
        creation.Settings.TopicPathId = TPathId(1, 3);
        creation.Settings.Consumer = "source-consumer";
        creation.Definition.SetTopicPartitions(1);
        creation.Definition.SetRetentionPeriodSeconds(3600);
        constexpr ui64 storageLimitBytes = 8 * 1024 * 1024;
        creation.Topic.MutablePartitionConfig()->SetStorageLimitBytes(storageLimitBytes);

        NKikimrScheme::TEvDescribeSchemeResult record;
        record.SetPath("/Root/Table/Feed/streamImpl");
        auto& desc = *record.MutablePathDescription();
        auto& self = *desc.MutableSelf();
        self.SetSchemeshardId(creation.Settings.StreamPathId.OwnerId);
        self.SetParentPathId(creation.Settings.StreamPathId.LocalPathId);
        self.SetPathId(3);
        self.SetCreateTxId(creation.InitialCreateTxId);
        self.SetOwner("owner");
        self.MutableVersion()->SetPQVersion(3);

        auto& topic = *desc.MutablePersQueueGroup();
        topic.SetTotalGroupCount(1);
        topic.AddPartitions()->SetStatus(NKikimrPQ::Active);
        auto& config = *topic.MutablePQTabletConfig();
        config.MutablePartitionConfig()->SetLifetimeSeconds(creation.Definition.GetRetentionPeriodSeconds());
        config.MutablePartitionConfig()->SetStorageLimitBytes(storageLimitBytes);
        config.SetReplicationSourceConsumer(creation.Settings.Consumer);
        config.AddConsumers()->SetName("new-reader");

        TString error;
        UNIT_ASSERT_C(creation.CheckTopic(record, self.GetSchemeshardId(), self.GetOwner(), error), error);
        UNIT_ASSERT(!creation.NeedsTopicSetup);

        auto missingStorageLimit = record;
        missingStorageLimit.MutablePathDescription()->MutablePersQueueGroup()->MutablePQTabletConfig()
            ->MutablePartitionConfig()->ClearStorageLimitBytes();
        UNIT_ASSERT(!creation.CheckTopic(missingStorageLimit, self.GetSchemeshardId(), self.GetOwner(), error));
        UNIT_ASSERT_STRING_CONTAINS(error, "storage limit");

        auto foreignConsumer = record;
        foreignConsumer.MutablePathDescription()->MutablePersQueueGroup()->MutablePQTabletConfig()
            ->SetReplicationSourceConsumer("another-replication");
        UNIT_ASSERT(!creation.CheckTopic(foreignConsumer, self.GetSchemeshardId(), self.GetOwner(), error));
        UNIT_ASSERT_STRING_CONTAINS(error, "registration changed");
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
        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Source",
            .DstPath = "/Root/Dst",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = false,
        }));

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

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Source",
            .DstPath = "/Root/Dst",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = false,
        }));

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

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Source",
            .DstPath = "/Root/Dst",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = false,
        }));
        UNIT_ASSERT(env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender())->Get()->IsSuccess());

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = 2,
            .Kind = TReplication::ETargetKind::IndexTable,
            .SrcPath = "/Root/Source/by_value/indexImplTable",
            .DstPath = "/Root/Dst/by_value/indexImplTable",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = false,
        }));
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
                env.GetRuntime().Register(CreateDstCreator({
                    .Parent = env.GetSender(),
                    .SchemeShardId = pathId.OwnerId,
                    .Proxy = env.GetYdbProxy(),
                    .Database = "/Root",
                    .PathId = databasePathId,
                    .ReplicationId = 1,
                    .TargetId = 2,
                    .Kind = TReplication::ETargetKind::IndexTable,
                    .SrcPath = "/Root/Source/by_value/indexImplTable",
                    .DstPath = "/Root/Dst/by_value/indexImplTable",
                    .Mode = EReplicationMode::ReadOnly,
                    .Consistency = EConsistencyLevel::Row,
                    .InitialScan = false,
                }));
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

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Source",
            .DstPath = "/Root/Dst",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = false,
        }));
        UNIT_ASSERT(env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender())->Get()->IsSuccess());

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Source"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = 2,
            .Kind = TReplication::ETargetKind::IndexTable,
            .SrcPath = "/Root/Source/by_value/indexImplTable",
            .DstPath = "/Root/Dst/by_value/indexImplTable",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = false,
        }));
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
            NActors::NewEvent<TEvYdbProxy::TEvDropTableRequest>("/Root/Dst", NYdb::NTable::TDropTableSettings()));
        UNIT_ASSERT_C(drop->Get()->Result.IsSuccess(), drop->Get()->Result.GetIssues().ToString());

        const auto alterDropped = [&] {
            const auto allocated = env.Send<TEvTxUserProxy::TEvAllocateTxIdResult>(
                MakeTxProxyID(),
                NActors::NewEvent<TEvTxUserProxy::TEvAllocateTxId>());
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
            // A new generation may still be initializing. The pipe waits for
            // tablet activation before delivering the ALTER.
            runtime.SendToPipe(
                pathId.OwnerId,
                env.GetSender(),
                request.Release(),
                0,
                GetPipeConfigWithRetries());
            const auto result = runtime.GrabEdgeEvent<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(
                env.GetSender());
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
            runtime.Send(IEventHandle::New(
                MakeStateStorageProxyID(),
                lookupEdge,
                NActors::NewEvent<TEvStateStorage::TEvLookup>(pathId.OwnerId, 0)));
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

    Y_UNIT_TEST(ColumnFamilies) {
        TEnv env;
        auto source = MakeTableDescription({
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
            .ReplicationConfig = Nothing(),
        });
        source->MutableColumns(1)->SetFamilyName("archive");
        auto* family = source->MutablePartitionConfig()->AddColumnFamilies();
        family->SetName("archive");
        family->SetColumnCodec(NKikimrSchemeOp::ColumnCodecLZ4);
        env.CreateTable("/Root", *source);

        for (ui32 attempt = 0; attempt < 2; ++attempt) {
            env.GetRuntime().Register(CreateDstCreator({
                .Parent = env.GetSender(),
                .SchemeShardId = env.GetSchemeshardId("/Root/Table"),
                .Proxy = env.GetYdbProxy(),
                .Database = "/Root",
                .PathId = env.GetPathId("/Root"),
                .ReplicationId = 1 /* rid */,
                .TargetId = 1 /* tid */,
                .Kind = TReplication::ETargetKind::Table,
                .SrcPath = "/Root/Table",
                .DstPath = "/Root/Replicated",
            }));
            const auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusSuccess, result->Get()->Error);
        }

        const auto description = env.GetDescription("/Root/Replicated");
        const auto& table = description.GetPathDescription().GetTable();
        ui32 archiveId = 0;
        for (const auto& item : table.GetPartitionConfig().GetColumnFamilies()) {
            if (item.GetName() == "archive") {
                archiveId = item.GetId();
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(item.GetColumnCodec()),
                    static_cast<ui32>(NKikimrSchemeOp::ColumnCodecLZ4));
            }
        }
        UNIT_ASSERT(archiveId);
        for (const auto& column : table.GetColumns()) {
            if (column.GetName() == "value") {
                UNIT_ASSERT_VALUES_EQUAL(column.GetFamily(), archiveId);
            }
        }
    }

    Y_UNIT_TEST(UnnamedNonDefaultDestinationFamily) {
        TEnv env;
        const auto table = TTestTableDescription{
            .Name = "Src",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
            .ReplicationConfig = Nothing(),
        };
        env.CreateTable("/Root", *MakeTableDescription(table));

        auto destination = table;
        destination.Name = "Dst";
        destination.ReplicationConfig = TTestTableDescription::TReplicationConfig::Default();
        auto description = MakeTableDescription(destination);
        description->MutableColumns(1)->SetFamily(1);
        description->MutablePartitionConfig()->AddColumnFamilies()->SetId(1);
        env.CreateTable("/Root", *description);

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Src"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Src",
            .DstPath = "/Root/Dst",
        }));
        const auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusSchemeError);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Unnamed non-default destination column family: id: 1");
    }

    Y_UNIT_TEST(ImplicitDefaultFamilyFromProfile) {
        TEnv env;

        NKikimrConfig::TTableProfilesConfig profiles;
        auto* policy = profiles.AddStoragePolicies();
        policy->SetName("default");
        auto* family = policy->AddColumnFamilies();
        family->MutableStorageConfig()->MutableSysLog()->SetPreferredPoolKind("test");
        family->MutableStorageConfig()->MutableLog()->SetPreferredPoolKind("test");
        family->MutableStorageConfig()->MutableData()->SetPreferredPoolKind("test");
        auto* profile = profiles.AddTableProfiles();
        profile->SetName("default");
        profile->SetStoragePolicy("default");
        env.ConfigureTableProfiles(profiles);

        env.CreateTable("/Root", *MakeTableDescription({
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {{.Name = "key", .Type = "Uint32"}},
            .ReplicationConfig = Nothing(),
        }));

        for (ui32 attempt = 0; attempt < 2; ++attempt) {
            env.GetRuntime().Register(CreateDstCreator({
                .Parent = env.GetSender(),
                .SchemeShardId = env.GetSchemeshardId("/Root/Table"),
                .Proxy = env.GetYdbProxy(),
                .Database = "/Root",
                .PathId = env.GetPathId("/Root"),
                .ReplicationId = 1 /* rid */,
                .TargetId = 1 /* tid */,
                .Kind = TReplication::ETargetKind::Table,
                .SrcPath = "/Root/Table",
                .DstPath = "/Root/Replicated",
            }));
            const auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusSuccess, result->Get()->Error);
        }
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
        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Table"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Table",
            .DstPath = replicatedPath,
        }));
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
            env.GetRuntime().Register(CreateDstCreator({
                .Parent = env.GetSender(),
                .SchemeShardId = env.GetSchemeshardId("/Root/Table"),
                .Proxy = env.GetYdbProxy(),
                .Database = "/Root",
                .PathId = env.GetPathId("/Root"),
                .ReplicationId = 1 /* rid */,
                .TargetId = 2 /* tid */,
                .Kind = TReplication::ETargetKind::IndexTable,
                .SrcPath = "/Root/Table/" + indexName + "/indexImplTable",
                .DstPath = replicatedPath + "/" + indexName + "/indexImplTable",
            }));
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

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Table"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Table",
            .DstPath = "/Root/Replicated",
        }));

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

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Table"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Table",
            .DstPath = "/Root/Replicated",
        }));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrScheme::StatusSuccess);

        auto originalDesc = env.GetDescription("/Root/Table");
        const auto& originalTable = originalDesc.GetPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(originalTable.TablePartitionsSize(), 2);

        auto replicatedDesc = env.GetDescription("/Root/Replicated");
        const auto& replicatedTable = replicatedDesc.GetPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(originalTable.TablePartitionsSize(), replicatedTable.TablePartitionsSize());
    }

    void StampOwner(TEnv<>& env, const TString& path, const TPathId& owner) {
        const auto schemeShardId = env.GetSchemeshardId(path);
        static std::atomic<ui64> nextTxId{300500};
        const ui64 txId = nextTxId++;
        auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShardId);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        tx.SetInternal(true);
        env.GetPathId(path).ToProto(tx.MutableAlterTable()->MutablePathId());
        auto& config = *tx.MutableAlterTable()->MutableReplicationConfig();
        FillReplicationConfig(config, EReplicationMode::ReadOnly, EConsistencyLevel::Row);
        owner.ToProto(config.MutableOwnerPathId());
        auto result = env.Send<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(schemeShardId, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted, result->Get()->Record.GetReason());
        env.Send<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(schemeShardId,
            new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(txId));
    }

    TEvPrivate::TEvCreateDstResult::TPtr CreateStrict(TEnv<>& env, TReplication::ETargetKind kind,
            const TString& src, const TString& dst, std::optional<THashSet<TString>> indexTargets = std::nullopt)
    {
        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = kind == TReplication::ETargetKind::Table ? 1u : 2u,
            .Kind = kind,
            .SrcPath = src,
            .DstPath = dst,
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Row,
            .InitialScan = true,
            .DesiredState = TReplication::EState::Ready,
            .Switchover = false,
            .StreamName = {},
            .StreamPath = {},
            .StrictOwnership = true,
            .IndexTargets = std::move(indexTargets),
        }));
        return env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
    }

    void CreateIndexedPair(TEnv<>& env, bool dst) {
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
        if (dst) {
            table.Name = "Dst";
            env.CreateTableWithIndex("/Root", *MakeTableDescription(table),
                "by_value", TVector<TString>{"value"}, NKikimrSchemeOp::EIndexTypeGlobal);
        }
    }

    Y_UNIT_TEST(StrictOwnershipRefusesForeignIndexTable) {
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        TEnv env(flags);
        CreateIndexedPair(env, true);

        const auto ev = CreateStrict(env, TReplication::ETargetKind::IndexTable,
            "/Root/Source/by_value/indexImplTable", "/Root/Dst/by_value/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusPreconditionFailed, ev->Get()->Error);
        UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, "not owned by this replication");
    }

    Y_UNIT_TEST(StrictOwnershipAcceptsOwnIndexTable) {
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        TEnv env(flags);
        CreateIndexedPair(env, true);

        auto ev = CreateStrict(env, TReplication::ETargetKind::Table, "/Root/Source", "/Root/Replicated");
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusSuccess, ev->Get()->Error);
        ev = CreateStrict(env, TReplication::ETargetKind::IndexTable,
            "/Root/Source/by_value/indexImplTable", "/Root/Replicated/by_value/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusSuccess, ev->Get()->Error);

        // An unmarked impl table (as an index build leaves it) is ours through its table.
        StampOwner(env, "/Root/Dst", env.GetPathId("/Root"));
        ev = CreateStrict(env, TReplication::ETargetKind::IndexTable,
            "/Root/Source/by_value/indexImplTable", "/Root/Dst/by_value/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusSuccess, ev->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->DstPathId, env.GetPathId("/Root/Dst/by_value/indexImplTable"));
    }

    Y_UNIT_TEST(GlobalInitialScanRefusesUnmarkedIndexTable) {
        // given
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        TEnv env(flags);
        CreateIndexedPair(env, true);

        // when
        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1,
            .TargetId = 2,
            .Kind = TReplication::ETargetKind::IndexTable,
            .SrcPath = "/Root/Source/by_value/indexImplTable",
            .DstPath = "/Root/Dst/by_value/indexImplTable",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Global,
            .InitialScan = true,
            .DesiredState = TReplication::EState::Ready,
        }));
        const auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());

        // then
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusPreconditionFailed, ev->Get()->Error);
        UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, "not owned by this replication");
        UNIT_ASSERT(!ev->Get()->DstPathId);
    }

    TActorId RegisterGlobalScanCreator(TEnv<>& env, const TActorId& parent, const TActorId& proxy, const TString& replication) {
        return env.GetRuntime().Register(CreateDstCreator({
            .Parent = parent,
            .SchemeShardId = env.GetSchemeshardId("/Root"),
            .Proxy = proxy,
            .Database = "/Root",
            .PathId = env.GetPathId(replication),
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Source",
            .DstPath = "/Root/Dst",
            .Mode = EReplicationMode::ReadOnly,
            .Consistency = EConsistencyLevel::Global,
            .InitialScan = true,
            .DesiredState = TReplication::EState::Ready,
        }));
    }

    void CreateSourceAndReplicationPaths(TEnv<>& env) {
        env.CreateTable("/Root", *MakeTableDescription({.Name = "Source", .KeyColumns = {"key"},
            .Columns = {{.Name = "key", .Type = "Uint32"}}, .ReplicationConfig = Nothing()}));
        for (const auto* name : {"First", "Second"}) {
            UNIT_ASSERT_VALUES_EQUAL(env.MkDir("/Root", name), NMsgBusProxy::MSTATUS_OK);
        }
    }

    Y_UNIT_TEST(ShouldRejectTableOfNewerReplicationWhenGlobalScanWasDelayed) {
        // given
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(false);
        TEnv env(flags);
        auto& runtime = env.GetRuntime();
        CreateSourceAndReplicationPaths(env);
        const auto firstParent = runtime.AllocateEdgeActor();
        const auto delayedProxy = runtime.AllocateEdgeActor();
        const auto first = RegisterGlobalScanCreator(env, firstParent, delayedProxy, "/Root/First");
        auto delayed = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTableRequest>(delayedProxy);
        RegisterGlobalScanCreator(env, env.GetSender(), env.GetYdbProxy(), "/Root/Second");
        const auto second = runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_C(second->Get()->IsSuccess(), second->Get()->Error);

        // when
        runtime.Send(env.GetYdbProxy(), first, delayed->Release().Release());

        // then
        const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(firstParent);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrScheme::StatusPreconditionFailed, result->Get()->Error);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "owned by another replication");
        UNIT_ASSERT(!result->Get()->DstPathId);
        const auto config = env.GetDescription("/Root/Dst").GetPathDescription().GetTable().GetReplicationConfig();
        UNIT_ASSERT_VALUES_EQUAL(TPathId::FromProto(config.GetOwnerPathId()), env.GetPathId("/Root/Second"));
    }

    Y_UNIT_TEST(ShouldAcceptOwnTableWhenGlobalScanCreateIsRepeated) {
        // given
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(false);
        TEnv env(flags);
        auto& runtime = env.GetRuntime();
        CreateSourceAndReplicationPaths(env);
        RegisterGlobalScanCreator(env, env.GetSender(), env.GetYdbProxy(), "/Root/First");
        const auto created = runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_C(created->Get()->IsSuccess(), created->Get()->Error);

        // when
        RegisterGlobalScanCreator(env, env.GetSender(), env.GetYdbProxy(), "/Root/First");

        // then
        const auto repeated = runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_C(repeated->Get()->IsSuccess(), repeated->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(repeated->Get()->DstPathId, created->Get()->DstPathId);
    }

    // An index that appeared after the round's describe has no target: a READY copy would stay empty.
    Y_UNIT_TEST(StrictOwnershipRefusesIndexWithoutTarget) {
        TFeatureFlags flags;
        flags.SetEnableChangefeedsOnIndexTables(true);
        TEnv env(flags);
        CreateIndexedPair(env, false);

        auto ev = CreateStrict(env, TReplication::ETargetKind::Table, "/Root/Source", "/Root/Replicated",
            THashSet<TString>{});
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusNotAvailable, ev->Get()->Error);
        UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, "by_value");
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Replicated").GetSchemeStatus(), NKikimrScheme::StatusPathDoesNotExist);

        ev = CreateStrict(env, TReplication::ETargetKind::Table, "/Root/Source", "/Root/Replicated",
            THashSet<TString>{"by_value"});
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusSuccess, ev->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Replicated").GetPathDescription().GetTable().TableIndexesSize(), 1);
    }

    // A K-means index recreated under its name with a prefix needs a prefix table the round has no target for.
    Y_UNIT_TEST(StrictOwnershipRefusesImplTableWithoutTarget) {
        using namespace NYdb::NTable;
        using namespace NTableIndex::NKMeans;
        TEnv env;
        auto builder = TTableBuilder()
            .AddNullableColumn("key", NYdb::EPrimitiveType::Uint64)
            .AddNullableColumn("user", NYdb::EPrimitiveType::Uint64)
            .AddNullableColumn("embedding", NYdb::EPrimitiveType::String)
            .SetPrimaryKeyColumn("key")
            .AddVectorKMeansTreeIndex("idx", {"user", "embedding"}, {TVectorIndexSettings{
                TVectorIndexSettings::EMetric::CosineDistance,
                TVectorIndexSettings::EVectorType::Float,
                2,
            }, 2, 1});
        auto created = env.Send<TEvYdbProxy::TEvCreateTableResponse>(env.GetYdbProxy(),
            NActors::NewEvent<TEvYdbProxy::TEvCreateTableRequest>("/Root/Source", builder.Build(), TCreateTableSettings()));
        UNIT_ASSERT_C(created->Get()->Result.IsSuccess(), created->Get()->Result.GetIssues().ToString());

        const TString level = TStringBuilder() << "idx/" << LevelTable;
        const TString posting = TStringBuilder() << "idx/" << PostingTable;
        const TString prefix = TStringBuilder() << "idx/" << PrefixTable;
        auto ev = CreateStrict(env, TReplication::ETargetKind::Table, "/Root/Source", "/Root/Replicated",
            THashSet<TString>{level, posting});
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusNotAvailable, ev->Get()->Error);
        UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, prefix);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Replicated").GetSchemeStatus(), NKikimrScheme::StatusPathDoesNotExist);

        ev = CreateStrict(env, TReplication::ETargetKind::Table, "/Root/Source", "/Root/Replicated",
            THashSet<TString>{level, posting, prefix});
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusSuccess, ev->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/Replicated").GetPathDescription().GetTable().TableIndexesSize(), 1);
    }

    Y_UNIT_TEST(StrictOwnershipErrorReportsOwnDestination) {
        TEnv env;
        auto table = TTestTableDescription{
            .Name = "Dst",
            .KeyColumns = {"key"},
            .Columns = {{.Name = "key", .Type = "Uint32"}},
            .ReplicationConfig = Nothing(),
        };
        env.CreateTable("/Root", *MakeTableDescription(table));
        table.Name = "Foreign";
        env.CreateTable("/Root", *MakeTableDescription(table));

        // The source is gone: the creator fails before it looks at the destination.
        auto ev = CreateStrict(env, TReplication::ETargetKind::Table, "/Root/Missing", "/Root/Foreign");
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusSchemeError, ev->Get()->Error);
        UNIT_ASSERT(!ev->Get()->DstPathId);

        StampOwner(env, "/Root/Dst", env.GetPathId("/Root"));
        ev = CreateStrict(env, TReplication::ETargetKind::Table, "/Root/Missing", "/Root/Dst");
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrScheme::StatusSchemeError, ev->Get()->Error);
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->DstPathId, env.GetPathId("/Root/Dst"));
    }

    Y_UNIT_TEST(NonExistentSrc) {
        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Table",
            .DstPath = "/Root/Replicated",
        }));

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

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Src",
            .DstPath = "/Root/Dst",
        }));

        auto ev = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, status);
        if (error) {
            UNIT_ASSERT_STRING_CONTAINS(ev->Get()->Error, error);
        }
    }

    template <typename T>
    void ExistingDstFamily(const TString& error, T&& modify,
            NKikimrSchemeOp::EColumnCodec codec = NKikimrSchemeOp::ColumnCodecLZ4,
            TMaybe<i32> compressionLevel = Nothing())
    {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableRowTableZstdCompression(codec == NKikimrSchemeOp::ColumnCodecZSTD);
        TEnv env(flags);
        auto source = MakeTableDescription({
            .Name = "Src",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
            },
            .ReplicationConfig = Nothing(),
        });
        source->MutableColumns(1)->SetFamilyName("archive");
        auto* family = source->MutablePartitionConfig()->AddColumnFamilies();
        family->SetName("archive");
        family->SetColumnCodec(codec);
        if (compressionLevel) {
            family->SetColumnCodecLevel(*compressionLevel);
        }
        auto* data = family->MutableStorageConfig()->MutableData();
        data->SetPreferredPoolKind("test");
        data->SetAllowOtherKinds(false);
        env.CreateTable("/Root", *source);

        auto destination = *source;
        destination.SetName("Dst");
        TTestTableDescription::TReplicationConfig::Default().SerializeTo(*destination.MutableReplicationConfig());
        modify(destination);
        env.CreateTable("/Root", destination);

        env.GetRuntime().Register(CreateDstCreator({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root/Src"),
            .Proxy = env.GetYdbProxy(),
            .Database = "/Root",
            .PathId = env.GetPathId("/Root"),
            .ReplicationId = 1 /* rid */,
            .TargetId = 1 /* tid */,
            .Kind = TReplication::ETargetKind::Table,
            .SrcPath = "/Root/Src",
            .DstPath = "/Root/Dst",
        }));
        const auto result = env.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status,
            error ? NKikimrScheme::StatusSchemeError : NKikimrScheme::StatusSuccess, result->Get()->Error);
        if (error) {
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, error);
        }
    }

    Y_UNIT_TEST(ZstdColumnFamilyCompressionLevelMismatch) {
        for (const i32 level : {0, 7, ZSTD_maxCLevel()}) {
            ExistingDstFamily("Column family compression level mismatch", [](auto& destination) {
                destination.MutablePartitionConfig()->MutableColumnFamilies(0)->ClearColumnCodecLevel();
            }, NKikimrSchemeOp::ColumnCodecZSTD, level);
        }
    }

    Y_UNIT_TEST(ZstdColumnFamilyDefaultCompressionLevel) {
        for (const bool explicitSourceLevel : {false, true}) {
            ExistingDstFamily({}, [explicitSourceLevel](auto& destination) {
                auto* family = destination.MutablePartitionConfig()->MutableColumnFamilies(0);
                if (explicitSourceLevel) {
                    family->ClearColumnCodecLevel();
                } else {
                    family->SetColumnCodecLevel(1);
                }
            }, NKikimrSchemeOp::ColumnCodecZSTD,
                explicitSourceLevel ? TMaybe<i32>(1) : Nothing());
        }
    }

    Y_UNIT_TEST(ZstdColumnFamilyCompressionLevelMatches) {
        for (const i32 level : {0, 7, ZSTD_maxCLevel()}) {
            ExistingDstFamily({}, [](auto&) {}, NKikimrSchemeOp::ColumnCodecZSTD, level);
        }
    }

    Y_UNIT_TEST(ColumnFamilyCodecMismatch) {
        ExistingDstFamily("Column family codec mismatch", [](auto& destination) {
            destination.MutablePartitionConfig()->MutableColumnFamilies(0)->SetColumnCodec(NKikimrSchemeOp::ColumnCodecPlain);
        });
    }

    Y_UNIT_TEST(ColumnFamilyCacheModeMismatch) {
        ExistingDstFamily("Column family cache mode mismatch", [](auto& destination) {
            destination.MutablePartitionConfig()->MutableColumnFamilies(0)->SetColumnCacheMode(
                NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        });
    }

    Y_UNIT_TEST(ColumnFamilyMediaMismatch) {
        ExistingDstFamily("Column family media mismatch", [](auto& destination) {
            destination.MutablePartitionConfig()->MutableColumnFamilies(0)
                ->MutableStorageConfig()->MutableData()->SetAllowOtherKinds(true);
        });
    }

    Y_UNIT_TEST(ColumnFamilyAssignmentMismatch) {
        ExistingDstFamily("Column family mismatch", [](auto& destination) {
            destination.MutableColumns(1)->ClearFamilyName();
        });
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

    struct TTopicPreparation {
        explicit TTopicPreparation(bool federated)
            : Federated(federated)
        {
            Runtime.Initialize(TAppPrepare().Unwrap());
            Runtime.GetAppData().PQConfig.SetTopicsAreFirstClassCitizen(!Federated);
            Runtime.GetAppData().FeatureFlags.SetEnableRelativePaths(true);

            Parent = Runtime.AllocateEdgeActor();
            SchemeCache = Runtime.AllocateEdgeActor();
            Proxy = Runtime.AllocateEdgeActor();
            Tracker = Runtime.AllocateEdgeActor();
            Allocator = Runtime.AllocateEdgeActor();
            PipeCache = Runtime.AllocateEdgeActor();
            Runtime.RegisterService(MakeSchemeCacheID(), SchemeCache);
            Runtime.RegisterService(NPQ::NClusterTracker::MakeClusterTrackerID(), Tracker);
            Runtime.RegisterService(MakeTxProxyID(), Allocator);
        }

        void StartTopic(bool leadingSlash) {
            NKikimrReplication::TConnectionParams connection;
            connection.SetEndpoint("source:2135");
            connection.SetDatabase("/Root/src");
            Creator = Runtime.Register(CreateDstTopicCreator({
                .Parent = Parent,
                .SchemeShardId = Domain.OwnerId,
                .Proxy = Proxy,
                .Database = "/Root/dst",
                .PathId = Domain,
                .ReplicationId = 1,
                .TargetId = 1,
                .SrcPath = "/Root/src/topic",
                .DstPath = leadingSlash ? "/Root/dst/nested/topic" : "Root/dst/nested/topic",
            }, TTopicMirrorSettings(connection, "/Root/src/topic", "mirror-consumer")));

            auto navigate = Runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(SchemeCache);
            auto request = std::move(navigate->Get()->Request);
            auto& entry = request->ResultSet.front();
            entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
            entry.DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(Domain, Domain);
            Runtime.Send(Creator, SchemeCache, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(std::move(request)));
        }

        void StartCdc(Ydb::Table::ChangefeedDescription::State currentState) {
            Ydb::Table::DescribeTableResult table;
            auto& stream = *table.add_changefeeds();
            stream.set_name("feed");
            stream.set_state(Ydb::Table::ChangefeedDescription::STATE_ENABLED);
            stream.set_format(Ydb::Table::ChangefeedFormat::FORMAT_JSON);
            stream.set_mode(Ydb::Table::ChangefeedMode::MODE_UPDATES);
            Creator = Runtime.Register(CreateDstCdcCreator(Parent, Domain.OwnerId, Proxy, "/Root/dst",
                Domain, 1, 1, "/Root/src/table/feed", Domain, stream, "mirror-consumer"));

            stream.set_state(currentState);
            auto describe = Runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTableRequest>(Proxy);
            Runtime.Send(IEventHandle::New(Creator, Proxy, NActors::NewEvent<TEvYdbProxy::TEvDescribeTableResponse>(
                NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), std::move(table), NYdb::NTable::TDescribeTableSettings()),
                0, describe->Cookie));
        }

        void ReplyTopic() {
            auto describe = Runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTopicRequest>(Proxy);
            Ydb::Topic::DescribeTopicResult topic;
            (*topic.mutable_attributes())["_federation_account"] = "account";
            topic.mutable_partitioning_settings()->mutable_auto_partitioning_settings()
                ->set_strategy(Ydb::Topic::AUTO_PARTITIONING_STRATEGY_DISABLED);
            topic.mutable_partitioning_settings()->set_min_active_partitions(2);
            for (ui32 id = 0; id < 2; ++id) {
                auto* partition = topic.add_partitions();
                partition->set_partition_id(id);
                partition->set_active(true);
            }
            topic.mutable_retention_period()->set_seconds(3600);
            topic.set_partition_write_speed_bytes_per_second(1048576);
            topic.set_partition_total_read_speed_bytes_per_second(2097152);
            topic.add_consumers()->set_name(Federated ? "shared/application" : "application");
            const TString publicMirrorConsumer = Federated ? "shared/mirror-consumer" : "mirror-consumer";
            auto* mirrorConsumer = topic.add_consumers();
            mirrorConsumer->set_name(publicMirrorConsumer);
            mirrorConsumer->set_important(true);
            (*topic.mutable_attributes())["_ydb_replication_consumer"] = publicMirrorConsumer;
            Runtime.Send(IEventHandle::New(Creator, Proxy,
                NActors::NewEvent<TEvYdbProxy::TEvDescribeTopicResponse>(NYdb::NTopic::TDescribeTopicResult(
                    NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), std::move(topic))),
                0, describe->Cookie));
        }

        void ReplyClusters(bool localClusterKnown) {
            using namespace NPQ::NClusterTracker;
            auto getClusters = Runtime.GrabEdgeEvent<TEvClusterTracker::TEvGetClustersList>(Tracker);
            auto clusters = MakeIntrusive<TClustersList>();
            clusters->Clusters.push_back({.Name = "source-dc", .IsLocal = false});
            clusters->Clusters.push_back({.Name = "destination-dc", .IsLocal = true});
            if (localClusterKnown) {
                clusters->LocalCluster = &clusters->Clusters.back();
            }
            auto response = MakeHolder<TEvClusterTracker::TEvGetClustersListResponse>();
            response->ClustersList = std::move(clusters);
            Runtime.Send(getClusters->Sender, Tracker, response.Release());
        }

        void AllocateTx(ui64 txId) {
            Runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(Allocator);
            NTxProxy::TTxProxyServices services;
            services.LeaderPipeCache = PipeCache;
            Runtime.Send(Creator, Allocator, new TEvTxUserProxy::TEvAllocateTxIdResult(txId, services, {}));
        }

        TEvPrivate::TEvCreateDstResult::TPtr Result() {
            return Runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(Parent);
        }

        const bool Federated;
        const TPathId Domain{1, 1};
        TTestActorRuntime Runtime;
        TActorId Parent;
        TActorId SchemeCache;
        TActorId Proxy;
        TActorId Tracker;
        TActorId Allocator;
        TActorId PipeCache;
        TActorId Creator;
    };

    void CheckTopicPreparation(bool federated, bool localClusterKnown = true, bool leadingSlash = true) {
        TTopicPreparation env(federated);
        env.StartTopic(leadingSlash);
        env.ReplyTopic();
        if (federated) {
            env.ReplyClusters(localClusterKnown);
        }
        if (!localClusterKnown) {
            auto result = env.Result();
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusInvalidParameter);
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Local DC option is mandatory");
            return;
        }

        env.AllocateTx(100);
        auto proposal = env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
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

        env.Runtime.Send(env.Creator, env.Parent, new TEvents::TEvPoison());
    }

    Y_UNIT_TEST(PrepareFederatedCdc) {
        TTopicPreparation env(true);
        env.StartCdc(Ydb::Table::ChangefeedDescription::STATE_ENABLED);
        env.ReplyTopic();
        env.ReplyClusters(true);
        env.AllocateTx(100);

        auto result = env.Result();
        UNIT_ASSERT_C(result->Get()->CdcPrepared, result->Get()->Error);
        const auto& intent = *result->Get()->CdcPrepared;
        UNIT_ASSERT_VALUES_EQUAL(intent.GetInitialCreateTxId(), 100);
        const auto& setup = intent.GetTopicSetup();
        UNIT_ASSERT_VALUES_EQUAL(setup.GetReplicationSourceConsumer(), "mirror-consumer");
        UNIT_ASSERT_VALUES_EQUAL(setup.ConsumersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(setup.GetConsumers(0).GetName(), "application");
    }

    Y_UNIT_TEST(RejectChangedCdcDefinition) {
        TTopicPreparation env(true);
        auto topic = env.Runtime.AddObserver<TEvYdbProxy::TEvDescribeTopicRequest>([](auto&) {
            UNIT_FAIL("A feed disabled after discovery must be rejected before topic lookup");
        });
        auto clusters = env.Runtime.AddObserver<NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersList>([](auto&) {
            UNIT_FAIL("A feed disabled after discovery must be rejected before cluster lookup");
        });

        env.StartCdc(Ydb::Table::ChangefeedDescription::STATE_DISABLED);
        auto result = env.Result();
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusPreconditionFailed);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Source CDC definition changed");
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
}

}
