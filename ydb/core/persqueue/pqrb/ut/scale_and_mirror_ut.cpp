#include "pqrb_ut_common.h"

#include <library/cpp/threading/future/future.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/persqueue/common/proxy/actor_persqueue_client_iface.h>
#include <ydb/core/persqueue/pqrb/mirror_describer_factory.h>
#include <ydb/core/persqueue/pqrb/mirror_describer.h>
#include <ydb/core/persqueue/pqrb/partition_scale_manager.h>
#include <ydb/core/persqueue/pqrb/partition_scale_request.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/services/scheme_secret/service.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/testlib/helpers.h>
#include <util/generic/yexception.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/credentials.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/control_plane.h>

namespace NKikimr::NPQ {

namespace {

void DropScaleRequestNoise(TTestContext& tc) {
    const TActorId edge = tc.Edge;
    tc.Runtime->SetObserverFunc([edge](TAutoPtr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() == TEvTxUserProxy::TEvProposeTransaction::EventType) {
            return TTestActorRuntimeBase::EEventAction::DROP;
        }
        if ((ev->GetTypeRewrite() == TEvTabletPipe::TEvClientConnected::EventType ||
             ev->GetTypeRewrite() == TEvTabletPipe::TEvClientDestroyed::EventType) &&
            ev->Sender != edge)
        {
            return TTestActorRuntimeBase::EEventAction::DROP;
        }
        return TTestActorRuntimeBase::EEventAction::PROCESS;
    });
}

} // namespace

Y_UNIT_TEST_SUITE(TPqrbScaleRequest) {

Y_UNIT_TEST(ReplicationConfigPreservesLocalReplicateOffsets) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
    tc.Runtime->SetScheduledLimit(10000);
    PQTabletPrepare({}, {}, tc);
    const auto streaming = NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_STREAMING;
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}},
        .Consumers = {{"local", streaming}, {"replicated", streaming}, {"default", streaming}},
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
        .ReplicateOffsets = {{"local", false}, {"replicated", true}},
    });
    NotifyDatabasePath(tc);

    TProposeCapture captured;
    InstallProposeCapture(tc, captured);
    auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
    auto* config = request->Record.MutableTabletConfig();
    config->SetVersion(1);
    config->AddPartitions()->SetPartitionId(0);
    config->MutablePartitionConfig()->SetLifetimeSeconds(3600);
    for (const TString name : {"local", "replicated", "default", "new"}) {
        auto* consumer = config->AddConsumers();
        consumer->SetName(name);
        consumer->SetReplicateOffsets(name == "local");
    }
    ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
    WaitProposes(tc, captured);

    const auto& prepared = captured.Records.front().GetTransaction().GetModifyScheme()
        .GetAlterPersQueueGroup().GetPQTabletConfig();
    for (const TString name : {"local", "replicated", "default", "new"}) {
        const auto* consumer = GetConsumer(prepared, name);
        UNIT_ASSERT(consumer);
        UNIT_ASSERT_VALUES_EQUAL(consumer->GetReplicateOffsets(), name == "replicated" || name == "default");
    }
    UNIT_ASSERT(!GetConsumer(prepared, "default")->HasReplicateOffsets());
    UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionConfig().GetLifetimeSeconds(), 3600);
}

<<<<<<< HEAD
Y_UNIT_TEST_TWIN(ReplicationConfigPreservesLocalIdAndWriteMode, HasLocalValues) {
    using TConfig = NKikimrPQ::TPQTabletConfig;
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
    tc.Runtime->SetScheduledLimit(10000);
    PQTabletPrepare({}, {}, tc);

    TConfig::TTopicId localId;
    localId.SetId(10);
    localId.SetOwnerId(20);
    localId.SetTxStep(30);
    TBalancerUpdate update{
        .Partitions = {{0, {tc.TabletId, 1}}},
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
    };
    if (HasLocalValues) {
        update.TopicId = localId;
        update.WriteMode = TConfig::WRITE_AVAILABLE;
    }
    SendBalancerUpdate(tc, std::move(update));
    NotifyDatabasePath(tc);

    TProposeCapture captured;
    InstallProposeCapture(tc, captured);
    auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
    auto* config = request->Record.MutableTabletConfig();
    config->SetVersion(1);
    config->AddPartitions()->SetPartitionId(0);
    config->MutableId()->SetId(100);
    config->MutableId()->SetOwnerId(200);
    config->MutableId()->SetTxStep(300);
    config->SetWriteMode(TConfig::WRITE_PROHIBITED);
    config->MutablePartitionConfig()->SetLifetimeSeconds(3600);
    ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
    WaitProposes(tc, captured);

    const auto& prepared = captured.Records.front().GetTransaction().GetModifyScheme()
        .GetAlterPersQueueGroup().GetPQTabletConfig();
    UNIT_ASSERT_VALUES_EQUAL(prepared.HasId(), HasLocalValues);
    UNIT_ASSERT_VALUES_EQUAL(prepared.HasWriteMode(), HasLocalValues);
    if (HasLocalValues) {
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetId().SerializeAsString(), localId.SerializeAsString());
    }
    UNIT_ASSERT(prepared.GetWriteMode() == TConfig::WRITE_AVAILABLE);
    UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionConfig().GetLifetimeSeconds(), 3600);
=======
Y_UNIT_TEST_TWIN(ReplicationConfigSavesSourceTopicId, HasSourceId) {
    for (bool hasReplicatedId : {false, true}) {
        TTestContext tc;
        tc.Prepare();
        tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
        tc.Runtime->SetScheduledLimit(10000);
        PQTabletPrepare({}, {}, tc);

        NKikimrPQ::TPQTabletConfig::TTopicId localId;
        localId.SetId(10);
        localId.SetOwnerId(20);
        localId.SetTxStep(30);
        SendBalancerUpdate(tc, TBalancerUpdate{
            .Partitions = {{0, {tc.TabletId, 1}}},
            .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
            .TopicId = localId,
        });
        NotifyDatabasePath(tc);

        TProposeCapture captured;
        InstallProposeCapture(tc, captured);
        auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
        auto* config = request->Record.MutableTabletConfig();
        config->SetVersion(1);
        config->AddPartitions()->SetPartitionId(0);
        NKikimrPQ::TPQTabletConfig::TTopicId sourceId;
        sourceId.SetId(100);
        sourceId.SetOwnerId(200);
        sourceId.SetTxStep(300);
        if (HasSourceId) {
            config->MutableId()->CopyFrom(sourceId);
        }
        NKikimrPQ::TPQTabletConfig::TTopicId originalId;
        originalId.SetId(999);
        originalId.SetOwnerId(888);
        originalId.SetTxStep(777);
        if (hasReplicatedId) {
            config->MutableReplicatedTopicId()->CopyFrom(originalId);
        }
        ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
        WaitProposes(tc, captured);

        const auto& prepared = captured.Records.front().GetTransaction().GetModifyScheme()
            .GetAlterPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetId().SerializeAsString(), localId.SerializeAsString());
        UNIT_ASSERT_VALUES_EQUAL(prepared.HasReplicatedTopicId(), hasReplicatedId || HasSourceId);
        if (hasReplicatedId || HasSourceId) {
            const auto& expected = hasReplicatedId ? originalId : sourceId;
            UNIT_ASSERT_VALUES_EQUAL(prepared.GetReplicatedTopicId().SerializeAsString(), expected.SerializeAsString());
        }
    }
>>>>>>> 9cc0d24dd98 (topic async replication minor fixes (#62679))
}

Y_UNIT_TEST(ReplicationConfigSavesAfterReplicationConfig) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
    tc.Runtime->SetScheduledLimit(10000);
    PQTabletPrepare({}, {}, tc);
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableMirroredTopicSplitMerge(false);

    NKikimrPQ::TMirrorPartitionConfig localMirror;
    localMirror.SetTopic("/Root/source");
    localMirror.SetConsumer("local-replicator");
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}, {1, {tc.TabletId, 2}}},
        .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
        .MaxPartitionCount = 10,
        .MirrorFrom = localMirror,
    });
    NotifyDatabasePath(tc);

    TProposeCapture captured;
    InstallProposeCapture(tc, captured);
    for (ui64 version = 1; version <= 3; ++version) {
        auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
        auto* config = request->Record.MutableTabletConfig();
        config->SetVersion(version);
        config->AddPartitions()->SetPartitionId(0);
        config->AddPartitions()->SetPartitionId(1);
        if (version < 3) {
            auto* strategy = config->MutablePartitionStrategy();
            strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
            strategy->SetMinPartitionCount(2);
            strategy->SetMaxPartitionCount(version == 1 ? 20 : 5);
        }
        NKikimrPQ::TMirrorPartitionConfig sourceMirror;
        if (version == 1) {
            sourceMirror.SetEndpoint("upstream.example");
            sourceMirror.SetEndpointPort(2135);
            sourceMirror.SetDatabase("/Root/upstream");
            sourceMirror.SetTopic("/Root/upstream/topic");
            sourceMirror.SetConsumer("upstream-reader");
            sourceMirror.SetUseSecureConnection(true);
            sourceMirror.SetMirrorConsumerOffsets(true);
            sourceMirror.MutableCredentials()->SetOauthTokenSecretName("upstream-token");
            config->MutablePartitionConfig()->MutableMirrorFrom()->CopyFrom(sourceMirror);
        }
        // The source may itself be a replica. Its restoration metadata must not be inherited.
        auto* inherited = config->MutableAfterReplicationConfig();
        inherited->SetMinPartitionCount(99);
        inherited->SetMaxPartitionCount(999);
        inherited->MutableMirrorFrom()->SetTopic("/Root/unrelated");

        ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
        WaitProposes(tc, captured, version);
        UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), version);
        const auto& prepared = captured.Records.back().GetTransaction().GetModifyScheme()
            .GetAlterPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_C(prepared.IsInitialized(), prepared.InitializationErrorString());
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetReplicatedConfigVersion(), version);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionStrategy().GetMinPartitionCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionStrategy().GetMaxPartitionCount(), 10);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionConfig().GetMirrorFrom().SerializeAsString(), localMirror.SerializeAsString());
        UNIT_ASSERT(prepared.HasAfterReplicationConfig());
        const auto& after = prepared.GetAfterReplicationConfig();
        UNIT_ASSERT_VALUES_EQUAL(after.HasMinPartitionCount(), version < 3);
        UNIT_ASSERT_VALUES_EQUAL(after.HasMaxPartitionCount(), version < 3);
        if (version < 3) {
            UNIT_ASSERT_VALUES_EQUAL(after.GetMinPartitionCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(after.GetMaxPartitionCount(), version == 1 ? 20 : 5);
        }
        UNIT_ASSERT_VALUES_EQUAL(after.HasMirrorFrom(), version == 1);
        if (version == 1) {
            UNIT_ASSERT_VALUES_EQUAL(after.GetMirrorFrom().SerializeAsString(), sourceMirror.SerializeAsString());
        }

        // Emulate SchemeShard applying the version and restoration settings together.
        SendBalancerUpdate(tc, TBalancerUpdate{
            .Partitions = {{0, {tc.TabletId, 1}}, {1, {tc.TabletId, 2}}},
            .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
            .MaxPartitionCount = 10,
            .MirrorFrom = localMirror,
            .ReplicatedConfigVersion = version,
            .AfterReplicationConfig = after,
        });
        ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge,
            new TPartitionScaleRequest::TEvPartitionScaleRequestDone(TEvTxUserProxy::TResultStatus::ExecComplete));
        DispatchFor(tc);
        UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), version);
    }
}

Y_UNIT_TEST(ReplicationConfigMapsDlqPathsToDestinationDatabase) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
    tc.Runtime->SetScheduledLimit(10000);
    PQTabletPrepare({}, {}, tc);
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}},
        .Database = "/Root/dst",
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
    });
    NotifyDatabasePath(tc);

    TProposeCapture captured;
    InstallProposeCapture(tc, captured);
    auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
    auto* config = request->Record.MutableTabletConfig();
    config->SetVersion(1);
    config->SetYdbDatabasePath("/Root/src/");
    config->AddPartitions()->SetPartitionId(0);
    const TVector<std::pair<TString, TString>> paths = {
        {"/Root/src/queues/dlq", "queues/dlq"},
        {"queues/dlq", "queues/dlq"},
        // A relative Root/dst/dlq would resolve to /Root/dst/dlq, losing the nested directories.
        {"/Root/src/Root/dst/dlq", "/Root/dst/Root/dst/dlq"},
        {"/Root/src2/dlq", "Root/src2/dlq"},
        {"sqs://account/folder/queue", "sqs://account/folder/queue"},
        {"", ""},
    };
    for (size_t i = 0; i < paths.size(); ++i) {
        auto* consumer = config->AddConsumers();
        consumer->SetName(TStringBuilder() << "consumer-" << i);
        consumer->SetType(NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_MLP);
        consumer->SetDeadLetterPolicyEnabled(true);
        consumer->SetDeadLetterPolicy(NKikimrPQ::TPQTabletConfig::DEAD_LETTER_POLICY_MOVE);
        consumer->SetMaxProcessingAttempts(5);
        if (!paths[i].first.empty()) {
            consumer->SetDeadLetterQueue(paths[i].first);
        }
    }
    ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
    WaitProposes(tc, captured);

    const auto& prepared = captured.Records.front().GetTransaction().GetModifyScheme()
        .GetAlterPersQueueGroup().GetPQTabletConfig();
    UNIT_ASSERT_VALUES_EQUAL(prepared.GetYdbDatabasePath(), "/Root/dst");
    UNIT_ASSERT_VALUES_EQUAL(prepared.ConsumersSize(), paths.size());
    for (size_t i = 0; i < paths.size(); ++i) {
        const auto* consumer = GetConsumer(prepared, TStringBuilder() << "consumer-" << i);
        UNIT_ASSERT(consumer);
        UNIT_ASSERT_VALUES_EQUAL(consumer->GetDeadLetterQueue(), paths[i].second);
        UNIT_ASSERT_VALUES_EQUAL(consumer->HasDeadLetterQueue(), !paths[i].first.empty());
        UNIT_ASSERT(consumer->GetDeadLetterPolicyEnabled());
        UNIT_ASSERT(consumer->GetDeadLetterPolicy() == NKikimrPQ::TPQTabletConfig::DEAD_LETTER_POLICY_MOVE);
        UNIT_ASSERT_VALUES_EQUAL(consumer->GetMaxProcessingAttempts(), 5);
    }
}

Y_UNIT_TEST(ReplicationConfigCreatesFixedRootPartitions) {
    for (const ui32 snapshotPartition : {0, 2}) {
        TTestContext tc;
        tc.Prepare();
        tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
        tc.Runtime->SetScheduledLimit(10000);
        PQTabletPrepare({}, {}, tc);
        SendBalancerUpdate(tc, TBalancerUpdate{
            .Partitions = {{0, {tc.TabletId, 1}}, {1, {tc.TabletId, 2}}},
            .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
        });
        NotifyDatabasePath(tc);

        TProposeCapture captured;
        InstallProposeCapture(tc, captured);
        auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
        auto* config = request->Record.MutableTabletConfig();
        config->SetVersion(7);
        config->MutablePartitionConfig()->SetTotalPartitions(3);
        config->MutablePartitionConfig()->SetLifetimeSeconds(3600);
        // Both an unaffected shard and the new root's shard must trigger the same topology alter.
        config->AddPartitions()->SetPartitionId(snapshotPartition);
        config->AddAllPartitions()->SetPartitionId(snapshotPartition);
        if (snapshotPartition == 2) {
            auto* strategy = config->MutablePartitionStrategy();
            strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::DISABLED);
            strategy->SetMinPartitionCount(3);
            strategy->SetMaxPartitionCount(3);
        }
        ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
        WaitProposes(tc, captured);
        UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);
        const auto& group = captured.Records.front().GetTransaction().GetModifyScheme().GetAlterPersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(group.GetTotalGroupCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(group.SplitSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(group.MergeSize(), 0);
        const auto& prepared = group.GetPQTabletConfig();
        UNIT_ASSERT_C(prepared.IsInitialized(), prepared.InitializationErrorString());
        UNIT_ASSERT_VALUES_EQUAL(prepared.HasPartitionStrategy(), snapshotPartition == 2);
        if (prepared.HasPartitionStrategy()) {
            UNIT_ASSERT(!prepared.GetPartitionStrategy().HasMinPartitionCount());
            UNIT_ASSERT(!prepared.GetPartitionStrategy().HasMaxPartitionCount());
        }
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetReplicatedConfigVersion(), 7);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionConfig().GetLifetimeSeconds(), 3600);
        UNIT_ASSERT_VALUES_EQUAL(prepared.PartitionIdsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(prepared.PartitionsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(prepared.AllPartitionsSize(), 0);

        // SchemeShard delivers the new roots and applied version together before completion.
        SendBalancerUpdate(tc, TBalancerUpdate{
            .Partitions = {{0, {tc.TabletId, 1}}, {1, {tc.TabletId, 2}}, {2, {tc.TabletId, 3}}},
            .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
            .ReplicatedConfigVersion = 7,
        });
        ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge,
            new TPartitionScaleRequest::TEvPartitionScaleRequestDone(TEvTxUserProxy::TResultStatus::ExecComplete));
        DispatchFor(tc);
        UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);
    }
}

Y_UNIT_TEST(ReplicationConfigDoesNotShrinkFixedRootPartitions) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
    tc.Runtime->SetScheduledLimit(10000);
    PQTabletPrepare({}, {}, tc);
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}, {1, {tc.TabletId, 2}}},
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
    });
    NotifyDatabasePath(tc);

    TProposeCapture captured;
    InstallProposeCapture(tc, captured);
    auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
    auto* config = request->Record.MutableTabletConfig();
    config->SetVersion(1);
    config->MutablePartitionConfig()->SetTotalPartitions(1);
    config->AddPartitions()->SetPartitionId(0);
    ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
    WaitProposes(tc, captured);
    UNIT_ASSERT(!captured.Records.front().GetTransaction().GetModifyScheme()
        .GetAlterPersQueueGroup().HasTotalGroupCount());
}

Y_UNIT_TEST(ReplicationConfigWaitsForMinimumPartitionCount) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
    tc.Runtime->SetScheduledLimit(10000);
    PQTabletPrepare({}, {}, tc);
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableMirroredTopicSplitMerge(false);
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}, {1, {tc.TabletId, 2}}},
        .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
        .MaxPartitionCount = 10,
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
    });
    NotifyDatabasePath(tc);

    TProposeCapture captured;
    InstallProposeCapture(tc, captured);
    auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
    auto* config = request->Record.MutableTabletConfig();
    config->SetVersion(1);
    // An unaffected source shard reports only its own part of the graph.
    config->MutablePartitionConfig()->SetTotalPartitions(3);
    config->AddPartitions()->SetPartitionId(1);
    config->AddAllPartitions()->SetPartitionId(1);
    auto* strategy = config->MutablePartitionStrategy();
    strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
    strategy->SetMinPartitionCount(3);
    strategy->SetMaxPartitionCount(10);
    ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
    DispatchFor(tc);
    UNIT_ASSERT(captured.Records.empty());

    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}, {1, {tc.TabletId, 2}}, {2, {tc.TabletId, 3}}},
        .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
        .MaxPartitionCount = 10,
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
    });
    WaitProposes(tc, captured);
    UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);
    UNIT_ASSERT(!captured.Records.front().GetTransaction().GetModifyScheme()
        .GetAlterPersQueueGroup().HasTotalGroupCount());
    const auto& prepared = captured.Records.front().GetTransaction().GetModifyScheme()
        .GetAlterPersQueueGroup().GetPQTabletConfig();
    UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionStrategy().GetMinPartitionCount(), 1);
    UNIT_ASSERT_VALUES_EQUAL(prepared.GetReplicatedConfigVersion(), 1);
}

Y_UNIT_TEST_TWIN(ReplicationConfigInitializesLimitsWhenSplittingEnabled, SourceAlreadySplit) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
    tc.Runtime->SetScheduledLimit(10000);
    PQTabletPrepare({}, {}, tc);
    // Supply source snapshots and topology directly, without starting an SDK describer.
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableMirroredTopicSplitMerge(false);
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}, {1, {tc.TabletId, 2}}},
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
    });
    NotifyDatabasePath(tc);

    TProposeCapture captured;
    InstallProposeCapture(tc, captured);
    auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
    auto* config = request->Record.MutableTabletConfig();
    config->SetVersion(7);
    config->MutablePartitionConfig()->SetLifetimeSeconds(3600);
    config->AddConsumers()->SetName("new-consumer");
    auto* strategy = config->MutablePartitionStrategy();
    strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
    // Neither source limit should be copied to the destination.
    strategy->SetMinPartitionCount(SourceAlreadySplit ? 3 : 1);
    strategy->SetMaxPartitionCount(8);
    config->AddPartitions()->SetPartitionId(1);
    if constexpr (SourceAlreadySplit) {
        auto* parent = config->AddAllPartitions();
        parent->SetPartitionId(0);
        parent->AddChildPartitionIds(2);
        parent->AddChildPartitionIds(3);
        for (ui32 id : {2, 3}) {
            auto* child = config->AddPartitions();
            child->SetPartitionId(id);
            child->AddParentPartitionIds(0);
        }
    } else {
        config->AddPartitions()->SetPartitionId(0);
    }
    ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
    WaitProposes(tc, captured);
    UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);
    const auto& prepared = captured.Records.front().GetTransaction().GetModifyScheme()
        .GetAlterPersQueueGroup().GetPQTabletConfig();
    UNIT_ASSERT_C(prepared.IsInitialized(), prepared.InitializationErrorString());
    UNIT_ASSERT(prepared.GetPartitionStrategy().GetPartitionStrategyType() == NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
    UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionStrategy().GetMinPartitionCount(), 2);
    UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionStrategy().GetMaxPartitionCount(), MAX_TOPIC_PARTITIONS);

    if constexpr (!SourceAlreadySplit) {
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetReplicatedConfigVersion(), 7);
        UNIT_ASSERT(prepared.HasAfterReplicationConfig());
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetAfterReplicationConfig().GetMinPartitionCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetAfterReplicationConfig().GetMaxPartitionCount(), 8);
        UNIT_ASSERT(GetConsumer(prepared, "new-consumer"));
        return;
    }

    // Only the strategy is applied until the destination catches up with the source graph.
    UNIT_ASSERT(!prepared.HasReplicatedConfigVersion());
    UNIT_ASSERT(!prepared.HasAfterReplicationConfig());
    UNIT_ASSERT(!GetConsumer(prepared, "new-consumer"));
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}, {1, {tc.TabletId, 2}}},
        .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
        .MaxPartitionCount = MAX_TOPIC_PARTITIONS,
        .MinPartitionCount = 2,
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
    });
    ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge,
        new TPartitionScaleRequest::TEvPartitionScaleRequestDone(TEvTxUserProxy::TResultStatus::ExecComplete));
    DispatchFor(tc);
    UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);

    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}, {1, {tc.TabletId, 2}}, {2, {tc.TabletId, 3}}, {3, {tc.TabletId, 4}}},
        .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
        .MaxPartitionCount = MAX_TOPIC_PARTITIONS,
        .MinPartitionCount = 2,
        .ParentPartitionIds = {{2, {0}}, {3, {0}}},
        .ChildPartitionIds = {{0, {2, 3}}},
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
        .PartitionStatuses = {{0, NKikimrPQ::ETopicPartitionStatus::Inactive}},
    });
    WaitProposes(tc, captured, 2);
    const auto& full = captured.Records.back().GetTransaction().GetModifyScheme()
        .GetAlterPersQueueGroup().GetPQTabletConfig();
    UNIT_ASSERT_VALUES_EQUAL(full.GetReplicatedConfigVersion(), 7);
    UNIT_ASSERT(full.HasAfterReplicationConfig());
    UNIT_ASSERT_VALUES_EQUAL(full.GetAfterReplicationConfig().GetMinPartitionCount(), 3);
    UNIT_ASSERT_VALUES_EQUAL(full.GetAfterReplicationConfig().GetMaxPartitionCount(), 8);
    UNIT_ASSERT_VALUES_EQUAL(full.GetPartitionStrategy().GetMinPartitionCount(), 2);
    UNIT_ASSERT_VALUES_EQUAL(full.GetPartitionStrategy().GetMaxPartitionCount(), MAX_TOPIC_PARTITIONS);
    UNIT_ASSERT_VALUES_EQUAL(full.GetPartitionConfig().GetLifetimeSeconds(), 3600);
    UNIT_ASSERT(GetConsumer(full, "new-consumer"));
}

Y_UNIT_TEST_TWIN(ReplicationConfigWithoutSourceStrategy, HasLocalStrategy) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableMirroredTopicSplitMerge(false);
    tc.Runtime->SetScheduledLimit(10000);
    PQTabletPrepare({}, {}, tc);
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}},
        .Strategy = HasLocalStrategy ? NKikimrPQ::TPQTabletConfig::CAN_SPLIT : NKikimrPQ::TPQTabletConfig::DISABLED,
        .MaxPartitionCount = 10,
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
    });
    NotifyDatabasePath(tc);

    TProposeCapture captured;
    InstallProposeCapture(tc, captured);
    auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
    auto* config = request->Record.MutableTabletConfig();
    config->SetVersion(1);
    config->AddPartitions()->SetPartitionId(0);
    config->MutablePartitionConfig()->SetLifetimeSeconds(3600);
    ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
    WaitProposes(tc, captured);

    const auto& prepared = captured.Records.front().GetTransaction().GetModifyScheme()
        .GetAlterPersQueueGroup().GetPQTabletConfig();
    UNIT_ASSERT_C(prepared.IsInitialized(), prepared.InitializationErrorString());
    UNIT_ASSERT_VALUES_EQUAL(prepared.HasPartitionStrategy(), HasLocalStrategy);
    if (HasLocalStrategy) {
        const auto& strategy = prepared.GetPartitionStrategy();
        UNIT_ASSERT(strategy.GetPartitionStrategyType() == NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
        UNIT_ASSERT_VALUES_EQUAL(strategy.GetMinPartitionCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(strategy.GetMaxPartitionCount(), 10);
    }
    UNIT_ASSERT_VALUES_EQUAL(prepared.GetReplicatedConfigVersion(), 1);
    UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionConfig().GetLifetimeSeconds(), 3600);
}

Y_UNIT_TEST(ReplicationConfigPreservesPartitionCountLimits) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
    tc.Runtime->SetScheduledLimit(10000);
    PQTabletPrepare({}, {}, tc);
    // Source snapshots are supplied by the test; no SDK mirror describer is needed.
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableMirroredTopicSplitMerge(false);
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}, {1, {tc.TabletId, 2}}},
        .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
        .MaxPartitionCount = 10,
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
    });
    NotifyDatabasePath(tc);

    TProposeCapture captured;
    InstallProposeCapture(tc, captured);
    struct TStep {
        ui32 SourceMaximum;
        ui32 ExpectedMaximum;
    };
    ui64 sourceVersion = 0;
    for (const auto& step : {TStep{5, 10}, TStep{20, 10}, TStep{7, 10}}) {
        auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
        auto* config = request->Record.MutableTabletConfig();
        config->SetVersion(++sourceVersion);
        config->MutablePartitionConfig()->SetTotalPartitions(2);
        for (ui32 id = 0; id < 2; ++id) {
            config->AddPartitions()->SetPartitionId(id);
            config->AddAllPartitions()->SetPartitionId(id);
        }
        auto* strategy = config->MutablePartitionStrategy();
        strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
        strategy->SetMinPartitionCount(2);
        strategy->SetMaxPartitionCount(step.SourceMaximum);
        ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
        WaitProposes(tc, captured, sourceVersion);
        UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), sourceVersion);

        const auto& group = captured.Records.back().GetTransaction().GetModifyScheme().GetAlterPersQueueGroup();
        const auto& prepared = group.GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionStrategy().GetMaxPartitionCount(), step.ExpectedMaximum);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionStrategy().GetMinPartitionCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetReplicatedConfigVersion(), sourceVersion);
        UNIT_ASSERT_VALUES_EQUAL(group.SplitSize(), 0);

        // Persist the unchanged local limits before processing the next source snapshot.
        SendBalancerUpdate(tc, TBalancerUpdate{
            .Partitions = {{0, {tc.TabletId, 1}}, {1, {tc.TabletId, 2}}},
            .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
            .MaxPartitionCount = step.ExpectedMaximum,
            .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
            .ReplicatedConfigVersion = sourceVersion,
        });
        ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge,
            new TPartitionScaleRequest::TEvPartitionScaleRequestDone(TEvTxUserProxy::TResultStatus::ExecComplete));
        DispatchFor(tc);
        UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), sourceVersion);
    }
}

Y_UNIT_TEST(ReplicationConfigSupersedesRejectedSnapshotWithNewestReadyVersion) {
    for (const bool newestReady : {false, true}) {
        TTestContext tc;
        tc.Prepare();
        tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
        tc.Runtime->SetScheduledLimit(10000);
        PQTabletPrepare({}, {}, tc);
        SendBalancerUpdate(tc, TBalancerUpdate{
            .Partitions = {{0, {tc.TabletId, 1}}},
            .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
        });
        NotifyDatabasePath(tc);

        TProposeCapture captured;
        InstallProposeCapture(tc, captured);
        const auto sendConfig = [&](ui64 version, ui32 lifetimeSeconds, bool ready) {
            auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
            auto* config = request->Record.MutableTabletConfig();
            config->SetVersion(version);
            auto* partition = config->AddPartitions();
            partition->SetPartitionId(0);
            if (!ready) {
                partition->AddChildPartitionIds(1);
            }
            config->MutablePartitionConfig()->SetLifetimeSeconds(lifetimeSeconds);
            ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
        };

        sendConfig(1, 7200, true);
        WaitProposes(tc, captured);
        // Arrival order must not override source version order. Neither snapshot may interrupt an active request.
        sendConfig(3, 1800, newestReady);
        sendConfig(2, 3600, true);
        DispatchFor(tc);
        UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);

        ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge,
            new TPartitionScaleRequest::TEvPartitionScaleRequestDone(TEvTxUserProxy::TResultStatus::ExecError));
        DispatchFor(tc);
        tc.Runtime->AdvanceCurrentTime(TDuration::Seconds(2));
        NotifyDatabasePath(tc);
        WaitProposes(tc, captured, 2);
        UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 2u);
        const auto& prepared = captured.Records.back().GetTransaction().GetModifyScheme()
            .GetAlterPersQueueGroup().GetPQTabletConfig();
        const ui64 appliedVersion = newestReady ? 3 : 2;
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetReplicatedConfigVersion(), appliedVersion);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionConfig().GetLifetimeSeconds(), newestReady ? 1800 : 3600);

        // Persistence retires the applied snapshot and every older version, including the rejected one.
        SendBalancerUpdate(tc, TBalancerUpdate{
            .Partitions = {{0, {tc.TabletId, 1}}},
            .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
            .ReplicatedConfigVersion = appliedVersion,
        });
        ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge,
            new TPartitionScaleRequest::TEvPartitionScaleRequestDone(TEvTxUserProxy::TResultStatus::ExecComplete));
        DispatchFor(tc);
        UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 2u);
    }
}

Y_UNIT_TEST(ReplicationConfigQueueIsClearedWhenMirrorIsDetached) {
    for (const bool inBackoff : {false, true}) {
        TTestContext tc;
        tc.Prepare();
        tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
        tc.Runtime->SetScheduledLimit(10000);
        PQTabletPrepare({}, {}, tc);
        const auto updateMirror = [&](bool enabled) {
            TBalancerUpdate update{
                .Partitions = {{0, {tc.TabletId, 1}}},
            };
            if (enabled) {
                update.MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{};
            }
            SendBalancerUpdate(tc, std::move(update));
        };
        updateMirror(true);
        NotifyDatabasePath(tc);

        TProposeCapture captured;
        InstallProposeCapture(tc, captured);
        const auto sendConfig = [&](ui64 version) {
            auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
            request->Record.MutableTabletConfig()->SetVersion(version);
            request->Record.MutableTabletConfig()->AddPartitions()->SetPartitionId(0);
            ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
        };
        sendConfig(1);
        WaitProposes(tc, captured);
        sendConfig(2);
        DispatchFor(tc);
        UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);
        if (inBackoff) {
            ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge,
                new TPartitionScaleRequest::TEvPartitionScaleRequestDone(TEvTxUserProxy::TResultStatus::ExecError));
            DispatchFor(tc);
        }

        updateMirror(false);
        // A delayed snapshot arriving after detach must also be discarded.
        sendConfig(3);
        DispatchFor(tc);
        if (!inBackoff) {
            ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge,
                new TPartitionScaleRequest::TEvPartitionScaleRequestDone(TEvTxUserProxy::TResultStatus::ExecComplete));
        }
        tc.Runtime->AdvanceCurrentTime(TDuration::Seconds(2));
        NotifyDatabasePath(tc);
        UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);

        // Reattaching cannot revive snapshots from the previous mirror session.
        updateMirror(true);
        NotifyDatabasePath(tc);
        UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);
        sendConfig(4);
        WaitProposes(tc, captured, 2);
        UNIT_ASSERT_VALUES_EQUAL(captured.Records.back().GetTransaction().GetModifyScheme()
            .GetAlterPersQueueGroup().GetPQTabletConfig().GetReplicatedConfigVersion(), 4);
    }
}

Y_UNIT_TEST(ReplicationConfigQueueIsClearedWhenDisabledByFlag) {
    for (const bool disableDestination : {false, true}) {
        for (const bool inBackoff : {false, true}) {
            TTestContext tc;
            tc.Prepare();
            auto& flags = tc.Runtime->GetAppData(0).FeatureFlags;
            flags.SetEnableTopicSchemaReplication(true);
            flags.SetEnableDstTopicReplicationDisabled(false);
            tc.Runtime->SetScheduledLimit(10000);
            PQTabletPrepare({}, {}, tc);
            SendBalancerUpdate(tc, TBalancerUpdate{
                .Partitions = {{0, {tc.TabletId, 1}}},
                .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
            });
            NotifyDatabasePath(tc);

            TProposeCapture captured;
            InstallProposeCapture(tc, captured);
            const auto sendConfig = [&](ui64 version) {
                auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
                auto* config = request->Record.MutableTabletConfig();
                config->SetVersion(version);
                config->AddPartitions()->SetPartitionId(0);
                config->MutablePartitionConfig()->SetLifetimeSeconds(3600);
                ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
            };
            const auto retry = [&] {
                ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge,
                    new TEvents::TEvWakeup(TPartitionScaleManager::TRY_SCALE_REQUEST_WAKE_UP_TAG));
                DispatchFor(tc);
            };
            sendConfig(1);
            WaitProposes(tc, captured);
            sendConfig(2);
            DispatchFor(tc);
            UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);
            if (inBackoff) {
                ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge,
                    new TPartitionScaleRequest::TEvPartitionScaleRequestDone(TEvTxUserProxy::TResultStatus::ExecError));
                DispatchFor(tc);
            }

            // Failover keeps MirrorFrom installed; either flag must still stop queued alters.
            if (disableDestination) {
                flags.SetEnableDstTopicReplicationDisabled(true);
            } else {
                flags.SetEnableTopicSchemaReplication(false);
            }
            if (!inBackoff) {
                ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge,
                    new TPartitionScaleRequest::TEvPartitionScaleRequestDone(TEvTxUserProxy::TResultStatus::ExecComplete));
                DispatchFor(tc);
            }
            tc.Runtime->AdvanceCurrentTime(TDuration::Seconds(2));
            retry();
            UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);
            sendConfig(3);
            DispatchFor(tc);
            UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);

            // Re-enabling replication must not revive discarded snapshots.
            flags.SetEnableDstTopicReplicationDisabled(false);
            flags.SetEnableTopicSchemaReplication(true);
            retry();
            UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);
            sendConfig(4);
            WaitProposes(tc, captured, 2);
            UNIT_ASSERT_VALUES_EQUAL(captured.Records.back().GetTransaction().GetModifyScheme()
                .GetAlterPersQueueGroup().GetPQTabletConfig().GetReplicatedConfigVersion(), 4);
        }
    }
}

Y_UNIT_TEST_TWIN(ReplicationConfigPreservesLimitsWhileWaitingForTopology, HigherSourceMaximum) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
    tc.Runtime->SetScheduledLimit(10000);
    PQTabletPrepare({}, {}, tc);
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableMirroredTopicSplitMerge(false);
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}},
        .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
        .MaxPartitionCount = 10,
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
    });
    NotifyDatabasePath(tc);

    TProposeCapture captured;
    InstallProposeCapture(tc, captured);
    auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
    auto* config = request->Record.MutableTabletConfig();
    config->SetVersion(1);
    auto* partition = config->AddPartitions();
    partition->SetPartitionId(1);
    partition->AddParentPartitionIds(0);
    auto* strategy = config->MutablePartitionStrategy();
    strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
    strategy->SetMinPartitionCount(2);
    strategy->SetMaxPartitionCount(HigherSourceMaximum ? 20 : 5);
    ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
    DispatchFor(tc);
    // Missing topology must not trigger a separate update of local partition limits.
    UNIT_ASSERT(captured.Records.empty());
}

Y_UNIT_TEST(ReplicationConfigWaitsForLocalCapacityBeforePendingSplit) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
    tc.Runtime->SetScheduledLimit(10000);
    PQTabletPrepare({}, {}, tc);
    // Topology is supplied by the test; no source connection is needed.
    tc.Runtime->SetObserverFunc([](TAutoPtr<IEventHandle>& ev) {
        return ev->GetTypeRewrite() == TEvPQ::TEvInitCredentials::EventType
            ? TTestActorRuntimeBase::EEventAction::DROP
            : TTestActorRuntimeBase::EEventAction::PROCESS;
    });
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}},
        .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
        .MaxPartitionCount = 1,
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
    });
    NotifyDatabasePath(tc);

    TProposeCapture captured;
    InstallProposeCapture(tc, captured);
    const auto requestSplit = [&] {
        auto split = MakeHolder<TEvPQ::TEvPartitionScaleStatusChanged>(0, NKikimrPQ::EScaleStatus::NEED_SPLIT);
        split->Record.SetSplitBoundary("m");
        split->Record.MutableParticipatingPartitions()->AddChildPartitionIds(1);
        split->Record.MutableParticipatingPartitions()->AddChildPartitionIds(2);
        ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, split.Release());
    };
    requestSplit();
    DispatchFor(tc);
    UNIT_ASSERT(captured.Records.empty());

    // Queue both snapshots while the destination has no capacity for the split.
    auto blockedRequest = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
    auto* blockedConfig = blockedRequest->Record.MutableTabletConfig();
    blockedConfig->SetVersion(0);
    blockedConfig->MutablePartitionStrategy()->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
    blockedConfig->AddPartitions()->SetPartitionId(1);
    ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, blockedRequest.Release());
    DispatchFor(tc);
    UNIT_ASSERT(captured.Records.empty());

    auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
    auto* config = request->Record.MutableTabletConfig();
    config->SetVersion(1);
    auto* parent = config->AddAllPartitions();
    parent->SetPartitionId(0);
    parent->AddChildPartitionIds(1);
    parent->AddChildPartitionIds(2);
    config->AddPartitions()->SetPartitionId(1);
    config->AddPartitions()->SetPartitionId(2);
    config->MutablePartitionConfig()->SetLifetimeSeconds(3600);
    config->AddConsumers()->SetName("new-consumer");
    auto* strategy = config->MutablePartitionStrategy();
    strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
    strategy->SetMinPartitionCount(2);
    strategy->SetMaxPartitionCount(2);
    ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
    DispatchFor(tc);
    UNIT_ASSERT(captured.Records.empty());

    // Only a local limit increase may unblock the split; source limits are ignored.
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}},
        .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
        .MaxPartitionCount = 10,
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
    });
    requestSplit();
    WaitProposes(tc, captured);
    UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 1u);
    const auto& splitGroup = captured.Records.back().GetTransaction().GetModifyScheme().GetAlterPersQueueGroup();
    UNIT_ASSERT_VALUES_EQUAL(splitGroup.SplitSize(), 1);
    UNIT_ASSERT(!splitGroup.HasPQTabletConfig());

    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}, {1, {tc.TabletId, 2}}, {2, {tc.TabletId, 3}}},
        .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
        .MaxPartitionCount = 10,
        .ParentPartitionIds = {{1, {0}}, {2, {0}}},
        .ChildPartitionIds = {{0, {1, 2}}},
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
        .PartitionStatuses = {{0, NKikimrPQ::ETopicPartitionStatus::Inactive}},
    });
    ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge,
        new TPartitionScaleRequest::TEvPartitionScaleRequestDone(TEvTxUserProxy::TResultStatus::ExecComplete));
    WaitProposes(tc, captured, 2);
    UNIT_ASSERT_VALUES_EQUAL(captured.Records.size(), 2u);
    const auto& fullConfig = captured.Records.back().GetTransaction().GetModifyScheme()
        .GetAlterPersQueueGroup().GetPQTabletConfig();
    UNIT_ASSERT_VALUES_EQUAL(fullConfig.GetReplicatedConfigVersion(), 1);
    UNIT_ASSERT_VALUES_EQUAL(fullConfig.GetPartitionStrategy().GetMinPartitionCount(), 1);
    UNIT_ASSERT_VALUES_EQUAL(fullConfig.GetPartitionStrategy().GetMaxPartitionCount(), 10);
    UNIT_ASSERT_VALUES_EQUAL(fullConfig.GetPartitionConfig().GetLifetimeSeconds(), 3600);
    UNIT_ASSERT(GetConsumer(fullConfig, "new-consumer"));
}

Y_UNIT_TEST(ReplicationConfigRequestDoesNotContainTopology) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->GetAppData(0).FeatureFlags.SetEnableTopicSchemaReplication(true);
    tc.Runtime->SetScheduledLimit(10000);
    PQTabletPrepare({}, {}, tc);
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}},
        .MirrorFrom = NKikimrPQ::TMirrorPartitionConfig{},
    });
    NotifyDatabasePath(tc);

    TProposeCapture captured;
    InstallProposeCapture(tc, captured);
    auto request = MakeHolder<TEvPQ::TEvApplyReplicationConfig>();
    auto* config = request->Record.MutableTabletConfig();
    config->SetVersion(1);
    config->AddPartitionIds(0);
    config->AddPartitions()->SetPartitionId(0);
    config->AddAllPartitions()->SetPartitionId(0);
    config->MutablePartitionConfig()->SetLifetimeSeconds(3600);
    ForwardToTablet(*tc.Runtime, tc.BalancerTabletId, tc.Edge, request.Release());
    WaitProposes(tc, captured);

    const auto& group = captured.Records.front().GetTransaction().GetModifyScheme().GetAlterPersQueueGroup();
    UNIT_ASSERT(group.HasPQTabletConfig());
    const auto& prepared = group.GetPQTabletConfig();
    UNIT_ASSERT_VALUES_EQUAL(prepared.PartitionIdsSize(), 0);
    UNIT_ASSERT_VALUES_EQUAL(prepared.PartitionsSize(), 0);
    UNIT_ASSERT_VALUES_EQUAL(prepared.AllPartitionsSize(), 0);
    UNIT_ASSERT_VALUES_EQUAL(prepared.GetReplicatedConfigVersion(), 1);
    UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionConfig().GetLifetimeSeconds(), 3600);
}

Y_UNIT_TEST(PoisonPillStopsActorWithoutDone) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    DropScaleRequestNoise(tc);

    auto actorId = tc.Runtime->Register(new TPartitionScaleRequest(
        "topic",
        "/Root/topic",
        "/Root",
        /*pathId=*/1,
        /*pathVersion=*/1,
        {},
        {},
        {},
        tc.Edge
    ));
    tc.Runtime->EnableScheduleForActor(actorId);
    DispatchFor(tc);

    tc.Runtime->Send(new IEventHandle(actorId, tc.Edge, new TEvents::TEvPoisonPill()));
    DispatchFor(tc);

    tc.Runtime->Send(new IEventHandle(
        actorId,
        tc.Edge,
        new TEvTabletPipe::TEvClientDestroyed(/*tabletId=*/1, TActorId(1, 1, 1, 1), TActorId(1, 1, 2, 1))
    ));

    auto done = tc.Runtime->GrabEdgeEvent<TPartitionScaleRequest::TEvPartitionScaleRequestDone>(
        TDuration::MilliSeconds(200)
    );
    UNIT_ASSERT_C(!done, "Poisoned scale request must not send TEvPartitionScaleRequestDone");
}

Y_UNIT_TEST(ForeignPipeDestroyedIsIgnored) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    DropScaleRequestNoise(tc);

    auto actorId = tc.Runtime->Register(new TPartitionScaleRequest(
        "topic",
        "/Root/topic",
        "/Root",
        /*pathId=*/1,
        /*pathVersion=*/1,
        {},
        {},
        {},
        tc.Edge
    ));
    tc.Runtime->EnableScheduleForActor(actorId);
    DispatchFor(tc);

    tc.Runtime->Send(new IEventHandle(
        actorId,
        tc.Edge,
        new TEvTabletPipe::TEvClientDestroyed(/*tabletId=*/1, TActorId(1, 1, 1, 1), TActorId(1, 1, 2, 1))
    ));

    auto early = tc.Runtime->GrabEdgeEvent<TPartitionScaleRequest::TEvPartitionScaleRequestDone>(
        TDuration::MilliSeconds(200)
    );
    UNIT_ASSERT_C(!early, "ClientDestroyed for an unknown pipe must be ignored");

    auto status = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(
        TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecError
    );
    tc.Runtime->Send(new IEventHandle(actorId, tc.Edge, status.Release()));

    auto done = tc.Runtime->GrabEdgeEvent<TPartitionScaleRequest::TEvPartitionScaleRequestDone>(
        TDuration::Seconds(10)
    );
    UNIT_ASSERT(done);
}

Y_UNIT_TEST(ProposeStatusSendsDoneOnlyOnce) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    DropScaleRequestNoise(tc);

    auto actorId = tc.Runtime->Register(new TPartitionScaleRequest(
        "topic",
        "/Root/topic",
        "/Root",
        /*pathId=*/1,
        /*pathVersion=*/1,
        {},
        {},
        {},
        tc.Edge
    ));
    tc.Runtime->EnableScheduleForActor(actorId);
    DispatchFor(tc);

    for (ui32 i = 0; i < 2; ++i) {
        auto status = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(
            TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecError
        );
        tc.Runtime->Send(new IEventHandle(actorId, tc.Edge, status.Release()));
    }

    auto done = tc.Runtime->GrabEdgeEvent<TPartitionScaleRequest::TEvPartitionScaleRequestDone>(
        TDuration::Seconds(10)
    );
    UNIT_ASSERT(done);

    auto extra = tc.Runtime->GrabEdgeEvent<TPartitionScaleRequest::TEvPartitionScaleRequestDone>(
        TDuration::MilliSeconds(200)
    );
    UNIT_ASSERT_C(!extra, "ReplyAndDie must send TEvPartitionScaleRequestDone only once");
}

Y_UNIT_TEST(ScaleRequestInflightIsClearedWhenSplitMergeDisabled) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    PQTabletPrepare({}, {}, tc);
    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}},
        .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
        .MaxPartitionCount = 10,
    });
    NotifyDatabasePath(tc);

    ui32 scaleRequestActors = 0;
    TTestActorRuntime::TRegistrationObserver prevRegistration;
    prevRegistration = tc.Runtime->SetRegistrationObserverFunc(
        [&](TTestActorRuntimeBase& runtime, const TActorId& parentId, const TActorId& actorId) {
            if (prevRegistration) {
                prevRegistration(runtime, parentId, actorId);
            }
            ++scaleRequestActors;
        }
    );

    auto needSplit = MakeHolder<TEvPQ::TEvPartitionScaleStatusChanged>(0, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    needSplit->Record.SetSplitBoundary("m");
    tc.Runtime->SendToPipe(
        tc.BalancerTabletId,
        tc.Edge,
        needSplit.Release(),
        0,
        GetPipeConfigWithRetries()
    );
    DispatchFor(tc, TDuration::MilliSeconds(200));
    UNIT_ASSERT_GT(scaleRequestActors, 0u);

    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}},
        .Strategy = NKikimrPQ::TPQTabletConfig::DISABLED,
    });

    ForwardToTablet(
        *tc.Runtime,
        tc.BalancerTabletId,
        tc.Edge,
        new TPartitionScaleRequest::TEvPartitionScaleRequestDone(
            TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete
        )
    );
    DispatchFor(tc);

    SendBalancerUpdate(tc, TBalancerUpdate{
        .Partitions = {{0, {tc.TabletId, 1}}},
        .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
        .MaxPartitionCount = 10,
    });
    NotifyDatabasePath(tc);
    const ui32 afterReenable = scaleRequestActors;

    auto needSplitAgain = MakeHolder<TEvPQ::TEvPartitionScaleStatusChanged>(0, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    needSplitAgain->Record.SetSplitBoundary("m");
    tc.Runtime->SendToPipe(
        tc.BalancerTabletId,
        tc.Edge,
        needSplitAgain.Release(),
        0,
        GetPipeConfigWithRetries()
    );
    DispatchFor(tc, TDuration::MilliSeconds(200));
    UNIT_ASSERT_GT_C(scaleRequestActors, afterReenable, "A new scale request must be sent after split/merge is re-enabled");
}

Y_UNIT_TEST(FillProposeRequestSerializesSplitsMergesAndBoundaries) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    NKikimrSchemeOp::TPersQueueGroupDescription_TPartitionSplit split;
    split.SetPartition(0);
    split.SetSplitBoundary("mid");

    NKikimrSchemeOp::TPersQueueGroupDescription_TPartitionMerge merge;
    merge.SetPartition(1);
    merge.SetAdjacentPartition(2);

    NKikimrSchemeOp::TPersQueueGroupDescription_TPartitionBoundary boundary;
    boundary.SetPartition(3);
    boundary.MutableKeyRange()->SetFromBound("aa");
    boundary.MutableKeyRange()->SetToBound("zz");
    boundary.SetCreatePartition(true);

    TProposeCapture captured;
    InstallProposeCapture(tc, captured);

    auto actorId = tc.Runtime->Register(new TPartitionScaleRequest(
        "topic",
        "/Root/topic",
        "/Root",
        /*pathId=*/7,
        /*pathVersion=*/0,
        {split},
        {merge},
        {boundary},
        tc.Edge
    ));
    tc.Runtime->EnableScheduleForActor(actorId);
    WaitProposes(tc, captured);

    const auto& record = captured.Records.front();
    UNIT_ASSERT_VALUES_EQUAL(record.GetDatabaseName(), "/Root");
    const auto& modify = record.GetTransaction().GetModifyScheme();
    UNIT_ASSERT(modify.GetInternal());
    UNIT_ASSERT_VALUES_EQUAL(modify.GetWorkingDir(), "/Root/");
    UNIT_ASSERT_VALUES_EQUAL(modify.GetApplyIf(0).GetPathId(), 7u);
    UNIT_ASSERT_VALUES_EQUAL(modify.GetApplyIf(0).GetPathVersion(), 1u);
    const auto& group = modify.GetAlterPersQueueGroup();
    UNIT_ASSERT_VALUES_EQUAL(group.GetName(), "topic");
    UNIT_ASSERT_VALUES_EQUAL(group.SplitSize(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(group.GetSplit(0).GetPartition(), 0u);
    UNIT_ASSERT_VALUES_EQUAL(group.MergeSize(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(group.GetMerge(0).GetAdjacentPartition(), 2u);
    UNIT_ASSERT_VALUES_EQUAL(group.RootPartitionBoundariesSize(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(group.GetRootPartitionBoundaries(0).GetPartition(), 3u);
    UNIT_ASSERT(group.GetRootPartitionBoundaries(0).GetCreatePartition());
}

Y_UNIT_TEST(DirectExecCompleteFromTxProxySendsDone) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    DropScaleRequestNoise(tc);

    auto actorId = tc.Runtime->Register(new TPartitionScaleRequest(
        "topic", "/Root/topic", "/Root", 1, 2, {}, {}, {}, tc.Edge
    ));
    tc.Runtime->EnableScheduleForActor(actorId);

    ui32 childActors = 0;
    tc.Runtime->SetRegistrationObserverFunc(
        [&](TTestActorRuntimeBase& runtime, const TActorId& parentId, const TActorId& id) {
            runtime.EnableScheduleForActor(id);
            if (parentId == actorId) {
                ++childActors;
            }
        }
    );
    DispatchFor(tc);

    auto status = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(
        TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete
    );
    tc.Runtime->Send(new IEventHandle(actorId, tc.Edge, status.Release()));

    auto done = tc.Runtime->GrabEdgeEvent<TPartitionScaleRequest::TEvPartitionScaleRequestDone>(TDuration::Seconds(10));
    UNIT_ASSERT(done);
    UNIT_ASSERT_EQUAL(
        done->Status,
        TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete
    );
    UNIT_ASSERT_VALUES_EQUAL_C(childActors, 0u, "Immediate ExecComplete must not open a SchemeShard pipe");
}

Y_UNIT_TEST(ExecInProgressPipeConnectErrorRepliesUnavailable) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    DropScaleRequestNoise(tc);

    auto actorId = tc.Runtime->Register(new TPartitionScaleRequest(
        "topic", "/Root/topic", "/Root", 1, 2, {}, {}, {}, tc.Edge
    ));
    tc.Runtime->EnableScheduleForActor(actorId);

    TActorId pipeActor;
    auto prev = tc.Runtime->SetRegistrationObserverFunc(
        [&](TTestActorRuntimeBase& runtime, const TActorId& parentId, const TActorId& id) {
            runtime.EnableScheduleForActor(id);
            if (parentId == actorId) {
                pipeActor = id;
            }
        }
    );
    Y_UNUSED(prev);
    DispatchFor(tc);

    auto status = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(
        TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress
    );
    status->Record.SetSchemeShardTabletId(999);
    status->Record.SetTxId(42);
    tc.Runtime->Send(new IEventHandle(actorId, tc.Edge, status.Release()));
    DispatchFor(tc);
    UNIT_ASSERT(pipeActor);

    tc.Runtime->Send(new IEventHandle(
        actorId,
        tc.Edge,
        new TEvTabletPipe::TEvClientConnected(
            999, NKikimrProto::ERROR, pipeActor, TActorId(1, 2, 3, 4), true, false, 1
        )
    ));

    auto done = tc.Runtime->GrabEdgeEvent<TPartitionScaleRequest::TEvPartitionScaleRequestDone>(TDuration::Seconds(10));
    UNIT_ASSERT(done);
    UNIT_ASSERT_EQUAL(
        done->Status,
        TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ProxyShardNotAvailable
    );
}

Y_UNIT_TEST(ExecInProgressNotifyCompletionSendsExecComplete) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    DropScaleRequestNoise(tc);

    auto actorId = tc.Runtime->Register(new TPartitionScaleRequest(
        "topic", "/Root/topic", "/Root", 1, 2, {}, {}, {}, tc.Edge
    ));
    tc.Runtime->EnableScheduleForActor(actorId);

    TActorId pipeActor;
    tc.Runtime->SetRegistrationObserverFunc(
        [&](TTestActorRuntimeBase& runtime, const TActorId& parentId, const TActorId& id) {
            runtime.EnableScheduleForActor(id);
            if (parentId == actorId) {
                pipeActor = id;
            }
        }
    );
    DispatchFor(tc);

    auto status = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(
        TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress
    );
    status->Record.SetSchemeShardTabletId(999);
    status->Record.SetTxId(42);
    tc.Runtime->Send(new IEventHandle(actorId, tc.Edge, status.Release()));
    DispatchFor(tc);
    UNIT_ASSERT(pipeActor);

    tc.Runtime->Send(new IEventHandle(
        actorId,
        tc.Edge,
        new TEvTabletPipe::TEvClientConnected(
            999, NKikimrProto::OK, pipeActor, TActorId(1, 2, 3, 4), true, false, 1
        )
    ));
    DispatchFor(tc);

    auto early = tc.Runtime->GrabEdgeEvent<TPartitionScaleRequest::TEvPartitionScaleRequestDone>(
        TDuration::MilliSeconds(50)
    );
    UNIT_ASSERT_C(!early, "Successful pipe connect must wait for tx completion");

    tc.Runtime->Send(new IEventHandle(
        actorId,
        tc.Edge,
        new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult(42)
    ));

    auto done = tc.Runtime->GrabEdgeEvent<TPartitionScaleRequest::TEvPartitionScaleRequestDone>(TDuration::Seconds(10));
    UNIT_ASSERT(done);
    UNIT_ASSERT_EQUAL(
        done->Status,
        TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete
    );
}

Y_UNIT_TEST(OurPipeDestroyedRepliesUnavailable) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    DropScaleRequestNoise(tc);

    auto actorId = tc.Runtime->Register(new TPartitionScaleRequest(
        "topic", "/Root/topic", "/Root", 1, 2, {}, {}, {}, tc.Edge
    ));
    tc.Runtime->EnableScheduleForActor(actorId);

    TActorId pipeActor;
    tc.Runtime->SetRegistrationObserverFunc(
        [&](TTestActorRuntimeBase& runtime, const TActorId& parentId, const TActorId& id) {
            runtime.EnableScheduleForActor(id);
            if (parentId == actorId) {
                pipeActor = id;
            }
        }
    );
    DispatchFor(tc);

    auto status = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(
        TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress
    );
    status->Record.SetSchemeShardTabletId(999);
    status->Record.SetTxId(42);
    tc.Runtime->Send(new IEventHandle(actorId, tc.Edge, status.Release()));
    DispatchFor(tc);
    UNIT_ASSERT(pipeActor);

    tc.Runtime->Send(new IEventHandle(
        actorId,
        tc.Edge,
        new TEvTabletPipe::TEvClientDestroyed(999, pipeActor, TActorId(1, 2, 3, 4))
    ));

    auto done = tc.Runtime->GrabEdgeEvent<TPartitionScaleRequest::TEvPartitionScaleRequestDone>(TDuration::Seconds(10));
    UNIT_ASSERT(done);
    UNIT_ASSERT_EQUAL(
        done->Status,
        TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ProxyShardNotAvailable
    );
}

Y_UNIT_TEST(ForeignPipeConnectedIsIgnored) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    DropScaleRequestNoise(tc);

    auto actorId = tc.Runtime->Register(new TPartitionScaleRequest(
        "topic", "/Root/topic", "/Root", 1, 2, {}, {}, {}, tc.Edge
    ));
    tc.Runtime->EnableScheduleForActor(actorId);
    DispatchFor(tc);

    tc.Runtime->Send(new IEventHandle(
        actorId,
        tc.Edge,
        new TEvTabletPipe::TEvClientConnected(
            1, NKikimrProto::ERROR, TActorId(1, 1, 1, 1), TActorId(1, 1, 2, 1), true, false, 1
        )
    ));

    auto early = tc.Runtime->GrabEdgeEvent<TPartitionScaleRequest::TEvPartitionScaleRequestDone>(
        TDuration::MilliSeconds(200)
    );
    UNIT_ASSERT_C(!early, "ClientConnected for an unknown pipe must be ignored");

    auto err = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(
        TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecError
    );
    err->Record.AddIssues()->set_message("denied");
    tc.Runtime->Send(new IEventHandle(actorId, tc.Edge, err.Release()));

    auto done = tc.Runtime->GrabEdgeEvent<TPartitionScaleRequest::TEvPartitionScaleRequestDone>(TDuration::Seconds(10));
    UNIT_ASSERT(done);
}

} // Y_UNIT_TEST_SUITE(TPqrbScaleRequest)

class TControllableMirrorFactory : public IPersQueueMirrorReaderFactory {
public:
    mutable ui32 DescribeCalls = 0;
    mutable ui32 CredCalls = 0;
    bool ThrowCredentials = false;
    bool ImmediateCredentials = true;
    mutable std::vector<NThreading::TPromise<NYdb::NTopic::TDescribeTopicResult>> DescribePromises;
    mutable std::vector<NThreading::TPromise<NYdb::TCredentialsProviderFactoryPtr>> CredPromises;
    mutable std::vector<TString> CredTokens;
    mutable NYdb::TCredentialsProviderFactoryPtr LastDescribeCredentials;
    mutable TString LastDescribeTopic;
    mutable NKikimrPQ::TMirrorPartitionConfig LastDescribeConfig;

    NThreading::TFuture<NYdb::TCredentialsProviderFactoryPtr> GetCredentialsProviderImpl(
        const NKikimrPQ::TMirrorPartitionConfig::TCredentials& cred
    ) const override {
        CredTokens.push_back(TString{cred.GetOauthToken()});
        ++CredCalls;
        if (ThrowCredentials) {
            ythrow yexception() << "cred-fail";
        }
        if (ImmediateCredentials) {
            return NThreading::MakeFuture(NYdb::CreateInsecureCredentialsProviderFactory());
        }
        auto promise = NThreading::NewPromise<NYdb::TCredentialsProviderFactoryPtr>();
        CredPromises.push_back(promise);
        return promise.GetFuture();
    }

    std::shared_ptr<NYdb::NTopic::IReadSession> GetReadSession(
        const NKikimrPQ::TMirrorPartitionConfig&,
        ui32,
        std::shared_ptr<NYdb::ICredentialsProviderFactory>,
        ui64,
        TMaybe<TLog>
    ) const override {
        return nullptr;
    }

    NThreading::TFuture<NYdb::NTopic::TDescribeTopicResult> GetTopicDescription(
        const NKikimrPQ::TMirrorPartitionConfig& config,
        std::shared_ptr<NYdb::ICredentialsProviderFactory> credentialsProviderFactory
    ) const override {
        LastDescribeCredentials = credentialsProviderFactory;
        LastDescribeTopic = config.GetTopic();
        LastDescribeConfig = config;
        ++DescribeCalls;
        auto promise = NThreading::NewPromise<NYdb::NTopic::TDescribeTopicResult>();
        DescribePromises.push_back(promise);
        return promise.GetFuture();
    }

    NThreading::TFuture<NYdb::TStatus> CommitOffset(
        const NKikimrPQ::TMirrorPartitionConfig&,
        std::shared_ptr<NYdb::ICredentialsProviderFactory>,
        ui32,
        ui64
    ) const override {
        return NThreading::MakeFuture(NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues()));
    }
};

NKikimrPQ::TMirrorPartitionConfig MakeMirrorConfig(const TString& topic = "src-topic") {
    NKikimrPQ::TMirrorPartitionConfig config;
    config.SetEndpoint("src");
    config.SetEndpointPort(2135);
    config.SetTopic(topic);
    return config;
}

TActorId StartDescriber(
    TTestContext& tc,
    TControllableMirrorFactory& factory,
    const NKikimrPQ::TMirrorPartitionConfig& config,
    const TString& database = {},
    const TString& topicPath = {}
) {
    tc.Runtime->GetAppData(0).PersQueueMirrorReaderFactory = &factory;
    auto describer = tc.Runtime->Register(CreateMirrorDescriber(1, tc.Edge, "topic", config, database, topicPath));
    tc.Runtime->EnableScheduleForActor(describer);
    DispatchFor(tc);
    DispatchFor(tc);
    return describer;
}

void FireDescribeWakeup(TTestContext& tc, TDuration delay = TDuration::Seconds(1)) {
    tc.Runtime->ResetScheduledCount();
    tc.Runtime->AdvanceCurrentTime(delay);
    DispatchFor(tc);
}

struct TSecretDescriberEnv {
    using TEvResolveSecret = NSecret::TDescribeSchemaSecretsService::TEvResolveSecret;

    TControllableMirrorFactory Factory;
    THolder<TEvTxProxySchemeCache::TEvNavigateKeySet> Navigation;
    TActorId NavigationSender;
    size_t NavigationCount = 0;
    TActorId SecretService;
    THolder<TEvResolveSecret> SecretRequest;
    NKikimrPQ::TMirrorPartitionConfig Config = MakeMirrorConfig();
    TTestContext Context;

    TSecretDescriberEnv() {
        Context.Prepare();
        Context.Runtime->SetScheduledLimit(10000);
        PQTabletPrepare({}, {}, Context);
        Context.Runtime->GetAppData(0).PersQueueMirrorReaderFactory = &Factory;
        Context.Runtime->GetAppData(0).FeatureFlags.SetEnableMirroredTopicSplitMerge(true);
        Context.Runtime->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);
        Context.Runtime->RegisterService(MakeSchemeCacheID(), Context.Runtime->AllocateEdgeActor());
        SecretService = Context.Runtime->AllocateEdgeActor();
        Context.Runtime->RegisterService(
            NSecret::MakeDescribeSchemaSecretServiceId(Context.Runtime->GetNodeId(0)), SecretService);
        Context.Runtime->SetObserverFunc([this](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvPQ::TEvInitCredentials::EventType) {
                Context.Runtime->EnableScheduleForActor(ev->Recipient);
            }
            if (ev->GetTypeRewrite() == TEvTxProxySchemeCache::TEvNavigateKeySet::EventType) {
                ++NavigationCount;
                NavigationSender = ev->Sender;
                Navigation = ev->Release<TEvTxProxySchemeCache::TEvNavigateKeySet>();
                return TTestActorRuntimeBase::EEventAction::DROP;
            }
            return TTestActorRuntimeBase::EEventAction::PROCESS;
        });
        Config.MutableCredentials()->SetOauthTokenSecretName("/Root/describe-secret");
        UpdateTopicPath("dst-topic");
    }

    void UpdateTopicPath(const TString& topic) {
        const auto expectedNavigations = NavigationCount + 1;
        Navigation = nullptr;
        SendBalancerUpdate(Context, {
            .Partitions = {{0, {Context.TabletId, 1}}},
            .Strategy = NKikimrPQ::TPQTabletConfig::CAN_SPLIT,
            .Path = "/Root/" + topic,
            .Database = "/Root",
            .MirrorFrom = Config,
        });
        Context.Runtime->WaitFor("mirror topic owner lookup", [&] { return bool(Navigation); }, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(NavigationCount, expectedNavigations);
        UNIT_ASSERT_VALUES_EQUAL(Navigation->Request->ResultSet.at(0).Path, (TVector<TString>{"Root", topic}));
    }

    void ResolveOwner() {
        UNIT_ASSERT(Navigation);
        UNIT_ASSERT_VALUES_EQUAL(Navigation->Request->DatabaseName, "/Root");
        auto response = MakeHolder<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(Navigation->Request.Release());
        auto& entry = response->Request->ResultSet.at(0);
        entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
        entry.SecurityObject = MakeIntrusive<TSecurityObject>("topic-owner@builtin", TString(), false);
        Context.Runtime->Send(new IEventHandle(NavigationSender, MakeSchemeCacheID(), response.Release()));
        auto request = Context.Runtime->GrabEdgeEvent<TEvResolveSecret>(SecretService, TDuration::Seconds(5));
        UNIT_ASSERT(request);
        SecretRequest = request->Get()->MakeCopy();
        UNIT_ASSERT_VALUES_EQUAL(SecretRequest->Database, "/Root");
        UNIT_ASSERT_VALUES_EQUAL(SecretRequest->SecretNames.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(SecretRequest->SecretNames.front(), "/Root/describe-secret");
        UNIT_ASSERT(SecretRequest->UserToken);
        UNIT_ASSERT_VALUES_EQUAL(SecretRequest->UserToken->GetUserSID(), "topic-owner@builtin");
    }

    void ResolveSecretAndExpectDescription(const TString& value) {
        SecretRequest->Promise.SetValue(NKqp::TEvDescribeSecretsResponse::TDescription({value}));
        for (size_t i = 0; i < 100 && Factory.CredCalls == 0; ++i) {
            DispatchFor(Context);
        }
        UNIT_ASSERT_VALUES_EQUAL(Factory.CredCalls, 1u);
        UNIT_ASSERT_VALUES_EQUAL(Factory.CredTokens.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(Factory.CredTokens.front(), value);
        Context.Runtime->WaitFor("mirror description", [&] { return Factory.DescribeCalls != 0; }, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(Factory.DescribeCalls, 1u);
        UNIT_ASSERT_VALUES_EQUAL(Factory.LastDescribeConfig.GetCredentials().SerializeAsString(),
            Config.GetCredentials().SerializeAsString());
    }
};

Y_UNIT_TEST_SUITE(TPqrbMirrorDescriber) {

Y_UNIT_TEST(ConfigChangeDuringInflightDescribeDoesNotStuck) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    TControllableMirrorFactory factory;
    auto describer = StartDescriber(tc, factory, MakeMirrorConfig());
    FireDescribeWakeup(tc);
    UNIT_ASSERT_VALUES_EQUAL(factory.DescribeCalls, 1u);
    UNIT_ASSERT_VALUES_EQUAL(factory.DescribePromises.size(), 1u);

    NKikimrPQ::TPQTabletConfig newConfig;
    newConfig.MutablePartitionConfig()->MutableMirrorFrom()->CopyFrom(MakeMirrorConfig("src-topic-2"));
    tc.Runtime->Send(new IEventHandle(
        describer,
        tc.Edge,
        new TEvPQ::TEvChangePartitionConfig(nullptr, newConfig)
    ));
    DispatchFor(tc);

    factory.DescribePromises[0].SetValue(NYdb::NTopic::TDescribeTopicResult(
        NYdb::TStatus(NYdb::EStatus::UNAVAILABLE, NYdb::NIssue::TIssues()),
        Ydb::Topic::DescribeTopicResult{}
    ));
    DispatchFor(tc);

    FireDescribeWakeup(tc);
    UNIT_ASSERT_GT_C(factory.DescribeCalls, 1u, "Mirror describer must start a new describe after config change");
}

Y_UNIT_TEST(ConfigChangeDuringInflightCredentialsIgnoresStaleReply) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    TControllableMirrorFactory factory;
    factory.ImmediateCredentials = false;

    auto oldMirror = MakeMirrorConfig("src-topic");
    oldMirror.MutableCredentials()->SetOauthToken("old-token");
    auto describer = StartDescriber(tc, factory, oldMirror);
    UNIT_ASSERT_VALUES_EQUAL(factory.CredCalls, 1u);
    UNIT_ASSERT_VALUES_EQUAL(factory.CredPromises.size(), 1u);

    NKikimrPQ::TPQTabletConfig newTabletConfig;
    auto newMirror = MakeMirrorConfig("src-topic-2");
    newMirror.MutableCredentials()->SetOauthToken("new-token");
    newTabletConfig.MutablePartitionConfig()->MutableMirrorFrom()->CopyFrom(newMirror);
    tc.Runtime->Send(new IEventHandle(
        describer,
        tc.Edge,
        new TEvPQ::TEvChangePartitionConfig(nullptr, newTabletConfig)
    ));
    DispatchFor(tc);

    UNIT_ASSERT_VALUES_EQUAL(factory.CredCalls, 2u);
    UNIT_ASSERT_VALUES_EQUAL(factory.CredPromises.size(), 2u);
    UNIT_ASSERT_VALUES_EQUAL(factory.CredTokens[0], "old-token");
    UNIT_ASSERT_VALUES_EQUAL(factory.CredTokens[1], "new-token");

    auto oldCreds = NYdb::CreateInsecureCredentialsProviderFactory();
    auto newCreds = NYdb::CreateInsecureCredentialsProviderFactory();
    factory.CredPromises[0].SetValue(oldCreds);
    DispatchFor(tc);
    factory.CredPromises[1].SetValue(newCreds);
    DispatchFor(tc);

    FireDescribeWakeup(tc);
    UNIT_ASSERT_VALUES_EQUAL(factory.DescribeCalls, 1u);
    UNIT_ASSERT_VALUES_EQUAL(factory.LastDescribeTopic, "src-topic-2");
    UNIT_ASSERT_C(
        factory.LastDescribeCredentials == newCreds,
        "Stale credentials from the previous MirrorFrom config must not be used after a config change"
    );
}

Y_UNIT_TEST(EqualConfigChangeIsIgnored) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    TControllableMirrorFactory factory;
    auto describer = StartDescriber(tc, factory, MakeMirrorConfig());
    FireDescribeWakeup(tc);
    UNIT_ASSERT_VALUES_EQUAL(factory.DescribeCalls, 1u);

    NKikimrPQ::TPQTabletConfig sameConfig;
    sameConfig.MutablePartitionConfig()->MutableMirrorFrom()->CopyFrom(MakeMirrorConfig());
    tc.Runtime->Send(new IEventHandle(
        describer,
        tc.Edge,
        new TEvPQ::TEvChangePartitionConfig(nullptr, sameConfig)
    ));
    DispatchFor(tc);

    UNIT_ASSERT_VALUES_EQUAL(factory.DescribeCalls, 1u);
}

Y_UNIT_TEST(SuccessfulDescribeIsForwardedToTablet) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    TControllableMirrorFactory factory;
    StartDescriber(tc, factory, MakeMirrorConfig());
    FireDescribeWakeup(tc);
    UNIT_ASSERT_VALUES_EQUAL(factory.DescribePromises.size(), 1u);

    Ydb::Topic::DescribeTopicResult proto;
    auto* part = proto.add_partitions();
    part->set_partition_id(0);
    part->set_active(true);
    factory.DescribePromises[0].SetValue(NYdb::NTopic::TDescribeTopicResult(
        NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues()),
        std::move(proto)
    ));

    auto forwarded = tc.Runtime->GrabEdgeEvent<TEvPQ::TEvMirrorTopicDescription>(TDuration::Seconds(10));
    UNIT_ASSERT(forwarded);
    UNIT_ASSERT(forwarded->Description.has_value());
    UNIT_ASSERT(forwarded->Description->IsSuccess());
}

Y_UNIT_TEST(FailedDescribeRetriesAndSecondWakeupIsInflight) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    TControllableMirrorFactory factory;
    auto describer = StartDescriber(tc, factory, MakeMirrorConfig());
    FireDescribeWakeup(tc);
    UNIT_ASSERT_VALUES_EQUAL(factory.DescribeCalls, 1u);

    factory.DescribePromises[0].SetValue(NYdb::NTopic::TDescribeTopicResult(
        NYdb::TStatus(NYdb::EStatus::UNAVAILABLE, NYdb::NIssue::TIssues()),
        Ydb::Topic::DescribeTopicResult{}
    ));
    DispatchFor(tc);

    FireDescribeWakeup(tc, TDuration::Seconds(3));
    UNIT_ASSERT_VALUES_EQUAL(factory.DescribeCalls, 2u);

    tc.Runtime->Send(new IEventHandle(describer, tc.Edge, new TEvents::TEvWakeup()));
    DispatchFor(tc);
    UNIT_ASSERT_VALUES_EQUAL_C(factory.DescribeCalls, 2u, "Second wakeup must be ignored while describe is inflight");

    factory.DescribePromises[1].SetException(std::make_exception_ptr(std::runtime_error("describe-boom")));
    DispatchFor(tc);
}

Y_UNIT_TEST(SuccessfulDescribeReschedulesAfterMaxTimeout) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    TControllableMirrorFactory factory;
    StartDescriber(tc, factory, MakeMirrorConfig());
    FireDescribeWakeup(tc);
    UNIT_ASSERT_VALUES_EQUAL(factory.DescribePromises.size(), 1u);

    Ydb::Topic::DescribeTopicResult proto;
    proto.add_partitions()->set_partition_id(0);
    factory.DescribePromises[0].SetValue(NYdb::NTopic::TDescribeTopicResult(
        NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues()),
        std::move(proto)
    ));
    UNIT_ASSERT(tc.Runtime->GrabEdgeEvent<TEvPQ::TEvMirrorTopicDescription>(TDuration::Seconds(10)));

    FireDescribeWakeup(tc, TDuration::Seconds(241));
    UNIT_ASSERT_VALUES_EQUAL(factory.DescribeCalls, 2u);
}

Y_UNIT_TEST(StaleDescribeIsIgnored) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    TControllableMirrorFactory factory;
    auto describer = StartDescriber(tc, factory, MakeMirrorConfig());

    tc.Runtime->Send(new IEventHandle(
        describer,
        describer,
        new TEvPQ::TEvMirrorTopicDescription(TString("stale")),
        0,
        /*cookie=*/0
    ));
    DispatchFor(tc);

    FireDescribeWakeup(tc);
    UNIT_ASSERT_VALUES_EQUAL(factory.DescribeCalls, 1u);
}

Y_UNIT_TEST(CredentialsErrorRetriesThenSucceeds) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    TControllableMirrorFactory factory;
    factory.ThrowCredentials = true;
    auto describer = StartDescriber(tc, factory, MakeMirrorConfig());
    UNIT_ASSERT_VALUES_EQUAL(factory.CredCalls, 1u);
    UNIT_ASSERT_VALUES_EQUAL(factory.DescribeCalls, 0u);

    factory.ThrowCredentials = false;
    tc.Runtime->ResetScheduledCount();
    tc.Runtime->AdvanceCurrentTime(TDuration::Seconds(1));
    DispatchFor(tc);
    UNIT_ASSERT_GT(factory.CredCalls, 1u);

    FireDescribeWakeup(tc);
    UNIT_ASSERT_GT(factory.DescribeCalls, 0u);
    Y_UNUSED(describer);
}

Y_UNIT_TEST(DuplicateInitCredentialsIsIgnoredWhileInflight) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    TControllableMirrorFactory factory;
    factory.ImmediateCredentials = false;
    auto describer = StartDescriber(tc, factory, MakeMirrorConfig());
    UNIT_ASSERT_VALUES_EQUAL(factory.CredCalls, 1u);

    tc.Runtime->Send(new IEventHandle(describer, tc.Edge, new TEvPQ::TEvInitCredentials()));
    DispatchFor(tc);
    UNIT_ASSERT_VALUES_EQUAL(factory.CredCalls, 1u);

    factory.CredPromises[0].SetValue(NYdb::CreateInsecureCredentialsProviderFactory());
    DispatchFor(tc);
    FireDescribeWakeup(tc);
    UNIT_ASSERT_VALUES_EQUAL(factory.DescribeCalls, 1u);
}

Y_UNIT_TEST(SecretCredentialsAreResolvedForDescribeWithoutPersistingValue) {
    TSecretDescriberEnv env;
    env.UpdateTopicPath("updated-topic");
    env.ResolveOwner();
    env.ResolveSecretAndExpectDescription("resolved-oauth");
}

Y_UNIT_TEST(UnknownEventsAndPoisonPill) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    TControllableMirrorFactory factory;
    factory.ImmediateCredentials = false;
    auto describer = StartDescriber(tc, factory, MakeMirrorConfig());

    tc.Runtime->Send(new IEventHandle(describer, tc.Edge, new TEvents::TEvWakeup()));
    DispatchFor(tc);

    tc.Runtime->Send(new IEventHandle(describer, tc.Edge, new TEvents::TEvPoisonPill()));
    DispatchFor(tc);

    factory.CredPromises[0].SetValue(NYdb::CreateInsecureCredentialsProviderFactory());
    DispatchFor(tc);
    UNIT_ASSERT_VALUES_EQUAL(factory.DescribeCalls, 0u);
}

} // Y_UNIT_TEST_SUITE(TPqrbMirrorDescriber)

} // namespace NKikimr::NPQ
