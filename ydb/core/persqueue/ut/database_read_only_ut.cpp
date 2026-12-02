#include <ydb/core/keyvalue/keyvalue_events.h>
#include <ydb/core/persqueue/ut/common/pq_ut_common.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/persqueue/common/key.h>
#include <ydb/core/persqueue/public/pqdata_transaction_compat.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <library/cpp/testing/unittest/registar.h>
#include <ydb/library/testlib/helpers.h>

namespace NKikimr::NPQ {
namespace {

void Prepare(TTestContext& context, const TTabletPreparationParameters& parameters,
    TConstArrayRef<TConsumerPreparationParameters> consumers = {}, bool cdc = false, bool asyncReplication = false)
{
    auto identity = context.Runtime->AddObserver<TEvPersQueue::TEvProposeTransaction>([&](auto& ev) {
        if (ev->Get()->GetRecord().HasConfig()) {
            auto* id = ev->Get()->MutableRecord()->MutableConfig()->MutableTabletConfig()->MutableId();
            id->SetOwnerId(100);
            id->SetId(7);
            auto* identity = ev->Get()->MutableRecord()->MutableConfig()->MutableTabletConfig()->MutableDatabaseIdentity();
            identity->SetSchemeShardId(100);
            identity->SetDomainPathId(1);
            identity->SetTopicPathId(7);
            identity->SetDatabasePath("/Root/PQ");
            identity->SetCdcTopic(cdc);
            identity->SetAsyncReplication(asyncReplication);
        }
    });
    PQTabletPrepare(parameters, consumers, *context.Runtime, context.TabletId, context.Edge,
        context.NextPqConfigTxId++, context.NextPqConfigPlanStep++);
}

NKikimrPQ::TDatabaseReadOnlyResult SetReadOnly(TTestContext& context, ui64 epoch,
    bool readOnly, bool cdc = false, bool asyncReplication = false, ui64 topicId = 7, ui64 schemeShard = 100)
{
    auto request = MakeHolder<TEvPersQueue::TEvDatabaseReadOnly>();
    request->Record.SetEpoch(epoch);
    request->Record.SetReadOnly(readOnly);
    request->Record.SetSchemeShardId(schemeShard);
    request->Record.SetDomainPathId(1);
    request->Record.SetDatabasePath("/Root/PQ");
    request->Record.SetTopicPathId(topicId);
    request->Record.SetCdcTopic(cdc);
    request->Record.SetAsyncReplication(asyncReplication);
    context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
    return context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvDatabaseReadOnlyResult>(context.Edge)->Get()->Record;
}

void WaitReadOnly(TTestContext& context, ui64 epoch, bool readOnly,
    bool cdc = false, bool asyncReplication = false)
{
    for (size_t attempt = 0; attempt < 300; ++attempt) {
        const auto result = SetReadOnly(context, epoch, readOnly, cdc, asyncReplication);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), ui32(Ydb::StatusIds::SUCCESS), result.ShortDebugString());
        if (result.GetReady()) {
            return;
        }
        context.Runtime->SimulateSleep(TDuration::MilliSeconds(10));
    }
    UNIT_FAIL("PQ DATA_READ_ONLY did not complete");
}

NKikimrClient::TResponse WriteRejected(TTestContext& context, ui32 partition, bool fromCdc = false) {
    auto request = MakeHolder<TEvPersQueue::TEvRequest>();
    auto* part = request->Record.MutablePartitionRequest();
    part->SetPartition(partition);
    part->SetFromCdc(fromCdc);
    auto* write = part->AddCmdWrite();
    write->SetSourceId("producer");
    write->SetSeqNo(1);
    write->SetData("data");
    write->SetCreateTimeMS(1);
    context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
    return context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(context.Edge)->Get()->Record;
}

NKikimrClient::TResponse Commit(TTestContext& context, const TString& consumer, bool kafka = false) {
    auto request = MakeHolder<TEvPersQueue::TEvRequest>();
    auto* part = request->Record.MutablePartitionRequest();
    part->SetPartition(0);
    part->SetKafkaApi(kafka);
    auto* commit = part->MutableCmdSetClientOffset();
    commit->SetClientId(consumer);
    commit->SetOffset(1);
    context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
    return context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(context.Edge)->Get()->Record;
}

} // namespace

Y_UNIT_TEST_SUITE(PqDatabaseReadOnly) {
    Y_UNIT_TEST(FenceSurvivesRestartAndConfigChangeAndRejectsOldEpoch) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        Prepare(context, {.deleteTime = 10000, .partitions = 2});
        CmdWrite(0, "source", {{1, "before"}}, context);
        WaitReadOnly(context, 1, true);
        for (ui32 partition : {0u, 1u}) {
            UNIT_ASSERT_VALUES_EQUAL(WriteRejected(context, partition).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        }
        // A trusted-writer marker alone cannot bypass a fence on an ordinary topic.
        UNIT_ASSERT_VALUES_EQUAL(WriteRejected(context, 0, true).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        PQTabletRestart(context);
        WaitReadOnly(context, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        Prepare(context, {.deleteTime = 10000, .partitions = 2});
        UNIT_ASSERT_VALUES_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        WaitReadOnly(context, 2, false);
        UNIT_ASSERT_VALUES_EQUAL(SetReadOnly(context, 1, true).GetStatus(), ui32(Ydb::StatusIds::ABORTED));
        CmdWrite(0, "source", {{2, "after"}}, context);
    }

    Y_UNIT_TEST(WaitsForPreFenceWrite) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        Prepare(context, {.deleteTime = 10000, .partitions = 1});
        const auto owner = CmdSetOwner(0, context).first;
        NActors::TBlockEvents<TEvPQ::TEvProxyResponse> acknowledgements(*context.Runtime);
        WriteData(0, "source", {{1, "data"}}, context, owner, 0, -1);
        context.Runtime->WaitFor("write result", [&] { return !acknowledgements.empty(); });
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        context.Runtime->SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        acknowledgements.Stop().Unblock();
        context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(context.Edge);
        WaitReadOnly(context, 1, true);
    }

    Y_UNIT_TEST_QUAD(WaitsForWriteKvCommit, largeMessage, separateBlobs) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        Prepare(context, {.deleteTime = 10000, .partitions = 1, .lowWatermark = ui32(separateBlobs ? 512_KB : 6_MB)});
        const auto owner = CmdSetOwner(0, context).first;
        NActors::TBlockEvents<TEvKeyValue::TEvRequest> writes(*context.Runtime, [](const auto& event) {
            for (const auto& write : event->Get()->Record.GetCmdWrite()) {
                if (!write.GetKey().empty() && write.GetKey()[0] == TKeyPrefix::TypeData) {
                    return true;
                }
            }
            return false;
        });
        const TString payload(largeMessage ? 600 * 1024 : 16, 'x');
        WriteData(0, "source", {{1, payload}}, context, owner, 0, -1);
        context.Runtime->WaitFor("data KV write", [&] { return !writes.empty(); });
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        context.Runtime->SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        writes.Stop().Unblock();
        context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(context.Edge);
        WaitReadOnly(context, 1, true);
        PQTabletRestart(context);
        WaitReadOnly(context, 1, true);
        WaitReadOnly(context, 2, false);
        CmdWrite(0, "source", {{2, "after"}}, context);
    }

    Y_UNIT_TEST(DoesNotAcknowledgeFenceBeforeStateKvCommit) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        Prepare(context, {.deleteTime = 10000, .partitions = 1});
        NActors::TBlockEvents<TEvKeyValue::TEvRequest> state(*context.Runtime, [](const auto& event) {
            for (const auto& write : event->Get()->Record.GetCmdWrite()) {
                if (write.GetKey() == "_database_read_only") {
                    return true;
                }
            }
            return false;
        });
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        context.Runtime->WaitFor("fence KV write", [&] { return !state.empty(); });
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        UNIT_ASSERT_VALUES_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        state.Stop().Unblock();
        WaitReadOnly(context, 1, true);
    }

    Y_UNIT_TEST(MissingTrustedIdentityCannotBeClaimedByFirstFreeze) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PQTabletPrepare({.deleteTime = 10000, .partitions = 1}, {}, context);
        const auto pending = SetReadOnly(context, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(pending.GetStatus(), ui32(Ydb::StatusIds::SUCCESS));
        UNIT_ASSERT(!pending.GetReady());
        UNIT_ASSERT_STRING_CONTAINS(pending.GetIssue(), "Resolving legacy PQ topic identity");
        CmdWrite(0, "source", {{1, "still writable"}}, context);
    }

    Y_UNIT_TEST(NoOpOpenDoesNotInterruptWritersWhileItsEpochIsPersisted) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        Prepare(context, {.deleteTime = 10000, .partitions = 1});
        CmdWrite(0, "source", {{1, "before"}}, context);
        NActors::TBlockEvents<TEvKeyValue::TEvRequest> state(*context.Runtime, [](const auto& event) {
            for (const auto& write : event->Get()->Record.GetCmdWrite()) {
                if (write.GetKey() == "_database_read_only") {
                    return true;
                }
            }
            return false;
        });
        UNIT_ASSERT(!SetReadOnly(context, 1, false).GetReady());
        context.Runtime->WaitFor("OPEN epoch KV write", [&] { return !state.empty(); });
        CmdWrite(0, "source", {{2, "during no-op OPEN"}}, context);
        state.Stop().Unblock();
        WaitReadOnly(context, 1, false);
        PQTabletRestart(context);
        WaitReadOnly(context, 1, false);
        CmdWrite(0, "source", {{3, "after restart"}}, context);
    }

    Y_UNIT_TEST(LegacyTopicUsesVerifiedSchemaIdentityAndPersistsOpenEpoch) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PQTabletPrepare({.deleteTime = 10000, .partitions = 1}, {}, context);
        context.Runtime->SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() != TEvTxProxySchemeCache::TEvNavigateKeySet::EventType) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }
            auto request = std::move(event->Get<TEvTxProxySchemeCache::TEvNavigateKeySet>()->Request);
            auto& entry = request->ResultSet.front();
            entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
            entry.DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(TPathId(100, 1), TPathId(100, 1));
            auto self = MakeIntrusive<NSchemeCache::TSchemeCacheNavigate::TDirEntryInfo>();
            self->Info.SetSchemeshardId(100);
            self->Info.SetPathId(7);
            entry.Self = self;
            auto topic = MakeIntrusive<NSchemeCache::TSchemeCacheNavigate::TPQGroupInfo>();
            topic->Description.AddPartitions()->SetTabletId(context.TabletId);
            entry.PQGroupInfo = topic;
            context.Runtime->Send(new IEventHandle(event->Sender, event->Recipient,
                new TEvTxProxySchemeCache::TEvNavigateKeySetResult(request.Release()), 0, event->Cookie));
            return TTestActorRuntime::EEventAction::DROP;
        });
        // Even a no-op OPEN must retain the epoch, otherwise an older delayed
        // FENCE could install itself after a later thaw or after a restart.
        WaitReadOnly(context, 2, false);
        PQTabletRestart(context);
        UNIT_ASSERT_VALUES_EQUAL(SetReadOnly(context, 1, true).GetStatus(), ui32(Ydb::StatusIds::ABORTED));
        WaitReadOnly(context, 3, true);
        UNIT_ASSERT_VALUES_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
    }

    Y_UNIT_TEST(AnEarlyClientErrorDoesNotHideAnUncommittedWrite) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        Prepare(context, {.deleteTime = 10000, .partitions = 1});
        const auto owner = CmdSetOwner(0, context).first;
        TActorId tablet;
        ui64 cookie = 0;
        auto requests = context.Runtime->AddObserver<TEvPQ::TEvWrite>([&](auto& ev) {
            tablet = ev->Sender;
            cookie = ev->Get()->Cookie;
        });
        NActors::TBlockEvents<TEvKeyValue::TEvRequest> writes(*context.Runtime, [](const auto& event) {
            for (const auto& write : event->Get()->Record.GetCmdWrite()) {
                if (!write.GetKey().empty() && write.GetKey()[0] == TKeyPrefix::TypeData) {
                    return true;
                }
            }
            return false;
        });
        WriteData(0, "source", {{1, "accepted"}}, context, owner, 0, -1);
        context.Runtime->WaitFor("uncommitted data", [&] { return !writes.empty(); });
        UNIT_ASSERT(cookie && tablet);
        context.Runtime->Send(new IEventHandle(tablet, context.Edge,
            new TEvPQ::TEvError(NPersQueue::NErrorCode::ERROR, "earlier batch part failed", cookie)));
        const auto failed = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(context.Edge);
        UNIT_ASSERT_VALUES_EQUAL(failed->Get()->Record.GetErrorCode(), NPersQueue::NErrorCode::ERROR);
        bool partitionPending = false;
        auto probes = context.Runtime->AddObserver<TEvPQ::TEvDatabaseReadOnlyDrainResult>([&](auto& ev) {
            partitionPending |= !ev->Get()->Ready;
        });
        for (ui32 attempt = 0; attempt < 100 && !partitionPending; ++attempt) {
            UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
            context.Runtime->SimulateSleep(TDuration::MilliSeconds(10));
        }
        UNIT_ASSERT_C(partitionPending, "Drain must observe the still uncommitted partition work");
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        writes.Stop().Unblock();
        WaitReadOnly(context, 1, true);
    }

    Y_UNIT_TEST(TransactionalOffsetsRequireNativeReplicationForceCommit) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        Prepare(context, {.deleteTime = 10000, .partitions = 1}, {
            {.Name = "reader"},
            {.Name = "replicator", .Type = NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION}});
        CmdWrite(0, "source", {{1, "data"}}, context);
        WaitReadOnly(context, 1, true);
        ui64 txId = 100000;
        auto propose = [&](const TString& consumer, bool force, bool kafka) {
            auto request = MakeHolder<TEvPersQueue::TEvProposeTransactionBuilder>();
            request->Record.SetTxId(++txId);
            ActorIdToProto(context.Edge, request->Record.MutableSourceActor());
            auto* data = request->Record.MutableData();
            data->SetImmediate(true);
            auto* operation = data->AddOperations();
            operation->SetPartitionId(0);
            if (kafka) {
                auto* read = operation->MutableRead()->MutableKafka();
                read->SetConsumer(consumer);
                read->SetCommitOffsetsEnd(1);
            } else {
                auto* read = operation->MutableRead()->MutableTopic();
                read->SetConsumer(consumer);
                read->SetCommitOffsetsBegin(0);
                read->SetCommitOffsetsEnd(1);
                read->SetForceCommit(force);
            }
            context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
            return context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(context.Edge)->Get()->Record;
        };
        UNIT_ASSERT_VALUES_EQUAL(propose("reader", true, false).GetStatus(), NKikimrPQ::TEvProposeTransactionResult::ABORTED);
        UNIT_ASSERT_VALUES_EQUAL(propose("replicator", false, false).GetStatus(), NKikimrPQ::TEvProposeTransactionResult::ABORTED);
        UNIT_ASSERT_VALUES_EQUAL(propose("replicator", true, true).GetStatus(), NKikimrPQ::TEvProposeTransactionResult::ABORTED);
        const auto allowed = propose("replicator", true, false);
        UNIT_ASSERT_VALUES_EQUAL_C(allowed.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE, allowed.ShortDebugString());
    }

    Y_UNIT_TEST(WaitsForImmediateOffsetTransactionKvCommit) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        Prepare(context, {.deleteTime = 10000, .partitions = 1}, {{.Name = "reader"}});
        CmdWrite(0, "source", {{1, "data"}}, context);
        NActors::TBlockEvents<TEvKeyValue::TEvRequest> writes(*context.Runtime, [](const auto& event) {
            for (const auto& write : event->Get()->Record.GetCmdWrite()) {
                if (!write.GetKey().empty() && write.GetKey()[0] == TKeyPrefix::TypeInfo) {
                    return true;
                }
            }
            return false;
        });
        auto request = MakeHolder<TEvPersQueue::TEvProposeTransactionBuilder>();
        request->Record.SetTxId(100000);
        ActorIdToProto(context.Edge, request->Record.MutableSourceActor());
        auto* data = request->Record.MutableData();
        data->SetImmediate(true);
        auto* operation = data->AddOperations();
        operation->SetPartitionId(0);
        auto* read = operation->MutableRead()->MutableTopic();
        read->SetConsumer("reader");
        read->SetCommitOffsetsBegin(0);
        read->SetCommitOffsetsEnd(1);
        context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        context.Runtime->WaitFor("offset KV write", [&] { return !writes.empty(); });
        bool partitionPending = false;
        auto probes = context.Runtime->AddObserver<TEvPQ::TEvDatabaseReadOnlyDrainResult>([&](auto& ev) {
            partitionPending |= !ev->Get()->Ready;
        });
        for (ui32 attempt = 0; attempt < 100 && !partitionPending; ++attempt) {
            UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
            context.Runtime->SimulateSleep(TDuration::MilliSeconds(10));
        }
        UNIT_ASSERT_C(partitionPending, "Immediate offset transaction was omitted from the drain");
        writes.Stop().Unblock();
        const auto committed = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(context.Edge);
        UNIT_ASSERT_VALUES_EQUAL(committed->Get()->Record.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE);
        WaitReadOnly(context, 1, true);
        PQTabletRestart(context);
        CmdGetOffset(0, "reader", 1, context);
    }

    Y_UNIT_TEST(MirrorerCanWriteAcrossOffsetGapsAfterFence) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        Prepare(context, {.deleteTime = 10000, .partitions = 1});
        CmdWrite(0, "source", {{1, "before"}}, context);
        WaitReadOnly(context, 1, true);
        auto mirrorer = context.Runtime->AddObserver<TEvPersQueue::TEvRequest>([](auto& ev) {
            if (ev->Get()->Record.GetPartitionRequest().CmdWriteSize()) {
                ev->Get()->FromMirrorer = true;
            }
        });
        CmdWrite(0, "source", {{2, "mirrored"}}, context, false, {}, false, "", -1, 100);
        WaitReadOnly(context, 1, true);
        PQTabletRestart(context);
        WaitReadOnly(context, 1, true);
        CmdWrite(0, "source", {{3, "mirrored after restart"}}, context, false, {}, false, "", -1, 200);
    }

    Y_UNIT_TEST(AnAcceptedTransactionCanBeCancelledAfterFenceAndRestart) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        Prepare(context, {.deleteTime = 10000, .partitions = 1}, {{.Name = "reader"}});
        CmdWrite(0, "source", {{1, "data"}}, context);
        auto propose = [&] {
            auto request = MakeHolder<TEvPersQueue::TEvProposeTransactionBuilder>();
            request->Record.SetTxId(100000);
            ActorIdToProto(context.Edge, request->Record.MutableSourceActor());
            auto* data = request->Record.MutableData();
            data->SetImmediate(false);
            data->AddSendingShards(context.TabletId);
            data->AddReceivingShards(context.TabletId);
            auto* operation = data->AddOperations();
            operation->SetPartitionId(0);
            auto* read = operation->MutableRead()->MutableTopic();
            read->SetConsumer("reader");
            read->SetCommitOffsetsBegin(0);
            read->SetCommitOffsetsEnd(1);
            context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
            const auto response = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(context.Edge);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        };
        propose();
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        PQTabletRestart(context);
        propose(); // A duplicate accepted proposal is not a new forbidden transaction.
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        auto cancel = MakeHolder<TEvDataShard::TEvCancelTransactionProposal>();
        cancel->Record.SetTxId(100000);
        context.Runtime->SendToPipe(context.TabletId, context.Edge, cancel.Release(), 0, GetPipeConfigWithRetries());
        WaitReadOnly(context, 1, true);
    }

    Y_UNIT_TEST(RejectsOtherDatabaseAndConflictingTarget) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        Prepare(context, {.deleteTime = 10000, .partitions = 1});
        auto malformed = MakeHolder<TEvPersQueue::TEvDatabaseReadOnly>();
        malformed->Record.SetEpoch(1);
        malformed->Record.SetSchemeShardId(100);
        malformed->Record.SetDomainPathId(1);
        malformed->Record.SetTopicPathId(7);
        malformed->Record.SetDatabasePath("/Root/PQ");
        // Missing target state must never deserialize into an OPEN command.
        context.Runtime->SendToPipe(context.TabletId, context.Edge, malformed.Release(), 0, GetPipeConfigWithRetries());
        const auto missingTarget = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvDatabaseReadOnlyResult>(context.Edge);
        UNIT_ASSERT_VALUES_EQUAL(missingTarget->Get()->Record.GetStatus(), ui32(Ydb::StatusIds::BAD_REQUEST));
        UNIT_ASSERT_VALUES_EQUAL(SetReadOnly(context, 1, true, false, false, 8).GetStatus(),
            ui32(Ydb::StatusIds::PRECONDITION_FAILED));
        UNIT_ASSERT_VALUES_EQUAL(SetReadOnly(context, 1, true, false, false, 7, 101).GetStatus(),
            ui32(Ydb::StatusIds::PRECONDITION_FAILED));
        CmdWrite(0, "source", {{1, "data"}}, context);
        WaitReadOnly(context, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(SetReadOnly(context, 1, false).GetStatus(), ui32(Ydb::StatusIds::ABORTED));
        WaitReadOnly(context, 2, false);
        CmdWrite(0, "source", {{2, "data"}}, context);
    }

    Y_UNIT_TEST_TWIN(OnlyTopicApiReplicationCommitsBypassFence, asyncReplication) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        Prepare(context, {.deleteTime = 10000, .partitions = 1}, {
            {.Name = "reader"},
            {.Name = "replicator", .Type = NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION}}, true, asyncReplication);
        CmdWrite(0, "source", {{1, "data"}}, context);
        WaitReadOnly(context, 1, true, true, asyncReplication);
        const auto ordinary = Commit(context, "reader");
        UNIT_ASSERT_VALUES_EQUAL_C(ordinary.GetErrorCode(), asyncReplication
            ? NPersQueue::NErrorCode::OK : NPersQueue::NErrorCode::PRECONDITION_FAILED, ordinary.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(Commit(context, "replicator").GetErrorCode(), NPersQueue::NErrorCode::OK);
        UNIT_ASSERT_VALUES_EQUAL(Commit(context, "replicator", true).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        // CDC delivery continues after PQ has fenced its client API.
        auto markCdc = context.Runtime->AddObserver<TEvPersQueue::TEvRequest>([](auto& ev) {
            if (ev->Get()->Record.GetPartitionRequest().CmdWriteSize()) {
                ev->Get()->Record.MutablePartitionRequest()->SetFromCdc(true);
            }
        });
        CmdWrite(0, "source", {{2, "cdc"}}, context);
        PQTabletRestart(context);
        WaitReadOnly(context, 1, true, true, asyncReplication);
        CmdWrite(0, "source", {{3, "cdc after restart"}}, context);
    }
}

} // namespace NKikimr::NPQ
