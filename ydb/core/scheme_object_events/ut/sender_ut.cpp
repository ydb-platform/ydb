#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/scheme_object_events/event_bus/sender.h>
#include <ydb/core/scheme_object_events/events/events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSchemeObjectEvents {

namespace {

class TSenderTestRuntime final : public NActors::TTestActorRuntimeBase {
public:
    TSenderTestRuntime() {
        SetScheduledEventFilter([](auto&&, auto&&, auto&&, auto&&) {
            return false;
        });
        InitNodes();
        AppendToLogSettings(
            NKikimrServices::EServiceKikimr_MIN,
            NKikimrServices::EServiceKikimr_MAX,
            NKikimrServices::EServiceKikimr_Name<NActors::NLog::EComponent>);
        IsInitialized = true;
    }
};

class TTopicSchemeCacheMock final : public NActors::TActor<TTopicSchemeCacheMock> {
public:
    explicit TTopicSchemeCacheMock(ui64 partitionTabletId)
        : TActor(&TTopicSchemeCacheMock::StateWork)
        , PartitionTabletId(partitionTabletId)
    {
    }

private:
    STRICT_STFUNC(StateWork,
        HFunc(TEvTxProxySchemeCache::TEvNavigateKeySet, HandleNavigate);
    )

    void HandleNavigate(
        TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr& ev,
        const NActors::TActorContext& ctx)
    {
        auto response = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        auto entry = ev->Get()->Request->ResultSet.front();
        entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
        entry.Kind = NSchemeCache::TSchemeCacheNavigate::KindTopic;

        auto pqInfo = MakeIntrusive<NSchemeCache::TSchemeCacheNavigate::TPQGroupInfo>();
        pqInfo->Kind = NSchemeCache::TSchemeCacheNavigate::KindTopic;
        auto* partition = pqInfo->Description.AddPartitions();
        partition->SetPartitionId(0);
        partition->SetTabletId(PartitionTabletId);
        entry.PQGroupInfo = pqInfo;

        response->ResultSet.push_back(std::move(entry));
        ctx.Send(ev->Sender, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(response.Release()), 0, ev->Cookie);
    }

    ui64 PartitionTabletId = 0;
};

struct TRecordedWrite {
    TString SourceId;
    i64 SeqNo = 0;
    TString RawData;
    i32 UncompressedSize = 0;
};

enum class EFakeWriterFailureMode {
    None,
    FailInit,
    DisconnectOnWrite,
};

class TFakePartitionWriter final : public NActors::TActorBootstrapped<TFakePartitionWriter> {
public:
    TFakePartitionWriter(
        const NActors::TActorId& client,
        std::optional<i64> initialSeqNo,
        EFakeWriterFailureMode failureMode,
        TVector<TRecordedWrite>& recordedWrites)
        : Client(client)
        , InitialSeqNo(initialSeqNo)
        , FailureMode(failureMode)
        , RecordedWrites(recordedWrites)
    {
    }

    void Bootstrap() {
        if (FailureMode == EFakeWriterFailureMode::FailInit) {
            NKikimrClient::TResponse errorResponse;
            Send(Client, new NPQ::TEvPartitionWriter::TEvInitResult(
                "session-1",
                "",
                "simulated init failure",
                std::move(errorResponse)));
            Become(&TFakePartitionWriter::StateWork);
            return;
        }

        NPQ::TEvPartitionWriter::TEvInitResult::TSourceIdInfo sourceIdInfo;
        sourceIdInfo.SetExplicit(true);
        if (InitialSeqNo.has_value()) {
            sourceIdInfo.SetSeqNo(*InitialSeqNo);
        }
        Send(Client, new NPQ::TEvPartitionWriter::TEvInitResult(
            "session-1",
            "",
            "owner-cookie-1",
            sourceIdInfo,
            Nothing()));
        Become(&TFakePartitionWriter::StateWork);
    }

private:
    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NPQ::TEvPartitionWriter::TEvWriteRequest, HandleWriteRequest);
            sFunc(NActors::TEvents::TEvPoisonPill, PassAway);
        }
    }

    void HandleWriteRequest(NPQ::TEvPartitionWriter::TEvWriteRequest::TPtr& ev) {
        if (FailureMode == EFakeWriterFailureMode::DisconnectOnWrite) {
            Send(Client, new NPQ::TEvPartitionWriter::TEvDisconnected(
                NPQ::TEvPartitionWriter::TEvWriteResponse::EErrorCode::PartitionDisconnected));
            return;
        }

        const auto& partitionRequest = ev->Get()->Record.GetPartitionRequest();
        UNIT_ASSERT_VALUES_EQUAL(partitionRequest.GetOwnerCookie(), "owner-cookie-1");
        UNIT_ASSERT_VALUES_EQUAL(partitionRequest.CmdWriteSize(), 1);

        const auto& cmdWrite = partitionRequest.GetCmdWrite(0);
        RecordedWrites.push_back(TRecordedWrite{
            .SourceId = cmdWrite.GetSourceId(),
            .SeqNo = cmdWrite.GetSeqNo(),
            .RawData = cmdWrite.GetData(),
            .UncompressedSize = cmdWrite.GetUncompressedSize(),
        });

        NKikimrClient::TResponse okResponse;
        auto* partitionResponse = okResponse.MutablePartitionResponse();
        partitionResponse->SetCookie(ev->Get()->GetCookie());
        auto* writeResult = partitionResponse->AddCmdWriteResult();
        writeResult->SetSeqNo(cmdWrite.GetSeqNo());
        Send(Client, new NPQ::TEvPartitionWriter::TEvWriteResponse(
            "session-1",
            "",
            std::move(okResponse)));
    }

    NActors::TActorId Client;
    std::optional<i64> InitialSeqNo;
    EFakeWriterFailureMode FailureMode = EFakeWriterFailureMode::None;
    TVector<TRecordedWrite>& RecordedWrites;
};

NKikimrSchemeObjectEvents::TEvent MakeSampleTableMovedEvent(ui64 eventId) {
    NKikimrSchemeObjectEvents::TEvent event;
    event.SetEventId(eventId);
    event.SetEventType(NKikimrSchemeObjectEvents::EVENT_TYPE_TABLE_MOVED);
    event.MutableEntity()->SetKind(NKikimrSchemeObjectEvents::ENTITY_KIND_TABLE);
    event.MutableEntity()->SetPath("/Root/t_new");
    event.MutableTableMoved()->SetSourcePath("/Root/t_old");
    event.MutableTableMoved()->SetTargetPath("/Root/t_new");
    return event;
}

}

Y_UNIT_TEST_SUITE(SchemeObjectEventsSender) {

Y_UNIT_TEST(ShouldResolveTopicWriteSerializedEventAndNotifyDelivered) {
    // given
    TSenderTestRuntime runtime;

    const ui64 expectedTabletId = 72075186224040001ULL;
    runtime.RegisterService(MakeSchemeCacheID(), runtime.Register(new TTopicSchemeCacheMock(expectedTabletId)));

    const NActors::TActorId ownerEdge = runtime.AllocateEdgeActor();
    TVector<TRecordedWrite> recordedWrites;
    ui64 observedTabletId = 0;

    const NActors::TActorId senderId = runtime.Register(CreateEventSender(TEventSenderConfig{
        .TopicPath = "/Root/.metadata/replication/events",
        .SourceId = "replication-source-1",
        .OwnerId = ownerEdge,
        .PartitionId = 0,
        .WriterFactory = [&](const NActors::TActorId& client,
                             ui64 tabletId,
                             ui32 partitionId,
                             const NPQ::TPartitionWriterOpts& opts)
        {
            observedTabletId = tabletId;
            UNIT_ASSERT_VALUES_EQUAL(partitionId, 0u);
            UNIT_ASSERT_VALUES_EQUAL(opts.TopicPath, "/Root/.metadata/replication/events");
            return new TFakePartitionWriter(client, 0, EFakeWriterFailureMode::None, recordedWrites);
        },
    }));

    // when
    runtime.Send(
        senderId,
        ownerEdge,
        new TEvSchemeObjectEvents::TEvEnqueue(1, MakeSampleTableMovedEvent(1)),
        0,
        true);
    auto delivered = runtime.GrabEdgeEvent<TEvSchemeObjectEvents::TEvDelivered>(ownerEdge);

    // then
    UNIT_ASSERT_VALUES_EQUAL(observedTabletId, expectedTabletId);
    UNIT_ASSERT_VALUES_EQUAL(delivered->Get()->SeqNo, 1u);
    UNIT_ASSERT_VALUES_EQUAL(recordedWrites.size(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(
        recordedWrites[0].SourceId,
        NPQ::NSourceIdEncoding::EncodeSimple("replication-source-1"));
    UNIT_ASSERT_VALUES_EQUAL(recordedWrites[0].SeqNo, 1);

    NKikimrPQClient::TDataChunk dataChunk;
    UNIT_ASSERT(dataChunk.ParseFromString(recordedWrites[0].RawData));
    UNIT_ASSERT_VALUES_EQUAL(dataChunk.GetCodec(), 0);
    UNIT_ASSERT_VALUES_EQUAL(recordedWrites[0].UncompressedSize, static_cast<i32>(dataChunk.GetData().size()));

    NKikimrSchemeObjectEvents::TEvent parsedEvent;
    UNIT_ASSERT(parsedEvent.ParseFromString(dataChunk.GetData()));
    UNIT_ASSERT_VALUES_EQUAL(parsedEvent.GetEventId(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(parsedEvent.GetTableMoved().GetSourcePath(), "/Root/t_old");
    UNIT_ASSERT_VALUES_EQUAL(parsedEvent.GetTableMoved().GetTargetPath(), "/Root/t_new");
}

Y_UNIT_TEST(ShouldSkipWriteAndAckImmediatelyWhenSeqNoAlreadyWritten) {
    // given
    TSenderTestRuntime runtime;
    runtime.RegisterService(MakeSchemeCacheID(), runtime.Register(new TTopicSchemeCacheMock(100)));

    const NActors::TActorId ownerEdge = runtime.AllocateEdgeActor();
    TVector<TRecordedWrite> recordedWrites;

    const NActors::TActorId senderId = runtime.Register(CreateEventSender(TEventSenderConfig{
        .TopicPath = "/Root/.metadata/replication/events",
        .SourceId = "replication-source-1",
        .OwnerId = ownerEdge,
        .WriterFactory = [&](const NActors::TActorId& client, ui64, ui32, const NPQ::TPartitionWriterOpts&) {
            return new TFakePartitionWriter(client, 5, EFakeWriterFailureMode::None, recordedWrites);
        },
    }));

    // when
    runtime.Send(
        senderId,
        ownerEdge,
        new TEvSchemeObjectEvents::TEvEnqueue(4, MakeSampleTableMovedEvent(4)),
        0,
        true);
    runtime.Send(
        senderId,
        ownerEdge,
        new TEvSchemeObjectEvents::TEvEnqueue(6, MakeSampleTableMovedEvent(6)),
        0,
        true);

    auto firstDelivered = runtime.GrabEdgeEvent<TEvSchemeObjectEvents::TEvDelivered>(ownerEdge);
    auto secondDelivered = runtime.GrabEdgeEvent<TEvSchemeObjectEvents::TEvDelivered>(ownerEdge);

    // then
    UNIT_ASSERT_VALUES_EQUAL(firstDelivered->Get()->SeqNo, 4u);
    UNIT_ASSERT_VALUES_EQUAL(secondDelivered->Get()->SeqNo, 6u);
    UNIT_ASSERT_VALUES_EQUAL(recordedWrites.size(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(recordedWrites[0].SeqNo, 6);
}

Y_UNIT_TEST(ShouldReconnectAndRetryPendingEventAfterWriterDisconnect) {
    // given
    TSenderTestRuntime runtime;
    runtime.RegisterService(MakeSchemeCacheID(), runtime.Register(new TTopicSchemeCacheMock(200)));

    const NActors::TActorId ownerEdge = runtime.AllocateEdgeActor();
    TVector<TRecordedWrite> recordedWrites;
    ui32 writerCreationCount = 0;

    const NActors::TActorId senderId = runtime.Register(CreateEventSender(TEventSenderConfig{
        .TopicPath = "/Root/.metadata/replication/events",
        .SourceId = "replication-source-1",
        .OwnerId = ownerEdge,
        .InitialRetryDelay = TDuration::MilliSeconds(10),
        .MaxRetryDelay = TDuration::MilliSeconds(50),
        .WriterFactory = [&](const NActors::TActorId& client, ui64, ui32, const NPQ::TPartitionWriterOpts&) {
            ++writerCreationCount;
            const auto failureMode = writerCreationCount == 1
                ? EFakeWriterFailureMode::DisconnectOnWrite
                : EFakeWriterFailureMode::None;
            return new TFakePartitionWriter(client, std::nullopt, failureMode, recordedWrites);
        },
    }));

    // when
    runtime.Send(
        senderId,
        ownerEdge,
        new TEvSchemeObjectEvents::TEvEnqueue(1, MakeSampleTableMovedEvent(1)),
        0,
        true);
    auto delivered = runtime.GrabEdgeEvent<TEvSchemeObjectEvents::TEvDelivered>(ownerEdge);

    // then
    UNIT_ASSERT_VALUES_EQUAL(writerCreationCount, 2u);
    UNIT_ASSERT_VALUES_EQUAL(delivered->Get()->SeqNo, 1u);
    UNIT_ASSERT_VALUES_EQUAL(recordedWrites.size(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(recordedWrites[0].SeqNo, 1);
}

Y_UNIT_TEST(ShouldReconnectAndDeliverAfterInitFailureAndStopOnPoisonPill) {
    // given
    TSenderTestRuntime runtime;
    runtime.RegisterService(MakeSchemeCacheID(), runtime.Register(new TTopicSchemeCacheMock(300)));

    const NActors::TActorId ownerEdge = runtime.AllocateEdgeActor();
    TVector<TRecordedWrite> recordedWrites;
    ui32 writerCreationCount = 0;

    const NActors::TActorId senderId = runtime.Register(CreateEventSender(TEventSenderConfig{
        .TopicPath = "/Root/.metadata/replication/events",
        .SourceId = "replication-source-1",
        .OwnerId = ownerEdge,
        .InitialRetryDelay = TDuration::MilliSeconds(10),
        .MaxRetryDelay = TDuration::MilliSeconds(50),
        .WriterFactory = [&](const NActors::TActorId& client, ui64, ui32, const NPQ::TPartitionWriterOpts&) {
            ++writerCreationCount;
            const auto failureMode = writerCreationCount == 1
                ? EFakeWriterFailureMode::FailInit
                : EFakeWriterFailureMode::None;
            return new TFakePartitionWriter(client, std::nullopt, failureMode, recordedWrites);
        },
    }));

    // when
    runtime.Send(
        senderId,
        ownerEdge,
        new TEvSchemeObjectEvents::TEvEnqueue(1, MakeSampleTableMovedEvent(1)),
        0,
        true);
    auto delivered = runtime.GrabEdgeEvent<TEvSchemeObjectEvents::TEvDelivered>(ownerEdge);

    runtime.Send(senderId, ownerEdge, new NActors::TEvents::TEvPoisonPill(), 0, true);
    NActors::TDispatchOptions waitForExit;
    waitForExit.CustomFinalCondition = [&]() {
        return runtime.FindActor(senderId) == nullptr;
    };
    runtime.DispatchEvents(waitForExit);

    // then
    UNIT_ASSERT_VALUES_EQUAL(writerCreationCount, 2u);
    UNIT_ASSERT_VALUES_EQUAL(delivered->Get()->SeqNo, 1u);
    UNIT_ASSERT_VALUES_EQUAL(recordedWrites.size(), 1u);
    UNIT_ASSERT(runtime.FindActor(senderId) == nullptr);
}

}

}
