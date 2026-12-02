#include <ydb/library/yql/providers/pq/async_io/dq_pq_control_plane_actor.h>
#include <ydb/tests/fq/pq_async_io/ut_helpers.h>

#include <ydb/core/fq/libs/row_dispatcher/events/data_plane.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/library/testlib/pq_helpers/mock_pq_gateway.h>
#include <ydb/library/yql/dq/common/rope_over_buffer.h>
#include <ydb/library/yql/providers/pq/gateway/native/yql_pq_gateway.h>
#include <ydb/library/yql/providers/pq/proto/dq_io_state.pb.h>

#include <library/cpp/testing/unittest/gtest.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/overloaded.h>
#include <util/string/join.h>

#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/providers/common/proto/gateways_config.pb.h>
#include <yql/essentials/providers/common/schema/mkql/yql_mkql_schema.h>
#include <yql/essentials/public/issue/yql_issue_message.h>
#include <yql/essentials/utils/yql_panic.h>

namespace NYql::NDq {

namespace {

using namespace NTestUtils;

constexpr ui64 PartitionId1 = 666;
constexpr ui64 PartitionId2 = 667;

constexpr auto DefaultWatermarkPeriod = TDuration::MicroSeconds(100);
constexpr auto DefaultLateArrivalDelay = TDuration::Days(1);

const TMessage Message1 = {100, "value1"};
const TMessage Message2 = {200, "value2"};
const TMessage Message3 = {300, "value3"};
const TMessage Message4 = {400, "value4"};
const TMessage Message5 = {500, "value5"};
const TMessage Message6 = {600, "value6"};

class TFixture : public TPqIoTestFixture {
public:
    explicit TFixture(ui32 nodeCount = 1)
        : TPqIoTestFixture(nodeCount)
        , LocalRowDispatcherId(CaSetup->Runtime->AllocateEdgeActor())
        , CoordinatorId1(CaSetup->Runtime->AllocateEdgeActor())
        , CoordinatorId2(CaSetup->Runtime->AllocateEdgeActor())
        , RowDispatcherId1(CaSetup->Runtime->AllocateEdgeActor())
        , RowDispatcherId2(CaSetup->Runtime->AllocateEdgeActor())
    {
        // These protocol tests mock the row dispatcher and do not create a topic consumer.
        Settings.ClearConsumerName();
    }

    void InitRdSource(
        NYql::NPq::NProto::TDqPqTopicSource settings,
        i64 freeSpace = 1_MB,
        ui64 partitionCount = PartitionId1 + 1,
        IPqStaticGateway::TPtr pqGateway = {},
        ui64 firstPartitionId = PartitionId1
    ) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            NPq::NProto::TDqReadTaskParams params;
            auto* partitioningParams = params.AddPartitioningParams();
            partitioningParams->SetTopicPartitionsCount(partitionCount);
            partitioningParams->SetEachTopicPartitionGroupId(firstPartitionId);
            partitioningParams->SetDqPartitionsCount(1);

            if (!pqGateway) {
                pqGateway = CreateMockPqGateway({.Runtime = CaSetup->Runtime.get()});
            }
            const auto controlPlaneId = CaSetup->Runtime->Register(
                CreateDqPqControlPlaneActor(Driver, CredentialsFactory, pqGateway, {}));
            auto [dqAsyncInput, dqAsyncInputAsActor] = CreateDqPqRdReadActor(
                actor.TypeEnv,
                std::move(settings),
                0,
                NYql::NDq::TCollectStatsLevel::None,
                "query_1",
                0,
                {},
                TVector<NPq::NProto::TDqReadTaskParams>{params},
                Driver,
                CredentialsFactory,
                actor.SelfId(),         // computeActorId
                LocalRowDispatcherId,
                actor.GetHolderFactory(),
                MakeIntrusive<NMonitoring::TDynamicCounters>(),
                freeSpace,
                pqGateway,
                true,
                TDuration{},
                controlPlaneId
            );

            actor.InitAsyncInput(dqAsyncInput, dqAsyncInputAsActor);
        });
    }

    auto ExpectCoordinatorChangesSubscribe() const {
        auto eventHolder = CaSetup->Runtime->GrabEdgeEvent<NFq::TEvRowDispatcher::TEvCoordinatorChangesSubscribe>(LocalRowDispatcherId, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_UNEQUAL(nullptr, eventHolder.Get());
        return eventHolder;
    }

    auto ExpectCoordinatorRequest(NActors::TActorId coordinatorId) const {
        auto eventHolder = CaSetup->Runtime->GrabEdgeEvent<NFq::TEvRowDispatcher::TEvCoordinatorRequest>(coordinatorId, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_UNEQUAL(nullptr, eventHolder.Get());
        return eventHolder;
    }

    ui64 ExpectStartSession(const TMap<ui32, ui64>& expectedOffsets, NActors::TActorId rowDispatcherId, ui64 expectedGeneration,
        TMaybe<ui64> expectedStartingMessageTimestampMs = 0) const
    {
        auto eventHolder = CaSetup->Runtime->GrabEdgeEvent<NFq::TEvRowDispatcher::TEvStartSession>(rowDispatcherId, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_UNEQUAL(nullptr, eventHolder.Get());
        TMap<ui32, ui64> offsets;
        for (auto p : eventHolder->Get()->Record.GetOffsets()) {
            offsets[p.GetPartitionId()] = p.GetOffset();
        }
        UNIT_ASSERT_VALUES_EQUAL(expectedOffsets, offsets);
        UNIT_ASSERT_VALUES_EQUAL(expectedGeneration, eventHolder->Cookie);
        const auto startingMessageTimestampMs = eventHolder->Get()->Record.GetStartingMessageTimestampMs();
        if (expectedStartingMessageTimestampMs) {
            UNIT_ASSERT_VALUES_EQUAL(*expectedStartingMessageTimestampMs, startingMessageTimestampMs);
        }
        return startingMessageTimestampMs;
    }

    void ExpectStopSession(NActors::TActorId rowDispatcherId, ui64 expectedGeneration) const {
        auto eventHolder = CaSetup->Runtime->GrabEdgeEvent<NFq::TEvRowDispatcher::TEvStopSession>(rowDispatcherId, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_UNEQUAL(nullptr, eventHolder.Get());
        UNIT_ASSERT_VALUES_EQUAL(expectedGeneration, eventHolder->Cookie);
    }

    void ExpectNoSession(NActors::TActorId rowDispatcherId, ui64 expectedGeneration) const {
        auto eventHolder = CaSetup->Runtime->GrabEdgeEvent<NFq::TEvRowDispatcher::TEvNoSession>(rowDispatcherId, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_UNEQUAL(nullptr, eventHolder.Get());
        UNIT_ASSERT_VALUES_EQUAL(expectedGeneration, eventHolder->Cookie);
    }

    auto ExpectGetNextBatch(NActors::TActorId rowDispatcherId, ui64 partitionId) const {
        auto eventHolder = CaSetup->Runtime->GrabEdgeEvent<NFq::TEvRowDispatcher::TEvGetNextBatch>(rowDispatcherId, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_UNEQUAL(nullptr, eventHolder.Get());
        UNIT_ASSERT_VALUES_EQUAL(partitionId, eventHolder->Get()->Record.GetPartitionId());
        return eventHolder;
    }

    void MockCoordinatorChanged(NActors::TActorId coordinatorId, NActors::TActorId readActorId = {}) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NFq::TEvRowDispatcher::TEvCoordinatorChanged(coordinatorId, 0);
            CaSetup->Runtime->Send(new NActors::IEventHandle(readActorId ? readActorId : *actor.DqAsyncInputActorId, LocalRowDispatcherId, event));
        });
    }

    void MockCoordinatorResult(NActors::TActorId coordinatorId, const TMap<NActors::TActorId, ui64>& result, ui64 cookie = 0, NActors::TActorId readActorId = {}) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NFq::TEvRowDispatcher::TEvCoordinatorResult();

            for (const auto& [rowDispatcherId, partitionId] : result) {
                auto* partitions = event->Record.AddPartitions();
                partitions->AddPartitionIds(partitionId);
                ActorIdToProto(rowDispatcherId, partitions->MutableActorId());
            }
            CaSetup->Runtime->Send(new NActors::IEventHandle(readActorId ? readActorId : *actor.DqAsyncInputActorId, coordinatorId, event, 0, cookie));
        });
    }

    void MockAck(NActors::TActorId rowDispatcherId, ui64 generation, ui64 partitionId, NActors::TActorId readActorId = {}, ui64 seqNo = 0) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            NFq::NRowDispatcherProto::TEvStartSession proto;
            proto.AddPartitionIds(partitionId);
            auto event = new NFq::TEvRowDispatcher::TEvStartSessionAck(proto);
            event->Record.MutableTransportMeta()->SetSeqNo(seqNo);
            CaSetup->Runtime->Send(new NActors::IEventHandle(readActorId ? readActorId : *actor.DqAsyncInputActorId, rowDispatcherId, event, 0, generation));
        });
    }

    void MockHeartbeat(NActors::TActorId rowDispatcherId, ui64 generation) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NFq::TEvRowDispatcher::TEvHeartbeat();
            CaSetup->Runtime->Send(new NActors::IEventHandle(*actor.DqAsyncInputActorId, rowDispatcherId, event, 0, generation));
        });
    }

    void MockNewDataArrived(NActors::TActorId rowDispatcherId, ui64 generation, ui64 partitionId, ui64 seqNo = 0) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NFq::TEvRowDispatcher::TEvNewDataArrived();
            event->Record.MutableTransportMeta()->SetSeqNo(seqNo);
            event->Record.SetPartitionId(partitionId);
            CaSetup->Runtime->Send(new NActors::IEventHandle(*actor.DqAsyncInputActorId, rowDispatcherId, event, 0, generation));
        });
    }

    TRope SerializeItems(NKikimr::NMiniKQL::TProgramBuilder& builder, const std::vector<TMessage>& items) const {
        NKikimr::NMiniKQL::TType* typeMkql =
            builder.NewMultiType({ NYql::NCommon::ParseTypeFromYson(TStringBuf("[DataType; Uint64]"), builder, Cerr),
                NYql::NCommon::ParseTypeFromYson(TStringBuf("[DataType; String]"), builder, Cerr) });
        UNIT_ASSERT_C(typeMkql, "Failed to create multi type");

        NKikimr::NMiniKQL::TValuePackerTransport<true> packer(typeMkql, NKikimr::NMiniKQL::EValuePackerVersion::V0, NYql::DefaultDatumTestValidationMode);

        for (const auto& item : items) {
            auto values = TVector<NUdf::TUnboxedValue>{
                NUdf::TUnboxedValuePod(item.first),
                NKikimr::NMiniKQL::MakeString(item.second),
            };
            packer.AddWideItem(values.data(), values.size());
        }

        return NYql::MakeReadOnlyRope(packer.Finish());
    }

    TRope SerializeItem(NKikimr::NMiniKQL::TProgramBuilder& builder, const TMaybe<TMessage>& item) const {
        return SerializeItems(builder, item ? std::vector<TMessage>{ *item } : std::vector<TMessage>{});
    }

    // Model RD output for one topic message: one payload with all rows sharing its offset.
    void MockMultipartMessageBatch(
        ui64 offset, const std::vector<TMessage>& rows, NActors::TActorId rowDispatcherId, ui64 generation, ui64 partitionId) const {
        UNIT_ASSERT(!rows.empty());
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NFq::TEvRowDispatcher::TEvMessageBatch();
            auto* message = event->Record.AddMessages();
            message->SetPayloadId(event->AddPayload(SerializeItems(actor.ProgramBuilder, rows)));
            for (size_t i = 0; i < rows.size(); ++i) {
                message->AddOffsets(offset);
            }
            event->Record.SetPartitionId(partitionId);
            event->Record.SetNextMessageOffset(offset + 1);
            CaSetup->Runtime->Send(new NActors::IEventHandle(*actor.DqAsyncInputActorId, rowDispatcherId, event, 0, generation));
        });
    }

    // Supported schema (Uint64, String)
    void MockMessageBatch(
        ui64 offset,
        const std::vector<TMessage>& messages,
        NActors::TActorId rowDispatcherId,
        ui64 generation,
        ui64 partitionId,
        ui64 seqNo = 0
    ) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NFq::TEvRowDispatcher::TEvMessageBatch();
            event->Record.MutableTransportMeta()->SetSeqNo(seqNo);
            for (const auto& item : messages) {
                NFq::NRowDispatcherProto::TEvMessage message;
                message.SetPayloadId(event->AddPayload(SerializeItem(actor.ProgramBuilder, item)));
                message.AddOffsets(offset++);
                *event->Record.AddMessages() = message;
            }
            event->Record.SetPartitionId(partitionId);
            event->Record.SetNextMessageOffset(offset);
            CaSetup->Runtime->Send(new NActors::IEventHandle(*actor.DqAsyncInputActorId, rowDispatcherId, event, 0, generation));
        });
    }

    void MockMessageBatch(
        ui64 offset,
        const std::vector<std::pair<TMaybe<TMessage>, TMaybe<TInstant>>>& messages,
        NActors::TActorId rowDispatcherId,
        ui64 generation,
        ui64 partitionId,
        TMaybe<ui64> nextOffset = Nothing(),
        NActors::TActorId readActorId = {}
    ) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NFq::TEvRowDispatcher::TEvMessageBatch();
            for (size_t i = 0; i < messages.size(); ++i) {
                const auto& [item, watermark] = messages[i];
                UNIT_ASSERT_C((item || watermark), i);
                NFq::NRowDispatcherProto::TEvMessage message;
                message.SetPayloadId(event->AddPayload(SerializeItem(actor.ProgramBuilder, item)));
                message.AddOffsets(offset++);
                if (watermark) {
                    message.AddWatermarksUs(watermark->MicroSeconds());
                }
                *event->Record.AddMessages() = message;
            }
            event->Record.SetPartitionId(partitionId);
            event->Record.SetNextMessageOffset(nextOffset.GetOrElse(offset));
            CaSetup->Runtime->Send(new NActors::IEventHandle(readActorId ? readActorId : *actor.DqAsyncInputActorId, rowDispatcherId, event, 0, generation));
        });
    }

    void AssertCheckpointOffsets(const TMap<ui32, ui64>& expected) const {
        TSourceState state;
        SaveSourceState(CreateCheckpoint(), state);
        UNIT_ASSERT_VALUES_EQUAL(state.Data.size(), 1);
        NPq::NProto::TDqPqTopicSourceState proto;
        UNIT_ASSERT(proto.ParseFromString(state.Data.front().Blob));
        TMap<ui32, ui64> offsets;
        for (const auto& partition : proto.GetPartitions()) {
            offsets[partition.GetPartition()] = partition.GetOffset();
        }
        UNIT_ASSERT_VALUES_EQUAL(offsets, expected);
    }

    void MockSessionError(NActors::TActorId rowDispatcherId) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NFq::TEvRowDispatcher::TEvSessionError();
            event->Record.SetStatusCode(::NYql::NDqProto::StatusIds::BAD_REQUEST);
            IssueToMessage(TIssue("A problem has been detected and session has been shut down to prevent damage your life"), event->Record.AddIssues());
            CaSetup->Runtime->Send(new NActors::IEventHandle(*actor.DqAsyncInputActorId, rowDispatcherId, event, 0, 1));
        });
    }

    void MockStatistics(NActors::TActorId rowDispatcherId, ui64 nextOffset, ui64 generation, ui64 partitionId, ui64 seqNo = 0) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NFq::TEvRowDispatcher::TEvStatistics();
            event->Record.MutableTransportMeta()->SetSeqNo(seqNo);
            auto* partitionsProto = event->Record.AddPartition();
            partitionsProto->SetPartitionId(partitionId);
            partitionsProto->SetNextMessageOffset(nextOffset);
            CaSetup->Runtime->Send(new NActors::IEventHandle(*actor.DqAsyncInputActorId, rowDispatcherId, event, 0, generation));
        });
    }

    void AssertDataWithWatermarks(
        const std::vector<TWatermarkOr<TMessage>>& expected,
        const std::vector<TWatermarkOr<TMessage>>& actual
    ) const {
        UNIT_ASSERT_VALUES_EQUAL(expected.size(), actual.size());
        for (size_t i = 0; i < expected.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(expected[i].index(), actual[i].index(), i);
            std::visit(TOverloaded {
                [i](const TMessage& expected, const TMessage& actual) {
                    UNIT_ASSERT_VALUES_EQUAL_C(expected, actual, i);
                },
                [i](const TMessage&, TInstant) {
                    UNIT_ASSERT_C(false, i);
                },
                [i](TInstant, const TMessage&) {
                    UNIT_ASSERT_C(false, i);
                },
                [i](TInstant expected, TInstant actual) {
                    UNIT_ASSERT_VALUES_EQUAL_C(expected, actual, i);
                },
            }, expected[i], actual[i]);
        }
    }

    void MockDisconnected(NActors::TActorId rowDispatcherId) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NActors::TEvInterconnect::TEvNodeDisconnected(CaSetup->Runtime->GetNodeId(0));
            CaSetup->Runtime->Send(new NActors::IEventHandle(*actor.DqAsyncInputActorId, rowDispatcherId, event));
        });
    }

    void MockConnected(NActors::TActorId rowDispatcherId) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NActors::TEvInterconnect::TEvNodeConnected(CaSetup->Runtime->GetNodeId(0));
            CaSetup->Runtime->Send(new NActors::IEventHandle(*actor.DqAsyncInputActorId, rowDispatcherId, event));
        });
    }

    void MockUndelivered(
        NActors::TActorId rowDispatcherId,
        ui64 generation = 0,
        NActors::TEvents::TEvUndelivered::EReason reason = NActors::TEvents::TEvUndelivered::ReasonActorUnknown
    ) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NActors::TEvents::TEvUndelivered(0, reason);
            CaSetup->Runtime->Send(new NActors::IEventHandle(*actor.DqAsyncInputActorId, rowDispatcherId, event, 0, generation));
        });
    }

    void StartSession(
        const NYql::NPq::NProto::TDqPqTopicSource& settings,
        i64 freeSpace = 1_MB,
        ui64 partitionCount = PartitionId1 + 1
    ) const {
        InitRdSource(settings, freeSpace, partitionCount);
        SourceRead<TMessage>(UVPairParser);
        ExpectCoordinatorChangesSubscribe();

        MockCoordinatorChanged(CoordinatorId1);
        auto req = ExpectCoordinatorRequest(CoordinatorId1);

        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId1, PartitionId1}}, req->Cookie);
        ExpectStartSession({}, RowDispatcherId1, 1);
        MockAck(RowDispatcherId1, 1, PartitionId1);
    }

    void WriteMessages(
        ui64 offset,
        const std::vector<TMessage>& messages,
        NActors::TActorId rowDispatcherId,
        ui64 generation,
        ui64 partitionId
    ) const {
        MockNewDataArrived(rowDispatcherId, generation, partitionId);
        ExpectGetNextBatch(rowDispatcherId, partitionId);
        MockMessageBatch(offset, messages, rowDispatcherId, generation, partitionId);
    }

    void WriteMessages(
        ui64 offset,
        const std::vector<std::pair<TMaybe<TMessage>, TMaybe<TInstant>>>& messages,
        NActors::TActorId rowDispatcherId,
        ui64 generation,
        ui64 partitionId
    ) const {
        MockNewDataArrived(rowDispatcherId, generation, partitionId);
        ExpectGetNextBatch(rowDispatcherId, partitionId);
        MockMessageBatch(offset, messages, rowDispatcherId, generation, partitionId);
    }

    void ReadMessages(const std::vector<TWatermarkOr<TMessage>>& expected, TReadValueParser<TMessage> parser = UVPairParser) const {
        auto op = [](size_t init, const TWatermarkOr<TMessage>& v) { return init + std::holds_alternative<TMessage>(v); };
        auto size = std::accumulate(expected.begin(), expected.end(), 0ull, op);
        auto actual = SourceReadDataUntil<TMessage>(parser, size);
        AssertDataWithWatermarks(expected, actual);
    }

    void MockCoordinatorDistributionReset(NActors::TActorId coordinatorId) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NFq::TEvRowDispatcher::TEvCoordinatorDistributionReset();
            CaSetup->Runtime->Send(new NActors::IEventHandle(*actor.DqAsyncInputActorId, coordinatorId, event, 0));
        });
    }

    void MockNoSession(NActors::TActorId rowDispatcherId, ui64 generation) const {
        CaSetup->Execute([&](TFakeActor& actor) {
            auto event = new NFq::TEvRowDispatcher::TEvNoSession();
            CaSetup->Runtime->Send(new NActors::IEventHandle(*actor.DqAsyncInputActorId, rowDispatcherId, event, 0, generation));
        });
    }

public:
    NYql::NPq::NProto::TDqPqTopicSource Settings = BuildPqTopicSourceSettings(
        "topic",
        DefaultWatermarkPeriod,
        DefaultLateArrivalDelay,
        false
    );

    NActors::TActorId LocalRowDispatcherId;
    NActors::TActorId CoordinatorId1;
    NActors::TActorId CoordinatorId2;
    NActors::TActorId RowDispatcherId1;
    NActors::TActorId RowDispatcherId2;
};

class TRemoteFixture : public TFixture {
public:
    TRemoteFixture()
        : TFixture(2)
    {
        RowDispatcherId1 = CaSetup->Runtime->AllocateEdgeActor(1);
    }

    void StartRemoteSession(bool acknowledge = true) const {
        InitRdSource(Settings);
        SourceRead<TMessage>(UVPairParser);
        ExpectCoordinatorChangesSubscribe();
        MockCoordinatorChanged(CoordinatorId1);
        auto request = ExpectCoordinatorRequest(CoordinatorId1);
        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId1, PartitionId1}}, request->Cookie);
        ExpectStartSession({}, RowDispatcherId1, 1);
        if (acknowledge) {
            MockAck(RowDispatcherId1, 1, PartitionId1, {}, 1);
        }
    }
};

} // anonymous namespace

Y_UNIT_TEST_SUITE(TDqPqRdReadActorTests) {
    Y_UNIT_TEST_TWIN_F(ReorderedStatisticsWaitForBatchReplay, Buffered, TRemoteFixture) {
        StartRemoteSession();
        MockNewDataArrived(RowDispatcherId1, 1, PartitionId1, 2);
        ExpectGetNextBatch(RowDispatcherId1, PartitionId1);
        MockMessageBatch(0, std::vector{Message1}, RowDispatcherId1, 1, PartitionId1, 3);
        if (!Buffered) {
            ReadMessages({Message1});
        }

        // Statistics overtake batch 4 while reconnect replay is still pending.
        MockStatistics(RowDispatcherId1, 1000, 1, PartitionId1, 5);
        if (Buffered) {
            ReadMessages({Message1});
        }
        AssertCheckpointOffsets({{PartitionId1, 1}});

        MockMessageBatch(1, std::vector{Message2}, RowDispatcherId1, 1, PartitionId1, 4);
        ReadMessages({Message2});
        AssertCheckpointOffsets({{PartitionId1, 2}});

        MockStatistics(RowDispatcherId1, 1000, 1, PartitionId1, 5);
        AssertCheckpointOffsets({{PartitionId1, 1000}});
        MockNewDataArrived(RowDispatcherId1, 1, PartitionId1, 6);
        auto request = ExpectGetNextBatch(RowDispatcherId1, PartitionId1);
        UNIT_ASSERT_VALUES_EQUAL(request->Cookie, 1);
        UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetTransportMeta().GetConfirmedSeqNo(), 6);
    }

    Y_UNIT_TEST_F(ReorderedNotificationBeforeAckWaitsForReplay, TRemoteFixture) {
        StartRemoteSession(false);
        MockNewDataArrived(RowDispatcherId1, 1, PartitionId1, 2);
        MockAck(RowDispatcherId1, 1, PartitionId1, {}, 1);
        MockNewDataArrived(RowDispatcherId1, 1, PartitionId1, 2);
        auto request = ExpectGetNextBatch(RowDispatcherId1, PartitionId1);
        UNIT_ASSERT_VALUES_EQUAL(request->Cookie, 1);
        UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetTransportMeta().GetConfirmedSeqNo(), 2);

        MockMessageBatch(0, std::vector{Message1}, RowDispatcherId1, 1, PartitionId1, 3);
        ReadMessages({Message1});
        MockMessageBatch(0, std::vector{Message1}, RowDispatcherId1, 1, PartitionId1, 3);
        UNIT_ASSERT(SourceRead<TMessage>(UVPairParser).empty());
        AssertCheckpointOffsets({{PartitionId1, 1}});
    }

    Y_UNIT_TEST_QUAD_F(SkipConsumerRewindForCurrentData, Fresh, RestoreTimestamp, TFixture) {
        Settings.SetConsumerName(DefaultPqConsumer);
        Settings.ClearDisposition();
        if (Fresh) {
            Settings.MutableDisposition()->mutable_fresh();
        }
        const auto beforeStart = TInstant::Now();
        // The mock gateway rejects DescribeConsumer and CommitOffset. Starting a
        // session with a consumer therefore also verifies that both RPCs are skipped.
        InitRdSource(Settings);
        if (RestoreTimestamp) {
            NPq::NProto::TDqPqTopicSourceState proto;
            proto.AddTopics()->SetTopicPath(Settings.GetTopicPath());
            proto.SetStartingMessageTimestampMs(0);
            TSourceState state;
            state.Data.emplace_back(proto.SerializeAsString(), 1);
            CaSetup->LoadSource(state);
        }
        SourceRead<TMessage>(UVPairParser);
        ExpectCoordinatorChangesSubscribe();
        MockCoordinatorChanged(CoordinatorId1);
        const auto request = ExpectCoordinatorRequest(CoordinatorId1);
        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId1, PartitionId1}}, request->Cookie);
        const auto timestampMs = ExpectStartSession({}, RowDispatcherId1, 1, Nothing());
        if (RestoreTimestamp) {
            UNIT_ASSERT_VALUES_EQUAL(timestampMs, 0);
        } else {
            UNIT_ASSERT_LE(beforeStart.MilliSeconds(), timestampMs);
            UNIT_ASSERT_LE(timestampMs, TInstant::Now().MilliSeconds());
        }
    }

    Y_UNIT_TEST_F(SkipConsumerRewindForFutureTimestamp, TFixture) {
        Settings.SetConsumerName(DefaultPqConsumer);
        const auto futureTimestamp = TInstant::Seconds((TInstant::Now() + TDuration::Hours(1)).Seconds());
        Settings.MutableDisposition()->mutable_from_time()->mutable_timestamp()->set_seconds(futureTimestamp.Seconds());
        InitRdSource(Settings);
        SourceRead<TMessage>(UVPairParser);
        ExpectCoordinatorChangesSubscribe();
        MockCoordinatorChanged(CoordinatorId1);
        const auto request = ExpectCoordinatorRequest(CoordinatorId1);
        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId1, PartitionId1}}, request->Cookie);
        ExpectStartSession({}, RowDispatcherId1, 1, futureTimestamp.MilliSeconds());
    }

    Y_UNIT_TEST_F(ConsumerInitializationError, TFixture) {
        auto settings = BuildPqTopicSourceSettings("RdNonExistentTopic");
        TPqGatewayServices services(Driver, nullptr, CredentialsFactory, std::make_shared<TPqGatewayConfig>(), nullptr);
        InitRdSource(std::move(settings), 1_MB, 1, CreatePqNativeGateway(std::move(services)), 0);
        SourceRead<TMessage>(UVPairParser);
        const auto error = CaSetup->AsyncInputPromises->FatalError.GetFuture();
        UNIT_ASSERT(error.Wait(TDuration::Seconds(10)));
        UNIT_ASSERT_STRING_CONTAINS(error.GetValue().ToOneLineString(), "Failed to describe consumer");
    }

    Y_UNIT_TEST_F(RewindConsumerBeforeStartingSession, TFixture) {
        const TString topicName = "RdRewindConsumerBeforeStartingSession";
        PQCreateStream(topicName);
        PQWrite({"message0", "message1", "message2"}, topicName);
        NYdb::NTopic::TTopicClient client(Driver, NYdb::NTopic::TTopicClientSettings()
            .Database(GetDefaultPqDatabase()).DiscoveryEndpoint(GetDefaultPqEndpoint()));
        const auto commit = client.CommitOffset(topicName, 0, DefaultPqConsumer, 3).GetValueSync();
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());

        auto settings = BuildPqTopicSourceSettings(topicName);
        settings.MutableDisposition()->mutable_oldest();
        TPqGatewayServices services(Driver, nullptr, CredentialsFactory, std::make_shared<TPqGatewayConfig>(), nullptr);
        InitRdSource(std::move(settings), 1_MB, 1, CreatePqNativeGateway(std::move(services)), 0);
        SourceRead<TMessage>(UVPairParser);
        ExpectCoordinatorChangesSubscribe();

        const auto describe = client.DescribeConsumer(topicName, DefaultPqConsumer,
            NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true)).GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
        const auto& partitions = describe.GetConsumerDescription().GetPartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
        UNIT_ASSERT(partitions.front().GetPartitionConsumerStats());
        UNIT_ASSERT_VALUES_EQUAL(partitions.front().GetPartitionConsumerStats()->GetCommittedOffset(), 0);

        MockCoordinatorChanged(CoordinatorId1);
        const auto request = ExpectCoordinatorRequest(CoordinatorId1);
        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId1, 0}}, request->Cookie);
        ExpectStartSession({}, RowDispatcherId1, 1, 0);
    }

    Y_UNIT_TEST_QUAD_F(SkipConsumerRewindForCheckpointOffset, FromLastCheckpoint, ZeroOffset, TFixture) {
        Settings.SetConsumerName(DefaultPqConsumer);
        if (FromLastCheckpoint) {
            Settings.MutableDisposition()->mutable_from_last_checkpoint();
        }
        // The mock gateway rejects DescribeConsumer and CommitOffset.
        InitRdSource(Settings);

        NPq::NProto::TDqPqTopicSourceState proto;
        proto.AddTopics()->SetTopicPath(Settings.GetTopicPath());
        auto* partition = proto.AddPartitions();
        partition->SetPartition(PartitionId1);
        const ui64 offset = ZeroOffset ? 0 : 1;
        partition->SetOffset(offset);
        TSourceState state;
        state.Data.emplace_back(proto.SerializeAsString(), 1);
        CaSetup->LoadSource(state);

        SourceRead<TMessage>(UVPairParser);
        ExpectCoordinatorChangesSubscribe();
        MockCoordinatorChanged(CoordinatorId1);
        const auto request = ExpectCoordinatorRequest(CoordinatorId1);
        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId1, PartitionId1}}, request->Cookie);
        ExpectStartSession({{PartitionId1, offset}}, RowDispatcherId1, 1);
    }

    Y_UNIT_TEST_TWIN_F(SkipConsumerRewindFromLastCheckpointWithoutOffsets, RestoreTimestamp, TFixture) {
        Settings.SetConsumerName(DefaultPqConsumer);
        Settings.MutableDisposition()->mutable_from_last_checkpoint();
        const auto beforeStart = TInstant::Now();
        InitRdSource(Settings);
        if (RestoreTimestamp) {
            NPq::NProto::TDqPqTopicSourceState proto;
            proto.AddTopics()->SetTopicPath(Settings.GetTopicPath());
            proto.SetStartingMessageTimestampMs(0);
            TSourceState state;
            state.Data.emplace_back(proto.SerializeAsString(), 1);
            CaSetup->LoadSource(state);
        }

        SourceRead<TMessage>(UVPairParser);
        ExpectCoordinatorChangesSubscribe();
        MockCoordinatorChanged(CoordinatorId1);
        const auto request = ExpectCoordinatorRequest(CoordinatorId1);
        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId1, PartitionId1}}, request->Cookie);
        const auto timestampMs = ExpectStartSession({}, RowDispatcherId1, 1, Nothing());
        if (RestoreTimestamp) {
            UNIT_ASSERT_VALUES_EQUAL(timestampMs, 0);
        } else {
            UNIT_ASSERT_LE(beforeStart.MilliSeconds(), timestampMs);
            UNIT_ASSERT_LE(timestampMs, TInstant::Now().MilliSeconds());
        }
    }

    Y_UNIT_TEST_F(TestReadFromTopic2, TFixture) {
        StartSession(Settings);

        auto messages = std::vector{Message1, Message2};
        WriteMessages(0, messages, RowDispatcherId1, 1, PartitionId1);
        auto expected = std::vector{
            TWatermarkOr<TMessage>{Message1},
            TWatermarkOr<TMessage>{Message2},
        };
        ReadMessages(expected);
    }

    Y_UNIT_TEST_F(FederatedPartitionsUseClusterCounts, TFixture) {
        for (ui32 i = 0; i < 3; ++i) {
            auto* cluster = Settings.AddFederatedClusters();
            cluster->SetName(TStringBuilder() << "cluster" << i);
            cluster->SetEndpoint(TStringBuilder() << "endpoint" << i);
            cluster->SetDatabase("database");
            cluster->SetPartitionsCount(PartitionId1 + i);
        }
        InitRdSource(Settings, 1_MB, PartitionId2 + 1);
        SourceRead<TMessage>(UVPairParser);
        TSet<NActors::TActorId> children;
        while (children.size() < 3) {
            children.insert(ExpectCoordinatorChangesSubscribe()->Sender);
        }
        for (const auto& child : children) {
            MockCoordinatorChanged(CoordinatorId1, child);
            const auto request = ExpectCoordinatorRequest(CoordinatorId1);
            const auto& record = request->Get()->Record;
            TSet<ui32> actual(record.GetPartitionIds().begin(), record.GetPartitionIds().end());
            const auto& endpoint = record.GetSource().GetEndpoint();
            const TSet<ui32> expected = endpoint == "endpoint0" ? TSet<ui32>{}
                : endpoint == "endpoint1" ? TSet<ui32>{PartitionId1} : TSet<ui32>{PartitionId1, PartitionId2};
            UNIT_ASSERT_VALUES_EQUAL(actual, expected);
        }
    }

    Y_UNIT_TEST_TWIN_F(FederatedWatermarkWaitsForEveryCluster, DelayedCoordinator, TFixture) {
        for (ui32 i = 0; i < 2; ++i) {
            auto* cluster = Settings.AddFederatedClusters();
            cluster->SetName(TStringBuilder() << "cluster" << i);
            cluster->SetEndpoint(TStringBuilder() << "endpoint" << i);
            cluster->SetDatabase("database");
            cluster->SetPartitionsCount(PartitionId1 + 1);
        }
        InitRdSource(Settings, 1_MB, PartitionId1 + 1);
        SourceRead<TMessage>(UVPairParser);
        TSet<NActors::TActorId> children;
        while (children.size() < 2) {
            children.insert(ExpectCoordinatorChangesSubscribe()->Sender);
        }
        const auto first = *children.begin();
        const auto second = *children.rbegin();
        const auto start = [&](const auto& child) {
            MockCoordinatorChanged(CoordinatorId1, child);
            const auto request = ExpectCoordinatorRequest(CoordinatorId1);
            MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId1, PartitionId1}}, request->Cookie, child);
            ExpectStartSession({}, RowDispatcherId1, 1);
            MockAck(RowDispatcherId1, 1, PartitionId1, child);
        };
        start(first);
        if (!DelayedCoordinator) {
            start(second);
        }
        const std::vector<std::pair<TMaybe<TMessage>, TMaybe<TInstant>>> firstBatch = {
            {Message1, TInstant::MicroSeconds(400)},
        };
        MockMessageBatch(0, firstBatch, RowDispatcherId1, 1, PartitionId1, Nothing(), first);
        AssertDataWithWatermarks({Message1}, SourceRead<TMessage>(UVPairParser));
        if (DelayedCoordinator) {
            start(second);
        }
        const std::vector<std::pair<TMaybe<TMessage>, TMaybe<TInstant>>> secondBatch = {
            {Message2, TInstant::MicroSeconds(200)},
        };
        MockMessageBatch(0, secondBatch, RowDispatcherId1, 1, PartitionId1, Nothing(), second);
        ReadMessages({Message2, TInstant::MicroSeconds(200)});
    }

    Y_UNIT_TEST_F(IgnoreUndeliveredWithWrongGeneration, TFixture) {
        StartSession(Settings);

        auto messages = std::vector{Message1, Message2};
        WriteMessages(0, messages, RowDispatcherId1, 1, PartitionId1);
        auto expected = std::vector{
            TWatermarkOr<TMessage>{Message1},
            TWatermarkOr<TMessage>{Message2},
        };
        ReadMessages(expected);

        MockUndelivered(RowDispatcherId1, 999, NActors::TEvents::TEvUndelivered::Disconnected);

        messages = {Message3};
        WriteMessages(2, messages, RowDispatcherId1, 1, PartitionId1);
        expected = {TWatermarkOr<TMessage>{Message3}};
        ReadMessages(expected);
    }

    Y_UNIT_TEST_F(SessionError, TFixture) {
        StartSession(Settings);

        TInstant deadline = Now() + TDuration::Seconds(5);
        auto future = CaSetup->AsyncInputPromises->FatalError.GetFuture();
        MockSessionError(RowDispatcherId1);

        bool failed = false;
        while (Now() < deadline) {
            SourceRead<TMessage>(UVPairParser);
            if (future.HasValue()) {
                UNIT_ASSERT_STRING_CONTAINS(future.GetValue().ToOneLineString(), "damage your life");
                failed = true;
                break;
            }
        }
    UNIT_ASSERT_C(failed, "Failure timeout");
    }

    Y_UNIT_TEST_F(ReadWithFreeSpace, TFixture) {
        StartSession(Settings);

        auto messages = std::vector{Message1, Message2};
        WriteMessages(0, messages, RowDispatcherId1, 1, PartitionId1);

        messages = {Message3, Message4};
        MockMessageBatch(2, messages, RowDispatcherId1, 1, PartitionId1);

        auto expected = std::vector{
            TWatermarkOr<TMessage>{Message1},
            TWatermarkOr<TMessage>{Message2},
            TWatermarkOr<TMessage>{Message3},
            TWatermarkOr<TMessage>{Message4},
        };
        ReadMessages(expected);

        UNIT_ASSERT_VALUES_EQUAL(0, (SourceRead<TMessage>(UVPairParser, 0).size()));
    }

    Y_UNIT_TEST_TWIN(MultipartMessageCheckpointWithSmallFreeSpace, ReadBeforeCheckpoint) {
        constexpr ui64 offset = 42;
        const std::vector<TMessage> rows = { Message2, Message3, Message4 };
        const std::vector<TWatermarkOr<TMessage>> expectedRows = { Message2, Message3, Message4 };
        const ui64 checkpointOffset = offset + (ReadBeforeCheckpoint ? 1 : 0);
        TSourceState state;

        {
            TFixture f;
            f.Settings.SetFormat("json_each_row");
            f.StartSession(f.Settings);
            f.WriteMessages(offset - 1, std::vector{ Message1 }, f.RowDispatcherId1, 1, PartitionId1);
            f.ReadMessages({ Message1 });
            f.AssertCheckpointOffsets({ { PartitionId1, offset } });

            f.MockMultipartMessageBatch(offset, rows, f.RowDispatcherId1, 1, PartitionId1);
            // Zero capacity must leave the complete message buffered and its offset uncommitted.
            UNIT_ASSERT(f.SourceRead<TMessage>(UVPairParser, 0).empty());
            f.AssertCheckpointOffsets({ { PartitionId1, offset } });
            if (ReadBeforeCheckpoint) {
                // A single call must return every row even though one byte cannot fit the payload.
                f.AssertDataWithWatermarks(expectedRows, f.SourceRead<TMessage>(UVPairParser, 1));
                UNIT_ASSERT(f.SourceRead<TMessage>(UVPairParser, 1).empty());
            }
            f.AssertCheckpointOffsets({ { PartitionId1, checkpointOffset } });
            f.SaveSourceState(CreateCheckpoint(), state);
        }

        {
            TFixture f;
            f.Settings.SetFormat("json_each_row");
            f.InitRdSource(f.Settings);
            f.CaSetup->LoadSource(state);
            UNIT_ASSERT(f.SourceRead<TMessage>(UVPairParser, 1).empty());
            f.ExpectCoordinatorChangesSubscribe();
            f.MockCoordinatorChanged(f.CoordinatorId1);
            const auto request = f.ExpectCoordinatorRequest(f.CoordinatorId1);
            f.MockCoordinatorResult(f.CoordinatorId1, { { f.RowDispatcherId1, PartitionId1 } }, request->Cookie);
            f.ExpectStartSession({ { PartitionId1, checkpointOffset } }, f.RowDispatcherId1, 1);
            f.MockAck(f.RowDispatcherId1, 1, PartitionId1);

            if (!ReadBeforeCheckpoint) {
                // An unread message must be replayed from its beginning, including every sub-row.
                f.MockMultipartMessageBatch(offset, rows, f.RowDispatcherId1, 1, PartitionId1);
                f.AssertDataWithWatermarks(expectedRows, f.SourceRead<TMessage>(UVPairParser, 1));
            }
            f.AssertCheckpointOffsets({ { PartitionId1, offset + 1 } });

            f.WriteMessages(offset + 1, std::vector{ Message5 }, f.RowDispatcherId1, 1, PartitionId1);
            f.AssertDataWithWatermarks({ Message5 }, f.SourceRead<TMessage>(UVPairParser, 1));
            UNIT_ASSERT(f.SourceRead<TMessage>(UVPairParser, 1).empty());
            f.AssertCheckpointOffsets({ { PartitionId1, offset + 2 } });
        }
    }

    Y_UNIT_TEST_F(SmallFreeSpaceStopsBetweenMultipartBatches, TFixture) {
        Settings.SetFormat("json_each_row");
        InitRdSource(Settings, 1_MB, PartitionId2 + 1);
        SourceRead<TMessage>(UVPairParser);
        ExpectCoordinatorChangesSubscribe();
        MockCoordinatorChanged(CoordinatorId1);
        const auto request = ExpectCoordinatorRequest(CoordinatorId1);
        MockCoordinatorResult(CoordinatorId1, { { RowDispatcherId1, PartitionId1 }, { RowDispatcherId2, PartitionId2 } }, request->Cookie);
        ExpectStartSession({}, RowDispatcherId1, 1);
        ExpectStartSession({}, RowDispatcherId2, 2);
        MockAck(RowDispatcherId1, 1, PartitionId1);
        MockAck(RowDispatcherId2, 2, PartitionId2);

        MockStatistics(RowDispatcherId1, 42, 1, PartitionId1);
        MockStatistics(RowDispatcherId2, 100, 2, PartitionId2);
        AssertCheckpointOffsets({ { PartitionId1, 42 }, { PartitionId2, 100 } });

        // Different partitions keep these messages in separate ready batches without watermarks.
        MockMultipartMessageBatch(42, { Message1, Message2, Message3 }, RowDispatcherId1, 1, PartitionId1);
        MockMultipartMessageBatch(100, { Message4, Message5, Message6 }, RowDispatcherId2, 2, PartitionId2);
        UNIT_ASSERT(SourceRead<TMessage>(UVPairParser, 0).empty());
        AssertCheckpointOffsets({ { PartitionId1, 42 }, { PartitionId2, 100 } });

        AssertDataWithWatermarks({ Message1, Message2, Message3 }, SourceRead<TMessage>(UVPairParser, 1));
        // Only the fully delivered message may advance its checkpoint offset.
        AssertCheckpointOffsets({ { PartitionId1, 43 }, { PartitionId2, 100 } });
        AssertDataWithWatermarks({ Message4, Message5, Message6 }, SourceRead<TMessage>(UVPairParser, 1));
        AssertCheckpointOffsets({ { PartitionId1, 43 }, { PartitionId2, 101 } });
        UNIT_ASSERT(SourceRead<TMessage>(UVPairParser, 1).empty());
    }

    Y_UNIT_TEST(TestSaveLoadPqRdRead) {
        TSourceState state;

        {
            TFixture f;
            f.StartSession(f.Settings);

            auto messages = std::vector{Message1, Message2};
            f.WriteMessages(0, messages, f.RowDispatcherId1, 1, PartitionId1);
            auto expected = std::vector{
                TWatermarkOr<TMessage>{Message1},
                TWatermarkOr<TMessage>{Message2},
            };
            f.ReadMessages(expected);

            f.SaveSourceState(CreateCheckpoint(), state);
            Cerr << "State saved" << Endl;
        }
        {
            TFixture f;
            f.InitRdSource(f.Settings);
            f.LoadSource(state);
            f.SourceRead<TMessage>(UVPairParser);
            f.ExpectCoordinatorChangesSubscribe();

            f.MockCoordinatorChanged(f.CoordinatorId1);
            auto req = f.ExpectCoordinatorRequest(f.CoordinatorId1);

            f.MockCoordinatorResult(f.CoordinatorId1, {{f.RowDispatcherId1, PartitionId1}}, req->Cookie);
            f.ExpectStartSession({{PartitionId1, 2}}, f.RowDispatcherId1, 1);
            f.MockAck(f.RowDispatcherId1, 1, PartitionId1);

            auto messages = std::vector{Message3};
            f.WriteMessages(2, messages, f.RowDispatcherId1, 1, PartitionId1);
            auto expected = std::vector{TWatermarkOr<TMessage>{Message3}};
            f.ReadMessages(expected);

            state.Data.clear();
            f.SaveSourceState(CreateCheckpoint(), state);
            Cerr << "State saved" << Endl;
        }
        {
            TFixture f;
            f.InitRdSource(f.Settings);
            f.LoadSource(state);
            f.SourceRead<TMessage>(UVPairParser);
            f.ExpectCoordinatorChangesSubscribe();

            f.MockCoordinatorChanged(f.CoordinatorId1);
            auto req = f.ExpectCoordinatorRequest(f.CoordinatorId1);

            f.MockCoordinatorResult(f.CoordinatorId1, {{f.RowDispatcherId1, PartitionId1}}, req->Cookie);
            f.ExpectStartSession({{PartitionId1, 3}}, f.RowDispatcherId1, 1);
            f.MockAck(f.RowDispatcherId1, 1, PartitionId1);

            auto messages = std::vector{Message4};
            f.WriteMessages(3, messages, f.RowDispatcherId1, 1, PartitionId1);
            auto expected = std::vector{TWatermarkOr<TMessage>{Message4}};
            f.ReadMessages(expected);
        }
    }

    Y_UNIT_TEST_F(CoordinatorChanged, TFixture) {
        StartSession(Settings);

        auto messages = std::vector{Message1, Message2};
        WriteMessages(0, messages, RowDispatcherId1, 1, PartitionId1);
        auto expected = std::vector{
            TWatermarkOr<TMessage>{Message1},
            TWatermarkOr<TMessage>{Message2},
        };
        ReadMessages(expected);

        messages = {Message3};
        MockMessageBatch(2, messages, RowDispatcherId1, 1, PartitionId1);

        // change active Coordinator
        MockCoordinatorChanged(CoordinatorId2);
        // continue use old sessions
        messages = {Message4};
        MockMessageBatch(3, messages, RowDispatcherId1, 1, PartitionId1);

        auto req = ExpectCoordinatorRequest(CoordinatorId2);

        expected = {
            TWatermarkOr<TMessage>{Message3},
            TWatermarkOr<TMessage>{Message4},
        };
        ReadMessages(expected);

        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId2, PartitionId1}}, req->Cookie);       // change distribution
        ExpectStopSession(RowDispatcherId1, 1);

        ExpectStartSession({{PartitionId1, 4}}, RowDispatcherId2, 2);
        MockAck(RowDispatcherId2, 2, PartitionId1);

        messages = {Message4};
        WriteMessages(4, messages, RowDispatcherId2, 2, PartitionId1);
        expected = {TWatermarkOr<TMessage>{Message4}};
        ReadMessages(expected);

        MockHeartbeat(RowDispatcherId1, 1);       // old generation
        ExpectNoSession(RowDispatcherId1, 1);

        // change active Coordinator
        MockCoordinatorChanged(CoordinatorId1);
        req = ExpectCoordinatorRequest(CoordinatorId1);
        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId2, PartitionId1}}, req->Cookie);       // distribution is not changed

        messages = {Message2};
        WriteMessages(5, messages, RowDispatcherId2, 2, PartitionId1);
        expected = {TWatermarkOr<TMessage>{Message2}};
        ReadMessages(expected);
    }

    Y_UNIT_TEST_F(Backpressure, TFixture) {
        StartSession(Settings, 2_KB);
        const auto message = TMessage{100500, TString(900, 'c')};

        auto messages = std::vector{message};
        WriteMessages(0, messages, RowDispatcherId1, 1, PartitionId1);
        auto expected = std::vector{TWatermarkOr<TMessage>{message}};
        ReadMessages(expected);

        messages = {message, message, message};
        WriteMessages(1, messages, RowDispatcherId1, 1, PartitionId1);

        MockNewDataArrived(RowDispatcherId1, 1, PartitionId1);
        ASSERT_THROW(
            CaSetup->Runtime->GrabEdgeEvent<NFq::TEvRowDispatcher::TEvGetNextBatch>(RowDispatcherId1, TDuration::Seconds(0)),
            NActors::TEmptyEventQueueException);

        expected = {
            TWatermarkOr<TMessage>{message},
            TWatermarkOr<TMessage>{message},
            TWatermarkOr<TMessage>{message},
        };
        ReadMessages(expected);

        ExpectGetNextBatch(RowDispatcherId1, PartitionId1);
        messages = {Message2};
        MockMessageBatch(4, messages, RowDispatcherId1, 1, PartitionId1);

        expected = {TWatermarkOr<TMessage>{Message2}};
        ReadMessages(expected);
    }

    Y_UNIT_TEST_F(RowDispatcherIsRestarted2, TFixture) {
        StartSession(Settings);

        auto messages = std::vector{Message1, Message2};
        WriteMessages(0, messages, RowDispatcherId1, 1, PartitionId1);
        auto expected = std::vector{
            TWatermarkOr<TMessage>{Message1},
            TWatermarkOr<TMessage>{Message2},
        };
        ReadMessages(expected);

        MockDisconnected(RowDispatcherId1);
        MockConnected(RowDispatcherId1);
        MockUndelivered(RowDispatcherId1, 1);

        auto req = ExpectCoordinatorRequest(CoordinatorId1);
        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId1, PartitionId1}}, req->Cookie);
        ExpectStartSession({{PartitionId1, 2}}, RowDispatcherId1, 2);
        MockAck(RowDispatcherId1, 2, PartitionId1);

        messages = {Message3};
        WriteMessages(2, messages, RowDispatcherId1, 2, PartitionId1);
        expected = {TWatermarkOr<TMessage>{Message3}};
        ReadMessages(expected);
    }

    Y_UNIT_TEST_F(TwoPartitionsRowDispatcherIsRestarted, TFixture) {
        InitRdSource(Settings, 1_MB, PartitionId2 + 1);
        SourceRead<TMessage>(UVPairParser);
        ExpectCoordinatorChangesSubscribe();

        MockCoordinatorChanged(CoordinatorId1);
        auto req = ExpectCoordinatorRequest(CoordinatorId1);

        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId1, PartitionId1}, {RowDispatcherId2, PartitionId2}}, req->Cookie);
        ExpectStartSession({}, RowDispatcherId1, 1);
        ExpectStartSession({}, RowDispatcherId2, 2);
        MockAck(RowDispatcherId1, 1, PartitionId1);
        MockAck(RowDispatcherId2, 2, PartitionId2);

        auto messages = std::vector{Message1, Message2};
        WriteMessages(0, messages, RowDispatcherId1, 1, PartitionId1);
        auto expected = std::vector{
            TWatermarkOr<TMessage>{Message1},
            TWatermarkOr<TMessage>{Message2},
        };
        ReadMessages(expected);

        messages = {Message3};
        WriteMessages(0, messages, RowDispatcherId2, 2, PartitionId2);     // not read by CA
        MockStatistics(RowDispatcherId2, 10,  2, PartitionId2);

        // Restart node 2 (RowDispatcher2)
        MockDisconnected(RowDispatcherId1);
        MockConnected(RowDispatcherId1);
        MockUndelivered(RowDispatcherId2, 2);

        // session1 is still working
        messages = {Message4};
        WriteMessages(2, messages, RowDispatcherId1, 1, PartitionId1);

        // Reinit session to RowDispatcher2
        auto req2 = ExpectCoordinatorRequest(CoordinatorId1);
        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId1, PartitionId1}, {RowDispatcherId2, PartitionId2}}, req2->Cookie);
        ExpectStartSession({{PartitionId2, 10}}, RowDispatcherId2, 3);
        MockAck(RowDispatcherId2, 3, PartitionId2);

        messages = {Message4};
        WriteMessages(3, messages, RowDispatcherId1, 1, PartitionId1);
        WriteMessages(10, messages, RowDispatcherId2, 3, PartitionId2);

        expected = {
            TWatermarkOr<TMessage>{Message3},
            TWatermarkOr<TMessage>{Message4},
            TWatermarkOr<TMessage>{Message4},
            TWatermarkOr<TMessage>{Message4},
        };
        ReadMessages(expected);
    }

    Y_UNIT_TEST_F(IgnoreMessageIfNoSessions, TFixture) {
        StartSession(Settings);
        MockCoordinatorChanged(CoordinatorId2);
        MockUndelivered(RowDispatcherId1, 1);
        MockSessionError(RowDispatcherId1);
    }

    Y_UNIT_TEST_F(MetadataFields, TFixture) {
        TReadValueParser<TMessage> metadataUVParser = [](const NUdf::TUnboxedValue& item) -> std::vector<TMessage> {
<<<<<<< HEAD
            UNIT_ASSERT_VALUES_EQUAL(item.GetListLength(), 3);
            auto stringElement = item.GetElement(2);
            return { {item.GetElement(1).Get<ui64>(), TString(stringElement.AsStringRef())} };
=======
            UNIT_ASSERT_VALUES_EQUAL(item.GetListLength(), 4);
            // FIXME validate current status: SystemMetadata is unimplemented
            UNIT_ASSERT(item.GetElement(0).IsEmbedded());
            UNIT_ASSERT_EQUAL(item.GetElement(0).Get<ui64>(), 0);
            UNIT_ASSERT(item.GetElement(1).IsBoxed());
            UNIT_ASSERT_VALUES_EQUAL(item.GetElement(1).GetDictLength(), 0);
            auto stringElement = item.GetElement(3);
            return { { item.GetElement(2).Get<ui64>(), TString(stringElement.AsStringRef()) } };
>>>>>>> 28ab1ec1d17 (pq rd: fix __ydb_user_attributes placeholder with shared reading (#41617))
        };

        auto source = Settings;
        source.AddMetadataFields("_yql_sys_create_time");
        source.AddMetadataFields("_yql_sys_user_attributes");
        source.SetRowType(
            "[StructType; [[_yql_sys_create_time; [DataType; Uint32]]; [_yql_sys_user_attributes; [DictType; [DataType; String]; [DataType; "
            "String]]]; [dt; [DataType; Uint64]]; [value; [DataType; String]]]]");
        StartSession(source);

        auto messages = std::vector{Message1};
        WriteMessages(0, messages, RowDispatcherId1, 1, PartitionId1);
        auto expected = std::vector{TWatermarkOr<TMessage>{Message1}};
        ReadMessages(expected, metadataUVParser);
    }

    Y_UNIT_TEST_F(IgnoreCoordinatorResultIfWrongState, TFixture) {
        StartSession(Settings);

        auto messages = std::vector{Message1, Message2};
        WriteMessages(0, messages, RowDispatcherId1, 1, PartitionId1);
        auto expected = std::vector{
            TWatermarkOr<TMessage>{Message1},
            TWatermarkOr<TMessage>{Message2},
        };
        ReadMessages(expected);

        MockCoordinatorChanged(CoordinatorId2);
        auto req = ExpectCoordinatorRequest(CoordinatorId2);
        MockUndelivered(RowDispatcherId1, 1);
        auto req2 = ExpectCoordinatorRequest(CoordinatorId2);

        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId1, PartitionId1}}, req->Cookie);
        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId1, PartitionId1}}, req2->Cookie);
        ExpectStartSession({{PartitionId1, 2}}, RowDispatcherId1, 2);

        MockAck(RowDispatcherId1, 1, PartitionId1);
    }

    Y_UNIT_TEST_F(TestReadFromTopicFirstWatermark, TFixture) {
        StartSession(Settings);

        auto messages = std::vector<std::pair<TMaybe<TMessage>, TMaybe<TInstant>>>{
            {Message1, Nothing()},
            {Message2, TInstant::MicroSeconds(100)},
            {Message3, Nothing()},
            {Message4, Nothing()},
            {Message5, TInstant::MicroSeconds(200)},
            {Message6, TInstant::MicroSeconds(300)},
        };
        WriteMessages(0, messages, RowDispatcherId1, 1, PartitionId1);

        auto expected = std::vector{
            TWatermarkOr<TMessage>{Message1},
            TWatermarkOr<TMessage>{Message2},
            TWatermarkOr<TMessage>{TInstant::MicroSeconds(100)},
        };
        ReadMessages(expected);

        expected = {
            TWatermarkOr<TMessage>{Message3},
            TWatermarkOr<TMessage>{Message4},
            TWatermarkOr<TMessage>{Message5},
            TWatermarkOr<TMessage>{TInstant::MicroSeconds(200)},
        };
        ReadMessages(expected);

        expected = {
            TWatermarkOr<TMessage>{Message6},
            TWatermarkOr<TMessage>{TInstant::MicroSeconds(300)},
        };
        ReadMessages(expected);
    }

    Y_UNIT_TEST_F(TestReadFromTopicWatermarks1, TFixture) {
        StartSession(Settings);

        auto messages = std::vector<std::pair<TMaybe<TMessage>, TMaybe<TInstant>>>{{Message1, Nothing()}};
        WriteMessages(0, messages, RowDispatcherId1, 1, PartitionId1);

        messages = {
            {Message2, TInstant::MicroSeconds(100)},
            {Message3, Nothing()},
        };
        WriteMessages(1, messages, RowDispatcherId1, 1, PartitionId1);

        messages = {
            {Message4, Nothing()},
            {Message5, TInstant::MicroSeconds(200)},
            {Message6, TInstant::MicroSeconds(300)},
        };
        WriteMessages(3, messages, RowDispatcherId1, 1, PartitionId1);

        auto expected = std::vector{
            TWatermarkOr<TMessage>{Message1},
            TWatermarkOr<TMessage>{Message2},
            TWatermarkOr<TMessage>{TInstant::MicroSeconds(100)},
            TWatermarkOr<TMessage>{Message3},
            TWatermarkOr<TMessage>{Message4},
            TWatermarkOr<TMessage>{Message5},
            TWatermarkOr<TMessage>{TInstant::MicroSeconds(200)},
            TWatermarkOr<TMessage>{Message6},
            TWatermarkOr<TMessage>{TInstant::MicroSeconds(300)},
        };
        ReadMessages(expected);
    }

    Y_UNIT_TEST_F(TestWatermarksWhere, TFixture) {
        StartSession(Settings);

        auto messages = std::vector<std::pair<TMaybe<TMessage>, TMaybe<TInstant>>>{
            {Nothing(), TInstant::MicroSeconds(100)},
            {Message2, TInstant::MicroSeconds(200)},
            {Nothing(), TInstant::MicroSeconds(300)},
            {Nothing(), TInstant::MicroSeconds(400)},
            {Message5, TInstant::MicroSeconds(500)},
            {Message6, TInstant::MicroSeconds(600)},
        };
        WriteMessages(0, messages, RowDispatcherId1, 1, PartitionId1);

        auto expected = std::vector{
            TWatermarkOr<TMessage>{TInstant::MicroSeconds(100)},
            TWatermarkOr<TMessage>{Message2},
            TWatermarkOr<TMessage>{TInstant::MicroSeconds(200)},
            TWatermarkOr<TMessage>{TInstant::MicroSeconds(300)},
            TWatermarkOr<TMessage>{TInstant::MicroSeconds(400)},
            TWatermarkOr<TMessage>{Message5},
            TWatermarkOr<TMessage>{TInstant::MicroSeconds(500)},
            TWatermarkOr<TMessage>{Message6},
            TWatermarkOr<TMessage>{TInstant::MicroSeconds(600)},
        };
        ReadMessages(expected);
    }

    Y_UNIT_TEST_F(TestWatermarksWhereFalse, TFixture) {
        StartSession(Settings);

        auto messages = std::vector<std::pair<TMaybe<TMessage>, TMaybe<TInstant>>>{
            {Nothing(), TInstant::MicroSeconds(100)},
            {Nothing(), TInstant::MicroSeconds(200)},
        };
        WriteMessages(0, messages, RowDispatcherId1, 1, PartitionId1);

        auto expected = std::vector{TWatermarkOr<TMessage>{TInstant::MicroSeconds(100)}};
        ReadMessages(expected);

        expected = {TWatermarkOr<TMessage>{TInstant::MicroSeconds(200)}};
        ReadMessages(expected);
    }

    Y_UNIT_TEST(WatermarkCheckpointWithItemsInReadyBuffer) {
        TSourceState state;

        {
            TFixture f;
            f.StartSession(f.Settings);

            auto messages = std::vector<std::pair<TMaybe<TMessage>, TMaybe<TInstant>>>{
                {Message1, TInstant::MicroSeconds(100)},
                {Message2, TInstant::MicroSeconds(200)},
            };
            f.WriteMessages(0, messages, f.RowDispatcherId1, 1, PartitionId1);

            auto expected = std::vector{
                TWatermarkOr<TMessage>{Message1},
                TWatermarkOr<TMessage>{TInstant::MicroSeconds(100)},
            };
            f.ReadMessages(expected);

            messages = {
                {Message3, TInstant::MicroSeconds(300)},
                {Message4, TInstant::MicroSeconds(400)},
            };
            f.WriteMessages(2, messages, f.RowDispatcherId1, 1, PartitionId1);

            // read only watermark (1-st batch), items '3', '4' will stay in ready buffer inside Source actor
            expected = {
                TWatermarkOr<TMessage>{Message2},
                TWatermarkOr<TMessage>{TInstant::MicroSeconds(200)},
            };
            f.ReadMessages(expected);

            f.SaveSourceState(CreateCheckpoint(), state);
            Cerr << "State saved" << Endl;
        }
        {
            TFixture f;
            f.InitRdSource(f.Settings);
            f.LoadSource(state);
            f.SourceRead<TMessage>(UVPairParser);
            f.ExpectCoordinatorChangesSubscribe();

            f.MockCoordinatorChanged(f.CoordinatorId1);
            auto req = f.ExpectCoordinatorRequest(f.CoordinatorId1);

            f.MockCoordinatorResult(f.CoordinatorId1, {{f.RowDispatcherId1, PartitionId1}}, req->Cookie);
            f.ExpectStartSession({{PartitionId1, 2}}, f.RowDispatcherId1, 1);
            f.MockAck(f.RowDispatcherId1, 1, PartitionId1);

            // Since items '3', '4' weren't returned from source actor, they should be reread
            auto messages = std::vector<std::pair<TMaybe<TMessage>, TMaybe<TInstant>>>{
                {Message3, TInstant::MicroSeconds(300)},
                {Message4, TInstant::MicroSeconds(400)},
            };
            f.WriteMessages(2, messages, f.RowDispatcherId1, 1, PartitionId1);
            auto expected = std::vector{
                TWatermarkOr<TMessage>{Message3},
                TWatermarkOr<TMessage>{TInstant::MicroSeconds(300)},
                TWatermarkOr<TMessage>{Message4},
                TWatermarkOr<TMessage>{TInstant::MicroSeconds(400)},
            };
            f.ReadMessages(expected);
        }
    }

    Y_UNIT_TEST_F(RebalanceAfterDistributionReset, TFixture) {
        StartSession(Settings);
        MockCoordinatorDistributionReset(CoordinatorId1);

        auto req = ExpectCoordinatorRequest(CoordinatorId1);
        MockCoordinatorResult(CoordinatorId1, {{RowDispatcherId2, PartitionId1}}, req->Cookie);
        ExpectStartSession({}, RowDispatcherId2, 2);
        MockAck(RowDispatcherId2, 2, PartitionId1);
    }

    Y_UNIT_TEST_F(ReInitAfterTEvNoSession, TFixture) {
        StartSession(Settings);

        MockNoSession(RowDispatcherId1, 1);
        ExpectCoordinatorRequest(CoordinatorId1);
    }
}

} // namespace NYql::NDq
