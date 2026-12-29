#include <ydb/library/actors/core/event_pb.h>
#include <ydb/library/actors/interconnect/interconnect_channel.h>
#include <ydb/library/actors/interconnect/interconnect_counters.h>
#include <ydb/library/actors/interconnect/outgoing_stream.h>
#include <ydb/library/actors/interconnect/ut/protos/interconnect_test.pb.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/wilson/wilson_uploader.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/registar.h>

#include <optional>

using namespace NActors;

namespace {

struct TEvTestSerialization : public TEventPB<TEvTestSerialization, NInterconnectTest::TEvTestSerialization, 123> {};

struct TEvLyingXdcSection
    : TEventPB<TEvLyingXdcSection, NInterconnectTest::TEvTestSerialization, 124>
{
    TEventSerializationInfo CreateSerializationInfo(bool allowExternalDataChannel) const override {
        if (!allowExternalDataChannel) {
            return {};
        }
        TEventSerializationInfo info;
        info.IsExtendedFormat = true;
        info.Sections.push_back(TEventSectionInfo{0, EventMaxByteSize + 1, 0, 0, false, false});
        return info;
    }
};

struct TXdcPushData {
    EXdcCommand Command = EXdcCommand::PUSH_DATA;
    ui16 Size = 0;
    std::optional<ui32> Checksum;
};

struct TSerializedEvent {
    TVector<TXdcPushData> PushData;
    TString MainStreamData;
    TString XdcPayloadData;
    ui32 DescriptorFlags = 0;
    bool HasDescriptor = false;
};

TString ProduceString(NInterconnect::TOutgoingStream& stream) {
    TVector<TConstIoVec> data;
    stream.ProduceIoVec(data, 1024, Max<size_t>());

    TString result;
    for (const auto& [ptr, len] : data) {
        result.append(static_cast<const char*>(ptr), len);
    }
    return result;
}

void SkipDeclareSection(const char** ptr, const char* end) {
    const ui64 headroom = NInterconnect::NDetail::DeserializeNumber(ptr, end);
    const ui64 size = NInterconnect::NDetail::DeserializeNumber(ptr, end);
    const ui64 tailroom = NInterconnect::NDetail::DeserializeNumber(ptr, end);
    const ui64 alignment = NInterconnect::NDetail::DeserializeNumber(ptr, end);

    UNIT_ASSERT_VALUES_UNEQUAL(headroom, Max<ui64>());
    UNIT_ASSERT_VALUES_UNEQUAL(size, Max<ui64>());
    UNIT_ASSERT_VALUES_UNEQUAL(tailroom, Max<ui64>());
    UNIT_ASSERT_VALUES_UNEQUAL(alignment, Max<ui64>());
}

TVector<TXdcPushData> ExtractPushDataCommands(const TString& packet, ui32* descriptorFlags, bool* hasDescriptor) {
    UNIT_ASSERT_C(packet.size() >= sizeof(TTcpPacketHeader_v2), "packet is too short");

    TVector<TXdcPushData> result;
    const char* ptr = packet.data() + sizeof(TTcpPacketHeader_v2);
    const char* end = packet.data() + packet.size();

    while (ptr < end) {
        UNIT_ASSERT_C(static_cast<size_t>(end - ptr) >= sizeof(TChannelPart), "missing channel part header");

        TChannelPart part;
        memcpy(&part, ptr, sizeof(part));
        ptr += sizeof(part);

        UNIT_ASSERT_C(static_cast<size_t>(end - ptr) >= part.Size, "invalid channel part payload size");
        const char* partEnd = ptr + part.Size;

        if (!part.IsXdc()) {
            if (part.IsLastPart()) {
                UNIT_ASSERT_VALUES_EQUAL(part.Size, sizeof(TEventDescr2));
                TEventDescr2 descr;
                memcpy(&descr, ptr, sizeof(descr));
                *descriptorFlags = descr.Flags;
                *hasDescriptor = true;
            }
            ptr = partEnd;
            continue;
        }

        while (ptr < partEnd) {
            const auto cmd = static_cast<EXdcCommand>(*ptr++);
            switch (cmd) {
                case EXdcCommand::DECLARE_SECTION:
                case EXdcCommand::DECLARE_SECTION_INLINE:
                case EXdcCommand::DECLARE_SECTION_RDMA:
                    SkipDeclareSection(&ptr, partEnd);
                    break;

                case EXdcCommand::PUSH_DATA: {
                    constexpr size_t cmdLen = sizeof(ui16) + sizeof(ui32);
                    UNIT_ASSERT_C(static_cast<size_t>(partEnd - ptr) >= cmdLen, "invalid PUSH_DATA command");

                    const ui16 size = ReadUnaligned<ui16>(ptr);
                    ptr += sizeof(ui16);
                    const ui32 checksum = ReadUnaligned<ui32>(ptr);
                    ptr += sizeof(ui32);

                    result.push_back(TXdcPushData{
                        .Command = cmd,
                        .Size = size,
                        .Checksum = checksum,
                    });
                    break;
                }

                case EXdcCommand::PUSH_DATA_NO_CHECKSUMS: {
                    UNIT_ASSERT_C(static_cast<size_t>(partEnd - ptr) >= sizeof(ui16),
                        "invalid PUSH_DATA_NO_CHECKSUMS command");

                    const ui16 size = ReadUnaligned<ui16>(ptr);
                    ptr += sizeof(ui16);

                    result.push_back(TXdcPushData{
                        .Command = cmd,
                        .Size = size,
                        .Checksum = std::nullopt,
                    });
                    break;
                }

                case EXdcCommand::RDMA_READ:
                case EXdcCommand::RDMA_READ_NO_CHECKSUMS: {
                    UNIT_ASSERT_C(static_cast<size_t>(partEnd - ptr) >= sizeof(ui16), "invalid RDMA_READ command");
                    const ui16 credsSerializedSize = ReadUnaligned<ui16>(ptr);
                    ptr += sizeof(ui16);
                    UNIT_ASSERT_C(static_cast<size_t>(partEnd - ptr) >= credsSerializedSize + sizeof(ui32),
                        "invalid RDMA_READ payload");
                    ptr += credsSerializedSize + sizeof(ui32);
                    break;
                }

                default:
                    UNIT_FAIL("unknown XDC command");
            }
        }
    }

    return result;
}

TSerializedEvent SerializeEvent(bool useXxhash, bool allowDisablingPayloadChecksums, ui32 eventFlags, ui8 traceLevel = 0) {
    auto common = MakeIntrusive<TInterconnectProxyCommon>();
    common->MonCounters = MakeIntrusive<NMonitoring::TDynamicCounters>();

    std::shared_ptr<IInterconnectMetrics> metrics = CreateInterconnectCounters(common);
    metrics->SetPeerInfo("peer", "1", "peer");

    auto releaseCallback = [](THolder<IEventBase>) {};
    TEventHolderPool pool(common, releaseCallback);

    TSessionParams params;
    params.UseExternalDataChannel = true;
    params.UseXxhash = useXxhash;
    params.AllowDisablingPayloadChecksums = allowDisablingPayloadChecksums;

    TEventOutputChannel channel(1, 1, 64 << 20, metrics, params, nullptr);

    auto* ev = new TEvTestSerialization;
    ev->Record.SetBlobID(1);
    ev->Record.SetBuffer("metadata");
    ev->AddPayload(TRope(TString(5000, 'x')));
    UNIT_ASSERT(ev->AllowExternalDataChannel());

    auto evHandle = MakeHolder<IEventHandle>(
        TActorId(),
        TActorId(),
        ev,
        eventFlags, 0, nullptr,
        traceLevel ? NWilson::TTraceId::NewTraceId(traceLevel, 4095) : NWilson::TTraceId());

    channel.Push(*evHandle, pool, TInstant::Zero());

    NInterconnect::TOutgoingStream mainStream;
    NInterconnect::TOutgoingStream xdcStream;
    TTcpPacketOutTask task(params, mainStream, xdcStream);

    UNIT_ASSERT(channel.FeedBuf(task, 1));
    task.Finish(1, 0);

    TSerializedEvent result;
    result.MainStreamData = ProduceString(mainStream);
    result.XdcPayloadData = ProduceString(xdcStream);
    result.PushData = ExtractPushDataCommands(result.MainStreamData, &result.DescriptorFlags, &result.HasDescriptor);
    return result;
}

ui32 CalculateExpectedChecksum(const TString& payload, bool useXxhash) {
    if (useXxhash) {
        return XXH3_64bits(payload.data(), payload.size());
    }
    return Crc32cExtendMSanCompatible(0, payload.data(), payload.size());
}

ui32 CalculateExpectedMainChannelChecksum(TString packet, bool useXxhash) {
    UNIT_ASSERT_C(packet.size() >= sizeof(TTcpPacketHeader_v2), "packet is too short");

    TTcpPacketHeader_v2 header;
    memcpy(&header, packet.data(), sizeof(header));
    header.Checksum = 0;
    memcpy(&packet[0], &header, sizeof(header));

    return CalculateExpectedChecksum(packet, useXxhash);
}

void AssertMainChannelChecksum(const TSerializedEvent& event, bool useXxhash) {
    UNIT_ASSERT_C(event.MainStreamData.size() >= sizeof(TTcpPacketHeader_v2), "packet is too short");

    TTcpPacketHeader_v2 header;
    memcpy(&header, event.MainStreamData.data(), sizeof(header));

    UNIT_ASSERT_VALUES_EQUAL(header.PayloadLength, event.MainStreamData.size() - sizeof(TTcpPacketHeader_v2));
    UNIT_ASSERT_VALUES_UNEQUAL(header.Checksum, 0u);
    UNIT_ASSERT_VALUES_EQUAL(header.Checksum, CalculateExpectedMainChannelChecksum(event.MainStreamData, useXxhash));
}

void AssertSinglePushData(const TSerializedEvent& event, ui32 expectedFlags, bool useXxhash) {
    AssertMainChannelChecksum(event, useXxhash);
    UNIT_ASSERT(event.HasDescriptor);
    UNIT_ASSERT_VALUES_EQUAL(event.PushData.size(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(event.PushData.front().Size, event.XdcPayloadData.size());
    UNIT_ASSERT_VALUES_EQUAL(event.DescriptorFlags & IEventHandle::FlagDisablePayloadChecksums, expectedFlags);
}

void AssertDisabledPayloadChecksums(bool useXxhash) {
    const TSerializedEvent event = SerializeEvent(
        useXxhash,
        true /*allow disabling checksums*/,
        IEventHandle::FlagDisablePayloadChecksums);

    AssertSinglePushData(event, IEventHandle::FlagDisablePayloadChecksums, useXxhash);

    const TXdcPushData& pushData = event.PushData.front();
    UNIT_ASSERT(pushData.Command == EXdcCommand::PUSH_DATA_NO_CHECKSUMS);
    UNIT_ASSERT(!pushData.Checksum);
}

void AssertChecksumsWhenEventFlagIsNotSet(bool useXxhash) {
    const TSerializedEvent event = SerializeEvent(
        useXxhash,
        true /*allow disabling checksums*/,
        0);

    AssertSinglePushData(event, 0, useXxhash);

    const TXdcPushData& pushData = event.PushData.front();
    UNIT_ASSERT(pushData.Command == EXdcCommand::PUSH_DATA);
    UNIT_ASSERT(pushData.Checksum);
    UNIT_ASSERT_VALUES_EQUAL(*pushData.Checksum, CalculateExpectedChecksum(event.XdcPayloadData, useXxhash));
}

void AssertChecksumsWhenDisablingIsNotNegotiated(bool useXxhash) {
    const TSerializedEvent event = SerializeEvent(
        useXxhash,
        false /*allow disabling checksums*/,
        IEventHandle::FlagDisablePayloadChecksums);

    AssertSinglePushData(event, IEventHandle::FlagDisablePayloadChecksums, useXxhash);

    const TXdcPushData& pushData = event.PushData.front();
    UNIT_ASSERT(pushData.Command == EXdcCommand::PUSH_DATA);
    UNIT_ASSERT(pushData.Checksum);
    UNIT_ASSERT_VALUES_EQUAL(*pushData.Checksum, CalculateExpectedChecksum(event.XdcPayloadData, useXxhash));
}

class TProcessUndeliveredActor : public TActorBootstrapped<TProcessUndeliveredActor> {
public:
    TProcessUndeliveredActor(TActorId replyTo, bool completeSerializer)
        : ReplyTo(replyTo)
        , CompleteSerializer(completeSerializer)
    {}

    void Bootstrap() {
        auto common = MakeIntrusive<TInterconnectProxyCommon>();
        common->MonCounters = MakeIntrusive<NMonitoring::TDynamicCounters>();

        std::shared_ptr<IInterconnectMetrics> metrics = CreateInterconnectCounters(common);
        metrics->SetPeerInfo("peer", "1", "peer");

        auto releaseCallback = [](THolder<IEventBase>) {};
        TEventHolderPool pool(common, releaseCallback);

        TSessionParams params;
        params.AllowRdmaSendReceive = !CompleteSerializer;

        auto memPool = CompleteSerializer
            ? std::shared_ptr<NInterconnect::NRdma::IMemPool>()
            : NInterconnect::NRdma::CreateDummyMemPool(true);
        TEventOutputChannel channel(1, 1, CompleteSerializer ? 1 : 64 << 20,
            metrics, params, memPool);

        auto* ev = new TEvTestSerialization;
        ev->Record.SetBuffer(CompleteSerializer
            ? TString("serialized event larger than configured limit")
            : TString(2 * TTcpPacketBuf::PacketDataLen, 'X'));
        auto evHandle = MakeHolder<IEventHandle>(
            SelfId(), ReplyTo, ev, IEventHandle::FlagTrackDelivery);
        channel.Push(*evHandle, pool, TInstant::Zero());

        NInterconnect::TOutgoingStream mainStream(memPool);
        NInterconnect::TOutgoingStream xdcStream;
        if (!CompleteSerializer) {
            Y_ABORT_UNLESS(mainStream.PreallocateForWriting(
                TTcpPacketBuf::FullPacketSize));
        }
        TTcpPacketOutTask task(params, mainStream, xdcStream, !CompleteSerializer);

        if (CompleteSerializer) {
            bool eventTooLarge = false;
            try {
                channel.FeedBuf(task, 1);
            } catch (const TExSerializedEventTooLarge&) {
                eventTooLarge = true;
            }
            Y_ABORT_UNLESS(eventTooLarge);
        } else {
            Y_ABORT_UNLESS(!channel.FeedBuf(task, 1));
        }
        Y_ABORT_UNLESS(channel.State == TEventOutputChannel::EState::BODY);
        channel.ProcessUndelivered(pool, nullptr);

        PassAway();
    }

private:
    const TActorId ReplyTo;
    const bool CompleteSerializer;
};

void AssertXdcDeclareNotSerialized(IEventBase* ev, ui32 maxSerializedEventSize) {
    auto common = MakeIntrusive<TInterconnectProxyCommon>();
    common->MonCounters = MakeIntrusive<NMonitoring::TDynamicCounters>();

    std::shared_ptr<IInterconnectMetrics> metrics = CreateInterconnectCounters(common);
    metrics->SetPeerInfo("peer", "1", "peer");

    auto releaseCallback = [](THolder<IEventBase>) {};
    TEventHolderPool pool(common, releaseCallback);

    TSessionParams params;
    params.UseExternalDataChannel = true;

    TEventOutputChannel channel(1, 1, maxSerializedEventSize, metrics, params, nullptr);
    auto evHandle = MakeHolder<IEventHandle>(TActorId(), TActorId(), ev);
    channel.Push(*evHandle, pool, TInstant::Zero());

    NInterconnect::TOutgoingStream mainStream;
    NInterconnect::TOutgoingStream xdcStream;
    TTcpPacketOutTask task(params, mainStream, xdcStream);

    UNIT_ASSERT_EXCEPTION(channel.FeedBuf(task, 1), TExSerializedEventTooLarge);
    UNIT_ASSERT(channel.State == TEventOutputChannel::EState::BODY);
    UNIT_ASSERT(ProduceString(xdcStream).empty());
}

} // namespace

Y_UNIT_TEST_SUITE(EventOutputChannel) {
    Y_UNIT_TEST(QueueTraceHasLocalClockBoundariesAtMaximumVerbosity) {
        class TSerializeActor : public TActorBootstrapped<TSerializeActor> {
        public:
            TSerializeActor(TActorId edge, ui8 level)
                : Edge(edge), Level(level) {}
            void Bootstrap() {
                SerializeEvent(false, false, 0, Level);
                Send(Edge, new TEvents::TEvWakeup());
                PassAway();
            }
            TActorId Edge;
            ui8 Level;
        };
        TTestActorRuntimeBase runtime;
        runtime.Initialize();
        const auto edge = runtime.AllocateEdgeActor();
        const auto uploader = runtime.AllocateEdgeActor();
        runtime.RegisterService(NWilson::MakeWilsonUploaderId(), uploader);
        TVector<NWilson::NTraceProto::Span> spans;
        const auto observer = runtime.AddObserver<NWilson::TEvWilson>([&](NWilson::TEvWilson::TPtr& ev) {
            spans.push_back(ev->Get()->Span);
            // Edge mailboxes retain unconsumed events between dispatches.
            ev.Reset();
        });
        for (ui8 level : {0, 14, 15}) {
            spans.clear();
            runtime.Register(new TSerializeActor(edge, level));
            runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge);
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
            UNIT_ASSERT_VALUES_EQUAL(spans.size(), level == 15 ? 1u : 0u);
            if (!spans.empty()) {
                const auto& span = spans.front();
                UNIT_ASSERT_VALUES_EQUAL(span.name(), "Interconnect.Queue");
                UNIT_ASSERT_VALUES_EQUAL(span.events_size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(span.events(0).name(), "FeedBuf:INITIAL");
                UNIT_ASSERT_VALUES_EQUAL(span.events(1).name(), "descriptor buffered");
                bool epoch = false, boundary = false;
                for (const auto& attr : span.attributes()) {
                    epoch |= attr.key() == "ydb.process.epoch";
                    boundary |= attr.key() == "ydb.ic.end_boundary" && attr.value().string_value() == "descriptor_buffered";
                }
                UNIT_ASSERT(epoch && boundary);
            }
        }
    }

    Y_UNIT_TEST(GluesSmallMainChannelProtobufEventsIntoSingleSpan) {
        auto common = MakeIntrusive<TInterconnectProxyCommon>();
        common->MonCounters = MakeIntrusive<NMonitoring::TDynamicCounters>();

        std::shared_ptr<IInterconnectMetrics> metrics = CreateInterconnectCounters(common);
        metrics->SetPeerInfo("peer", "1", "peer");

        auto releaseCallback = [](THolder<IEventBase>) {};
        TEventHolderPool pool(common, releaseCallback);

        TSessionParams params;
        TEventOutputChannel channel(1, 1, 64 << 20, metrics, params, nullptr);

        for (ui64 blobId : {1, 2}) {
            auto* ev = new TEvTestSerialization;
            ev->Record.SetBlobID(blobId);
            auto evHandle = MakeHolder<IEventHandle>(TActorId(), TActorId(), ev);
            channel.Push(*evHandle, pool, TInstant::Zero());
        }

        NInterconnect::TOutgoingStream mainStream;
        NInterconnect::TOutgoingStream xdcStream;
        TTcpPacketOutTask task(params, mainStream, xdcStream);

        UNIT_ASSERT(channel.FeedBuf(task, 1));
        UNIT_ASSERT(channel.FeedBuf(task, 1));
        task.Finish(1, 0);

        UNIT_ASSERT_VALUES_EQUAL(mainStream.GetSendQueueSize(), 1u);

        TVector<TConstIoVec> data;
        mainStream.ProduceIoVec(data, 1024, Max<size_t>());
        UNIT_ASSERT_VALUES_EQUAL(data.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(data.front().Size, task.GetPacketSize());
    }

    Y_UNIT_TEST(PropagatesSerializedEventTooLargeFromCoroutineSerializer) {
        auto common = MakeIntrusive<TInterconnectProxyCommon>();
        common->MonCounters = MakeIntrusive<NMonitoring::TDynamicCounters>();

        std::shared_ptr<IInterconnectMetrics> metrics = CreateInterconnectCounters(common);
        metrics->SetPeerInfo("peer", "1", "peer");

        auto releaseCallback = [](THolder<IEventBase>) {};
        TEventHolderPool pool(common, releaseCallback);

        TSessionParams params;
        TEventOutputChannel channel(1, 1, 1, metrics, params, nullptr);

        auto* ev = new TEvTestSerialization;
        ev->Record.SetBuffer("serialized event larger than configured limit");
        auto evHandle = MakeHolder<IEventHandle>(TActorId(), TActorId(), ev);
        channel.Push(*evHandle, pool, TInstant::Zero());

        NInterconnect::TOutgoingStream mainStream;
        NInterconnect::TOutgoingStream xdcStream;
        TTcpPacketOutTask task(params, mainStream, xdcStream);

        UNIT_ASSERT_EXCEPTION(channel.FeedBuf(task, 1), TExSerializedEventTooLarge);
    }

    Y_UNIT_TEST(AbortsActiveCoroutineSerializerOnUndelivered) {
        TTestActorRuntimeBase runtime;
        runtime.Initialize();

        const TActorId edge = runtime.AllocateEdgeActor();
        runtime.Register(new TProcessUndeliveredActor(edge, false));

        TAutoPtr<IEventHandle> handle;
        const auto* event = runtime.GrabEdgeEvent<TEvents::TEvUndelivered>(handle);
        UNIT_ASSERT_VALUES_EQUAL(event->SourceType, TEvTestSerialization::EventType);
        UNIT_ASSERT_VALUES_EQUAL(event->Reason, TEvents::TEvUndelivered::Disconnected);
    }

    Y_UNIT_TEST(ReleasesCompletedCoroutineSerializerOnUndelivered) {
        TTestActorRuntimeBase runtime;
        runtime.Initialize();

        const TActorId edge = runtime.AllocateEdgeActor();
        runtime.Register(new TProcessUndeliveredActor(edge, true));

        TAutoPtr<IEventHandle> handle;
        const auto* event = runtime.GrabEdgeEvent<TEvents::TEvUndelivered>(handle);
        UNIT_ASSERT_VALUES_EQUAL(event->SourceType, TEvTestSerialization::EventType);
        UNIT_ASSERT_VALUES_EQUAL(event->Reason, TEvents::TEvUndelivered::Disconnected);
    }

    Y_UNIT_TEST(DisabledPayloadChecksums) {
        AssertDisabledPayloadChecksums(false);
        AssertDisabledPayloadChecksums(true);
    }

    Y_UNIT_TEST(EnabledPayloadChecksums) {
        AssertChecksumsWhenEventFlagIsNotSet(false);
        AssertChecksumsWhenEventFlagIsNotSet(true);
    }

    Y_UNIT_TEST(DisablingChecksumsNotNegotiated) {
        AssertChecksumsWhenDisablingIsNotNegotiated(false);
        AssertChecksumsWhenDisablingIsNotNegotiated(true);
    }

    Y_UNIT_TEST(RejectsOversizedXdcDeclare) {
        auto* ev = new TEvTestSerialization;
        ev->AddPayload(TRope(TString(8192, 'x')));
        UNIT_ASSERT(ev->AllowExternalDataChannel());
        UNIT_ASSERT_GT(ev->CalculateSerializedSize(), 1024u);
        AssertXdcDeclareNotSerialized(ev, 1024);
    }

    Y_UNIT_TEST(RejectsXdcDeclareWhenSectionExceedsEventMaxByteSize) {
        auto* ev = new TEvLyingXdcSection;
        ev->Record.SetBlobID(1);
        UNIT_ASSERT_GT(ev->CalculateSerializedSize(), 0u);
        AssertXdcDeclareNotSerialized(ev, EventMaxByteSize);
    }
}
