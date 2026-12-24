#pragma once

#include "defs.h"

enum {
    EvFinished = EventSpaceBegin(TEvents::ES_PRIVATE),
};

class TActivityActor : public TActorBootstrapped<TActivityActor> {
    NUnitTest::TTestBase *Test = NUnitTest::NPrivate::GetCurrentTest();
    const ui64 TabletId;
    const ui32 GroupId;
    const TActorId Edge;
    const TString Prefix;
    ui32 Generation = 1;
    ui32 Step = 1;
    std::map<TLogoBlobID, TString> Committed;
    std::map<TLogoBlobID, TString> Inflight;
    ui32 ReadsInFlight = 0;
    ui32 NumWritesRemaining = 0;
    ui32 MaxWritesInFlight;
    TReplQuoter Quoter;

public:
    TActivityActor(ui64 tabletId, ui32 groupId, const TActorId& edge)
        : TabletId(tabletId)
        , GroupId(groupId)
        , Edge(edge)
        , Prefix(TStringBuilder() << "[" << TabletId << "@" << GroupId << "] ")
        , Quoter(10)
    {}

    void SendToProxy(TDuration timeout, IEventBase *ev) {
        TActivationContext::Schedule(timeout, CreateEventForBSProxy(SelfId(), MakeBlobStorageProxyID(GroupId), ev, 0));
    }

    void Bootstrap() {
        IssueInitialCheck();
        Become(&TThis::StateFunc);
    }

    void IssueInitialCheck() {
        YDB_LOG_NOTICE_COMP(NActorsServices::TEST, "Starting new cycle",
            {"prefix", Prefix},
            {"generation", Generation});
        NumWritesRemaining = 15 + RandomNumber<size_t>(10);
        MaxWritesInFlight = 1 + RandomNumber<size_t>(5);
        SendToProxy(TDuration::MilliSeconds(100 + RandomNumber(100u)), NActors::NewEvent<TEvBlobStorage::TEvStatus>(TInstant::Max()));
    }

    void Handle(TEvBlobStorage::TEvStatusResult::TPtr ev) {
        YDB_LOG_DEBUG_COMP(NActorsServices::TEST, "Got",
            {"prefix", Prefix},
            {"TEvStatusResult", ev->Get()->ToString()});
        if (ev->Get()->Status != NKikimrProto::OK) {
            IssueInitialCheck();
        } else {
            IssueBlock();
        }
    }

    void IssueBlock() {
        if (Generation == 1) {
            IssueDiscover();
        } else {
            SendToProxy(TDuration::MilliSeconds(100), NActors::NewEvent<TEvBlobStorage::TEvBlock>(TabletId, Generation - 1, TInstant::Max()));
        }
    }

    void Handle(TEvBlobStorage::TEvBlockResult::TPtr ev) {
        YDB_LOG_DEBUG_COMP(NActorsServices::TEST, "Got",
            {"prefix", Prefix},
            {"TEvBlockResult", ev->Get()->ToString()});
        UNIT_ASSERT_C(ev->Get()->Status == NKikimrProto::OK || ev->Get()->Status == NKikimrProto::ALREADY ||
            ev->Get()->Status == NKikimrProto::RACE, ev->Get()->Print(false));
        if (ev->Get()->Status == NKikimrProto::OK || ev->Get()->Status == NKikimrProto::ALREADY) {
            IssueDiscover();
        } else {
            IssueBlock();
        }
    }

    void IssueDiscover() {
        SendToProxy(TDuration::MilliSeconds(100), NActors::NewEvent<TEvBlobStorage::TEvDiscover>(TabletId, 0, false, false, TInstant::Max(), 0, true));
    }

    void Handle(TEvBlobStorage::TEvDiscoverResult::TPtr ev) {
        YDB_LOG_DEBUG_COMP(NActorsServices::TEST, "Got",
            {"prefix", Prefix},
            {"TEvDiscoverResult", ev->Get()->ToString()});
        if (Generation == 1) {
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrProto::NODATA, ev->Get()->Print(false));
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrProto::OK, ev->Get()->Print(false));
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Id, Committed.rbegin()->first);
        }
        IssueRangeRead();
    }

    void IssueRangeRead() {
        const TLogoBlobID from(TabletId, Generation - 1, 0, 0, 0, 0);
        const TLogoBlobID to(TabletId, Generation - 1, Max<ui32>(), 0, TLogoBlobID::MaxBlobSize, TLogoBlobID::MaxCookie);
        auto msg = NActors::MakeEventUnique<TEvBlobStorage::TEvRange>(TabletId, from, to, true, TInstant::Max(), true);
        YDB_LOG_DEBUG_COMP(NActorsServices::TEST, "Sending",
            {"prefix", Prefix},
            {"TEvRange", msg->ToString()});
        SendToProxy(TDuration::MilliSeconds(100), msg.release());
    }

    void Handle(TEvBlobStorage::TEvRangeResult::TPtr ev) {
        YDB_LOG_DEBUG_COMP(NActorsServices::TEST, "Got",
            {"prefix", Prefix},
            {"TEvRangeResult", ev->Get()->ToString()});
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrProto::OK, ev->Get()->Print(false));
        TDuration timeout = TDuration::MilliSeconds(100);
        for (const auto& item : ev->Get()->Responses) {
            SendToProxy(timeout, NActors::NewEvent<TEvBlobStorage::TEvGet>(item.Id, 0, 0, TInstant::Max(),
                NKikimrBlobStorage::EGetHandleClass::FastRead, true));
            timeout += TDuration::MilliSeconds(10);
            ++ReadsInFlight;
        }
        if (!ReadsInFlight) {
            UNIT_ASSERT(Committed.empty());
            IssueCollectGarbage();
        }
    }

    void Handle(TEvBlobStorage::TEvGetResult::TPtr ev) {
        YDB_LOG_DEBUG_COMP(NActorsServices::TEST, "Got",
            {"prefix", Prefix},
            {"TEvGetResult", ev->Get()->ToString()});
        auto *msg = ev->Get();
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrProto::OK, ev->Get()->Print(false));
        UNIT_ASSERT_VALUES_EQUAL(msg->ResponseSz, 1);
        auto& response = msg->Responses[0];
        UNIT_ASSERT_VALUES_EQUAL(response.Status, NKikimrProto::OK);
        UNIT_ASSERT_EQUAL(response.Status, NKikimrProto::OK);
        if (Committed.count(response.Id)) {
            UNIT_ASSERT_VALUES_EQUAL(Committed.at(response.Id), response.Buffer.ConvertToString());
            Committed.erase(response.Id);
        }
        if (!--ReadsInFlight) {
            std::vector<TLogoBlobID> ids;
            for (const auto& [blobId, _] : Committed) {
                ids.push_back(blobId);
            }
            UNIT_ASSERT_C(Committed.empty(), FormatList(ids));
            IssueCollectGarbage();
        }
    }

    void IssueCollectGarbage() {
        if (Generation == 1) {
            IssueWrites();
        } else {
            auto msg = NActors::MakeEventUnique<TEvBlobStorage::TEvCollectGarbage>(TabletId, Generation, 1, 0, true,
                Generation - 1, Max<ui32>(), nullptr, nullptr, TInstant::Max(), false, TWriteSource::Unknown, false);
            YDB_LOG_DEBUG_COMP(NActorsServices::TEST, "Sending",
                {"prefix", Prefix},
                {"TEvCollectGarbage", msg->ToString()});
            SendToProxy(TDuration::MilliSeconds(100), msg.release());
        }
    }

    void Handle(TEvBlobStorage::TEvCollectGarbageResult::TPtr ev) {
        YDB_LOG_DEBUG_COMP(NActorsServices::TEST, "Got",
            {"prefix", Prefix},
            {"TEvCollectGarbageResult", ev->Get()->ToString()});
        UNIT_ASSERT_C(ev->Get()->Status == NKikimrProto::OK || ev->Get()->Status == NKikimrProto::ALREADY, ev->Get()->Print(false));
        IssueWrites();
    }

    TString GenerateBuffer() {
        size_t len = 10 + RandomNumber<size_t>(32);
        TString buffer = TString::Uninitialized(len);
        char *data = buffer.Detach();
        std::generate(data, data + len, TReallyFastRng32(TabletId ^ Step));
        return buffer;
    }

    void IssueWrites() {
        for (; Inflight.size() < MaxWritesInFlight && NumWritesRemaining; --NumWritesRemaining) {
            TString buffer = GenerateBuffer();
            const TLogoBlobID id(TabletId, Generation, Step++, 0, buffer.size(), 0);
            YDB_LOG_DEBUG_COMP(NActorsServices::TEST, "Sending TEvPut",
                {"prefix", Prefix},
                {"id", id});
            SendToProxy(Quoter.Take(TActivationContext::Monotonic(), 1), NActors::NewEvent<TEvBlobStorage::TEvPut>(id, buffer, TInstant::Max()));
            Inflight.emplace(id, std::move(buffer));
        }
        if (!NumWritesRemaining && Inflight.empty()) {
            ++Generation;
            IssueInitialCheck();
        }
    }

    void Handle(TEvBlobStorage::TEvPutResult::TPtr ev) {
        YDB_LOG_DEBUG_COMP(NActorsServices::TEST, "Got",
            {"prefix", Prefix},
            {"TEvPutResult", ev->Get()->ToString()});
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Status, NKikimrProto::OK, ev->Get()->Print(false));
        auto it = Inflight.find(ev->Get()->Id);
        UNIT_ASSERT(it != Inflight.end());
        Committed.emplace(*it);
        Inflight.erase(it);
        IssueWrites();
    }

    void Handle(TEvents::TEvPoison::TPtr ev) {
        TActivationContext::Send(IEventHandle::Create(EvFinished, 0, ev->Sender, SelfId(), {}, 0));
        PassAway();
    }

    STRICT_STFUNC(StateFunc,
        hFunc(TEvBlobStorage::TEvStatusResult, Handle);
        hFunc(TEvBlobStorage::TEvBlockResult, Handle);
        hFunc(TEvBlobStorage::TEvDiscoverResult, Handle);
        hFunc(TEvBlobStorage::TEvRangeResult, Handle);
        hFunc(TEvBlobStorage::TEvGetResult, Handle);
        hFunc(TEvBlobStorage::TEvPutResult, Handle);
        hFunc(TEvBlobStorage::TEvCollectGarbageResult, Handle);
        hFunc(TEvents::TEvPoison, Handle);
    )
};
