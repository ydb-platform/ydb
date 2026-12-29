#include "defs.h"
#include "dsproxy_env_mock_ut.h"
#include "dsproxy_test_state_ut.h"

#include <ydb/core/blobstorage/dsproxy/dsproxy_put_impl.h>
#include <ydb/core/blobstorage/dsproxy/dsproxy_request_reporting.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>

#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/testlib/actor_helpers.h>

#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <library/cpp/cgiparam/cgiparam.h>

namespace NKikimr {

extern const char* GetZeroDataAddrForTestOnly();

namespace NDSProxyPutTest {

Y_UNIT_TEST_SUITE(TDSProxyPutTest) {

TString AlphaData(ui32 size) {
    TString data = TString::Uninitialized(size);
    ui8 *p = (ui8*)(void*)data.Detach();
    for (ui32 offset = 0; offset < size; ++offset) {
        p[offset] = (ui8)offset;
    }
    return data;
}

class TRcBufCustomBackend : public IContiguousChunk {
    TString Buffer;
public:
    TRcBufCustomBackend(size_t sz)
    {
        Buffer.resize(sz);
    }

    TContiguousSpan GetData() const override {
        return {Buffer.data(), Buffer.size()};
    }

    TMutableContiguousSpan UnsafeGetDataMut() override {
        return {const_cast<char*>(Buffer.data()), Buffer.size()};
    }

    size_t GetOccupiedMemorySize() const override {
        return Buffer.capacity();
    }

    IContiguousChunk::TPtr Clone() override {
        return this;
    }

    EInnerType GetInnerType() const noexcept override {
        return RDMA_MEM_REG;
    }
};

class TRcBufTestAllocator final : public IRcBufAllocator {
public:
    TRcBuf AllocRcBuf(size_t size, size_t headRoom, size_t tailRoom) noexcept {
        auto region = MakeIntrusive<TRcBufCustomBackend>(size + headRoom + tailRoom);
        return TRcBuf(IContiguousChunk::TPtr(region));
    }

    TRcBuf AllocPageAlignedRcBuf(size_t size, size_t tailRoom) noexcept {
        return AllocRcBuf(size, 0, tailRoom);
    }
};

void TestPutMaxPartCountOnHandoff(TErasureType::EErasureSpecies erasureSpecies, bool zeroPages) {
    TRcBufTestAllocator rcBufAllocator;

    TActorSystemStub actorSystemStub;
    i32 size = 786;
    TLogoBlobID blobId(72075186224047637, 1, 863, 1, size, 24576);
    TString data = AlphaData(size);

    const ui32 groupId = 0;
    TBlobStorageGroupType groupType(erasureSpecies);
    const ui32 domainCount = groupType.BlobSubgroupSize();;

    TGroupMock group(groupId, erasureSpecies, domainCount, 1, 1);
    TIntrusivePtr<TGroupQueues> groupQueues = group.MakeGroupQueues();

    TIntrusivePtr<::NMonitoring::TDynamicCounters> counters(new ::NMonitoring::TDynamicCounters());
    TIntrusivePtr<TDsProxyNodeMon> nodeMon(new TDsProxyNodeMon(counters, true));
    TIntrusivePtr<TBlobStorageGroupProxyMon> mon(new TBlobStorageGroupProxyMon(counters, counters, counters,
                group.GetInfo(), nodeMon, false));

    TLogContext logCtx(NKikimrServices::BS_PROXY_PUT, false);
    logCtx.LogAcc.IsLogEnabled = false;

    const ui32 hash = blobId.Hash();
    const ui32 totalvd = group.GetInfo()->Type.BlobSubgroupSize();
    const ui32 totalParts = group.GetInfo()->Type.TotalPartCount();
    Y_ABORT_UNLESS(blobId.BlobSize() == data.size());
    Y_ABORT_UNLESS(totalvd >= totalParts);
    TBlobStorageGroupInfo::TServiceIds vDisksSvc;
    TBlobStorageGroupInfo::TVDiskIds vDisksId;
    group.GetInfo()->PickSubgroup(hash, &vDisksId, &vDisksSvc);

    TRcBuf encryptedData = rcBufAllocator.AllocRcBuf(data.size(), 0, 0);
    UNIT_ASSERT_VALUES_EQUAL(encryptedData.GetContiguousSpanMut().size(), data.size());
    UNIT_ASSERT_VALUES_EQUAL(encryptedData.GetContiguousSpanMut().size(), encryptedData.size());

    memcpy(encryptedData.GetContiguousSpanMut().data(), data.data(), data.size());
    char *dataBytes = encryptedData.GetContiguousSpanMut().data();
    Encrypt(dataBytes, dataBytes, 0, encryptedData.size(), blobId, *group.GetInfo());

    TBatchedVec<TStackVec<TRope, TypicalPartsInBlob>> partSetSingleton(1);
    partSetSingleton[0].resize(totalParts);
    ErasureSplit((TErasureType::ECrcMode)blobId.CrcMode(), group.GetInfo()->Type, TRope(encryptedData), partSetSingleton[0], nullptr,
        zeroPages ? GetDefaultRcBufAllocator() : &rcBufAllocator);

    TEvBlobStorage::TEvPut ev(blobId, std::move(data), TInstant::Max(), NKikimrBlobStorage::TabletLog,
            TEvBlobStorage::TEvPut::TacticDefault);

    TPutImpl putImpl(group.GetInfo(), groupQueues, &ev, mon, {}, TActorId(), 0, NWilson::TTraceId(), TAccelerationParams{}, false);

    for (ui32 idx = 0; idx < domainCount; ++idx) {
        group.SetPredictedDelayNs(idx, 1);
    }
    group.SetPredictedDelayNs(7, 10);

    TPutImpl::TPutResultVec putResults;

    putImpl.GenerateInitialRequests(logCtx, partSetSingleton);
    putImpl.Step(logCtx, putResults, {&group.GetInfo()->GetTopology()}, false);
    auto vPuts = putImpl.GeneratePutRequests();
    group.SetError(0, NKikimrProto::ERROR);

    TVector<ui32> diskSequence = {0, 7, 7, 7, 7, 6, 3, 4, 5, 1, 2};
    TVector<ui32> slowDiskSequence = {3, 4, 5, 6, 1, 2};
    const char* const zero = GetZeroDataAddrForTestOnly();
    ui32 zeroPageCount = 0;

    for (ui32 vPutIdx = 0; vPutIdx < vPuts.size(); ++vPutIdx) {
        ui32 nextVPut = vPutIdx;
        ui32 diskPos = (ui32)-1;
        for (ui32 i = vPutIdx; i < vPuts.size(); ++i) {
            auto rope = std::get<0>(vPuts[i])->GetBuffer();
            if (!zeroPages) {
                for (auto it = rope.Begin(); it != rope.End(); ++it) {
                    const TRcBuf& chunk = it.GetChunk();
                    UNIT_ASSERT(chunk.data() != zero);
                    std::optional<IContiguousChunk::TPtr> underlying = chunk.ExtractFullUnderlyingContainer<IContiguousChunk::TPtr>();
                    UNIT_ASSERT(underlying);
                    UNIT_ASSERT(*underlying);
                    UNIT_ASSERT(underlying->Get()->GetInnerType() == IContiguousChunk::EInnerType::RDMA_MEM_REG);
                }
            } else {
                for (auto it = rope.Begin(); it != rope.End(); ++it) {
                    const TRcBuf& chunk = it.GetChunk();
                    const char* data = chunk.Data();
                    if (data == zero) {
                        zeroPageCount++;
                    }
                }
            }
            auto& record = std::get<0>(vPuts[i])->Record;
            TVDiskID vDiskId = VDiskIDFromVDiskID(record.GetVDiskID());
            ui32 diskIdx = group.VDiskIdx(vDiskId);
            auto it = Find(diskSequence, diskIdx);
            if (it != diskSequence.end()) {
                ui32 pos = it - diskSequence.begin();
                if (pos < diskPos) {
                    nextVPut = i;
                    diskPos = pos;
                }
            }
        }
        if (zeroPages) {
            UNIT_ASSERT(zeroPageCount > 0);
        }
        CTEST << "vdisk exp# " << (diskSequence.size() ? diskSequence.front() : -1) << " get# " << group.VDiskIdx(VDiskIDFromVDiskID(std::get<0>(vPuts[nextVPut])->Record.GetVDiskID())) << Endl;
        if (diskPos != (ui32)-1) {
            diskSequence.erase(diskSequence.begin() + diskPos);
        }
        std::swap(vPuts[vPutIdx], vPuts[nextVPut]);

        for (ui32 idx = 0; idx < domainCount; ++idx) {
            group.SetPredictedDelayNs(idx, 1);
        }
        if (vPutIdx < slowDiskSequence.size()) {
            group.SetPredictedDelayNs(slowDiskSequence[vPutIdx], 10);
        }

        TEvBlobStorage::TEvVPut& vPut = *std::get<0>(vPuts[vPutIdx]);
        TActorId sender;
        TEvBlobStorage::TEvVPutResult vPutResult;
        NKikimrProto::EReplyStatus status = group.OnVPut(vPut);
        vPutResult.MakeError(status, TString(), vPut.Record);

        putImpl.ProcessResponse(vPutResult);
        putImpl.Step(logCtx, putResults, {&group.GetInfo()->GetTopology()}, false);
        auto nextVPuts = putImpl.GeneratePutRequests();

        if (putResults.size()) {
            break;
        }

        std::move(nextVPuts.begin(), nextVPuts.end(), std::back_inserter(vPuts));
    }
    UNIT_ASSERT(putResults.size() == 1);
    auto& [_, result] = putResults.front();
    UNIT_ASSERT(result->Status == NKikimrProto::OK);
    UNIT_ASSERT(result->Id == blobId);
    UNIT_ASSERT_VALUES_EQUAL(putImpl.GetHandoffPartsSent(), 2);
}

Y_UNIT_TEST(TestBlock42MaxPartCountOnHandoff) {
    TestPutMaxPartCountOnHandoff(TErasureType::Erasure4Plus2Block, false);
}

Y_UNIT_TEST(TestBlock42MaxPartCountOnHandoffWithZeropages) {
    TestPutMaxPartCountOnHandoff(TErasureType::Erasure4Plus2Block, true);
}

enum ETestPutAllOkMode {
    TPAOM_VPUT,
    TPAOM_VMULTIPUT
};

template <TErasureType::EErasureSpecies ErasureSpecies, ETestPutAllOkMode TestMode>
struct TTestPutAllOk {
    static constexpr ui32 GroupId = 0;
    static constexpr i32 DataSize = 100500;
    static constexpr bool IsVPut = TestMode == TPAOM_VPUT;
    static constexpr ui64 BlobCount = IsVPut ? 1 : 2;
    static constexpr ui32 MaxIterations = 10000;

    using TPutResultEvent = std::variant<std::unique_ptr<TEvBlobStorage::TEvVPutResult>,
                                         std::unique_ptr<TEvBlobStorage::TEvVMultiPutResult>>;

    TActorSystemStub ActorSystemStub;
    TBlobStorageGroupType GroupType;
    TGroupMock Group;
    TIntrusivePtr<TGroupQueues> GroupQueues;

    TBatchedVec<TLogoBlobID> BlobIds;
    TString Data;

    TIntrusivePtr<::NMonitoring::TDynamicCounters> Counters;
    TIntrusivePtr<TDsProxyNodeMon> NodeMon;
    TIntrusivePtr<TBlobStorageGroupProxyMon> Mon;

    TLogContext LogCtx;

    TBatchedVec<TStackVec<TRope, TypicalPartsInBlob>> PartSets;

    TStackVec<ui32, 16> CheckStack;

    TTestPutAllOk()
        : GroupType(ErasureSpecies)
        , Group(GroupId, ErasureSpecies, 1, GroupType.BlobSubgroupSize(), 1)
        , GroupQueues(Group.MakeGroupQueues())
        , BlobIds({TLogoBlobID(743284823, 10, 12345, 0, DataSize, 0), TLogoBlobID(743284823, 9, 12346, 0, DataSize, 0)})
        , Data(AlphaData(DataSize))
        , Counters(new ::NMonitoring::TDynamicCounters())
        , NodeMon(new TDsProxyNodeMon(Counters, true))
        , Mon(new TBlobStorageGroupProxyMon(Counters, Counters, Counters, Group.GetInfo(), NodeMon, false))
        , LogCtx(NKikimrServices::BS_PROXY_PUT, false)
        , PartSets(BlobCount)
    {
        LogCtx.LogAcc.IsLogEnabled = false;

        const ui32 totalvd = Group.GetInfo()->Type.BlobSubgroupSize();
        const ui32 totalParts = Group.GetInfo()->Type.TotalPartCount();
        Y_ABORT_UNLESS(totalvd >= totalParts);

        for (ui64 blobIdx = 0; blobIdx < BlobCount; ++blobIdx) {
            TLogoBlobID blobId = BlobIds[blobIdx];
            Y_ABORT_UNLESS(blobId.BlobSize() == Data.size());
            TBlobStorageGroupInfo::TServiceIds vDisksSvc;
            TBlobStorageGroupInfo::TVDiskIds vDisksId;
            const ui32 hash = blobId.Hash();
            Group.GetInfo()->PickSubgroup(hash, &vDisksId, &vDisksSvc);

            TString encryptedData = Data;
            char *dataBytes = encryptedData.Detach();
            Encrypt(dataBytes, dataBytes, 0, encryptedData.size(), blobId, *Group.GetInfo());

            PartSets[blobIdx].resize(totalParts);
            ErasureSplit((TErasureType::ECrcMode)blobId.CrcMode(), Group.GetInfo()->Type, TRope(encryptedData), PartSets[blobIdx],
                nullptr, GetDefaultRcBufAllocator());
        }
    }

    std::unique_ptr<TEvBlobStorage::TEvVPutResult> InitResult(TEvBlobStorage::TEvVPut& ev) {
        NKikimrProto::EReplyStatus status = Group.OnVPut(ev);
        UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
        auto vPutResult = std::make_unique<TEvBlobStorage::TEvVPutResult>();
        vPutResult->MakeError(status, TString(), ev.Record);
        return vPutResult;
    }

    std::unique_ptr<TEvBlobStorage::TEvVMultiPutResult> InitResult(TEvBlobStorage::TEvVMultiPut& ev) {
        TVector<NKikimrProto::EReplyStatus> statuses = Group.OnVMultiPut(ev);
        for (auto status : statuses) {
            UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
        }
        auto vMultiPutResult = std::make_unique<TEvBlobStorage::TEvVMultiPutResult>();
        Y_ABORT_UNLESS(ev.Record.ItemsSize() == statuses.size());
        vMultiPutResult->MakeError(NKikimrProto::OK, TString(), ev.Record);
        for (ui64 itemIdx = 0; itemIdx < statuses.size(); ++itemIdx) {
            NKikimrBlobStorage::TVMultiPutResultItem &item = *vMultiPutResult->Record.MutableItems(itemIdx);
            NKikimrProto::EReplyStatus status = statuses[itemIdx];
            item.SetStatus(status);
        }
        Y_ABORT_UNLESS(vMultiPutResult->Record.ItemsSize() == statuses.size());
        return vMultiPutResult;
    }

    void InitVPutResults(TDeque<TPutImpl::TPutEvent>& vPuts, TDeque<TPutResultEvent>& vPutResults) {
        for (auto& ev : vPuts) {
            std::visit([&](auto& ev) {
                vPutResults.push_back(InitResult(*ev));
            }, ev);
        }
    }

    void PermutateVPutResults(ui64 resIdx, bool &isAborted, TDeque<TPutResultEvent> &vPutResults) {
        // select result in range [resIdx, vPutResults.size())
        if (resIdx + 1 < CheckStack.size()) {
            ui32 tgt = CheckStack[resIdx];
            UNIT_ASSERT(tgt < vPutResults.size());
            UNIT_ASSERT(tgt >= resIdx);
            std::swap(vPutResults[resIdx], vPutResults[tgt]);
        } else if (resIdx + 1 == CheckStack.size()) {
            ui32 &tgt = CheckStack[resIdx];
            tgt++;
            if (tgt >= vPutResults.size()) {
                isAborted = true;
                CheckStack.pop_back();
                return;
            }
        } else {
            CheckStack.push_back(resIdx);
        }
    }

    bool Step(TPutImpl &putImpl,
            TDeque<TPutResultEvent> &vPutResults,
            TPutImpl::TPutResultVec &putResults)
    {
        bool isAborted = false;
        for (ui64 resIdx = 0; resIdx < vPutResults.size(); ++resIdx) {
            PermutateVPutResults(resIdx, isAborted, vPutResults);
            if (isAborted) {
                break;
            }

            std::visit([&](auto &ev) { putImpl.ProcessResponse(*ev); }, vPutResults[resIdx]);
            putImpl.Step(LogCtx, putResults, &Group.GetInfo()->GetTopology(), false);
            auto vPuts = putImpl.GeneratePutRequests();
            if (putResults.size() == BlobCount) {
                break;
            }

            for (auto& put : vPuts) {
                std::visit([&](auto& ev) { vPutResults.push_back(InitResult(*ev)); }, put);
            }
        }

        return isAborted;
    }

    void Run() {
        ui64 i = 0;
        for (; i < MaxIterations; ++i) {
            Group.Wipe();
            TBatchedVec<TEvBlobStorage::TEvPut::TPtr> events;
            for (auto &blobId : BlobIds) {
                auto vPut = NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(blobId, Data, TInstant::Max(),
                        NKikimrBlobStorage::TabletLog, TEvBlobStorage::TEvPut::TacticDefault);
                events.emplace_back(static_cast<TEventHandle<TEvBlobStorage::TEvPut> *>(
                        IEventHandle::Create(TActorId(), TActorId(), vPut.release())));
            }

            TMaybe<TPutImpl> putImpl;
            TPutImpl::TPutResultVec putResults;
            if constexpr (IsVPut) {
                putImpl.ConstructInPlace(Group.GetInfo(), GroupQueues, events[0]->Get(), Mon, TMirror3dcPutOptions{}, TActorId(), 0, NWilson::TTraceId(),
                        TAccelerationParams{}, false);
            } else {
                putImpl.ConstructInPlace(Group.GetInfo(), GroupQueues, events, Mon,
                        NKikimrBlobStorage::TabletLog, TEvBlobStorage::TEvPut::TacticDefault, TMirror3dcPutOptions{}, TAccelerationParams{}, false);
            }

            putImpl->GenerateInitialRequests(LogCtx, PartSets);
            putImpl->Step(LogCtx, putResults, &Group.GetInfo()->GetTopology(), false);
            auto vPuts = putImpl->GeneratePutRequests();
            UNIT_ASSERT(vPuts.size() == 6 || !IsVPut);
            TDeque<TPutResultEvent> vPutResults;
            InitVPutResults(vPuts, vPutResults);

            bool isAborted = Step(*putImpl, vPutResults, putResults);
            if (!isAborted) {
                UNIT_ASSERT_VALUES_EQUAL(putResults.size(), BlobCount);
                for (auto& [blobIdx, result] : putResults) {
                    UNIT_ASSERT(result->Status == NKikimrProto::OK);
                    UNIT_ASSERT(result->Id == BlobIds[blobIdx]);
                }
            } else {
                if (CheckStack.size() == 0) {
                    break;
                }
            }
        }

        UNIT_ASSERT(i != MaxIterations || !IsVPut);
    }
};

Y_UNIT_TEST(TestBlock42PutAllOk) {
    TTestPutAllOk<TErasureType::Erasure4Plus2Block, TPAOM_VPUT>().Run();
}

Y_UNIT_TEST(TestBlock42MultiPutAllOk) {
    TTestPutAllOk<TErasureType::Erasure4Plus2Block, TPAOM_VMULTIPUT>().Run();
}

Y_UNIT_TEST(TestMirror3dcWith3x3MinLatencyMod) {
    TTestBasicRuntime runtime;
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, TErasureType::ErasureMirror3dc, 1, 0);

    i32 size = 786;
    TLogoBlobID blobId(72075186224047637, 1, 863, 1, size, 24576);
    TString data = AlphaData(size);
    TEvBlobStorage::TEvPut ev(blobId, data, TInstant::Max(), NKikimrBlobStorage::TabletLog,
            TEvBlobStorage::TEvPut::TacticMinLatency);
    TPutImpl putImpl(env.Info, env.GroupQueues, &ev, env.Mon,
        {.EnableRequestMod3x3ForMinLatency = true}, TActorId(), 0, NWilson::TTraceId(), TAccelerationParams{}, false);

    TLogContext logCtx(NKikimrServices::BS_PROXY_PUT, false);
    logCtx.LogAcc.IsLogEnabled = false;

    const ui32 totalParts = env.Info->Type.TotalPartCount();
    TBatchedVec<TStackVec<TRope, TypicalPartsInBlob>> partSetSingleton(1);
    partSetSingleton[0].resize(totalParts);

    TString encryptedData = data;
    char *dataBytes = encryptedData.Detach();
    Encrypt(dataBytes, dataBytes, 0, encryptedData.size(), blobId, *env.Info);
    ErasureSplit((TErasureType::ECrcMode)blobId.CrcMode(), env.Info->Type, TRope(encryptedData), partSetSingleton[0],
        nullptr, GetDefaultRcBufAllocator());
    putImpl.GenerateInitialRequests(logCtx, partSetSingleton);
    TPutImpl::TPutResultVec putResults;
    putImpl.Step(logCtx, putResults, &env.Info->GetTopology(), false);
    auto vPuts = putImpl.GeneratePutRequests();

    UNIT_ASSERT_VALUES_EQUAL(vPuts.size(), 9);
    using TVDiskIDTuple = decltype(std::declval<TVDiskID>().ConvertToTuple());
    THashSet<TVDiskIDTuple> vDiskIds;
    for (auto &vPut : vPuts) {
        TVDiskID vDiskId = VDiskIDFromVDiskID(std::get<0>(vPut)->Record.GetVDiskID());
        bool inserted = vDiskIds.insert(vDiskId.ConvertToTuple()).second;
        UNIT_ASSERT(inserted);
    }
    for (ui32 diskOrderNumber = 0; diskOrderNumber < env.Info->Type.BlobSubgroupSize(); ++diskOrderNumber) {
        TVDiskID vDiskId = env.Info->GetVDiskId(diskOrderNumber);
        auto it = vDiskIds.find(vDiskId.ConvertToTuple());
        UNIT_ASSERT(it != vDiskIds.end());
    }
}

void TestPutResultWithVDiskResults(TBlobStorageGroupType type, TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses, uint expectedVdiskRequests, NKikimrProto::EReplyStatus resultStatus) {
    TTestBasicRuntime runtime(1, false);
    runtime.SetDispatchTimeout(TDuration::Seconds(1));
    runtime.SetLogPriority(NKikimrServices::BS_PROXY_PUT, NLog::PRI_DEBUG);
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, type, 0, 0);
    TTestState testState(runtime, env.Info);

    TLogoBlobID blobId(72075186224047637, 1, 863, 1, 786, 24576);
    TStringBuilder dataBuilder;
    for (size_t i = 0; i < blobId.BlobSize(); ++i) {
        dataBuilder << 'a';
    }
    TBlobTestSet::TBlob blob(blobId, dataBuilder);

    TGroupMock &groupMock = testState.GetGroupMock();
    for (const auto& status : vdiskStatuses) {
        groupMock.SetError(status.first, status.second);
    }


    TEvBlobStorage::TEvPut::ETactic tactic = TEvBlobStorage::TEvPut::TacticDefault;
    NKikimrBlobStorage::EPutHandleClass handleClass = NKikimrBlobStorage::TabletLog;

    TEvBlobStorage::TEvPut::TPtr ev = testState.CreatePutRequest(blob, tactic, handleClass);
    auto putActor = env.CreatePutRequestActor(ev);
    runtime.Register(putActor.release());

    auto reportActor = std::unique_ptr<IActor>(CreateRequestReportingThrottler(1, 60000, 1));
    runtime.Register(reportActor.release());

    for (ui64 idx = 0; idx < expectedVdiskRequests; ++idx) {
        TEvBlobStorage::TEvVPut::TPtr ev = testState.GrabEventPtr<TEvBlobStorage::TEvVPut>();
        TVDiskID vDiskId = VDiskIDFromVDiskID(ev->Get()->Record.GetVDiskID());
        NKikimrProto::EReplyStatus status = groupMock.OnVPut(*ev->Get());
        TEvBlobStorage::TEvVPutResult::TPtr result = testState.CreateEventResultPtr(ev, status, vDiskId);
        runtime.Send(result.Release());
    }

    TMap<TLogoBlobID, NKikimrProto::EReplyStatus> expectedStatus {
        {blobId, resultStatus}
    };
    testState.ReceivePutResults(1, expectedStatus);
}

Y_UNIT_TEST(MalformedPutReplies) {
    auto check = [](auto change) {
        for (bool multi : {false, true}) {
            TTestBasicRuntime runtime;
            SetupRuntime(runtime);
            TDSProxyEnv env;
            env.Configure(runtime, TErasureType::ErasureNone, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
            TTestState state(runtime, env.Info);
            const auto tactic = TEvBlobStorage::TEvPut::TacticDefault;
            const auto cls = NKikimrBlobStorage::TabletLog;
            const TLogoBlobID first(123456, 1, 1, 0, state.BlobSize, 1);
            const TLogoBlobID second(123456, 1, 1, 0, state.BlobSize, 2);
            auto put = state.CreatePutRequest({first, state.BlobData}, tactic, cls);
            if (multi) {
                TBatchedVec<TEvBlobStorage::TEvPut::TPtr> batch;
                batch.push_back(put);
                batch.push_back(state.CreatePutRequest({second, state.BlobData}, tactic, cls));
                runtime.Register(env.CreatePutRequestActor(batch, tactic, cls).release());
                auto req = state.GrabEventPtr<TEvBlobStorage::TEvVMultiPut>();
                auto reply = state.CreateEventResultPtr(req, NKikimrProto::OK,
                    TVector<NKikimrProto::EReplyStatus>(2, NKikimrProto::OK), env.Info->GetVDiskId(0));
                auto* item = reply->Get()->Record.MutableItems(0);
                const auto bad = LogoBlobIDFromLogoBlobID(item->GetBlobID()).FullID();
                change(*item);
                runtime.Send(reply.Release());
                state.ReceivePutResults(2, {{bad, NKikimrProto::ERROR}, {bad == first ? second : first, NKikimrProto::OK}});
            } else {
                runtime.Register(env.CreatePutRequestActor(put).release());
                auto req = state.GrabEventPtr<TEvBlobStorage::TEvVPut>();
                auto reply = state.CreateEventResultPtr(req, NKikimrProto::OK, env.Info->GetVDiskId(0));
                change(reply->Get()->Record);
                runtime.Send(reply.Release());
                state.ReceivePutResults(1, {{first, NKikimrProto::ERROR}});
            }
        }
    };
    check([](auto& r) { r.ClearBlobID(); });
    check([](auto& r) { r.SetStatus(NKikimrProto::NODATA); });
    check([](auto& r) { LogoBlobIDFromLogoBlobID(TLogoBlobID(123456, 2, 1, 0, 1, 0), r.MutableBlobID()); });
    check([](auto& r) { LogoBlobIDFromLogoBlobID(LogoBlobIDFromLogoBlobID(r.GetBlobID()).FullID(), r.MutableBlobID()); });
}

Y_UNIT_TEST(FailedMultiPutHasNoSuccessfulItems) {
    for (auto itemStatus : {NKikimrProto::OK, NKikimrProto::ALREADY}) {
        TTestBasicRuntime runtime;
        SetupRuntime(runtime);
        TDSProxyEnv env;
        env.Configure(runtime, TErasureType::ErasureNone, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
        TTestState state(runtime, env.Info);
        const auto tactic = TEvBlobStorage::TEvPut::TacticDefault;
        const auto cls = NKikimrBlobStorage::TabletLog;
        const TLogoBlobID first(123456, 1, 1, 0, state.BlobSize, 1);
        const TLogoBlobID second(123456, 1, 1, 0, state.BlobSize, 2);
        TBatchedVec<TEvBlobStorage::TEvPut::TPtr> batch;
        batch.push_back(state.CreatePutRequest({first, state.BlobData}, tactic, cls));
        batch.push_back(state.CreatePutRequest({second, state.BlobData}, tactic, cls));
        runtime.Register(env.CreatePutRequestActor(batch, tactic, cls).release());
        auto req = state.GrabEventPtr<TEvBlobStorage::TEvVMultiPut>();
        runtime.Send(state.CreateEventResultPtr(req, NKikimrProto::ERROR,
            TVector<NKikimrProto::EReplyStatus>{itemStatus, NKikimrProto::ERROR}, env.Info->GetVDiskId(0)).Release());
        state.ReceivePutResults(2, {{first, NKikimrProto::ERROR}, {second, NKikimrProto::ERROR}});
    }
}

Y_UNIT_TEST(TestBlock42PutStatusOkWith_0_0_VdiskErrors) {
    TestPutResultWithVDiskResults({TErasureType::Erasure4Plus2Block}, {}, 6, NKikimrProto::OK);
}

Y_UNIT_TEST(TestBlock42PutStatusOkWith_1_0_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 0, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::Erasure4Plus2Block}, vdiskStatuses, 7, NKikimrProto::OK);
}

Y_UNIT_TEST(TestBlock42PutStatusOkWith_1_1_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 0, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 6, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::Erasure4Plus2Block}, vdiskStatuses, 8, NKikimrProto::OK);
}

Y_UNIT_TEST(TestBlock42PutStatusOkWith_2_0_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 0, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 1, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::Erasure4Plus2Block}, vdiskStatuses, 8, NKikimrProto::OK);
}

Y_UNIT_TEST(TestBlock42PutStatusErrorWith_2_1_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 0, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 1, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 6, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::Erasure4Plus2Block}, vdiskStatuses, 8, NKikimrProto::ERROR);
}

Y_UNIT_TEST(TestBlock42PutStatusErrorWith_3_0_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 0, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 1, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 2, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::Erasure4Plus2Block}, vdiskStatuses, 6, NKikimrProto::ERROR);
}

Y_UNIT_TEST(TestBlock42PutStatusErrorWith_1_2_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 0, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 6, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 7, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::Erasure4Plus2Block}, vdiskStatuses, 8, NKikimrProto::ERROR);
}

void TestWrittenBeyondBarrier(ui32 flaggedReplies) {
    TTestBasicRuntime runtime(1, false);
    runtime.SetDispatchTimeout(TDuration::Seconds(1));
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, TErasureType::ErasureMirror3dc, 0, 0);
    TTestState testState(runtime, env.Info);
    TLogoBlobID blobId(72075186224047637, 1, 863, 1, 786, 24576);
    TBlobTestSet::TBlob blob(blobId, AlphaData(blobId.BlobSize()));
    auto request = testState.CreatePutRequest(blob, TEvBlobStorage::TEvPut::TacticDefault,
        NKikimrBlobStorage::TabletLog);
    runtime.Register(env.CreatePutRequestActor(request).release());
    runtime.Register(CreateRequestReportingThrottler(1, 60000, 1));

    // All three replies are successful, one per realm. Vary which of them
    // reports a GC barrier and observe the client-visible result.
    for (ui32 i = 0; i < 3; ++i) {
        auto put = testState.GrabEventPtr<TEvBlobStorage::TEvVPut>();
        const auto disk = VDiskIDFromVDiskID(put->Get()->Record.GetVDiskID());
        const auto status = testState.GetGroupMock().OnVPut(*put->Get());
        UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
        auto response = testState.CreateEventResultPtr(put, status, disk);
        response->Get()->Record.SetWrittenBeyondBarrier(flaggedReplies & (1u << i));
        runtime.Send(response.Release());
    }
    auto result = testState.GrabEventPtr<TEvBlobStorage::TEvPutResult>();
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Id, blobId);
    UNIT_ASSERT_C(result->Get()->WrittenBeyondBarrier == bool(flaggedReplies),
        "flaggedReplies# " << flaggedReplies << " client WrittenBeyondBarrier# "
        << result->Get()->WrittenBeyondBarrier);
}

Y_UNIT_TEST(WrittenBeyondBarrierFirstReply) {
    TestWrittenBeyondBarrier(1);
}

Y_UNIT_TEST(WrittenBeyondBarrierMiddleReply) {
    TestWrittenBeyondBarrier(2);
}

Y_UNIT_TEST(WrittenBeyondBarrierLastReply) {
    TestWrittenBeyondBarrier(4);
}

Y_UNIT_TEST(WrittenBeyondBarrierAllReplies) {
    TestWrittenBeyondBarrier(7);
}

Y_UNIT_TEST(WrittenBeyondBarrierNoReplies) {
    TestWrittenBeyondBarrier(0);
}

Y_UNIT_TEST(RestartPreservesExtraBlockChecks) {
    TTestBasicRuntime runtime(1, false);
    runtime.SetDispatchTimeout(TDuration::Seconds(1));
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, TErasureType::ErasureNone, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
    TTestState testState(runtime, env.Info);
    const TActorId warden = runtime.AllocateEdgeActor();
    runtime.RegisterService(MakeBlobStorageNodeWardenID(runtime.GetNodeId()), warden);

    const TLogoBlobID blobId(72075186224047637, 1, 863, 1, 786, 24576);
    const TBlobTestSet::TBlob blob(blobId, AlphaData(blobId.BlobSize()));
    auto request = testState.CreatePutRequest(blob, TEvBlobStorage::TEvPut::TacticDefault,
        NKikimrBlobStorage::TabletLog);
    const std::pair<ui64, ui32> check(blobId.TabletID() + 1, 10);
    request->Get()->ExtraBlockChecks.push_back(check);
    runtime.Register(env.CreatePutRequestActor(request).release());

    auto put = testState.GrabEventPtr<TEvBlobStorage::TEvVPut>();
    UNIT_ASSERT_VALUES_EQUAL(put->Get()->Record.ExtraBlockChecksSize(), 1);
    const auto disk = VDiskIDFromVDiskID(put->Get()->Record.GetVDiskID());
    auto race = testState.CreateEventResultPtr(put, NKikimrProto::RACE, disk);
    race->Get()->Record.MutableVDiskID()->SetGroupGeneration(disk.GroupGeneration + 1);
    runtime.Send(race.Release());

    const auto retry = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvBunchOfEvents>(warden);
    UNIT_ASSERT(retry);
    UNIT_ASSERT_VALUES_EQUAL(retry->Get()->Bunch.size(), 1);
    const auto& handle = retry->Get()->Bunch.front();
    UNIT_ASSERT(handle->GetTypeRewrite() == TEvBlobStorage::EvPut);
    const auto *restarted = handle->Get<TEvBlobStorage::TEvPut>();
    UNIT_ASSERT_VALUES_EQUAL(restarted->RestartCounter, 1);
    UNIT_ASSERT_VALUES_EQUAL(restarted->ExtraBlockChecks.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(restarted->ExtraBlockChecks.front(), check);
}

Y_UNIT_TEST(RestartPreservesWrittenBeyondBarrier) {
    TTestBasicRuntime runtime(1, false);
    runtime.SetDispatchTimeout(TDuration::Seconds(1));
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, TErasureType::ErasureMirror3dc, 0, 0, TBlobStorageGroupInfo::EEM_NONE);
    TTestState testState(runtime, env.Info);
    const TActorId warden = runtime.AllocateEdgeActor();
    runtime.RegisterService(MakeBlobStorageNodeWardenID(runtime.GetNodeId()), warden);
    runtime.Register(CreateRequestReportingThrottler(1, 60000, 1));

    const TLogoBlobID blobId(72075186224047637, 1, 863, 1, 786, 24576);
    const TBlobTestSet::TBlob blob(blobId, AlphaData(blobId.BlobSize()));
    auto request = testState.CreatePutRequest(blob, TEvBlobStorage::TEvPut::TacticDefault,
        NKikimrBlobStorage::TabletLog);
    runtime.Register(env.CreatePutRequestActor(request).release());

    TVector<TEvBlobStorage::TEvVPut::TPtr> puts;
    for (ui32 i = 0; i < 3; ++i) {
        puts.emplace_back(testState.GrabEventPtr<TEvBlobStorage::TEvVPut>());
    }
    const auto firstDisk = VDiskIDFromVDiskID(puts[0]->Get()->Record.GetVDiskID());
    auto first = testState.CreateEventResultPtr(puts[0], NKikimrProto::OK, firstDisk);
    first->Get()->Record.SetWrittenBeyondBarrier(true);
    runtime.Send(first.Release());

    const auto racingDisk = VDiskIDFromVDiskID(puts[1]->Get()->Record.GetVDiskID());
    auto race = testState.CreateEventResultPtr(puts[1], NKikimrProto::RACE, racingDisk);
    race->Get()->Record.MutableVDiskID()->SetGroupGeneration(racingDisk.GroupGeneration + 1);
    runtime.Send(race.Release());

    const auto retry = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvBunchOfEvents>(warden);
    UNIT_ASSERT(retry);
    UNIT_ASSERT_VALUES_EQUAL(retry->Get()->Bunch.size(), 1);
    auto& handle = retry->Get()->Bunch.front();
    UNIT_ASSERT(handle->GetTypeRewrite() == TEvBlobStorage::EvPut);
    TEvBlobStorage::TEvPut::TPtr restarted(
        static_cast<TEventHandle<TEvBlobStorage::TEvPut>*>(handle.release()));
    runtime.Register(env.CreatePutRequestActor(restarted).release());

    for (ui32 i = 0; i < 3; ++i) {
        auto put = testState.GrabEventPtr<TEvBlobStorage::TEvVPut>();
        const auto disk = VDiskIDFromVDiskID(put->Get()->Record.GetVDiskID());
        auto response = testState.CreateEventResultPtr(put, NKikimrProto::OK, disk);
        runtime.Send(response.Release());
    }
    const auto result = testState.GrabEventPtr<TEvBlobStorage::TEvPutResult>();
    UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ErrorReason);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Id, blobId);
    UNIT_ASSERT(result->Get()->WrittenBeyondBarrier);
}

Y_UNIT_TEST(WrittenBeyondBarrierAllReplyMasks) {
    for (ui32 mask = 0; mask != 8; ++mask) {
        TestWrittenBeyondBarrier(mask);
    }
}

void TestBatchedWrittenBeyondBarrier(ui32 firstMask, ui32 secondMask) {
    TTestBasicRuntime runtime(1, false);
    runtime.SetDispatchTimeout(TDuration::Seconds(1));
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, TErasureType::ErasureMirror3dc, 0, 0);
    TTestState testState(runtime, env.Info);

    // Select three distinct blobs with the same subgroup, so every VMultiPut
    // contains both independently flagged blobs and an unflagged control.
    TVector<TBlobTestSet::TBlob> blobs;
    TBlobStorageGroupInfo::TVDiskIds subgroup;
    for (ui32 cookie = 0; blobs.size() != 3 && cookie != 10000; ++cookie) {
        TLogoBlobID id(72075186224047637, 1, 863, 1, 786, cookie);
        TBlobStorageGroupInfo::TVDiskIds disks;
        env.Info->PickSubgroup(id.Hash(), &disks, nullptr);
        if (blobs.empty()) {
            subgroup = disks;
        }
        if (disks == subgroup) {
            blobs.emplace_back(id, AlphaData(id.BlobSize()));
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(blobs.size(), 3);
    TBatchedVec<TEvBlobStorage::TEvPut::TPtr> requests;
    testState.CreatePutRequests(blobs, std::back_inserter(requests),
        TEvBlobStorage::TEvPut::TacticDefault, NKikimrBlobStorage::TabletLog);
    runtime.Register(env.CreatePutRequestActor(requests, TEvBlobStorage::TEvPut::TacticDefault,
        NKikimrBlobStorage::TabletLog).release());
    runtime.Register(CreateRequestReportingThrottler(1, 60000, 1));

    const ui32 masks[] = {firstMask, secondMask, 0};
    for (ui32 reply = 0; reply != 3; ++reply) {
        auto put = testState.GrabEventPtr<TEvBlobStorage::TEvVMultiPut>();
        const auto disk = VDiskIDFromVDiskID(put->Get()->Record.GetVDiskID());
        const auto statuses = testState.GetGroupMock().OnVMultiPut(*put->Get());
        UNIT_ASSERT_VALUES_EQUAL(statuses.size(), blobs.size());
        for (auto status : statuses) {
            UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
        }
        auto response = testState.CreateEventResultPtr(put, NKikimrProto::OK, statuses, disk);
        for (auto& item : *response->Get()->Record.MutableItems()) {
            const auto id = LogoBlobIDFromLogoBlobID(item.GetBlobID()).FullID();
            bool found = false;
            for (ui32 i = 0; i != blobs.size(); ++i) {
                if (id == blobs[i].Id) {
                    item.SetWrittenBeyondBarrier(masks[i] & (1u << reply));
                    found = true;
                }
            }
            UNIT_ASSERT(found);
        }
        runtime.Send(response.Release());
    }
    std::set<TLogoBlobID> received;
    for (ui32 resultIdx = 0; resultIdx != blobs.size(); ++resultIdx) {
        auto result = testState.GrabEventPtr<TEvBlobStorage::TEvPutResult>();
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT(received.insert(result->Get()->Id).second);
        bool found = false;
        for (ui32 i = 0; i != blobs.size(); ++i) {
            if (result->Get()->Id == blobs[i].Id) {
                UNIT_ASSERT_C(result->Get()->WrittenBeyondBarrier == bool(masks[i]),
                    "firstMask# " << firstMask << " secondMask# " << secondMask << " blob# " << i);
                found = true;
            }
        }
        UNIT_ASSERT(found);
    }
}

Y_UNIT_TEST(WrittenBeyondBarrierBatchedAllReplyMasks) {
    for (ui32 firstMask = 0; firstMask != 8; ++firstMask) {
        for (ui32 secondMask = 0; secondMask != 8; ++secondMask) {
            TestBatchedWrittenBeyondBarrier(firstMask, secondMask);
        }
    }
}

Y_UNIT_TEST(MultiPutTimeStatsAfterPartialReply) {
    TTestBasicRuntime runtime(1, false);
    runtime.SetDispatchTimeout(TDuration::Seconds(1));
    SetupRuntime(runtime);
    TDSProxyEnv env;
    env.Configure(runtime, TErasureType::ErasureMirror3dc, 0, 0);
    TCgiParameters cgi;
    cgi.InsertUnescaped("enabled", "1");
    env.Mon->TimeStats.Submit(cgi);
    TTestState testState(runtime, env.Info);

    TVector<TBlobTestSet::TBlob> blobs;
    TBlobStorageGroupInfo::TVDiskIds subgroup;
    for (ui32 cookie = 0; blobs.size() != 2 && cookie != 10000; ++cookie) {
        const TLogoBlobID id(72075186224047637, 1, 863, 1, 786, cookie);
        TBlobStorageGroupInfo::TVDiskIds disks;
        env.Info->PickSubgroup(id.Hash(), &disks, nullptr);
        if (blobs.empty()) {
            subgroup = disks;
        }
        if (disks == subgroup) {
            blobs.emplace_back(id, AlphaData(id.BlobSize()));
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(blobs.size(), 2);
    TBatchedVec<TEvBlobStorage::TEvPut::TPtr> requests;
    testState.CreatePutRequests(blobs, std::back_inserter(requests),
        TEvBlobStorage::TEvPut::TacticDefault, NKikimrBlobStorage::TabletLog);
    runtime.Register(env.CreatePutRequestActor(requests, TEvBlobStorage::TEvPut::TacticDefault,
        NKikimrBlobStorage::TabletLog).release());
    runtime.Register(CreateRequestReportingThrottler(1, 60000, 1));

    size_t statsEvents = 0;
    auto statsObserver = runtime.AddObserver<TEvTimeStats>([&](TEvTimeStats::TPtr&) {
        ++statsEvents;
    });
    for (ui32 replyIndex = 0; replyIndex != 3; ++replyIndex) {
        TEvBlobStorage::TEvVMultiPut::TPtr put = testState.GrabEventPtr<TEvBlobStorage::TEvVMultiPut>();
        const TVDiskID disk = VDiskIDFromVDiskID(put->Get()->Record.GetVDiskID());
        const TVector<NKikimrProto::EReplyStatus> statuses = {
            NKikimrProto::BLOCKED, NKikimrProto::OK};
        TEvBlobStorage::TEvVMultiPutResult::TPtr response = testState.CreateEventResultPtr(
            put, NKikimrProto::OK, statuses, disk);
        NKikimrBlobStorage::TExecTimeStats* execTimeStats =
            response->Get()->Record.MutableMsgQoS()->MutableExecTimeStats();
        execTimeStats->SetSubmitTimestamp(TAppData::TimeProvider->Now().GetValue());
        execTimeStats->SetTotal(10);
        runtime.Send(response.Release());
        if (replyIndex == 0) {
            TEvBlobStorage::TEvPutResult::TPtr result = testState.GrabEventPtr<TEvBlobStorage::TEvPutResult>();
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Id, blobs[0].Id);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::BLOCKED);
            UNIT_ASSERT_VALUES_EQUAL(statsEvents, 0);
        }
    }
    TEvBlobStorage::TEvPutResult::TPtr result = testState.GrabEventPtr<TEvBlobStorage::TEvPutResult>();
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Id, blobs[1].Id);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
    TDispatchOptions options;
    options.FinalEvents.emplace_back(TEvTimeStats::EventType);
    runtime.DispatchEvents(options);
    UNIT_ASSERT_VALUES_EQUAL(statsEvents, 1);
}

Y_UNIT_TEST(TestMirror3dcPutStatusOkWith_0_0_0_VdiskErrors) {
    TestPutResultWithVDiskResults({TErasureType::ErasureMirror3dc}, {}, 3, NKikimrProto::OK);
}

Y_UNIT_TEST(TestMirror3dcPutStatusOkWith_1_0_0_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 1, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::ErasureMirror3dc}, vdiskStatuses, 4, NKikimrProto::OK);
}

Y_UNIT_TEST(TestMirror3dcPutStatusOkWith_2_0_0_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 1, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 2, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::ErasureMirror3dc}, vdiskStatuses, 5, NKikimrProto::OK);
}

Y_UNIT_TEST(TestMirror3dcPutStatusOkWith_3_0_0_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 1, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 2, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 0, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::ErasureMirror3dc}, vdiskStatuses, 7, NKikimrProto::OK);
}

Y_UNIT_TEST(TestMirror3dcPutStatusOkWith_1_1_0_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 1, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 1, 1, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::ErasureMirror3dc}, vdiskStatuses, 5, NKikimrProto::OK);
}

Y_UNIT_TEST(TestMirror3dcPutStatusOkWith_2_1_0_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 1, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 2, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 1, 1, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::ErasureMirror3dc}, vdiskStatuses, 6, NKikimrProto::OK);
}

Y_UNIT_TEST(TestMirror3dcPutStatusErrorWith_1_1_1_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 1, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 1, 1, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 2, 1, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::ErasureMirror3dc}, vdiskStatuses, 3, NKikimrProto::ERROR);
}

Y_UNIT_TEST(TestMirror3dcPutStatusErrorWith_2_2_0_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 1, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 2, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 1, 1, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 1, 2, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::ErasureMirror3dc}, vdiskStatuses, 5, NKikimrProto::ERROR);
}

Y_UNIT_TEST(TestMirror3dcPutStatusOkWith_3_1_0_VdiskErrors) {
    TMap<TVDiskID, NKikimrProto::EReplyStatus> vdiskStatuses {
        {TVDiskID(0, 1, 0, 0, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 1, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 0, 2, 0), NKikimrProto::ERROR},
        {TVDiskID(0, 1, 1, 1, 0), NKikimrProto::ERROR},
    };
    TestPutResultWithVDiskResults({TErasureType::ErasureMirror3dc}, vdiskStatuses, 8, NKikimrProto::OK);
}

} // Y_UNIT_TEST_SUITE TDSProxyPutTest
} // namespace NDSProxyPutTest
} // namespace NKikimr
