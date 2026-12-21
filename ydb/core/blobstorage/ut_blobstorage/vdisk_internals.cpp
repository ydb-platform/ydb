#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/ut_helpers.h>

#include <ydb/core/blobstorage/vdisk/chunk_keeper/chunk_keeper_events.h>
#include <ydb/core/protos/blobstorage_vdisk_internal.pb.h>

#include <ydb/core/blobstorage/base/blobstorage_shred_events.h>

#include <util/random/random.h>
#include <util/stream/null.h>

#define Ctest Cnull

namespace NKikimr {

Y_UNIT_TEST_SUITE(ChunkKeeper) {

struct TTestCtx : public TTestCtxBase {
    using TSubsystem = NKikimrVDiskData::TChunkKeeperEntryPoint::ESubsystem;

    TTestCtx()
        : TTestCtxBase(TEnvironmentSetup::TSettings{
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
        })
        , Seed(RandomNumber<ui32>())
        , Rng(Seed)
    {
        Ctest << "Seed# " << Seed << Endl;
    }

    ui32 Random(ui32 min, ui32 max) {
        return std::uniform_int_distribution<ui32>(min, max - 1)(Rng);
    }

#define ADD_TO_HISTORY(msg) {               \
    TString cmd = TStringBuilder() << msg;  \
    Ctest << " --- " << cmd << Endl;        \
    History << cmd << ", "; }

    void RunRandom() {
        UpdateChunkKeeperId();

        constexpr ui32 steps = 1000;
        for (ui32 step = 0; step < steps; ++step) {
            ui32 action = Random(0, 32);

            if (action < 10) {
                AllocateChunk();
            } else if (action < 20) {
                if (TotalAllocated > 0) {
                    FreeChunk();
                }
            } else if (action < 30) {
                Discover();
            } else if (action < 31) {
                RestartVDisk();
            } else {
                DropChunkKeeper();
            }
        }
    }

    void AllocateChunk() {
        TSubsystem subsystem = RandomSubsystem();
        Env->Runtime->WrapInActorContext(Edge, [&]{
            TActivationContext::Send(IEventHandle::Create(ChunkKeeperId, Edge,
                NActors::NewEvent<TEvChunkKeeperAllocate>(subsystem)));
        });
        ADD_TO_HISTORY("TEvChunkKeeperAllocate(" << NKikimrVDiskData::TChunkKeeperEntryPoint::ESubsystem_Name(subsystem) << ")");
        auto resHandle = Env->WaitForEdgeActorEvent<TEvChunkKeeperAllocateResult>(Edge, false);
        UNIT_ASSERT_C(resHandle, History.Str());
        auto* res = resHandle->Get();
        switch (res->Status) {
        case NKikimrProto::OK:
            UNIT_ASSERT_C(res->ChunkIdx, History.Str());
            UNIT_ASSERT_VALUES_EQUAL_C(Chunks[subsystem].count(*res->ChunkIdx), 0, History.Str());
            Chunks[subsystem].insert(*res->ChunkIdx);
            ADD_TO_HISTORY("TEvChunkKeeperAllocateResult(" << *res->ChunkIdx << ")");
            ++TotalAllocated;
            break;
        case NKikimrProto::ERROR:
            // should always be able to allocate at least one chunk
            UNIT_ASSERT_C(TotalAllocated > 0, res->ErrorReason << " History# " << History.Str());
            break;
        default:
            // unexpected status
            UNIT_FAIL(res->ErrorReason);
            break;
        }
    }

    void FreeChunk() {
        Y_ABORT_UNLESS(TotalAllocated);
        TSubsystem subsystem = RandomSubsystem();
        while (Chunks[subsystem].empty()) {
            subsystem = RandomSubsystem();
        }

        ui32 pos = Random(0, Chunks[subsystem].size());
        auto it = Chunks[subsystem].begin();
        std::advance(it, pos);
        ui32 chunkIdx = *it;

        Env->Runtime->WrapInActorContext(Edge, [&]{
            TActivationContext::Send(IEventHandle::Create(ChunkKeeperId, Edge,
                NActors::NewEvent<TEvChunkKeeperFree>(chunkIdx, subsystem)));
        });
        ADD_TO_HISTORY("TEvChunkKeeperFree(" << chunkIdx << ","
                << NKikimrVDiskData::TChunkKeeperEntryPoint::ESubsystem_Name(subsystem) << ")");

        auto resHandle = Env->WaitForEdgeActorEvent<TEvChunkKeeperFreeResult>(Edge, false);
        UNIT_ASSERT_C(resHandle, History.Str());
        auto* res = resHandle->Get();
        switch (res->Status) {
        case NKikimrProto::OK:
            UNIT_ASSERT_VALUES_EQUAL_C(res->ChunkIdx, chunkIdx, History.Str());
            Chunks[subsystem].erase(it);
            ADD_TO_HISTORY("TEvChunkKeeperFreeResult(" << chunkIdx << ")");
            --TotalAllocated;
            break;
        default:
            UNIT_FAIL(res->ErrorReason << " History# " << History.Str());
            break;
        }
    }

    void Discover() {
        TSubsystem subsystem = RandomSubsystem();
        Env->Runtime->WrapInActorContext(Edge, [&]{
            TActivationContext::Send(IEventHandle::Create(ChunkKeeperId, Edge,
                NActors::NewEvent<TEvChunkKeeperDiscover>(subsystem)));
        });
        ADD_TO_HISTORY("TEvChunkKeeperDiscover(" << NKikimrVDiskData::TChunkKeeperEntryPoint::ESubsystem_Name(subsystem) << ")");

        auto resHandle = Env->WaitForEdgeActorEvent<TEvChunkKeeperDiscoverResult>(Edge, false);
        UNIT_ASSERT_C(resHandle, History.Str());
        auto* res = resHandle->Get();
        UNIT_ASSERT_VALUES_EQUAL_C(res->Status, NKikimrProto::OK, History.Str());
        std::vector<ui32> chunks = GetChunkIdxs(res->Chunks);

        ADD_TO_HISTORY("TEvChunkKeeperDiscoverResult(" << PrintSorted(chunks) << ") Actual# " << PrintSorted(Chunks[subsystem]));
        UNIT_ASSERT_C(Compare(chunks, Chunks[subsystem]), History.Str());
    }

    void UpdateChunkKeeperId() {
        TIntrusivePtr<TBlobStorageGroupInfo> groupInfo = Env->GetGroupInfo(GroupId);
        TActorId skeletonFront = groupInfo->GetActorId(0);
        AllocateEdgeActorOnSpecificNode(skeletonFront.NodeId());
        Env->Runtime->WrapInActorContext(Edge, [&]{
            TAutoPtr<IEventHandle> ev = IEventHandle::Create(skeletonFront, Edge, NActors::NewEvent<TEvGetSkeletonState>());
            ev->Rewrite(TEvBlobStorage::EvForwardToSkeleton, skeletonFront);
            TActivationContext::Send(ev);
        });
        auto res = Env->WaitForEdgeActorEvent<TEvGetSkeletonStateResult>(Edge, false);
        UNIT_ASSERT(res);
        ChunkKeeperId = res->Get()->ChunkKeeperActorId;
    }

    void RestartVDisk() {
        ADD_TO_HISTORY("Restarting VDisk");
        Env->StopNode(ChunkKeeperId.NodeId());
        Env->StartNode(ChunkKeeperId.NodeId());
        Env->Sim(TDuration::Seconds(5));
        AllocateEdgeActorOnSpecificNode(ChunkKeeperId.NodeId());
        GetGroupStatus(GroupId);
        UpdateChunkKeeperId();
    }

    void DropChunkKeeper() {
        ADD_TO_HISTORY("Drop ChunkKeeper");
        Env->SetIcbControl(ChunkKeeperId.NodeId(), "VDiskControls.EnableChunkKeeper", 0);
        Env->StopNode(ChunkKeeperId.NodeId());
        Env->StartNode(ChunkKeeperId.NodeId());
        Env->Sim(TDuration::Seconds(15));
        Env->SetIcbControl(ChunkKeeperId.NodeId(), "VDiskControls.EnableChunkKeeper", 1);
        Env->StopNode(ChunkKeeperId.NodeId());
        Env->StartNode(ChunkKeeperId.NodeId());
        Env->Sim(TDuration::Seconds(15));
        AllocateEdgeActorOnSpecificNode(ChunkKeeperId.NodeId());
        GetGroupStatus(GroupId);
        UpdateChunkKeeperId();
        Chunks.clear();
        TotalAllocated = 0;
    }

    template<class T>
    TString PrintSorted(const T& container) {
        auto set = std::set<typename T::value_type>(container.begin(), container.end());
        TStringStream str;
        str << "{";
        for (auto it = set.begin(); it != set.end(); ++it) {
            str << *it << ",";
        }
        str << "}";
        return str.Str();
    }

    std::vector<ui32> GetChunkIdxs(const std::vector<TEvChunkKeeperDiscoverResult::TChunkInfo>& chunks) {
        std::vector<ui32> res;
        std::transform(chunks.cbegin(), chunks.cend(), std::back_inserter(res), [&](const auto& chunkInfo) {
            return chunkInfo.ChunkIdx;
        });
        return res;
    }

    template<class T1, class T2>
    bool Compare(const T1& set1, const T2& set2) {
        return PrintSorted(set1) == PrintSorted(set2);
    }

    TSubsystem RandomSubsystem() {
        return static_cast<TSubsystem>(Random(1, 3));
    }

    std::unordered_map<TSubsystem, std::unordered_set<ui32>> Chunks;
    TActorId ChunkKeeperId;

    ui32 TotalAllocated = 0;

    TStringStream History;

    ui32 Seed;
    std::mt19937 Rng;

#undef ADD_TO_HISTORY
};

Y_UNIT_TEST(Random) {
    TTestCtx ctx;
    ctx.Initialize();
    ctx.RunRandom();
}

class TTestSubsystem : public TActorBootstrapped<TTestSubsystem> {
public:
    TTestSubsystem(TActorId chunkKeeperId)
        : ChunkKeeperId(chunkKeeperId)
    {}

    void Bootstrap() {
        Become(&TThis::StateFunc);
        Send(ChunkKeeperId, NActors::NewEvent<TEvChunkKeeperAllocate>(Subsystem));
    }

private:
    STRICT_STFUNC(StateFunc,
        hFunc(TEvChunkKeeperAllocateResult, Handle)
        hFunc(TEvChunkKeeperDiscoverResult, Handle)
        hFunc(TEvChunkKeeperFreeResult, Handle)
        cFunc(TEvents::TEvWakeup::EventType, HandleWakeup)
    );

    void Handle(const TEvChunkKeeperAllocateResult::TPtr& ev) {
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
        Ctest << "Allocated ChunkIdx# " << *ev->Get()->ChunkIdx << Endl;
        Schedule(TDuration::Minutes(10), NActors::NewEvent<TEvents::TEvWakeup>());
    }

    void Handle(const TEvChunkKeeperDiscoverResult::TPtr& ev) {
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
        Ctest << "Handle TEvChunkKeeperDiscoverResult" << Endl;
        for (const auto& chunk : ev->Get()->Chunks) {
            Ctest << "ChunkIdx# " << chunk.ChunkIdx << " ShredRequested# " << chunk.ShredRequested << Endl;
            if (chunk.ShredRequested) {
                Send(ChunkKeeperId, NActors::NewEvent<TEvChunkKeeperFree>(chunk.ChunkIdx, Subsystem));
            }
        }
    }

    void Handle(const TEvChunkKeeperFreeResult::TPtr& ev) {
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
    }

    void HandleWakeup() {
        Send(ChunkKeeperId, NActors::NewEvent<TEvChunkKeeperDiscover>(Subsystem));
        Schedule(TDuration::Minutes(10), NActors::NewEvent<TEvents::TEvWakeup>());
    }

private:
    constexpr static NKikimrVDiskData::TChunkKeeperEntryPoint::ESubsystem Subsystem =
            NKikimrVDiskData::TChunkKeeperEntryPoint::Test1;
    TActorId ChunkKeeperId;
};

Y_UNIT_TEST(Shred) {
    TTestCtx ctx;
    ctx.Initialize();
    ctx.UpdateChunkKeeperId();

    {
        TTestSubsystem* actor = new TTestSubsystem(ctx.ChunkKeeperId);
        ctx.Env->Runtime->Register(actor, ctx.ChunkKeeperId.NodeId());
    }

    ctx.Env->Sim(TDuration::Seconds(5));

    while (true) {
        const TActorId edge = ctx.Env->Runtime->AllocateEdgeActor(ctx.Env->Settings.ControllerNodeId, __FILE__, __LINE__);
        auto ev = std::make_unique<TEvBlobStorage::TEvControllerShredRequest>(1);
        ctx.Env->Runtime->SendToPipe(ctx.Env->TabletId, edge, ev.release(), 0, TTestActorSystem::GetPipeConfigWithRetries());
        auto res = ctx.Env->WaitForEdgeActorEvent<TEvBlobStorage::TEvControllerShredResponse>(edge, false,
                TAppData::TimeProvider->Now() + TDuration::Minutes(30));
        UNIT_ASSERT(res);
        if (res->Get()->Record.GetCompleted()) {
            break;
        }
        ctx.Env->Sim(TDuration::Minutes(10));
    }

    ctx.Env->Sim(TDuration::Seconds(5));
}

}

} // namespace NKikimr
