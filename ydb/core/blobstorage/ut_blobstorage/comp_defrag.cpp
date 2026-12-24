#include <ydb/library/actors/core/actor_coroutine.h>

#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/common.h>
#include <ydb/core/load_test/service_actor.h>
#include <ydb/core/util/lz4_data_generator.h>
#include <ydb/core/blobstorage/vdisk/defrag/defrag_quantum.h>
#include <ydb/core/blobstorage/vdisk/defrag/defrag_search.h>
#include <ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompactbroker.h>

#include <library/cpp/protobuf/util/pb_io.h>

struct TMetrics {
    ui64 CompactionBytesRead = 0;
    ui64 CompactionBytesWritten = 0;
    ui64 DefragBytesRewritten = 0;

    ui64 Level0 = 0;
    ui64 Level1 = 0;
    ui64 Level2 = 0;
    ui64 Level3 = 0;

    ui64 HugeUsedChunks = 0;
    ui64 HugeChunksCanBeFreed = 0;
    ui64 HugeLockedChunks = 0;

    ui64 DskSpaceCurInplacedData = 0;
    ui64 DskUsedBytes = 0;
    ui64 DskTotalBytes = 0;

    ui64 SpaceInHugeChunksCouldBeFreedViaCompaction = 0;
};

struct TTetsEnvBase {
    TTetsEnvBase(TEnvironmentSetup::TSettings&& settings)
    : Env(std::move(settings))
    {
        Env.CreateBoxAndPool(1, 1);

        auto groups = Env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        GroupInfo = Env.GetGroupInfo(groups.front());

        VDiskActorId = GroupInfo->GetActorId(0);

        Sender = Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);

        NKikimrBlobStorage::TConfigRequest request;
        request.AddCommand()->MutableQueryBaseConfig();
        auto response = Env.Invoke(request);
        const auto& baseConfig = response.GetStatus(0).GetBaseConfig();
        UNIT_ASSERT_VALUES_EQUAL(GroupInfo->GroupID.GetRawId(), baseConfig.GetGroup(0).GetGroupId());
        PdiskLayout = MakePDiskLayout(baseConfig, GroupInfo->GetTopology(), baseConfig.GetGroup(0).GetGroupId());

        Env.Sim(TDuration::Minutes(1));
    }

    void SetIcbControl(const TString& control, ui64 value) {
        for (ui32 i = 1; i <= Env.Settings.NodeCount; ++i) {
            Env.SetIcbControl(i, control, value);
        }
    }

    template<class TEvent>
    void SendToDsProxy(TEvent* event) {
        Env.Runtime->WrapInActorContext(Sender, [&] {
            SendToBSProxy(Sender, GroupInfo->GroupID, event);
        });
    }

    ui64 AggregateVDiskCounters(const TString& subsystem, const TString& counter,
            std::unordered_map<TString, TString> labels = {}, const TString& service = "vdisks") {
        return Env.AggregateVDiskCounters(
            "test", Env.Settings.NodeCount,
            GroupInfo->GetTotalVDisksNum(), GroupInfo->GroupID.GetRawId(),
            PdiskLayout, subsystem, counter, labels, service
        );
    }

    TMetrics GetMetrics() {
        TMetrics metrics;
        const TString extendedService = "vdisks_extended";

        metrics.CompactionBytesRead = AggregateVDiskCounters("lsmhull", "LsmCompactionBytesRead");
        metrics.CompactionBytesWritten = AggregateVDiskCounters("lsmhull", "LsmCompactionBytesWritten");
        metrics.DefragBytesRewritten = AggregateVDiskCounters("defrag", "DefragBytesRewritten", {}, extendedService);

        metrics.Level0 = AggregateVDiskCounters("levels", "NumItems", {{"level", "0"}});
        for (ui32 level = 1; level <= 16; ++level) {
            metrics.Level1 += AggregateVDiskCounters("levels", "NumItems", {{"level", ToString(level)}}, extendedService);
        }
        metrics.Level2 = AggregateVDiskCounters("levels", "NumItems", {{"level", "17"}}, extendedService);
        metrics.Level3 = AggregateVDiskCounters("levels", "NumItems", {{"level", "18"}}, extendedService);

        metrics.HugeUsedChunks = AggregateVDiskCounters("outofspace", "HugeUsedChunks");
        metrics.HugeChunksCanBeFreed = AggregateVDiskCounters("outofspace", "HugeChunksCanBeFreed");
        metrics.HugeLockedChunks = AggregateVDiskCounters("outofspace", "HugeLockedChunks", {}, extendedService);

        metrics.DskSpaceCurInplacedData = AggregateVDiskCounters("outofspace", "DskSpaceCurInplacedData");
        metrics.DskUsedBytes = AggregateVDiskCounters("outofspace", "DskUsedBytes");
        metrics.DskTotalBytes = AggregateVDiskCounters("outofspace", "DskTotalBytes");

        metrics.SpaceInHugeChunksCouldBeFreedViaCompaction = AggregateVDiskCounters(
            "defrag", "SpaceInHugeChunksCouldBeFreedViaCompaction", {}, extendedService);

        return metrics;
    }

    TMetrics PrintMetrics() {
        auto metrics = GetMetrics();
        Cerr << "Compaction bytes read: " << metrics.CompactionBytesRead << Endl
             << "Compaction bytes written: " << metrics.CompactionBytesWritten << Endl
             << "Defrag bytes rewritten: " << metrics.DefragBytesRewritten << Endl
             << "Level 0: " << metrics.Level0 << Endl
             << "Level 1: " << metrics.Level1 << Endl
             << "Level 2: " << metrics.Level2 << Endl
             << "Level 3: " << metrics.Level3 << Endl
             << "Huge Used Chunks: " << metrics.HugeUsedChunks << Endl
             << "Huge Chunks Can Be Freed: " << metrics.HugeChunksCanBeFreed << Endl
             << "Huge Locked Chunks: " << metrics.HugeLockedChunks << Endl
             << "Dsk Space Cur Inplaced Data: " << metrics.DskSpaceCurInplacedData << Endl
             << "Dsk Used Bytes: " << metrics.DskUsedBytes << Endl
             << "Dsk Total Bytes: " << metrics.DskTotalBytes << Endl
             << "Space In Huge Chunks Could Be Freed Via Compaction: " << metrics.SpaceInHugeChunksCouldBeFreedViaCompaction << Endl
             << "=========================================================" << Endl;
        return metrics;
    }

    std::function<bool(ui32, std::unique_ptr<IEventHandle>&)> SetFilterFunction(ui32 eventType, std::function<bool(ui32, std::unique_ptr<IEventHandle>&)> func) {
        std::function<bool(ui32, std::unique_ptr<IEventHandle>&)> oldFunc = Filters[eventType];
        if (func == nullptr) {
            Filters.erase(eventType);
        } else {
            Filters[eventType] = std::move(func);
        }
        return oldFunc;
    }

    virtual std::unique_ptr<TEvBlobStorage::TEvPut> GetData(ui32 index) const = 0;

    void WriteData(ui32 N, ui32 batchSize) {
        // warm up ds proxy and bs queue
        SendToDsProxy(GetData(0).release());
        auto res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(Sender, false);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);

        // write data in batches
        for (ui32 i = 0; i < N / batchSize; ++i) {
            for (ui32 j = 0; j < batchSize; ++j) {
                SendToDsProxy(GetData(i * batchSize + j).release());
            }
            for (ui32 j = 0; j < batchSize; ++j) {
                auto res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(Sender, false);
                if (res->Get()->Status != NKikimrProto::OK) {
                    PrintMetrics();
                }
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            }
        }
    }

    void RunFullCompaction() {
        Cerr << "Running full compaction" << Endl;
        Env.Sim(TDuration::Seconds(20));
        for (ui32 i = 0; i < GroupInfo->GetTotalVDisksNum(); ++i) {
            const TActorId& vdiskId = GroupInfo->GetActorId(i);
            Env.CompactVDisk(vdiskId);
        }
        Env.Sim(TDuration::Seconds(20));
    }

    TEnvironmentSetup Env;
    TIntrusivePtr<TBlobStorageGroupInfo> GroupInfo;
    TActorId VDiskActorId;
    ui32 CollectGeneration = 0;
    TActorId Sender;
    std::vector<ui32> PdiskLayout;
    std::unordered_map<ui32, std::function<bool(ui32, std::unique_ptr<IEventHandle>&)>> Filters;
};


#define UNIT_ASSERT_VALUE_IN(min, value, max) \
    UNIT_ASSERT_C((min) <= (value) && (value) <= (max), \
        "Value " << value << " is not in range [" << min << ", " << max << "]")


struct TTetsEnvCompThrottler : TTetsEnvBase {
    using TTetsEnvBase::TTetsEnvBase;
    TTetsEnvCompThrottler() : TTetsEnvBase({
        .NodeCount = 8,
        .VDiskReplPausedAtStart = false,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
    }) {
        Data = FastGenDataForLZ4(128 * 1024, 0);
    }

    std::unique_ptr<TEvBlobStorage::TEvPut> GetData(ui32 index) const {
        ui32 tabletId = 1;
        auto& data = Data;
        auto id = TLogoBlobID(tabletId, 1, index, 0, data.size(), 0);
        return NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(id, data, TInstant::Max());
    }

    TString Data;
};

ui32 GetMsgSize(std::unique_ptr<IEventBase>& msg) {
    if (msg->Type() == TEvBlobStorage::EvChunkWrite) {
        auto *write = static_cast<NPDisk::TEvChunkWrite*>(msg.get());
        return write->PartsPtr ? write->PartsPtr->ByteSize() : 0;
    } else {
        auto *read = static_cast<NPDisk::TEvChunkRead*>(msg.get());
        return read->Size;
    }
    return 0;
}

struct TCompStatPerNode {
    ui64 BytesWritten = 0;
    ui64 BytesRead = 0;

    void AddWrittenBytes(ui64 bytes) {
        BytesWritten += bytes;
    }

    void AddReadBytes(ui64 bytes) {
        BytesRead += bytes;
    }

    void Clear() {
        BytesWritten = BytesRead = 0;
    }

    ui64 GetSumBytes() {
        return BytesWritten + BytesRead;
    }
};

struct TCompStat {
    TCompStat() {
        for (ui32 i = 1; i <= 8; i++) {
            NodeCompStats[i] = TCompStatPerNode();
        }
    }

    void AddBytes(ui32 nodeId, NPDisk::TEvChunkWrite* msg) {
        NodeCompStats[nodeId].AddWrittenBytes(msg->PartsPtr ? msg->PartsPtr->ByteSize() : 0);
    }

    void AddBytes(ui32 nodeId, NPDisk::TEvChunkRead* msg) {
        NodeCompStats[nodeId].AddReadBytes(msg->Size);
    }

    ui64 GetSumWrittenBytes() {
        ui64 result = 0;
        for (ui32 i = 1; i <= 8; i++) {
            result += NodeCompStats[i].BytesWritten;
        }
        return result;
    }

    ui64 GetSumReadBytes() {
        ui64 result = 0;
        for (ui32 i = 1; i <= 8; i++) {
            result += NodeCompStats[i].BytesRead;
        }
        return result;
    }

    ui64 GetSumBytes() {
        return GetSumWrittenBytes() + GetSumReadBytes();
    }

    void Clear() {
        for (ui32 i = 1; i <= 8; i++) {
            NodeCompStats[i].Clear();
        }
    }

    THashMap<ui32, TCompStatPerNode> NodeCompStats;
};

void CheckCompStat(TDuration duration, TCompStatPerNode& nodeStat, ui32 rate) {
    if (!rate) {
        return;
    }
    UNIT_ASSERT(nodeStat.BytesWritten + nodeStat.BytesRead <= (duration.Seconds() + 1) * rate);
}

Y_UNIT_TEST_SUITE(CompactionThrottler) {

    Y_UNIT_TEST(CompactionLoad) {
        TTetsEnvCompThrottler env;
        ui32 N = 7000;
        ui32 batchSize = 1000;

        TCompStat compStats;
        ui64 compactionBytesWritten = 0, compactionBytesRead = 0;
        ui64 expectedCompactionBytesWritten = 0;

        std::unordered_map<ui32, ui64> firstRequests;

        env.Env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvChunkWrite: {
                    auto *write = ev->Get<NPDisk::TEvChunkWrite>();
                    compStats.AddBytes(nodeId, write);
                    break;
                }
                case TEvBlobStorage::EvChunkRead: {
                    auto *read = ev->Get<NPDisk::TEvChunkRead>();
                    compStats.AddBytes(nodeId, read);
                    break;
                }
            }
            return true;
        };

        env.WriteData(N, batchSize);

        // run first full compaction for stabilize lsm
        env.RunFullCompaction();

        compactionBytesWritten = env.GetMetrics().CompactionBytesWritten;
        compactionBytesRead = env.GetMetrics().CompactionBytesRead;
        compStats.Clear();

        // run 2 full compaction for calculate read and write rate without throttler
        env.RunFullCompaction();

        expectedCompactionBytesWritten = compactionBytesWritten = env.GetMetrics().CompactionBytesWritten - compactionBytesWritten;
        compactionBytesRead = env.GetMetrics().CompactionBytesRead - compactionBytesRead;
        UNIT_ASSERT_EQUAL(compactionBytesWritten, compStats.GetSumWrittenBytes());
        UNIT_ASSERT_EQUAL(compactionBytesRead, compStats.GetSumReadBytes());

        std::unordered_map<ui32, ui32> nodeCompRate;
        std::unordered_map<ui32, ui32> expectedWorkingSeconds;
        { // set up throttler rate
            nodeCompRate[1] = 0; // without throttler
            nodeCompRate[2] = compStats.NodeCompStats[2].GetSumBytes() + 1; // more then sum value (like without throttler)
            for (ui32 i = 3; i <= env.Env.Settings.NodeCount; ++i) {
                expectedWorkingSeconds[i] = 50 * (i - 2); // +50 sec for compaction for each next nodes
                nodeCompRate[i] = compStats.NodeCompStats[i].GetSumBytes() / (expectedWorkingSeconds[i]);
            }
            for (ui32 i = 1; i <= env.Env.Settings.NodeCount; ++i) {
                env.Env.SetIcbControl(i, "VDiskControls.HullCompThrottlerBytesRate", nodeCompRate[i]);
            }
            env.Env.Sim(TDuration::Minutes(1));
        }

        std::unordered_map<TActorId, std::unique_ptr<IEventHandle>> waitingCompactions;
        ui32 compactionsFinishedCount = 0;
        { // start 3 full compaction to check compaction throttler
            for (ui32 i = 0; i < env.GroupInfo->GetTotalVDisksNum(); ++i) {
                const TActorId& vdiskId = env.GroupInfo->GetActorId(i);
                auto waitingCompactionActorId = env.Env.Runtime->AllocateEdgeActor(vdiskId.NodeId());
                env.Env.Runtime->Send(IEventHandle::Create(vdiskId, waitingCompactionActorId, TEvCompactVDisk::Create(EHullDbType::LogoBlobs, TEvCompactVDisk::EMode::FULL)), vdiskId.NodeId());
                TTestActorSystem::TEdgeActor *waitingCompactionActor = dynamic_cast<TTestActorSystem::TEdgeActor*>(env.Env.Runtime->GetActor(waitingCompactionActorId));
                waitingCompactionActor->WaitForEvent(&waitingCompactions[waitingCompactionActorId]);
            }

        }

        TInstant startCompactions = env.Env.Runtime->GetClock();
        compStats.Clear();

        ui32 i = 0;
        while (compactionsFinishedCount < env.GroupInfo->GetTotalVDisksNum()) {
            for (auto it = waitingCompactions.begin(); it != waitingCompactions.end(); ) {
                TInstant now = env.Env.Runtime->GetClock();
                auto nodeId = it->first.NodeId();
                auto nodeStat = compStats.NodeCompStats[nodeId];
                CheckCompStat(now - startCompactions, nodeStat, nodeCompRate[nodeId]);
                if (it->second && it->second->GetTypeRewrite() == TEvBlobStorage::EvCompactVDiskResult) {
                    env.Env.Runtime->DestroyActor(it->first);
                    it = waitingCompactions.erase(it);
                    compactionsFinishedCount++;

                    // check compaction wotking time
                    if (nodeId <= 2) {
                        // nodes without rate limit
                        UNIT_ASSERT_EQUAL(i, 1); // <= 10 sec
                    } else {
                        // node with rate limit
                        UNIT_ASSERT_VALUE_IN((i - 1) * 10, expectedWorkingSeconds[nodeId], i * 10);
                    }
                } else {
                    ++it;
                }
            }
            i++;
            env.Env.Sim(TDuration::Seconds(10));
        }

        UNIT_ASSERT_EQUAL(compStats.GetSumWrittenBytes(), expectedCompactionBytesWritten);

    }

}

struct TTestEnvCompDefragIndependent : TTetsEnvBase {
    static constexpr ui64 CHUNK_SIZE = 32_MB;
    static constexpr ui64 MIN_HUGE_BLOB_SIZE = 128_KB;
    static constexpr ui64 MAX_DEFRAG_INFLIGHT = 2;

    using TTetsEnvBase::TTetsEnvBase;
    TTestEnvCompDefragIndependent(double garbageThresholdToRunCompaction = 0.0,
            TBlobStorageGroupType erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            EBlobHeaderMode headerMode = EBlobHeaderMode::OLD_HEADER)
        : TTetsEnvBase({
            .NodeCount = erasure.BlobSubgroupSize(),
            .VDiskReplPausedAtStart = false,
            .Erasure = erasure,
            .VDiskConfigPreprocessor = [headerMode](TVDiskConfig& config) {
                config.BlobHeaderMode = headerMode;
            },
            .DiskType = NPDisk::EDeviceType::DEVICE_TYPE_ROT,
            .MinHugeBlobInBytes = MIN_HUGE_BLOB_SIZE,
            .PDiskSize = 20_GB,
            .PDiskChunkSize = CHUNK_SIZE,
        })
    {
        DataSmall = FastGenDataForLZ4(32_KB, 0);
        DataLarge = FastGenDataForLZ4(256_KB * erasure.DataParts(), 0);

        SetIcbControl("VDiskControls.MaxChunksToDefragInflight", MAX_DEFRAG_INFLIGHT);
        SetIcbControl("VDiskControls.DefaultHugeGarbagePerMille", 50);
        SetIcbControl("VDiskControls.GarbageThresholdToRunFullCompactionPerMille", garbageThresholdToRunCompaction * 1000);
        Env.Sim(TDuration::Minutes(1));

        Env.Runtime->FilterFunction = [this](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            auto eventType = ev->GetTypeRewrite();
            auto it = Filters.find(eventType);
            if (it != Filters.end()) {
                return it->second(nodeId, ev);
            }
            return true;
        };

        SetFilterFunction(TEvBlobStorage::EvVPut, [this](ui32, std::unique_ptr<IEventHandle>& ev) {
            auto put = ev->Get<TEvBlobStorage::TEvVPut>();
            auto id = LogoBlobIDFromLogoBlobID(put->Record.GetBlobID());
            if (!SeenParts.insert({id.Step(), id.PartId()}).second) {
                return true; // skip duplicates;
            }
            ui64 bytes = put->GetBufferBytes();
            if (bytes >= MIN_HUGE_BLOB_SIZE) {
                BytesWrittenLarge += bytes;
            } else {
                BytesWrittenSmall += bytes;
            }
            return true;
        });
        SetFilterFunction(TEvBlobStorage::EvCompactVDisk, [this](ui32 nodeId, std::unique_ptr<IEventHandle>&) {
            CompactionsPerNode[nodeId]++;
            return true;
        });
        SetFilterFunction(NKikimr::TEvDefragQuantumResult::EventType, [this](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            auto res = ev->Get<NKikimr::TEvDefragQuantumResult>();
            ChunksFreedByDefragPerNode[nodeId] += res->Stat.FreedChunks.size();
            DefragQuantumsPerNode[nodeId]++;
            return true;
        });
    }

    std::unique_ptr<TEvBlobStorage::TEvPut> GetData(ui32 index) const {
        ui32 tabletId = index % 2 + 1;
        auto& data = index % 100 < 10 ? DataLarge : DataSmall;
        auto id = TLogoBlobID(tabletId, 1, index, 0, data.size(), 0);
        return NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(id, data, TInstant::Max());
    }

    TString DataSmall, DataLarge;

    ui64 BytesWrittenSmall = 0, BytesWrittenLarge = 0;
    std::unordered_map<ui32, ui32> CompactionsPerNode;
    std::unordered_map<ui32, ui32> ChunksFreedByDefragPerNode;
    std::unordered_map<ui32, ui32> DefragQuantumsPerNode;
    std::unordered_set<std::pair<ui32, ui32>> SeenParts;
};


void DeleteHugeBlobsOfTablet(TTetsEnvBase& env, ui32 N, ui32 tabletId) {
    auto keep = std::make_unique<TVector<TLogoBlobID>>();
    for (ui32 i = 0; i < N; ++i) {
        auto ev = env.GetData(i);
        if (ev->Id.TabletID() == tabletId && ev->Buffer.size() < TTestEnvCompDefragIndependent::MIN_HUGE_BLOB_SIZE * 4) {
            keep->push_back(ev->Id);
        }
    }
    env.Env.Runtime->WrapInActorContext(env.Sender, [&] {
        SendToBSProxy(
            env.Sender, env.GroupInfo->GroupID,
            NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(
                tabletId, 1, 1,
                0, true, 1, Max<ui32>(),
                keep.release(), nullptr, TInstant::Max(), true
            )
        );
    });
    const auto& res = env.Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(env.Sender);
    UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
}

struct TTestEnvFullChunkObsoleteRefs : TTetsEnvBase {
    static constexpr ui64 CHUNK_SIZE = 32_MB;
    static constexpr ui64 MIN_HUGE_BLOB_SIZE = 128_KB;

    TTestEnvFullChunkObsoleteRefs()
        : TTetsEnvBase({
            .NodeCount = 1,
            .VDiskReplPausedAtStart = false,
            .Erasure = TBlobStorageGroupType::ErasureNone,
            .DiskType = NPDisk::EDeviceType::DEVICE_TYPE_ROT,
            .MinHugeBlobInBytes = MIN_HUGE_BLOB_SIZE,
            .PDiskSize = 1_GB,
            .PDiskChunkSize = CHUNK_SIZE,
        })
    {
        Data = FastGenDataForLZ4(4_MB, 0);

        SetIcbControl("VDiskControls.MaxChunksToDefragInflight", 1);
        SetIcbControl("VDiskControls.DefaultHugeGarbagePerMille", 50);
        SetIcbControl("VDiskControls.GarbageThresholdToRunFullCompactionPerMille", 10);
        Env.Sim(TDuration::Minutes(1));

        Env.Runtime->FilterFunction = [this](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            auto eventType = ev->GetTypeRewrite();
            auto it = Filters.find(eventType);
            if (it != Filters.end()) {
                return it->second(nodeId, ev);
            }
            return true;
        };
    }

    std::unique_ptr<TEvBlobStorage::TEvPut> GetData(ui32 index) const override {
        auto id = TLogoBlobID(1, 1, index, 0, Data.size(), 0);
        return NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(id, Data, TInstant::Max());
    }

    void PutBlob(ui32 index) {
        TLogoBlobID id(1, 1, index, 0, Data.size(), 0);
        const TVDiskID& vdiskId = GroupInfo->GetVDiskId(0);
        Env.WithQueueId(vdiskId, NKikimrBlobStorage::EVDiskQueueId::PutTabletLog, [&](TActorId queueId) {
            const TActorId& edge = Env.Runtime->AllocateEdgeActor(queueId.NodeId(), __FILE__, __LINE__);
            Env.Runtime->Send(IEventHandle::Create(queueId, edge, new TEvBlobStorage::TEvVPut(TLogoBlobID(id, 1),
                TRope(Data), vdiskId, false, nullptr, TInstant::Max(), NKikimrBlobStorage::EPutHandleClass::TabletLog,
                false)), queueId.NodeId());
            auto res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Record.GetStatus(), NKikimrProto::OK);
        });
        Env.Sim();
    }

    std::map<ui32, TVector<TLogoBlobID>> CaptureHugeBlobsByChunk() {
        std::map<ui32, TVector<TLogoBlobID>> chunkToBlobs;
        auto res = Env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult,
            TEvBlobStorage::TEvCaptureVDiskLayout>(VDiskActorId);
        for (const auto& item : res->Layout) {
            using T = TEvBlobStorage::TEvCaptureVDiskLayoutResult;
            if (item.Database == T::EDatabase::LogoBlobs && item.RecordType == T::ERecordType::HugeBlob) {
                chunkToBlobs[item.Location.ChunkIdx].push_back(item.BlobId);
            }
        }
        return chunkToBlobs;
    }

    void CollectWithKeep(TVector<TLogoBlobID> keep) {
        const TActorId sender = Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        Env.Runtime->WrapInActorContext(sender, [&] {
            SendToBSProxy(
                sender, GroupInfo->GroupID,
                NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(
                    1, 1, ++CollectGeneration,
                    0, true, 1, Max<ui32>(),
                    new TVector<TLogoBlobID>(std::move(keep)), nullptr, TInstant::Max(), true
                )
            );
        });
        const auto& res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
    }

    void CollectDoNotKeep(TVector<TLogoBlobID> doNotKeep) {
        const TActorId sender = Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        Env.Runtime->WrapInActorContext(sender, [&] {
            SendToBSProxy(
                sender, GroupInfo->GroupID,
                NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(
                    1, 1, ++CollectGeneration,
                    0, false, 0, 0,
                    nullptr, new TVector<TLogoBlobID>(std::move(doNotKeep)), TInstant::Max(), true
                )
            );
        });
        const auto& res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
    }

    TString Data;
};

struct TEvDefragStartQuantum : TEventLocal<TEvDefragStartQuantum, TEvBlobStorage::EvDefragStartQuantum> {
    NKikimr::TChunksToDefrag ChunksToDefrag;
};

struct TTestEnvCompBroker {
    TTestEnvCompBroker(ui32 numGroups = 3, ui32 nodeCount = 8, ui32 maxCompactionsLimit = 2)
        : NumGroups(numGroups)
        , MaxCompactionsLimit(maxCompactionsLimit)
        , Env({
            .NodeCount = nodeCount,
            .VDiskReplPausedAtStart = false,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        })
    {
        Env.CreateBoxAndPool(1, NumGroups);
        auto groups = Env.GetGroups();
        
        for (auto groupId : groups) {
            GroupInfos.push_back(Env.GetGroupInfo(groupId));
        }

        Env.Sim(TDuration::Seconds(5));
        for (ui32 i = 1; i <= Env.Settings.NodeCount; ++i) {
            Env.SetIcbControl(i, "PDiskControls.MaxActiveCompactionsPerPDisk", MaxCompactionsLimit);
        }
        Env.Sim(TDuration::Seconds(5));

        for (ui32 groupIdx = 0; groupIdx < GroupInfos.size(); ++groupIdx) {
            auto& groupInfo = GroupInfos[groupIdx];
            GroupIdToGroupIdx[groupInfo->GroupID] = groupIdx;
            for (ui32 i = 0; i < groupInfo->GetTotalVDisksNum(); ++i) {
                TVDiskID vdiskId = groupInfo->GetVDiskId(i);
                TActorId actorId = groupInfo->GetActorId(i);
                VDiskIdToGroupIdx[vdiskId.ToString()] = groupIdx;
                VDiskActorIdToVDiskId[actorId] = vdiskId.ToString();
            }
        }
    }

    void WriteDataToAllGroups(ui32 numBlobs, ui64 blobSize) {
        TString data = FastGenDataForLZ4(blobSize, 0);
        TActorId sender = Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        
        for (ui32 groupIdx = 0; groupIdx < GroupInfos.size(); ++groupIdx) {
            auto& groupInfo = GroupInfos[groupIdx];
            for (ui32 i = 0; i < numBlobs; ++i) {
                TLogoBlobID blobId(1 + groupIdx, 1, i, 0, data.size(), 0);
                Env.Runtime->WrapInActorContext(sender, [&] {
                    SendToBSProxy(sender, groupInfo->GroupID, 
                        NActors::NewEvent<TEvBlobStorage::TEvPut>(blobId, data, TInstant::Max()));
                });
                
                auto res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(sender, false);
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            }
        }
    }

    void StabilizeWithCompaction() {
        for (const auto& groupInfo : GroupInfos) {
            for (ui32 i = 0; i < groupInfo->GetTotalVDisksNum(); ++i) {
                const TActorId& vdiskId = groupInfo->GetActorId(i);
                Env.CompactVDisk(vdiskId);
            }
        }
        Env.Sim(TDuration::Minutes(2));
    }

    ui32 GetGroupIdx(const TString& vdiskId) const {
        auto it = VDiskIdToGroupIdx.find(vdiskId);
        Y_ABORT_UNLESS(it != VDiskIdToGroupIdx.end());
        return it->second;
    }

    ui32 GetGroupIdxByGroupId(const TGroupId& groupId) const {
        auto it = GroupIdToGroupIdx.find(groupId);
        Y_ABORT_UNLESS(it != GroupIdToGroupIdx.end());
        return it->second;
    }

    TString GetVDiskId(const TActorId& actorId) const {
        auto it = VDiskActorIdToVDiskId.find(actorId);
        Y_ABORT_UNLESS(it != VDiskActorIdToVDiskId.end());
        return it->second;
    }

    ui32 GetTotalVDisks() const {
        ui32 total = 0;
        for (const auto& groupInfo : GroupInfos) {
            total += groupInfo->GetTotalVDisksNum();
        }
        return total;
    }

    const ui32 NumGroups;
    const ui32 MaxCompactionsLimit;
    TEnvironmentSetup Env;
    std::vector<TIntrusivePtr<TBlobStorageGroupInfo>> GroupInfos;
    std::unordered_map<TGroupId, ui32> GroupIdToGroupIdx;
    std::unordered_map<TString, ui32> VDiskIdToGroupIdx;
    std::unordered_map<TActorId, TString> VDiskActorIdToVDiskId;
};

Y_UNIT_TEST_SUITE(CompDefrag) {

    void TestDoesItWork(TBlobStorageGroupType erasure, EBlobHeaderMode mode = EBlobHeaderMode::OLD_HEADER) {
        std::unordered_map<TActorId, ui32> pendingChunkDeletes;
        std::unordered_map<ui32, ui32> freedHugeChunks;
        TTestEnvCompDefragIndependent env(0.01, erasure, mode);

        ui32 N = 70000;
        ui32 batchSize = 1000;

        env.WriteData(N, batchSize);
        env.RunFullCompaction();
        ui64 compactionBytesWritten = 0;
        ui32 totalHugeChunks = env.GetMetrics().HugeUsedChunks;

        { // check metrics
            Cerr << "Bytes written (small): " << env.BytesWrittenSmall << Endl
                << "Bytes written (large): " << env.BytesWrittenLarge << Endl;
            auto metrics = env.PrintMetrics();
            UNIT_ASSERT_VALUE_IN(N * erasure.TotalPartCount(), metrics.Level0 + metrics.Level1 + metrics.Level2 + metrics.Level3, N * erasure.BlobSubgroupSize());
            UNIT_ASSERT_VALUE_IN(N * erasure.TotalPartCount(), metrics.Level2, N * erasure.BlobSubgroupSize()); // everything should be on level 2
            // Each VDisk may retain one partially filled chunk for this slot size.
            UNIT_ASSERT_VALUE_IN(env.BytesWrittenLarge / TTestEnvCompDefragIndependent::CHUNK_SIZE,
                metrics.HugeUsedChunks, std::ceil(env.BytesWrittenLarge * 1.125 / TTestEnvCompDefragIndependent::CHUNK_SIZE)
                    + erasure.BlobSubgroupSize());

            compactionBytesWritten = metrics.CompactionBytesWritten;

            for (auto& [nodeId, count] : env.CompactionsPerNode) {
                Cerr << "Node " << nodeId << " had " << count << " compactions" << Endl;
                UNIT_ASSERT_GE(count, 1);
                count = 0; // reset
            }
        }


        // HugeKeeper sends TEvNotifyChunksDeleted only after the deletion log record is committed.
        env.SetFilterFunction(NPDisk::TEvLog::EventType, [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            const auto* msg = ev->Get<NPDisk::TEvLog>();
            if (msg->Signature.GetUnmasked() == TLogSignature::SignatureHugeBlobFreeChunk) {
                pendingChunkDeletes.emplace(ev->Sender, msg->CommitRecord.DeleteChunks.size());
            }
            return true;
        });
        env.SetFilterFunction(TEvNotifyChunksDeleted::EventType, [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (auto it = pendingChunkDeletes.find(ev->Sender); it != pendingChunkDeletes.end()) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get<TEvNotifyChunksDeleted>()->Chunks.size(), it->second);
                freedHugeChunks[nodeId] += it->second;
                pendingChunkDeletes.erase(it);
            }
            return true;
        });
        DeleteHugeBlobsOfTablet(env, N, 1);
        env.Env.Sim(TDuration::Minutes(30)); // defrag scheduler runs every 5-5.5 minutes
        UNIT_ASSERT(pendingChunkDeletes.empty());
        for (const auto& [nodeId, count] : env.CompactionsPerNode) {
            ui32 chunksFreed = freedHugeChunks[nodeId];
            Cerr << "Node " << nodeId << " had " << count << " compactions and " << chunksFreed << " chunks freed" << Endl;
            UNIT_ASSERT_GT(chunksFreed, TTestEnvCompDefragIndependent::MAX_DEFRAG_INFLIGHT);
            UNIT_ASSERT_VALUE_IN(1, count, chunksFreed / TTestEnvCompDefragIndependent::MAX_DEFRAG_INFLIGHT - 1);
        }
        env.RunFullCompaction(); // release obsolete huge references created by defrag
        env.Env.Sim(TDuration::Minutes(30));


        { // check metrics
            auto metrics = env.PrintMetrics();

            Cerr << "Total compaction bytes written during deletion: " << metrics.CompactionBytesWritten - compactionBytesWritten << Endl
                << "Amplification to lsm size: " << (metrics.CompactionBytesWritten - compactionBytesWritten) / float(metrics.DskSpaceCurInplacedData) << Endl;

            UNIT_ASSERT_GT(metrics.DefragBytesRewritten, 0);
            UNIT_ASSERT_VALUES_EQUAL(metrics.HugeChunksCanBeFreed, 0);
            UNIT_ASSERT_LT(env.GetMetrics().HugeUsedChunks, totalHugeChunks);
        }
        for (ui32 pass = 0; pass < 2; ++pass) {
            if (pass) {
                for (ui32 node = 1; node <= erasure.BlobSubgroupSize(); ++node) {
                    env.Env.RestartNode(node);
                }
                env.Env.Sim(TDuration::Minutes(1));
            }
            env.Sender = env.Env.Runtime->AllocateEdgeActor(1);
            // Tablet 2 survives the GC above; check one huge and one inline blob.
            for (ui32 index : {3, 13}) {
                auto put = env.GetData(index);
                env.SendToDsProxy(NActors::NewEvent<TEvBlobStorage::TEvGet>(put->Id, 0, 0, TInstant::Max(),
                    NKikimrBlobStorage::FastRead));
                auto get = env.Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(env.Sender, false);
                UNIT_ASSERT_VALUES_EQUAL(get->Get()->Status, NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(get->Get()->ResponseSz, 1);
                UNIT_ASSERT_VALUES_EQUAL(get->Get()->Responses[0].Status, NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(get->Get()->Responses[0].Buffer.ConvertToString(), put->Buffer.ConvertToString());
            }
        }
    }

    Y_UNIT_TEST(DoesItWork) {
        TestDoesItWork(TBlobStorageGroupType::Erasure4Plus2Block);
    }

    Y_UNIT_TEST(DoesItWorkBlock82) {
        TestDoesItWork(TBlobStorageGroupType::Erasure8Plus2Block, EBlobHeaderMode::NO_HEADER);
    }

    Y_UNIT_TEST(DelayedCompaction) {
        TTestEnvCompDefragIndependent env(0.01);
        ui32 N = 50000;
        ui32 batchSize = 1000;

        env.WriteData(N, batchSize);
        env.RunFullCompaction();
        // env.Env.Sim(TDuration::Minutes(10));
        ui32 totalHugeChunks = env.GetMetrics().HugeUsedChunks;

        // disable compaction to test defrag without compaction
        TVector<std::unique_ptr<IEventHandle>> compactions;
        auto oldCompFilter = env.SetFilterFunction(TEvBlobStorage::EvCompactVDisk, [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            compactions.push_back(std::move(ev));
            return false; // skip compaction events
        });

        DeleteHugeBlobsOfTablet(env, N, 1);
        // wait for defrag to free all chunks it could free
        env.Env.Sim(TDuration::Minutes(30)); // defrag scheduler runs every 5-5.5 minutes
        UNIT_ASSERT_VALUES_EQUAL(env.GetMetrics().HugeUsedChunks, totalHugeChunks);

        // check that defrag terminating without compaction
        env.ChunksFreedByDefragPerNode.clear();
        env.Env.Sim(TDuration::Minutes(10));
        UNIT_ASSERT_VALUES_EQUAL(env.GetMetrics().HugeUsedChunks, totalHugeChunks);
        UNIT_ASSERT_VALUES_EQUAL(env.ChunksFreedByDefragPerNode.size(), 0);

        env.CompactionsPerNode.clear();
        env.SetFilterFunction(TEvBlobStorage::EvCompactVDisk, std::move(oldCompFilter));
        for (auto& ev : compactions) {
            auto nodeId = ev->Recipient.NodeId();
            env.Env.Runtime->Send(ev.release(), nodeId);
        }
        env.Env.Sim(TDuration::Minutes(10));

        for (const auto& [nodeId, count] : env.CompactionsPerNode) {
            Cerr << "Node " << nodeId << " had " << count << " compactions" << Endl;
            UNIT_ASSERT_VALUES_EQUAL(count, 1);
        }

        auto metrics = env.PrintMetrics();
        UNIT_ASSERT_VALUES_EQUAL(metrics.HugeChunksCanBeFreed, 0);
        UNIT_ASSERT_LT(env.GetMetrics().HugeUsedChunks, totalHugeChunks);

    }

    Y_UNIT_TEST(NoCompactionRequestsUntilPreviousFinishes) {
        // Every VDisk must request a compaction after the deletion. With 4064-byte sector payloads, as a real PDisk
        // has, each VDisk can free about 200 MB here, so the threshold is kept well below that (about 107 MB).
        TTestEnvCompDefragIndependent env(0.005);
        ui32 N = 50000;
        ui32 batchSize = 1000;

        env.WriteData(N, batchSize);
        env.RunFullCompaction();
        ui32 totalHugeChunks = env.GetMetrics().HugeUsedChunks;

        // disable compaction to test defrag without compaction
         TVector<std::unique_ptr<IEventHandle>> compactions;
        auto oldCompFilter = env.SetFilterFunction(TEvBlobStorage::EvCompactVDisk, [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            compactions.push_back(std::move(ev));
            return false; // skip compaction events
        });

        DeleteHugeBlobsOfTablet(env, N, 1);
        // wait for defrag to free all chunks it could free
        env.Env.Sim(TDuration::Minutes(30)); // defrag scheduler runs every 5-5.5 minutes
        UNIT_ASSERT_VALUES_EQUAL(env.GetMetrics().HugeUsedChunks, totalHugeChunks);

        // check that defrag terminating without compaction
        env.ChunksFreedByDefragPerNode.clear();
        env.Env.Sim(TDuration::Minutes(10));
        UNIT_ASSERT_VALUES_EQUAL(env.GetMetrics().HugeUsedChunks, totalHugeChunks);
        UNIT_ASSERT_VALUES_EQUAL(env.ChunksFreedByDefragPerNode.size(), 0);

        env.CompactionsPerNode.clear();

        THashMap<ui32, ui32> newCompRequests;
        THashMap<ui32, ui32> compResults;
        auto newCompFilter = env.SetFilterFunction(TEvBlobStorage::EvCompactVDisk, [&](ui32 nodeId, std::unique_ptr<IEventHandle>&) {
            newCompRequests[nodeId]++;
            UNIT_ASSERT(newCompRequests[nodeId] <= 1);
            return true;
        });

        ui32 totalCompactions = 0;
        auto oldCompResultFilter = env.SetFilterFunction(TEvBlobStorage::EvCompactVDiskResult, [&](ui32 nodeId, std::unique_ptr<IEventHandle>&) {
            totalCompactions++;
            compResults[nodeId]++;
            return true;
        });

        UNIT_ASSERT_VALUES_EQUAL(compactions.size(), env.GroupInfo->GetTotalVDisksNum());
        for (auto& ev : compactions) {
            auto nodeId = ev->Recipient.NodeId();
            env.Env.Runtime->Send(ev.release(), nodeId);
        }

        for (ui32 i = 0; i < 60; ++i) {
            if (totalCompactions == env.GroupInfo->GetTotalVDisksNum()) {
                break;
            }
            env.Env.Sim(TDuration::Minutes(1));
            if (i == 59) {
                UNIT_ASSERT_C(false, "Not all compactions finished after 1 hour");
            }
        }

        auto metrics = env.PrintMetrics();
        UNIT_ASSERT_VALUES_EQUAL(metrics.HugeChunksCanBeFreed, 0);
        UNIT_ASSERT_LT(env.GetMetrics().HugeUsedChunks, totalHugeChunks);

    }

    Y_UNIT_TEST(RunsTargetedCompactionForFullChunksWithObsoleteReferences) {
        TTestEnvFullChunkObsoleteRefs env;
        const ui32 targetChunks = 12;
        const ui32 helperChunks = 2;

        THashMap<ui32, ui32> targetedCompactions;
        ui32 fullCompactions = 0;
        ui32 emptyLockResults = 0;
        ui32 lockedChunks = 0;
        ui32 lockRequests = 0;
        ui32 lockRequestsForTargetChunks = 0;
        TVector<ui32> requestedChunks;
        ui32 noProgressQuantums = 0;

        TVector<ui32> chunkOrder;
        THashSet<ui32> knownChunks;
        std::map<ui32, TVector<TLogoBlobID>> chunkToBlobs;
        ui32 slotsPerChunk = 0;
        for (ui32 index = 0; index < 1000; ++index) {
            env.PutBlob(index);
            chunkToBlobs = env.CaptureHugeBlobsByChunk();
            for (const auto& [chunkId, _] : chunkToBlobs) {
                if (knownChunks.insert(chunkId).second) {
                    chunkOrder.push_back(chunkId);
                }
            }

            if (chunkOrder.size() < targetChunks + helperChunks + 1) {
                continue;
            }

            slotsPerChunk = 0;
            for (const auto& [_, blobs] : chunkToBlobs) {
                slotsPerChunk = Max<ui32>(slotsPerChunk, blobs.size());
            }

            ui32 fullChunks = 0;
            for (ui32 chunkId : chunkOrder) {
                fullChunks += chunkToBlobs[chunkId].size() == slotsPerChunk;
            }
            if (fullChunks >= targetChunks + helperChunks) {
                break;
            }
        }

        UNIT_ASSERT_C(slotsPerChunk > 3, "slotsPerChunk# " << slotsPerChunk);

        TVector<ui32> targetChunkIds;
        TVector<ui32> helperChunkIds;
        for (ui32 chunkId : chunkOrder) {
            if (chunkToBlobs[chunkId].size() != slotsPerChunk) {
                continue;
            }
            if (targetChunkIds.size() < targetChunks) {
                targetChunkIds.push_back(chunkId);
            } else if (helperChunkIds.size() < helperChunks) {
                helperChunkIds.push_back(chunkId);
            }
        }

        UNIT_ASSERT_VALUES_EQUAL_C(targetChunkIds.size(), targetChunks,
            "chunkOrder# " << FormatList(chunkOrder) << " chunkToBlobs# " << chunkToBlobs.size());
        UNIT_ASSERT_VALUES_EQUAL_C(helperChunkIds.size(), helperChunks,
            "chunkOrder# " << FormatList(chunkOrder) << " chunkToBlobs# " << chunkToBlobs.size());

        const ui32 helperUsefulSlots = Max<ui32>(2, slotsPerChunk / 3);
        UNIT_ASSERT_LT(helperUsefulSlots, slotsPerChunk);

        TVector<TLogoBlobID> keepAfterHelperCleanup;
        for (ui32 chunkId : targetChunkIds) {
            keepAfterHelperCleanup.insert(keepAfterHelperCleanup.end(),
                chunkToBlobs[chunkId].begin(), chunkToBlobs[chunkId].end());
        }
        for (ui32 chunkId : helperChunkIds) {
            const auto& blobs = chunkToBlobs[chunkId];
            keepAfterHelperCleanup.insert(keepAfterHelperCleanup.end(),
                blobs.begin(), blobs.begin() + helperUsefulSlots);
        }

        env.CollectWithKeep(std::move(keepAfterHelperCleanup));
        env.RunFullCompaction();

        chunkToBlobs = env.CaptureHugeBlobsByChunk();
        for (ui32 chunkId : targetChunkIds) {
            UNIT_ASSERT_VALUES_EQUAL_C(chunkToBlobs[chunkId].size(), slotsPerChunk,
                "chunkId# " << chunkId << " slotsPerChunk# " << slotsPerChunk);
        }
        for (ui32 chunkId : helperChunkIds) {
            UNIT_ASSERT_VALUES_EQUAL_C(chunkToBlobs[chunkId].size(), helperUsefulSlots,
                "chunkId# " << chunkId << " helperUsefulSlots# " << helperUsefulSlots);
        }

        THashSet<ui32> targetChunkSet(targetChunkIds.begin(), targetChunkIds.end());
        env.SetFilterFunction(TEvBlobStorage::EvCompactVDisk, [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            auto *msg = ev->Get<TEvCompactVDisk>();
            if (msg->Mode == TEvCompactVDisk::EMode::FRESH_ONLY || msg->TablesToCompact) {
                ++targetedCompactions[ev->Recipient.NodeId()];
            } else {
                ++fullCompactions;
            }
            return true;
        });
        env.SetFilterFunction(NKikimr::TEvHugeLockChunks::EventType, [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            const auto *msg = ev->Get<NKikimr::TEvHugeLockChunks>();
            ++lockRequests;
            for (const auto& chunk : msg->Chunks) {
                requestedChunks.push_back(chunk.ChunkId);
                lockRequestsForTargetChunks += targetChunkSet.contains(chunk.ChunkId);
            }
            return true;
        });
        env.SetFilterFunction(NKikimr::TEvHugeLockChunksResult::EventType, [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            const auto *res = ev->Get<NKikimr::TEvHugeLockChunksResult>();
            if (res->LockedChunks.empty()) {
                ++emptyLockResults;
            } else {
                lockedChunks += res->LockedChunks.size();
            }
            return true;
        });
        env.SetFilterFunction(NKikimr::TEvDefragQuantumResult::EventType, [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            const auto *res = ev->Get<NKikimr::TEvDefragQuantumResult>();
            if (res->Stat.FoundChunksToDefrag && !res->Stat.RewrittenRecs && !res->Stat.RewrittenBytes) {
                ++noProgressQuantums;
            }
            return true;
        });

        TVector<TLogoBlobID> deleteFromTargetChunks;
        for (ui32 chunkId : targetChunkIds) {
            const auto& blobs = chunkToBlobs[chunkId];
            deleteFromTargetChunks.insert(deleteFromTargetChunks.end(), blobs.begin() + 1, blobs.end());
        }

        env.CollectDoNotKeep(std::move(deleteFromTargetChunks));

        const TActorId sender = env.Env.Runtime->AllocateEdgeActor(env.VDiskActorId.NodeId(), __FILE__, __LINE__);
        env.Env.Runtime->Send(IEventHandle::Create(env.VDiskActorId, sender,
            new TEvBlobStorage::TEvVDefrag(env.GroupInfo->GetVDiskId(0), false)), env.VDiskActorId.NodeId());
        auto res = env.Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVDefragResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Record.GetStatus(), NKikimrProto::OK);

        UNIT_ASSERT_C(lockRequestsForTargetChunks > 0,
            "No target full chunk was requested for locking; lockRequests# " << lockRequests
            << " requestedChunks# " << FormatList(requestedChunks)
            << " targetChunks# " << FormatList(targetChunkIds)
            << " helperChunks# " << FormatList(helperChunkIds)
            << " slotsPerChunk# " << slotsPerChunk
            << " helperUsefulSlots# " << helperUsefulSlots
            << " fullCompactions# " << fullCompactions
            << " targetedCompactions# " << targetedCompactions.size()
            << " noProgressQuantums# " << noProgressQuantums);
        UNIT_ASSERT_C(emptyLockResults > 0,
            "No empty lock result was observed; lockedChunks# " << lockedChunks
            << " lockRequests# " << lockRequests
            << " targetLockRequests# " << lockRequestsForTargetChunks
            << " fullCompactions# " << fullCompactions
            << " targetedCompactions# " << targetedCompactions.size()
            << " noProgressQuantums# " << noProgressQuantums);
        UNIT_ASSERT_C(!targetedCompactions.empty(),
            "No targeted compaction was requested; emptyLockResults# " << emptyLockResults
            << " lockedChunks# " << lockedChunks
            << " fullCompactions# " << fullCompactions
            << " noProgressQuantums# " << noProgressQuantums);
    }

    Y_UNIT_TEST(ZeroThresholdDefragWithCompaction) {
        TTestEnvCompDefragIndependent env(0.0); // Zero threshold - compaction should run immediately
        ui32 N = 50000;
        ui32 batchSize = 1000;

        env.WriteData(N, batchSize);
        env.RunFullCompaction();
        ui32 totalHugeChunks = env.GetMetrics().HugeUsedChunks;

        // Clear counters before deletion
        env.CompactionsPerNode.clear();
        env.DefragQuantumsPerNode.clear();
        env.ChunksFreedByDefragPerNode.clear();

        DeleteHugeBlobsOfTablet(env, N, 1);
        env.Env.Sim(TDuration::Minutes(30)); // defrag scheduler runs every 5-5.5 minutes

        // Check that defragmentation is working
        auto metrics = env.PrintMetrics();
        UNIT_ASSERT_LT(env.GetMetrics().HugeUsedChunks, totalHugeChunks);
        UNIT_ASSERT_VALUES_EQUAL(metrics.HugeChunksCanBeFreed, 0);

        // Verify that number of compactions equals number of defragmentation quantums
        ui32 totalCompactions = 0;
        ui32 totalDefragQuanta = 0;

        for (const auto& [nodeId, compactions] : env.CompactionsPerNode) {
            ui32 defragQuantums = env.DefragQuantumsPerNode[nodeId];
            Cerr << "Node " << nodeId << " had " << compactions << " compactions and " << defragQuantums << " defrag quantums" << Endl;

            totalCompactions += compactions;
            totalDefragQuanta += defragQuantums;

            // Each defrag quantum should trigger exactly one compaction with zero threshold
            UNIT_ASSERT_VALUES_EQUAL(compactions, defragQuantums);
        }

        UNIT_ASSERT_GT(totalCompactions, 0);
        UNIT_ASSERT_GT(totalDefragQuanta, 0);
        UNIT_ASSERT_VALUES_EQUAL(totalCompactions, totalDefragQuanta);

        Cerr << "Total compactions: " << totalCompactions << ", Total defrag quantums: " << totalDefragQuanta << Endl;
    }

    Y_UNIT_TEST(DynamicThresholdChange) {
        TTestEnvCompDefragIndependent env(0.0); // Start with zero threshold
        ui32 N = 75000; // Increased from 50000 to create more data
        ui32 batchSize = 1000;

        env.WriteData(N, batchSize);
        env.RunFullCompaction();
        ui32 totalHugeChunks = env.GetMetrics().HugeUsedChunks;

        // Clear counters before deletion
        env.CompactionsPerNode.clear();
        env.DefragQuantumsPerNode.clear();
        env.ChunksFreedByDefragPerNode.clear();

        // Track quantums per node and threshold change status
        std::unordered_map<ui32, ui32> quantumsBeforeThresholdChange;
        std::unordered_set<ui32> nodesWithThresholdChanged;
        ui32 targetQuantums = 2;

        // Add filter to track defrag quantums and change threshold dynamically
        env.SetFilterFunction(NKikimr::TEvDefragQuantumResult::EventType, [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            auto res = ev->Get<NKikimr::TEvDefragQuantumResult>();
            env.ChunksFreedByDefragPerNode[nodeId] += res->Stat.FreedChunks.size();
            env.DefragQuantumsPerNode[nodeId]++;

            // Check if this node has reached target quantums and threshold hasn't been changed yet
            if (env.DefragQuantumsPerNode[nodeId] == targetQuantums && !nodesWithThresholdChanged.count(nodeId)) {
                Cerr << "Node " << nodeId << " reached " << targetQuantums << " quantums, changing threshold to 0.01" << Endl;

                // Change threshold for this specific node
                env.Env.SetIcbControl(nodeId, "VDiskControls.GarbageThresholdToRunFullCompactionPerMille", 10); // 0.01 * 1000 = 10
                nodesWithThresholdChanged.insert(nodeId);

                // Record quantums before threshold change for this node
                quantumsBeforeThresholdChange[nodeId] = env.DefragQuantumsPerNode[nodeId];
            }

            return true;
        });

        DeleteHugeBlobsOfTablet(env, N, 1);
        env.Env.Sim(TDuration::Minutes(30)); // Wait for defrag to complete

        // Verify results
        ui32 totalCompactions = 0;
        ui32 totalQuantums = 0;

        for (ui32 nodeId = 1; nodeId <= env.Env.Settings.NodeCount; ++nodeId) {
            ui32 compactions = env.CompactionsPerNode[nodeId];
            ui32 quantums = env.DefragQuantumsPerNode[nodeId];
            ui32 quantumsBeforeChange = quantumsBeforeThresholdChange[nodeId];
            ui32 quantumsAfterChange = quantums - quantumsBeforeChange;

            Cerr << "Node " << nodeId << " had " << compactions << " compactions and " << quantums << " defrag quantums" << Endl;
            Cerr << "  - Before threshold change: " << quantumsBeforeChange << " quantums" << Endl;
            Cerr << "  - After threshold change: " << quantumsAfterChange << " quantums" << Endl;

            totalCompactions += compactions;
            totalQuantums += quantums;

            // Verify that with zero threshold, we have 1:1 ratio for the first 2 quantums
            UNIT_ASSERT_GE(quantumsBeforeChange, targetQuantums);

            // For quantums after threshold change, should have fewer compactions than quantums
            if (quantumsAfterChange > 0) {
                // With 0.01 threshold, we should have fewer compactions than total quantums
                // but more than just the quantums before threshold change
                UNIT_ASSERT_GT(compactions, quantumsBeforeChange); // Should have more compactions than just the first 2
                UNIT_ASSERT_LT(compactions, quantums); // Should have fewer compactions than total quantums
            }
        }

        UNIT_ASSERT_GT(totalCompactions, 0);
        UNIT_ASSERT_GT(totalQuantums, 0);

        Cerr << "Total compactions: " << totalCompactions << ", Total defrag quantums: " << totalQuantums << Endl;

        // Verify defragmentation completed successfully
        auto metrics = env.PrintMetrics();
        UNIT_ASSERT_LT(env.GetMetrics().HugeUsedChunks, totalHugeChunks);
        UNIT_ASSERT_VALUES_EQUAL(metrics.HugeChunksCanBeFreed, 0);
    }

    Y_UNIT_TEST(ChunksSoftLocking) {
        TTestEnvCompDefragIndependent env(0.01);
        ui32 N = 50000;
        ui32 batchSize = 1000;

        env.SetIcbControl("VDiskControls.MaxChunksToDefragInflight", 10);

        env.WriteData(N, batchSize);
        env.RunFullCompaction();

        env.PrintMetrics();

        // freeze defragmentation with locked chunks
        TVector<IEventHandle*> lockChunksResponses;
        auto oldFilter = env.SetFilterFunction(NKikimr::TEvHugeLockChunksResult::EventType, [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            auto msg = ev->Get<NKikimr::TEvHugeLockChunksResult>();
            UNIT_ASSERT_GT(msg->LockedChunks.size(), 5);
            lockChunksResponses.push_back(ev.release());
            return false;
        });

        DeleteHugeBlobsOfTablet(env, N, 1);
        env.RunFullCompaction();
        env.Env.Sim(TDuration::Minutes(10));
        UNIT_ASSERT_VALUES_EQUAL(lockChunksResponses.size(), env.Env.Settings.NodeCount);

        ui64 hugeUsedChunksBeforeWrites = env.PrintMetrics().HugeUsedChunks;

        // write more data
        env.Sender = env.Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        ui32 M = N / 2; // half of the data were deleted, so we write half of the data again and expect no new chunks to be created
        for (ui32 i = 0; i < M / batchSize; ++i) {
            for (ui32 j = 0; j < batchSize; ++j) {
                auto ev = env.GetData(i * batchSize + j);
                auto nextGenId = TLogoBlobID::Make(ev->Id.TabletID(), ev->Id.Generation() + 1, ev->Id.Step(), ev->Id.Channel(), ev->Id.BlobSize(), ev->Id.Cookie(), ev->Id.CrcMode());
                env.SendToDsProxy(NActors::NewEvent<TEvBlobStorage::TEvPut>(nextGenId, TRope(ev->Buffer).ConvertToString(), TInstant::Max()));
            }
            for (ui32 j = 0; j < batchSize; ++j) {
                auto res = env.Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(env.Sender, false);
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            }
        }
        env.Env.Sim(TDuration::Minutes(10));

        // check that no new chunks were created
        UNIT_ASSERT_VALUES_EQUAL(env.PrintMetrics().HugeUsedChunks, hugeUsedChunksBeforeWrites);


        // unfreeze defragmentation with locked chunks
        env.SetFilterFunction(NKikimr::TEvHugeLockChunksResult::EventType, [&](ui32, std::unique_ptr<IEventHandle>&) {
            return true;
        });
        for (auto& ev : lockChunksResponses) {
            env.Env.Runtime->WrapInActorContext(ev->Sender, [&] {
                TlsActivationContext->Send(ev);
            });
        }
        env.Env.Sim(TDuration::Minutes(10));
    }

    Y_UNIT_TEST(DefragThrottling) {
        ui64 totalBytesToDefrag = 0;
        { // without throttling
            TTestEnvCompDefragIndependent env(0.01);
            ui32 N = 50000;
            ui32 batchSize = 1000;

            env.WriteData(N, batchSize);
            env.RunFullCompaction();

            DeleteHugeBlobsOfTablet(env, N, 1);

            env.Env.Sim(TDuration::Minutes(30));

            totalBytesToDefrag = env.PrintMetrics().DefragBytesRewritten;
            Cerr << "Total bytes to defrag: " << totalBytesToDefrag << Endl;
        }

        UNIT_ASSERT_GT(totalBytesToDefrag, 512_MB);

        { // with throttling
            TTestEnvCompDefragIndependent env(0.01);
            ui32 N = 50000;
            ui32 batchSize = 1000;

            env.WriteData(N, batchSize);
            env.RunFullCompaction();

            env.PrintMetrics();

            DeleteHugeBlobsOfTablet(env, N, 1);

            env.SetIcbControl("VDiskControls.DefragThrottlerBytesRate", 1_MB);
            TDuration maxThrottlingDuration = TDuration::Minutes(6) + totalBytesToDefrag / 1_MB / 8 * TDuration::Seconds(1) * 2; // 2 is a factor of safety
            Cerr << "Max throttling duration: " << maxThrottlingDuration.ToString() << Endl;

            ui64 defragBytesRewrittenBefore = env.PrintMetrics().DefragBytesRewritten;
            for (ui32 i = 0; i < maxThrottlingDuration.Seconds(); ++i) {
                env.Env.Sim(TDuration::Seconds(1));
                ui64 cur = env.GetMetrics().DefragBytesRewritten;
                ui64 defragBytesRewritten = cur - defragBytesRewrittenBefore;
                UNIT_ASSERT_LE(defragBytesRewritten, 1_MB * 8);
                defragBytesRewrittenBefore = cur;
            }

            env.PrintMetrics();
            UNIT_ASSERT_VALUE_IN(totalBytesToDefrag - totalBytesToDefrag / 100, defragBytesRewrittenBefore, totalBytesToDefrag + totalBytesToDefrag / 100);
        }
    }

    Y_UNIT_TEST(CompBrokerMaxCompactionsPerPDisk) {
        TTestEnvCompBroker env(3, 8, 2);
        
        env.WriteDataToAllGroups(3000, 100_KB);
        env.StabilizeWithCompaction();

        std::unordered_map<ui32, std::unordered_set<TString>> activeCompactionsPerNode;
        std::unordered_map<ui32, std::unordered_set<TString>> maxCompactionsPerNode;
        std::unordered_map<TActorId, TString> vdiskActors;
        ui32 compactionsRequested = 0;

        env.Env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvCompactionTokenRequest: {
                    compactionsRequested++;
                    break;
                }
                case TEvBlobStorage::EvCompactionTokenResult: {
                    auto* msg = ev->Get<TEvCompactionTokenResult>();
                    TString vdiskKey = TStringBuilder() << msg->GroupId << ":" << msg->VDiskId.ToString();
                    activeCompactionsPerNode[nodeId].insert(vdiskKey);
                    vdiskActors[ev->Recipient] = vdiskKey;
                    if (activeCompactionsPerNode[nodeId].size() > maxCompactionsPerNode[nodeId].size()) {
                        maxCompactionsPerNode[nodeId] = activeCompactionsPerNode[nodeId];
                    }

                    UNIT_ASSERT(activeCompactionsPerNode[nodeId].size() <= env.MaxCompactionsLimit);
                    break;
                }
                case TEvBlobStorage::EvReleaseCompactionToken: {
                    auto* msg = ev->Get<TEvReleaseCompactionToken>();
                    TString vdiskKey = TStringBuilder() << msg->GroupId << ":" << msg->VDiskId.ToString();
                    activeCompactionsPerNode[nodeId].erase(vdiskKey);
                    break;
                }
                case TEvBlobStorage::EvHullCommitFinished: {
                    auto msg = ev->Get<THullCommitFinished>();
                    if (msg->Type == THullCommitFinished::CommitLevel) {
                        UNIT_ASSERT(vdiskActors.find(ev->Recipient) != vdiskActors.end());
                        UNIT_ASSERT(activeCompactionsPerNode[nodeId].find(vdiskActors[ev->Recipient]) != activeCompactionsPerNode[nodeId].end());
                    }
                    break;
                }
            }
            return true;
        };
        
        // Start all compactions asynchronously
        std::unordered_map<TActorId, std::unique_ptr<IEventHandle>> waitingCompactions;
        ui32 totalVDisks = env.GetTotalVDisks();
        for (const auto& groupInfo : env.GroupInfos) {
            for (ui32 i = 0; i < groupInfo->GetTotalVDisksNum(); ++i) {
                const TActorId& vdiskId = groupInfo->GetActorId(i);
                auto waitingCompactionActorId = env.Env.Runtime->AllocateEdgeActor(vdiskId.NodeId());
                env.Env.Runtime->Send(IEventHandle::Create(vdiskId, waitingCompactionActorId,
                    TEvCompactVDisk::Create(EHullDbType::LogoBlobs, TEvCompactVDisk::EMode::FULL)), vdiskId.NodeId());
                TTestActorSystem::TEdgeActor *waitingCompactionActor = 
                    dynamic_cast<TTestActorSystem::TEdgeActor*>(env.Env.Runtime->GetActor(waitingCompactionActorId));
                waitingCompactionActor->WaitForEvent(&waitingCompactions[waitingCompactionActorId]);
            }
        }

        // Wait for all compactions finished
        ui32 compactionsFinishedCount = 0;
        while (compactionsFinishedCount < totalVDisks) {
            for (auto it = waitingCompactions.begin(); it != waitingCompactions.end(); ) {
                if (it->second && it->second->GetTypeRewrite() == TEvBlobStorage::EvCompactVDiskResult) {
                    env.Env.Runtime->DestroyActor(it->first);
                    it = waitingCompactions.erase(it);
                    compactionsFinishedCount++;
                } else {
                    ++it;
                }
            }
            env.Env.Sim(TDuration::Seconds(1));
        }

        // Check that there were maxCompactionsLimit active compactions at some point on each node
        for (const auto& [nodeId, compactions] : maxCompactionsPerNode) {
            UNIT_ASSERT(compactions.size() == env.MaxCompactionsLimit);
        }
    }

    Y_UNIT_TEST(CompBrokerPriorityScheduling) {
        TTestEnvCompBroker env(3, 8, 1);
        
        env.WriteDataToAllGroups(3000, 100_KB);
        env.StabilizeWithCompaction();

        // Set different priorities for each groups
        THashMap<ui32, TVector<ui32>> compactionGroupIdxOrderPerNode;
        TVector<double> groupRatio{2.0, 1.0, 3.0};
        ui32 compactionsRequested = 0;

        env.Env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvCompactionTokenRequest: {
                    auto* msg = ev->Get<TEvCompactionTokenRequest>();
                    compactionsRequested++;
                    ui32 groupIdx = env.GetGroupIdxByGroupId(msg->GroupId);
                    msg->Priority = {groupRatio[groupIdx], false};
                    break;
                }
                case TEvBlobStorage::EvCompactionTokenResult: {
                    auto* msg = ev->Get<TEvCompactionTokenResult>();
                    ui32 groupIdx = env.GetGroupIdxByGroupId(msg->GroupId);
                    // remember all compaction by groupIdx order per node
                    compactionGroupIdxOrderPerNode[nodeId].push_back(groupIdx);
                    break;
                }
            }
            return true;
        };

        // Start all compactions asynchronously
        std::unordered_map<TActorId, std::unique_ptr<IEventHandle>> waitingCompactions;
        ui32 totalVDisks = env.GetTotalVDisks();
        for (const auto& groupInfo : env.GroupInfos) {
            for (ui32 i = 0; i < groupInfo->GetTotalVDisksNum(); ++i) {
                const TActorId& vdiskId = groupInfo->GetActorId(i);
                auto waitingCompactionActorId = env.Env.Runtime->AllocateEdgeActor(vdiskId.NodeId());
                env.Env.Runtime->Send(IEventHandle::Create(vdiskId, waitingCompactionActorId,
                    TEvCompactVDisk::Create(EHullDbType::LogoBlobs, TEvCompactVDisk::EMode::FULL)), vdiskId.NodeId());
                TTestActorSystem::TEdgeActor *waitingCompactionActor = 
                    dynamic_cast<TTestActorSystem::TEdgeActor*>(env.Env.Runtime->GetActor(waitingCompactionActorId));
                waitingCompactionActor->WaitForEvent(&waitingCompactions[waitingCompactionActorId]);
            }
        }

        // Wait all vdisk requested compaction token
        ui32 compactionsFinishedCount = 0;
        while (compactionsFinishedCount < totalVDisks) {
            for (auto it = waitingCompactions.begin(); it != waitingCompactions.end(); ) {
                if (it->second && it->second->GetTypeRewrite() == TEvBlobStorage::EvCompactVDiskResult) {
                    env.Env.Runtime->DestroyActor(it->first);
                    it = waitingCompactions.erase(it);
                    compactionsFinishedCount++;
                } else {
                    ++it;
                }
            }
            env.Env.Sim(TDuration::Seconds(1));
        }

        // state: queue [], active []
        // request (level 0) {group 0, priority 2} ->
        // state: queue [], active [group 0]
        // request (level 0) {group 1, priority 1} ->
        // state: queue [{group 1, priority 1}], active [group 0]
        // request (level 0) {group 2, priority 3} ->
        // state: queue [{group 2, priority 3}, {group 1, priority 1}], active [group 0]
        // state: queue [{group 1, priority 1}], active [group 2]
        // request (level PartlySorted) {group 0, priority 2} ->
        // state: queue [{group 0, priority 2}, {group 1, priority 1}], active [group 2]
        // state: queue [{group 1, priority 1}], active [group 0]
        // request (level PartlySorted) {group 2, priority 3} ->
        // state: queue [{group 2, priority 3}, {group 1, priority 1}], active [group 0]
        // state: queue [{group 1, priority 1}], active [group 2]
        // state: queue [], active [group 1]
        // state: queue [], active []
        // request (level PartlySorted) {group 1, priority 1} ->
        // state: queue [], active [group 1]
        // state: queue [], active []
        TVector<ui32> expectedGroupIdxOrderPerNode{0, 2, 0, 2, 1, 1};
        THashMap<ui32, TVector<ui32>> expectedGroupIdxOrder;
        for (ui32 i = 1; i <= env.Env.Settings.NodeCount; ++i) {
            expectedGroupIdxOrder[i] = expectedGroupIdxOrderPerNode;
        }
        UNIT_ASSERT(compactionGroupIdxOrderPerNode == expectedGroupIdxOrder);
    }

    Y_UNIT_TEST(CompBrokerEmergencyPriorityAndPendingUpdate) {
        TTestEnvCompBroker env(1, 8, 1);
        constexpr ui32 pdiskId = Max<ui32>() - 1;
        const TGroupId groupId = env.GroupInfos[0]->GroupID;
        const TVDiskIdShort vdiskId(env.GroupInfos[0]->GetVDiskId(0));
        const TActorId brokerId = MakeBlobStorageCompBrokerID();

        auto request = [&](const TActorId& owner, TCompactionPriority priority) {
            env.Env.Runtime->Send(IEventHandle::Create(brokerId, owner,
                NActors::NewEvent<TEvCompactionTokenRequest>(pdiskId, groupId, vdiskId, priority)), owner.NodeId());
        };
        auto receive = [&](const TActorId& owner) {
            auto result = env.Env.WaitForEdgeActorEvent<TEvCompactionTokenResult>(
                owner, false, env.Env.Now() + TDuration::Seconds(30));
            UNIT_ASSERT_C(result, "expected a token for " << owner);
            return result->Get()->Token;
        };
        auto release = [&](const TActorId& owner, TCompactionTokenId token) {
            env.Env.Runtime->Send(IEventHandle::Create(brokerId, owner,
                NActors::NewEvent<TEvReleaseCompactionToken>(pdiskId, groupId, vdiskId, token)), owner.NodeId());
        };

        // Occupy the only token while all competing requests enter the queue.
        const auto holder = env.Env.Runtime->AllocateEdgeActor(1);
        request(holder, {0.0, false});
        const auto heldToken = receive(holder);
        const auto normal = env.Env.Runtime->AllocateEdgeActor(1);
        const auto emergencyLow = env.Env.Runtime->AllocateEdgeActor(1);
        const auto emergencyHigh = env.Env.Runtime->AllocateEdgeActor(1);
        const auto updated = env.Env.Runtime->AllocateEdgeActor(1);
        request(normal, {1000000.0, false});
        request(emergencyLow, {0.1, true});
        request(emergencyHigh, {0.2, true});
        request(updated, {0.0, false});
        env.Env.Sim(TDuration::Seconds(1));

        // A waiting VDisk enters emergency mode and overtakes both emergency requests.
        request(updated, {0.3, true});
        env.Env.Sim(TDuration::Seconds(1));
        release(holder, heldToken);
        for (const auto& owner : {updated, emergencyHigh, emergencyLow, normal}) {
            release(owner, receive(owner));
        }
        env.Env.Sim(TDuration::Seconds(1));
    }

    Y_UNIT_TEST(CompBrokerSecondRequestCancelsFirst) {
        // Check release compaction token during stopping vdisk actor
        TTestEnvCompBroker env(2, 8, 1);
        
        env.WriteDataToAllGroups(3000, 100_KB);
        env.StabilizeWithCompaction();

        std::unordered_map<TString, ui32> tokenRequestsPerVDisk;
        std::unordered_map<TString, ui32> activeCompactionsPerVDisk;
        TVector<std::unique_ptr<IEventHandle>> blockedCommits; // for blocking finishing compaction
        TActorId compactionToBlock;

        const TActorId& group0VDisk0ActorId = env.GroupInfos[0]->GetActorId(0);
        TVDiskIdShort group0VDisk0Id = TVDiskIdShort(env.GroupInfos[0]->GetVDiskId(0));
        TGroupId group0Id = env.GroupInfos[0]->GroupID;
        TString group0VDisk0Key = TStringBuilder() << group0Id << ":" << group0VDisk0Id.ToString();
        
        const TActorId& group1VDisk0ActorId = env.GroupInfos[1]->GetActorId(0);
        TVDiskIdShort group1VDisk0Id = TVDiskIdShort(env.GroupInfos[1]->GetVDiskId(0));
        TGroupId group1Id = env.GroupInfos[1]->GroupID;
        TString group1VDisk0Key = TStringBuilder() << group1Id << ":" << group1VDisk0Id.ToString();

        env.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvCompactionTokenRequest: {
                    auto* msg = ev->Get<TEvCompactionTokenRequest>();
                    TString vdiskKey = TStringBuilder() << msg->GroupId << ":" << msg->VDiskId.ToString();
                    tokenRequestsPerVDisk[vdiskKey]++;
                    if (group0VDisk0Key == vdiskKey) {
                        compactionToBlock = ev->Sender;
                    }
                    break;
                }
                case TEvBlobStorage::EvCompactionTokenResult: {
                    auto* msg = ev->Get<TEvCompactionTokenResult>();
                    TString vdiskKey = TStringBuilder() << msg->GroupId << ":" << msg->VDiskId.ToString();
                    activeCompactionsPerVDisk[vdiskKey]++;
                    break;
                }
                case TEvBlobStorage::EvReleaseCompactionToken: {
                    auto* msg = ev->Get<TEvReleaseCompactionToken>();
                    TString vdiskKey = TStringBuilder() << msg->GroupId << ":" << msg->VDiskId.ToString();
                    activeCompactionsPerVDisk[vdiskKey]--;
                    break;
                }
                case TEvBlobStorage::EvHullCommitFinished: {
                    if (ev->Recipient == compactionToBlock) {
                        blockedCommits.push_back(std::move(ev));
                        return false;
                    }
                    break;
                }
                case TEvents::TSystem::Gone: {
                    return false;
                }
            }
            return true;
        };

        // Start compaction on group0 vdisk0
        auto edge0 = env.Env.Runtime->AllocateEdgeActor(group0VDisk0ActorId.NodeId());
        env.Env.Runtime->Send(IEventHandle::Create(group0VDisk0ActorId, edge0,
            TEvCompactVDisk::Create(EHullDbType::LogoBlobs, TEvCompactVDisk::EMode::FULL)), 
            group0VDisk0ActorId.NodeId());
        
        env.Env.Sim(TDuration::Seconds(10));
        
        // compaction was requested
        UNIT_ASSERT(tokenRequestsPerVDisk[group0VDisk0Key] == 1);
        // compaction was started
        UNIT_ASSERT(activeCompactionsPerVDisk[group0VDisk0Key] == 1);
        // commit was blocked
        UNIT_ASSERT(blockedCommits.size() == 1);
        
        // Stop group0 vdisk0 actor to release compaction token
        env.Env.Runtime->Send(IEventHandle::Create(TEvents::TSystem::PoisonPill, 0, group0VDisk0ActorId, {}, nullptr, 0),
            group0VDisk0ActorId.NodeId());
        env.Env.Runtime->DestroyActor(edge0);
        env.Env.Sim(TDuration::Seconds(15));

        // compaction token was released
        UNIT_ASSERT(activeCompactionsPerVDisk[group0VDisk0Key] == 0);
        
        // Start compaction on group1 vdisk0
        auto edge1 = env.Env.Runtime->AllocateEdgeActor(group1VDisk0ActorId.NodeId());
        env.Env.Runtime->Send(IEventHandle::Create(group1VDisk0ActorId, edge1,
            TEvCompactVDisk::Create(EHullDbType::LogoBlobs, TEvCompactVDisk::EMode::FULL)), 
            group1VDisk0ActorId.NodeId());
        
        // Wait compaction to complete
        TTestActorSystem::TEdgeActor *edge1Actor = 
            dynamic_cast<TTestActorSystem::TEdgeActor*>(env.Env.Runtime->GetActor(edge1));
        std::unique_ptr<IEventHandle> edge1Result;
        edge1Actor->WaitForEvent(&edge1Result);
        
        env.Env.Sim(TDuration::Seconds(30));
        
        UNIT_ASSERT(edge1Result && edge1Result->GetTypeRewrite() == TEvBlobStorage::EvCompactVDiskResult);
        UNIT_ASSERT(tokenRequestsPerVDisk[group1VDisk0Key] == 2); // level0 + PartlySorted compactions
    }

    Y_UNIT_TEST(CompBrokerUpdateTokenRequest) {
        TTestEnvCompBroker env(1, 8, 1);
        
        env.WriteDataToAllGroups(3000, 100_KB);
        env.StabilizeWithCompaction();

        ui32 tokenRequestCount = 0;
        TVector<std::unique_ptr<IEventHandle>> blockedTokenResults;

        const TActorId& group0VDisk0ActorId = env.GroupInfos[0]->GetActorId(0);
        TVDiskID group0VDisk0Id = env.GroupInfos[0]->GetVDiskId(0);
        TString group0VDisk0Str = group0VDisk0Id.ToString();
        // Block compaction result to check update requests
        bool needToBlock = true;

        env.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvCompactionTokenRequest: {
                    tokenRequestCount++;
                    break;
                }
                case TEvBlobStorage::EvCompactionTokenResult: {
                    if (!needToBlock) {
                        return true;
                    }
                    // Block the result to keep compaction waiting
                    blockedTokenResults.push_back(std::move(ev));
                    return false;
                }
            }
            return true;
        };

        auto edge0 = env.Env.Runtime->AllocateEdgeActor(group0VDisk0ActorId.NodeId());
        env.Env.Runtime->Send(IEventHandle::Create(group0VDisk0ActorId, edge0,
            TEvCompactVDisk::Create(EHullDbType::LogoBlobs, TEvCompactVDisk::EMode::FULL)), 
            group0VDisk0ActorId.NodeId());
        
        env.Env.Sim(TDuration::Seconds(60));
 
        UNIT_ASSERT(tokenRequestCount > 1);
        UNIT_ASSERT(blockedTokenResults.size() == 1);
        
        
        // Release the token result
        needToBlock = false;
        for (auto& ev : blockedTokenResults) {
            env.Env.Runtime->WrapInActorContext(edge0, [&] {
                TlsActivationContext->Send(ev.release());
            });
        }
        
        // Wait for compaction to complete
        TTestActorSystem::TEdgeActor *edge0Actor = 
            dynamic_cast<TTestActorSystem::TEdgeActor*>(env.Env.Runtime->GetActor(edge0));
        std::unique_ptr<IEventHandle> edge0Result;
        edge0Actor->WaitForEvent(&edge0Result);
        
        env.Env.Sim(TDuration::Seconds(30));
        
        // Verify compaction completed successfully
        UNIT_ASSERT(edge0Result && edge0Result->GetTypeRewrite() == TEvBlobStorage::EvCompactVDiskResult);
    }

    Y_UNIT_TEST(CompBrokerReleasesTokenWhenResultIsUndelivered) {
        TTestEnvCompBroker env(1, 8, 1);

        constexpr ui32 pdiskId = Max<ui32>() - 1;
        const TGroupId groupId = env.GroupInfos[0]->GroupID;
        const TVDiskIdShort vdiskId(env.GroupInfos[0]->GetVDiskId(0));
        const TActorId brokerId = MakeBlobStorageCompBrokerID();

        const TActorId deadOwner = env.Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        env.Env.Runtime->Send(IEventHandle::Create(brokerId, deadOwner,
            NActors::NewEvent<TEvCompactionTokenRequest>(pdiskId, groupId, vdiskId, TCompactionPriority{1.0, false})), deadOwner.NodeId());
        env.Env.Runtime->DestroyActor(deadOwner);
        env.Env.Sim(TDuration::Seconds(1));

        const TActorId nextOwner = env.Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        env.Env.Runtime->Send(IEventHandle::Create(brokerId, nextOwner,
            NActors::NewEvent<TEvCompactionTokenRequest>(pdiskId, groupId, vdiskId, TCompactionPriority{1.0, false})), nextOwner.NodeId());

        auto result = env.Env.WaitForEdgeActorEvent<TEvCompactionTokenResult>(
            nextOwner, false, env.Env.Now() + TDuration::Seconds(30));
        UNIT_ASSERT_C(result, "expected the next owner to receive the token after an undelivered result");

        env.Env.Runtime->Send(IEventHandle::Create(brokerId, nextOwner,
            NActors::NewEvent<TEvReleaseCompactionToken>(pdiskId, groupId, vdiskId, true)), nextOwner.NodeId());
    }

    Y_UNIT_TEST(CompactionContinuesWhenCompBrokerIsUnavailable) {
        TTestEnvCompBroker env(1, 8, 1);

        env.WriteDataToAllGroups(3000, 100_KB);

        const TActorId vdiskActorId = env.GroupInfos[0]->GetActorId(0);
        const TGroupId groupId = env.GroupInfos[0]->GroupID;
        const TVDiskIdShort vdiskId(env.GroupInfos[0]->GetVDiskId(0));
        TActorId compactionActorId;
        ui32 tokenResults = 0;
        env.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvCompactionTokenResult) {
                const auto* msg = ev->Get<TEvCompactionTokenResult>();
                if (msg->GroupId == groupId && msg->VDiskId == vdiskId) {
                    if (!compactionActorId) {
                        compactionActorId = ev->Recipient;
                    }
                    UNIT_ASSERT_VALUES_EQUAL(compactionActorId, ev->Recipient);
                    ++tokenResults;
                }
            }
            return true;
        };

        env.StabilizeWithCompaction();
        UNIT_ASSERT_C(tokenResults > 0, "expected the VDisk to receive a token while the broker is available");
        const ui32 tokenResultsBeforeBrokerShutdown = tokenResults;

        const TActorId edge = env.Env.Runtime->AllocateEdgeActor(vdiskActorId.NodeId(), __FILE__, __LINE__);
        // Unregister the compaction broker service on the target VDisk node.
        env.Env.Runtime->WrapInActorContext(edge, [] {
            TActivationContext::ActorSystem()->RegisterLocalService(MakeBlobStorageCompBrokerID(), TActorId());
        });

        env.Env.Runtime->Send(IEventHandle::Create(vdiskActorId, edge,
            TEvCompactVDisk::Create(EHullDbType::LogoBlobs, TEvCompactVDisk::EMode::FULL)),
            vdiskActorId.NodeId());

        auto result = env.Env.WaitForEdgeActorEvent<TEvCompactVDiskResult>(
            edge, false, env.Env.Now() + TDuration::Minutes(1));
        UNIT_ASSERT_C(result, "expected compaction to continue when the compaction broker is unavailable");
        UNIT_ASSERT_VALUES_EQUAL(tokenResults, tokenResultsBeforeBrokerShutdown);
    }

    // EnableVDiskPlannedCompaction: while a PDisk is short of space, its VDisks run level compactions one at a
    // time, each leased by the PDisk, and a leased compaction writes into the chunks it planned and reserved.
    Y_UNIT_TEST(PlannedCompactionOneAtATimePerPDisk) {
        TFeatureFlags ff;
        ff.SetEnableVDiskPlannedCompaction(true);
        TEnvironmentSetup env({
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .FeatureFlags = ff,
        });
        // which PDisk every bidder talks to, and which bidder holds the lease of each PDisk
        std::unordered_map<TActorId, TActorId> bidderPDisk;
        std::unordered_map<TActorId, std::unordered_set<TActorId>> pdiskBidders;
        std::unordered_map<TActorId, TActorId> pdiskLease;
        ui32 leases = 0;
        ui32 releases = 0;
        ui32 pressureOn = 0;
        env.Runtime->FilterFunction = [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvCompactionBidder: {
                    const auto *msg = ev->Get<NPDisk::TEvCompactionBidder>();
                    using EKind = NPDisk::TEvCompactionBidder::EKind;
                    if (msg->Kind == EKind::Register) {
                        bidderPDisk[ev->Sender] = ev->Recipient;
                        pdiskBidders[ev->Recipient].insert(ev->Sender);
                    } else if (msg->Kind == EKind::Release) {
                        const TActorId pdisk = bidderPDisk.at(ev->Sender);
                        if (auto it = pdiskLease.find(pdisk); it != pdiskLease.end() && it->second == ev->Sender) {
                            pdiskLease.erase(it);
                            ++releases;
                        }
                    }
                    break;
                }
                case TEvBlobStorage::EvCompactionArbiter: {
                    const auto *msg = ev->Get<NPDisk::TEvCompactionArbiter>();
                    using EKind = NPDisk::TEvCompactionArbiter::EKind;
                    if (msg->Kind == EKind::Lease) {
                        const TActorId pdisk = bidderPDisk.at(ev->Recipient);
                        UNIT_ASSERT_C(!pdiskLease.contains(pdisk), "two leases on one PDisk");
                        pdiskLease[pdisk] = ev->Recipient;
                        ++leases;
                    } else if (msg->Kind == EKind::Pressure && msg->Pressure) {
                        ++pressureOn;
                    }
                    break;
                }
            }
            return true;
        };

        // more VDisks than PDisks, so that some PDisks are shared
        const ui32 numGroups = 6;
        env.CreateBoxAndPool(1, numGroups);
        env.Sim(TDuration::Seconds(5));

        // Pressure below only has to engage the arbiter; the VDisks keep compacting as they would otherwise.
        env.SetIcbControl(0, "VDiskControls.HullCompEmergencyEnableAtColor", NKikimrBlobStorage::TPDiskSpaceColor::RED);

        const TString data = FastGenDataForLZ4(64_KB, 0);
        const TActorId writer = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        const auto groups = env.GetGroups();
        for (ui32 groupIdx = 0; groupIdx < groups.size(); ++groupIdx) {
            // not inside WrapInActorContext: it runs the simulation to ask the controller
            const TGroupId groupId = env.GetGroupInfo(groups[groupIdx])->GroupID;
            for (ui32 round = 0; round < 3; ++round) { // several batches, so that there are several SSTs to merge
                for (ui32 i = 0; i < 300; ++i) {
                    const TLogoBlobID id(1 + groupIdx, 1 + round, i, 0, data.size(), 0);
                    env.Runtime->WrapInActorContext(writer, [&] {
                        SendToBSProxy(writer, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
                    });
                    auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(writer, false);
                    UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
                }
            }
        }

        size_t maxBidders = 0;
        for (const auto& [pdisk, bidders] : pdiskBidders) {
            maxBidders = Max(maxBidders, bidders.size());
        }
        UNIT_ASSERT_C(maxBidders >= 6, "no PDisk is shared by two VDisks, maxBidders# " << maxBidders);

        for (const auto& [key, state] : env.PDiskMockStates) {
            state->SetStatusFlags(NKikimrBlobStorage::TPDiskSpaceColor::YELLOW);
        }

        std::unordered_map<TActorId, std::unique_ptr<IEventHandle>> waiting;
        for (const ui32 groupId : groups) {
            const auto info = env.GetGroupInfo(groupId);
            for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
                const TActorId vdiskActorId = info->GetActorId(i);
                const TActorId edge = env.Runtime->AllocateEdgeActor(vdiskActorId.NodeId(), __FILE__, __LINE__);
                env.Runtime->Send(IEventHandle::Create(vdiskActorId, edge,
                    TEvCompactVDisk::Create(EHullDbType::LogoBlobs, TEvCompactVDisk::EMode::FULL)), vdiskActorId.NodeId());
                auto *edgeActor = dynamic_cast<TTestActorSystem::TEdgeActor*>(env.Runtime->GetActor(edge));
                edgeActor->WaitForEvent(&waiting[edge]);
            }
        }
        for (TInstant deadline = env.Now() + TDuration::Minutes(20); !waiting.empty(); ) {
            UNIT_ASSERT_C(env.Now() < deadline, "full compactions did not finish, left# " << waiting.size()
                << " leases# " << leases << " releases# " << releases);
            for (auto it = waiting.begin(); it != waiting.end(); ) {
                if (it->second && it->second->GetTypeRewrite() == TEvBlobStorage::EvCompactVDiskResult) {
                    env.Runtime->DestroyActor(it->first);
                    it = waiting.erase(it);
                } else {
                    ++it;
                }
            }
            env.Sim(TDuration::Seconds(1));
        }

        Cerr << "pressureOn# " << pressureOn << " leases# " << leases << " releases# " << releases << Endl;
        UNIT_ASSERT(pressureOn);
        UNIT_ASSERT_C(leases, "no compaction was leased");
        UNIT_ASSERT_VALUES_EQUAL(leases, releases + pdiskLease.size());
    }

    Y_UNIT_TEST(EnablingCoroSelector) {
        for (bool useCoro : {false, true}) {
            TFeatureFlags ff;
            ff.SetEnableCoroutineCompactionSelector(useCoro);
            TEnvironmentSetup env({
                .NodeCount = 1,
                .Erasure = TBlobStorageGroupType::ErasureNone,
                .FeatureFlags = ff,
            });

            auto& runtime = env.Runtime;
            ui32 selectorsSeen = 0;

            runtime->FilterFunction = [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev) {
                switch (ev->GetTypeRewrite()) {
                    case TEvents::TSystem::Bootstrap: {
                        IActor* actor = runtime->GetActor(ev->GetRecipientRewrite());
                        if (actor &&
                            actor->GetActivityType() == NKikimrServices::TActivity::BS_HULLCOMP_SELECTOR) {
                            UNIT_ASSERT_VALUES_EQUAL(
                                dynamic_cast<NActors::TActorCoro*>(actor) != nullptr,
                                useCoro);
                            ++selectorsSeen;
                        }
                        break;
                    }
                }
                return true;
            };

            env.CreateBoxAndPool(1, 1);
            env.Sim(TDuration::Minutes(1));

            const auto groups = env.GetGroups();
            UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
            const auto info = env.GetGroupInfo(groups.front());

            const TString data(100, 'x');
            const TLogoBlobID blobId(1, 1, 1, 0, data.size(), 0);
            env.PutBlob(groups.front(), blobId, data);
            env.CompactVDisk(info->GetActorId(0));

            UNIT_ASSERT_GT(selectorsSeen, 0);
        }
    }

}
