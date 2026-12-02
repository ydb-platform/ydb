#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/ut_helpers.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_config.h>
#include <ydb/core/blobstorage/vdisk/syncer/syncer_job_actor.h>
#include <ydb/core/blobstorage/vdisk/syncer/syncer_job_task.h>
<<<<<<< HEAD
=======
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclog_private_events.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogformat.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgreader.h>

#include <util/random/random.h>

#include <algorithm>
#include <optional>
#include <random>
#include <unordered_set>
>>>>>>> 81a70da5ed7 (Fix FullSync blocked by group GenerationChange (#61506))

using namespace NKikimr;

#define Ctest Cnull

Y_UNIT_TEST_SUITE(PhantomBlobs) {

    enum class EOnline {
        Alive = 0,
        Dead,
        Restart,
    };

    struct TNodeState {
        EOnline Online;
        bool PhantomFlagStorageEnabled;
        ui64 MemoryLimit = 10_MB;
        bool PersistentPhantomFlagStorageEnabled = false;
    };

    struct TTestCtx : public TTestCtxBase {
        TTestCtx(TEnvironmentSetup::TSettings settings, ui32 initialBlobs, ui32 unsyncedBlobs,
                std::vector<TNodeState> nodeStates, bool expectPhantoms)
            : TTestCtxBase(std::move(settings))
            , InitialBlobCount(initialBlobs)
            , UnsyncedBlobCount(unsyncedBlobs)
            , NodeStates(nodeStates)
            , ExpectPhantoms(expectPhantoms)
        {
            Y_VERIFY(NodeStates.size() == NodeCount);
            SetIcbControls();
        }

        void SetIcbControls() {
            for (ui32 nodeId = 1; nodeId <= NodeCount; ++nodeId) {
                Env->SetIcbControl(nodeId, "VDiskControls.EnablePhantomFlagStorage",
                        NodeStates[nodeId - 1].PhantomFlagStorageEnabled);
                Env->SetIcbControl(nodeId, "VDiskControls.PhantomFlagStorageLimitPerVDiskBytes",
                        NodeStates[nodeId - 1].MemoryLimit);
                Env->SetIcbControl(nodeId, "VDiskControls.EnablePersistentPhantomFlagStorage",
                        NodeStates[nodeId - 1].PersistentPhantomFlagStorageEnabled);
            }
        }

        std::vector<TLogoBlobID> WriteInitialData() {
            Ctest << "Write blobs" << Endl;
            std::vector<TLogoBlobID> blobs = WriteCompressedData(TDataProfile{
                .GroupId = GroupId,
                .TotalBlobs = InitialBlobCount,
                .BlobSize = BlobSize,
                .TabletId = TabletId,
                .Channel = Channel,
                .Generation = Generation,
                .Step = Step,
            });

            return blobs;
        }

        void CollectBlobs(TVector<TLogoBlobID>* keepFlags, TVector<TLogoBlobID>* doNotKeepFlags) {
            Env->Runtime->WrapInActorContext(Edge, [&] {
                TString data;
                SendToBSProxy(Edge, GroupId, new TEvBlobStorage::TEvCollectGarbage(
                        TabletId, Generation, ++GenerationCtr, Channel, true, Generation, Step,
                        keepFlags, doNotKeepFlags, TInstant::Max(), true, TWriteSource::Unknown, false));
            });
            Env->WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(
                    Edge, false, TInstant::Max());
        }

        void ToggleNodes(bool stop, bool start, bool restart) {
            for (ui32 nodeId = 1; nodeId <= NodeCount; ++nodeId) {
                switch (NodeStates[nodeId - 1].Online) {
                case EOnline::Alive:
                    break;
                case EOnline::Dead:
                    if (stop) {
                        Ctest << "Stop node# " << nodeId << Endl;
                        Env->StopNode(nodeId);
                    } else if (start) {
                        Ctest << "Start node# " << nodeId << Endl;
                        Env->StartNode(nodeId);
                    }
                    break;
                case EOnline::Restart:
                    if (restart) {
                        Ctest << "Restart node# " << nodeId << Endl;
                        Env->StopNode(nodeId);
                        Env->Sim(TDuration::Minutes(1));
                        Env->StartNode(nodeId);
                    }
                    break;
                }
                Env->Sim(TDuration::Minutes(1));
            }
            SetIcbControls();
            AllocateEdgeActor(); // reallocate actor, in case it lived on a restarted or dead node
        }

        void WriteUnsyncedBlobs() {
            for (ui32 i = 0; i < UnsyncedBlobCount; i += UnsyncedBatchSize) {
                Ctest << "Write unsynced blobs batch, blobs written# " << i << Endl;
                Generation += 10;
                std::vector<TLogoBlobID> batch = WriteCompressedData(TDataProfile{
                    .GroupId = GroupId,
                    .TotalBlobs = UnsyncedBatchSize,
                    .BlobSize = BlobSize,
                    .BatchSize = 1000,
                    .TabletId = TabletId,
                    .Channel = Channel,
                    .Generation = Generation,
                    .Step = Step,
                });
                CollectBlobs(nullptr, nullptr);
            }
        }

        void WaitForSync() {
            Ctest << "Wait for sync" << Endl;
            Env->Sim(TDuration::Minutes(30));
        }

        void BaldSyncLog() {
            Ctest << "Force syncLog trim" << Endl;
            const TIntrusivePtr<TBlobStorageGroupInfo> groupInfo = Env->GetGroupInfo(GroupId);
            UNIT_ASSERT(groupInfo);
            for (ui32 orderNumber = 0; orderNumber < groupInfo->Type.BlobSubgroupSize(); ++orderNumber) {
                const TActorId actorId = groupInfo->GetActorId(orderNumber);
                const TVDiskID vdiskId = groupInfo->GetVDiskId(orderNumber);
                const ui32 nodeId = actorId.NodeId();
                if (NodeStates[nodeId - 1].Online == EOnline::Dead) {
                    continue;
                }
                const TActorId edge = Env->Runtime->AllocateEdgeActor(actorId.NodeId());
                Env->Runtime->WrapInActorContext(edge, [&]{
                    TActivationContext::Send(new IEventHandle(
                            actorId, edge, new TEvBlobStorage::TEvVBaldSyncLog(vdiskId, true)));
                });
                Env->WaitForEdgeActorEvent<TEvBlobStorage::TEvVBaldSyncLogResult>(edge, false);
            }
        }

        void CheckStatus() {
            auto status = GetGroupStatus(GroupId);
            Ctest << "Group status# " << status->ToString() << Endl;
        }

        void CheckBlobs(const std::vector<TLogoBlobID>& blobs) {
            Ctest << "Get group configuration" << Endl;
            TIntrusivePtr<TBlobStorageGroupInfo> group = Env->GetGroupInfo(GroupId);

            Ctest << "Check blobs" << Endl;
            for (ui32 orderNumber = 0; orderNumber < Erasure.BlobSubgroupSize(); ++orderNumber) {
                Ctest << "Check orderNumber# " << orderNumber << Endl;
                TVDiskID vdiskId = group->GetVDiskId(orderNumber);
                NKikimrBlobStorage::EVDiskQueueId queue = NKikimrBlobStorage::EVDiskQueueId::GetFastRead;
                Env->WithQueueId(vdiskId, queue, [&](TActorId queueId) {
                    for (const TLogoBlobID& blob : blobs) {
                        for (ui32 partIdx = 1; partIdx <= Erasure.BlobSubgroupSize(); ++partIdx) {
                            auto ev = TEvBlobStorage::TEvVGet::CreateExtremeIndexQuery(vdiskId, TInstant::Max(),
                                    NKikimrBlobStorage::EGetHandleClass::FastRead);
                            ev->AddExtremeQuery(blob, 0, 0);
                            Env->Runtime->Send(new IEventHandle(queueId, Edge, ev.release()), Edge.NodeId());
                            auto res = Env->WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(Edge, false, TInstant::Max());
                            auto record = res->Get()->Record;
                            UNIT_ASSERT_VALUES_EQUAL_C(record.GetStatus(), NKikimrProto::OK, record.GetErrorReason());
                            UNIT_ASSERT_C(record.ResultSize() == 1, res->ToString());
                            UNIT_ASSERT_C(record.GetResult(0).GetStatus() == NKikimrProto::NODATA, res->ToString());
                            UNIT_ASSERT_C(!record.GetResult(0).HasIngress(), res->ToString());
                        }
                    }
                    TLogoBlobID from(TabletId, 0, 0, Channel, 0, 0, 1);
                    TLogoBlobID to(TabletId, Generation + 100, 9000, Channel, TLogoBlobID::MaxBlobSize, TLogoBlobID::MaxCookie, TLogoBlobID::MaxPartId);
                });
            }
        }

        void CheckMemoryConsumption() {
            ui64 limit = 0;
            for (const TNodeState& nodeState : NodeStates) {
                if (nodeState.Online != EOnline::Dead) {
                    limit += nodeState.MemoryLimit;
                }
            }
            limit += 1_KB;  // O(1) overconsumption is OK
            ui64 consumed = Env->AggregateVDiskCounters(Env->StoragePoolName, NodeCount, NodeCount,
                    GroupId, PDiskLayout, "phantomflagstorage", "StoredFlagsMemoryConsumption");
            UNIT_ASSERT_C(consumed <= limit, "PhantomFlagStorage memory consumption exceeded expected limit, "
                    " Consumed# " << consumed << " Limit# " << limit);
            Ctest << "Checking memory consumption: Consumed# " << consumed << " Limit# " << limit << Endl;
        }

        void RunTest() {
            Initialize();
            const std::vector<TLogoBlobID> blobs = WriteInitialData();
            auto itMiddle1 = blobs.begin() + blobs.size() * 1 / 3;
            auto itMiddle2 = blobs.begin() + blobs.size() * 2 / 3;

            Ctest << "Set Keep flags" << Endl;
            CollectBlobs(new TVector<TLogoBlobID>(blobs.begin(), blobs.end()), nullptr);
            WaitForSync();

            Ctest << "Stop dead nodes" << Endl;
            ToggleNodes(true, false, false);
            WaitForSync();

            Ctest << "Set DoNotKeepFlags on first half of blobs" << Endl;
            CollectBlobs(nullptr, new TVector<TLogoBlobID>(blobs.begin(), itMiddle1));
            WaitForSync();

            WriteUnsyncedBlobs();

            BaldSyncLog();

            Ctest << "Set DoNotKeepFlags on second half of blobs" << Endl;
            CollectBlobs(nullptr, new TVector<TLogoBlobID>(itMiddle1, itMiddle2));
            WaitForSync();

            WriteUnsyncedBlobs();
            BaldSyncLog();
            CheckMemoryConsumption();

            CollectBlobs(nullptr, new TVector<TLogoBlobID>(itMiddle2, blobs.end()));

            Ctest << "Restart nodes" << Endl;
            ToggleNodes(false, false, true);

            Ctest << "Start dead nodes" << Endl;
            ToggleNodes(false, true, false);
            WaitForSync();

            ++Generation;
            Ctest << "Move soft barrier" << Endl;
            CollectBlobs(nullptr, nullptr);
            WaitForSync();

            CheckStatus();
            if (!ExpectPhantoms) {
                CheckBlobs(blobs);
            }
        }

        void RunTestWithUpdate(std::vector<TNodeState> nodeStates2) {
            Initialize();
            const std::vector<TLogoBlobID> blobs = WriteInitialData();
            auto itMiddle = blobs.begin() + blobs.size() / 2;

            Ctest << "Set Keep flags" << Endl;
            CollectBlobs(new TVector<TLogoBlobID>(blobs.begin(), blobs.end()), nullptr);
            WaitForSync();

            Ctest << "Stop dead nodes" << Endl;
            ToggleNodes(true, false, false);
            WaitForSync();

            Ctest << "Set DoNotKeepFlags on first half of blobs" << Endl;
            CollectBlobs(nullptr, new TVector<TLogoBlobID>(blobs.begin(), itMiddle));
            WaitForSync();

            WriteUnsyncedBlobs();

            BaldSyncLog();

            CheckMemoryConsumption();

            NodeStates = nodeStates2;
            SetIcbControls();

            CheckMemoryConsumption();

            Ctest << "Set DoNotKeepFlags on second half of blobs" << Endl;
            CollectBlobs(nullptr, new TVector<TLogoBlobID>(itMiddle, blobs.end()));
            WaitForSync();

            Ctest << "Restart nodes" << Endl;
            ToggleNodes(false, false, true);

            Ctest << "Start dead nodes" << Endl;
            ToggleNodes(false, true, false);
            WaitForSync();

            ++Generation;
            Ctest << "Move soft barrier" << Endl;
            CollectBlobs(nullptr, nullptr);
            WaitForSync();

            CheckStatus();
            if (!ExpectPhantoms) {
                CheckBlobs(blobs);
            }
        }

        ui64 RunBlobSizeLimitTest(ui64 blobSizeLimit, ui64 blobSize, ui32 blobCount) {
            Initialize();

            for (ui32 nodeId = 1; nodeId <= NodeCount; ++nodeId) {
                Env->SetIcbControl(nodeId,
                        "VDiskControls.VolatilePhantomFlagStorageBlobSizeLimitBytes", blobSizeLimit);
            }

            Ctest << "Write blobs of size# " << blobSize << " count# " << blobCount << Endl;
            std::vector<TLogoBlobID> blobs = WriteCompressedData(TDataProfile{
                .GroupId = GroupId,
                .TotalBlobs = blobCount,
                .BlobSize = blobSize,
                .TabletId = TabletId,
                .Channel = Channel,
                .Generation = Generation,
                .Step = Step,
            });

            Ctest << "Set Keep flags" << Endl;
            CollectBlobs(new TVector<TLogoBlobID>(blobs.begin(), blobs.end()), nullptr);
            WaitForSync();

            Ctest << "Stop dead nodes" << Endl;
            ToggleNodes(true, false, false);
            WaitForSync();

            Ctest << "Set DoNotKeepFlags on all blobs" << Endl;
            CollectBlobs(nullptr, new TVector<TLogoBlobID>(blobs.begin(), blobs.end()));
            WaitForSync();

            WriteUnsyncedBlobs();
            BaldSyncLog();
            WaitForSync();

            ui64 storedFlags = Env->AggregateVDiskCounters(Env->StoragePoolName, NodeCount, NodeCount,
                    GroupId, PDiskLayout, "phantomflagstorage", "StoredFlagsCount");
            Ctest << "StoredFlagsCount# " << storedFlags << Endl;
            return storedFlags;
        }

    public:
        const ui64 TabletId = 5000;
        const ui32 Channel = 1;
        ui32 Generation = 1;
        ui32 Step = 1;
        ui32 GenerationCtr = 1;

        const ui64 BlobSize = 10;
        const ui32 UnsyncedBatchSize = 1000;

        const ui32 InitialBlobCount;
        const ui32 UnsyncedBlobCount;
        std::vector<TNodeState> NodeStates;

        const bool ExpectPhantoms = false;
    };

    std::vector<TNodeState> GetStates(TBlobStorageGroupType erasure, EOnline online,
            bool phantomFlagStorageEnabled, bool isPersistent, ui64 memoryLimit) {
        return std::vector<TNodeState>(erasure.BlobSubgroupSize(),
                TNodeState{
                    .Online = online,
                    .PhantomFlagStorageEnabled = phantomFlagStorageEnabled,
                    .MemoryLimit = memoryLimit,
                    .PersistentPhantomFlagStorageEnabled = isPersistent,
                });
    }

    std::vector<TNodeState> GetStatesAllAlive(TBlobStorageGroupType erasure, ui64 memoryLimit) {
        return GetStates(erasure, EOnline::Alive, true, false, memoryLimit);
    }

    std::vector<TNodeState> GetStatesOneDead(TBlobStorageGroupType erasure, ui64 memoryLimit) {
        std::vector<TNodeState> states = GetStates(erasure, EOnline::Alive, true, false, memoryLimit);
        states[0].Online = EOnline::Dead;
        return states;
    }

    std::vector<TNodeState> GetStatesTwoDead(TBlobStorageGroupType erasure, ui64 memoryLimit) {
        std::vector<TNodeState> states = GetStates(erasure, EOnline::Alive, true, false, memoryLimit);
        states[0].Online = EOnline::Dead;
        states[4].Online = EOnline::Dead;
        return states;
    }

    std::vector<TNodeState> GetStatesOneDeadAllRestart(TBlobStorageGroupType erasure,
            ui64 memoryLimit) {
        std::vector<TNodeState> states = GetStates(erasure, EOnline::Restart, true, true, memoryLimit);
        states[0].Online = EOnline::Dead;
        return states;
    }

    std::vector<TNodeState> GetStatesOneDeadActiveOneDeadInactive(TBlobStorageGroupType erasure,
            ui64 memoryLimit) {
        std::vector<TNodeState> states = GetStates(erasure, EOnline::Alive, true, false, memoryLimit);
        states[0].Online = EOnline::Dead;
        states[0].PhantomFlagStorageEnabled = false;
        states[4].Online = EOnline::Dead;
        states[0].PhantomFlagStorageEnabled = true;
        return states;
    }

    std::vector<TNodeState> GetStatesTwoDeadInactive(TBlobStorageGroupType erasure,
            ui64 memoryLimit) {
        std::vector<TNodeState> states = GetStates(erasure, EOnline::Alive, true, false, memoryLimit);
        states[0].Online = EOnline::Dead;
        states[0].PhantomFlagStorageEnabled = false;
        states[4].Online = EOnline::Dead;
        states[0].PhantomFlagStorageEnabled = false;
        return states;
    }

    std::vector<TNodeState> GetStatesTwoDeadAllAliveInactive(TBlobStorageGroupType erasure,
            ui64 memoryLimit) {
        std::vector<TNodeState> states = GetStates(erasure, EOnline::Alive, false, false, memoryLimit);
        states[0].Online = EOnline::Dead;
        states[0].PhantomFlagStorageEnabled = true;
        states[4].Online = EOnline::Dead;
        states[4].PhantomFlagStorageEnabled = false;
        return states;
    }

    std::vector<TNodeState> GetStatesTwoDeadSomeAliveInactive(TBlobStorageGroupType erasure,
            ui64 memoryLimit) {
        std::vector<TNodeState> states = GetStates(erasure, EOnline::Alive, false, false, memoryLimit);
        states[0].Online = EOnline::Dead;
        states[0].PhantomFlagStorageEnabled = true;
        states[1].PhantomFlagStorageEnabled = true;
        states[4].Online = EOnline::Dead;
        states[4].PhantomFlagStorageEnabled = false;
        return states;
    }

    void Test(TBlobStorageGroupType erasure, std::vector<TNodeState> nodeStates,
            std::optional<std::vector<TNodeState>> nodeStates2, bool expectPhantoms) {
        auto it = std::find_if(nodeStates.begin(), nodeStates.end(),
                [&](const TNodeState& state) { return state.Online != EOnline::Dead; } );
        Y_VERIFY(it != nodeStates.end());
        ui32 controllerNodeId = it - nodeStates.begin() + 1;
        TTestCtx ctx({
            .NodeCount = erasure.BlobSubgroupSize(),
            .Erasure = erasure,
            .ControllerNodeId = controllerNodeId,
            .PDiskChunkSize = 32_MB,
            .EnablePhantomFlagStorage = false,
            .TinySyncLog = true,
            .EnablePersistentPhantomFlagStorage = false,
        }, 300, 10000, nodeStates, expectPhantoms);
        if (nodeStates2) {
            ctx.RunTestWithUpdate(*nodeStates2);
        } else {
            ctx.RunTest();
        }
    }


    #define TEST_PHANTOM_BLOBS(name, erasure, expectPhantoms, memoryLimit)  \
    Y_UNIT_TEST(Test##name##erasure##MemoryLimit##memoryLimit) {            \
        auto e = TBlobStorageGroupType::Erasure##erasure;                   \
        Test(e, GetStates##name(e, memoryLimit), {}, expectPhantoms);       \
    }

    TEST_PHANTOM_BLOBS(OneDead, Mirror3dc, false, 10_KB);
    TEST_PHANTOM_BLOBS(OneDead, Mirror3of4, false, 10_KB);
    TEST_PHANTOM_BLOBS(OneDead, 4Plus2Block, false, 10_KB);


    TEST_PHANTOM_BLOBS(TwoDead, Mirror3dc, false, 10_KB);

    TEST_PHANTOM_BLOBS(OneDeadAllRestart, Mirror3dc, false, 10_KB);
    TEST_PHANTOM_BLOBS(OneDeadAllRestart, Mirror3of4, false, 10_KB);
    TEST_PHANTOM_BLOBS(OneDeadAllRestart, 4Plus2Block, false, 10_KB);

    TEST_PHANTOM_BLOBS(TwoDeadInactive, Mirror3dc, false, 10_KB);
    TEST_PHANTOM_BLOBS(OneDeadActiveOneDeadInactive, Mirror3dc, false, 10_KB);
    TEST_PHANTOM_BLOBS(TwoDeadAllAliveInactive, Mirror3dc, true, 10_KB);
    TEST_PHANTOM_BLOBS(TwoDeadSomeAliveInactive, Mirror3dc, false, 10_KB);

    TEST_PHANTOM_BLOBS(OneDead, Mirror3dc, true, 200_B);

    Y_UNIT_TEST(TestDisabling) {
        auto erasure = TBlobStorageGroupType::ErasureMirror3dc;
        auto states1 = GetStates(erasure, EOnline::Alive, true, false, 10_KB);
        states1[0].Online = EOnline::Dead;
        auto states2 = GetStates(erasure, EOnline::Alive, false, false, 10_KB);
        states2[0].Online = EOnline::Dead;
        Test(erasure, states1, states2, true);
    }

    Y_UNIT_TEST(TestEnabling) {
        auto erasure = TBlobStorageGroupType::ErasureMirror3dc;
        auto states1 = GetStates(erasure, EOnline::Alive, false, false, 10_KB);
        states1[0].Online = EOnline::Dead;
        auto states2 = GetStates(erasure, EOnline::Alive, true, false, 10_KB);
        states2[0].Online = EOnline::Dead;
        Test(erasure, states1, states2, true);
    }

    Y_UNIT_TEST(FailedFullSyncDoesNotAdvanceSyncState) {
        const TBlobStorageGroupType erasure = TBlobStorageGroupType::ErasureMirror3dc;
        const auto states = GetStatesOneDead(erasure, 10_KB);
        TTestCtx ctx({
            .NodeCount = erasure.BlobSubgroupSize(),
            .Erasure = erasure,
            .VDiskConfigPreprocessor = [](TVDiskConfig& config) { config.MaxResponseSize = 1_KB; },
            .ControllerNodeId = 2,
            .PDiskChunkSize = 32_MB,
            .EnablePhantomFlagStorage = true,
            .TinySyncLog = true,
        }, 300, 10000, states, /*expectPhantoms=*/false);

        TActorId failedJob;
        bool checked = false;
        ctx.Env->Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (!failedJob && ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncFullResult) {
                auto& record = ev->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                if (record.GetCookie() > 0) {
                    record.SetStatus(NKikimrProto::ERROR);
                    failedJob = ev->GetRecipientRewrite();
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvSyncJobDone && ev->Sender == failedJob) {
                const auto& task = *ev->Get<TEvSyncerJobDone>()->Task;
                UNIT_ASSERT_VALUES_EQUAL(task.GetCurrent().LastSyncStatus, NKikimrVDiskData::TSyncerVDiskEntry::Error);
                UNIT_ASSERT(!task.NeedCommit());
                checked = true;
            }
            return true;
        };
        ctx.RunTestWithUpdate(states);
        UNIT_ASSERT(checked);
    }

    Y_UNIT_TEST(FullSyncRepliesAfterGenerationChange) {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .VDiskConfigPreprocessor = [](TVDiskConfig& config) {
                config.MaxResponseSize = NSyncLog::MaxRecFullSize;
            },
            .EnablePhantomFlagStorage = true,
        }};
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(env.GetGroups().front());
        const TActorId target = info->GetActorId(1);
        const TVDiskID targetVDisk = info->GetVDiskId(1);
        const TActorId edge = env.Runtime->AllocateEdgeActor(info->GetActorId(0).NodeId());
        // Leave a partially assembled response waiting for the phantom-flag snapshot.
        env.Runtime->Send(new IEventHandle(target, edge,
            new TEvBlobStorage::TEvVBlock(1, 1, targetVDisk, TInstant::Max())), edge.NodeId());
        auto blockResult = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVBlockResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL(blockResult->Get()->Record.GetStatus(), NKikimrProto::OK);
        constexpr ui64 requestCookie = 42;
        auto sendFullSync = [&](const TSyncState& syncState) {
            env.Runtime->Send(new IEventHandle(target, edge, new TEvBlobStorage::TEvVSyncFull(syncState,
                info->GetVDiskId(0), targetVDisk, 0, NKikimrBlobStorage::LogoBlobs, {}, 0, TKeyBarrier::First(),
                NKikimrBlobStorage::EFullSyncProtocol::UnorderedData), 0, requestCookie), edge.NodeId());
        };

        // Obtain the target's GUID before starting a FullSync session.
        sendFullSync({});
        auto initial = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVSyncFullResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL(initial->Get()->Record.GetStatus(), NKikimrProto::NODATA);

        TActorId session;
        std::unique_ptr<IEventHandle> snapshot;
        std::unique_ptr<IEventHandle> response;
        ui32 responseCount = 0;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (!session && nodeId == target.NodeId() &&
                    ev->GetTypeRewrite() == NSyncLog::TEvPhantomFlagStorageGetSnapshotResult::EventType) {
                session = ev->GetRecipientRewrite();
                snapshot = std::move(ev);
                return false;
            }
            if (ev->GetRecipientRewrite() == edge && ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncFullResult) {
                ++responseCount;
                response = std::move(ev);
                return false;
            }
            return true;
        };
        sendFullSync(SyncStateFromSyncState(initial->Get()->Record.GetSyncState()));
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_C(snapshot, "FullSync must wait for the phantom-flag snapshot");
        UNIT_ASSERT(!response);
        UNIT_ASSERT(env.Runtime->GetActor(session));

        TBlobStorageGroupInfo::TDynamicInfo dynamic(info->GroupID, info->GroupGeneration + 1);
        dynamic.ServiceIdForOrderNumber = info->GetDynamicInfo().ServiceIdForOrderNumber;
        const auto updated = MakeIntrusive<TBlobStorageGroupInfo>(info->PickTopology(), std::move(dynamic),
            TString(), Nothing(), info->GetDeviceType());
        env.Runtime->Send(new IEventHandle(target, {},
            new TEvVGenerationChange(updated->GetVDiskId(1), updated)), target.NodeId());
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT(!env.Runtime->GetActor(session));

        env.Runtime->Send(snapshot.release(), target.NodeId());
        env.Sim(TDuration::Seconds(30));
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_C(response, "TEvVSyncFull must receive a response after GroupGeneration changes");
        UNIT_ASSERT_VALUES_EQUAL(responseCount, 1);
        const auto& record = response->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetCookie(), 0);
        UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT(record.GetData().empty());
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, requestCookie);
    }

    Y_UNIT_TEST(TestLoweringMemoryLimit) {
        auto erasure = TBlobStorageGroupType::ErasureMirror3dc;
        auto states1 = GetStates(erasure, EOnline::Alive, true, false, 10_KB);
        states1[0].Online = EOnline::Dead;
        auto states2 = GetStates(erasure, EOnline::Alive, true, false, 100_B);
        states2[0].Online = EOnline::Dead;
        Test(erasure, states1, states2, true);
    }

    void TestBlobSizeLimit(TBlobStorageGroupType erasure, ui64 blobSize, bool expectStored) {
        std::vector<TNodeState> nodeStates = GetStatesOneDead(erasure, 10_MB);
        auto it = std::find_if(nodeStates.begin(), nodeStates.end(),
                [&](const TNodeState& state) { return state.Online != EOnline::Dead; });
        Y_VERIFY(it != nodeStates.end());
        ui32 controllerNodeId = it - nodeStates.begin() + 1;
        TTestCtx ctx({
            .NodeCount = erasure.BlobSubgroupSize(),
            .Erasure = erasure,
            .ControllerNodeId = controllerNodeId,
            .PDiskChunkSize = 32_MB,
            .EnablePhantomFlagStorage = false,
            .TinySyncLog = true,
            .EnablePersistentPhantomFlagStorage = false,
        }, 0, 10000, nodeStates, false);

        ui64 storedFlags = ctx.RunBlobSizeLimitTest(1_MB, blobSize, 50);
        if (expectStored) {
            UNIT_ASSERT_C(storedFlags > 0,
                    "Expected blobs above the size limit to be stored, but StoredFlagsCount# " << storedFlags);
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(storedFlags, 0,
                    "Expected blobs below the size limit not to occupy space");
        }
    }

    Y_UNIT_TEST(TestBlobSizeLimitAboveLimit) {
        TestBlobSizeLimit(TBlobStorageGroupType::ErasureMirror3dc, 2_MB, true);
    }

    Y_UNIT_TEST(TestBlobSizeLimitBelowLimit) {
        TestBlobSizeLimit(TBlobStorageGroupType::ErasureMirror3dc, 200, false);
    }

    #undef TEST_PHANTOM_BLOBS
}
