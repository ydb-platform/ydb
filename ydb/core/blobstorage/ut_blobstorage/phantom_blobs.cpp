#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/ut_helpers.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_config.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_pdisk_error.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_private_events.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_barrier.h>
#include <ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_segment.h>
#include <ydb/core/blobstorage/vdisk/skeleton/blobstorage_syncfull.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_committer.h>
#include <ydb/core/blobstorage/vdisk/syncer/syncer_job_actor.h>
#include <ydb/core/blobstorage/vdisk/syncer/syncer_job_task.h>
#include <ydb/core/blobstorage/vdisk/syncer/syncer_tail_spool.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclog_private_events.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclog_public_events.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogformat.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgreader.h>

#include <util/generic/scope.h>
#include <util/random/random.h>

#include <algorithm>
#include <initializer_list>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <unordered_set>

using namespace NKikimr;

#define Ctest Cnull

Y_UNIT_TEST_SUITE(PhantomBlobs) {

    auto GetFullSyncVDiskCounters(TEnvironmentSetup& env, const TActorId& actor, const TString& service, const TString& subsystem) {
        auto counters = GetServiceCounters(env.Runtime->GetNode(actor.NodeId())->AppData->Counters, service);
        // These fixtures run one VDisk per node. FindSubgroup(label) requires a unique match.
        for (const char* label : {"storagePool", "group", "orderNumber", "pdisk", "media"}) {
            counters = counters->FindSubgroup(label);
            UNIT_ASSERT_C(counters, "Expected one " << label << " on node " << actor.NodeId());
        }
        counters = counters->FindSubgroup("subsystem", subsystem);
        UNIT_ASSERT_C(counters, subsystem);
        return counters;
    }

    enum class EFullSyncMode {
        Negotiated,
        ReadAfter,
        OlderPeer,
        Legacy,
        TinySyncLog,
        RequesterWithoutReadAfter,
        RequesterDisabled,
        ProviderDisabled,
        BothDisabled,
    };

    struct TFullSyncRequests {
        TEnvironmentSetup& Env;
        TActorId Edge;
        TVDiskID Source;
        TVDiskID Target;
        EFullSyncMode Mode = EFullSyncMode::Negotiated;

        void Send(const TActorId& to, const TSyncState& state, ui64 cookie,
                NKikimrBlobStorage::EFullSyncSessionAction action) const {
            auto msg = std::make_unique<TEvBlobStorage::TEvVSyncFull>(
                state, Source, Target, cookie, NKikimrBlobStorage::LogoBlobs, TLogoBlobID{}, 0, TKeyBarrier::First(),
                NKikimrBlobStorage::UnorderedData);
            if (Mode != EFullSyncMode::OlderPeer) {
                msg->Record.SetSessionAttempt(1);
                msg->Record.SetSessionAction(action);
                if (Mode == EFullSyncMode::ReadAfter) {
                    msg->Record.SetSupportsReadAfter(true);
                }
            }
            Env.Runtime->Send(IEventHandle::New(to, Edge, msg.release()), Edge.NodeId());
        }

        auto Request(const TActorId& to, const TSyncState& state, ui64 cookie,
                NKikimrBlobStorage::EFullSyncSessionAction action = NKikimrBlobStorage::FullSyncPage) const {
            Send(to, state, cookie, action);
            auto result = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVSyncFullResult>(Edge, false,
                Env.Now() + TDuration::Minutes(1));
            UNIT_ASSERT_C(result, "Timed out waiting for a FullSync response");
            const auto& record = result->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetCookie(), cookie);
            UNIT_ASSERT_C(record.GetProtocol() == NKikimrBlobStorage::UnorderedData, record.ShortDebugString());
            return result;
        }
    };

    void TestFullSyncKeepsInitialSnapshot(EFullSyncMode mode) {
        TFeatureFlags flags;
        flags.SetEnableVDiskFullSyncReadAfter(mode == EFullSyncMode::ReadAfter);
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .VDiskConfigPreprocessor = [](TVDiskConfig& config) {
                config.MaxResponseSize = 1_KB;
            },
            .FeatureFlags = flags,
            .EnablePhantomFlagStorage = true,
        }};
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const auto info = env.GetGroupInfo(env.GetGroups().front());
        const TVDiskID target = info->GetVDiskId(0);
        const TVDiskID source = info->GetVDiskId(1);
        const TActorId targetActor = info->GetActorId(0);
        const TActorId edge = env.Runtime->AllocateEdgeActor(targetActor.NodeId());
        constexpr ui64 initialBlocks = 100;
        constexpr ui64 addedTablet = 1000;

        env.WithQueueId(target, NKikimrBlobStorage::EVDiskQueueId::PutTabletLog, [&](TActorId queueId) {
            auto writeBlock = [&](ui64 tabletId) {
                env.Runtime->Send(IEventHandle::New(queueId, edge, new TEvBlobStorage::TEvVBlock(
                    tabletId, 1, target, TInstant::Max(), TWriteSource::Unknown, 0)), edge.NodeId());
                auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVBlockResult>(edge, false);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
            };
            for (ui64 tabletId = 1; tabletId <= initialBlocks; ++tabletId) {
                writeBlock(tabletId);
            }

            const TFullSyncRequests fullSync{env, edge, source, target, mode};
            auto record = fullSync.Request(targetActor, {}, 0, NKikimrBlobStorage::FullSyncOpen)->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::NODATA);
            const auto initialState = SyncStateFromSyncState(record.GetSyncState());
            auto first = fullSync.Request(targetActor, initialState, 0, NKikimrBlobStorage::FullSyncOpen);
            const auto handler = first->Sender;
            const ui64 sessionCookie = first->Cookie;
            if (mode != EFullSyncMode::OlderPeer) {
                UNIT_ASSERT_VALUES_EQUAL(first->Get()->Record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(first->Get()->Record.GetSessionOffer(), 1);
                UNIT_ASSERT_VALUES_EQUAL(first->Get()->Record.GetSupportsReadAfter(), mode == EFullSyncMode::ReadAfter);
                first = fullSync.Request(handler, initialState, 0, NKikimrBlobStorage::FullSyncAccept);
                if (mode == EFullSyncMode::ReadAfter) {
                    auto next = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVSyncFullResult>(edge, false);
                    if (first->Get()->Record.HasSessionReady()) {
                        first.Swap(next);
                    }
                    UNIT_ASSERT_VALUES_EQUAL(next->Get()->Record.GetSessionReady(), 1);
                    UNIT_ASSERT(SyncStateFromSyncState(next->Get()->Record.GetSyncState()) ==
                        SyncStateFromSyncState(first->Get()->Record.GetSyncState()));
                }
            }
            record = first->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT(!record.GetFinished());
            UNIT_ASSERT_VALUES_EQUAL(record.GetStage(), NKikimrBlobStorage::Blocks);
            UNIT_ASSERT(record.GetBlockTabletFrom() < addedTablet);
            const TSyncState syncState = SyncStateFromSyncState(record.GetSyncState());

            // This block was absent from the first request's snapshot, but lies ahead of its cursor.
            writeBlock(addedTablet);
            std::unordered_set<ui64> received;
            auto rememberBlock = [&](const auto* block) {
                if ((block->TabletId >= 1 && block->TabletId <= initialBlocks) || block->TabletId == addedTablet) {
                    UNIT_ASSERT_VALUES_EQUAL(block->Generation, 1);
                    received.insert(block->TabletId);
                }
            };
            auto ignore = [](const auto*) {};
            for (ui64 cookie = 0; cookie < 10; ++cookie) {
                if (cookie) {
                    record = fullSync.Request(targetActor, syncState, cookie)->Get()->Record;
                }
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT(SyncStateFromSyncState(record.GetSyncState()) == syncState);
                NSyncLog::TFragmentReader(record.GetData()).ForEach(ignore, rememberBlock, ignore, rememberBlock);
                if (record.GetFinished()) {
                    break;
                }
            }
            UNIT_ASSERT(record.GetFinished());
            UNIT_ASSERT_C(!received.contains(addedTablet), "Full sync included a block written after the first page");
            UNIT_ASSERT_VALUES_EQUAL(received.size(), initialBlocks);
            if (mode == EFullSyncMode::ReadAfter) {
                // The old durable checkpoint can belong to the previous incarnation.
                auto read = std::make_unique<TEvBlobStorage::TEvVSync>(TSyncState{}, source, target);
                SyncStateFromSyncState(syncState, read->Record.MutableReadAfter());
                bool acked = false;
                env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
                    if (nodeId == targetActor.NodeId() && ev->GetTypeRewrite() == NSyncLog::TEvSyncLogUpdateNeighbourSyncedLsn::EventType) {
                        const auto* ack = ev->Get<NSyncLog::TEvSyncLogUpdateNeighbourSyncedLsn>();
                        acked |= ack->OrderNumber == 1 && ack->SyncedLsn == syncState.SyncedLsn;
                    }
                    return true;
                };
                env.Runtime->Send(IEventHandle::New(targetActor, edge, read.release()), edge.NodeId());
                const auto tail = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVSyncResult>(edge, false);
                env.Runtime->FilterFunction = {};
                UNIT_ASSERT(!acked);
                const auto& fragment = tail->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(fragment.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT(SyncStateFromSyncState(fragment.GetReadAfter()) == syncState);
                UNIT_ASSERT_GT(fragment.GetNewSyncState().GetSyncedLsn(), syncState.SyncedLsn);
                received.clear();
                NSyncLog::TFragmentReader(fragment.GetData()).ForEach(ignore, rememberBlock, ignore, rememberBlock);
                UNIT_ASSERT_VALUES_EQUAL(received.size(), 1u);
                UNIT_ASSERT(received.contains(addedTablet));

                UNIT_ASSERT(fragment.GetFinished());
                const auto watchState = SyncStateFromSyncState(fragment.GetNewSyncState());
                constexpr ui64 watchCookie = 42;
                ui32 replies = 0;
                std::unique_ptr<IEventHandle> changed;
                env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                    if (ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncFullResult && ev->GetRecipientRewrite() == edge &&
                            ev->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.GetCookie() == watchCookie) {
                        ++replies;
                        changed = std::move(ev);
                        return false;
                    }
                    return true;
                };
                fullSync.Send(handler, watchState, watchCookie, NKikimrBlobStorage::FullSyncWaitForLog);
                env.Sim();
                UNIT_ASSERT_VALUES_EQUAL(replies, 0);

                writeBlock(addedTablet + 1);
                env.Sim();
                env.Runtime->FilterFunction = {};
                UNIT_ASSERT_VALUES_EQUAL(replies, 1);
                UNIT_ASSERT_VALUES_EQUAL(changed->Sender, handler);
                UNIT_ASSERT_VALUES_EQUAL(changed->Cookie, sessionCookie);
                const auto& notification = changed->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
                UNIT_ASSERT_VALUES_EQUAL(notification.GetLogChanged(), 1);
                UNIT_ASSERT_VALUES_EQUAL(notification.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_C(notification.GetProtocol() == NKikimrBlobStorage::EFullSyncProtocol::UnorderedData,
                    notification.ShortDebugString());
                UNIT_ASSERT(SyncStateFromSyncState(notification.GetSyncState()) == watchState);
            }
        });
    }

    Y_UNIT_TEST(FullSyncSnapshotKeepsInitialHullState) {
        TestFullSyncKeepsInitialSnapshot(EFullSyncMode::Negotiated);
    }

    void CheckFullSyncLogoBlobsAfterFreshCompaction(ui32 postCaptureBlobs) {
        TTestCtxBase ctx({
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .VDiskConfigPreprocessor = [](TVDiskConfig& config) { config.MaxResponseSize = 1_KB; },
            .EnablePhantomFlagStorage = true,
        });
        ctx.CreateOneGroup();
        auto& env = *ctx.Env;
        const auto info = env.GetGroupInfo(ctx.GroupId);
        const TVDiskID target = info->GetVDiskId(0);
        const TVDiskID source = info->GetVDiskId(1);
        const TActorId targetActor = info->GetActorId(0);
        const TActorId edge = env.Runtime->AllocateEdgeActor(targetActor.NodeId());
        constexpr ui64 tablet = 1000;
        constexpr ui32 initialBlobs = 64;
        const TString bytes(256, 'x');

        auto blobAt = [&](ui32 step) {
            for (ui32 cookie = 0; cookie < TLogoBlobID::MaxCookie; ++cookie) {
                const TLogoBlobID id(tablet, 1, step, 0, bytes.size(), cookie);
                if (info->GetVDiskInSubgroup(0, id.Hash()) == target && info->BelongsToSubgroup(source, id.Hash())) {
                    return id;
                }
            }
            UNIT_FAIL("Could not place a primary part on the provider VDisk");
            return TLogoBlobID{};
        };
        const auto counters = GetFullSyncVDiskCounters(env, targetActor, "vdisks", "memhull");
        const auto freshData = counters->FindCounter("MemTotal:FreshData");
        const auto freshIndex = counters->FindCounter("MemTotal:FreshIndex");
        UNIT_ASSERT(freshData && freshIndex);
        const auto emptyFreshBytes = freshData->Val();

        env.WithQueueId(target, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
            auto put = [&](const TLogoBlobID& id) {
                const auto result = env.SyncQuery<TEvBlobStorage::TEvVPutResult, TEvBlobStorage::TEvVPut>(
                    queue, TLogoBlobID(id, 1), TRope(bytes), target, false, nullptr, TInstant::Max(),
                    NKikimrBlobStorage::EPutHandleClass::TabletLog, false);
                UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
            };

            // Leave enough Blocks to keep the session open after its final LogoBlob page.
            for (ui64 blockTablet = 1; blockTablet <= 100; ++blockTablet) {
                const auto block = env.SyncQuery<TEvBlobStorage::TEvVBlockResult, TEvBlobStorage::TEvVBlock>(
                    queue, blockTablet, 1, target, TInstant::Max());
                UNIT_ASSERT_VALUES_EQUAL(block->Record.GetStatus(), NKikimrProto::OK);
            }
            TVector<TLogoBlobID> baseline;
            for (ui32 step = 1; step <= initialBlobs; ++step) {
                baseline.push_back(blobAt(step));
                put(baseline.back());
            }
            UNIT_ASSERT_VALUES_EQUAL(freshData->Val(), emptyFreshBytes + initialBlobs * bytes.size());

            const TFullSyncRequests fullSync{env, edge, source, target};
            auto initial = fullSync.Request(targetActor, {}, 0, NKikimrBlobStorage::FullSyncOpen);
            UNIT_ASSERT_VALUES_EQUAL(initial->Get()->Record.GetStatus(), NKikimrProto::NODATA);
            const auto initialState = SyncStateFromSyncState(initial->Get()->Record.GetSyncState());
            auto offer = fullSync.Request(targetActor, initialState, 0, NKikimrBlobStorage::FullSyncOpen);
            UNIT_ASSERT_VALUES_EQUAL(offer->Get()->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(offer->Get()->Record.GetSessionOffer(), 1);
            auto record = fullSync.Request(offer->Sender, initialState, 0, NKikimrBlobStorage::FullSyncAccept)->Get()->Record;
            UNIT_ASSERT(!record.GetFinished());
            UNIT_ASSERT_VALUES_EQUAL(record.GetStage(), NKikimrBlobStorage::LogoBlobs);
            const auto snapshotState = SyncStateFromSyncState(record.GetSyncState());

            ui32 received = 0;
            auto checkPage = [&] {
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT(SyncStateFromSyncState(record.GetSyncState()) == snapshotState);
                auto checkBlob = [&](const NSyncLog::TLogoBlobRec* rec) {
                    UNIT_ASSERT_LT(received, baseline.size());
                    const auto& id = baseline[received++];
                    UNIT_ASSERT_VALUES_EQUAL(rec->LogoBlobID(), id);
                    const auto ingress = TIngress::CreateIngressWOLocal(&info->GetTopology(), target, TLogoBlobID(id, 1));
                    UNIT_ASSERT(ingress);
                    UNIT_ASSERT_VALUES_EQUAL(rec->Ingress.Raw(), ingress->Raw());
                };
                auto ignore = [](const auto*) {};
                NSyncLog::TFragmentReader(record.GetData()).ForEach(checkBlob, ignore, ignore, ignore);
            };
            checkPage();
            UNIT_ASSERT(received && received < baseline.size());

            TVector<TLogoBlobID> keep{baseline.back()};
            for (ui32 i = 0; i < postCaptureBlobs; ++i) {
                keep.push_back(blobAt(initialBlobs + 2 + i));
            }
            const auto updated = env.SyncQuery<TEvBlobStorage::TEvVCollectGarbageResult, TEvBlobStorage::TEvVCollectGarbage>(
                queue, tablet, 1, 1, 0, false, 0, 0, false, &keep, nullptr, target, TInstant::Max());
            UNIT_ASSERT_VALUES_EQUAL(updated->Record.GetStatus(), NKikimrProto::OK);
            put(blobAt(initialBlobs + 1));
            UNIT_ASSERT_VALUES_EQUAL(freshData->Val(), emptyFreshBytes + (initialBlobs + 1) * bytes.size());

            const TActorId compactor = env.Runtime->AllocateEdgeActor(targetActor.NodeId());
            env.Runtime->Send(IEventHandle::New(targetActor, compactor,
                TEvCompactVDisk::Create(EHullDbType::LogoBlobs, TEvCompactVDisk::EMode::FRESH_ONLY)), compactor.NodeId());
            UNIT_ASSERT_C(env.WaitForEdgeActorEvent<TEvCompactVDiskResult>(compactor, true,
                env.Now() + TDuration::Minutes(1)), "Fresh compaction did not finish");
            env.Sim();
            UNIT_ASSERT_VALUES_EQUAL(freshData->Val(), emptyFreshBytes);
            const auto indexBytesWithRetiredBlobs = freshIndex->Val();

            std::unique_ptr<IEventHandle> deleteSkipList;
            Y_DEFER { env.Runtime->FilterFunction = {}; };
            if (postCaptureBlobs) {
                using TDeleter = TObjDeleterActor<TFreshIndex<TKeyLogoBlob, TMemRecLogoBlob>>;
                env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
                    if (nodeId == targetActor.NodeId() && ev->GetTypeRewrite() == TEvents::TSystem::Bootstrap &&
                            dynamic_cast<TDeleter*>(env.Runtime->GetActor(ev->GetRecipientRewrite()))) {
                        UNIT_ASSERT(!deleteSkipList);
                        deleteSkipList = std::move(ev);
                        return false;
                    }
                    return true;
                };
            }
            bool sawBlocksPage = false;
            for (ui64 cookie = 1; !record.GetFinished() && cookie <= initialBlobs; ++cookie) {
                record = fullSync.Request(targetActor, snapshotState, cookie, NKikimrBlobStorage::FullSyncPage)->Get()->Record;
                checkPage();
                if (!sawBlocksPage && record.GetStage() == NKikimrBlobStorage::Blocks) {
                    UNIT_ASSERT(!record.GetFinished());
                    if (postCaptureBlobs) {
                        env.Sim();
                        env.Runtime->FilterFunction = {};
                        UNIT_ASSERT_C(deleteSkipList, "FullSync must hand the sealed skiplist to BatchPool");
                        UNIT_ASSERT_VALUES_EQUAL(freshIndex->Val(), indexBytesWithRetiredBlobs);
                        env.Runtime->Send(std::move(deleteSkipList), targetActor.NodeId());
                        env.Sim();
                    }
                    UNIT_ASSERT_LT(freshIndex->Val(), indexBytesWithRetiredBlobs);
                    sawBlocksPage = true;
                }
            }
            UNIT_ASSERT(sawBlocksPage);
            UNIT_ASSERT(record.GetFinished());
            UNIT_ASSERT_VALUES_EQUAL(received, baseline.size());
        });
    }

    Y_UNIT_TEST(FullSyncSnapshotKeepsInitialLogoBlobsAfterFreshCompaction) {
        CheckFullSyncLogoBlobsAfterFreshCompaction(0);
    }

    Y_UNIT_TEST(FullSyncReleasesSealedLogoBlobIndexInBatchPool) {
        CheckFullSyncLogoBlobsAfterFreshCompaction(NFreshSegment::MaxIndexPackingNodes);
    }

    Y_UNIT_TEST(FullSyncReadAfterDoesNotAcknowledge) {
        TestFullSyncKeepsInitialSnapshot(EFullSyncMode::ReadAfter);
    }

    Y_UNIT_TEST(FullSyncSnapshotOlderPeerKeepsInitialHullState) {
        TestFullSyncKeepsInitialSnapshot(EFullSyncMode::OlderPeer);
    }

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
                SendToBSProxy(Edge, GroupId, NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(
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
                    TActivationContext::Send(IEventHandle::New(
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
                            Env->Runtime->Send(IEventHandle::New(queueId, Edge, ev.release()), Edge.NodeId());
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

    Y_UNIT_TEST(FullSyncReadAfterPreservesHistoricalPhantomFlags) {
        const TBlobStorageGroupType erasure = TBlobStorageGroupType::ErasureMirror3dc;
        TFeatureFlags flags;
        flags.SetEnableVDiskFullSyncReadAfter(true);
        TTestCtx t({
            .NodeCount = 9,
            .Erasure = erasure,
            .ControllerNodeId = 2,
            .FeatureFlags = flags,
            .PDiskChunkSize = 32_MB,
            .TinySyncLog = true,
        }, 12, 1000, GetStatesOneDead(erasure, 10_MB), false);
        t.Initialize();
        const auto blobs = t.WriteInitialData();
        t.CollectBlobs(new TVector<TLogoBlobID>(blobs.begin(), blobs.end()), nullptr);
        t.WaitForSync();
        t.ToggleNodes(true, false, false);
        t.CollectBlobs(nullptr, new TVector<TLogoBlobID>(blobs.begin(), blobs.end()));
        t.WaitForSync();
        t.WriteUnsyncedBlobs();
        t.BaldSyncLog();
        t.WaitForSync();

        std::map<TActorId, TSyncState> firstRead;
        std::set<TActorId> workers;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> held;
        bool release = false, delivered = false;
        t.Env->Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (!release && node != 1 && ev->GetTypeRewrite() == NSyncLog::TEvPhantomFlagStorageGetSnapshot::EventType) {
                workers.insert(ev->Sender);
                held.emplace_back(node, std::move(ev));
                return false;
            }
            if (!release && node == 1 && ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncResult) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSyncResult>()->Record;
                if (record.HasReadAfter() && (record.GetStatus() == NKikimrProto::ALREADY || record.GetStatus() == NKikimrProto::OK)) {
                    firstRead.try_emplace(ev->Recipient, SyncStateFromSyncState(record.GetReadAfter()));
                }
            } else if (release && node == 1 && workers.contains(ev->Sender) &&
                    ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncFullResult) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
                const auto it = firstRead.find(ev->Recipient);
                if (it != firstRead.end() && it->second == SyncStateFromSyncState(record.GetSyncState()) &&
                        !record.GetData().empty()) {
                    auto ignore = [](const auto*) {};
                    NSyncLog::TFragmentReader(record.GetData()).ForEach([&](const NSyncLog::TLogoBlobRec* rec) {
                        delivered |= Find(blobs, rec->LogoBlobID()) != blobs.end() &&
                            (rec->Ingress.GetCollectMode(TIngress::IngressMode(erasure)) & CollectModeDoNotKeep);
                    }, ignore, ignore, ignore);
                }
            }
            return true;
        };
        t.Env->StartNode(1);
        t.Env->Sim(TDuration::Minutes(1));
        UNIT_ASSERT(!held.empty() && !firstRead.empty());
        release = true;
        for (auto& [node, ev] : held) {
            t.Env->Runtime->Send(std::move(ev), node);
        }
        t.WaitForSync();
        t.Env->Runtime->FilterFunction = {};
        UNIT_ASSERT_C(delivered, "A provider read speculatively at B must still deliver its historical DoNotKeep");
        t.CheckBlobs(blobs);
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
                if (record.HasSessionOffer() || record.HasSessionReady() || record.HasLogChanged()) {
                    return true;
                }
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
        auto generationStartLsn = [&](const TBlobStorageGroupInfo& group, TSyncState cursor = {}) {
            std::unique_ptr<TEvBlobStorage::TEvVSyncResult> reply =
                env.SyncQuery<TEvBlobStorage::TEvVSyncResult, TEvBlobStorage::TEvVSync>(
                    target, cursor, group.GetVDiskId(0), group.GetVDiskId(1));
            UNIT_ASSERT(reply->Record.HasGenerationStartLsn());
            return reply->Record.GetGenerationStartLsn();
        };
        ui64 initialBoundary = generationStartLsn(*info);
        // Leave a partially assembled response waiting for the phantom-flag snapshot.
        env.Runtime->Send(IEventHandle::New(target, edge,
            new TEvBlobStorage::TEvVBlock(1, 1, targetVDisk, TInstant::Max())), edge.NodeId());
        auto blockResult = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVBlockResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL(blockResult->Get()->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(generationStartLsn(*info), initialBoundary);
        constexpr ui64 requestCookie = 42;
        auto sendFullSync = [&](const TSyncState& syncState) {
            env.Runtime->Send(IEventHandle::New(target, edge, new TEvBlobStorage::TEvVSyncFull(syncState,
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
        env.Runtime->Send(IEventHandle::New(target, {},
            NActors::NewEvent<TEvVGenerationChange>(updated->GetVDiskId(1), updated)), target.NodeId());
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

        ui64 boundary = generationStartLsn(*updated);
        UNIT_ASSERT_GT(boundary, initialBoundary);
        TSyncState cursor = SyncStateFromSyncState(initial->Get()->Record.GetSyncState());
        cursor.SyncedLsn = boundary;
        UNIT_ASSERT_VALUES_EQUAL(generationStartLsn(*updated, cursor), boundary);
    }

    Y_UNIT_TEST(PagedFullSyncRetainsIncrementalSuffix) {
        TTestCtxBase ctx({
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .VDiskConfigPreprocessor = [](TVDiskConfig& config) { config.MaxResponseSize = 1_KB; },
            .ControllerNodeId = 2,
            .PDiskChunkSize = 32_MB,
            .TinySyncLog = true,
        });
        ctx.Initialize();
        const auto info = ctx.Env->GetGroupInfo(ctx.GroupId);
        const ui32 returningNode = 1;
        const auto& groupActors = info->GetDynamicInfo().ServiceIdForOrderNumber;
        const auto returningDisk = std::find_if(groupActors.begin(), groupActors.end(), [&](const TActorId& actor) {
            return actor.NodeId() == returningNode;
        });
        UNIT_ASSERT(returningDisk != groupActors.end());
        const TVDiskID returningVDisk = info->GetVDiskId(returningDisk - groupActors.begin());
        const ui32 sourceOrder = info->GetActorId(0).NodeId() == returningNode ? 1 : 0;
        const TActorId source = info->GetActorId(sourceOrder);
        const TVDiskID sourceVDisk = info->GetVDiskId(sourceOrder);
        auto writeBlobs = [&](ui32 count) {
            ctx.WriteCompressedData({
                .GroupId = ctx.GroupId,
                .TotalBlobs = count,
                .BlobSize = 16,
                .BatchSize = 200,
            });
        };

        ctx.Env->StopNode(returningNode);
        writeBlobs(1000);
        const TActorId edge = ctx.Env->Runtime->AllocateEdgeActor(source.NodeId());
        ctx.Env->Runtime->Send(IEventHandle::New(source, edge,
            new TEvBlobStorage::TEvVBaldSyncLog(sourceVDisk, false)), source.NodeId());
        ctx.Env->WaitForEdgeActorEvent<TEvBlobStorage::TEvVBaldSyncLogResult>(edge);

        std::unique_ptr<IEventHandle> page;
        std::optional<TSyncState> fullSyncState;
        TActorId fullSyncJob, incrementalJob;
        ui64 nextPageCookie = 0, incrementalCookie = 0;
        bool fullSyncFinished = false;
        bool spilled = false;
        bool resumed = false;
        ctx.Env->Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (resumed) {
                return true;
            }
            // Exercise the serial fallback and its sender-side SyncLog reservation.
            if (nodeId == source.NodeId() && ev->Recipient == source &&
                    ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncFull) {
                ev->Get<TEvBlobStorage::TEvVSyncFull>()->Record.ClearSupportsReadAfter();
            }
            if (page && nodeId == source.NodeId() && ev->GetTypeRewrite() == TEvBlobStorage::EvChunkWrite
                    && ev->Get<NPDisk::TEvChunkWrite>()->WriteSource == TWriteSource::SyncLogCommitterWrite) {
                spilled = true;
            }
            if (nodeId == returningNode && ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncFullResult) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
                if (record.HasSessionOffer() || record.HasSessionReady() || record.HasLogChanged() ||
                        VDiskIDFromVDiskID(record.GetVDiskID()) != sourceVDisk) {
                    return true;
                }
                if (!fullSyncState) {
                    if (record.GetStatus() == NKikimrProto::OK && !record.GetFinished()) {
                        fullSyncState = SyncStateFromSyncState(record.GetSyncState());
                        fullSyncJob = ev->GetRecipientRewrite();
                        page = std::move(ev);
                        return false;
                    }
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(ev->GetRecipientRewrite(), fullSyncJob);
                    UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                    UNIT_ASSERT(SyncStateFromSyncState(record.GetSyncState()) == *fullSyncState);
                    UNIT_ASSERT_VALUES_EQUAL(record.GetCookie(), nextPageCookie++);
                    fullSyncFinished = record.GetFinished();
                }
            } else if (fullSyncState && nodeId == source.NodeId() && ev->Recipient == source &&
                    ev->GetTypeRewrite() == TEvBlobStorage::EvVSync) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSync>()->Record;
                if (VDiskIDFromVDiskID(record.GetSourceVDiskID()) == returningVDisk &&
                        VDiskIDFromVDiskID(record.GetTargetVDiskID()) == sourceVDisk) {
                    UNIT_ASSERT(fullSyncFinished);
                    UNIT_ASSERT(!incrementalJob);
                    UNIT_ASSERT(SyncStateFromSyncState(record.GetSyncState()) == *fullSyncState);
                    incrementalJob = ev->Sender;
                    incrementalCookie = ev->Cookie;
                }
            } else if (incrementalJob && nodeId == returningNode && ev->GetRecipientRewrite() == incrementalJob &&
                    ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncResult) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSyncResult>()->Record;
                UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, incrementalCookie);
                UNIT_ASSERT(VDiskIDFromVDiskID(record.GetVDiskID()) == sourceVDisk);
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                const auto next = SyncStateFromSyncState(record.GetNewSyncState());
                UNIT_ASSERT(next.Guid == fullSyncState->Guid && next.SyncedLsn > fullSyncState->SyncedLsn);
                UNIT_ASSERT(!record.GetData().empty());
                resumed = true;
            }
            return true;
        };

        ctx.Env->StartNode(returningNode);
        ctx.Env->Sim(TDuration::Minutes(1));
        UNIT_ASSERT(page);

        // Let healthy peers acknowledge post-snapshot writes, then force a memory spill.
        writeBlobs(300);
        ctx.Env->Sim(TDuration::Seconds(30));
        writeBlobs(3000);
        ctx.Env->Sim(TDuration::Seconds(5));
        UNIT_ASSERT(spilled);
        ctx.Env->Runtime->Send(page.release(), returningNode);
        ctx.Env->Sim(TDuration::Minutes(1));
        ctx.Env->Runtime->FilterFunction = {};
        UNIT_ASSERT(resumed);
    }

    enum class ERequesterStop {
        JobStopped,
        NodeCrashed,
    };

    struct TFullSyncSnapshotTest {
        TEnvironmentSetup Env;
        TActorId Service;
        TActorId Job;
        TActorId Session;
        TSyncState InitialSyncState;
        NKikimrBlobStorage::TEvVSyncFull OpeningRequest;
        std::unique_ptr<IEventHandle> Continuation;

        template <class TPredicate>
        std::unique_ptr<IEventHandle> Take(ui32 node, const char* expected, TPredicate match) {
            std::unique_ptr<IEventHandle> held;
            Env.Runtime->FilterFunction = [&](ui32 current, std::unique_ptr<IEventHandle>& ev) {
                if (current == node && match(*ev)) {
                    held = std::move(ev);
                    return false;
                }
                return true;
            };
            const TInstant deadline = Env.Runtime->GetClock() + TDuration::Minutes(1);
            Env.Runtime->Sim([&] { return !held && Env.Runtime->GetClock() < deadline; });
            Env.Runtime->FilterFunction = {};
            UNIT_ASSERT_C(held, "Timed out waiting for " << expected << " on node " << node);
            return held;
        }

        explicit TFullSyncSnapshotTest(EFullSyncMode mode = EFullSyncMode::Negotiated, ui32 cutterChunkSize = 0)
            : Env({
                .NodeCount = 9,
                .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
                .VDiskConfigPreprocessor = [cutterChunkSize](TVDiskConfig& config) {
                    config.MaxResponseSize = 256;
                    if (cutterChunkSize) {
                        config.EnableLocalSyncLogDataCutting = 1;
                        config.MaxSyncDataCutterChunkSize = cutterChunkSize;
                        config.MaxSyncLogChunksInFlight = 2;
                    }
                },
                .EnablePhantomFlagStorage = mode != EFullSyncMode::Legacy,
                .TinySyncLog = mode == EFullSyncMode::TinySyncLog,
            })
        {
            Env.CreateBoxAndPool(1, 1);
            Env.Sim(TDuration::Seconds(30));
            const auto info = Env.GetGroupInfo(Env.GetGroups().front());
            const auto disk = info->GetVDiskId(0);
            Service = info->GetActorId(0);
            const ui32 requesterNode = info->GetActorId(6).NodeId();
            const bool requesterEnabled = mode != EFullSyncMode::RequesterDisabled && mode != EFullSyncMode::BothDisabled;
            const bool providerEnabled = mode != EFullSyncMode::ProviderDisabled && mode != EFullSyncMode::BothDisabled;
            Env.Runtime->GetNode(requesterNode)->AppData->FeatureFlags.SetEnableVDiskFullSyncReadAfter(requesterEnabled);
            Env.Runtime->GetNode(Service.NodeId())->AppData->FeatureFlags.SetEnableVDiskFullSyncReadAfter(providerEnabled);
            auto sync = TakeIncremental(requesterNode);
            Job = sync->Sender;
            InitialSyncState = SyncStateFromSyncState(sync->Get<TEvBlobStorage::TEvVSync>()->Record.GetSyncState());
            Env.WithQueueId(disk, NKikimrBlobStorage::PutTabletLog, [&](const TActorId& queue) {
                for (ui64 tablet = 1; tablet <= 32; ++tablet) {
                    const auto res = Env.SyncQuery<TEvBlobStorage::TEvVBlockResult, TEvBlobStorage::TEvVBlock>(
                        queue, tablet, 1, disk, TInstant::Max());
                    UNIT_ASSERT_VALUES_EQUAL(res->Record.GetStatus(), NKikimrProto::OK);
                }
            });
            // An obsolete peer incarnation makes the ordinary sync job enter full recovery.
            sync->Get<TEvBlobStorage::TEvVSync>()->Record.MutableSyncState()->SetGuid(0);
            Env.Runtime->Send(std::move(sync), Service.NodeId());

            auto open = Take(Service.NodeId(), "full sync open", [&](IEventHandle& ev) {
                return ev.GetTypeRewrite() == TEvBlobStorage::EvVSyncFull && ev.Sender == Job && ev.Recipient == Service;
            });
            Session = open->InterconnectSession;
            UNIT_ASSERT(Session);
            auto& record = open->Get<TEvBlobStorage::TEvVSyncFull>()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetCookie(), 0);
            UNIT_ASSERT(record.GetSessionAction() == NKikimrBlobStorage::FullSyncOpen);
            UNIT_ASSERT(record.GetSessionAttempt());
            UNIT_ASSERT_VALUES_EQUAL(record.GetSupportsReadAfter(), requesterEnabled);
            OpeningRequest = record;
            if (mode == EFullSyncMode::RequesterWithoutReadAfter) {
                record.ClearSupportsReadAfter();
            }
            if (mode == EFullSyncMode::OlderPeer) {
                record.ClearSessionAttempt();
                record.ClearSessionAction();
                record.ClearLostDataRecovery();
            }
            Env.Runtime->Send(std::move(open), Service.NodeId());
        }

        // Hold one speculative request while adding records that must be returned in a later fragment.
        std::unique_ptr<IEventHandle> HoldTailReadWhileWritingBlocks(ui64 first, ui64 count) {
            const auto provider = VDiskIDFromVDiskID(OpeningRequest.GetTargetVDiskID());
            std::unique_ptr<IEventHandle> read;
            Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
                if (!read && node == Service.NodeId() && ev->GetTypeRewrite() == TEvBlobStorage::EvVSync &&
                        ev->Sender == Job && ev->Get<TEvBlobStorage::TEvVSync>()->Record.HasReadAfter()) {
                    read = std::move(ev);
                    return false;
                }
                return true;
            };
            Env.WithQueueId(provider, NKikimrBlobStorage::PutTabletLog, [&](const TActorId& queue) {
                for (ui64 tablet = first; tablet < first + count; ++tablet) {
                    const auto reply = Env.SyncQuery<TEvBlobStorage::TEvVBlockResult, TEvBlobStorage::TEvVBlock>(
                            queue, tablet, 1, provider, TInstant::Max());
                    UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrProto::OK);
                }
            });
            Env.Sim(TDuration::Seconds(2));
            Env.Runtime->FilterFunction = {};
            UNIT_ASSERT(read);
            return read;
        }

        std::unique_ptr<IEventHandle> TakeOffer() {
            return Take(Job.NodeId(), "session offer", [&](IEventHandle& ev) {
                return ev.GetTypeRewrite() == TEvBlobStorage::EvVSyncFullResult && ev.Recipient == Job &&
                    ev.Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.HasSessionOffer();
            });
        }

        std::unique_ptr<IEventHandle> TakeIncremental(ui32 requesterNode) {
            return Take(Service.NodeId(), "incremental sync request", [&](IEventHandle& ev) {
                return ev.GetTypeRewrite() == TEvBlobStorage::EvVSync && ev.Recipient == Service &&
                    ev.Sender.NodeId() == requesterNode;
            });
        }

        void CheckRequesterBlocks(std::initializer_list<ui64> tablets, ui32 generation) {
            const auto requester = VDiskIDFromVDiskID(OpeningRequest.GetSourceVDiskID());
            Env.WithQueueId(requester, NKikimrBlobStorage::GetFastRead, [&](TActorId queue) {
                for (ui64 tablet : tablets) {
                    const auto reply = Env.SyncQuery<TEvBlobStorage::TEvVGetBlockResult, TEvBlobStorage::TEvVGetBlock>(
                            queue, tablet, requester, TInstant::Max());
                    UNIT_ASSERT_VALUES_EQUAL_C(reply->Record.GetStatus(), NKikimrProto::OK, tablet);
                    UNIT_ASSERT_VALUES_EQUAL_C(reply->Record.GetGeneration(), generation, tablet);
                }
            });
        }

        std::unique_ptr<IEventHandle> DataPage(NKikimrBlobStorage::EFullSyncProtocol protocol, ui64 cookie = 0) {
            auto page = Take(Job.NodeId(), "full sync data page", [&](IEventHandle& ev) {
                if (ev.GetTypeRewrite() != TEvBlobStorage::EvVSyncFullResult || ev.Recipient != Job) {
                    return false;
                }
                const auto& record = ev.Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
                return !record.HasSessionOffer() && !record.HasSessionReady() && !record.HasLogChanged();
            });
            const auto& record = page->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT(record.GetProtocol() == protocol);
            UNIT_ASSERT_VALUES_EQUAL(record.GetCookie(), cookie);
            UNIT_ASSERT(cookie || !record.GetFinished());
            return page;
        }

        std::unique_ptr<IEventHandle> TakeContinuation(ui64 cookie) {
            auto req = Take(Service.NodeId(), "next full sync request", [&](IEventHandle& ev) {
                return ev.GetTypeRewrite() == TEvBlobStorage::EvVSyncFull && ev.Sender == Job && ev.Recipient == Service;
            });
            UNIT_ASSERT_VALUES_EQUAL(req->Get<TEvBlobStorage::TEvVSyncFull>()->Record.GetCookie(), cookie);
            return req;
        }

        TActorId PauseBetweenPages(ui64 cookie = 0) {
            auto page = DataPage(NKikimrBlobStorage::UnorderedData, cookie);
            UNIT_ASSERT(!page->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.GetFinished());
            const TActorId worker = page->Sender;
            Env.Runtime->Send(std::move(page), Job.NodeId());
            Continuation = TakeContinuation(cookie + 1);
            return worker;
        }

        void FinishFullSync(std::unique_ptr<IEventHandle> page) {
            Env.Runtime->Send(std::move(page), Job.NodeId());
            auto done = Take(Job.NodeId(), "sync job completion", [&](IEventHandle& ev) {
                return ev.GetTypeRewrite() == TEvBlobStorage::EvSyncJobDone && ev.Sender == Job;
            });
            UNIT_ASSERT_VALUES_EQUAL(done->Get<TEvSyncerJobDone>()->Task->GetCurrent().LastSyncStatus,
                NKikimrVDiskData::TSyncerVDiskEntry::SyncDone);
            Env.Runtime->Send(std::move(done), Job.NodeId());
        }

        void StopJob() {
            Env.Runtime->Send(IEventHandle::New(Job, {}, new TEvents::TEvPoisonPill), Job.NodeId());
        }

        void CheckReleased(TActorId worker, ERequesterStop stop) {
            UNIT_ASSERT(Env.Runtime->GetActor(worker));
            if (stop == ERequesterStop::NodeCrashed) {
                Env.StopNode(Job.NodeId());
            } else {
                StopJob();
            }
            Env.Sim(TDuration::MilliSeconds(100));
            UNIT_ASSERT(!Env.Runtime->GetActor(Job));
            UNIT_ASSERT_VALUES_EQUAL(bool(Env.Runtime->GetActor(Session)), stop == ERequesterStop::JobStopped);
            UNIT_ASSERT_C(!Env.Runtime->GetActor(worker), "Abandoned full sync still owns a Hull snapshot");
        }
    };

    Y_UNIT_TEST(FullSyncSnapshotReleasedBeforeFirstReply) {
        TFullSyncSnapshotTest t;
        const auto page = t.DataPage(NKikimrBlobStorage::UnorderedData);
        t.CheckReleased(page->Sender, ERequesterStop::JobStopped);
    }

    Y_UNIT_TEST(FullSyncTailRefreshesPeerSpaceWhileSnapshotIsHeld) {
        TFullSyncSnapshotTest t;
        auto page = t.DataPage(NKikimrBlobStorage::UnorderedData);
        const auto provider = VDiskIDFromVDiskID(t.OpeningRequest.GetTargetVDiskID());
        const auto requester = VDiskIDFromVDiskID(t.OpeningRequest.GetSourceVDiskID());
        const auto service = t.Env.GetGroupInfo(requester.GroupID.GetRawId())->GetActorId(requester);
        auto checkSpace = [&](ui64 tablet, bool red) {
            bool received = false;
            t.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
                if (node == t.Job.NodeId() && ev->GetRecipientRewrite() == t.Job &&
                        ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncResult) {
                    auto& record = ev->Get<TEvBlobStorage::TEvVSyncResult>()->Record;
                    UNIT_ASSERT(record.HasReadAfter());
                    record.SetStatusFlags(NKikimrBlobStorage::StatusIsValid |
                        (red ? NKikimrBlobStorage::StatusDiskSpaceRed : 0));
                    received = true;
                }
                return true;
            };
            t.Env.WithQueueId(provider, NKikimrBlobStorage::PutTabletLog, [&](const TActorId& queue) {
                const auto block = t.Env.SyncQuery<TEvBlobStorage::TEvVBlockResult, TEvBlobStorage::TEvVBlock>(
                    queue, tablet, 1, provider, TInstant::Max());
                UNIT_ASSERT_VALUES_EQUAL(block->Record.GetStatus(), NKikimrProto::OK);
            });
            t.Env.Sim(TDuration::Seconds(1));
            t.Env.Runtime->FilterFunction = {};
            UNIT_ASSERT(received);
            const auto status = t.Env.SyncQuery<TEvBlobStorage::TEvVStatusResult, TEvBlobStorage::TEvVStatus>(
                service, requester);
            UNIT_ASSERT_VALUES_EQUAL(status->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(bool(status->Record.GetStatusFlags() & NKikimrBlobStorage::StatusDiskSpaceRed), red);
        };
        checkSpace(10001, true);
        checkSpace(10002, false);
        t.FinishFullSync(std::move(page));
    }

    Y_UNIT_TEST(FullSyncSurvivesTrimmingDuringCopyAndReplay) {
        TFullSyncSnapshotTest t(EFullSyncMode::TinySyncLog);
        auto firstPage = t.DataPage(NKikimrBlobStorage::UnorderedData);
        const auto baseline = SyncStateFromSyncState(firstPage->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.GetSyncState());
        const auto provider = VDiskIDFromVDiskID(t.OpeningRequest.GetTargetVDiskID());
        const auto requester = VDiskIDFromVDiskID(t.OpeningRequest.GetSourceVDiskID());
        TSyncState staged = baseline;
        std::optional<TSyncState> horizon, committed, completed;
        std::unique_ptr<IEventHandle> firstReplay;
        TActorId nextJob;
        bool releaseReplay = false, resumed = false;
        t.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (node == t.Job.NodeId()) {
                if (ev->GetRecipientRewrite() == t.Job && ev->GetTypeRewrite() == NSyncer::TEvTailAppended::EventType) {
                    staged = ev->Get<NSyncer::TEvTailAppended>()->End;
                } else if (ev->GetRecipientRewrite() == t.Job && ev->GetTypeRewrite() == NSyncer::TEvTailFragment::EventType &&
                        !releaseReplay) {
                    UNIT_ASSERT(!firstReplay);
                    horizon = staged;
                    firstReplay = std::move(ev);
                    return false;
                } else if (ev->Sender == t.Job && ev->GetTypeRewrite() == TEvFullSyncTailCommitted::EventType) {
                    UNIT_ASSERT(!committed);
                    committed = ev->Get<TEvFullSyncTailCommitted>()->State.SyncState;
                } else if (ev->Sender == t.Job && ev->GetTypeRewrite() == TEvSyncerJobDone::EventType) {
                    const auto& state = ev->Get<TEvSyncerJobDone>()->Task->GetCurrent();
                    UNIT_ASSERT_VALUES_EQUAL(state.LastSyncStatus, NKikimrVDiskData::TSyncerVDiskEntry::SyncDone);
                    completed = state.SyncState;
                } else if (nextJob && !resumed && ev->GetRecipientRewrite() == nextJob &&
                        ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncResult) {
                    const auto status = ev->Get<TEvBlobStorage::TEvVSyncResult>()->Record.GetStatus();
                    UNIT_ASSERT(status == NKikimrProto::ALREADY || status == NKikimrProto::OK);
                    resumed = true;
                }
            } else if (node == t.Service.NodeId() && ev->Recipient == t.Service) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncFull) {
                    const auto& r = ev->Get<TEvBlobStorage::TEvVSyncFull>()->Record;
                    UNIT_ASSERT(r.GetSessionAction() != NKikimrBlobStorage::FullSyncOpen ||
                        VDiskIDFromVDiskID(r.GetSourceVDiskID()) != requester);
                } else if (completed && !nextJob && ev->GetTypeRewrite() == TEvBlobStorage::EvVSync) {
                    const auto& r = ev->Get<TEvBlobStorage::TEvVSync>()->Record;
                    if (VDiskIDFromVDiskID(r.GetSourceVDiskID()) == requester) {
                        UNIT_ASSERT(!r.HasReadAfter());
                        UNIT_ASSERT(SyncStateFromSyncState(r.GetSyncState()) == *completed);
                        nextJob = ev->Sender;
                    }
                }
            }
            return true;
        };
        auto advanceAndTrim = [&](ui64 tablet) {
            const auto before = staged;
            t.Env.WithQueueId(provider, NKikimrBlobStorage::PutTabletLog, [&](const TActorId& queue) {
                const auto block = t.Env.SyncQuery<TEvBlobStorage::TEvVBlockResult, TEvBlobStorage::TEvVBlock>(
                    queue, tablet, 1, provider, TInstant::Max());
                UNIT_ASSERT_VALUES_EQUAL(block->Record.GetStatus(), NKikimrProto::OK);
            });
            t.Env.Sim(TDuration::Seconds(1));
            UNIT_ASSERT(staged.Guid == before.Guid && staged.SyncedLsn > before.SyncedLsn);
            const auto cut = t.Env.SyncQuery<TEvBlobStorage::TEvVBaldSyncLogResult, TEvBlobStorage::TEvVBaldSyncLog>(
                t.Service, provider, false);
            UNIT_ASSERT_VALUES_EQUAL(cut->Record.GetStatus(), NKikimrProto::OK);
            t.Env.Sim(TDuration::Seconds(1));
            const auto status = t.Env.SyncQuery<TEvBlobStorage::TEvVStatusResult, TEvBlobStorage::TEvVStatus>(
                t.Service, provider);
            UNIT_ASSERT_VALUES_EQUAL(status->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_GT(status->Record.GetSyncLogStatus().GetLogStartLsn(), before.SyncedLsn + 1);
        };
        advanceAndTrim(10001);
        advanceAndTrim(10002);
        UNIT_ASSERT(!horizon);
        t.Env.Runtime->Send(std::move(firstPage), t.Job.NodeId());
        t.Env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(firstReplay && horizon && *horizon == staged);
        advanceAndTrim(10003);
        UNIT_ASSERT(!committed);
        releaseReplay = true;
        t.Env.Runtime->Send(std::move(firstReplay), t.Job.NodeId());
        t.Env.Sim(TDuration::Minutes(1));
        t.Env.Runtime->FilterFunction = {};
        UNIT_ASSERT(committed && *committed == *horizon);
        UNIT_ASSERT(completed && completed->SyncedLsn > horizon->SyncedLsn);
        UNIT_ASSERT(resumed);
        t.CheckRequesterBlocks({10001, 10002, 10003}, 1);
    }

    void TestFullSyncWithoutReadAfter(EFullSyncMode mode) {
        TFullSyncSnapshotTest t(mode);
        auto offer = t.TakeOffer();
        auto& record = offer->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetSupportsReadAfter(), mode == EFullSyncMode::Negotiated);
        // An older provider can offer a paged session without advertising speculative reads.
        if (mode == EFullSyncMode::Negotiated) {
            record.ClearSupportsReadAfter();
        }
        t.Env.Runtime->Send(std::move(offer), t.Job.NodeId());
        bool paged = false, done = false;
        t.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (node == t.Service.NodeId() && ev->Sender == t.Job) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvVSync) {
                    UNIT_ASSERT(!ev->Get<TEvBlobStorage::TEvVSync>()->Record.HasReadAfter());
                } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncFull) {
                    const auto& r = ev->Get<TEvBlobStorage::TEvVSyncFull>()->Record;
                    UNIT_ASSERT(r.GetSessionAction() != NKikimrBlobStorage::FullSyncWaitForLog);
                    paged |= r.GetCookie() != 0;
                }
            } else if (node == t.Job.NodeId()) {
                if (ev->GetRecipientRewrite() == t.Job && ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncFullResult) {
                    UNIT_ASSERT(!ev->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.HasSessionReady());
                } else if (ev->Sender == t.Job && ev->GetTypeRewrite() == TEvSyncerJobDone::EventType) {
                    UNIT_ASSERT_VALUES_EQUAL(ev->Get<TEvSyncerJobDone>()->Task->GetCurrent().LastSyncStatus,
                        NKikimrVDiskData::TSyncerVDiskEntry::SyncDone);
                    done = true;
                }
            }
            return true;
        };
        t.Env.Sim(TDuration::Seconds(2));
        t.Env.Runtime->FilterFunction = {};
        UNIT_ASSERT(paged && done);
    }

    Y_UNIT_TEST(FullSyncSerialUnlessBothEndpointsEnableReadAfter) {
        TestFullSyncWithoutReadAfter(EFullSyncMode::BothDisabled);
        TestFullSyncWithoutReadAfter(EFullSyncMode::RequesterDisabled);
        TestFullSyncWithoutReadAfter(EFullSyncMode::ProviderDisabled);
    }

    Y_UNIT_TEST(FullSyncSerialWithOlderRequester) {
        TestFullSyncWithoutReadAfter(EFullSyncMode::RequesterWithoutReadAfter);
    }

    Y_UNIT_TEST(FullSyncSerialWithOlderProvider) {
        TestFullSyncWithoutReadAfter(EFullSyncMode::Negotiated);
    }

    Y_UNIT_TEST(FullSyncSnapshotReleasedBetweenPages) {
        TFullSyncSnapshotTest t;
        const auto worker = t.PauseBetweenPages();
        t.CheckReleased(worker, ERequesterStop::JobStopped);
        // A page queued at the VDisk front can reach the handler after the direct close.
        t.Env.Runtime->Send(std::move(t.Continuation), t.Service.NodeId());
        auto reply = t.Take(t.Service.NodeId(), "reply to page after close", [&](IEventHandle& ev) {
            return ev.Type == TEvBlobStorage::EvVSyncFullResult && ev.Recipient == t.Job;
        });
        UNIT_ASSERT_VALUES_EQUAL(reply->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.GetStatus(),
            NKikimrProto::ERROR);
    }

    void TestFullSyncSnapshotReleasedWhileLocalWriteCompletionStalls(EFullSyncMode mode) {
        TFullSyncSnapshotTest t;
        auto offer = t.TakeOffer();
        const auto handler = offer->Sender;
        const auto transport = offer->InterconnectSession;
        const bool readAfter = mode == EFullSyncMode::ReadAfter;
        if (!readAfter) {
            // A peer without ReadAfter reports the expiry when the next page arrives.
            offer->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.ClearSupportsReadAfter();
        }
        t.Env.Runtime->Send(std::move(offer), t.Job.NodeId());

        auto page = t.DataPage(NKikimrBlobStorage::UnorderedData);
        const auto worker = page->Sender;
        const auto& pageRecord = page->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
        const auto snapshotState = SyncStateFromSyncState(pageRecord.GetSyncState());
        UNIT_ASSERT(snapshotState != t.InitialSyncState);
        t.Env.Runtime->Send(std::move(page), t.Job.NodeId());
        auto localResult = t.Take(t.Job.NodeId(), "full sync local write result", [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvBlobStorage::EvLocalSyncDataResult && ev.GetRecipientRewrite() == t.Job;
        });
        UNIT_ASSERT_VALUES_EQUAL(localResult->Get<TEvLocalSyncDataResult>()->Status, NKikimrProto::OK);
        UNIT_ASSERT(t.Env.Runtime->GetActor(worker));

        ui32 expiredWatches = 0;
        if (readAfter) {
            t.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
                if (node == t.Job.NodeId() && ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncFullResult &&
                        ev->Sender == handler && ev->GetRecipientRewrite() == t.Job) {
                    const auto& record = ev->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
                    if (record.HasLogChanged() && record.GetStatus() == NKikimrProto::ERROR) {
                        UNIT_ASSERT_VALUES_EQUAL(record.GetLogChanged(), t.OpeningRequest.GetSessionAttempt());
                        UNIT_ASSERT_VALUES_EQUAL(ev->InterconnectSession, transport);
                        ++expiredWatches;
                    }
                }
                return true;
            };
        }
        t.Env.Sim(TDuration::Minutes(11));
        t.Env.Runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(expiredWatches, readAfter ? 1u : 0u);
        UNIT_ASSERT(t.Env.Runtime->GetActor(t.Job));
        UNIT_ASSERT(t.Env.Runtime->GetActor(t.Session));
        UNIT_ASSERT_C(!t.Env.Runtime->GetActor(worker), "Idle full sync still owns a Hull snapshot");

        t.Env.Runtime->Send(std::move(localResult), t.Job.NodeId());
        if (!readAfter) {
            auto next = t.TakeContinuation(1);
            const auto& request = next->Get<TEvBlobStorage::TEvVSyncFull>()->Record;
            const ui64 pageCookie = request.GetCookie();
            const ui64 eventCookie = next->Cookie;
            UNIT_ASSERT_VALUES_EQUAL(request.GetSessionAttempt(), t.OpeningRequest.GetSessionAttempt());
            UNIT_ASSERT_VALUES_EQUAL(next->InterconnectSession, t.Session);
            UNIT_ASSERT(SyncStateFromSyncState(request.GetSyncState()) == snapshotState);
            t.Env.Runtime->Send(std::move(next), t.Service.NodeId());
            auto reply = t.Take(t.Job.NodeId(), "full sync retry reply", [&](IEventHandle& ev) {
                return ev.GetTypeRewrite() == TEvBlobStorage::EvVSyncFullResult && ev.Recipient == t.Job &&
                    !ev.Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.HasLogChanged();
            });
            const auto& record = reply->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
            UNIT_ASSERT_VALUES_EQUAL(reply->Sender, handler);
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::ERROR);
            UNIT_ASSERT_VALUES_EQUAL(record.GetCookie(), pageCookie);
            UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, eventCookie);
            UNIT_ASSERT(record.GetData().empty());
            t.Env.Runtime->Send(std::move(reply), t.Job.NodeId());
        }

        auto done = t.Take(t.Job.NodeId(), "sync job completion after idle expiry", [&](IEventHandle& ev) {
            UNIT_ASSERT_C(!readAfter || ev.Type != TEvBlobStorage::EvVSyncFull || ev.Sender != t.Job ||
                ev.Recipient != t.Service, "The job requested another page after its tail watch expired");
            return ev.GetTypeRewrite() == TEvBlobStorage::EvSyncJobDone && ev.Sender == t.Job;
        });
        const auto& task = *done->Get<TEvSyncerJobDone>()->Task;
        UNIT_ASSERT_VALUES_EQUAL(task.GetCurrent().LastSyncStatus, NKikimrVDiskData::TSyncerVDiskEntry::Error);
        UNIT_ASSERT(task.GetCurrent().SyncState == t.InitialSyncState);
        UNIT_ASSERT(!task.NeedCommit());
        t.Env.Runtime->Send(std::move(done), t.Job.NodeId());
    }

    Y_UNIT_TEST(FullSyncSnapshotReleasedWhileLocalWriteCompletionStalls) {
        TestFullSyncSnapshotReleasedWhileLocalWriteCompletionStalls(EFullSyncMode::Negotiated);
    }

    Y_UNIT_TEST(FullSyncTailWatchExpiresWhileBaselineWriteCompletionStalls) {
        TestFullSyncSnapshotReleasedWhileLocalWriteCompletionStalls(EFullSyncMode::ReadAfter);
    }

    Y_UNIT_TEST(FullSyncSnapshotReleasedOnPeerCrash) {
        TFullSyncSnapshotTest t;
        t.CheckReleased(t.PauseBetweenPages(), ERequesterStop::NodeCrashed);
    }

    Y_UNIT_TEST(FullSyncSnapshotOlderPeerReleasesOnCrash) {
        TFullSyncSnapshotTest t(EFullSyncMode::OlderPeer);
        t.CheckReleased(t.PauseBetweenPages(), ERequesterStop::NodeCrashed);
    }

    Y_UNIT_TEST(FullSyncSnapshotKeepsOfferedProtocolAfterControlChange) {
        TFullSyncSnapshotTest t;
        auto offer = t.TakeOffer();
        t.Env.SetIcbControl(t.Service.NodeId(), "VDiskControls.EnablePhantomFlagStorage", false);
        t.Env.Runtime->Send(std::move(offer), t.Job.NodeId());
        t.FinishFullSync(t.DataPage(NKikimrBlobStorage::UnorderedData));
    }

    Y_UNIT_TEST(FullSyncAccountsForHandshakeTraffic) {
        TFullSyncSnapshotTest t;
        const auto counters = GetFullSyncVDiskCounters(t.Env, t.Job, "vdisks_extended", "syncer");
        const auto sentMessages = counters->FindCounter("SyncerVSyncFullMessagesSent");
        const auto sentBytes = counters->FindCounter("SyncerVSyncFullBytesSent");
        const auto receivedBytes = counters->FindCounter("SyncerVSyncFullBytesReceived");
        UNIT_ASSERT(sentMessages && sentBytes && receivedBytes);

        auto offer = t.TakeOffer();
        const auto handler = offer->Sender;
        const auto beforeMessages = sentMessages->Val();
        const auto beforeSentBytes = sentBytes->Val();
        const auto beforeReceivedBytes = receivedBytes->Val();
        const auto offerBytes = offer->Get<TEvBlobStorage::TEvVSyncFullResult>()->GetCachedByteSize();
        auto takeControl = [&](NKikimrBlobStorage::EFullSyncSessionAction action) {
            return t.Take(t.Service.NodeId(), "full sync session control", [&](IEventHandle& ev) {
                return ev.GetTypeRewrite() == TEvBlobStorage::EvVSyncFull && ev.Sender == t.Job &&
                    ev.Recipient == handler && ev.Get<TEvBlobStorage::TEvVSyncFull>()->Record.GetSessionAction() == action;
            });
        };
        t.Env.Runtime->Send(std::move(offer), t.Job.NodeId());
        const auto accept = takeControl(NKikimrBlobStorage::FullSyncAccept);
        const auto acceptBytes = accept->Get<TEvBlobStorage::TEvVSyncFull>()->GetCachedByteSize();
        UNIT_ASSERT_VALUES_EQUAL(sentMessages->Val(), beforeMessages + 1);
        UNIT_ASSERT_VALUES_EQUAL(sentBytes->Val(), beforeSentBytes + acceptBytes);
        UNIT_ASSERT_VALUES_EQUAL(receivedBytes->Val(), beforeReceivedBytes + offerBytes);

        t.StopJob();
        auto close = takeControl(NKikimrBlobStorage::FullSyncClose);
        const auto closeBytes = close->Get<TEvBlobStorage::TEvVSyncFull>()->GetCachedByteSize();
        UNIT_ASSERT_VALUES_EQUAL(sentMessages->Val(), beforeMessages + 2);
        UNIT_ASSERT_VALUES_EQUAL(sentBytes->Val(), beforeSentBytes + acceptBytes + closeBytes);
        UNIT_ASSERT_VALUES_EQUAL(receivedBytes->Val(), beforeReceivedBytes + offerBytes);
        t.Env.Runtime->Send(std::move(close), t.Service.NodeId());
    }

    Y_UNIT_TEST(FullSyncStagesTailBeforeBaselineAndCommitsAfterReplay) {
        TFullSyncSnapshotTest t;
        auto page = t.DataPage(NKikimrBlobStorage::UnorderedData);
        const auto baseline = SyncStateFromSyncState(page->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.GetSyncState());
        const auto provider = VDiskIDFromVDiskID(t.OpeningRequest.GetTargetVDiskID());
        constexpr ui64 tablet = 1001;
        auto containsBlock = [&](const TString& data) {
            bool found = false;
            auto ignore = [](const auto*) {};
            auto block = [&](const auto* record) { found |= record->TabletId == tablet; };
            NSyncLog::TFragmentReader(data).ForEach(ignore, block, ignore, block);
            return found;
        };
        bool fullResumed = false, applied = false, committed = false;
        std::optional<TSyncState> staged;
        t.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (node != t.Job.NodeId()) {
                return true;
            }
            if (ev->GetTypeRewrite() == NSyncer::TEvTailAppend::EventType && ev->Sender == t.Job) {
                const auto& fragment = *ev->Get<NSyncer::TEvTailAppend>();
                if (!fragment.Data.empty() && containsBlock(fragment.Data)) {
                    UNIT_ASSERT(!fullResumed);
                    staged = fragment.End;
                }
            } else if (ev->GetTypeRewrite() == TEvLocalSyncData::EventType) {
                const auto& msg = *ev->Get<TEvLocalSyncData>();
                if (msg.VDiskID == provider && containsBlock(msg.Data)) {
                    UNIT_ASSERT(fullResumed && staged);
                    UNIT_ASSERT(msg.SyncState != *staged);
                    applied = true;
                }
            } else if (ev->GetTypeRewrite() == TEvSyncerCommit::EventType && ev->Sender == t.Job) {
                UNIT_ASSERT(applied && staged);
                const auto cursor = SyncStateFromSyncState(ev->Get<TEvSyncerCommit>()->VDiskEntry.GetSyncState());
                UNIT_ASSERT(cursor.Guid == staged->Guid && cursor.SyncedLsn >= staged->SyncedLsn);
                committed = true;
            }
            return true;
        };
        t.Env.WithQueueId(provider, NKikimrBlobStorage::PutTabletLog, [&](const TActorId& queue) {
            const auto response = t.Env.SyncQuery<TEvBlobStorage::TEvVBlockResult, TEvBlobStorage::TEvVBlock>(
                    queue, tablet, 1, provider, TInstant::Max());
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::OK);
        });
        t.Env.Sim(TDuration::Seconds(2));
        UNIT_ASSERT(staged && staged->Guid == baseline.Guid && staged->SyncedLsn > baseline.SyncedLsn);
        UNIT_ASSERT(!applied && !committed);
        fullResumed = true;
        t.Env.Runtime->Send(std::move(page), t.Job.NodeId());
        t.Env.Sim(TDuration::Seconds(2));
        t.Env.Runtime->FilterFunction = {};
        UNIT_ASSERT(applied && committed);
    }

    Y_UNIT_TEST(FullSyncTailCutterWaitsForEarlierRecords) {
        TFullSyncSnapshotTest t(EFullSyncMode::Negotiated, /*cutterChunkSize=*/1);
        auto page = t.DataPage(NKikimrBlobStorage::UnorderedData);
        constexpr ui64 first = 1001, count = 8;
        auto read = t.HoldTailReadWhileWritingBlocks(first, count);
        t.Env.Runtime->Send(std::move(read), t.Service.NodeId());
        t.Env.Sim(TDuration::Seconds(1));
        std::vector<ui64> expected, submitted;
        std::unique_ptr<IEventHandle> firstWrite;
        TActorId cutter;
        auto collect = [&](const TString& data) {
            std::vector<ui64> ids;
            auto ignore = [](const auto*) {};
            auto block = [&](const auto* record) {
                if (record->TabletId >= first && record->TabletId < first + count) {
                    ids.push_back(record->TabletId);
                }
            };
            NSyncLog::TFragmentReader(data).ForEach(ignore, block, ignore, block);
            return ids;
        };
        t.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (node != t.Job.NodeId()) {
                return true;
            }
            if (expected.empty() && ev->GetTypeRewrite() == NSyncer::TEvTailFragment::EventType && ev->Recipient == t.Job) {
                auto ids = collect(ev->Get<NSyncer::TEvTailFragment>()->Data);
                if (ids.size() >= 2) {
                    expected = std::move(ids);
                }
            } else if (!expected.empty() && ev->GetTypeRewrite() == TEvLocalSyncData::EventType &&
                    (!cutter || ev->Sender == cutter) && ev->Get<TEvLocalSyncData>()->VDiskID ==
                    VDiskIDFromVDiskID(t.OpeningRequest.GetTargetVDiskID())) {
                const auto ids = collect(ev->Get<TEvLocalSyncData>()->Data);
                if (!ids.empty()) {
                    UNIT_ASSERT_VALUES_EQUAL(ids.size(), 1);
                    submitted.push_back(ids.front());
                    if (!cutter) {
                        cutter = ev->Sender;
                        firstWrite = std::move(ev);
                        return false;
                    }
                }
            }
            return true;
        };
        t.Env.Runtime->Send(std::move(page), t.Job.NodeId());
        t.Env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(firstWrite && expected.size() >= 2);
        UNIT_ASSERT_VALUES_EQUAL(submitted.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(submitted.front(), expected.front());
        // Reject the first write. The remaining records in this fragment must never reach Hull.
        t.Env.Runtime->Send(IEventHandle::New(cutter, firstWrite->Recipient,
                NActors::NewEvent<TEvLocalSyncDataResult>(NKikimrProto::OUT_OF_SPACE, t.Env.Runtime->GetClock(), nullptr, nullptr)),
                t.Job.NodeId());
        t.Env.Sim(TDuration::Seconds(1));
        t.Env.Runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(submitted.size(), 1);
        UNIT_ASSERT(!t.Env.Runtime->GetActor(t.Job));
    }

    Y_UNIT_TEST(FullSyncAcknowledgesDurableProgressWhileStagingAhead) {
        TFullSyncSnapshotTest t;
        auto page = t.DataPage(NKikimrBlobStorage::UnorderedData);
        auto first = t.HoldTailReadWhileWritingBlocks(1001, 1);
        UNIT_ASSERT(!first->Get<TEvBlobStorage::TEvVSync>()->Record.GetConfirmSyncState());
        t.Env.Runtime->Send(std::move(page), t.Job.NodeId());
        auto commit = t.Take(t.Job.NodeId(), "cutover checkpoint", [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvSyncerCommit::EventType && ev.Sender == t.Job;
        });
        const auto checkpoint = SyncStateFromSyncState(commit->Get<TEvSyncerCommit>()->VDiskEntry.GetSyncState());
        const auto committer = commit->Recipient;
        t.Env.Runtime->Send(std::move(commit), t.Job.NodeId());
        t.Env.Sim(TDuration::Seconds(1));

        // Keep the first incremental write's reply outstanding while a second fragment is read.
        t.Env.Runtime->Send(std::move(first), t.Service.NodeId());
        const auto provider = VDiskIDFromVDiskID(t.OpeningRequest.GetTargetVDiskID());
        auto write = t.Take(t.Job.NodeId(), "first incremental write", [&](IEventHandle& ev) {
            if (ev.GetTypeRewrite() != TEvLocalSyncData::EventType) {
                return false;
            }
            const auto& msg = *ev.Get<TEvLocalSyncData>();
            return msg.VDiskID == provider && msg.SyncState.SyncedLsn > checkpoint.SyncedLsn;
        });
        const auto firstEnd = write->Get<TEvLocalSyncData>()->SyncState;
        t.Env.Runtime->Send(std::move(write), t.Job.NodeId());
        auto firstWrite = t.Take(t.Job.NodeId(), "first incremental write reply", [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvLocalSyncDataResult::EventType && ev.Recipient == t.Job;
        });
        auto second = t.HoldTailReadWhileWritingBlocks(1002, 1);
        const auto requester = VDiskIDFromVDiskID(t.OpeningRequest.GetSourceVDiskID());
        const auto info = t.Env.GetGroupInfo(t.Env.GetGroups().front());
        const ui32 order = info->GetOrderNumber(requester);
        auto checkAck = [&](std::unique_ptr<IEventHandle> request, const TSyncState& expected) {
            const auto& r = request->Get<TEvBlobStorage::TEvVSync>()->Record;
            UNIT_ASSERT(r.GetConfirmSyncState() && SyncStateFromSyncState(r.GetSyncState()) == expected);
            UNIT_ASSERT_GT(r.GetReadAfter().GetSyncedLsn(), expected.SyncedLsn);
            t.Env.Runtime->Send(std::move(request), t.Service.NodeId());
            auto ack = t.Take(t.Service.NodeId(), "provider acknowledgement", [&](IEventHandle& ev) {
                return ev.GetTypeRewrite() == NSyncLog::TEvSyncLogUpdateNeighbourSyncedLsn::EventType &&
                        ev.Get<NSyncLog::TEvSyncLogUpdateNeighbourSyncedLsn>()->OrderNumber == order;
            });
            UNIT_ASSERT_VALUES_EQUAL(ack->Get<NSyncLog::TEvSyncLogUpdateNeighbourSyncedLsn>()->SyncedLsn, expected.SyncedLsn);
            t.Env.Runtime->Send(std::move(ack), t.Service.NodeId());
        };
        checkAck(std::move(second), checkpoint);
        t.Env.Runtime->Send(std::move(firstWrite), t.Job.NodeId());
        auto committed = t.Take(t.Job.NodeId(), "next durable checkpoint", [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvSyncerCommitDone::EventType && ev.Recipient == t.Job;
        });
        // The reader continues staging while the checkpoint is outstanding.
        checkAck(t.HoldTailReadWhileWritingBlocks(1003, 1), checkpoint);
        t.Env.Runtime->Send(std::move(committed), t.Job.NodeId());

        // Block the second write; the provider can now acknowledge the first fragment.
        t.Take(t.Job.NodeId(), "next incremental write", [&](IEventHandle& ev) {
            if (ev.GetTypeRewrite() != TEvLocalSyncData::EventType) {
                return false;
            }
            const auto& msg = *ev.Get<TEvLocalSyncData>();
            return msg.VDiskID == provider && msg.SyncState.SyncedLsn > firstEnd.SyncedLsn;
        });
        checkAck(t.HoldTailReadWhileWritingBlocks(1004, 1), firstEnd);

        // Cutting older LocalSyncData cannot lose the cursor recorded in this subsequent entry point.
        auto edge = t.Env.Runtime->AllocateEdgeActor(t.Job.NodeId());
        t.Env.Runtime->Send(IEventHandle::New(committer, edge, NActors::NewEvent<TEvSyncerCommit>()), t.Job.NodeId());
        auto log = t.Take(t.Job.NodeId(), "Syncer starting point", [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == NPDisk::TEvLog::EventType && ev.Sender == committer &&
                    ev.Get<NPDisk::TEvLog>()->Signature.GetUnmasked() == TLogSignature::SignatureSyncerState;
        });
        const auto& entry = *log->Get<NPDisk::TEvLog>();
        UNIT_ASSERT(entry.CommitRecord.IsStartingPoint);
        const auto data = TSyncerData::WithoutSignature(entry.Data.GetContiguousSpan());
        NKikimrVDiskData::TSyncerEntryPoint state;
        UNIT_ASSERT(state.ParseFromArray(data.GetData(), data.GetSize()));
        UNIT_ASSERT(SyncStateFromSyncState(state.GetEntries(info->GetOrderNumber(provider)).GetSyncState()) == firstEnd);
        t.Env.Runtime->Send(std::move(log), t.Job.NodeId());
        UNIT_ASSERT(t.Env.WaitForEdgeActorEvent<TEvSyncerCommitDone>(edge));
        t.Env.RestartNode(t.Job.NodeId());
        auto retry = t.TakeIncremental(t.Job.NodeId());
        const auto& resumed = retry->Get<TEvBlobStorage::TEvVSync>()->Record;
        UNIT_ASSERT(!resumed.HasReadAfter() && SyncStateFromSyncState(resumed.GetSyncState()) == firstEnd);
        t.Env.Runtime->Send(std::move(retry), t.Service.NodeId());
    }

    Y_UNIT_TEST(FullSyncTailFailureAfterCheckpointRetriesIncrementally) {
        TFullSyncSnapshotTest t;
        auto page = t.DataPage(NKikimrBlobStorage::UnorderedData);
        const auto baseline = SyncStateFromSyncState(page->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.GetSyncState());
        auto read = t.HoldTailReadWhileWritingBlocks(1001, 1);
        t.Env.Runtime->Send(std::move(page), t.Job.NodeId());
        auto request = t.Take(t.Job.NodeId(), "cutover checkpoint", [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvSyncerCommit::EventType && ev.Sender == t.Job;
        });
        const auto checkpoint = SyncStateFromSyncState(request->Get<TEvSyncerCommit>()->VDiskEntry.GetSyncState());
        UNIT_ASSERT(checkpoint.Guid == baseline.Guid && checkpoint.SyncedLsn >= baseline.SyncedLsn);
        t.Env.Runtime->Send(std::move(request), t.Job.NodeId());
        auto commit = t.Take(t.Job.NodeId(), "durable cutover", [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvSyncerCommitDone::EventType && ev.Recipient == t.Job;
        });
        ui32 releases = 0, startupCompletions = 0;
        t.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (node == t.Job.NodeId() && ev->Sender == t.Job) {
                releases += ev->GetTypeRewrite() == TEvBlobStorage::EvReleaseSyncToken;
                startupCompletions += ev->GetTypeRewrite() == TEvFullSyncTailCommitted::EventType;
            }
            return true;
        };
        t.Env.Runtime->Send(std::move(commit), t.Job.NodeId());
        // The outstanding read keeps handoff open after the full recovery has released its broker slots.
        t.Env.Sim(TDuration::MilliSeconds(100));
        t.Env.Runtime->FilterFunction = {};
        UNIT_ASSERT(t.Env.Runtime->GetActor(t.Job));
        UNIT_ASSERT_VALUES_EQUAL(releases, 1);
        UNIT_ASSERT_VALUES_EQUAL(startupCompletions, 1);
        t.Env.Runtime->Send(std::move(read), t.Service.NodeId());
        auto result = t.Take(t.Job.NodeId(), "post-cutover tail result", [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvBlobStorage::EvVSyncResult && ev.Recipient == t.Job;
        });
        result->Get<TEvBlobStorage::TEvVSyncResult>()->Record.SetStatus(NKikimrProto::ERROR);
        t.Env.Runtime->Send(std::move(result), t.Job.NodeId());
        auto next = t.Take(t.Service.NodeId(), "first request from replacement job", [&](IEventHandle& ev) {
            const auto type = ev.GetTypeRewrite();
            return (type == TEvBlobStorage::EvVSync || type == TEvBlobStorage::EvVSyncFull) &&
                    ev.Recipient == t.Service && ev.Sender.NodeId() == t.Job.NodeId() && ev.Sender != t.Job;
        });
        UNIT_ASSERT(next->GetTypeRewrite() == TEvBlobStorage::EvVSync);
        const auto& record = next->Get<TEvBlobStorage::TEvVSync>()->Record;
        UNIT_ASSERT(!record.HasReadAfter());
        UNIT_ASSERT(SyncStateFromSyncState(record.GetSyncState()) == checkpoint);
        t.Env.Runtime->Send(std::move(next), t.Service.NodeId());
    }

    Y_UNIT_TEST(FullSyncSnapshotClosedBeforeReservationReply) {
        TFullSyncSnapshotTest t;
        auto offer = t.TakeOffer();
        const auto handler = offer->Sender;
        const ui64 cookie = offer->Cookie;
        t.Env.Runtime->Send(std::move(offer), t.Job.NodeId());
        auto reserved = t.Take(t.Service.NodeId(), "full sync reservation reply", [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvBlobStorage::EvSyncLogReserveFullSyncResult &&
                ev.Recipient == handler && ev.Cookie == cookie;
        });
        UNIT_ASSERT(reserved->Get<NSyncLog::TEvSyncLogReserveFullSyncResult>()->Reserved);

        t.StopJob();
        auto canceled = t.Take(t.Service.NodeId(), "canceled reservation", [&](IEventHandle& ev) {
            return ev.Type == TEvBlobStorage::EvVSyncFullResult && ev.Recipient == t.Job;
        });
        UNIT_ASSERT_VALUES_EQUAL(canceled->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.GetStatus(),
            NKikimrProto::ERROR);
        UNIT_ASSERT(!t.Env.Runtime->GetActor(t.Job));
        UNIT_ASSERT(t.Env.Runtime->GetActor(t.Session));

        t.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            UNIT_ASSERT_C(node != t.Service.NodeId() || ev->Type != TEvBlobStorage::EvVSyncFullResult ||
                ev->Recipient != t.Job, "A delayed reservation reply restarted the canceled scan");
            return true;
        };
        t.Env.Runtime->Send(std::move(reserved), t.Service.NodeId());
        t.Env.Sim(TDuration::Seconds(1));
        t.Env.Runtime->FilterFunction = {};
        t.Env.Runtime->Send(std::move(canceled), t.Service.NodeId());
    }

    Y_UNIT_TEST(FullSyncSnapshotOlderPeerReadOnlyRestart) {
        TFullSyncSnapshotTest t(EFullSyncMode::OlderPeer);
        const auto worker = t.PauseBetweenPages();
        const auto requester = VDiskIDFromVDiskID(t.OpeningRequest.GetSourceVDiskID());
        const auto info = t.Env.GetGroupInfo(requester.GroupID.GetRawId());
        const auto [node, pdisk, slot] = DecomposeVDiskServiceId(info->GetActorId(requester));
        t.Env.SetVDiskReadOnly(node, pdisk, slot, requester, true);
        t.Env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT(!t.Env.Runtime->GetActor(t.Job));
        UNIT_ASSERT(t.Env.Runtime->GetActor(worker));

        t.Env.Sim(TDuration::Minutes(11));
        UNIT_ASSERT(t.Env.Runtime->GetActor(t.Session));
        UNIT_ASSERT_VALUES_EQUAL(info->GroupGeneration,
            t.Env.GetGroupInfo(requester.GroupID.GetRawId())->GroupGeneration);
        UNIT_ASSERT(!t.Env.Runtime->GetActor(worker));
    }

    Y_UNIT_TEST(FullSyncSnapshotOlderPeerRescansAfterExpiry) {
        TFullSyncSnapshotTest t(EFullSyncMode::OlderPeer);
        const auto worker = t.PauseBetweenPages();
        const auto& request = t.Continuation->Get<TEvBlobStorage::TEvVSyncFull>()->Record;
        const auto originalState = SyncStateFromSyncState(request.GetSyncState());
        UNIT_ASSERT(originalState.SyncedLsn);
        UNIT_ASSERT_VALUES_EQUAL(request.GetStage(), NKikimrBlobStorage::Blocks);
        UNIT_ASSERT(request.GetBlockTabletFrom() > 1);
        auto waitForExpiry = [&](TActorId currentWorker) {
            t.Env.Sim(TDuration::Minutes(11));
            UNIT_ASSERT(!t.Env.Runtime->GetActor(currentWorker));
            UNIT_ASSERT(t.Env.Runtime->GetActor(t.Job));
        };
        const auto provider = VDiskIDFromVDiskID(t.OpeningRequest.GetTargetVDiskID());
        std::set<ui64> epochs;
        auto writeBlock = [&](ui32 generation) {
            t.Env.WithQueueId(provider, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
                const auto res = t.Env.SyncQuery<TEvBlobStorage::TEvVBlockResult, TEvBlobStorage::TEvVBlock>(
                    queue, 1, generation, provider, TInstant::Max());
                UNIT_ASSERT_VALUES_EQUAL(res->Record.GetStatus(), NKikimrProto::OK);
                epochs.insert(res->Record.GetRecoveryEpoch());
            });
        };
        waitForExpiry(worker);
        writeBlock(2);
        t.Env.Runtime->Send(std::move(t.Continuation), t.Service.NodeId());
        const auto firstReplacement = t.PauseBetweenPages(1);
        UNIT_ASSERT(firstReplacement != worker);
        const auto& secondRequest = t.Continuation->Get<TEvBlobStorage::TEvVSyncFull>()->Record;
        UNIT_ASSERT(SyncStateFromSyncState(secondRequest.GetSyncState()) == originalState);
        waitForExpiry(firstReplacement);
        writeBlock(3);
        t.Env.Runtime->Send(std::move(t.Continuation), t.Service.NodeId());
        auto page = t.DataPage(NKikimrBlobStorage::UnorderedData, 2);
        const auto replacement = page->Sender;
        UNIT_ASSERT(replacement != firstReplacement);
        bool foundUpdatedBlock = false;
        auto block = [&](const auto* record) {
            if (record->TabletId == 1 && record->Generation == 3) {
                foundUpdatedBlock = true;
            }
        };
        auto ignore = [](const auto*) {};
        const auto deadline = t.Env.Runtime->GetClock() + TDuration::Minutes(1);
        for (ui64 cookie = 3;; ++cookie) {
            const auto& record = page->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
            UNIT_ASSERT(page->Sender == replacement);
            UNIT_ASSERT(SyncStateFromSyncState(record.GetSyncState()) == originalState);
            NSyncLog::TFragmentReader(record.GetData()).ForEach(ignore, block, ignore, block);
            if (record.GetFinished()) {
                break;
            }
            UNIT_ASSERT(t.Env.Runtime->GetClock() < deadline);
            t.Env.Runtime->Send(std::move(page), t.Job.NodeId());
            t.Env.Runtime->Send(t.TakeContinuation(cookie), t.Service.NodeId());
            page = t.DataPage(NKikimrBlobStorage::UnorderedData, cookie);
        }
        UNIT_ASSERT_C(foundUpdatedBlock, "Replacement snapshot skipped the prefix delivered by the expired worker");
        writeBlock(4);
        UNIT_ASSERT_VALUES_EQUAL_C(epochs.size(), 3, "Every replacement snapshot must change the RecoveryEpoch");
        t.FinishFullSync(std::move(page));
        foundUpdatedBlock = false;
        auto next = t.TakeIncremental(t.Job.NodeId());
        const auto incrementalJob = next->Sender;
        UNIT_ASSERT(SyncStateFromSyncState(next->Get<TEvBlobStorage::TEvVSync>()->Record.GetSyncState()) == originalState);
        t.Env.Runtime->Send(std::move(next), t.Service.NodeId());
        auto done = t.Take(incrementalJob.NodeId(), "incremental sync completion", [&](IEventHandle& ev) {
            if (ev.GetTypeRewrite() == TEvBlobStorage::EvVSyncResult && ev.Recipient == incrementalJob) {
                const auto& record = ev.Get<TEvBlobStorage::TEvVSyncResult>()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                NSyncLog::TFragmentReader(record.GetData()).ForEach(ignore, block, ignore, block);
            }
            return ev.GetTypeRewrite() == TEvBlobStorage::EvSyncJobDone && ev.Sender == incrementalJob;
        });
        UNIT_ASSERT_C(foundUpdatedBlock, "Incremental sync skipped the block written after the original cutoff");
        const auto& state = done->Get<TEvSyncerJobDone>()->Task->GetCurrent();
        UNIT_ASSERT_VALUES_EQUAL(state.LastSyncStatus, NKikimrVDiskData::TSyncerVDiskEntry::SyncDone);
        UNIT_ASSERT(state.SyncState.SyncedLsn > originalState.SyncedLsn);
        t.Env.Runtime->Send(std::move(done), incrementalJob.NodeId());
    }

    Y_UNIT_TEST(FullSyncSnapshotOlderPeerRenewsIdleTimeout) {
        TFullSyncSnapshotTest t(EFullSyncMode::OlderPeer);
        const auto worker = t.PauseBetweenPages();
        t.Env.Sim(TDuration::Minutes(6));
        t.Env.Runtime->Send(std::move(t.Continuation), t.Service.NodeId());
        auto page = t.DataPage(NKikimrBlobStorage::UnorderedData, 1);
        UNIT_ASSERT(!page->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.GetFinished());
        t.Env.Sim(TDuration::Minutes(6));
        UNIT_ASSERT(t.Env.Runtime->GetActor(worker));
        t.FinishFullSync(std::move(page));
    }

    Y_UNIT_TEST(FullSyncSnapshotOlderPeerContinuesAtIdleTimeout) {
        TFullSyncSnapshotTest t(EFullSyncMode::OlderPeer);
        const auto worker = t.PauseBetweenPages();
        t.Env.Sim(TDuration::Minutes(9) + TDuration::Seconds(30));
        auto idle = t.Take(t.Service.NodeId(), "idle notification to full sync handler", [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvCheckFullSyncIdle::EventType && ev.Sender == worker &&
                ev.Recipient != worker;
        });

        t.Env.Runtime->Send(std::move(t.Continuation), t.Service.NodeId());
        auto page = t.DataPage(NKikimrBlobStorage::UnorderedData, 1);
        UNIT_ASSERT(page->Sender == worker);
        UNIT_ASSERT(!page->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.GetFinished());
        t.Env.Runtime->Send(std::move(idle), t.Service.NodeId());
        t.Env.Sim(TDuration::MilliSeconds(100));
        UNIT_ASSERT(t.Env.Runtime->GetActor(worker));
        t.FinishFullSync(std::move(page));
    }

    Y_UNIT_TEST(FullSyncSnapshotUnclaimedOffer) {
        TFullSyncSnapshotTest t;
        auto offer = t.TakeOffer();
        const TActorId handler = offer->Sender;
        t.StopJob();
        t.Env.Sim(TDuration::MilliSeconds(100));
        UNIT_ASSERT(!t.Env.Runtime->GetActor(t.Job));
        UNIT_ASSERT(t.Env.Runtime->GetActor(t.Session));
        // Deliver the tracked offer to its dead recipient through the real nondelivery path.
        t.Env.Runtime->Send(std::move(offer), t.Job.NodeId());
        auto unsub = t.Take(t.Service.NodeId(), "unsubscribe after undelivered offer", [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvents::TEvUnsubscribe::EventType &&
                ev.Sender == handler && ev.Recipient == t.Session;
        });
        t.Env.Runtime->Send(std::move(unsub), t.Service.NodeId());
    }

    Y_UNIT_TEST(FullSyncSnapshotLateCloseAfterReplacement) {
        TFullSyncSnapshotTest t;
        const TActorId oldWorker = t.PauseBetweenPages();
        const TActorId replacement = t.Env.Runtime->AllocateEdgeActor(t.Job.NodeId());
        auto send = [&](TActorId to, NKikimrBlobStorage::EFullSyncSessionAction action, ui64 cookie = 0) {
            auto req = std::make_unique<TEvBlobStorage::TEvVSyncFull>();
            req->Record = t.OpeningRequest;
            req->Record.ClearSupportsReadAfter();
            req->Record.SetSessionAction(action);
            req->Record.SetCookie(cookie);
            t.Env.Runtime->Send(IEventHandle::New(to, replacement, req.release()), replacement.NodeId());
        };
        auto reply = [&] {
            auto res = t.Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVSyncFullResult>(replacement, false,
                t.Env.Runtime->GetClock() + TDuration::Seconds(1));
            UNIT_ASSERT(res);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Record.GetStatus(), NKikimrProto::OK);
            return res;
        };

        // New syncer jobs can reuse the same attempt number on the same connection.
        send(t.Service, NKikimrBlobStorage::FullSyncOpen);
        const auto offer = reply();
        UNIT_ASSERT_VALUES_EQUAL(offer->Get()->Record.GetSessionOffer(), t.OpeningRequest.GetSessionAttempt());
        const TActorId handler = offer->Sender;
        send(handler, NKikimrBlobStorage::FullSyncAccept);
        const auto first = reply();
        UNIT_ASSERT(!first->Get()->Record.GetFinished());
        UNIT_ASSERT(first->Sender != oldWorker);
        t.StopJob();
        auto close = t.Take(t.Service.NodeId(), "close from replaced job", [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvBlobStorage::EvVSyncFull && ev.Sender == t.Job &&
                ev.Get<TEvBlobStorage::TEvVSyncFull>()->Record.GetSessionAction() == NKikimrBlobStorage::FullSyncClose;
        });
        t.Env.Runtime->Send(std::move(close), t.Service.NodeId());
        send(t.Service, NKikimrBlobStorage::FullSyncPage, 1);
        const auto next = reply();
        UNIT_ASSERT_VALUES_EQUAL(next->Sender, first->Sender);
        UNIT_ASSERT_VALUES_EQUAL(next->Get()->Record.GetCookie(), 1);
        UNIT_ASSERT(!t.Env.Runtime->GetActor(oldWorker));
        send(handler, NKikimrBlobStorage::FullSyncClose);
    }

    enum class EFullSyncRestart { Copy, Replay, BeforeCheckpoint, AfterCheckpoint };

    void TestFullSyncRequesterRestart(EFullSyncRestart point) {
        TFullSyncSnapshotTest t;
        auto page = t.DataPage(NKikimrBlobStorage::UnorderedData);
        const auto provider = VDiskIDFromVDiskID(t.OpeningRequest.GetTargetVDiskID());
        const auto baseline = SyncStateFromSyncState(page->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.GetSyncState());
        const ui32 requesterNode = t.Job.NodeId();
        std::optional<TSyncState> confirmed, staged, checkpoint;
        std::unique_ptr<IEventHandle> interrupted;
        bool replaying = false;
        t.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            const ui32 type = ev->GetTypeRewrite();
            if (node == t.Service.NodeId() && type == TEvBlobStorage::EvVSync && ev->Sender == t.Job) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSync>()->Record;
                UNIT_ASSERT(record.HasReadAfter());
                confirmed = SyncStateFromSyncState(record.GetSyncState());
            }
            if (node != requesterNode || interrupted) {
                return true;
            }
            if (type == NSyncer::TEvTailAppend::EventType && ev->Sender == t.Job) {
                const auto& append = *ev->Get<NSyncer::TEvTailAppend>();
                if (!append.Data.empty()) {
                    staged = append.End;
                }
            } else if (type == NSyncer::TEvTailFragment::EventType && ev->Recipient == t.Job) {
                replaying |= !ev->Get<NSyncer::TEvTailFragment>()->Data.empty();
            } else if (type == TEvSyncerCommit::EventType && ev->Sender == t.Job) {
                checkpoint = SyncStateFromSyncState(ev->Get<TEvSyncerCommit>()->VDiskEntry.GetSyncState());
            }
            if ((point == EFullSyncRestart::Replay && replaying &&
                        type == TEvLocalSyncDataResult::EventType && ev->Recipient == t.Job) ||
                    (point == EFullSyncRestart::BeforeCheckpoint && type == TEvSyncerCommit::EventType && ev->Sender == t.Job) ||
                    (point == EFullSyncRestart::AfterCheckpoint && type == TEvSyncerCommitDone::EventType && ev->Recipient == t.Job)) {
                interrupted = std::move(ev);
                return false;
            }
            return true;
        };
        t.Env.WithQueueId(provider, NKikimrBlobStorage::PutTabletLog, [&](const TActorId& queue) {
            const auto response = t.Env.SyncQuery<TEvBlobStorage::TEvVBlockResult, TEvBlobStorage::TEvVBlock>(
                    queue, 1001, 1, provider, TInstant::Max());
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::OK);
        });
        t.Env.Sim(TDuration::Seconds(2));
        UNIT_ASSERT(confirmed && staged && staged->Guid == baseline.Guid && staged->SyncedLsn > baseline.SyncedLsn);
        if (point != EFullSyncRestart::Copy) {
            t.Env.Runtime->Send(std::move(page), requesterNode);
            t.Env.Sim(TDuration::Seconds(2));
            UNIT_ASSERT(interrupted);
        }
        if (point == EFullSyncRestart::BeforeCheckpoint || point == EFullSyncRestart::AfterCheckpoint) {
            UNIT_ASSERT(checkpoint && checkpoint->Guid == staged->Guid && checkpoint->SyncedLsn >= staged->SyncedLsn);
        }
        t.Env.Runtime->FilterFunction = {};
        t.Env.RestartNode(requesterNode);

        auto retry = t.TakeIncremental(requesterNode);
        const auto& record = retry->Get<TEvBlobStorage::TEvVSync>()->Record;
        UNIT_ASSERT(!record.HasReadAfter());
        const auto expected = point == EFullSyncRestart::AfterCheckpoint ? *checkpoint : *confirmed;
        UNIT_ASSERT_VALUES_EQUAL(SyncStateFromSyncState(record.GetSyncState()).ToString(), expected.ToString());
        if (point == EFullSyncRestart::AfterCheckpoint) {
            t.CheckRequesterBlocks({1001}, 1);
        }
        const auto job = retry->Sender;
        t.Env.Runtime->Send(std::move(retry), t.Service.NodeId());
        auto done = t.Take(requesterNode, "successful recovery after a requester restart", [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvSyncerJobDone::EventType && ev.Sender == job;
        });
        const auto& state = done->Get<TEvSyncerJobDone>()->Task->GetCurrent();
        UNIT_ASSERT(NSyncer::TPeerSyncState::Good(state.LastSyncStatus));
        UNIT_ASSERT(state.SyncState.Guid == staged->Guid && state.SyncState.SyncedLsn >= staged->SyncedLsn);
        t.Env.Runtime->Send(std::move(done), requesterNode);
        t.CheckRequesterBlocks({1001}, 1);
    }

    Y_UNIT_TEST(FullSyncRequesterRestartDuringCopy) {
        TestFullSyncRequesterRestart(EFullSyncRestart::Copy);
    }

    Y_UNIT_TEST(FullSyncRequesterRestartDuringReplay) {
        TestFullSyncRequesterRestart(EFullSyncRestart::Replay);
    }

    Y_UNIT_TEST(FullSyncRequesterRestartBeforeCheckpoint) {
        TestFullSyncRequesterRestart(EFullSyncRestart::BeforeCheckpoint);
    }

    Y_UNIT_TEST(FullSyncRequesterRestartAfterCheckpoint) {
        TestFullSyncRequesterRestart(EFullSyncRestart::AfterCheckpoint);
    }

    Y_UNIT_TEST(FullSyncSnapshotLegacyFallback) {
        TFullSyncSnapshotTest t(EFullSyncMode::Legacy);
        t.FinishFullSync(t.DataPage(NKikimrBlobStorage::Legacy));
    }

    Y_UNIT_TEST(FullSyncSnapshotOlderPeerWithoutHandshake) {
        TFullSyncSnapshotTest t(EFullSyncMode::OlderPeer);
        t.FinishFullSync(t.DataPage(NKikimrBlobStorage::UnorderedData));
    }

    Y_UNIT_TEST(FullSyncReplaysSoftBarrierAfterBaselineKeep) {
        TFullSyncSnapshotTest t;
        auto offer = t.TakeOffer();
        const auto info = t.Env.GetGroupInfo(t.Env.GetGroups().front());
        const auto recipient = VDiskIDFromVDiskID(t.OpeningRequest.GetSourceVDiskID());
        const auto provider = VDiskIDFromVDiskID(t.OpeningRequest.GetTargetVDiskID());
        const TString bytes = "locally readable blob";
        const ui64 tablet = 7331;
        auto primaryBlob = [&](ui32 step) {
            for (ui32 cookie = 0; cookie < TLogoBlobID::MaxCookie; ++cookie) {
                TLogoBlobID id(tablet, 1, step, 0, bytes.size(), cookie);
                if (info->GetVDiskInSubgroup(0, id.Hash()) == recipient) {
                    return id;
                }
            }
            UNIT_FAIL("Could not place a primary part on the recovering VDisk");
            return TLogoBlobID();
        };
        const auto kept = primaryBlob(100), probe = primaryBlob(101);
        const TLogoBlobID keptPart(kept, 1), probePart(probe, 1);
        t.Env.PutBlob(recipient, keptPart, bytes);
        t.Env.PutBlob(recipient, probePart, bytes);
        TVector<TLogoBlobID> keep;
        for (ui32 step = 1; step <= 40; ++step) {
            keep.emplace_back(tablet, 1, step, 0, bytes.size(), 0);
        }
        keep.push_back(kept);
        auto collect = [&](const TVDiskID& disk, ui32 counter, const TVector<TLogoBlobID>* keepIds) {
            t.Env.WithQueueId(disk, NKikimrBlobStorage::PutTabletLog, [&](const TActorId& queue) {
                auto result = t.Env.SyncQuery<TEvBlobStorage::TEvVCollectGarbageResult, TEvBlobStorage::TEvVCollectGarbage>(
                        queue, tablet, 1, counter, 0, !keepIds, 1, probe.Step(), false, keepIds, nullptr,
                        disk, TInstant::Max());
                UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
            });
        };
        collect(provider, 1, &keep);
        t.Env.Runtime->Send(std::move(offer), t.Job.NodeId());
        auto first = t.DataPage(NKikimrBlobStorage::UnorderedData);

        auto contents = [&](const TString& data) {
            bool hasKeep = false, hasBarrier = false;
            auto logo = [&](const NSyncLog::TLogoBlobRec* rec) {
                hasKeep |= rec->LogoBlobID() == kept && rec->Ingress.KeepUnconditionally(TIngress::IngressMode(info->Type));
            };
            auto barrier = [&](const NSyncLog::TBarrierRec* rec) {
                hasBarrier |= rec->TabletId == tablet && !rec->Hard && rec->CollectStep == probe.Step();
            };
            auto ignore = [](const auto*) {};
            NSyncLog::TFragmentReader(data).ForEach(logo, ignore, barrier, ignore);
            return std::pair(hasKeep, hasBarrier);
        };
        UNIT_ASSERT(!contents(first->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record.GetData()).first);
        bool staged = false, keepApplied = false, barrierApplied = false;
        t.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (node == t.Job.NodeId() && ev->GetTypeRewrite() == NSyncer::TEvTailAppend::EventType && ev->Sender == t.Job) {
                const auto& data = ev->Get<NSyncer::TEvTailAppend>()->Data;
                if (!data.empty() && contents(data).second) {
                    staged = true;
                }
            } else if (node == t.Job.NodeId() && ev->GetTypeRewrite() == TEvLocalSyncData::EventType) {
                const auto& msg = *ev->Get<TEvLocalSyncData>();
                if (msg.VDiskID == provider && !msg.Data.empty()) {
                    const auto [hasKeep, hasBarrier] = contents(msg.Data);
                    if (hasBarrier) {
                        UNIT_ASSERT(staged && keepApplied);
                        barrierApplied = true;
                    }
                    keepApplied |= hasKeep;
                }
            }
            return true;
        };
        collect(provider, 2, nullptr);
        t.Env.Sim(TDuration::Seconds(2));
        UNIT_ASSERT(staged && !keepApplied && !barrierApplied);
        t.Env.Runtime->Send(std::move(first), t.Job.NodeId());
        t.Env.Sim(TDuration::Seconds(10));
        t.Env.Runtime->FilterFunction = {};
        UNIT_ASSERT(keepApplied && barrierApplied);

        const TKeyBarrier replayed(tablet, 0, 1, 2, false);
        t.Env.WithQueueId(recipient, NKikimrBlobStorage::GetFastRead, [&](TActorId queue) {
            const auto result = t.Env.SyncQuery<TEvBlobStorage::TEvVGetBarrierResult, TEvBlobStorage::TEvVGetBarrier>(
                    queue, recipient, replayed, replayed, nullptr, false);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.ValuesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetValues(0).GetCollectGen(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetValues(0).GetCollectStep(), probe.Step());
        });

        // Make the barrier effective on the recipient. The unkept probe verifies collection actually ran.
        for (const auto& disk : info->GetVDisks()) {
            collect(info->GetVDiskId(disk.VDiskIdShort), 3, nullptr);
        }
        t.Env.Sim(TDuration::Minutes(2));
        const auto actor = info->GetActorId(recipient);
        t.Env.CompactVDisk(actor);
        t.Env.CheckBlob(actor, recipient, keptPart, bytes, NKikimrProto::OK);
        t.Env.CheckBlob(actor, recipient, probePart, bytes, NKikimrProto::NODATA);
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

    void TestPhantomFlagExtractionReadFailure(bool gap) {
        using namespace NSyncLog;
        const TBlobStorageGroupType erasure = TBlobStorageGroupType::Erasure4Plus2Block;
        TTestCtx t({
            .NodeCount = 8,
            .Erasure = erasure,
            .ControllerNodeId = 2,
            .PDiskChunkSize = 32_MB,
            .EnablePhantomFlagStorage = true,
            .TinySyncLog = true,
            .EnablePersistentPhantomFlagStorage = true,
        }, 256, 1000, GetStatesOneDeadAllRestart(erasure, 10_MB), false);
        t.Initialize();
        const auto blobs = t.WriteInitialData();
        t.CollectBlobs(new TVector<TLogoBlobID>(blobs.begin(), blobs.end()), nullptr);
        t.WaitForSync();
        t.ToggleNodes(true, false, false);

        // Build thresholds before writing DoNotKeep so only the extractor sees these flags.
        t.WriteUnsyncedBlobs();
        t.BaldSyncLog();
        t.WaitForSync();
        t.CollectBlobs(nullptr, new TVector<TLogoBlobID>(blobs.begin(), blobs.end()));
        t.WriteUnsyncedBlobs();
        t.WaitForSync();

        constexpr ui32 nodeId = 3;
        auto& env = *t.Env;
        std::unique_ptr<IEventHandle> read;
        TActorId pendingKeeper;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (node != nodeId) {
                return true;
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvSyncLogCommitDone) {
                pendingKeeper = ev->GetRecipientRewrite();
            } else if (ev->GetTypeRewrite() == NPDisk::TEvChunkReadResult::EventType) {
                const auto* actor = env.Runtime->GetActor(ev->GetRecipientRewrite());
                if (actor && actor->GetActivityType() == NKikimrServices::TActivity::BS_PHANTOM_FLAG_CHUNK_EXTRACTOR) {
                    UNIT_ASSERT(!read);
                    read = std::move(ev);
                    return false;
                }
            }
            return true;
        };
        t.BaldSyncLog();
        // Let the keeper commit the pending chunk before delivering the failed read.
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(read);
        UNIT_ASSERT(pendingKeeper);
        const TActorId extractor = read->GetRecipientRewrite();
        auto* msg = read->Get<NPDisk::TEvChunkReadResult>();
        const ui32 chunkIdx = msg->ChunkIdx;
        const auto owned = env.SyncQuery<TEvListChunksResult, TEvListChunks>(pendingKeeper, THashSet<TChunkIdx>{chunkIdx});
        UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
        UNIT_ASSERT(msg->Data.IsReadable());
        if (gap) {
            // Lose the second page while leaving flags on the first page readable.
            const auto snap = env.SyncQuery<TEvSyncLogSnapshotResult, TEvSyncLogSnapshot>(pendingKeeper);
            const ui32 pageSize = snap->SnapshotPtr->AppendBlockSize;
            UNIT_ASSERT(msg->Data.Size() > 2 * pageSize);
            msg->Data.AddGap(pageSize, 2 * pageSize);
        } else {
            msg->Status = NKikimrProto::CORRUPTED;
            msg->Data.Clear();
        }

        std::vector<TLogoBlobID> extracted;
        TActorId keeper;
        bool reported = false;
        bool forgotten = false;
        env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (node != nodeId) {
                return true;
            }
            if (ev->GetTypeRewrite() == TEvPDiskErrorStateChange::EventType && ev->Sender == extractor) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get<TEvPDiskErrorStateChange>()->Status, NKikimrProto::CORRUPTED);
                reported = true;
            } else if (ev->GetTypeRewrite() == TEvPhantomFlagExtractedFromChunk::EventType) {
                const auto* batch = ev->Get<TEvPhantomFlagExtractedFromChunk>();
                if (batch->ChunkIdx == chunkIdx) {
                    UNIT_ASSERT_UNEQUAL(ev->Sender, extractor);
                    for (const auto& flag : batch->Flags) {
                        extracted.push_back(flag.LogoBlobID());
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvPhantomFlagStorageCommitData::EventType) {
                if (IsIn(ev->Get<TEvPhantomFlagStorageCommitData>()->RetiredChunks, chunkIdx)) {
                    UNIT_ASSERT(!keeper);
                    keeper = ev->GetRecipientRewrite();
                }
            } else if (ev->GetTypeRewrite() == NPDisk::TEvChunkForget::EventType &&
                    IsIn(ev->Get<NPDisk::TEvChunkForget>()->ForgetChunks, chunkIdx)) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Sender, keeper);
                forgotten = true;
            }
            return true;
        };
        env.Runtime->Send(std::move(read), nodeId);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(reported);
        UNIT_ASSERT(!keeper);
        UNIT_ASSERT(!env.Runtime->GetActor(extractor));

        env.StopNode(nodeId);
        env.StartNode(nodeId);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(keeper);
        Sort(extracted);
        UNIT_ASSERT_VALUES_EQUAL(extracted, blobs);
        // A new log record drives the commit of the recovered flags and source chunk deletion.
        ++t.Generation;
        t.CollectBlobs(nullptr, nullptr);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(forgotten);
        UNIT_ASSERT(owned->ChunksSyncLog.contains(chunkIdx));
        const auto snap = env.SyncQuery<TEvSyncLogSnapshotResult, TEvSyncLogSnapshot>(keeper);
        UNIT_ASSERT(!snap->SnapshotPtr->ChunksToExtract.contains(chunkIdx));
    }

    Y_UNIT_TEST(PhantomFlagExtractionReadError) {
        TestPhantomFlagExtractionReadFailure(false);
    }

    Y_UNIT_TEST(PhantomFlagExtractionReadGap) {
        TestPhantomFlagExtractionReadFailure(true);
    }

    class TRandomizedPersistentTest : public TTestCtxBase {
        static constexpr ui32 NumStreams = 3;
        static constexpr ui32 BlobsPerStream = 24;
        static constexpr ui32 DeleteBatchSize = 6;
        static constexpr ui32 FillerBlobsPerIteration = 1000;

        struct TBlob {
            TLogoBlobID Id;
            TString Data;
            bool Deleted = false;
        };

        struct TStream {
            ui64 TabletId = 0;
            ui8 Channel = 0;
            ui32 Generation = 1;
            ui32 PerGenerationCounter = 0;
            std::vector<size_t> BlobIndexes;
            std::vector<size_t> DeleteOrder;
            size_t DeleteCursor = 0;
        };

    public:
        explicit TRandomizedPersistentTest(TBlobStorageGroupType erasure)
            : TTestCtxBase(MakeSettings(erasure))
            , Seed(RandomNumber<ui64>())
            , Rng(Seed)
        {}

        void Run(TDuration duration) {
            UNIT_ASSERT_C(duration > TDuration::Zero(), Context("non-positive test duration"));
            Cerr << "PersistentPhantomFlagStorage randomized test seed# " << Seed
                << " erasure# " << Erasure.ToString()
                << " duration# " << duration << Endl;

            Initialize();
            GroupInfo = Env->GetGroupInfo(GroupId);
            UNIT_ASSERT(GroupInfo);

            FindVDiskNodes();
            WriteInitialBlobs();
            SetKeepFlags();
            Env->Sim(TDuration::Minutes(10));

            SelectDeleteOrder();
            SelectLaggingNode();
            Env->StopNode(LaggingNodeId);
            Env->Sim(TDuration::Minutes(10));
            ReallocateEdgeActor();

            const TInstant deadline = TInstant::Now() + duration;
            ui32 iteration = 0;
            do {
                ApplyDeleteBatch();
                WriteFiller(iteration);
                Env->Sim(TDuration::Minutes(5));

                ForceFlagsToPersistentStorage(iteration);
                CommitPersistentState(iteration);

                const ui32 nodeId = ActiveNodeIds[Random(0, ActiveNodeIds.size())];
                RestartNode(nodeId, TStringBuilder() << "iteration# " << iteration);
                ++iteration;
            } while (TInstant::Now() < deadline);

            Cerr << "PersistentPhantomFlagStorage randomized workload iterations# " << iteration
                << " seed# " << Seed << Endl;

            // Restart every surviving VDisk. After this point no volatile copy of a phantom flag
            // from before the partition remains, so the lagging VDisk can only be repaired from
            // state recovered from PersistentPhantomFlagStorage.
            std::vector<ui32> restartOrder = ActiveNodeIds;
            std::shuffle(restartOrder.begin(), restartOrder.end(), Rng);
            for (ui32 nodeId : restartOrder) {
                RestartNode(nodeId, "final restart");
            }

            Env->StartNode(LaggingNodeId);
            Env->Sim(TDuration::Minutes(30));
            ReallocateEdgeActor();
            MoveSoftBarriers();
            Env->Sim(TDuration::Minutes(30));

            auto status = GetGroupStatus(GroupId);
            UNIT_ASSERT_VALUES_EQUAL_C(status->Get()->Status, NKikimrProto::OK, Context("group status"));
            CheckDeletedBlobsOnEveryVDisk();
            CheckLiveBlobs();
        }

    private:
        static TEnvironmentSetup::TSettings MakeSettings(TBlobStorageGroupType erasure) {
            return {
                .NodeCount = erasure.BlobSubgroupSize(),
                .Erasure = erasure,
                .ControllerNodeId = 1,
                .PDiskChunkSize = 32_MB,
                .EnablePhantomFlagStorage = true,
                .TinySyncLog = true,
                .EnablePersistentPhantomFlagStorage = true,
            };
        }

        ui32 Random(ui32 min, ui32 max) {
            UNIT_ASSERT_C(min < max, Context("invalid random range"));
            return std::uniform_int_distribution<ui32>(min, max - 1)(Rng);
        }

        TString Context(const TString& action, std::optional<ui32> iteration = std::nullopt) const {
            TStringBuilder str;
            str << "Seed# " << Seed << " Erasure# " << Erasure.ToString();
            if (iteration) {
                str << " Iteration# " << *iteration;
            }
            str << " Action# " << action;
            return str;
        }

        void FindVDiskNodes() {
            std::unordered_set<ui32> nodes;
            for (ui32 orderNumber = 0; orderNumber < Erasure.BlobSubgroupSize(); ++orderNumber) {
                nodes.insert(GroupInfo->GetActorId(orderNumber).NodeId());
            }
            UNIT_ASSERT_VALUES_EQUAL_C(nodes.size(), Erasure.BlobSubgroupSize(),
                Context("expected one VDisk per node"));
            VDiskNodeIds.assign(nodes.begin(), nodes.end());
            std::sort(VDiskNodeIds.begin(), VDiskNodeIds.end());
        }

        void WriteInitialBlobs() {
            Streams.resize(NumStreams);
            for (ui32 streamIdx = 0; streamIdx < NumStreams; ++streamIdx) {
                TStream& stream = Streams[streamIdx];
                stream.TabletId = 5000 + streamIdx;
                stream.Channel = streamIdx;

                for (ui32 step = 1; step <= BlobsPerStream; ++step) {
                    const ui32 size = Random(64, 1025);
                    const ui32 cookie = streamIdx * BlobsPerStream + step;
                    const TLogoBlobID id(stream.TabletId, 1, step, stream.Channel, size, cookie);
                    TString data(size, 'a' + (streamIdx + step) % 26);
                    Env->PutBlob(GroupId, id, data);
                    stream.BlobIndexes.push_back(Blobs.size());
                    Blobs.push_back({id, std::move(data)});
                }
            }
        }

        void SetKeepFlags() {
            for (TStream& stream : Streams) {
                auto keep = std::make_unique<TVector<TLogoBlobID>>();
                keep->reserve(stream.BlobIndexes.size());
                for (size_t index : stream.BlobIndexes) {
                    keep->push_back(Blobs[index].Id);
                }
                CollectGarbage(stream, std::move(keep), nullptr, 1, BlobsPerStream);
            }
        }

        void SelectDeleteOrder() {
            for (TStream& stream : Streams) {
                stream.DeleteOrder = stream.BlobIndexes;
                std::shuffle(stream.DeleteOrder.begin(), stream.DeleteOrder.end(), Rng);
                stream.DeleteOrder.resize(stream.DeleteOrder.size() * 3 / 4);
                UNIT_ASSERT_C(stream.DeleteOrder.size() >= DeleteBatchSize,
                    Context("delete order is smaller than a batch"));
            }
        }

        void SelectLaggingNode() {
            std::vector<ui32> candidates;
            for (ui32 nodeId : VDiskNodeIds) {
                if (nodeId != Env->Settings.ControllerNodeId) {
                    candidates.push_back(nodeId);
                }
            }
            UNIT_ASSERT_C(!candidates.empty(), Context("no lagging-node candidate"));
            LaggingNodeId = candidates[Random(0, candidates.size())];

            for (ui32 nodeId : VDiskNodeIds) {
                if (nodeId != LaggingNodeId) {
                    ActiveNodeIds.push_back(nodeId);
                }
            }
        }

        void ApplyDeleteBatch() {
            for (TStream& stream : Streams) {
                auto doNotKeep = std::make_unique<TVector<TLogoBlobID>>();
                doNotKeep->reserve(DeleteBatchSize);
                for (ui32 i = 0; i < DeleteBatchSize; ++i) {
                    const size_t blobIndex = stream.DeleteOrder[stream.DeleteCursor % stream.DeleteOrder.size()];
                    ++stream.DeleteCursor;
                    TBlob& blob = Blobs[blobIndex];
                    blob.Deleted = true;
                    doNotKeep->push_back(blob.Id);
                }
                std::sort(doNotKeep->begin(), doNotKeep->end());
                CollectGarbage(stream, nullptr, std::move(doNotKeep), 1, BlobsPerStream);
            }
        }

        void WriteFiller(ui32 iteration) {
            const ui32 generation = 10 + iteration * 2;
            WriteCompressedData(TDataProfile{
                .GroupId = GroupId,
                .TotalBlobs = FillerBlobsPerIteration,
                .BlobSize = Random(8, 65),
                .BatchSize = 250,
                .TabletId = FillerTabletId,
                .Channel = FillerChannel,
                .Generation = generation,
                .Step = 1,
            });
            CollectFiller(generation);
        }

        void ForceFlagsToPersistentStorage(ui32 iteration) {
            std::unordered_set<ui32> committedNodes;
            const std::unordered_set<ui32> expectedNodes(ActiveNodeIds.begin(), ActiveNodeIds.end());
            Env->Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvPhantomFlagStorageCommitData &&
                        expectedNodes.contains(ev->Sender.NodeId())) {
                    committedNodes.insert(ev->Sender.NodeId());
                }
                return true;
            };

            BaldActiveSyncLogs(iteration);
            for (ui32 attempt = 0; attempt < 60 && committedNodes.size() != expectedNodes.size(); ++attempt) {
                Env->Sim(TDuration::Seconds(30));
            }
            Env->Runtime->FilterFunction = {};

            UNIT_ASSERT_VALUES_EQUAL_C(committedNodes.size(), expectedNodes.size(),
                Context("not every active VDisk committed persistent phantom flags", iteration));
            for (ui32 nodeId : expectedNodes) {
                UNIT_ASSERT_C(committedNodes.contains(nodeId),
                    Context(TStringBuilder() << "missing persistent commit on node# " << nodeId, iteration));
            }
        }

        void BaldActiveSyncLogs(ui32 iteration) {
            for (ui32 orderNumber = 0; orderNumber < Erasure.BlobSubgroupSize(); ++orderNumber) {
                const TActorId actorId = GroupInfo->GetActorId(orderNumber);
                if (actorId.NodeId() == LaggingNodeId) {
                    continue;
                }

                const TVDiskID vdiskId = GroupInfo->GetVDiskId(orderNumber);
                const TActorId sender = Env->Runtime->AllocateEdgeActor(actorId.NodeId(), __FILE__, __LINE__);
                Env->Runtime->WrapInActorContext(sender, [&] {
                    TActivationContext::Send(IEventHandle::New(
                        actorId, sender, new TEvBlobStorage::TEvVBaldSyncLog(vdiskId, true)));
                });
                auto result = Env->WaitForEdgeActorEvent<TEvBlobStorage::TEvVBaldSyncLogResult>(
                    sender, false, TInstant::Max());
                UNIT_ASSERT_C(result, Context("no BaldSyncLog response", iteration));
                UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrProto::OK,
                    Context(TStringBuilder() << "BaldSyncLog failed for orderNumber# " << orderNumber, iteration));
            }
        }

        void CommitPersistentState(ui32 iteration) {
            // A following SyncLog commit records the PersistentPhantomFlagStorage chunk map in
            // the SyncLog entry point before the node is restarted.
            const ui32 generation = 11 + iteration * 2;
            CollectFiller(generation);
            Env->Sim(TDuration::Minutes(5));
        }

        void CollectFiller(ui32 generation) {
            TStream filler{
                .TabletId = FillerTabletId,
                .Channel = FillerChannel,
                .Generation = generation,
                .PerGenerationCounter = 0,
            };
            CollectGarbage(filler, nullptr, nullptr, generation, 1);
        }

        void CollectGarbage(TStream& stream, std::unique_ptr<TVector<TLogoBlobID>> keep,
                std::unique_ptr<TVector<TLogoBlobID>> doNotKeep, ui32 collectGeneration, ui32 collectStep) {
            const ui64 tabletId = stream.TabletId;
            const ui32 generation = stream.Generation;
            const ui32 perGenerationCounter = ++stream.PerGenerationCounter;
            const ui8 channel = stream.Channel;
            Env->Runtime->WrapInActorContext(Edge, [&] {
                SendToBSProxy(Edge, GroupId, NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(
                    tabletId, generation, perGenerationCounter, channel, true,
                    collectGeneration, collectStep, keep.release(), doNotKeep.release(),
                    TInstant::Max(), true));
            });
            auto result = Env->WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(
                Edge, false, TInstant::Max());
            UNIT_ASSERT_C(result, Context("no CollectGarbage response"));
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK,
                Context(TStringBuilder() << "CollectGarbage failed# " << result->Get()->ErrorReason));
        }

        void RestartNode(ui32 nodeId, const TString& action) {
            Env->StopNode(nodeId);
            Env->Sim(TDuration::Minutes(1));
            Env->StartNode(nodeId);
            Env->Sim(TDuration::Minutes(5));
            ReallocateEdgeActor();
            auto status = GetGroupStatus(GroupId);
            UNIT_ASSERT_VALUES_EQUAL_C(status->Get()->Status, NKikimrProto::OK,
                Context(TStringBuilder() << action << " node# " << nodeId));
        }

        void ReallocateEdgeActor() {
            UNIT_ASSERT_C(!ActiveNodeIds.empty() || !VDiskNodeIds.empty(), Context("no node for edge actor"));
            const ui32 nodeId = !ActiveNodeIds.empty() ? ActiveNodeIds.front() : VDiskNodeIds.front();
            AllocateEdgeActorOnSpecificNode(nodeId);
        }

        void MoveSoftBarriers() {
            for (TStream& stream : Streams) {
                ++stream.Generation;
                stream.PerGenerationCounter = 0;
                CollectGarbage(stream, nullptr, nullptr, stream.Generation, Max<ui32>());
            }
        }

        void CheckDeletedBlobsOnEveryVDisk() {
            std::vector<TLogoBlobID> deleted;
            for (const TBlob& blob : Blobs) {
                if (blob.Deleted) {
                    deleted.push_back(blob.Id);
                }
            }
            UNIT_ASSERT_C(!deleted.empty(), Context("randomized workload did not delete blobs"));

            for (ui32 orderNumber = 0; orderNumber < Erasure.BlobSubgroupSize(); ++orderNumber) {
                const TVDiskID vdiskId = GroupInfo->GetVDiskId(orderNumber);
                Env->WithQueueId(vdiskId, NKikimrBlobStorage::EVDiskQueueId::GetFastRead,
                    [&](TActorId queueId) {
                        const TActorId sender = Env->Runtime->AllocateEdgeActor(
                            queueId.NodeId(), __FILE__, __LINE__);
                        auto query = TEvBlobStorage::TEvVGet::CreateExtremeIndexQuery(
                            vdiskId, TInstant::Max(), NKikimrBlobStorage::EGetHandleClass::FastRead);
                        for (const TLogoBlobID& id : deleted) {
                            query->AddExtremeQuery(id, 0, 0);
                        }
                        Env->Runtime->Send(IEventHandle::New(queueId, sender, query.release()), sender.NodeId());
                        auto result = Env->WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(
                            sender, false, TInstant::Max());
                        UNIT_ASSERT_C(result, Context("no VGet response"));
                        const auto& record = result->Get()->Record;
                        UNIT_ASSERT_VALUES_EQUAL_C(record.GetStatus(), NKikimrProto::OK,
                            Context(TStringBuilder() << "VGet failed for orderNumber# " << orderNumber));
                        UNIT_ASSERT_VALUES_EQUAL_C(record.ResultSize(), deleted.size(),
                            Context(TStringBuilder() << "wrong VGet result size for orderNumber# " << orderNumber));
                        for (ui32 i = 0; i < record.ResultSize(); ++i) {
                            UNIT_ASSERT_VALUES_EQUAL_C(record.GetResult(i).GetStatus(), NKikimrProto::NODATA,
                                Context(TStringBuilder() << "phantom blob# " << deleted[i]
                                    << " orderNumber# " << orderNumber));
                            UNIT_ASSERT_C(!record.GetResult(i).HasIngress(),
                                Context(TStringBuilder() << "phantom ingress# " << deleted[i]
                                    << " orderNumber# " << orderNumber));
                        }
                    });
            }
        }

        void CheckLiveBlobs() {
            for (const TBlob& blob : Blobs) {
                if (blob.Deleted) {
                    continue;
                }

                Env->Runtime->WrapInActorContext(Edge, [&] {
                    SendToBSProxy(Edge, GroupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(
                        blob.Id, 0, 0, TInstant::Max(), NKikimrBlobStorage::EGetHandleClass::FastRead));
                });
                auto result = Env->WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(
                    Edge, false, TInstant::Max());
                UNIT_ASSERT_C(result, Context("no Get response"));
                UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK,
                    Context(TStringBuilder() << "Get failed for live blob# " << blob.Id));
                UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->ResponseSz, 1,
                    Context(TStringBuilder() << "wrong Get response size for live blob# " << blob.Id));
                const auto& response = result->Get()->Responses[0];
                UNIT_ASSERT_VALUES_EQUAL_C(response.Status, NKikimrProto::OK,
                    Context(TStringBuilder() << "live blob was collected# " << blob.Id));
                UNIT_ASSERT_VALUES_EQUAL_C(response.Buffer.ConvertToString(), blob.Data,
                    Context(TStringBuilder() << "wrong data for live blob# " << blob.Id));
            }
        }

    private:
        static constexpr ui64 FillerTabletId = 9000;
        static constexpr ui8 FillerChannel = 0;

        const ui64 Seed;
        std::mt19937_64 Rng;
        TIntrusivePtr<TBlobStorageGroupInfo> GroupInfo;
        std::vector<TBlob> Blobs;
        std::vector<TStream> Streams;
        std::vector<ui32> VDiskNodeIds;
        std::vector<ui32> ActiveNodeIds;
        ui32 LaggingNodeId = 0;
    };

    Y_UNIT_TEST(TestRandomizedPersistentMirror3dc) {
        TRandomizedPersistentTest(TBlobStorageGroupType::ErasureMirror3dc).Run(TDuration::Seconds(120));
    }

    Y_UNIT_TEST(TestRandomizedPersistent4Plus2Block) {
        TRandomizedPersistentTest(TBlobStorageGroupType::Erasure4Plus2Block).Run(TDuration::Seconds(120));
    }

    #undef TEST_PHANTOM_BLOBS
}
