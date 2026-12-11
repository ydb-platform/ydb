#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_data.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_localwriter.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_recoverlostdata.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_recoverlostdata_proxy.h>
#include <ydb/core/blobstorage/vdisk/syncer/guid_proxyobtain.h>
#include <ydb/core/blobstorage/vdisk/syncer/guid_recovery.h>
#include <ydb/core/blobstorage/vdisk/syncer/syncer_tail_spool.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgreader.h>

namespace {

enum class ERestartPoint {
    FullSync,
    OsirisWriteReply,
    OsirisDone,
    RecoveryCommitted,
    GuidPublicationBeforeLost,
    GuidPublicationWithLost,
    GuidPublicationWithFinal,
};

void TestRestart(ERestartPoint point) {
    TEnvironmentSetup env(TEnvironmentSetup::TSettings{
        .NodeCount = 8,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
    });
    env.CreateBoxAndPool(1, 1);
    env.Sim(TDuration::Minutes(1));
    const ui32 groupId = env.GetGroups().front();
    const auto info = env.GetGroupInfo(groupId);
    const TString data(1024, 'R');
    const TLogoBlobID blob(1, 1, 1, 0, data.size(), 0);
    TBlobStorageGroupInfo::TOrderNums subgroup;
    info->GetTopology().PickSubgroup(blob.Hash(), subgroup);
    const ui32 recoveringOrder = subgroup.front();
    const TVDiskID recoveringDisk = info->GetVDiskId(recoveringOrder);
    const TActorId recoveringActor = info->GetActorId(recoveringOrder);
    const ui32 recoveringNode = recoveringActor.NodeId();

    // Lose the part before this disk can publish its ingress to any peer.
    env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        return nodeId != recoveringNode || (ev->GetTypeRewrite() != TEvBlobStorage::EvVSync &&
            ev->GetTypeRewrite() != TEvBlobStorage::EvVSyncFull);
    };
    env.PutBlob(groupId, blob, data);
    env.Sim(TDuration::Seconds(10));
    env.Cleanup();
    for (auto& [key, state] : env.PDiskMockStates) {
        if (key.first == recoveringNode) {
            state.Reset();
        }
    }
    env.Initialize();

    auto waitUntil = [&](auto predicate, const char* phase) {
        for (ui32 i = 0; i != 600 && !predicate(); ++i) {
            env.Sim(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_C(predicate(), phase);
    };
    const bool prepareLost = point == ERestartPoint::GuidPublicationWithLost;
    const bool prepareFinal = point == ERestartPoint::GuidPublicationWithFinal;
    ui64 dbBirthLsnBeforePublication = 0;
    if (prepareLost || prepareFinal) {
        bool prepared = false;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (nodeId != recoveringNode) {
                return true;
            }
            const ui32 type = ev->GetTypeRewrite();
            // Obtain a quorum consisting entirely of healthy peers. This goes straight to Lost,
            // leaving our own peer-GUID entry Empty for the next startup's publication repair.
            if (type == TEvBlobStorage::EvVDiskGuidObtained &&
                    ev->Get<TEvVDiskGuidObtained>()->VDiskId == recoveringDisk) {
                return false;
            }
            if (prepareLost && type == TEvBlobStorage::EvSyncerFullSyncedWithPeer) {
                prepared = true;
                return false;
            }
            if (prepareFinal && type == TEvBlobStorage::EvSyncerLostDataRecovered) {
                dbBirthLsnBeforePublication = ev->Get<TEvSyncerLostDataRecovered>()->LocalSyncerState.DbBirthLsn;
                prepared = true;
                return false;
            }
            return true;
        };
        waitUntil([&] { return prepared; }, "Recovery must commit the local state before GUID republication");
        if (prepareFinal) {
            UNIT_ASSERT_C(dbBirthLsnBeforePublication, "Completed lost-data recovery must have a nonzero DbBirthLsn");
        }
    }

    bool stopped = false;
    bool restarted = false;
    ui32 osirisCallsAfterRestart = 0;
    ui32 osirisWrites = 0;
    std::optional<ui64> dbBirthLsnAfterRestart;
    std::optional<NSyncer::EDecision> decisionAfterRestart;
    env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        if (nodeId != recoveringNode) {
            return true;
        }
        const ui32 type = ev->GetTypeRewrite();
        if (restarted) {
            if (type == TEvBlobStorage::EvVDiskGuidRecovered) {
                decisionAfterRestart = ev->Get<TEvVDiskGuidRecovered>()->Outcome.Decision;
            } else if (type == TEvBlobStorage::EvCallOsiris) {
                ++osirisCallsAfterRestart;
            } else if (type == TEvBlobStorage::EvSyncGuidRecoveryDone) {
                dbBirthLsnAfterRestart = ev->Get<TEvSyncGuidRecoveryDone>()->DbBirthLsn;
            }
            return true;
        }
        if (type == TEvBlobStorage::EvAnubisOsirisPut) {
            ++osirisWrites;
        }
        const bool stopAfterPublication = point == ERestartPoint::GuidPublicationBeforeLost || prepareLost || prepareFinal;
        if (stopAfterPublication && type == TEvBlobStorage::EvVDiskGuidObtained) {
            // Delay two peers' survey replies, so the first quorum includes the wiped disk's own Empty reply.
            // No reply contents are modified; all peers remain available for GUID publication and data recovery.
            const ui32 order = info->GetOrderNumber(ev->Get<TEvVDiskGuidObtained>()->VDiskId);
            if (order == (recoveringOrder + 1) % 8 || order == (recoveringOrder + 2) % 8) {
                return false;
            }
        }
        const bool stop =
            (point == ERestartPoint::FullSync && type == TEvBlobStorage::EvSyncerFullSyncedWithPeer) ||
            (point == ERestartPoint::OsirisWriteReply && type == TEvBlobStorage::EvAnubisOsirisPutResult) ||
            (point == ERestartPoint::OsirisDone && type == TEvBlobStorage::EvOsirisDone) ||
            (point == ERestartPoint::RecoveryCommitted && type == TEvBlobStorage::EvSyncerLostDataRecovered) ||
            (stopAfterPublication && type == TEvBlobStorage::EvSyncerGuidFirstRunDone);
        if (stop) {
            stopped = true;
            return false;
        }
        return true;
    };
    if (prepareLost || prepareFinal) {
        env.RestartNode(recoveringNode);
    }
    waitUntil([&] { return stopped; }, "The recovery must reach the requested restart point");
    if (point == ERestartPoint::OsirisWriteReply || point == ERestartPoint::OsirisDone ||
            point == ERestartPoint::RecoveryCommitted) {
        UNIT_ASSERT_C(osirisWrites, "Osiris must actually resurrect the lost part's ingress");
    }

    // This restart preserves all committed PDisk data from the interrupted recovery.
    restarted = true;
    env.RestartNode(recoveringNode);
    waitUntil([&] { return decisionAfterRestart.has_value(); }, "GUID recovery must finish after restart");
    const bool expectGood = point == ERestartPoint::RecoveryCommitted || prepareFinal;
    const auto expectedDecision = expectGood
        ? NSyncer::EDecision::Good : NSyncer::EDecision::LostData;
    Cerr << "decisionAfterRestart# " << NSyncer::EDecisionToStr(*decisionAfterRestart)
        << " expected# " << NSyncer::EDecisionToStr(expectedDecision) << Endl;
    env.WaitForVDiskRepl(recoveringActor, recoveringDisk);
    if (prepareFinal) {
        UNIT_ASSERT(dbBirthLsnAfterRestart);
        UNIT_ASSERT_VALUES_EQUAL(*dbBirthLsnAfterRestart, dbBirthLsnBeforePublication);
    }
    env.Runtime->FilterFunction = {};

    // Check the wiped disk itself, rather than allowing the group proxy to read surviving peers.
    const TActorId queue = env.CreateQueueActor(recoveringDisk, NKikimrBlobStorage::GetFastRead, 0);
    const TActorId edge = env.Runtime->AllocateEdgeActor(recoveringNode);
    auto query = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(recoveringDisk, TInstant::Max(),
        NKikimrBlobStorage::FastRead);
    query->AddExtremeQuery(TLogoBlobID(blob, 1), 0, 0);
    env.Runtime->Send(new IEventHandle(queue, edge, query.release()), recoveringNode);
    auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(edge);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.ResultSize(), 1);
    Cerr << "osirisCallsAfterRestart# " << osirisCallsAfterRestart << " recoveredPartStatus# "
        << NKikimrProto::EReplyStatus_Name(result->Get()->Record.GetResult(0).GetStatus()) << Endl;
    UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(*decisionAfterRestart), static_cast<int>(expectedDecision));
    UNIT_ASSERT_VALUES_EQUAL(osirisCallsAfterRestart, expectGood ? 0 : 1);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetResult(0).GetStatus(), NKikimrProto::OK);
}

void WipeNodeAndRestart(TEnvironmentSetup& env, ui32 node) {
    env.Cleanup();
    for (auto& [key, state] : env.PDiskMockStates) {
        if (key.first == node) {
            state.Reset();
        }
    }
    env.Initialize();
}

enum class ERecoveryPeer { Serial, ReturningRealm };

void TestSchedulerAdoptsRecoveredCursor(ERecoveryPeer mode) {
    const bool returning = mode == ERecoveryPeer::ReturningRealm;
    TEnvironmentSetup env({
        .NodeCount = returning ? 9u : 8u,
        .Erasure = returning ? TBlobStorageGroupType::ErasureMirror3dc : TBlobStorageGroupType::Erasure4Plus2Block,
        .EnablePhantomFlagStorage = returning,
    });
    env.CreateBoxAndPool(1, 1);
    env.Sim(TDuration::Minutes(1));
    const auto groupId = env.GetGroups().front();
    if (returning) {
        using TDataCenterState = NKikimrBlobStorage::TDataCenterState;
        NKikimrBlobStorage::TConfigRequest request;
        request.SetIgnoreGroupFailModelChecks(true);
        auto* definition = request.AddCommand()->MutableDefineGroupState()->AddGroups();
        definition->SetGroupId(groupId);
        definition->SetGroupState(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1);
        for (auto state : {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED}) {
            definition->AddFailRealmStates(state);
        }
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        env.Sim(TDuration::Seconds(5));
        definition->SetGroupState(NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1);
        definition->MutableFailRealmStates()->Set(2, TDataCenterState::RECOVERING);
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        env.Sim(TDuration::Seconds(30));
    }
    const auto info = env.GetGroupInfo(groupId);
    const auto recoveringDisk = info->GetVDiskId(returning ? 6 : 0);
    const ui32 node = info->GetActorId(recoveringDisk).NodeId();
    WipeNodeAndRestart(env, node);

    constexpr ui64 tablet = 4321;
    auto containsBlock = [&](const TString& data) {
        bool found = false;
        auto ignore = [](const auto*) {};
        auto block = [&](const auto* rec) { found |= rec->TabletId == tablet; };
        if (!data.empty()) {
            NSyncLog::TFragmentReader(data).ForEach(ignore, block, ignore, block);
        }
        return found;
    };
    std::optional<TVDiskID> peer;
    TActorId service, job;
    THashMap<TActorId, TActorId> jobs;
    std::optional<TSyncState> checkpoint, staged, firstOrdinary;
    std::unique_ptr<IEventHandle> delayedWrite;
    std::vector<std::unique_ptr<IEventHandle>> commits;
    bool holdCommits = returning;
    bool osiris = false;
    bool startupDone = false;
    bool delay = true;
    env.Runtime->FilterFunction = [&](ui32 current, std::unique_ptr<IEventHandle>& ev) {
        const auto type = ev->GetTypeRewrite();
        if (current == node) {
            if (type == TEvBlobStorage::EvFullSyncTailCommitted) {
                jobs[ev->GetRecipientRewrite()] = ev->Sender;
            } else if (type == TEvBlobStorage::EvSyncerFullSyncedWithPeer) {
                const auto& msg = *ev->Get<TEvSyncerFullSyncedWithPeer>();
                if (!peer) {
                    peer = msg.VDiskId;
                    service = info->GetActorId(*peer);
                    checkpoint = msg.State.SyncState;
                    UNIT_ASSERT_VALUES_EQUAL(bool(msg.Tail), returning);
                    if (returning) {
                        job = jobs.at(msg.Tail);
                    }
                }
                if (holdCommits) {
                    commits.push_back(std::move(ev));
                    return false;
                }
            } else if (type == NSyncer::TEvTailAppend::EventType && ev->Sender == job) {
                const auto& fragment = *ev->Get<NSyncer::TEvTailAppend>();
                if (containsBlock(fragment.Data)) {
                    staged = fragment.End;
                }
            } else if (delay && type == TEvBlobStorage::EvLocalSyncData && peer) {
                const auto& write = *ev->Get<TEvLocalSyncData>();
                if (write.VDiskID == *peer && containsBlock(write.Data)) {
                    UNIT_ASSERT(osiris);
                    delayedWrite = std::move(ev);
                    return false;
                }
            } else if (type == TEvBlobStorage::EvCallOsiris) {
                osiris = true;
            } else if (type == TEvBlobStorage::EvStartupDataSyncDone) {
                startupDone = true;
            }
        }
        if (returning && osiris && !firstOrdinary && peer && ev->Recipient == service && type == TEvBlobStorage::EvVSyncFull) {
            const auto& record = ev->Get<TEvBlobStorage::TEvVSyncFull>()->Record;
            UNIT_ASSERT(!(record.GetSessionAction() == NKikimrBlobStorage::FullSyncOpen
                    && VDiskIDFromVDiskID(record.GetSourceVDiskID()) == recoveringDisk));
        }
        if (peer && !firstOrdinary && ev->Recipient == service && type == TEvBlobStorage::EvVSync) {
            const auto& record = ev->Get<TEvBlobStorage::TEvVSync>()->Record;
            if (VDiskIDFromVDiskID(record.GetSourceVDiskID()) == recoveringDisk) {
                if (!record.HasReadAfter()) {
                    firstOrdinary = SyncStateFromSyncState(record.GetSyncState());
                }
            }
        }
        return true;
    };
    env.Sim(TDuration::Minutes(1));
    UNIT_ASSERT(peer && checkpoint);
    if (returning) {
        UNIT_ASSERT(!commits.empty() && !osiris);
        auto block = [&](ui32 generation) {
            env.WithQueueId(*peer, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
                const auto reply = env.SyncQuery<TEvBlobStorage::TEvVBlockResult, TEvBlobStorage::TEvVBlock>(
                        queue, tablet, generation, *peer, TInstant::Max());
                UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrProto::OK);
            });
            env.Sim(TDuration::Seconds(2));
        };
        block(1);
        UNIT_ASSERT(staged && staged->SyncedLsn > checkpoint->SyncedLsn);
        const auto firstFragment = *staged;
        block(2);
        UNIT_ASSERT(*staged == firstFragment);
        holdCommits = false;
        for (auto& ev : commits) {
            env.Runtime->Send(std::move(ev), node);
        }
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(osiris && startupDone && delayedWrite && !firstOrdinary);
        delay = false;
        env.Runtime->Send(std::move(delayedWrite), node);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(staged->SyncedLsn > firstFragment.SyncedLsn);
    }
    UNIT_ASSERT(osiris && firstOrdinary);
    UNIT_ASSERT(firstOrdinary->Guid == checkpoint->Guid);
    UNIT_ASSERT(firstOrdinary->SyncedLsn >= (staged ? staged->SyncedLsn : checkpoint->SyncedLsn));
    env.Runtime->FilterFunction = {};
    if (staged) {
        env.WithQueueId(recoveringDisk, NKikimrBlobStorage::GetFastRead, [&](TActorId queue) {
            const auto reply = env.SyncQuery<TEvBlobStorage::TEvVGetBlockResult, TEvBlobStorage::TEvVGetBlock>(
                    queue, tablet, recoveringDisk, TInstant::Max());
            UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetGeneration(), 2);
        });
    }
}

} // namespace

Y_UNIT_TEST_SUITE(RecoverLostDataRestart) {
    Y_UNIT_TEST(QuorumWaitYieldsBrokerAndPausesSpeculativeReads) {
        TEnvironmentSetup env({
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .EnablePhantomFlagStorage = true,
        });
        env.CreateBoxAndPool(1, 2);
        env.Sim(TDuration::Minutes(1));
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
        const ui32 node = env.GetGroupInfo(groups.front())->GetActorId(0).NodeId();
        WipeNodeAndRestart(env, node);
        TControlBoard::SetValue(1, env.Runtime->GetNode(node)->AppData->Icb->VDiskControls.MaxInProgressSyncCount);

        THashMap<TActorId, TVDiskID> jobs;
        std::optional<TGroupId> waitingGroup;
        std::optional<TVDiskID> requester;
        TActorId job, coordinator;
        std::vector<std::unique_ptr<IEventHandle>> ready, otherPages;
        bool holdReady = true, holdOther = true, observeReads = false, osiris = false;
        env.Runtime->FilterFunction = [&](ui32 current, std::unique_ptr<IEventHandle>& ev) {
            const auto type = ev->GetTypeRewrite();
            if (current == node && type == TEvBlobStorage::EvVSyncFullResult) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
                const auto disk = VDiskIDFromVDiskID(record.GetVDiskID());
                if (record.HasSessionReady()) {
                    jobs[ev->GetRecipientRewrite()] = disk;
                    if (!waitingGroup) {
                        waitingGroup = disk.GroupID;
                    }
                }
                if (holdOther && waitingGroup && disk.GroupID != *waitingGroup && record.GetFinished()) {
                    otherPages.push_back(std::move(ev));
                    return false;
                }
            } else if (current == node && holdReady && type == TEvBlobStorage::EvFullSyncBaselineReady &&
                    jobs.contains(ev->Sender) && jobs.at(ev->Sender).GroupID == *waitingGroup) {
                ready.push_back(std::move(ev));
                return false;
            } else if (observeReads && type == TEvBlobStorage::EvVSync && ev->Sender == job) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSync>()->Record;
                if (record.HasReadAfter()) {
                    UNIT_ASSERT_C(record.GetConfirmSyncState(), "New reads must wait for the local cutover commit");
                    requester = VDiskIDFromVDiskID(record.GetSourceVDiskID());
                }
            } else if (current == node && type == TEvBlobStorage::EvSyncerFullSyncedWithPeer && waitingGroup &&
                    ev->Get<TEvSyncerFullSyncedWithPeer>()->VDiskId.GroupID == *waitingGroup) {
                coordinator = ev->GetRecipientRewrite();
            } else if (type == TEvBlobStorage::EvCallOsiris && ev->Sender == coordinator) {
                osiris = true;
            }
            return true;
        };
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(ready.size(), 7);
        job = ready.front()->Sender;
        const auto peer = jobs.at(job);
        observeReads = true;
        constexpr ui64 tablet = 4322;
        env.WithQueueId(peer, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
            for (ui32 generation : {1u, 2u}) {
                const auto reply = env.SyncQuery<TEvBlobStorage::TEvVBlockResult, TEvBlobStorage::TEvVBlock>(
                        queue, tablet, generation, peer, TInstant::Max());
                UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrProto::OK);
                env.Sim(TDuration::Seconds(2));
            }
        });
        UNIT_ASSERT_C(!otherPages.empty(), "The other VDisk must copy its baseline while this group waits for quorum");

        // Release a baseline quorum including the chosen provider while the other VDisk holds the only slot.
        holdReady = false;
        for (size_t i = 0; i + 1 < ready.size(); ++i) {
            env.Runtime->Send(std::move(ready[i]), node);
        }
        env.Sim(TDuration::Seconds(2));
        UNIT_ASSERT(!coordinator && !requester);

        holdOther = false;
        for (auto& ev : otherPages) {
            env.Runtime->Send(std::move(ev), node);
        }
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(osiris && requester);
        env.Runtime->FilterFunction = {};
        env.WithQueueId(*requester, NKikimrBlobStorage::GetFastRead, [&](TActorId queue) {
            const auto reply = env.SyncQuery<TEvBlobStorage::TEvVGetBlockResult, TEvBlobStorage::TEvVGetBlock>(
                    queue, tablet, *requester, TInstant::Max());
            UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetGeneration(), 2);
        });
    }

    Y_UNIT_TEST(OsirisWaitsForUnselectedWriteAndDiscardsItsStagedBarrier) {
        TEnvironmentSetup env({
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .EnablePhantomFlagStorage = true,
        });
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const auto info = env.GetGroupInfo(env.GetGroups().front());
        const ui32 node = info->GetActorId(0).NodeId();
        const TVDiskID recoveringDisk = info->GetVDiskId(0);
        const TVDiskID slow = info->GetVDiskId(1);
        const TActorId slowService = info->GetActorId(1);
        const TLogoBlobID blob(555, 1, 1, 0, 1024, 0);
        env.PutBlob(info->GroupID.GetRawId(), blob, TString(blob.BlobSize(), 'B'));
        env.WithQueueId(slow, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
            const auto response = env.SyncQuery<TEvBlobStorage::TEvVBlockResult, TEvBlobStorage::TEvVBlock>(
                    queue, 42, 1, slow, TInstant::Max());
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::OK);
        });
        WipeNodeAndRestart(env, node);

        std::unique_ptr<IEventHandle> write;
        std::vector<std::unique_ptr<IEventHandle>> ready;
        bool hold = true;
        TActorId coordinator, slowJob, spool;
        std::optional<TSyncState> barrierEnd;
        bool staged = false;
        auto containsBarrier = [&](const TString& data) {
            bool found = false;
            auto ignore = [](const auto*) {};
            auto barrier = [&](const NSyncLog::TBarrierRec* rec) {
                found |= rec->TabletId == blob.TabletID() && rec->Channel == blob.Channel() && !rec->Hard &&
                        rec->CollectGeneration == blob.Generation() && rec->CollectStep == blob.Step();
            };
            if (!data.empty()) {
                NSyncLog::TFragmentReader(data).ForEach(ignore, ignore, barrier, ignore);
            }
            return found;
        };
        THashMap<TActorId, ui32> approvals;
        TBlobStorageGroupInfo::TGroupVDisks committed(&info->GetTopology());
        ui32 osiris = 0;
        env.Runtime->FilterFunction = [&](ui32 current, std::unique_ptr<IEventHandle>& ev) {
            // Other peers cannot supply the barrier during recovery. The selected peers stay connected to R.
            if (current == slowService.NodeId() && ev->Recipient == slowService &&
                    ev->GetTypeRewrite() == TEvBlobStorage::EvVSync && !ev->Get<TEvBlobStorage::TEvVSync>()->Record.HasReadAfter()) {
                return false;
            }
            if (current != node) {
                return true;
            }
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvVSyncFullResult: {
                    const auto& record = ev->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
                    if (record.HasSessionReady() && VDiskIDFromVDiskID(record.GetVDiskID()) == slow) {
                        slowJob = ev->GetRecipientRewrite();
                    }
                    break;
                }
                case NSyncer::TEvTailAppend::EventType: {
                    const auto& fragment = *ev->Get<NSyncer::TEvTailAppend>();
                    if (ev->Sender == slowJob && containsBarrier(fragment.Data)) {
                        spool = ev->GetRecipientRewrite();
                        barrierEnd = fragment.End;
                    }
                    break;
                }
                case NSyncer::TEvTailAppended::EventType:
                    if (barrierEnd && ev->Sender == spool && ev->Get<NSyncer::TEvTailAppended>()->End == *barrierEnd) {
                        staged = true;
                    }
                    break;
                case TEvBlobStorage::EvLocalSyncData:
                    UNIT_ASSERT(!containsBarrier(ev->Get<TEvLocalSyncData>()->Data));
                    if (hold && !write && ev->Get<TEvLocalSyncData>()->VDiskID == slow) {
                        write = std::move(ev);
                        return false;
                    }
                    break;
                case TEvBlobStorage::EvFullSyncBaselineReady:
                    if (hold) {
                        ready.push_back(std::move(ev));
                        return false;
                    }
                    break;
                case TEvBlobStorage::EvDrainFullSyncTail:
                    ++approvals[ev->Sender];
                    break;
                case TEvBlobStorage::EvSyncerFullSyncedWithPeer: {
                    coordinator = ev->GetRecipientRewrite();
                    const auto disk = ev->Get<TEvSyncerFullSyncedWithPeer>()->VDiskId;
                    committed |= TBlobStorageGroupInfo::TGroupVDisks(&info->GetTopology(), disk);
                    break;
                }
                case TEvBlobStorage::EvCallOsiris:
                    ++osiris;
                    break;
            }
            return true;
        };
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(write);
        UNIT_ASSERT(!ready.empty());
        UNIT_ASSERT(slowJob);

        env.WithQueueId(slow, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
            const auto response = env.SyncQuery<TEvBlobStorage::TEvVCollectGarbageResult, TEvBlobStorage::TEvVCollectGarbage>(
                    queue, blob.TabletID(), 1, 1, blob.Channel(), true, blob.Generation(), blob.Step(), false,
                    nullptr, nullptr, slow, TInstant::Max());
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::OK);
        });
        env.Sim(TDuration::Seconds(2));
        UNIT_ASSERT_C(staged, "The slow peer must stage the covering soft barrier before quorum selection");

        hold = false;
        auto lastBaseline = std::move(ready.back());
        ready.pop_back();
        for (auto& ev : ready) {
            env.Runtime->Send(std::move(ev), node);
        }
        env.Sim(TDuration::Seconds(2));
        UNIT_ASSERT(approvals.empty());
        env.Runtime->Send(std::move(lastBaseline), node);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(TBlobStorageGroupInfo::CheckGeometryQuorumForGroup(committed));
        UNIT_ASSERT_VALUES_EQUAL(committed.GetNumSetItems(), approvals.at(coordinator));
        UNIT_ASSERT_VALUES_EQUAL(osiris, 0);

        env.Runtime->Send(std::move(write), node);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(osiris, 1);
        const TKeyBarrier barrier(blob.TabletID(), blob.Channel(), 1, 1, false);
        env.WithQueueId(recoveringDisk, NKikimrBlobStorage::GetFastRead, [&](TActorId queue) {
            auto result = env.SyncQuery<TEvBlobStorage::TEvVGetBarrierResult, TEvBlobStorage::TEvVGetBarrier>(
                    queue, recoveringDisk, barrier, barrier, nullptr, false);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.KeysSize(), 0);
        });
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(HealthyPeersFinishRecoveryDespiteFlappingQuorumMember) {
        TEnvironmentSetup env({
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .EnablePhantomFlagStorage = true,
        });
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const auto info = env.GetGroupInfo(env.GetGroups().front());
        const auto recoveringDisk = info->GetVDiskId(0);
        const auto slow = info->GetVDiskId(1);
        const auto flaky = info->GetVDiskId(2);
        const ui32 node = info->GetActorId(recoveringDisk).NodeId();
        WipeNodeAndRestart(env, node);

        THashMap<TVDiskID, TActorId> healthyJobs;
        THashSet<TActorId> flakyJobs;
        TBlobStorageGroupInfo::TGroupVDisks durable(&info->GetTopology());
        std::unique_ptr<IEventHandle> slowPage;
        bool holdSlow = true, osiris = false;
        ui32 flakyDrains = 0;
        TActorId firstProvider;
        std::optional<TSyncState> checkpoint, resumed;
        env.Runtime->FilterFunction = [&](ui32 current, std::unique_ptr<IEventHandle>& ev) {
            const auto type = ev->GetTypeRewrite();
            if (current == node && !osiris) {
                if (type == TEvBlobStorage::EvVSyncFullResult) {
                    const auto& record = ev->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
                    const auto disk = VDiskIDFromVDiskID(record.GetVDiskID());
                    if (record.HasSessionReady()) {
                        const auto id = ev->GetRecipientRewrite();
                        if (disk == flaky) {
                            flakyJobs.insert(id);
                        } else {
                            UNIT_ASSERT_VALUES_EQUAL_C(healthyJobs.emplace(disk, id).first->second, id, disk);
                        }
                    }
                    if (holdSlow && disk == slow && record.GetFinished()) {
                        slowPage = std::move(ev);
                        return false;
                    }
                } else if (type == TEvBlobStorage::EvDrainFullSyncTail && flakyJobs.contains(ev->GetRecipientRewrite())) {
                    ++flakyDrains;
                    return false;
                } else if (type == TEvBlobStorage::EvSyncerFullSyncedWithPeer) {
                    const auto& msg = *ev->Get<TEvSyncerFullSyncedWithPeer>();
                    durable |= TBlobStorageGroupInfo::TGroupVDisks(&info->GetTopology(), msg.VDiskId);
                    if (!checkpoint) {
                        firstProvider = info->GetActorId(msg.VDiskId);
                        checkpoint = msg.State.SyncState;
                    }
                } else if (type == TEvBlobStorage::EvCallOsiris) {
                    osiris = true;
                }
            }
            if (osiris && !resumed && ev->Recipient == firstProvider && type == TEvBlobStorage::EvVSync) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSync>()->Record;
                if (!record.HasReadAfter() && VDiskIDFromVDiskID(record.GetSourceVDiskID()) == recoveringDisk) {
                    resumed = SyncStateFromSyncState(record.GetSyncState());
                }
            }
            return true;
        };
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(slowPage && flakyDrains == 1 && !osiris);
        UNIT_ASSERT_VALUES_EQUAL(durable.GetNumSetItems(), 5);
        const auto flakyNode = info->GetActorId(flaky).NodeId();
        env.RestartNode(flakyNode);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(flakyDrains >= 2 && !osiris);
        env.StopNode(flakyNode);
        holdSlow = false;
        env.Runtime->Send(std::move(slowPage), node);
        env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT(osiris && checkpoint && resumed);
        UNIT_ASSERT(TBlobStorageGroupInfo::CheckGeometryQuorumForGroup(durable));
        UNIT_ASSERT(!durable[info->GetOrderNumber(flaky)]);
        UNIT_ASSERT(resumed->Guid == checkpoint->Guid && resumed->SyncedLsn >= checkpoint->SyncedLsn);
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(SchedulerResumesAdoptedTailAfterOsiris) { TestSchedulerAdoptsRecoveredCursor(ERecoveryPeer::ReturningRealm); }
    Y_UNIT_TEST(SchedulerResumesSerialPeerFromCommittedCursor) { TestSchedulerAdoptsRecoveredCursor(ERecoveryPeer::Serial); }

    Y_UNIT_TEST(ReadOnlyRestartWithMissingPeerGuid) {
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        });
        const TVDiskIdShort diskSlot(0, 0, 0);
        const TVDiskIdShort peerSlot(0, 1, 0);

        // Block the peer's GUID survey so it cannot publish its own GUID until we restart it.
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncGuid) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSyncGuid>()->Record;
                return record.HasInfo() || TVDiskIdShort(VDiskIDFromVDiskID(record.GetSourceVDiskID())) != peerSlot;
            }
            return true;
        };
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(env.GetGroups().front());
        const TVDiskID disk = info->GetVDiskId(diskSlot);
        const TVDiskID peer = info->GetVDiskId(peerSlot);
        const ui32 peerNode = info->GetActorId(peerSlot).NodeId();
        ui32 nodeId, pdiskId, vslotId;
        std::tie(nodeId, pdiskId, vslotId) = DecomposeVDiskServiceId(info->GetActorId(diskSlot));
        std::optional<NSyncer::TOutcome> recovered;

        // Let the peer publish its Final GUID to the other VDisks, while keeping it unknown to the VDisk under test.
        env.Runtime->FilterFunction = [&](ui32 recipientNode, std::unique_ptr<IEventHandle>& ev) {
            const ui32 type = ev->GetTypeRewrite();
            if (recipientNode == nodeId && ev->Sender.NodeId() == peerNode &&
                    (type == TEvBlobStorage::EvVSyncGuid || type == TEvBlobStorage::EvVSyncGuidResult)) {
                return false;
            }
            if (recipientNode == nodeId && type == TEvBlobStorage::EvVDiskGuidRecovered) {
                recovered.emplace(ev->Get<TEvVDiskGuidRecovered>()->Outcome);
            }
            return true;
        };
        env.RestartNode(peerNode);
        env.Sim(TDuration::Minutes(1));

        const auto readPeerGuid = [&](const TVDiskIdShort& slot) -> NKikimrBlobStorage::TEvVSyncGuidResult {
            std::unique_ptr<TEvBlobStorage::TEvVSyncGuidResult> reply = env.SyncQuery<TEvBlobStorage::TEvVSyncGuidResult, TEvBlobStorage::TEvVSyncGuid>(
                info->GetActorId(slot), peer, info->GetVDiskId(slot));
            UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrProto::OK);
            return std::move(reply->Record);
        };
        const NKikimrBlobStorage::TSyncGuidInfo original = readPeerGuid(peerSlot).GetReadInfo();
        UNIT_ASSERT_VALUES_EQUAL(original.GetState(), NKikimrBlobStorage::TSyncGuidInfo::Final);
        UNIT_ASSERT_VALUES_EQUAL(readPeerGuid(diskSlot).GetReadInfo().GetState(), NKikimrBlobStorage::TSyncGuidInfo::Empty);

        // Restart in read-only mode and check that recovery succeeds without storing the peer GUID.
        recovered.reset();
        env.SetVDiskReadOnly(nodeId, pdiskId, vslotId, disk, true);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(recovered);
        UNIT_ASSERT_C(recovered->Decision == NSyncer::EDecision::Good, recovered->ToString());
        UNIT_ASSERT_VALUES_EQUAL(readPeerGuid(diskSlot).GetReadInfo().GetState(), NKikimrBlobStorage::TSyncGuidInfo::Empty);

        // Keep a publication received in read-only mode visible only through ReadInfo.
        const TActorId edge = env.Runtime->AllocateEdgeActor(nodeId);
        env.Runtime->Send(new IEventHandle(info->GetActorId(diskSlot), edge,
            new TEvBlobStorage::TEvVSyncGuid(peer, disk, original.GetGuid(), NKikimrBlobStorage::TSyncGuidInfo::Final)), nodeId);
        env.Sim(TDuration::Seconds(1));
        const NKikimrBlobStorage::TEvVSyncGuidResult volatileReply = readPeerGuid(diskSlot);
        UNIT_ASSERT_VALUES_EQUAL(volatileReply.GetReadInfo().GetState(), NKikimrBlobStorage::TSyncGuidInfo::Final);
        UNIT_ASSERT_VALUES_EQUAL(volatileReply.GetReadInfo().GetGuid(), original.GetGuid());
        UNIT_ASSERT_VALUES_EQUAL(volatileReply.GetFinalGuids().Get(info->GetOrderNumber(peerSlot)), 0);
        env.Runtime->DestroyActor(edge);

        // Restart in writable mode and check that the VDisk imports the peer GUID from the other VDisks.
        env.SetVDiskReadOnly(nodeId, pdiskId, vslotId, disk, false);
        env.Sim(TDuration::Minutes(1));
        const NKikimrBlobStorage::TSyncGuidInfo restored = readPeerGuid(diskSlot).GetReadInfo();
        UNIT_ASSERT_VALUES_EQUAL(restored.GetState(), NKikimrBlobStorage::TSyncGuidInfo::Final);
        UNIT_ASSERT_VALUES_EQUAL(restored.GetGuid(), original.GetGuid());

        // A publication from the peer can replace the imported Final GUID.
        const ui64 replacementGuid = original.GetGuid() + 1;
        const auto writeResult = env.SyncQuery<TEvBlobStorage::TEvVSyncGuidResult, TEvBlobStorage::TEvVSyncGuid>(
            info->GetActorId(diskSlot), peer, disk, replacementGuid, NKikimrBlobStorage::TSyncGuidInfo::Final);
        UNIT_ASSERT_VALUES_EQUAL(writeResult->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(readPeerGuid(diskSlot).GetReadInfo().GetGuid(), replacementGuid);
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(ForeignFinalGuidConflictsDoNotBlockRestart) {
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        });
        const TVDiskIdShort diskSlot(0, 0, 0);
        const TVDiskIdShort peerSlot(0, 1, 0);

        // Block the peer's GUID survey so it cannot publish its own GUID until we restart it.
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncGuid) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSyncGuid>()->Record;
                return record.HasInfo() || TVDiskIdShort(VDiskIDFromVDiskID(record.GetSourceVDiskID())) != peerSlot;
            }
            return true;
        };
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(env.GetGroups().front());
        const TVDiskID peer = info->GetVDiskId(peerSlot);
        const ui32 nodeId = info->GetActorId(diskSlot).NodeId();
        const ui32 peerNode = info->GetActorId(peerSlot).NodeId();
        const ui32 peerOrder = info->GetOrderNumber(peerSlot);
        ui64 originalGuid = 0;
        ui32 surveyRepliesWithPeerGuid = 0;
        std::optional<NSyncer::TOutcome> recovered;

        // Let the peer publish its Final GUID to the other VDisks, while keeping it unknown to the VDisk under test.
        env.Runtime->FilterFunction = [&](ui32 recipientNode, std::unique_ptr<IEventHandle>& ev) {
            const ui32 type = ev->GetTypeRewrite();
            if (recipientNode == nodeId && ev->Sender.NodeId() == peerNode &&
                    (type == TEvBlobStorage::EvVSyncGuid || type == TEvBlobStorage::EvVSyncGuidResult)) {
                return false;
            }
            if (recipientNode != nodeId || !originalGuid || recovered) {
                return true;
            }
            switch (type) {
                case TEvBlobStorage::EvVSyncGuidResult: {
                    NKikimrBlobStorage::TEvVSyncGuidResult& record = ev->Get<TEvBlobStorage::TEvVSyncGuidResult>()->Record;
                    if (record.GetStatus() != NKikimrProto::OK || !record.HasReadInfo()) {
                        break;
                    }
                    google::protobuf::RepeatedField<ui64>& guids = *record.MutableFinalGuids();
                    UNIT_ASSERT_VALUES_EQUAL(guids.size(), info->GetTotalVDisksNum());
                    if (guids.Get(peerOrder) == originalGuid && ++surveyRepliesWithPeerGuid == 1) {
                        guids.Set(peerOrder, originalGuid + 1);
                    }
                    break;
                }
                case TEvBlobStorage::EvVDiskGuidRecovered:
                    recovered.emplace(ev->Get<TEvVDiskGuidRecovered>()->Outcome);
                    break;
            }
            return true;
        };
        env.RestartNode(peerNode);
        env.Sim(TDuration::Minutes(1));

        const auto readPeerGuid = [&](const TVDiskIdShort& slot) -> NKikimrBlobStorage::TSyncGuidInfo {
            const auto reply = env.SyncQuery<TEvBlobStorage::TEvVSyncGuidResult, TEvBlobStorage::TEvVSyncGuid>(
                info->GetActorId(slot), peer, info->GetVDiskId(slot));
            UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT(reply->Record.HasReadInfo());
            return reply->Record.GetReadInfo();
        };
        const NKikimrBlobStorage::TSyncGuidInfo original = readPeerGuid(peerSlot);
        UNIT_ASSERT_VALUES_EQUAL(original.GetState(), NKikimrBlobStorage::TSyncGuidInfo::Final);
        UNIT_ASSERT_VALUES_EQUAL(readPeerGuid(diskSlot).GetState(), NKikimrBlobStorage::TSyncGuidInfo::Empty);

        // Restart with conflicting survey replies and verify that the disputed entry stays empty.
        originalGuid = original.GetGuid();
        env.RestartNode(nodeId);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_C(surveyRepliesWithPeerGuid >= 2, "Expected two conflicting GUID survey replies");
        UNIT_ASSERT(recovered);
        UNIT_ASSERT_C(recovered->Decision == NSyncer::EDecision::Good, recovered->ToString());
        UNIT_ASSERT_VALUES_EQUAL(readPeerGuid(diskSlot).GetState(), NKikimrBlobStorage::TSyncGuidInfo::Empty);
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(DuringFullSync) { TestRestart(ERestartPoint::FullSync); }
    Y_UNIT_TEST(DuringOsiris) { TestRestart(ERestartPoint::OsirisWriteReply); }
    Y_UNIT_TEST(AfterOsirisBeforeFinalCommit) { TestRestart(ERestartPoint::OsirisDone); }
    Y_UNIT_TEST(AfterFinalCommitBeforeReplication) { TestRestart(ERestartPoint::RecoveryCommitted); }
    Y_UNIT_TEST(DuringGuidPublicationBeforeLostCommit) { TestRestart(ERestartPoint::GuidPublicationBeforeLost); }
    Y_UNIT_TEST(DuringGuidPublicationWithPersistedLost) { TestRestart(ERestartPoint::GuidPublicationWithLost); }
    Y_UNIT_TEST(GuidPublicationPreservesDbBirthLsn) { TestRestart(ERestartPoint::GuidPublicationWithFinal); }
}
