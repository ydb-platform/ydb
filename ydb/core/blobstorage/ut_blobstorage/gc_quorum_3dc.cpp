#include <ydb/core/blobstorage/dsproxy/dsproxy.h>
#include <ydb/core/blobstorage/syncer/group_state.h>
#include <ydb/core/blobstorage/syncer/syncer.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/vdisk/localrecovery/localrecovery_public.h>
#include <ydb/core/blobstorage/vdisk/metadata/metadata_actor.h>
#include <ydb/core/blobstorage/vdisk/scrub/scrub_actor.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_data.h>
#include <ydb/core/blobstorage/vdisk/syncer/guid_proxyobtain.h>
#include <ydb/library/testlib/helpers.h>

#include <array>
#include <map>
#include <random>
#include <set>

Y_UNIT_TEST_SUITE(Mirror3dc) {

    bool HasKeep(TEnvironmentSetup& env, TActorId client, const TVDiskID& disk, const TLogoBlobID& kept) {
        using TEv = TEvBlobStorage;
        bool keep = false;
        env.WithQueueId(disk, NKikimrBlobStorage::GetFastRead, [&](TActorId queue) {
            const auto deadline = env.Now() + TDuration::Seconds(30);
            auto query = TEv::TEvVGet::CreateExtremeIndexQuery(disk, deadline, NKikimrBlobStorage::FastRead);
            query->AddExtremeQuery(kept, 0, 0);
            env.Runtime->Send(new IEventHandle(queue, client, query.release()), client.NodeId());
            const auto response = env.WaitForEdgeActorEvent<TEv::TEvVGetResult>(client, false, deadline);
            UNIT_ASSERT(response);
            const auto& record = response->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), 1);
            const auto& item = record.GetResult(0);
            UNIT_ASSERT_VALUES_EQUAL(LogoBlobIDFromLogoBlobID(item.GetBlobID()), kept);
            keep = item.GetKeep();
        });
        return keep;
    }

    Y_UNIT_TEST(SoloWaitsForInheritedKeep) {
        using TGroupState = NKikimrBlobStorage::TGroupState;
        using TDataCenterState = NKikimrBlobStorage::TDataCenterState;
        using TEv = TEvBlobStorage;
        TFeatureFlags flags;
        flags.SetEnableVDiskGroupConfigPersistence(true);
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .FeatureFlags = flags,
        });
        auto& runtime = env.Runtime;
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        const ui32 groupId = env.GetGroups().front();
        const auto normal = env.GetGroupInfo(groupId);
        const TString data = "payload";
        const TLogoBlobID kept(100500, 1, 1, 0, data.size(), 0);
        // Keep the controller available when disconnecting the second realm.
        ui32 survivor = 0;
        for (const auto& slot : normal->GetVDisks()) {
            if (normal->GetActorId(slot.OrderNumber).NodeId() == env.Settings.ControllerNodeId) {
                survivor = slot.VDiskIdShort.FailRealm;
            }
        }
        ui32 primary = 0;
        while (primary < 3 && normal->GetVDiskInSubgroup(primary, kept.Hash()).FailRealm != survivor) {
            ++primary;
        }
        UNIT_ASSERT_LT(primary, 3u);
        const TVDiskID lagging = normal->GetVDiskInSubgroup(primary, kept.Hash());
        // Put a control blob on the same primary to verify that the barrier really advances.
        TLogoBlobID obsolete;
        for (ui32 cookie = 0; cookie < 1000; ++cookie) {
            TLogoBlobID candidate(kept.TabletID(), 1, 2, kept.Channel(), data.size(), cookie);
            if (normal->GetVDiskInSubgroup(primary, candidate.Hash()) == lagging) {
                obsolete = candidate;
                break;
            }
        }
        UNIT_ASSERT(obsolete);
        const TActorId client = runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);

        // Place the data in all three realms before setting Keep. The transition's repair
        // scan has no missing part to restore in the surviving realm.
        for (ui32 part = 0; part < 3; ++part) {
            for (const auto& id : {kept, obsolete}) {
                env.PutBlob(normal->GetVDiskInSubgroup(part, id.Hash()), TLogoBlobID(id, part + 1), data);
            }
        }

        // Keep is written only to the other two realms. B and C pull it into Hull.
        // A holds the local data part and misses the first generation boundary.
        bool sawLocalFullSync = false;
        bool resumeSync = false;
        auto allowSync = [&](const auto& record, bool full) {
            const auto& source = record.GetSourceVDiskID();
            if (source.GetRing() != survivor || source.GetDomain() != lagging.FailDomain) {
                return true;
            }
            sawLocalFullSync |= full && record.GetTargetVDiskID().GetRing() == survivor
                && source.GetGroupGeneration() >= normal->GroupGeneration + 2;
            return record.GetTargetVDiskID().GetRing() == survivor && resumeSync;
        };
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> delayedSync;
        runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& event) {
            switch (event->GetTypeRewrite()) {
                case TEv::EvVCollectGarbage: {
                    const auto& record = event->Get<TEv::TEvVCollectGarbage>()->Record;
                    return !record.KeepSize() || record.GetVDiskID().GetRing() != survivor;
                }
                case TEv::EvVSync:
                case TEv::EvVSyncFull: {
                    bool allowed = event->GetTypeRewrite() == TEv::EvVSync
                        ? allowSync(event->Get<TEv::TEvVSync>()->Record, false)
                        : allowSync(event->Get<TEv::TEvVSyncFull>()->Record, true);
                    if (resumeSync && !allowed) {
                        auto undelivered = IEventHandle::ForwardOnNondelivery(std::move(event),
                            TEvents::TEvUndelivered::Disconnected);
                        if (undelivered) {
                            runtime->Send(undelivered.release(), node);
                        }
                        return false;
                    }
                    if (!allowed) {
                        delayedSync.emplace_back(node, std::move(event));
                        return false;
                    }
                    return true;
                }
                default:
                    return true;
            }
        };

        Y_DEFER { runtime->FilterFunction = {}; };
        runtime->WrapInActorContext(client, [&] {
            SendToBSProxy(client, normal->GroupID, new TEv::TEvCollectGarbage(
                kept.TabletID(), kept.Generation(), 1, kept.Channel(), false, 0, 0,
                new TVector<TLogoBlobID>{kept}, nullptr, env.Now() + TDuration::Seconds(30), false));
        });
        auto gc = env.WaitForEdgeActorEvent<TEv::TEvCollectGarbageResult>(client, false);
        UNIT_ASSERT_VALUES_EQUAL(gc->Get()->Status, NKikimrProto::OK);
        env.Sim(TDuration::Seconds(30));

        for (const auto& slot : normal->GetVDisks()) {
            const TVDiskID disk = normal->GetVDiskId(slot.OrderNumber);
            if (disk.FailRealm == survivor) {
                UNIT_ASSERT_VALUES_EQUAL(HasKeep(env, client, disk, kept), disk != lagging);
            }
        }

        // Let BSC establish the intermediate copy guarantee and move the group to Solo.
        NKikimrBlobStorage::TConfigRequest request;
        auto* policy = request.AddCommand()->MutableDefineDataCenterStates();
        const auto config = env.FetchBaseConfig();
        for (const auto& group : config.GetGroup()) {
            if (group.GetGroupId() == groupId) {
                UNIT_ASSERT_VALUES_EQUAL(group.FailRealmsSize(), 3);
                for (ui32 realm = 0; realm < 3; ++realm) {
                    if (realm != survivor) {
                        auto* dc = policy->AddDataCenter();
                        dc->SetName(group.GetFailRealms(realm).GetDataCenter());
                        dc->SetState(TDataCenterState::EXCLUDED);
                    }
                }
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(policy->DataCenterSize(), 2);
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        env.Sim(TDuration::Seconds(60));
        const auto before = env.GetGroupInfo(groupId);
        UNIT_ASSERT_VALUES_EQUAL(ui32(before->GetMirror3dcState().State), ui32(TGroupState::DC_FAILURE_INV1));
        UNIT_ASSERT(!HasKeep(env, client, before->GetVDiskId(normal->GetOrderNumber(lagging)), kept));
        UNIT_ASSERT(!delayedSync.empty());
        // Kill the other Included realm before A can acknowledge this generation.
        // Neither the excluded realm nor the original Keep recipients may feed A.
        std::set<ui32> disconnected;
        for (const auto& slot : before->GetVDisks()) {
            const ui32 realm = slot.VDiskIdShort.FailRealm;
            if (realm != survivor && before->IsFailRealmIncluded(realm)) {
                disconnected.insert(before->GetActorId(slot.OrderNumber).NodeId());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(disconnected.size(), 3);
        for (ui32 node : disconnected) {
            env.StopNode(node);
        }
        resumeSync = true;
        for (auto& [node, event] : delayedSync) {
            if (!disconnected.contains(node)) {
                runtime->Schedule(runtime->GetClock(), event.release(), nullptr, node);
            }
        }
        for (ui32 i = 0; i < 60 && env.GetGroupInfo(groupId)->GetMirror3dcState().State != TGroupState::DC_SOLO_INV1; ++i) {
            env.Sim(TDuration::Seconds(10));
        }
        const auto solo = env.GetGroupInfo(groupId);
        UNIT_ASSERT_VALUES_EQUAL(ui32(solo->GetMirror3dcState().State), ui32(TGroupState::DC_SOLO_INV1));
        UNIT_ASSERT_VALUES_EQUAL(ui32(solo->GetFailRealmState(survivor)), ui32(TDataCenterState::INCLUDED));

        UNIT_ASSERT(sawLocalFullSync);
        const TVDiskID disk = solo->GetVDiskId(normal->GetOrderNumber(lagging));
        UNIT_ASSERT(HasKeep(env, client, disk, kept));
        runtime->FilterFunction = {};
        runtime->WrapInActorContext(client, [&] {
            SendToBSProxy(client, solo->GroupID, new TEv::TEvCollectGarbage(
                kept.TabletID(), kept.Generation(), 2, kept.Channel(), true, obsolete.Generation(), obsolete.Step(),
                nullptr, nullptr, env.Now() + TDuration::Seconds(30), false));
        });
        auto collected = env.WaitForEdgeActorEvent<TEv::TEvCollectGarbageResult>(client, false);
        UNIT_ASSERT_VALUES_EQUAL(collected->Get()->Status, NKikimrProto::OK);
        env.Sim(TDuration::Seconds(30));
        const auto service = solo->GetActorId(disk);
        env.CompactVDisk(service);
        env.CheckBlob(service, disk, TLogoBlobID(kept, primary + 1), data);
        env.CheckBlob(service, disk, TLogoBlobID(obsolete, primary + 1), data, NKikimrProto::NODATA);
    }

    void RestartRealm(TEnvironmentSetup& env, const TBlobStorageGroupInfo& info, ui32 realm) {
        for (const auto& disk : info.GetVDisks()) {
            if (disk.VDiskIdShort.FailRealm == realm) {
                const auto [node, pdisk, slot] = DecomposeVDiskServiceId(info.GetActorId(disk.OrderNumber));
                env.Runtime->Send(IEventHandle::Create(MakeBlobStorageNodeWardenID(node), {},
                    NActors::NewEvent<TEvBlobStorage::TEvAskRestartVDisk>(pdisk, info.GetVDiskId(disk.OrderNumber))), node);
            }
        }
        env.Sim(TDuration::Minutes(1));
    }

    struct TSoloRecoveryEnv : TEnvironmentSetup {
        ui32 GroupId;
        TIntrusivePtr<TBlobStorageGroupInfo> Initial;
        std::map<ui32, ui32> Realms;
        std::array<TString, 3> DataCenters;
        ui32 Survivor;
        ui32 Other;

        static TSettings MakeSettings(bool persist) {
            TFeatureFlags flags;
            flags.SetEnableVDiskGroupConfigPersistence(persist);
            return {.NodeCount = 9, .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
                .FeatureFlags = flags, .TrackSharedQuotaInPDiskMock = true};
        }

        explicit TSoloRecoveryEnv(ui32* beforeFirstCheckpoint = nullptr, bool persist = true)
            : TEnvironmentSetup(MakeSettings(persist))
        {
            if (beforeFirstCheckpoint) {
                Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
                    if (dst != Settings.ControllerNodeId && event->GetTypeRewrite() == TEvBlobStorage::EvCommitVDiskMetadata) {
                        const auto& cfg = event->Get<TEvCommitVDiskMetadata>()->GroupConfig;
                        if (cfg && !cfg->HasPendingMetadataSourceRealms()) {
                            if (!*beforeFirstCheckpoint) {
                                *beforeFirstCheckpoint = dst;
                            }
                            return dst != *beforeFirstCheckpoint;
                        }
                    }
                    return true;
                };
            }
            Y_DEFER { Runtime->FilterFunction = {}; };
            CreateBoxAndPool(1, 1);
            Sim(TDuration::Seconds(30));
            GroupId = GetGroups().front();
            Initial = CurrentGroup();
            for (const auto& disk : Initial->GetVDisks()) {
                Realms.emplace(Initial->GetActorId(disk.OrderNumber).NodeId(), disk.VDiskIdShort.FailRealm);
            }
            // Keep the controller available when disconnecting the other realm.
            Survivor = Realms.at(Settings.ControllerNodeId);
            Other = (Survivor + 1) % 3;
            const auto base = FetchBaseConfig();
            UNIT_ASSERT_VALUES_EQUAL(base.GroupSize(), 1);
            const auto& group = base.GetGroup(0);
            UNIT_ASSERT_VALUES_EQUAL(group.GetGroupId(), GroupId);
            UNIT_ASSERT_VALUES_EQUAL(group.FailRealmsSize(), 3);
            for (ui32 realm = 0; realm < 3; ++realm) {
                DataCenters[realm] = group.GetFailRealms(realm).GetDataCenter();
            }
        }

        TIntrusivePtr<TBlobStorageGroupInfo> CurrentGroup() {
            return GetGroupInfo(GroupId);
        }

        void SetPolicy(const std::set<ui32>& included, bool targetInv2 = false) {
            NKikimrBlobStorage::TConfigRequest request;
            if (targetInv2) {
                auto* pool = request.AddCommand()->MutableUpdateStoragePoolSettings();
                pool->SetBoxId(1);
                pool->SetStoragePoolId(1);
                pool->MutableSettings()->SetTargetInvariant(NKikimrBlobStorage::TGroupState::INVARIANT_2);
            }
            auto* change = request.AddCommand()->MutableDefineDataCenterStates();
            for (ui32 realm = 0; realm < 3; ++realm) {
                if (!included.contains(realm)) {
                    auto* dc = change->AddDataCenter();
                    dc->SetName(DataCenters[realm]);
                    dc->SetState(NKikimrBlobStorage::TDataCenterState::EXCLUDED);
                }
            }
            const auto response = Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        }

        void RenamePool() {
            NKikimrBlobStorage::TConfigRequest read;
            auto* command = read.AddCommand()->MutableReadStoragePool();
            command->SetBoxId(1);
            command->AddStoragePoolId(1);
            const auto response = Invoke(read);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(0).StoragePoolSize(), 1);
            NKikimrBlobStorage::TConfigRequest update;
            auto* pool = update.AddCommand()->MutableDefineStoragePool();
            pool->CopyFrom(response.GetStatus(0).GetStoragePool(0));
            pool->SetName("renamed-pool");
            const auto result = Invoke(update);
            UNIT_ASSERT_C(result.GetSuccess(), result.DebugString());
        }

        void ConnectOther(bool up) {
            for (const auto& [node, realm] : Realms) {
                if (realm == Other) {
                    if (up) {
                        StartNode(node);
                    } else {
                        StopNode(node);
                    }
                }
            }
        }

        ui32 PutParts(const TLogoBlobID& kept, const TString& data) {
            ui32 primary = 3;
            for (ui32 part = 0; part < 3; ++part) {
                const auto disk = Initial->GetVDiskInSubgroup(part, kept.Hash());
                PutBlob(disk, TLogoBlobID(kept, part + 1), data);
                if (disk.FailRealm == Survivor) {
                    primary = part;
                }
            }
            UNIT_ASSERT_LT(primary, 3u);
            return primary;
        }
    };

    Y_UNIT_TEST(AssimilateExportsLocallyAppliedHardBarrier) {
        using TEv = TEvBlobStorage;
        TSoloRecoveryEnv env;
        const TString data = "obsolete";
        const TLogoBlobID id(100500, 1, 2, 0, data.size(), 0);
        const auto disk = env.Initial->GetVDiskInSubgroup(0, id.Hash());
        const auto service = env.Initial->GetActorId(env.Initial->GetOrderNumber(disk));
        env.PutBlob(disk, TLogoBlobID(id, 1), data);

        // Only this VDisk receives the commands. A single ingress bit can never confirm the soft barrier.
        auto write = [&](bool hard, ui32 gen, ui32 counter, ui32 collectGen, ui32 step) {
            env.WithQueueId(disk, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
                const auto edge = env.Runtime->AllocateEdgeActor(queue.NodeId());
                auto request = std::make_unique<TEv::TEvVCollectGarbage>(id.TabletID(), gen, counter, id.Channel(),
                    true, collectGen, step, hard, nullptr, nullptr, disk, env.Now() + TDuration::Seconds(30));
                env.Runtime->Send(IEventHandle::Create(queue, edge, request.release()), queue.NodeId());
                auto reply = env.WaitForEdgeActorEvent<TEv::TEvVCollectGarbageResult>(edge);
                UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrProto::OK);
            });
        };
        auto check = [&](bool deleted) {
            for (bool reverse : {false, true}) {
                const auto edge = env.Runtime->AllocateEdgeActor(service.NodeId());
                auto request = std::make_unique<TEv::TEvVAssimilate>(disk, std::nullopt, std::nullopt, std::nullopt,
                    /*ignoreDecommitState=*/true, reverse);
                env.Runtime->Send(IEventHandle::Create(service, edge, request.release()), service.NodeId());
                auto reply = env.WaitForEdgeActorEvent<TEv::TEvVAssimilateResult>(edge);
                const auto& record = reply->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(record.BlobsSize(), 0);
                UNIT_ASSERT_VALUES_EQUAL(record.BarriersSize(), 1);
                const auto& barrier = record.GetBarriers(0);
                UNIT_ASSERT_VALUES_EQUAL(barrier.GetTabletId(), id.TabletID());
                UNIT_ASSERT_VALUES_EQUAL(barrier.GetChannel(), id.Channel());
                UNIT_ASSERT(!barrier.HasSoft());
                UNIT_ASSERT(barrier.HasHard());
                const auto& hard = barrier.GetHard();
                UNIT_ASSERT_VALUES_EQUAL(hard.GetRecordGeneration(), deleted ? Max<ui32>() : 7u);
                UNIT_ASSERT_VALUES_EQUAL(hard.GetPerGenerationCounter(), deleted ? Max<ui32>() : 11u);
                UNIT_ASSERT_VALUES_EQUAL(hard.GetCollectGeneration(), deleted ? Max<ui32>() : id.Generation());
                UNIT_ASSERT_VALUES_EQUAL(hard.GetCollectStep(), deleted ? Max<ui32>() : id.Step());
            }
        };
        write(false, 7, 10, id.Generation(), id.Step() + 1);
        write(true, 7, 11, id.Generation(), id.Step());
        check(false);
        write(true, Max<ui32>(), Max<ui32>(), Max<ui32>(), Max<ui32>());
        check(true);
    }

    Y_UNIT_TEST(RepairReissuesBarriersAfterKeep) {
        using TEv = TEvBlobStorage;
        using G = NKikimrBlobStorage::TGroupState;
        TSoloRecoveryEnv env;
        const auto client = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);
        const TString data = "live";
        const TLogoBlobID kept(100500, 1, 2, 0, data.size(), 0);
        const ui32 primary = env.PutParts(kept, data);
        Y_DEFER { env.Runtime->FilterFunction = {}; };

        // A+C acknowledge both barriers in NORMAL. B can pull their ingress but never
        // contributes a bit of its own. After excluding C neither mask has quorum.
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEv::EvVCollectGarbage) {
                const auto& record = event->Get<TEv::TEvVCollectGarbage>()->Record;
                return record.GetVDiskID().GetRing() != env.Other;
            }
            return true;
        };
        for (bool hard : {true, false}) {
            env.Runtime->WrapInActorContext(client, [&] {
                SendToBSProxy(client, env.Initial->GroupID, new TEv::TEvCollectGarbage(kept.TabletID(), 7,
                    hard ? 10 : 11, kept.Channel(), true, 1, hard ? 1 : 2,
                    hard ? nullptr : new TVector<TLogoBlobID>{kept}, nullptr, env.Now() + TDuration::Seconds(30), false, hard));
            });
            auto gc = env.WaitForEdgeActorEvent<TEv::TEvCollectGarbageResult>(client, false);
            UNIT_ASSERT_VALUES_EQUAL(gc->Get()->Status, NKikimrProto::OK);
        }
        env.Sim(TDuration::Minutes(1));

        bool allowKeep = false;
        bool rejectedKeep = false;
        bool confirmedKeep = false;
        bool sawSoft = false;
        bool sawHard = false;
        TActorId waitingForKeep;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            const auto type = event->GetTypeRewrite();
            if (type == TEv::EvAssimilateResult) {
                auto& page = *event->Get<TEv::TEvAssimilateResult>();
                if (!page.Barriers.empty()) {
                    page.Blobs.clear(); // force the Keep onto a subsequent page
                }
            } else if (type == TEv::EvCollectGarbage) {
                const auto& gc = *event->Get<TEv::TEvCollectGarbage>();
                if (gc.WriteSource != TWriteSource::SyncerMergeGC) {
                    return true;
                }
                UNIT_ASSERT(gc.ForceGroupGeneration && gc.RequirePromotionQuorum && gc.IgnoreBlock);
                UNIT_ASSERT_VALUES_EQUAL(gc.TabletId, kept.TabletID());
                UNIT_ASSERT_VALUES_EQUAL(gc.RecordGeneration, 7);
                UNIT_ASSERT_VALUES_EQUAL(gc.PerGenerationCounter, gc.Hard ? 10 : 11);
                if (!gc.Collect) {
                    UNIT_ASSERT(gc.Keep && gc.Keep->size() == 1 && gc.Keep->front() == kept);
                    waitingForKeep = event->Sender;
                } else {
                    UNIT_ASSERT(confirmedKeep);
                    UNIT_ASSERT_VALUES_EQUAL(gc.CollectGeneration, 1);
                    UNIT_ASSERT_VALUES_EQUAL(gc.CollectStep, gc.Hard ? 1 : 2);
                    (gc.Hard ? sawHard : sawSoft) = true;
                }
            } else if (type == TEv::EvCollectGarbageResult && event->GetRecipientRewrite() == waitingForKeep) {
                auto& reply = *event->Get<TEv::TEvCollectGarbageResult>();
                UNIT_ASSERT_VALUES_EQUAL(reply.Status, NKikimrProto::OK);
                waitingForKeep = {};
                if (allowKeep) {
                    confirmedKeep = true;
                } else {
                    reply.Status = NKikimrProto::ERROR;
                    rejectedKeep = true;
                }
            }
            return true;
        };
        env.SetPolicy({env.Survivor, env.Other});
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(rejectedKeep && !sawSoft && !sawHard);
        UNIT_ASSERT_VALUES_EQUAL(ui32(env.CurrentGroup()->GetMirror3dcState().State), ui32(G::DC_FAILURE));
        allowKeep = true;
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(sawSoft && sawHard);
        const auto info = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(ui32(info->GetMirror3dcState().State), ui32(G::DC_FAILURE_INV1));
        env.Runtime->FilterFunction = {};
        // Discard all in-memory cutoffs in the included realms and read the rebuilt views.
        RestartRealm(env, *info, env.Survivor);
        RestartRealm(env, *info, env.Other);
        UNIT_ASSERT(HasKeep(env, client, info->GetVDiskInSubgroup(primary, kept.Hash()), kept));
        env.Runtime->WrapInActorContext(client, [&] {
            SendToBSProxy(client, info->GroupID, new TEv::TEvAssimilate(std::nullopt, std::nullopt, std::nullopt, true, true));
        });
        auto page = env.WaitForEdgeActorEvent<TEv::TEvAssimilateResult>(client, false);
        UNIT_ASSERT_VALUES_EQUAL(page->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(page->Get()->Barriers.size(), 1);
        const auto& barrier = page->Get()->Barriers.front();
        UNIT_ASSERT_VALUES_EQUAL(barrier.Soft.PerGenerationCounter, 11);
        UNIT_ASSERT_VALUES_EQUAL(barrier.Hard.PerGenerationCounter, 10);
    }

    auto ReadDiskStatus(TSoloRecoveryEnv& env, ui32 order) {
        const auto info = env.CurrentGroup();
        const auto service = info->GetActorId(order);
        const auto edge = env.Runtime->AllocateEdgeActor(service.NodeId());
        env.Runtime->Send(new IEventHandle(service, edge,
            new TEvBlobStorage::TEvVStatus(info->GetVDiskId(order))), service.NodeId());
        auto reply = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVStatusResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrProto::OK);
        return reply->Get()->Record;
    }

    Y_UNIT_TEST_TWIN(PoolRenameKeepsHealthyDiskReadyDuringSync, persist) {
        TSoloRecoveryEnv env(nullptr, persist);
        const auto node = env.Initial->GetActorId(0).NodeId();
        UNIT_ASSERT_VALUES_EQUAL(ReadDiskStatus(env, 0).GetDurabilityReplicated(), persist);
        bool blocked = false;
        bool ready = false;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            if (dst == node && event->GetTypeRewrite() == TEvBlobStorage::EvPeerSyncedForGeneration) {
                blocked = true;
                return false;
            }
            if (dst == node && event->GetTypeRewrite() == TEvBlobStorage::EvStatusUpdate) {
                const auto status = event->Get<TEvStatusUpdate>()->Status;
                UNIT_ASSERT_VALUES_EQUAL(status, NKikimrBlobStorage::READY);
                ready = true;
            }
            return true;
        };
        env.RenamePool();
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT(!persist || ready);
        UNIT_ASSERT_VALUES_EQUAL(blocked, persist);
        const auto status = ReadDiskStatus(env, 0);
        UNIT_ASSERT(status.GetReplicated());
        UNIT_ASSERT_VALUES_EQUAL(status.HasDurabilityReplicated(), persist);
        UNIT_ASSERT(!status.GetDurabilityReplicated());
        UNIT_ASSERT_VALUES_EQUAL(status.GetReadyToDropDonors(), !persist);
    }

    Y_UNIT_TEST(DonorCleanupReadinessDoesNotAllowDataCenterTransitions) {
        TSoloRecoveryEnv env(nullptr, false);
        const auto status = ReadDiskStatus(env, 0);
        UNIT_ASSERT(status.GetReplicated() && status.GetReadyToDropDonors());
        UNIT_ASSERT(!status.HasDurabilityReplicated());
        env.SetPolicy({env.Survivor, env.Other});
        env.Sim(TDuration::Minutes(1));
        const auto group = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(group->GroupGeneration, env.Initial->GroupGeneration);
        UNIT_ASSERT(group->IsInNormalState());
    }

    Y_UNIT_TEST(StaleCacheWaitsForStoredGenerationWithoutAnotherRestart) {
        using TEv = TEvBlobStorage;
        TSoloRecoveryEnv env;
        const ui32 order = env.Initial->GetActorId(0).NodeId() == env.Settings.ControllerNodeId ? 1 : 0;
        const auto node = env.Initial->GetActorId(order).NodeId();
        env.StopNode(node);
        ui32 recoveries = 0;
        bool started = false;
        bool committed = false;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            if (dst != node) {
                return true;
            }
            switch (event->GetTypeRewrite()) {
                case TEv::EvLocalRecoveryDone: {
                    // Model a checkpoint one pool rename ahead of NodeWarden's cache.
                    ++recoveries;
                    auto& entry = event->Get<TEv::TEvLocalRecoveryDone>()->MetadataEntryPoint;
                    UNIT_ASSERT(entry.HasGroupConfig());
                    entry.MutableGroupConfig()->MutableCurrentGroup()->SetGroupGeneration(env.Initial->GroupGeneration + 1);
                    break;
                }
                case TEv::EvStatusUpdate:
                    UNIT_ASSERT_UNEQUAL(event->Get<TEvStatusUpdate>()->Status, NKikimrBlobStorage::ERROR);
                    break;
                case TEv::EvCommitVDiskMetadata:
                    committed = true;
                    break;
                case TEv::EvSyncGuidRecoveryDone:
                    UNIT_ASSERT(event->Get<TEvSyncGuidRecoveryDone>()->IntactRestart);
                    started = true;
                    break;
            }
            return true;
        };
        env.StartNode(node);
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(recoveries, 1u);
        UNIT_ASSERT(!committed && !started);
        env.RenamePool();
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(recoveries, 1u);
        UNIT_ASSERT(committed && started);
        UNIT_ASSERT(ReadDiskStatus(env, order).GetDurabilityReplicated());
    }

    Y_UNIT_TEST_TWIN(SameGenerationPlacementChangeOnRestart, persist) {
        using TEv = TEvBlobStorage;
        TSoloRecoveryEnv env(nullptr, persist);
        const ui32 order = env.Initial->GetActorId(0).NodeId() == env.Settings.ControllerNodeId ? 1 : 0;
        const auto node = env.Initial->GetActorId(order).NodeId();
        env.StopNode(node);
        bool changed = false;
        bool error = false;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            if (dst == node && event->GetTypeRewrite() == TEv::EvLocalRecoveryDone) {
                auto* recovered = event->Get<TEv::TEvLocalRecoveryDone>();
                // A V1 move without a generation bump can leave a checkpoint from before the flag was disabled.
                auto stored = MakeVDiskGroupConfig(*env.Initial, recovered->VDiskIncarnationGuid.Guid);
                stored.MutableCurrentGroup()->MutableRings(0)->MutableFailDomains(0)->MutableVDiskLocations(0)->SetNodeID(99);
                *recovered->MetadataEntryPoint.MutableGroupConfig() = std::move(stored);
                changed = true;
            } else if (dst == node && event->GetTypeRewrite() == TEv::EvStatusUpdate) {
                error |= event->Get<TEvStatusUpdate>()->Status == NKikimrBlobStorage::ERROR;
            }
            return true;
        };
        env.StartNode(node);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(changed);
        UNIT_ASSERT_VALUES_EQUAL(error, persist);
        if (!persist) {
            const auto status = ReadDiskStatus(env, order);
            UNIT_ASSERT(status.GetReplicated());
            UNIT_ASSERT(!status.HasDurabilityReplicated());
        }
    }

    Y_UNIT_TEST(OfflineAcrossMultipleGroupChanges) {
        using G = NKikimrBlobStorage::TGroupState;
        using TEv = TEvBlobStorage;
        TSoloRecoveryEnv env;
        const auto client = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);
        const TString data = "offline";
        const TLogoBlobID kept(100501, 1, 1, 0, data.size(), 0);
        // Keep D=2+2 available even with the primary offline. No repair
        // should have to restore a data part to the stopped node.
        ui32 order = env.Initial->GetTotalVDisksNum();
        for (ui32 i = 0; i < env.Initial->Type.BlobSubgroupSize(); ++i) {
            const auto disk = env.Initial->GetVDiskInSubgroup(i, kept.Hash());
            env.PutBlob(disk, TLogoBlobID(kept, i % 3 + 1), data);
            if (i < 3 && disk.FailRealm == env.Other) {
                order = env.Initial->GetOrderNumber(disk);
            }
        }
        UNIT_ASSERT_LT(order, env.Initial->GetTotalVDisksNum());
        const auto node = env.Initial->GetActorId(order).NodeId();
        UNIT_ASSERT_UNEQUAL(node, env.Settings.ControllerNodeId);
        env.StopNode(node);
        env.Runtime->WrapInActorContext(client, [&] {
            SendToBSProxy(client, env.Initial->GroupID, new TEv::TEvCollectGarbage(kept.TabletID(), 1, 1,
                kept.Channel(), false, 0, 0, new TVector<TLogoBlobID>{kept}, nullptr, env.Now() + TDuration::Seconds(30), false));
        });
        auto gc = env.WaitForEdgeActorEvent<TEv::TEvCollectGarbageResult>(client, false);
        UNIT_ASSERT_VALUES_EQUAL(gc->Get()->Status, NKikimrProto::OK);

        // NORMAL -> DC_FAILURE -> INV1 -> INV2_PENDING -> INV2, with no
        // notifications to the offline disk and no change of its incarnation.
        env.SetPolicy({env.Survivor, env.Other}, true);
        env.Sim(TDuration::Minutes(3));
        const auto current = env.CurrentGroup();
        const auto g = current->GroupGeneration;
        UNIT_ASSERT_VALUES_EQUAL(ui32(current->GetMirror3dcState().State), ui32(G::DC_FAILURE_INV2));
        UNIT_ASSERT_GE(g, env.Initial->GroupGeneration + 4);
        bool intact = false;
        bool ready = false;
        bool release = false;
        std::vector<std::unique_ptr<IEventHandle>> delayed;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            const auto type = event->GetTypeRewrite();
            if (dst == node && type == TEv::EvCommitVDiskMetadata) {
                const auto& cfg = event->Get<TEvCommitVDiskMetadata>()->GroupConfig;
                if (cfg && cfg->GetCurrentGroup().GetGroupGeneration() == g) {
                    if (!cfg->HasPendingMetadataSourceRealms()) {
                        UNIT_ASSERT(release && intact);
                        ready = true;
                    } else {
                        UNIT_ASSERT(NeedsMetadataSnapshot(*cfg));
                    }
                }
            } else if (dst == node && type == TEv::EvSyncGuidRecoveryDone) {
                intact = event->Get<TEvSyncGuidRecoveryDone>()->IntactRestart;
            } else if (dst == node && type == TEv::EvPeerSyncedForGeneration && !release) {
                const auto* report = event->Get<TEvPeerSyncedForGeneration>();
                UNIT_ASSERT_VALUES_EQUAL(report->Peer.GroupGeneration, g);
                UNIT_ASSERT(report->HasSnapshot);
                delayed.push_back(std::move(event));
                return false;
            }
            return true;
        };
        env.StartNode(node);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(intact);
        UNIT_ASSERT(!ready);
        UNIT_ASSERT(!delayed.empty());
        release = true;
        for (auto& event : delayed) {
            env.Runtime->Schedule(env.Runtime->GetClock(), event.release(), nullptr, node);
        }
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(ready);
        UNIT_ASSERT(HasKeep(env, client, current->GetVDiskId(order), kept));
    }

    Y_UNIT_TEST(OfflinePrimaryBlocksExclusionUntilRepair) {
        using G = NKikimrBlobStorage::TGroupState;
        using TEv = TEvBlobStorage;
        TSoloRecoveryEnv env;
        const ui32 a = env.Other;
        const ui32 b = env.Survivor;
        const TString data = "repair after missing primary";
        const TLogoBlobID id(100502, 1, 1, 0, data.size(), 0);
        ui32 part = 0;
        while (part < 3 && env.Initial->GetVDiskInSubgroup(part, id.Hash()).FailRealm != a) {
            ++part;
        }
        UNIT_ASSERT_LT(part, 3u);
        const auto primary = env.Initial->GetVDiskInSubgroup(part, id.Hash());
        const auto service = env.Initial->GetActorId(primary);

        // A proxy ACK in NORMAL while all of A is down requires 2+2 on B and C.
        env.ConnectOther(false);
        env.PutBlob(env.GroupId, id, data);
        for (const auto& [node, realm] : env.Realms) {
            if (realm == a && node != service.NodeId()) {
                env.StartNode(node);
            }
        }
        env.Sim(TDuration::Minutes(1));
        bool scanned = false;
        bool failed = false;
        bool repaired = false;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEv::EvAssimilateResult) {
                for (const auto& blob : event->Get<TEv::TEvAssimilateResult>()->Blobs) {
                    if (blob.Id == id && blob.PartDisks.size() == 3 && !blob.PartDisks[part]) {
                        scanned = blob.PartDisks[(part + 1) % 3] && blob.PartDisks[(part + 2) % 3];
                    }
                }
            } else if (event->GetTypeRewrite() == TEv::EvMirror3dcRepairScanResult) {
                const auto status = event->Get<NGroupSyncer::TEvMirror3dcRepairScanResult>()->Status;
                failed |= scanned && status != NKikimrProto::OK;
                repaired |= status == NKikimrProto::OK;
            }
            return true;
        };
        env.SetPolicy({a, b});
        env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT_VALUES_EQUAL(ui32(env.CurrentGroup()->GetMirror3dcState().State), ui32(G::DC_FAILURE));
        UNIT_ASSERT(scanned);
        UNIT_ASSERT(failed);
        UNIT_ASSERT(!repaired);

        env.StartNode(service.NodeId());
        env.Sim(TDuration::Minutes(3));
        UNIT_ASSERT(repaired);
        const auto current = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(ui32(current->GetMirror3dcState().State), ui32(G::DC_FAILURE_INV1));
        TString encrypted = data;
        char* buffer = encrypted.Detach();
        Encrypt(buffer, buffer, 0, encrypted.size(), id, *env.Initial);
        env.CheckBlob(service, current->GetVDiskId(env.Initial->GetOrderNumber(primary)), TLogoBlobID(id, part + 1), encrypted);
    }

    Y_UNIT_TEST(OfflineAcrossFailureConfirmsGuidAndInheritsKeepLocally) {
        using G = NKikimrBlobStorage::TGroupState;
        using TEv = TEvBlobStorage;
        TSoloRecoveryEnv env;
        const ui32 a = env.Survivor;
        const ui32 b = env.Other;
        const auto client = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);
        const TString data = "intact after gap";
        const TLogoBlobID id(100503, 1, 1, 0, data.size(), 0);
        ui32 order = env.Initial->GetTotalVDisksNum();
        // Keep enough data copies for repair to finish without the missing disk.
        for (ui32 i = 0; i < env.Initial->Type.BlobSubgroupSize(); ++i) {
            const auto disk = env.Initial->GetVDiskInSubgroup(i, id.Hash());
            env.PutBlob(disk, TLogoBlobID(id, i % 3 + 1), data);
            const auto index = env.Initial->GetOrderNumber(disk);
            if (disk.FailRealm == a && env.Initial->GetActorId(index).NodeId() != env.Settings.ControllerNodeId) {
                order = index;
            }
        }
        UNIT_ASSERT_LT(order, env.Initial->GetTotalVDisksNum());
        const auto node = env.Initial->GetActorId(order).NodeId();
        env.StopNode(node);
        env.Runtime->WrapInActorContext(client, [&] {
            SendToBSProxy(client, env.Initial->GroupID, new TEv::TEvCollectGarbage(id.TabletID(), 1, 1,
                id.Channel(), false, 0, 0, new TVector<TLogoBlobID>{id}, nullptr, env.Now() + TDuration::Seconds(30), false));
        });
        auto gc = env.WaitForEdgeActorEvent<TEv::TEvCollectGarbageResult>(client, false);
        UNIT_ASSERT_VALUES_EQUAL(gc->Get()->Status, NKikimrProto::OK);
        env.SetPolicy({a, b});
        env.Sim(TDuration::Minutes(2));
        const auto before = env.CurrentGroup();
        const auto generation = before->GroupGeneration;
        UNIT_ASSERT_VALUES_EQUAL(generation, env.Initial->GroupGeneration + 2);
        UNIT_ASSERT_VALUES_EQUAL(ui32(before->GetMirror3dcState().State), ui32(G::DC_FAILURE_INV1));
        env.ConnectOther(false);

        std::set<ui32> finals, localSnapshots;
        std::unique_ptr<IEventHandle> lastFinal;
        bool releaseFinal = false;
        bool intact = false;
        bool committed = false;
        bool hold = true;
        std::vector<std::unique_ptr<IEventHandle>> delayed;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            if (dst != node) {
                return true;
            }
            const auto type = event->GetTypeRewrite();
            if (type == TEv::EvVDiskGuidObtained) {
                const auto* reply = event->Get<TEvVDiskGuidObtained>();
                const auto& peer = reply->VDiskId;
                if (peer.GroupGeneration == generation && peer.FailRealm == a
                        && reply->State == NKikimrBlobStorage::TSyncGuidInfo::Final) {
                    finals.insert(peer.FailDomain);
                    if (finals.size() == 3 && !releaseFinal) {
                        lastFinal = std::move(event);
                        return false;
                    }
                }
            } else if (type == TEv::EvSyncGuidRecoveryDone) {
                intact |= event->Get<TEvSyncGuidRecoveryDone>()->IntactRestart;
            } else if (type == TEv::EvPeerSyncedForGeneration && hold) {
                const auto* reply = event->Get<TEvPeerSyncedForGeneration>();
                if (reply->Peer.GroupGeneration == generation && reply->HasSnapshot) {
                    if (reply->Peer.FailRealm == a) {
                        localSnapshots.insert(reply->Peer.FailDomain);
                        delayed.push_back(std::move(event));
                    }
                    return false;
                }
            } else if (type == TEv::EvCommitVDiskMetadata) {
                const auto& cfg = event->Get<TEvCommitVDiskMetadata>()->GroupConfig;
                committed |= cfg && cfg->GetCurrentGroup().GetGroupGeneration() == generation
                    && !cfg->HasPendingMetadataSourceRealms();
            }
            return true;
        };
        env.StartNode(node);
        env.SetPolicy({a});
        env.Sim(TDuration::Minutes(1));
        // INV1 requires all three Final replies in A. Keep B disconnected
        // throughout both GUID recovery and the subsequent FullSync.
        UNIT_ASSERT_VALUES_EQUAL(finals.size(), 3u);
        UNIT_ASSERT(lastFinal);
        UNIT_ASSERT(!intact);
        UNIT_ASSERT(!committed);
        UNIT_ASSERT_VALUES_EQUAL(env.CurrentGroup()->GroupGeneration, generation);
        releaseFinal = true;
        env.Runtime->Schedule(env.Runtime->GetClock(), lastFinal.release(), nullptr, node);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(intact);
        UNIT_ASSERT_VALUES_EQUAL(localSnapshots.size(), 2u);
        UNIT_ASSERT(!delayed.empty());
        UNIT_ASSERT(!committed);
        UNIT_ASSERT_VALUES_EQUAL(env.CurrentGroup()->GroupGeneration, generation);
        hold = false;
        for (auto& event : delayed) {
            env.Runtime->Schedule(env.Runtime->GetClock(), event.release(), nullptr, node);
        }
        env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT(committed);
        const auto solo = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(ui32(solo->GetMirror3dcState().State), ui32(G::DC_SOLO_INV1));
        UNIT_ASSERT(HasKeep(env, client, solo->GetVDiskId(order), id));
    }

    Y_UNIT_TEST(OfflineBeforeFirstCheckpointConfirmsLocalFinalWithoutRemoteRealm) {
        using G = NKikimrBlobStorage::TGroupState;
        using TEv = TEvBlobStorage;
        ui32 node = 0;
        TSoloRecoveryEnv env(&node);
        UNIT_ASSERT(node);
        const ui32 a = env.Realms.at(node);
        ui32 b = (a + 1) % 3;
        if (b == env.Survivor) {
            b = (a + 2) % 3; // Keep the controller up when B is lost.
        }
        env.StopNode(node);
        env.SetPolicy({a, b});
        env.Sim(TDuration::Minutes(2));
        const auto group = env.CurrentGroup();
        const auto generation = group->GroupGeneration;
        UNIT_ASSERT(group->GetMirror3dcState().State == G::DC_FAILURE_INV1);
        UNIT_ASSERT_VALUES_EQUAL(generation, env.Initial->GroupGeneration + 2);
        for (const auto& [peer, realm] : env.Realms) {
            if (realm == b) {
                env.StopNode(peer);
            }
        }

        ui64 localFinal = 0;
        std::set<ui32> finals, snapshots;
        bool intact = false;
        bool polled = false;
        bool release = false;
        bool voted = false;
        std::vector<std::unique_ptr<IEventHandle>> delayed;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            const auto type = event->GetTypeRewrite();
            if (type == TEv::EvVStatusResult && event->Sender.NodeId() == node) {
                const auto& status = event->Get<TEv::TEvVStatusResult>()->Record;
                if (status.GetVDiskID().GetGroupGeneration() == generation) {
                    if (status.GetDurabilityReplicated()) {
                        UNIT_ASSERT(release);
                        voted = true;
                    }
                    polled |= intact;
                }
            }
            if (dst != node) {
                return true;
            }
            if (type == TEv::EvLocalRecoveryDone) {
                const auto* recovered = event->Get<TEv::TEvLocalRecoveryDone>();
                const auto& state = recovered->SyncerData->LocalSyncerState;
                UNIT_ASSERT(state.State == NKikimrBlobStorage::TLocalGuidInfo::Final);
                localFinal = state.Guid.Guid;
                const auto& cfg = recovered->MetadataEntryPoint.GetGroupConfig();
                UNIT_ASSERT_VALUES_EQUAL(cfg.GetCurrentGroup().GetGroupGeneration(), env.Initial->GroupGeneration);
                UNIT_ASSERT(cfg.HasPendingMetadataSourceRealms());
            } else if (type == TEv::EvVDiskGuidObtained) {
                const auto* reply = event->Get<TEvVDiskGuidObtained>();
                if (reply->VDiskId.FailRealm != a || reply->VDiskId.GroupGeneration != generation) {
                    return false;
                }
                UNIT_ASSERT(reply->State == NKikimrBlobStorage::TSyncGuidInfo::Final);
                UNIT_ASSERT_VALUES_EQUAL(reply->Guid.Guid, localFinal);
                finals.insert(reply->VDiskId.FailDomain);
            } else if (type == TEv::EvSyncGuidRecoveryDone) {
                UNIT_ASSERT_VALUES_EQUAL(finals.size(), 3u);
                intact = event->Get<TEvSyncGuidRecoveryDone>()->IntactRestart;
            } else if (!release && type == TEv::EvPeerSyncedForGeneration) {
                const auto* report = event->Get<TEvPeerSyncedForGeneration>();
                if (report->Peer.GroupGeneration == generation && report->Peer.FailRealm == a && report->HasSnapshot
                        && report->HasGenerationStartLsn) {
                    snapshots.insert(report->Peer.FailDomain);
                    delayed.push_back(std::move(event));
                }
                return false; // GUID recovery alone must not grant durability.
            }
            return true;
        };
        env.StartNode(node);
        env.SetPolicy({a});
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(localFinal && intact && polled);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(env.CurrentGroup()->GroupGeneration, generation);
        release = true;
        for (auto& event : delayed) {
            env.Runtime->Schedule(env.Runtime->GetClock(), event.release(), nullptr, node);
        }
        env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT(voted);
        UNIT_ASSERT(env.CurrentGroup()->GetMirror3dcState().State == G::DC_SOLO_INV1);
    }

    enum class ERestartWindow {
        BeforeMetadataSync,
        BeforeActiveCommit,
        DuringGuidSurvey,
    };

    void CheckRestartWindow(ERestartWindow window) {
        using G = NKikimrBlobStorage::TGroupState;
        using TEv = TEvBlobStorage;
        TSoloRecoveryEnv env;
        const bool cancel = window == ERestartWindow::BeforeActiveCommit;
        const bool survey = window == ERestartWindow::DuringGuidSurvey;
        const auto node = env.Settings.ControllerNodeId;
        const auto survivor = env.Survivor;
        const auto other = env.Other;
        ui32 order = 0;
        for (const auto& disk : env.Initial->GetVDisks()) {
            if (env.Initial->GetActorId(disk.OrderNumber).NodeId() == node) {
                order = disk.OrderNumber;
                break;
            }
        }
        const auto [nodeId, pdisk, slot] = DecomposeVDiskServiceId(env.Initial->GetActorId(order));
        UNIT_ASSERT_VALUES_EQUAL(nodeId, node);
        auto restart = [&](const TBlobStorageGroupInfo& info) {
            env.Runtime->Send(IEventHandle::Create(MakeBlobStorageNodeWardenID(node), {},
                NActors::NewEvent<TEv::TEvAskRestartVDisk>(pdisk, info.GetVDiskId(order))), node);
        };
        if (cancel) {
            env.SetPolicy({survivor});
        } else if (survey) {
            env.SetPolicy({survivor, other});
        }
        env.Sim(TDuration::Minutes(2));
        const auto initial = env.CurrentGroup();
        const ui32 generation = initial->GroupGeneration + (survey ? 1 : 2);
        bool hold = true;
        bool voted = false;
        bool blocked = false;
        bool intact = false;
        bool fresh = false;
        std::vector<std::unique_ptr<IEventHandle>> stale, replies;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            const auto type = event->GetTypeRewrite();
            if (type == TEv::EvVStatusResult) {
                const auto& status = event->Get<TEv::TEvVStatusResult>()->Record;
                if (status.HasVDiskID() && status.GetVDiskID().GetRing() == survivor
                        && status.GetVDiskID().GetDomain() == env.Initial->GetVDiskId(order).FailDomain) {
                    voted |= status.GetVDiskID().GetGroupGeneration() == generation - 1 && status.GetDurabilityReplicated();
                    fresh |= !hold && status.GetVDiskID().GetGroupGeneration() == generation
                        && status.GetReplicated() && status.GetDurabilityReplicated();
                }
                if (cancel && status.GetVDiskID().GetGroupGeneration() == generation
                        && status.GetVDiskID().GetRing() == other) {
                    return false; // keep the group in active recovery until the second failure
                }
            }
            // The other realm could otherwise promote the group past PENDING
            // while this disk is still surveying GUIDs.
            if (hold && survey && type == TEv::EvPeerSyncedForGeneration && env.Realms.at(dst) == other
                    && event->Get<TEvPeerSyncedForGeneration>()->Peer.GroupGeneration == generation) {
                return false;
            }
            if (dst != node) {
                return true;
            }
            if (type == TEv::EvSyncGuidRecoveryDone) {
                intact |= event->Get<TEvSyncGuidRecoveryDone>()->IntactRestart;
            } else if (hold && cancel && type == TEv::EvCommitVDiskMetadata && event->Cookie == generation) {
                // NodeWarden has switched to the active generation, the disk still has PENDING.
                blocked = true;
                return false;
            } else if (hold && !cancel && !survey && type == TEv::EvPeerSyncedForGeneration
                    && event->Get<TEvPeerSyncedForGeneration>()->Peer.GroupGeneration == generation) {
                blocked = true;
                return false;
            } else if (hold && survey && type == TEv::EvVDiskGuidObtained) {
                const auto& disk = event->Get<TEvVDiskGuidObtained>()->VDiskId;
                if (disk.GroupGeneration == generation - 1) {
                    blocked = true;
                    stale.push_back(std::move(event));
                } else if (disk.GroupGeneration == generation && disk.FailRealm == survivor) {
                    replies.push_back(std::move(event));
                }
                return false;
            }
            return true;
        };
        if (survey) {
            restart(*initial);
            env.Sim(TDuration::Seconds(2));
            UNIT_ASSERT(blocked && !intact);
        }
        env.SetPolicy({survivor, other}, survey);
        env.Sim(TDuration::Minutes(1));
        const auto before = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(before->GroupGeneration, generation);
        UNIT_ASSERT(before->GetMirror3dcState().State == (cancel ? G::DC_SOLO_RECOVERY_INV1
            : survey ? G::DC_FAILURE_INV2_PENDING : G::DC_FAILURE_INV1));
        UNIT_ASSERT(blocked);
        if (cancel) {
            UNIT_ASSERT(voted);
        }
        env.ConnectOther(false);
        hold = false;
        if (survey) {
            UNIT_ASSERT(!stale.empty() && !replies.empty());
            for (auto& reply : stale) {
                env.Runtime->Schedule(env.Runtime->GetClock(), reply.release(), nullptr, node);
            }
            env.Sim(TDuration::Seconds(1));
            UNIT_ASSERT(!intact);
            for (auto& reply : replies) {
                env.Runtime->Schedule(env.Runtime->GetClock(), reply.release(), nullptr, node);
            }
        } else {
            restart(*before);
        }
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_C(intact, "LocalFinal could not be confirmed on the surviving realm");
        env.SetPolicy({survivor});
        env.Sim(TDuration::Minutes(2));
        if (cancel) {
            UNIT_ASSERT(fresh);
        }
        const auto solo = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(solo->GroupGeneration, generation + (survey ? 2 : 1));
        UNIT_ASSERT(solo->GetMirror3dcState().State == (survey ? G::DC_SOLO_INV2 : G::DC_SOLO_INV1));
    }

    Y_UNIT_TEST(RestartWindowBeforeMetadataSync) {
        CheckRestartWindow(ERestartWindow::BeforeMetadataSync);
    }

    Y_UNIT_TEST(RestartWindowBeforeActiveCommit) {
        CheckRestartWindow(ERestartWindow::BeforeActiveCommit);
    }

    Y_UNIT_TEST(RestartWindowDuringGuidSurvey) {
        CheckRestartWindow(ERestartWindow::DuringGuidSurvey);
    }

    Y_UNIT_TEST(RestartWindowDurabilityVoteWaitsForMetadataCommitAndScrub) {
        using G = NKikimrBlobStorage::TGroupState;
        using TEv = TEvBlobStorage;
        TSoloRecoveryEnv env;
        const auto node = env.Settings.ControllerNodeId;
        env.SetPolicy({env.Survivor});
        env.Sim(TDuration::Minutes(2));
        const auto pending = env.CurrentGroup()->GroupGeneration + 1;
        TActorId skeleton;
        std::optional<ui64> cookie;
        std::unique_ptr<IEventHandle> ack;
        bool allowVote = false;
        bool voted = false;
        ui32 probes = 0;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            const auto type = event->GetTypeRewrite();
            if (dst == node && type == TEv::EvCommitVDiskMetadata) {
                const auto& config = event->Get<TEvCommitVDiskMetadata>()->GroupConfig;
                if (config && config->GetCurrentGroup().GetGroupGeneration() == pending) {
                    if (!config->HasPendingMetadataSourceRealms()) {
                        skeleton = event->Sender;
                        cookie = event->Cookie;
                    }
                }
            } else if (dst == node && type == TEv::EvCommitVDiskMetadataDone
                    && cookie == event->Cookie && !ack) {
                ack = std::move(event);
                return false;
            } else if (type == TEv::EvVStatusResult && event->Sender.NodeId() == node) {
                const auto& status = event->Get<TEv::TEvVStatusResult>()->Record;
                if (status.GetVDiskID().GetGroupGeneration() == pending && status.GetStatus() == NKikimrProto::OK) {
                    ++probes;
                    if (status.GetDurabilityReplicated()) {
                        UNIT_ASSERT(allowVote);
                        voted = true;
                    }
                }
            }
            return true;
        };
        env.SetPolicy({env.Survivor, env.Other});
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(ack && probes);
        UNIT_ASSERT(env.CurrentGroup()->GetMirror3dcState().State == G::DC_SOLO_RECOVERY_INV1_PENDING);

        // Committing the metadata does not override a newer scrub failure.
        auto scrub = [&](bool unreadable) {
            env.Runtime->Send(IEventHandle::Create(skeleton, {},
                NActors::NewEvent<TEvReportScrubStatus>(unreadable)), node);
            env.Sim(TDuration::Seconds(2));
        };
        scrub(true);
        probes = 0;
        cookie.reset();
        env.Runtime->Send(std::move(ack), node);
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT(probes);
        UNIT_ASSERT_VALUES_EQUAL(env.CurrentGroup()->GroupGeneration, pending);
        allowVote = true;
        scrub(false);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(voted);
        UNIT_ASSERT(env.CurrentGroup()->GroupGeneration > pending);
    }

    void CheckRestartAfterPoolRename(EMirror3dcGroupState state) {
        using G = NKikimrBlobStorage::TGroupState;
        using TEv = TEvBlobStorage;
        TSoloRecoveryEnv env;
        const auto survivor = env.Survivor;
        const auto other = env.Other;
        const bool cancel = state == G::DC_SOLO_RECOVERY_INV1 || state == G::DC_SOLO_RECOVERY_INV2;
        const bool pending = state == G::DC_FAILURE_INV2_PENDING;
        const bool inv2 = state == G::DC_SOLO_RECOVERY_INV2 || state == G::DC_FAILURE_INV2 || pending;
        if (cancel) {
            env.SetPolicy({survivor}, inv2);
        } else {
            env.SetPolicy({survivor, other}, inv2 && !pending);
        }
        env.Sim(TDuration::Minutes(3));
        const ui32 original = env.CurrentGroup()->GroupGeneration + (cancel ? 2 : pending ? 1 : 0);
        const ui32 repeated = original + 1;
        const auto lagging = env.Settings.ControllerNodeId;
        std::set<ui32> restarted, confirmed;
        bool restarting = false;
        bool blocked = false;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            const auto type = event->GetTypeRewrite();
            if (!restarting && type == TEv::EvPeerSyncedForGeneration && dst == lagging
                    && event->Get<TEvPeerSyncedForGeneration>()->Peer.GroupGeneration == repeated) {
                // This member still has the preceding checkpoint. Its peers complete the new one.
                blocked = true;
                return false;
            }
            if (restarting && type == TEv::EvSyncGuidRecoveryDone && env.Realms.at(dst) == survivor) {
                UNIT_ASSERT(event->Get<TEvSyncGuidRecoveryDone>()->IntactRestart);
                restarted.insert(dst);
            }
            if (type == TEv::EvVStatusResult) {
                const auto& status = event->Get<TEv::TEvVStatusResult>()->Record;
                const auto& id = status.GetVDiskID();
                if (!restarting && id.GetRing() == other && id.GetGroupGeneration() >= original) {
                    // Hold automatic promotion while the VDisks finish replication.
                    return false;
                }
                if (restarting && id.GetRing() == survivor && id.GetGroupGeneration() == repeated
                        && status.GetStatus() == NKikimrProto::OK) {
                    if (status.GetReplicated() && status.GetDurabilityReplicated()) {
                        confirmed.insert(id.GetDomain());
                    }
                }
            }
            return true;
        };
        if (cancel || pending) {
            env.SetPolicy({survivor, other}, pending);
            env.Sim(TDuration::Minutes(2));
        }
        const auto before = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(before->GroupGeneration, original);
        UNIT_ASSERT(before->GetMirror3dcState().State == state);
        env.RenamePool();
        env.Sim(TDuration::Minutes(2));
        const auto renamed = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(renamed->GroupGeneration, repeated);
        UNIT_ASSERT(renamed->GetMirror3dcState().State == state);
        UNIT_ASSERT(renamed->GetMirror3dcState().FailRealmStates == before->GetMirror3dcState().FailRealmStates);
        UNIT_ASSERT(blocked);
        env.ConnectOther(false);
        restarting = true;
        RestartRealm(env, *renamed, survivor);
        UNIT_ASSERT_VALUES_EQUAL(restarted.size(), 3u);
        confirmed.clear();
        env.SetPolicy({survivor});
        env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT_GE(confirmed.size(), inv2 && !pending ? 2u : 3u);
        const auto solo = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(solo->GroupGeneration, repeated + (pending ? 2 : 1));
        UNIT_ASSERT(solo->GetMirror3dcState().State == (inv2 ? G::DC_SOLO_INV2 : G::DC_SOLO_INV1));
    }

    Y_UNIT_TEST_TWIN(CancelSoloRecoveryAfterPoolRename, inv2) {
        using G = NKikimrBlobStorage::TGroupState;
        CheckRestartAfterPoolRename(inv2 ? G::DC_SOLO_RECOVERY_INV2 : G::DC_SOLO_RECOVERY_INV1);
    }

    Y_UNIT_TEST_TWIN(RestartBeforeSoloAfterPoolRename, inv2) {
        using G = NKikimrBlobStorage::TGroupState;
        CheckRestartAfterPoolRename(inv2 ? G::DC_FAILURE_INV2 : G::DC_FAILURE_INV1);
    }

    Y_UNIT_TEST(RestartBeforeSoloPendingAfterPoolRename) {
        CheckRestartAfterPoolRename(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2_PENDING);
    }

    // Start from two included realms, or first rejoin the eventual survivor from Solo.
    void CheckRestartBeforeSolo(EMirror3dcGroupState state, bool rejoin = false, bool wipe = false) {
        using G = NKikimrBlobStorage::TGroupState;
        using TEv = TEvBlobStorage;
        TSoloRecoveryEnv env;
        const ui32 survivor = env.Survivor;
        const ui32 other = env.Other;
        const bool pending = state == G::DC_FAILURE_INV2_PENDING;
        const bool inv2 = state == G::DC_FAILURE_INV2;
        const TString payload = "retained";
        const TLogoBlobID kept(100503, 1, 1, 0, payload.size(), 0);
        const ui32 primary = env.PutParts(kept, payload);
        const ui32 order = env.Initial->GetOrderNumber(env.Initial->GetVDiskInSubgroup(primary, kept.Hash()));
        const auto service = env.Initial->GetActorId(order);
        const auto client = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);
        if (rejoin) {
            env.SetPolicy({other});
        } else {
            env.SetPolicy({survivor, other});
        }
        env.Sim(TDuration::Minutes(2));
        const auto start = env.CurrentGroup();
        UNIT_ASSERT(start->GetMirror3dcState().State == (rejoin ? G::DC_SOLO_INV1 : G::DC_FAILURE_INV1));
        const ui32 generation = start->GroupGeneration + (rejoin ? 3 : pending ? 1 : inv2 ? 2 : 0);
        bool hold = pending || rejoin;
        bool restarting = false;
        bool conflict = false;
        ui32 blocked = 0;
        ui32 conflicts = 0;
        std::set<ui32> restarts, confirmed;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> delayed;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            const auto type = event->GetTypeRewrite();
            if (type == TEv::EvPeerSyncedForGeneration && env.Realms.at(dst) == survivor) {
                const auto& peer = event->Get<TEvPeerSyncedForGeneration>()->Peer;
                if (peer.GroupGeneration == generation && hold) {
                    ++blocked;
                    delayed.emplace_back(dst, std::move(event));
                    return false;
                }
            } else if (type == TEv::EvVCollectGarbage && dst == service.NodeId()) {
                return !event->Get<TEv::TEvVCollectGarbage>()->Record.KeepSize();
            } else if (conflict && type == TEv::EvVSyncGuidResult && dst == service.NodeId()) {
                auto& result = event->Get<TEv::TEvVSyncGuidResult>()->Record;
                if (result.HasReadInfo() && result.GetReadInfo().GetState() == NKikimrBlobStorage::TSyncGuidInfo::Final) {
                    result.MutableReadInfo()->SetGuid(result.GetReadInfo().GetGuid() ^ 1);
                    ++conflicts;
                }
            } else if (restarting && type == TEv::EvSyncGuidRecoveryDone && env.Realms.at(dst) == survivor) {
                if (event->Get<TEvSyncGuidRecoveryDone>()->IntactRestart) {
                    restarts.insert(dst);
                }
            } else if (type == TEv::EvVStatusResult) {
                const auto& status = event->Get<TEv::TEvVStatusResult>()->Record;
                const auto& disk = status.GetVDiskID();
                if (disk.GetGroupGeneration() == generation && disk.GetRing() == survivor && status.GetDurabilityReplicated()) {
                    UNIT_ASSERT(!hold);
                    confirmed.insert(disk.GetDomain());
                }
            }
            return true;
        };
        if (rejoin || pending || inv2) {
            env.SetPolicy({survivor, other}, pending || inv2);
            env.Sim(TDuration::Minutes(2));
        }
        const auto before = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(ui32(before->GetMirror3dcState().State), ui32(state));
        UNIT_ASSERT_VALUES_EQUAL(before->GroupGeneration, generation);
        if (rejoin || pending) {
            UNIT_ASSERT(blocked);
        }
        env.Runtime->WrapInActorContext(client, [&] {
            SendToBSProxy(client, env.Initial->GroupID, new TEv::TEvCollectGarbage(kept.TabletID(), 1, 1,
                kept.Channel(), false, 0, 0, new TVector<TLogoBlobID>{kept}, nullptr, env.Now() + TDuration::Seconds(30), false));
        });
        auto gc = env.WaitForEdgeActorEvent<TEv::TEvCollectGarbageResult>(client, false);
        UNIT_ASSERT_VALUES_EQUAL(gc->Get()->Status, NKikimrProto::OK);
        env.ConnectOther(false);
        restarting = true;
        // An incompatible GUID cannot establish a read of LocalFinal. Retry with
        // all three intact VDisks and no second realm.
        if (!inv2 && !pending) {
            conflict = true;
            RestartRealm(env, *before, survivor);
            UNIT_ASSERT(conflicts);
            UNIT_ASSERT(!restarts.contains(service.NodeId()));
            conflict = false;
        }
        restarts.clear();
        confirmed.clear();
        delayed.clear();
        hold = true;
        RestartRealm(env, *before, survivor);
        UNIT_ASSERT_VALUES_EQUAL(restarts.size(), 3u);
        if (wipe) {
            const auto [node, pdisk, slot] = DecomposeVDiskServiceId(service);
            restarts.clear();
            env.Wipe(node, pdisk, slot, before->GetVDiskId(order));
            env.Sim(TDuration::Seconds(30));
            UNIT_ASSERT(!restarts.contains(node));
        }
        env.SetPolicy({survivor});
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(env.CurrentGroup()->GroupGeneration, generation);
        UNIT_ASSERT(confirmed.empty());
        UNIT_ASSERT(!delayed.empty());
        hold = false;
        for (auto& [node, event] : delayed) {
            env.Runtime->Schedule(env.Runtime->GetClock(), event.release(), nullptr, node);
        }
        env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT_GE(confirmed.size(), inv2 ? 2u : 3u);
        const auto solo = env.CurrentGroup();
        UNIT_ASSERT(solo->GetMirror3dcState().State == (inv2 || pending ? G::DC_SOLO_INV2 : G::DC_SOLO_INV1));
        UNIT_ASSERT_VALUES_EQUAL(solo->GroupGeneration, generation + (pending ? 2 : 1));
        UNIT_ASSERT(HasKeep(env, client, solo->GetVDiskId(order), kept));
    }

    Y_UNIT_TEST_TWIN(RejoinStartsLocalFullSync, mixedHistory) {
        using G = NKikimrBlobStorage::TGroupState;
        using TEv = TEvBlobStorage;
        TSoloRecoveryEnv env;
        const ui32 a = env.Other;
        const ui32 b = env.Survivor;
        const auto client = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);
        const TString payload = "rejoin";
        const TLogoBlobID id(100504, 1, 1, 0, payload.size(), 0);
        const auto part = env.PutParts(id, payload);
        const auto order = env.Initial->GetOrderNumber(env.Initial->GetVDiskInSubgroup(part, id.Hash()));
        env.SetPolicy({a});
        env.Sim(TDuration::Minutes(2));
        const auto solo = env.CurrentGroup();
        UNIT_ASSERT(solo->GetMirror3dcState().State == G::DC_SOLO_INV1);
        env.Runtime->WrapInActorContext(client, [&] {
            SendToBSProxy(client, env.Initial->GroupID, new TEv::TEvCollectGarbage(id.TabletID(), 1, 1,
                id.Channel(), false, 0, 0, new TVector<TLogoBlobID>{id}, nullptr, env.Now() + TDuration::Seconds(30), false));
        });
        auto gc = env.WaitForEdgeActorEvent<TEv::TEvCollectGarbageResult>(client, false);
        UNIT_ASSERT_VALUES_EQUAL(gc->Get()->Status, NKikimrProto::OK);

        const ui32 joined = solo->GroupGeneration + 3;
        const ui32 finalGeneration = joined + (mixedHistory ? 1 : 0);
        const auto lagging = env.Initial->GetActorId(order).NodeId();
        std::set<ui32> adjacent, ready, voters;
        bool missed = false;
        bool sawGap = false;
        std::set<std::pair<ui32, ui32>> snapshots;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> delayed;
        bool release = false;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            const auto type = event->GetTypeRewrite();
            if (mixedHistory && dst == lagging && type == TEvVGenerationChange::EventType
                    && event->Get<TEvVGenerationChange>()->NewVDiskId.GroupGeneration == joined) {
                missed = true;
                return false;
            }
            if (type == TEv::EvCommitVDiskMetadata && env.Realms.at(dst) == b) {
                const auto& cfg = event->Get<TEvCommitVDiskMetadata>()->GroupConfig;
                if (cfg && cfg->GetCurrentGroup().GetGroupGeneration() == finalGeneration) {
                    if (cfg->HasPendingMetadataSourceRealms()) {
                        // B3 missed the rejoin, B1 and B2 missed its sync.
                        // Both histories require full snapshots after the rename.
                        UNIT_ASSERT_VALUES_EQUAL(cfg->GetPendingMetadataSourceRealms(), mixedHistory ? 0u : 1u << a);
                        if (mixedHistory && dst == lagging) {
                            sawGap = true;
                        } else {
                            adjacent.insert(dst);
                        }
                    } else {
                        UNIT_ASSERT(release);
                        ready.insert(dst);
                    }
                }
            } else if (type == TEv::EvPeerSyncedForGeneration && env.Realms.at(dst) == b) {
                const auto* report = event->Get<TEvPeerSyncedForGeneration>();
                if (mixedHistory && report->Peer.GroupGeneration == joined) {
                    return false; // no M for the first generation after rejoin
                }
                if (report->Peer.GroupGeneration == finalGeneration) {
                    if (report->Peer.FailRealm != b) {
                        return false;
                    }
                    if (report->HasSnapshot && report->HasGenerationStartLsn && !release) {
                        snapshots.emplace(dst, report->Peer.FailDomain);
                        delayed.emplace_back(dst, std::move(event));
                        return false;
                    }
                }
            } else if (type == TEv::EvVStatusResult) {
                auto& status = event->Get<TEv::TEvVStatusResult>()->Record;
                const auto& disk = status.GetVDiskID();
                if (disk.GetGroupGeneration() == joined - 1 && disk.GetRing() == b
                        && disk.GetDomain() == env.Initial->GetVDiskId(order).FailDomain) {
                    // Only B1 and B2 can confirm the rejoin. B3 still reports space.
                    status.SetDurabilityReplicated(false);
                }
                if (disk.GetGroupGeneration() == finalGeneration && disk.GetRing() == b && status.GetDurabilityReplicated()) {
                    UNIT_ASSERT(release);
                    voters.insert(disk.GetDomain());
                }
            }
            return true;
        };
        env.SetPolicy({a, b});
        env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT_VALUES_EQUAL(env.CurrentGroup()->GroupGeneration, joined);
        env.ConnectOther(false);
        if (mixedHistory) {
            UNIT_ASSERT(missed);
            env.RenamePool();
            env.Sim(TDuration::Minutes(2));
            UNIT_ASSERT(sawGap);
        }
        UNIT_ASSERT_GE(adjacent.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.size(), 6u);
        // Neither a log-only reply nor a legacy snapshot without a proven
        // tail boundary can stand in for the delayed local snapshots.
        for (auto& [dst, event] : delayed) {
            const auto peer = event->Get<TEvPeerSyncedForGeneration>()->Peer;
            for (bool legacy : {false, true}) {
                env.Runtime->Send(new IEventHandle(event->Recipient, event->Sender,
                    new TEvPeerSyncedForGeneration(peer, legacy, !legacy)), dst);
            }
        }
        env.SetPolicy({b});
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT(ready.empty() && voters.empty());
        UNIT_ASSERT_VALUES_EQUAL(env.CurrentGroup()->GroupGeneration, finalGeneration);
        release = true;
        for (auto& [dst, event] : delayed) {
            env.Runtime->Schedule(env.Runtime->GetClock(), event.release(), nullptr, dst);
        }
        env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT_VALUES_EQUAL(ready.size(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(voters.size(), 3u);
        const auto after = env.CurrentGroup();
        UNIT_ASSERT(after->GetMirror3dcState().State == G::DC_SOLO_INV1);
        UNIT_ASSERT(HasKeep(env, client, after->GetVDiskId(order), id));
    }

    Y_UNIT_TEST(RestartBeforeSoloInv1) {
        CheckRestartBeforeSolo(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1);
    }

    Y_UNIT_TEST(RestartBeforeSoloPending) {
        CheckRestartBeforeSolo(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2_PENDING);
    }

    Y_UNIT_TEST(RestartBeforeSoloInv2) {
        CheckRestartBeforeSolo(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2);
    }

    Y_UNIT_TEST(RestartBeforeSoloWithWipedPeer) {
        CheckRestartBeforeSolo(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2, false, true);
    }

    Y_UNIT_TEST(RestartBeforeSoloAfterRejoin) {
        CheckRestartBeforeSolo(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1, true);
    }

    void CheckCancelSoloRecovery(bool restart, bool inv2, bool rename = false) {
        using G = NKikimrBlobStorage::TGroupState;
        using TEv = TEvBlobStorage;
        using TEvGroupUpdate = NGroupSyncer::TEvGroupState::TEvUpdate;
        TSoloRecoveryEnv env;
        auto& runtime = env.Runtime;
        const ui32 survivor = env.Survivor;
        const ui32 returning = env.Other;
        const TString data = "payload";
        const TLogoBlobID kept(100502, 1, 1, 0, data.size(), 0);
        const ui32 primary = env.PutParts(kept, data);
        const auto order = env.Initial->GetOrderNumber(env.Initial->GetVDiskInSubgroup(primary, kept.Hash()));
        const auto service = env.Initial->GetActorId(order);
        const TActorId client = runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);
        env.SetPolicy({survivor}, inv2);
        env.Sim(TDuration::Minutes(3));
        const auto solo = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(ui32(solo->GetMirror3dcState().State), ui32(inv2 ? G::DC_SOLO_INV2 : G::DC_SOLO_INV1));

        const ui32 pending = solo->GroupGeneration + 1;
        ui32 active = pending + 1; // W=2+2.
        bool pausePulls = false;
        bool holdSolo = true;
        ui32 blocked = 0;
        TActorId groupStateActor;
        bool blockedPromotion = false;
        std::set<ui32> ready, restarted;
        bool afterRestart = false;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> delayed;
        Y_DEFER { runtime->FilterFunction = {}; };
        runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            const auto type = event->GetTypeRewrite();
            if (afterRestart && type == TEv::EvSyncGuidRecoveryDone && env.Realms.at(dst) == survivor) {
                UNIT_ASSERT(event->Get<TEvSyncGuidRecoveryDone>()->IntactRestart);
                restarted.insert(dst);
            }
            if (inv2 && type == TEv::EvVCollectGarbage && dst == service.NodeId()) {
                // INV2 can acknowledge Keep on the other two surviving disks.
                return !event->Get<TEv::TEvVCollectGarbage>()->Record.KeepSize();
            }
            if (pausePulls && dst == service.NodeId() && (type == TEv::EvVSyncResult || type == TEv::EvVSyncFullResult)) {
                delayed.emplace_back(dst, std::move(event));
                return false;
            }
            if (type == TEv::EvPeerSyncedForGeneration && env.Realms.at(dst) == survivor) {
                const auto& peer = event->Get<TEvPeerSyncedForGeneration>()->Peer;
                if (peer.GroupGeneration == active && peer.FailRealm == returning) {
                    ++blocked;
                    return false;
                }
                if (holdSolo && peer.GroupGeneration == active + 1) {
                    delayed.emplace_back(dst, std::move(event));
                    return false;
                }
            }
            if (type == TEvGroupUpdate::EventType && event->Get<TEvGroupUpdate>()->GroupId == env.GroupId) {
                groupStateActor = event->GetRecipientRewrite();
            } else if (type == TEv::EvVStatusResult && event->GetRecipientRewrite() == groupStateActor) {
                const auto& status = event->Get<TEv::TEvVStatusResult>()->Record;
                const auto& id = status.GetVDiskID();
                if (id.GetGroupGeneration() == active && id.GetRing() == returning) {
                    // Hold promotion while allowing DSProxy to confirm CollectGarbage via VStatus.
                    blockedPromotion = true;
                    return false;
                }
                if (id.GetGroupGeneration() == active && id.GetRing() == survivor && status.GetStatus() == NKikimrProto::OK) {
                    if (status.GetReplicated() && status.GetDurabilityReplicated()) {
                        ready.insert(id.GetDomain());
                    }
                }
            }
            return true;
        };
        env.SetPolicy({survivor, returning});
        env.Sim(TDuration::Minutes(1));
        const auto recovering = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(recovering->GroupGeneration, active);
        UNIT_ASSERT_VALUES_EQUAL(ui32(recovering->GetMirror3dcState().State),
            ui32(inv2 ? G::DC_SOLO_RECOVERY_INV2 : G::DC_SOLO_RECOVERY_INV1));
        UNIT_ASSERT(blocked);
        UNIT_ASSERT(blockedPromotion);
        pausePulls = inv2;
        auto collect = [&](bool barrier) {
            runtime->WrapInActorContext(client, [&] {
                SendToBSProxy(client, env.Initial->GroupID, new TEv::TEvCollectGarbage(kept.TabletID(), 1, barrier ? 2 : 1,
                    kept.Channel(), barrier, barrier ? 1 : 0, barrier ? 1 : 0,
                    barrier ? nullptr : new TVector<TLogoBlobID>{kept}, nullptr, env.Now() + TDuration::Seconds(30), false));
            });
            auto gc = env.WaitForEdgeActorEvent<TEv::TEvCollectGarbageResult>(client, false);
            UNIT_ASSERT_VALUES_EQUAL(gc->Get()->Status, NKikimrProto::OK);
        };
        collect(false);
        collect(true);
        env.Sim(TDuration::Seconds(5));
        const auto disk = recovering->GetVDiskId(order);
        UNIT_ASSERT_VALUES_EQUAL(HasKeep(env, client, disk, kept), !inv2);
        env.CheckBlob(service, disk, TLogoBlobID(kept, primary + 1), data);
        if (rename) {
            // Exercise a settings-only generation bump before a cold restart.
            ++active;
            env.RenamePool();
            env.Sim(TDuration::Seconds(30));
            const auto renamed = env.CurrentGroup();
            UNIT_ASSERT_VALUES_EQUAL(renamed->GroupGeneration, active);
            UNIT_ASSERT(renamed->GetMirror3dcState().State == recovering->GetMirror3dcState().State);
        }
        env.ConnectOther(false);
        if (restart) {
            delayed.clear();
            pausePulls = false;
            afterRestart = true;
            RestartRealm(env, *env.CurrentGroup(), survivor);
            UNIT_ASSERT_VALUES_EQUAL(restarted.size(), 3u);
        }
        ready.clear();
        env.SetPolicy({survivor});
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_GE(ready.size(), inv2 ? 2u : 3u);
        const auto restored = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(restored->GroupGeneration, active + 1);
        UNIT_ASSERT(restored->GetMirror3dcState().State == solo->GetMirror3dcState().State);
        UNIT_ASSERT(restored->GetMirror3dcState().FailRealmStates == solo->GetMirror3dcState().FailRealmStates);

        // A second attempt to recover must wait for this Solo generation.
        env.SetPolicy({survivor, returning});
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(env.CurrentGroup()->GroupGeneration, active + 1);
        pausePulls = false;
        for (auto& [node, event] : std::exchange(delayed, {})) {
            runtime->Schedule(runtime->GetClock(), event.release(), nullptr, node);
        }
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(HasKeep(env, client, restored->GetVDiskId(order), kept));
        UNIT_ASSERT_VALUES_EQUAL(env.CurrentGroup()->GroupGeneration, active + 1);
        holdSolo = false;
        for (auto& [node, event] : delayed) {
            runtime->Schedule(runtime->GetClock(), event.release(), nullptr, node);
        }
        env.Sim(TDuration::Minutes(2));
        const auto next = env.CurrentGroup();
        UNIT_ASSERT_VALUES_EQUAL(next->GroupGeneration, active + 2);
        UNIT_ASSERT(next->GetMirror3dcState().State == (inv2 ? G::DC_SOLO_RECOVERY_INV2_PENDING : G::DC_SOLO_RECOVERY_INV1_PENDING));
        UNIT_ASSERT(HasKeep(env, client, next->GetVDiskId(order), kept));
        env.CompactVDisk(service);
        env.CheckBlob(service, next->GetVDiskId(order), TLogoBlobID(kept, primary + 1), data);
    }

    Y_UNIT_TEST(CancelSoloRecoveryPreservesKeep) {
        CheckCancelSoloRecovery(false, true);
    }

    Y_UNIT_TEST_TWIN(CancelSoloRecoveryAfterIntactRestart, inv2) {
        CheckCancelSoloRecovery(true, inv2);
    }

    Y_UNIT_TEST_TWIN(CancelSoloRecoveryAfterRenameWithFreshVotes, inv2) {
        CheckCancelSoloRecovery(true, inv2, true);
    }

    enum class EBarrierRecovery {
        ResumeSync,
        ReadOnly,
        Donor,
    };

    void CheckSoftBarrierDuringSync(EBarrierRecovery recovery, bool persist = true) {
        using TEv = TEvBlobStorage;
        const bool donor = recovery == EBarrierRecovery::Donor;
        TFeatureFlags flags;
        flags.SetEnableVDiskGroupConfigPersistence(persist);
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = donor ? 12u : 9u,
            .VDiskReplPausedAtStart = donor,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .FeatureFlags = flags,
        });
        auto& runtime = env.Runtime;
        if (donor) {
            env.EnableDonorMode();
        }
        env.CreateBoxAndPool(1, 1);
        if (donor) {
            env.CommenceReplication();
        }
        env.Sim(TDuration::Seconds(30));
        const auto info = env.GetGroupInfo(env.GetGroups().front());
        const TString data = "payload";
        const TLogoBlobID hard(100501, 1, 1, 0, data.size(), 0);
        const TLogoBlobID soft(100501, 1, 2, 0, data.size(), 0);
        const ui32 order = info->GetActorId(0).NodeId() == env.Settings.ControllerNodeId ? 1 : 0;
        const auto service = info->GetActorId(order);
        const auto disk = info->GetVDiskId(order);
        auto part = [&](const TLogoBlobID& id) {
            for (ui32 index = 0; index < 3; ++index) {
                if (info->GetVDiskInSubgroup(index, id.Hash()).FailRealm == disk.FailRealm) {
                    return TLogoBlobID(id, index + 1);
                }
            }
            Y_ABORT();
        };
        env.PutBlob(disk, part(hard), data);
        env.PutBlob(disk, part(soft), data);

        // Only delay the local confirmations. Ingress must still reach a quorum on this disk.
        std::vector<std::unique_ptr<IEventHandle>> delayed;
        env.StopNode(service.NodeId());
        runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            if (dst == service.NodeId() && event->GetTypeRewrite() == TEv::EvPeerSyncedForGeneration) {
                delayed.push_back(std::move(event));
                return false;
            }
            return true;
        };
        Y_DEFER { runtime->FilterFunction = {}; };
        env.StartNode(service.NodeId());
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(!delayed.empty(), persist);
        auto collect = [&](const TLogoBlobID& id, bool isHard) {
            const auto client = runtime->AllocateEdgeActor(1);
            runtime->WrapInActorContext(client, [&] {
                SendToBSProxy(client, info->GroupID, new TEv::TEvCollectGarbage(
                    id.TabletID(), id.Generation(), id.Step(), id.Channel(), true, id.Generation(), id.Step(),
                    nullptr, nullptr, env.Now() + TDuration::Seconds(30), false, isHard));
            });
            auto gc = env.WaitForEdgeActorEvent<TEv::TEvCollectGarbageResult>(client);
            UNIT_ASSERT_VALUES_EQUAL(gc->Get()->Status, NKikimrProto::OK);
        };
        collect(hard, true);
        collect(soft, false);
        env.Sim(TDuration::Seconds(30));
        if (!donor) {
            env.CompactVDisk(service);
        }
        env.CheckBlob(service, disk, part(hard), data, NKikimrProto::NODATA);
        if (!persist) {
            env.CheckBlob(service, disk, part(soft), data, NKikimrProto::NODATA);
            return;
        }
        env.CheckBlob(service, disk, part(soft), data);

        runtime->FilterFunction = {};
        if (donor) {
            // Keep the original queue so it reconnects to the old slot after reassignment.
            // Replication on the replacement stays paused to keep the donor alive.
            const auto queue = env.CreateQueueActor(disk, NKikimrBlobStorage::GetFastRead, 1000);
            NKikimrBlobStorage::TConfigRequest request;
            request.SetIgnoreGroupFailModelChecks(true);
            request.SetIgnoreDegradedGroupsChecks(true);
            request.SetIgnoreDisintegratedGroupsChecks(true);
            auto* move = request.AddCommand()->MutableReassignGroupDisk();
            move->SetGroupId(disk.GroupID.GetRawId());
            move->SetGroupGeneration(disk.GroupGeneration);
            move->SetFailRealmIdx(disk.FailRealm);
            move->SetFailDomainIdx(disk.FailDomain);
            move->SetVDiskIdx(disk.VDisk);
            const auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            env.Sim(TDuration::Seconds(30));
            const auto config = env.FetchBaseConfig();
            bool found = false;
            for (const auto& slot : config.GetVSlot()) {
                for (const auto& old : slot.GetDonors()) {
                    if (VDiskIDFromVDiskID(old.GetVDiskId()) == disk) {
                        const auto& id = old.GetVSlotId();
                        UNIT_ASSERT_VALUES_EQUAL(MakeBlobStorageVDiskID(id.GetNodeId(), id.GetPDiskId(), id.GetVSlotId()), service);
                        found = true;
                    }
                }
            }
            UNIT_ASSERT(found);
            const auto edge = runtime->AllocateEdgeActor(queue.NodeId());
            const auto deadline = env.Now() + TDuration::Seconds(30);
            auto query = TEv::TEvVGet::CreateExtremeDataQuery(disk, deadline, NKikimrBlobStorage::FastRead);
            query->AddExtremeQuery(part(hard), 0, 0);
            query->AddExtremeQuery(part(soft), 0, 0);
            runtime->Send(new IEventHandle(queue, edge, query.release()), queue.NodeId());
            const auto result = env.WaitForEdgeActorEvent<TEv::TEvVGetResult>(edge, true, deadline);
            UNIT_ASSERT(result);
            const auto& record = result->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(record.GetResult(0).GetStatus(), NKikimrProto::NODATA);
            UNIT_ASSERT_VALUES_EQUAL(record.GetResult(1).GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->GetBlobData(record.GetResult(1)).ConvertToString(), data);
            return;
        }
        if (recovery == EBarrierRecovery::ReadOnly) {
            const auto [node, pdisk, slot] = DecomposeVDiskServiceId(service);
            env.SetVDiskReadOnly(node, pdisk, slot, disk, true);
            env.Sim(TDuration::Seconds(10));
            env.StopNode(node);
            env.StartNode(node);
            env.Sim(TDuration::Seconds(30));
            const auto edge = runtime->AllocateEdgeActor(node);
            runtime->Send(new IEventHandle(service, edge, new TEv::TEvVStatus(disk)), node);
            auto status = env.WaitForEdgeActorEvent<TEv::TEvVStatusResult>(edge);
            UNIT_ASSERT(status->Get()->Record.GetIsReadOnly());
            env.CheckBlob(service, disk, part(soft), data);
            return;
        }
        for (auto& event : delayed) {
            runtime->Schedule(runtime->GetClock(), event.release(), nullptr, service.NodeId());
        }
        env.Sim(TDuration::Seconds(30));
        env.CompactVDisk(service);
        env.CheckBlob(service, disk, part(soft), data, NKikimrProto::NODATA);
    }

    Y_UNIT_TEST(SoftBarrierAppliesWithoutGenerationSync) {
        CheckSoftBarrierDuringSync(EBarrierRecovery::ResumeSync, false);
    }

    Y_UNIT_TEST(SoftBarrierWaitsForGenerationMetadata) {
        CheckSoftBarrierDuringSync(EBarrierRecovery::ResumeSync);
    }

    Y_UNIT_TEST(ReadOnlyRestartPreservesDeferredSoftBarrier) {
        CheckSoftBarrierDuringSync(EBarrierRecovery::ReadOnly);
    }

    Y_UNIT_TEST(DonorRestartPreservesDeferredSoftBarrier) {
        CheckSoftBarrierDuringSync(EBarrierRecovery::Donor);
    }

    Y_UNIT_TEST(SoftGcInSurvivingRealm) {
        using TState = NKikimrBlobStorage::TGroupState;
        using TRole = NKikimrBlobStorage::TDataCenterState;
        TFeatureFlags flags;
        flags.SetEnableVDiskGroupConfigPersistence(true);
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .FeatureFlags = flags,
        });
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        ui32 groupId = env.GetGroups().front();
        auto configure = [&](TState::EState state, TRole::EState secondRealm) {
            NKikimrBlobStorage::TConfigRequest request;
            request.SetIgnoreGroupFailModelChecks(true);
            request.SetIgnoreDegradedGroupsChecks(state == TState::DC_SOLO_INV1);
            NKikimrBlobStorage::TDefineGroupState::TGroupDefinition* group =
                request.AddCommand()->MutableDefineGroupState()->AddGroups();
            group->SetGroupId(groupId);
            group->SetGroupState(state);
            group->AddFailRealmStates(TRole::EXCLUDED);
            group->AddFailRealmStates(secondRealm);
            group->AddFailRealmStates(TRole::INCLUDED);
            NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
            env.Sim(TDuration::Seconds(30));
        };
        configure(TState::DC_FAILURE_INV1, TRole::INCLUDED);
        configure(TState::DC_SOLO_INV1, TRole::EXCLUDED);

        TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(groupId);
        UNIT_ASSERT(info->GetMirror3dcState().State == TState::DC_SOLO_INV1);
        TString data(32, 'x');
        TLogoBlobID id(100500, 1, 1, 0, data.size(), 0);
        for (ui32 idx = 0; idx < 3; ++idx) {
            TVDiskID disk = info->GetVDiskInSubgroup(idx, id.Hash());
            if (!info->IsFailRealmIncluded(disk.FailRealm)) {
                continue;
            }
            TLogoBlobID part(id, idx + 1);
            TActorId actor = info->GetActorId(disk);
            env.PutBlob(disk, part, data);
            env.CheckBlob(actor, disk, part, data);

            TActorId edge = env.Runtime->AllocateEdgeActor(actor.NodeId());
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, new TEvBlobStorage::TEvCollectGarbage(id.TabletID(), 1, 1,
                    id.Channel(), true, id.Generation(), id.Step(), nullptr, nullptr, TInstant::Max(), false));
            });
            UNIT_ASSERT_VALUES_EQUAL(env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(edge)->Get()->Status,
                NKikimrProto::OK);
            env.Sim(TDuration::Seconds(30));
            env.CheckBlob(actor, disk, part, data, NKikimrProto::NODATA);
            return;
        }
        UNIT_FAIL("No disk in the included realm");
    }

    Y_UNIT_TEST(GcQuorum) {
        // generate collect garbage disk ordering options
        std::vector<std::vector<ui32>> orders;
        {
            std::vector<ui32> order;
            for (ui32 i = 0; i < 9; ++i) {
                order.push_back(i);
            }

            for (ui32 i = 0; i < 18144; ++i) {
                orders.push_back(order);
                std::next_permutation(order.begin(), order.end());
            }
        }

        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
        });
        auto& runtime = env.Runtime;

        env.CreateBoxAndPool(1, 1);
        const ui32 groupId = env.GetGroups().front();
        auto info = env.GetGroupInfo(groupId);
        auto& topology = info->GetTopology();

        std::unordered_map<ui32, TActorId> edgeActors;
        auto getEdgeActor = [&](ui32 nodeId) {
            TActorId& res = edgeActors[nodeId];
            if (!res) {
                res = runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
            }
            return res;
        };

        std::vector<TActorId> queueIds;
        for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
            queueIds.push_back(env.CreateQueueActor(info->GetVDiskId(i), NKikimrBlobStorage::EVDiskQueueId::GetFastRead, 1000));
        }

        // generate blob ids
        const TString buffer("x");
        std::vector<TLogoBlobID> ids;
        for (ui32 i = 1; i <= orders.size(); ++i) {
            const TLogoBlobID id(100500 + i, 1, 1, 0, buffer.size(), 0);
            ids.push_back(id);
        }

        // write out blobs
        {
            const TActorId edge = getEdgeActor(1);
            for (const TLogoBlobID& id : ids) {
                runtime->WrapInActorContext(edge, [&] {
                    SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, buffer, TInstant::Max()));
                });
                auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            }
        }

        Cerr << "BlobsWritten# " << ids.size() << Endl;

        // obtain part maps
        auto getPartMap = [&] {
            std::unordered_map<TLogoBlobID, std::map<ui32, ui32>, THash<TLogoBlobID>> partMap;
            for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
                const TVDiskID& vdiskId = info->GetVDiskId(i);
                TLogoBlobID from(Max<ui64>(), Max<ui32>(), Max<ui32>(), TLogoBlobID::MaxChannel,
                    TLogoBlobID::MaxBlobSize, TLogoBlobID::MaxCookie);
                for (;;) {
                    auto query = TEvBlobStorage::TEvVGet::CreateRangeIndexQuery(vdiskId, TInstant::Max(),
                        NKikimrBlobStorage::EGetHandleClass::FastRead, {}, {}, from, TLogoBlobID());

                    const TActorId queueId = queueIds[i];
                    const TActorId edge = getEdgeActor(queueId.NodeId());
                    runtime->Send(IEventHandle::New(queueId, edge, query.release()), edge.NodeId());
                    auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(edge, false);

                    const auto& record = res->Get()->Record;
                    UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                    for (const auto& result : record.GetResult()) {
                        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::OK);
                        const auto& id = LogoBlobIDFromLogoBlobID(result.GetBlobID());
                        if (result.PartsSize()) {
                            auto& mask = partMap[id][i];
                            for (const ui32 partId : result.GetParts()) {
                                mask |= 1 << partId - 1;
                            }
                        }
                        from = TLogoBlobID::PrevFull(id, TLogoBlobID::MaxBlobSize);
                    }

                    if (record.ResultSize() == 0) {
                        break;
                    }
                }
            }
            return partMap;
        };

        auto partMap = getPartMap();
        UNIT_ASSERT_VALUES_EQUAL(partMap.size(), ids.size());

        std::vector<TBlobStorageGroupInfo::TGroupVDisks> vdisks(ids.size(), {&topology});

        for (ui32 i = 0; i < 9; ++i) {
            Cerr << "step " << i << Endl;

            std::map<TActorId, ui32> waitQueue;

            for (ui32 j = 0; j < orders.size(); ++j) {
                const ui32 diskIdx = orders[j][i];
                const TVDiskID& vdiskId = info->GetVDiskId(diskIdx);
                const TActorId queueId = queueIds[diskIdx];
                const TActorId edge = getEdgeActor(queueId.NodeId());
                const TLogoBlobID& id = ids[j];
                runtime->Send(IEventHandle::New(queueId, edge, new TEvBlobStorage::TEvVCollectGarbage(id.TabletID(),
                    id.Generation(), 0, id.Channel(), true, id.Generation(), id.Step(), false, nullptr, nullptr, vdiskId,
                    TInstant::Max())), edge.NodeId());
                ++waitQueue[edge];
            }

            Cerr << "waiting for replies" << Endl;

            while (!waitQueue.empty()) {
                std::set<TActorId> edges;
                for (const auto& [key, value] : waitQueue) {
                    edges.insert(key);
                }
                auto res = runtime->WaitForEdgeActorEvent(edges);
                if (!--waitQueue[res->Recipient]) {
                    waitQueue.erase(res->Recipient);
                }
                const auto *msg = res->CastAsLocal<TEvBlobStorage::TEvVCollectGarbageResult>();
                UNIT_ASSERT(msg);
                UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), NKikimrProto::OK);
            }

            env.Sim(TDuration::Seconds(10)); // wait for sync

            Cerr << "scanning parts" << Endl;

            auto currentMap = getPartMap();

            for (ui32 j = 0; j < orders.size(); ++j) {
                const TLogoBlobID& id = ids[j];
                if (!partMap.count(id)) {
                    continue; // this blob is already collected
                }

                // update collected state for current blob
                auto& collected = vdisks[j];
                auto prev = collected;
                collected |= {&topology, info->GetVDiskId(orders[j][i])};

                if (currentMap.count(id)) {
                    UNIT_ASSERT_EQUAL(currentMap[id], partMap[id]); // blob is still inplace
                } else {
                    UNIT_ASSERT(!TBlobStorageGroupInfo::CheckGeometryQuorumForGroup(prev));
                    UNIT_ASSERT(TBlobStorageGroupInfo::CheckGeometryQuorumForGroup(collected));
                    Cerr << "empty@ " << i <<  " " << j << Endl;
                }
            }

            partMap = std::move(currentMap);

            if (partMap.empty()) {
                break;
            }
        }

        UNIT_ASSERT(partMap.empty());
    }

}
