#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_impl.h>

Y_UNIT_TEST_SUITE(Donor) {

    Y_UNIT_TEST(OfflineDonorDoesNotSubscribeNewNodeProcess) {
        TEnvironmentSetup env{{
            .NodeCount = 11,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .ControllerNodeId = 11,
        }};
        auto& runtime = *env.Runtime;
        env.EnableDonorMode();
        env.CreateBoxAndPool(1, 1, 10);
        env.Sim(TDuration::Seconds(30));
        const ui32 groupId = env.GetGroups().front();
        const auto initial = env.GetGroupInfo(groupId);
        const ui32 owner = initial->GetActorId(0).NodeId();
        ui32 getGroupRequests = 0;
        std::optional<bool> registeredWithGroup;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::TEvControllerRegisterNode::EventType && ev->Sender.NodeId() == owner) {
                const auto& groups = ev->Get<TEvBlobStorage::TEvControllerRegisterNode>()->Record.GetGroups();
                registeredWithGroup = std::find(groups.begin(), groups.end(), groupId) != groups.end();
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::TEvControllerGetGroup::EventType && ev->Sender.NodeId() == owner) {
                ++getGroupRequests;
            }
            return true;
        };

        auto warden = [&]() {
            const auto id = runtime.GetNode(owner)->ActorSystem->LookupLocalService(MakeBlobStorageNodeWardenID(owner));
            auto* actor = dynamic_cast<NStorage::TNodeWarden*>(runtime.GetActor(id));
            UNIT_ASSERT(actor);
            return actor;
        };
        auto move = [&](ui32 position) {
            const auto info = env.GetGroupInfo(groupId);
            std::set<ui32> occupied;
            for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
                occupied.insert(info->GetActorId(i).NodeId());
            }
            const auto base = env.FetchBaseConfig();
            NKikimrBlobStorage::TConfigRequest request;
            request.SetIgnoreGroupFailModelChecks(true);
            request.SetIgnoreDegradedGroupsChecks(true);
            request.SetIgnoreDisintegratedGroupsChecks(true);
            auto* cmd = request.AddCommand()->MutableReassignGroupDisk();
            const auto id = info->GetVDiskId(position);
            cmd->SetGroupId(groupId);
            cmd->SetGroupGeneration(info->GroupGeneration);
            cmd->SetFailRealmIdx(id.FailRealm);
            cmd->SetFailDomainIdx(id.FailDomain);
            cmd->SetVDiskIdx(id.VDisk);
            for (const auto& pdisk : base.GetPDisk()) {
                if (pdisk.GetNodeId() != owner && !occupied.contains(pdisk.GetNodeId())) {
                    cmd->MutableTargetPDiskId()->SetNodeId(pdisk.GetNodeId());
                    cmd->MutableTargetPDiskId()->SetPDiskId(pdisk.GetPDiskId());
                    break;
                }
            }
            UNIT_ASSERT(cmd->HasTargetPDiskId());
            const auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            env.Sim(TDuration::Seconds(60));
        };

        // The old process is gone before its VDisk is moved and its donor is dropped.
        env.StopNode(owner);
        env.Sim(TDuration::Seconds(2));
        move(0);
        const auto afterMove = env.FetchBaseConfig();
        for (const auto& slot : afterMove.GetVSlot()) {
            for (const auto& donor : slot.GetDonors()) {
                UNIT_ASSERT_VALUES_UNEQUAL(donor.GetVSlotId().GetNodeId(), owner);
            }
        }

        // A real node restart has no cached group and no MustSubscribe marker.
        env.StartNode(owner);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT(!warden()->Groups.contains(groupId));
        UNIT_ASSERT(registeredWithGroup && !*registeredWithGroup);
        getGroupRequests = 0;

        // A placement change while offline must not subscribe the new process.
        move(1);
        const auto beforeRestart = env.GetGroupInfo(groupId)->GroupGeneration;
        UNIT_ASSERT(!warden()->Groups.contains(groupId));
        UNIT_ASSERT_VALUES_EQUAL(getGroupRequests, 0);

        // Reboot BSC: the inactive proxy and absent local placement omit the group.
        registeredWithGroup.reset();
        env.RestartNode(env.Settings.ControllerNodeId);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT(registeredWithGroup && !*registeredWithGroup);
        for (ui32 position : {2, 3, 4, 5}) {
            move(position);
        }
        const auto current = env.GetGroupInfo(groupId)->GroupGeneration;
        UNIT_ASSERT(current > beforeRestart);
        UNIT_ASSERT(!warden()->Groups.contains(groupId));
        UNIT_ASSERT_VALUES_EQUAL(getGroupRequests, 0);

        const auto edge = runtime.AllocateEdgeActor(owner, __FILE__, __LINE__);
        const TLogoBlobID blob(1, 1, 1, 0, 1, 0);
        auto put = [&]() {
            runtime.WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(blob, "x", env.Now() + TDuration::Seconds(30)));
            });
            auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false,
                env.Now() + TDuration::Seconds(30));
            UNIT_ASSERT(result);
            return std::make_pair(result->Get()->Status, result->Get()->ErrorReason);
        };
        const auto [status, reason] = put();
        UNIT_ASSERT_C(status == NKikimrProto::OK, reason);
        UNIT_ASSERT(getGroupRequests > 0);
        UNIT_ASSERT_VALUES_EQUAL(warden()->Groups.at(groupId).Info->GroupGeneration, current);

        // With the proxy active, registration must preserve updates across BSC restarts.
        registeredWithGroup.reset();
        env.RestartNode(env.Settings.ControllerNodeId);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT(registeredWithGroup && *registeredWithGroup);
        UNIT_ASSERT_VALUES_EQUAL(warden()->Groups.at(groupId).Info->GroupGeneration, current);
        move(6);
        UNIT_ASSERT_VALUES_EQUAL(warden()->Groups.at(groupId).Info->GroupGeneration,
            env.GetGroupInfo(groupId)->GroupGeneration);
        UNIT_ASSERT_VALUES_EQUAL(put().first, NKikimrProto::OK);
        runtime.FilterFunction = {};
    }

    Y_UNIT_TEST(SlayAfterWiping) {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .VDiskReplPausedAtStart = true,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        env.EnableDonorMode();
        env.CreateBoxAndPool(2, 1);
        env.CommenceReplication();
        env.Sim(TDuration::Seconds(30));

        const ui32 groupId = env.GetGroups().front();

        const TActorId edge = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        for (ui32 i = 0; i < 100; ++i) {
            const TString buffer = TStringBuilder() << "blob number " << i;
            TLogoBlobID id(1, 1, 1, 0, buffer.size(), 0);
            runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, buffer, TInstant::Max()));
            });
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
        }

        // wait for sync and stuff
        env.Sim(TDuration::Seconds(3));

        // move slot out from disk
        auto info = env.GetGroupInfo(groupId);
        const TVDiskID& vdiskId = info->GetVDiskId(0);
        const TActorId& vdiskActorId = info->GetActorId(0);
        env.SettlePDisk(vdiskActorId);
        env.Sim(TDuration::Seconds(30));

        // find our donor disk
        auto baseConfig = env.FetchBaseConfig();
        bool found = false;
        std::pair<ui32, ui32> donorPDiskId;
        std::tuple<ui32, ui32, ui32> acceptor;
        for (const auto& slot : baseConfig.GetVSlot()) {
            if (slot.DonorsSize()) {
                UNIT_ASSERT(!found);
                UNIT_ASSERT_VALUES_EQUAL(slot.DonorsSize(), 1);
                const auto& donor = slot.GetDonors(0);
                const auto& id = donor.GetVSlotId();
                UNIT_ASSERT_VALUES_EQUAL(vdiskActorId, MakeBlobStorageVDiskID(id.GetNodeId(), id.GetPDiskId(), id.GetVSlotId()));
                UNIT_ASSERT_VALUES_EQUAL(VDiskIDFromVDiskID(donor.GetVDiskId()), vdiskId);
                donorPDiskId = {id.GetNodeId(), id.GetPDiskId()};
                const auto& acceptorId = slot.GetVSlotId();
                acceptor = {acceptorId.GetNodeId(), acceptorId.GetPDiskId(), acceptorId.GetVSlotId()};
                found = true;
            }
        }
        UNIT_ASSERT(found);

        // restart with formatting
        env.Cleanup();
        const size_t num = env.PDiskMockStates.erase(donorPDiskId);
        UNIT_ASSERT_VALUES_EQUAL(num, 1);
        env.Initialize();

        // wait for initialization
        env.Sim(TDuration::Seconds(30));

        // ensure it has vanished
        baseConfig = env.FetchBaseConfig();
        found = false;
        for (const auto& slot : baseConfig.GetVSlot()) {
            const auto& id = slot.GetVSlotId();
            if (std::make_tuple(id.GetNodeId(), id.GetPDiskId(), id.GetVSlotId()) == acceptor) {
                UNIT_ASSERT(!found);
                UNIT_ASSERT_VALUES_EQUAL(slot.DonorsSize(), 0);
                UNIT_ASSERT_VALUES_EQUAL(slot.GetStatus(), "REPLICATING");
                found = true;
            }
        }
        UNIT_ASSERT(found);
    }

    void CheckHasDonor(TEnvironmentSetup& env, const TActorId& vdiskActorId, const TVDiskID& vdiskId) {
        auto baseConfig = env.FetchBaseConfig();
        bool found = false;
        for (const auto& slot : baseConfig.GetVSlot()) {
            if (slot.DonorsSize()) {
                UNIT_ASSERT(!found);
                UNIT_ASSERT_VALUES_EQUAL(slot.DonorsSize(), 1);
                const auto& donor = slot.GetDonors(0);
                const auto& id = donor.GetVSlotId();
                UNIT_ASSERT_VALUES_EQUAL(vdiskActorId, MakeBlobStorageVDiskID(id.GetNodeId(), id.GetPDiskId(), id.GetVSlotId()));
                UNIT_ASSERT_VALUES_EQUAL(VDiskIDFromVDiskID(donor.GetVDiskId()), vdiskId);
                found = true;
            }
        }
        UNIT_ASSERT(found);
    }

    struct TManualReassignScenario {
        ui32 GroupId;
        NKikimrBlobStorage::TBaseConfig::TVSlot Source;
        NKikimrBlobStorage::TBaseConfig::TPDisk SparePDisk;
    };

    TManualReassignScenario PrepareManualCrossNodeReassignScenario(TEnvironmentSetup& env) {
        const ui32 groupId = env.GetGroups().front();

        NKikimrBlobStorage::TBaseConfig baseConfig = env.FetchBaseConfig();
        const NKikimrBlobStorage::TBaseConfig::TVSlot *source = nullptr;
        THashSet<ui32> usedNodes;
        for (const auto& slot : baseConfig.GetVSlot()) {
            if (slot.GetGroupId() == groupId) {
                usedNodes.insert(slot.GetVSlotId().GetNodeId());
                if (!source) {
                    source = &slot;
                }
            }
        }
        UNIT_ASSERT_C(source, "expected a source slot in the group");

        const NKikimrBlobStorage::TBaseConfig::TPDisk *sparePDisk = nullptr;
        for (const auto& pdisk : baseConfig.GetPDisk()) {
            if (!usedNodes.contains(pdisk.GetNodeId())) {
                sparePDisk = &pdisk;
                break;
            }
        }
        UNIT_ASSERT_C(sparePDisk, "expected a spare PDisk on an unused node");

        return {
            .GroupId = groupId,
            .Source = *source,
            .SparePDisk = *sparePDisk,
        };
    }

    NKikimrBlobStorage::TConfigResponse InvokeManualReassign(TEnvironmentSetup& env,
            const TManualReassignScenario& scenario) {
        NKikimrBlobStorage::TConfigRequest request;
        auto *cmd = request.AddCommand()->MutableReassignGroupDisk();
        cmd->SetGroupId(scenario.GroupId);
        cmd->SetGroupGeneration(scenario.Source.GetGroupGeneration());
        cmd->SetFailRealmIdx(scenario.Source.GetFailRealmIdx());
        cmd->SetFailDomainIdx(scenario.Source.GetFailDomainIdx());
        cmd->SetVDiskIdx(scenario.Source.GetVDiskIdx());
        auto *target = cmd->MutableTargetPDiskId();
        target->SetNodeId(scenario.SparePDisk.GetNodeId());
        target->SetPDiskId(scenario.SparePDisk.GetPDiskId());
        return env.Invoke(request);
    }

    const NKikimrBlobStorage::TBaseConfig::TVSlot *FindSlotByLocation(const NKikimrBlobStorage::TBaseConfig& baseConfig,
            ui32 groupId, ui32 failRealmIdx, ui32 failDomainIdx, ui32 vdiskIdx) {
        for (const auto& slot : baseConfig.GetVSlot()) {
            if (slot.GetGroupId() == groupId
                    && slot.GetFailRealmIdx() == failRealmIdx
                    && slot.GetFailDomainIdx() == failDomainIdx
                    && slot.GetVDiskIdx() == vdiskIdx) {
                return &slot;
            }
        }
        return nullptr;
    }

    Y_UNIT_TEST(ManualCrossNodeReassignMustKeepDonorForbiddenOnRetry) {
        TEnvironmentSetup env{{
            .NodeCount = 12,
            .VDiskReplPausedAtStart = true,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};

        env.EnableDonorMode();
        env.CreateBoxAndPool(2, 1);
        env.CommenceReplication();
        env.Sim(TDuration::Seconds(30));

        const auto scenario = PrepareManualCrossNodeReassignScenario(env);
        auto response = InvokeManualReassign(env, scenario);
        UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
        UNIT_ASSERT_C(response.GetStatus(0).GetSuccess(), response.DebugString());

        NKikimrBlobStorage::TBaseConfig baseConfig = env.FetchBaseConfig();
        const NKikimrBlobStorage::TBaseConfig::TVSlot *acceptor = FindSlotByLocation(baseConfig, scenario.GroupId,
            scenario.Source.GetFailRealmIdx(), scenario.Source.GetFailDomainIdx(), scenario.Source.GetVDiskIdx());
        NKikimrBlobStorage::TBaseConfig_TVSlot_TDonorDisk donor;
        UNIT_ASSERT_C(acceptor, "expected a donor-backed slot after the initial cross-node reassign");
        UNIT_ASSERT_VALUES_EQUAL(acceptor->DonorsSize(), 1);
        donor = acceptor->GetDonors(0);

        const auto acceptorId = acceptor->GetVSlotId();
        const auto donorId = donor.GetVSlotId();
        UNIT_ASSERT_C(acceptorId.GetNodeId() != donorId.GetNodeId(),
            "test requires cross-node donor relocation path");

        {
            NKikimrBlobStorage::TConfigRequest request;
            auto *cmd = request.AddCommand()->MutableUpdateSettings();
            cmd->AddTryToRelocateBrokenDisksLocallyFirst(true);
            auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        }

        NKikimrBlobStorage::TConfigRequest request;
        auto *cmd = request.AddCommand()->MutableReassignGroupDisk();
        cmd->SetGroupId(scenario.GroupId);
        cmd->SetGroupGeneration(acceptor->GetGroupGeneration());
        cmd->SetFailRealmIdx(acceptor->GetFailRealmIdx());
        cmd->SetFailDomainIdx(acceptor->GetFailDomainIdx());
        cmd->SetVDiskIdx(acceptor->GetVDiskIdx());
        auto *target = cmd->MutableTargetPDiskId();
        target->SetNodeId(donorId.GetNodeId());
        target->SetPDiskId(donorId.GetPDiskId());

        response = env.Invoke(request);
        UNIT_ASSERT_C(!response.GetSuccess(), response.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
        UNIT_ASSERT_C(!response.GetStatus(0).GetSuccess(), response.DebugString());
        UNIT_ASSERT_C(response.GetStatus(0).GetErrorDescription().Contains("Group fit error"), response.DebugString());

        baseConfig = env.FetchBaseConfig();
        bool found = false;
        for (const auto& slot : baseConfig.GetVSlot()) {
            const auto& slotId = slot.GetVSlotId();
            if (slot.GetGroupId() == scenario.GroupId
                    && slotId.GetNodeId() == acceptorId.GetNodeId()
                    && slotId.GetPDiskId() == acceptorId.GetPDiskId()
                    && slotId.GetVSlotId() == acceptorId.GetVSlotId()) {
                found = true;
                UNIT_ASSERT_VALUES_EQUAL(slot.DonorsSize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(slot.GetDonors(0).GetVSlotId().GetNodeId(), donorId.GetNodeId());
                UNIT_ASSERT_VALUES_EQUAL(slot.GetDonors(0).GetVSlotId().GetPDiskId(), donorId.GetPDiskId());
                UNIT_ASSERT_VALUES_EQUAL(slot.GetDonors(0).GetVSlotId().GetVSlotId(), donorId.GetVSlotId());
                break;
            }
        }
        UNIT_ASSERT_C(found, "acceptor slot must stay unchanged after rejected manual reassign");
    }

    Y_UNIT_TEST(ReplicationFromMetadataOnlyDonor) {
        TEnvironmentSetup env(true, TBlobStorageGroupType::ErasureMirror3of4);
        env.EnableDonorMode();
        env.CreateBoxAndPool(2, 1);
        env.CommenceReplication();
        env.Sim(TDuration::Seconds(30));

        const ui32 groupId = env.GetGroups().front();
        const auto info = env.GetGroupInfo(groupId);
        const TString data = "metadata-only donor";
        const TLogoBlobID id(1, 1, 1, 0, data.size(), 0);
        env.PutBlob(groupId, id, data);
        env.WaitForSync(info, id);

        const auto checkMetadata = [&](const TVDiskID& vdiskId) {
            env.WithQueueId(vdiskId, NKikimrBlobStorage::GetFastRead, [&](TActorId queue) {
                using TVGet = TEvBlobStorage::TEvVGet;
                auto result = env.SyncQueryFactory<TEvBlobStorage::TEvVGetResult>(queue, [&] {
                    return TVGet::CreateExtremeIndexQuery(vdiskId, TInstant::Max(), NKikimrBlobStorage::FastRead,
                        TVGet::EFlags::None, {}, {id});
                });
                UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(result->Record.ResultSize(), 1);
                const auto& item = result->Record.GetResult(0);
                UNIT_ASSERT_VALUES_EQUAL(item.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(item.PartsSize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(item.GetParts(0), 3);
            });
        };

        // Mirror-3-of-4 assigns metadata starting at the end of the subgroup.
        const auto donor = info->GetVDiskInSubgroup(info->Type.BlobSubgroupSize() - 1, id.Hash());
        const auto actorId = info->GetActorId(donor);
        checkMetadata(donor);
        env.SettlePDisk(actorId);
        CheckHasDonor(env, actorId, donor);

        env.CommenceReplication();
        checkMetadata(env.GetGroupInfo(groupId)->GetVDiskId(TVDiskIdShort(donor)));
    }

    Y_UNIT_TEST(SkipBadDonor) {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .VDiskReplPausedAtStart = true,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .ReplMaxQuantumBytes = 1 << 20,
            .ReplMaxDonorNotReadyCount = 2
        }};
        auto& runtime = env.Runtime;

        env.EnableDonorMode();
        env.CreateBoxAndPool(2, 1);
        env.CommenceReplication();
        env.Sim(TDuration::Seconds(30));

        const ui32 groupId = env.GetGroups().front();

        const TActorId edge = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        const TString buffer = TString(2_MB, 'b');
        for (ui32 i = 0; i < 20; ++i) {
            TLogoBlobID id(1, 1, i, 0, buffer.size(), 0);
            runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, buffer, TInstant::Max()));
            });
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
        }

        // wait for sync and stuff
        env.Sim(TDuration::Seconds(3));

        // move slot out from disk
        auto info = env.GetGroupInfo(groupId);
        const TVDiskID& vdiskId = info->GetVDiskId(0);
        const TActorId& vdiskActorId = info->GetActorId(0);
        env.SettlePDisk(vdiskActorId);

        CheckHasDonor(env, vdiskActorId, vdiskId);

        ui32 nodeId, pdiskId;
        std::tie(nodeId, pdiskId, std::ignore) = DecomposeVDiskServiceId(vdiskActorId);

        ui32 donorRequestsCount = 0;
        bool requestedFromPeers = false;

        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvGet) {
                const auto* msg = ev->Get<TEvBlobStorage::TEvGet>();
                requestedFromPeers |= msg->ReplicationTarget == 0;
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGet) {
                Y_UNUSED(nodeId);
                auto* msg = ev->Get<TEvBlobStorage::TEvVGet>();

                TVDiskID vdid = VDiskIDFromVDiskID(msg->Record.GetVDiskID());
                if (vdid == vdiskId) {
                    donorRequestsCount++;
                    auto reply = std::make_unique<TEvBlobStorage::TEvVGetResult>();
                    reply->MakeError(NKikimrProto::NOTREADY, "BS_QUEUE is not ready", msg->Record);
                    env.Runtime->Send(IEventHandle::Create(ev->Sender, ev->GetRecipientRewrite(), reply.release(), 0, ev->Cookie), ev->Sender.NodeId());
                    return false;
                }
            }
            return true;
        };

        env.CommenceReplication();

        UNIT_ASSERT_EQUAL(donorRequestsCount, 3);
        UNIT_ASSERT_C(requestedFromPeers, "The acceptor must recover from peers through DSProxy after donor failures");
    }

    // The first read from the donor fails: either with DEADLINE, or because of a reply changed by `spoilReply`.
    void CheckDonorRetry(std::function<void(TEvBlobStorage::TEvVGetResult&)> spoilReply, ui32 numBlobs = 1) {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .VDiskReplPausedAtStart = true,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = *env.Runtime;

        env.EnableDonorMode();
        env.CreateBoxAndPool(2, 1);
        env.CommenceReplication();
        env.Sim(TDuration::Seconds(30));

        const ui32 groupId = env.GetGroups().front();
        const auto info = env.GetGroupInfo(groupId);
        const TString data = TString(32_KB, 'R') + TString(96_KB, 'S');
        const TVDiskID donor = info->GetVDiskId(0);
        const TActorId donorActor = info->GetActorId(donor);
        std::vector<TLogoBlobID> parts; // one part of every blob is stored by the donor
        for (ui32 cookie = 0; parts.size() != numBlobs; ++cookie) {
            const TLogoBlobID blob(1, 1, 1, 0, data.size(), cookie);
            const ui32 partIdx = info->GetIdxInSubgroup(donor, blob.Hash());
            if (partIdx < info->Type.TotalPartCount()) {
                parts.emplace_back(blob, partIdx + 1);
                env.PutBlob(groupId, blob, data);
                env.WaitForSync(info, blob);
            }
        }

        env.SettlePDisk(donorActor);
        CheckHasDonor(env, donorActor, donor);
        const auto newInfo = env.GetGroupInfo(groupId);
        const TVDiskID acceptor = newInfo->GetVDiskId(TVDiskIdShort(donor));
        const TActorId acceptorActor = newInfo->GetActorId(acceptor);
        const ui32 target = newInfo->GetOrderNumber(acceptor);

        ui32 donorRequests = 0;
        ui32 dropRequests = 0;
        std::unique_ptr<IEventHandle> peerRead;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvDropDonor) {
                const auto* msg = ev->Get<TEvBlobStorage::TEvDropDonor>();
                if (msg->VDiskId == donor) {
                    ++dropRequests;
                    return false;
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvGet) {
                const auto* msg = ev->Get<TEvBlobStorage::TEvGet>();
                if (msg->ReplicationTarget == target) {
                    UNIT_ASSERT(!peerRead);
                    peerRead = std::move(ev);
                    return false;
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGet) {
                const auto* msg = ev->Get<TEvBlobStorage::TEvVGet>();
                const auto* sender = runtime.GetActor(ev->Sender);
                if (VDiskIDFromVDiskID(msg->Record.GetVDiskID()) == donor && sender &&
                        sender->GetActivityType() == NKikimrServices::TActivity::BS_VDISK_REPL_PROXY) {
                    ++donorRequests;
                    if (donorRequests == 1 && !spoilReply) {
                        auto reply = std::make_unique<TEvBlobStorage::TEvVGetResult>();
                        reply->MakeError(NKikimrProto::DEADLINE, "donor read timeout", msg->Record);
                        runtime.Send(IEventHandle::Create(ev->Sender, ev->GetRecipientRewrite(), reply.release(), 0,
                            ev->Cookie), ev->Sender.NodeId());
                        return false;
                    }
                    UNIT_ASSERT_VALUES_EQUAL(dropRequests, 0);
                }
            } else if (spoilReply && ev->GetTypeRewrite() == TEvBlobStorage::EvVGetResult) {
                const auto* actor = runtime.GetActor(ev->GetRecipientRewrite());
                if (actor && actor->GetActivityType() == NKikimrServices::TActivity::BS_VDISK_REPL_PROXY) {
                    auto* msg = ev->Get<TEvBlobStorage::TEvVGetResult>();
                    UNIT_ASSERT_VALUES_EQUAL(msg->Record.ResultSize(), parts.size());
                    for (ui32 i = 0; i < parts.size(); ++i) {
                        const auto& item = msg->Record.GetResult(i);
                        UNIT_ASSERT_VALUES_EQUAL(item.GetStatus(), NKikimrProto::OK);
                        UNIT_ASSERT_VALUES_EQUAL(item.GetCookie(), i);
                        UNIT_ASSERT_VALUES_EQUAL(LogoBlobIDFromLogoBlobID(item.GetBlobID()), parts[i]);
                        UNIT_ASSERT_VALUES_EQUAL(msg->GetBlobSize(item), info->Type.PartSize(parts[i]));
                    }
                    std::exchange(spoilReply, {})(*msg);
                }
            }
            return true;
        };

        auto waitUntil = [&](auto predicate, const char* phase) {
            for (ui32 i = 0; i != 600 && !predicate(); ++i) {
                env.Sim(TDuration::MilliSeconds(100));
            }
            UNIT_ASSERT_C(predicate(), phase);
        };

        runtime.Send(IEventHandle::Create(TEvBlobStorage::EvCommenceRepl, 0, acceptorActor, {}, nullptr, 0),
            acceptorActor.NodeId());
        waitUntil([&] { return peerRead != nullptr; }, "peer fallback was not requested");
        UNIT_ASSERT(!spoilReply);
        UNIT_ASSERT_VALUES_EQUAL(dropRequests, 0);
        CheckHasDonor(env, donorActor, donor);

        auto* get = peerRead->Get<TEvBlobStorage::TEvGet>();
        auto result = get->MakeErrorResponse(NKikimrProto::ERROR, "peer read failure", TGroupId::FromValue(groupId));
        runtime.Send(IEventHandle::Create(peerRead->Sender, peerRead->GetRecipientRewrite(), result.release(), 0,
            peerRead->Cookie), peerRead->Sender.NodeId());
        peerRead.reset();

        waitUntil([&] { return donorRequests == 2; }, "donor was not retried");
        env.WaitForVDiskRepl(acceptorActor, acceptor);
        waitUntil([&] { return dropRequests == 1; }, "donor was not dropped after successful retry");
        runtime.FilterFunction = {};

        TDataPartSet partSet;
        newInfo->Type.SplitData(TErasureType::CrcModeNone, data, partSet);
        for (const TLogoBlobID& part : parts) {
            env.CheckBlob(acceptorActor, acceptor, part, partSet.Parts[part.PartId() - 1].OwnedString.ConvertToString());
        }
        UNIT_ASSERT_VALUES_EQUAL(donorRequests, 2);
    }

    Y_UNIT_TEST(DeadlineDoesNotDropDonor) {
        CheckDonorRetry({});
    }

    Y_UNIT_TEST(InvalidPartDoesNotDropDonor) {
        for (ui32 partId : {0u, TBlobStorageGroupType(TErasureType::Erasure4Plus2Block).TotalPartCount() + 1}) {
            CheckDonorRetry([partId](auto& msg) {
                auto* id = msg.Record.MutableResult(0)->MutableBlobID();
                LogoBlobIDFromLogoBlobID(TLogoBlobID(LogoBlobIDFromLogoBlobID(*id), partId), id);
            });
        }
    }

    Y_UNIT_TEST(InvalidPayloadDoesNotDropDonor) {
        CheckDonorRetry([](auto& msg) {
            auto* item = msg.Record.MutableResult(0);
            item->ClearBufferData();
            item->SetPayloadId(msg.GetPayloadCount());
        });
    }

    Y_UNIT_TEST(IncompleteDataDoesNotDropDonor) {
        CheckDonorRetry([](auto& msg) { msg.Record.MutableResult(0)->ClearPayload(); });
        CheckDonorRetry([](auto& msg) { msg.Record.MutableResult(0)->SetBufferData("short"); });
    }

    Y_UNIT_TEST(InvalidCookieDoesNotStopReplication) {
        CheckDonorRetry([](auto& msg) { msg.Record.MutableResult(1)->SetCookie(0); }, 2);
        CheckDonorRetry([](auto& msg) { msg.Record.MutableResult(1)->ClearCookie(); }, 2);
        CheckDonorRetry([](auto& msg) { msg.Record.MutableResult(1)->SetCookie(2); }, 2);
        CheckDonorRetry([](auto& msg) { msg.Record.MutableResult()->RemoveLast(); }, 2);
    }

    Y_UNIT_TEST(ContinueWithFaultyDonor) {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .VDiskReplPausedAtStart = true,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .ReplMaxQuantumBytes = 1 << 20,
            .ReplMaxDonorNotReadyCount = 2
        }};
        auto& runtime = env.Runtime;

        env.EnableDonorMode();
        env.CreateBoxAndPool(2, 1);
        env.CommenceReplication();
        env.Sim(TDuration::Seconds(30));

        const ui32 groupId = env.GetGroups().front();

        const TActorId edge = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        const TString buffer = TString(2_MB, 'b');
        for (ui32 i = 0; i < 20; ++i) {
            TLogoBlobID id(1, 1, i, 0, buffer.size(), 0);
            runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, buffer, TInstant::Max()));
            });
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
        }

        // wait for sync and stuff
        env.Sim(TDuration::Seconds(3));

        // move slot out from disk
        auto info = env.GetGroupInfo(groupId);
        const TVDiskID& vdiskId = info->GetVDiskId(0);
        const TActorId& vdiskActorId = info->GetActorId(0);
        env.SettlePDisk(vdiskActorId);

        CheckHasDonor(env, vdiskActorId, vdiskId);

        ui32 nodeId, pdiskId;
        std::tie(nodeId, pdiskId, std::ignore) = DecomposeVDiskServiceId(vdiskActorId);

        ui32 droppedDonorRequestsCount = 0;
        ui32 succeededDonorRequestsCount = 0;
        bool respondError = true;

        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGet) {
                Y_UNUSED(nodeId);
                auto* msg = ev->Get<TEvBlobStorage::TEvVGet>();

                TVDiskID vdid = VDiskIDFromVDiskID(msg->Record.GetVDiskID());

                const auto* sender = env.Runtime->GetActor(ev->Sender);
                if (vdid == vdiskId && sender && sender->GetActivityType() == NKikimrServices::TActivity::BS_VDISK_REPL_PROXY) {
                    if (respondError) {
                        // Will drop current request.
                        respondError = false;
                        droppedDonorRequestsCount++;
                    } else {
                        // Will respond on next request.
                        respondError = true;
                        succeededDonorRequestsCount++;
                        return true;
                    }
                    auto reply = std::make_unique<TEvBlobStorage::TEvVGetResult>();
                    reply->MakeError(NKikimrProto::NOTREADY, "BS_QUEUE is not ready", msg->Record);
                    env.Runtime->Send(IEventHandle::Create(ev->Sender, ev->GetRecipientRewrite(), reply.release(), 0, ev->Cookie), ev->Sender.NodeId());
                    return false;
                }
            }
            return true;
        };

        env.CommenceReplication();
        UNIT_ASSERT(droppedDonorRequestsCount);
        UNIT_ASSERT(succeededDonorRequestsCount);
    }

    Y_UNIT_TEST(ConsistentWritesWhenSwitchingToDonorMode) {
        TEnvironmentSetup env{{
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = *env.Runtime;

        env.EnableDonorMode();
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(20));
        auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const ui32 groupId = groups.front();

        class TWriterActor : public TActorBootstrapped<TWriterActor> {
        public:
            const ui32 GroupId;
            bool *Stopped;
            THashSet<TLogoBlobID> Data;
            std::pair<ui32, ui32> CurrentBarrier;
            ui64 TabletId = 1;
            ui32 CurrentGeneration = 0;
            ui32 CurrentStep = 0;
            ui32 PutsInFlight = 0;

        public:
            TWriterActor(ui32 groupId, bool *stopped)
                : GroupId(groupId)
                , Stopped(stopped)
            {}

            void Bootstrap() {
                Become(&TThis::StateFunc);
                ++CurrentGeneration;
                CurrentStep = 1;
                Data.clear();
                SendToBSProxy(SelfId(), GroupId, NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(TabletId, CurrentGeneration, 0, 0,
                    true, CurrentGeneration - 1, Max<ui32>(), nullptr, nullptr, TInstant::Max(), false));
            }

            void Handle(TEvBlobStorage::TEvCollectGarbageResult::TPtr ev) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
                for (ui32 i = 0; i < 2; ++i) {
                    IssuePut();
                }
            }

            void IssuePut() {
                if (Data.size() == 10000) {
                    if (!PutsInFlight) {
                        *Stopped = true;
                    }
                    return;
                }

                ui32 len = 1 + RandomNumber(100u);
                TString data = TString::Uninitialized(len);
                char *p = data.Detach();
                char *end = p + len;
                TReallyFastRng32 rng(RandomNumber<ui64>());
                while (p + sizeof(ui32) <= end) {
                    WriteUnaligned<ui32>(p, rng());
                    p += sizeof(ui32);
                }
                for (; p != end; ++p) {
                    *p = rng();
                }

                const TLogoBlobID id(TabletId, CurrentGeneration, CurrentStep, 0, len, 0);
                SendToBSProxy(SelfId(), GroupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
                Cerr << "Put# " << id << Endl;
                Data.emplace(id);

                ++CurrentStep;
                ++PutsInFlight;
            }

            void Handle(TEvBlobStorage::TEvPutResult::TPtr ev) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
                --PutsInFlight;
                Schedule(TDuration::MicroSeconds(RandomNumber(1000u)), NActors::NewEvent<TEvents::TEvWakeup>());
            }

            STRICT_STFUNC(StateFunc,
                cFunc(TEvents::TSystem::Bootstrap, Bootstrap);
                hFunc(TEvBlobStorage::TEvCollectGarbageResult, Handle);
                hFunc(TEvBlobStorage::TEvPutResult, Handle);
                cFunc(TEvents::TSystem::Wakeup, IssuePut);
            )
        };

        bool stopped = false;
        bool resumePending = false;
        TWriterActor *writer = new TWriterActor(groupId, &stopped);
        const TActorId writerId = runtime.Register(writer, 1);
        const TActorId edge = runtime.AllocateEdgeActor(1, __FILE__, __LINE__);

        for (THPTimer timer; TDuration::Seconds(timer.Passed()) <= TDuration::Minutes(3); ) {
            NKikimrBlobStorage::TConfigRequest request;
            request.AddCommand()->MutableQueryBaseConfig();
            auto response = env.Invoke(request);
            UNIT_ASSERT(response.GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
            auto& config = response.GetStatus(0).GetBaseConfig();

            bool allReady = true;
            for (const auto& vslot : config.GetVSlot()) {
                if (!vslot.GetReady()) {
                    allReady = false;
                    break;
                }
            }

            if (!allReady) {
                env.Sim(TDuration::Seconds(1));
                continue;
            }

            if (stopped) {
                auto info = env.GetGroupInfo(groupId);
                THashMap<TLogoBlobID, ui32> parts;

                for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
                    TActorId queueId = env.CreateQueueActor(info->GetVDiskId(i), NKikimrBlobStorage::GetFastRead, 1000);
                    for (const auto& id : writer->Data) {
                        auto ev = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(info->GetVDiskId(i), TInstant::Max(),
                            NKikimrBlobStorage::FastRead, {}, {}, {id});
                        runtime.Send(IEventHandle::Create(queueId, edge, ev.release()), queueId.NodeId());
                        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(edge, false);
                        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Record.GetStatus(), NKikimrProto::OK);
                        for (const auto& item : res->Get()->Record.GetResult()) {
                            if (item.GetStatus() == NKikimrProto::OK) {
                                ++parts[id];
                                break;
                            }
                        }
                    }
                    runtime.Send(IEventHandle::Create(TEvents::TSystem::Poison, 0, queueId, {}, nullptr, 0), queueId.NodeId());
                }
                for (const auto& id : writer->Data) {
                    UNIT_ASSERT(parts[id] >= 6);
                }

                stopped = false;
                resumePending = true;
            } else {
                if (resumePending) {
                    runtime.Send(IEventHandle::Create(TEvents::TSystem::Bootstrap, 0, writerId, {}, nullptr, 0), 1);
                    resumePending = false;
                    env.Sim(TDuration::MilliSeconds(RandomNumber(1000u)));
                }

                const ui32 index = RandomNumber(config.VSlotSize());
                const auto& vslot = config.GetVSlot(index);
                Cerr << "Reassign# " << index << " -- " << SingleLineProto(vslot) << Endl;
                NKikimrBlobStorage::TConfigRequest request;
                auto *cmd = request.AddCommand()->MutableReassignGroupDisk();
                cmd->SetGroupId(vslot.GetGroupId());
                cmd->SetGroupGeneration(vslot.GetGroupGeneration());
                cmd->SetFailRealmIdx(vslot.GetFailRealmIdx());
                cmd->SetFailDomainIdx(vslot.GetFailDomainIdx());
                cmd->SetVDiskIdx(vslot.GetVDiskIdx());
                auto response = env.Invoke(request);
                UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
            }
        }
    }

    Y_UNIT_TEST(MultipleEvicts) {
        ui32 numDCs = 4;
        ui32 reassignsInFlight = 10;
        ui32 numNodes = numDCs * reassignsInFlight + 3;

        TEnvironmentSetup env{{
            .NodeCount = numNodes,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .NumDataCenters = numDCs,
        }};

        env.EnableDonorMode();
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(20));

        auto config = env.FetchBaseConfig();

        auto makeVDiskId = [](const NKikimrBlobStorage::TBaseConfig::TVSlot& vslot) {
            return TVDiskIdShort(vslot.GetFailRealmIdx(), vslot.GetFailDomainIdx(), vslot.GetVDiskIdx());
        };

        UNIT_ASSERT_VALUES_UNEQUAL(config.VSlotSize(), 0);
        const auto& evictedVSlot = config.GetVSlot(RandomNumber(config.VSlotSize()));
        const auto& evictedVDiskId = makeVDiskId(evictedVSlot);

        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvDropDonor) {
                env.Runtime->Send(IEventHandle::ForwardOnNondelivery(std::move(ev), TEvents::TEvUndelivered::Disconnected).release(), nodeId);
                return false;
            }
            return true;
        };

        auto printDonorList = [&] (NKikimrBlobStorage::TBaseConfig::TVSlot slot) {
            TStringStream str;
            for (const auto& donor : slot.GetDonors()) {
                const auto& vslot = donor.GetVSlotId();
                str << vslot.GetNodeId() << ':' << vslot.GetPDiskId() << ' ';
            }
            return str.Str();
        };

        for (ui32 i = 0; i < reassignsInFlight; ++i) {
            config = env.FetchBaseConfig();
            for (const auto& slot : config.GetVSlot()) {
                if (makeVDiskId(slot) == evictedVDiskId) {
                    NKikimrBlobStorage::TConfigRequest request;
                    auto *cmd = request.AddCommand()->MutableReassignGroupDisk();
                    cmd->SetGroupId(slot.GetGroupId());
                    cmd->SetGroupGeneration(slot.GetGroupGeneration());
                    cmd->SetFailRealmIdx(slot.GetFailRealmIdx());
                    cmd->SetFailDomainIdx(slot.GetFailDomainIdx());
                    cmd->SetVDiskIdx(slot.GetVDiskIdx());
                    auto response = env.Invoke(request);
                    // UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());

                    std::set<TPDiskId> pdisks;
                    Cerr << slot.DonorsSize() << " donors: " << printDonorList(slot) << Endl;
                    for (const auto& donor : slot.GetDonors()) {
                        const auto& vslotId = donor.GetVSlotId();
                        UNIT_ASSERT_C(pdisks.emplace(vslotId.GetNodeId(), vslotId.GetPDiskId()).second,
                                slot.DonorsSize() << " donors: " << printDonorList(slot));
                    }
                    break;
                }
            }
        }
       // env.Sim(TDuration::Seconds(10));
    }

    TVector<NKikimrBlobStorage::TBaseConfig_TVSlot_TDonorDisk> GetDonors(TEnvironmentSetup& env, const TVDiskID& vdiskId) {
        TVector<NKikimrBlobStorage::TBaseConfig_TVSlot_TDonorDisk> result;
        const auto& baseConfig = env.FetchBaseConfig();
        for (const auto& slot : baseConfig.GetVSlot()) {
            for (size_t donorId = 0; donorId < slot.DonorsSize(); ++donorId) {
                const auto& donor = slot.GetDonors(donorId);
                if (VDiskIDFromVDiskID(donor.GetVDiskId()) == vdiskId) {
                    result.push_back(donor);
                }
            }
        }
        return result;
    }

    Y_UNIT_TEST(CheckOnlineReadRequestToDonor) {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .VDiskReplPausedAtStart = true,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .ReplMaxQuantumBytes = 1 << 20,
            .ReplMaxDonorNotReadyCount = 2
        }};
        auto& runtime = env.Runtime;

        env.EnableDonorMode();
        env.CreateBoxAndPool(2, 1);
        env.CommenceReplication();
        env.Sim(TDuration::Seconds(30));

        const ui32 groupId = env.GetGroups().front();

        const TActorId edge = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        const TString buffer = TString(2_MB, 'b');
        TLogoBlobID logoBlobId(1, 1, 0, 0, buffer.size(), 0);
        TVDiskID vdiskId;
        bool vdiskIdWithBlobSet = false;
        TLogoBlobID vdiskLogoBlobId;

        // Put blob and find vdisk with it and partId = 1
        {
            env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvVPut) {
                    Y_UNUSED(nodeId);
                    auto* msg = ev->Get<TEvBlobStorage::TEvVPut>();
                    const auto& blobId = LogoBlobIDFromLogoBlobID(msg->Record.GetBlobID());
                    if (blobId.IsSameBlob(logoBlobId) && blobId.PartId() == 1 && !vdiskIdWithBlobSet) {
                        vdiskId = VDiskIDFromVDiskID(msg->Record.GetVDiskID());
                        vdiskLogoBlobId = blobId;
                        vdiskIdWithBlobSet = true;
                    } else {
                    }
                }
                return true;
            };

            runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(logoBlobId, buffer, TInstant::Max(),
                    NKikimrBlobStorage::TabletLog, TEvBlobStorage::TEvPut::TacticDefault, /*issueKeepFlag=*/ true));
            });
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT(vdiskIdWithBlobSet);
        }

        auto info = env.GetGroupInfo(groupId);
        const TActorId& vdiskActorId = info->GetActorId(vdiskId);

        // Move slot out from disk and finf donor
        env.SettlePDisk(vdiskActorId);
        CheckHasDonor(env, vdiskActorId, vdiskId);
        const auto& donors = GetDonors(env, vdiskId);
        UNIT_ASSERT_VALUES_EQUAL(donors.size(), 1);
        const auto& donor = donors.front();

        bool requestVdiskNotYet = false;
        bool fastRequestToDonor = false;
        bool asyncRequestToDonor = false;

        const auto& checkRequestToDonor = [&](std::unique_ptr<IEventHandle>& ev, const NKikimrBlobStorage::EGetHandleClass& handleClass, bool& requestExist) {
            auto* msg = ev->Get<TEvBlobStorage::TEvVGet>();
            if (msg->Record.ExtremeQueriesSize() != 1) {
                return;
            }
            const auto& query = msg->Record.GetExtremeQueries(0);
            const auto& blobId = LogoBlobIDFromLogoBlobID(query.GetId());
            const auto& slotId = donor.GetVSlotId();
            const auto& donorActorId = MakeBlobStorageVDiskID(slotId.GetNodeId(), slotId.GetPDiskId(), slotId.GetVSlotId());

            // skeleton front passes the same event on to the skeleton, count it once
            IActor *actor = env.Runtime->GetActor(ev->GetRecipientRewrite());
            if (blobId == vdiskLogoBlobId &&
                    ev->Recipient == donorActorId &&
                    (!actor || !TypeName(*actor).EndsWith("::TSkeleton")) &&
                    msg->Record.GetHandleClass() == handleClass) {
                UNIT_ASSERT(!requestExist);
                requestExist = true;
            }
            return;
        };

        // Check disk answer TEvEnrichNotYet and request FastRead from donor for online read
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            Y_UNUSED(nodeId);
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvEnrichNotYet) {
                UNIT_ASSERT(!requestVdiskNotYet);
                auto msg = ev->Get<TEvBlobStorage::TEvEnrichNotYet>()->Query.Get()->Get();
                UNIT_ASSERT_VALUES_EQUAL(msg->Record.ExtremeQueriesSize(), 1);
                const auto& query = msg->Record.GetExtremeQueries(0);
                const auto& vdid = VDiskIDFromVDiskID(msg->Record.GetVDiskID());
                const auto& blobId = LogoBlobIDFromLogoBlobID(query.GetId());
                UNIT_ASSERT(vdid.SameExceptGeneration(vdiskId));
                UNIT_ASSERT_VALUES_EQUAL(vdid.GroupGeneration, 2);
                UNIT_ASSERT_VALUES_EQUAL(blobId, vdiskLogoBlobId);
                requestVdiskNotYet = true;
            }

            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGet) {
                checkRequestToDonor(ev, NKikimrBlobStorage::EGetHandleClass::FastRead, fastRequestToDonor);
            }
            return true;
        };

        // Get blob
        {
            auto ev = NActors::NewEvent<TEvBlobStorage::TEvGet>(logoBlobId, 0, 0, TInstant::Max(), NKikimrBlobStorage::EGetHandleClass::FastRead);
            runtime->WrapInActorContext(edge, [&] {SendToBSProxy(edge, groupId, ev);});
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT(requestVdiskNotYet);
            UNIT_ASSERT(fastRequestToDonor);
        }

        // Model the acceptor knowing the Keep was released while the donor still has the old Keep.
        const auto acceptor = env.GetGroupInfo(groupId)->GetVDiskId(TVDiskIdShort(vdiskId));
        env.WithQueueId(acceptor, NKikimrBlobStorage::GetFastRead, [&](TActorId queueId) {
            enum class EReply { Valid, InvalidCookies, InvalidPayload, CookieOfOtherItem };
            auto checkRead = [&](bool indexOnly, EReply reply) {
                const TLogoBlobID id = indexOnly ? logoBlobId : vdiskLogoBlobId;
                const TLogoBlobID otherId(1, 1, 1, 0, buffer.size(), 0, vdiskLogoBlobId.PartId());
                const bool resolved = reply == EReply::Valid || reply == EReply::CookieOfOtherItem;
                const ui32 numItems = reply == EReply::CookieOfOtherItem ? 2 : 1;
                bool sawNotYet = false;
                bool changedReply = false;
                env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                    if (ev->GetTypeRewrite() == TEvBlobStorage::EvEnrichNotYet) {
                        auto& enrich = *ev->Get<TEvBlobStorage::TEvEnrichNotYet>();
                        const auto& query = enrich.Query->Get()->Record;
                        if (VDiskIDFromVDiskID(query.GetVDiskID()) == acceptor && query.ExtremeQueriesSize() == 1 &&
                                LogoBlobIDFromLogoBlobID(query.GetExtremeQueries(0).GetId()) == id) {
                            UNIT_ASSERT_VALUES_EQUAL(enrich.Result->Record.ResultSize(), 1);
                            auto& item = *enrich.Result->Record.MutableResult(0);
                            UNIT_ASSERT_VALUES_EQUAL(item.GetStatus(), NKikimrProto::NOT_YET);
                            item.ClearKeep();
                            if (reply == EReply::CookieOfOtherItem) {
                                enrich.Result->AddResult(NKikimrProto::NOT_YET, otherId);
                            } else {
                                item.SetDoNotKeep(true);
                            }
                            sawNotYet = true;
                        }
                    } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGetResult) {
                        auto* actor = runtime->GetActor(ev->GetRecipientRewrite());
                        if (actor && TypeName(*actor).EndsWith("::TDonorQueryActor")) {
                            auto& msg = *ev->Get<TEvBlobStorage::TEvVGetResult>();
                            auto& record = msg.Record;
                            UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), numItems);
                            UNIT_ASSERT_VALUES_EQUAL(record.GetResult(0).GetStatus(), NKikimrProto::OK);
                            UNIT_ASSERT_VALUES_EQUAL(record.GetResult(0).GetCookie(), 0);
                            UNIT_ASSERT(record.GetResult(0).GetKeep());
                            switch (reply) {
                                case EReply::Valid: {
                                    // A second reply for an already resolved item must not overwrite it.
                                    auto* duplicate = record.AddResult();
                                    duplicate->SetStatus(NKikimrProto::OK);
                                    duplicate->MutableBlobID()->CopyFrom(record.GetResult(0).GetBlobID());
                                    duplicate->SetCookie(0);
                                    break;
                                }
                                case EReply::InvalidCookies:
                                    record.MutableResult(0)->SetCookie(1);
                                    record.AddResult()->CopyFrom(record.GetResult(0));
                                    record.MutableResult(1)->SetCookie(Max<ui64>());
                                    record.AddResult()->CopyFrom(record.GetResult(0));
                                    record.MutableResult(2)->ClearCookie();
                                    break;
                                case EReply::InvalidPayload:
                                    record.MutableResult(0)->ClearBufferData();
                                    record.MutableResult(0)->SetPayloadId(msg.GetPayloadCount());
                                    UNIT_ASSERT_STRING_CONTAINS(msg.ToString(), "Data# <missing>");
                                    break;
                                case EReply::CookieOfOtherItem:
                                    // The flags of another pending item must not get into this one.
                                    UNIT_ASSERT_VALUES_EQUAL(record.GetResult(1).GetStatus(), NKikimrProto::NODATA);
                                    UNIT_ASSERT_VALUES_EQUAL(LogoBlobIDFromLogoBlobID(record.GetResult(1).GetBlobID()), otherId);
                                    record.MutableResult(1)->SetDoNotKeep(true);
                                    record.MutableResult(1)->SetCookie(0);
                                    record.MutableResult()->SwapElements(0, 1);
                                    break;
                            }
                            changedReply = true;
                        }
                    }
                    return true;
                };

                const TActorId readEdge = runtime->AllocateEdgeActor(queueId.NodeId(), __FILE__, __LINE__);
                const auto makeQuery = indexOnly ? &TEvBlobStorage::TEvVGet::CreateExtremeIndexQuery
                    : &TEvBlobStorage::TEvVGet::CreateExtremeDataQuery;
                const ui64 cookie = 42;
                auto query = makeQuery(acceptor, TInstant::Max(), NKikimrBlobStorage::FastRead,
                    TEvBlobStorage::TEvVGet::EFlags::None, {}, {{id, 0, 0, &cookie}}, std::nullopt);
                runtime->Send(IEventHandle::Create(queueId, readEdge, query.release()), queueId.NodeId());
                const auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(readEdge);
                env.Runtime->FilterFunction = {};

                UNIT_ASSERT(sawNotYet && changedReply);
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->Record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->Record.ResultSize(), numItems);
                const auto& item = res->Get()->Record.GetResult(0);
                UNIT_ASSERT_VALUES_EQUAL(item.GetStatus(), resolved ? NKikimrProto::OK : NKikimrProto::NOT_YET);
                UNIT_ASSERT_VALUES_EQUAL(item.GetCookie(), cookie);
                UNIT_ASSERT_VALUES_EQUAL(LogoBlobIDFromLogoBlobID(item.GetBlobID()), id);
                UNIT_ASSERT_VALUES_EQUAL(item.GetKeep(), reply == EReply::CookieOfOtherItem);
                UNIT_ASSERT_VALUES_EQUAL(item.GetDoNotKeep(), reply != EReply::CookieOfOtherItem);
                if (!resolved) {
                    UNIT_ASSERT(!res->Get()->HasBlob(item));
                } else if (indexOnly) {
                    UNIT_ASSERT(!res->Get()->HasBlob(item));
                    UNIT_ASSERT_VALUES_EQUAL(item.PartsSize(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(item.GetParts(0), vdiskLogoBlobId.PartId());
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(res->Get()->GetBlobSize(item), info->Type.PartSize(vdiskLogoBlobId));
                }
            };
            checkRead(false, EReply::InvalidCookies);
            checkRead(false, EReply::InvalidPayload);
            checkRead(false, EReply::CookieOfOtherItem);
            checkRead(false, EReply::Valid);
            checkRead(true, EReply::Valid);
        });

        // Check disk request AsyncRead from donor for replication
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            Y_UNUSED(nodeId);
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGet) {
                checkRequestToDonor(ev, NKikimrBlobStorage::EGetHandleClass::AsyncRead, asyncRequestToDonor);
            }
            return true;
        };

        // Start replication
        env.CommenceReplication();
        UNIT_ASSERT(asyncRequestToDonor);
    }
}
