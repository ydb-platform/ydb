#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/syncer/syncer.h>
#include <ydb/core/blobstorage/vdisk/ingress/blobstorage_ingress.h>

#include <array>
#include <optional>

namespace {

    struct TFixture {
        struct TVDiskResponse {
            NKikimrProto::EReplyStatus Status = NKikimrProto::NODATA;
            ui32 PartId = 0;
            TString Data;
            bool Keep = false;
            bool DoNotKeep = false;
            TDuration ReplyDelay = TDuration::Zero();
        };

        struct TStored {
            TString Data;
            TIngress Ingress;
        };

        TEnvironmentSetup Env{{
            .NodeCount = 9,
            .VDiskReplPausedAtStart = true,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
        }};
        TIntrusivePtr<TBlobStorageGroupInfo> Info;
        const TString Data = TString(1024, 'x');
        const TLogoBlobID FullId{1, 1, 1, 0, ui32(Data.size()), 0};
        std::array<TVDiskResponse, 9> VDiskResponses;

        TFixture() {
            Env.Runtime->FilterFunction = [this](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvProxyQueueState) {
                    const auto* recipient = Env.Runtime->GetActor(ev->GetRecipientRewrite());
                    if (recipient && recipient->GetActivityType() == NKikimrServices::TActivity::BS_BLOB_RECOVERY_ACTOR) {
                        // RestorePart must issue TEvVGet even without connection quorum.
                        ev->Get<TEvProxyQueueState>()->IsConnected = false;
                    }
                    return true;
                }
                if (!Info || ev->GetTypeRewrite() != TEvBlobStorage::EvVGet) {
                    return true;
                }
                const auto* sender = Env.Runtime->GetActor(ev->Sender);
                if (!sender || sender->GetActivityType() != NKikimrServices::TActivity::BS_BLOB_RECOVERY_ACTOR) {
                    return true;
                }
                const auto& request = ev->Get<TEvBlobStorage::TEvVGet>()->Record;
                UNIT_ASSERT_VALUES_EQUAL(request.ExtremeQueriesSize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(LogoBlobIDFromLogoBlobID(request.GetExtremeQueries(0).GetId()), FullId);
                const auto vdiskId = VDiskIDFromVDiskID(request.GetVDiskID());
                const auto& response = VDiskResponses.at(Info->GetIdxInSubgroup(vdiskId, FullId.Hash()));
                if (response.Status == NKikimrProto::UNKNOWN) {
                    return false;
                }
                auto reply = std::make_unique<TEvBlobStorage::TEvVGetResult>();
                reply->Record.SetStatus(NKikimrProto::OK);
                reply->Record.MutableVDiskID()->CopyFrom(request.GetVDiskID());
                if (response.Status == NKikimrProto::OK) {
                    reply->AddResult(response.Status, TLogoBlobID(FullId, response.PartId), 0,
                        TRope(response.Data), nullptr, nullptr, response.Keep, response.DoNotKeep);
                } else {
                    reply->AddResult(response.Status, FullId);
                }
                Env.Runtime->Schedule(response.ReplyDelay, IEventHandle::Create(ev->Sender, ev->GetRecipientRewrite(),
                    reply.release(), 0, ev->Cookie), nullptr, ev->Sender.NodeId());
                return false;
            };
            Env.CreateBoxAndPool(1, 1);
            Env.Sim(TDuration::Minutes(1));
            const auto groups = Env.GetGroups();
            UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
            Info = Env.GetGroupInfo(groups.front());
        }

        ~TFixture() {
            Env.Runtime->FilterFunction = nullptr;
        }

        TVDiskID VDisk(ui32 subgroupIdx) const {
            return Info->GetVDiskInSubgroup(subgroupIdx, FullId.Hash());
        }

        void EnterLeaving(ui32 leavingRealm) {
            using R = NKikimrBlobStorage::TDataCenterState;
            ui32 groupId = Info->GroupID.GetRawId();
            NKikimrBlobStorage::TConfigRequest config;
            config.SetIgnoreGroupFailModelChecks(true);
            auto *definition = config.AddCommand()->MutableDefineGroupState()->AddGroups();
            definition->SetGroupId(groupId);
            definition->SetGroupState(NKikimrBlobStorage::TGroupState::DC_FAILURE);
            for (ui32 realm = 0; realm < 3; ++realm) {
                definition->AddFailRealmStates(realm == leavingRealm ? R::LEAVING : R::INCLUDED);
            }
            auto response = Env.Invoke(config);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            Env.Sim(TDuration::Seconds(5));
            Info = Env.GetGroupInfo(groupId);
            UNIT_ASSERT(Info->GetMirror3dcState().State == NKikimrBlobStorage::TGroupState::DC_FAILURE);
            UNIT_ASSERT(Info->GetFailRealmState(leavingRealm) == R::LEAVING);
        }

        void PutLocalPart(ui32 subgroupIdx, ui32 partId) {
            Env.PutBlob(VDisk(subgroupIdx), TLogoBlobID(FullId, partId), Data);
        }

        NKikimrBlobStorage::TEvVRestorePartResult RestorePart(ui32 subgroupIdx, ui32 partId,
                TDuration timeout = TDuration::Seconds(30), bool issueKeepFlag = false) {
            const auto vdiskId = VDisk(subgroupIdx);
            const auto target = Info->GetActorId(TVDiskIdShort(vdiskId));
            const auto edge = Env.Runtime->AllocateEdgeActor(target.NodeId(), __FILE__, __LINE__);
            const auto deadline = Env.Runtime->GetClock() + timeout;
            auto request = std::make_unique<TEvVRestorePart>();
            VDiskIDFromVDiskID(vdiskId, request->Record.MutableVDiskID());
            LogoBlobIDFromLogoBlobID(TLogoBlobID(FullId, partId), request->Record.MutableBlobID());
            request->Record.SetDeadline(deadline.GetValue());
            request->Record.SetIssueKeepFlag(issueKeepFlag);
            Env.Runtime->Send(IEventHandle::Create(target, edge, request.release()), target.NodeId());
            const auto result = Env.WaitForEdgeActorEvent<TEvVRestorePartResult>(edge, true,
                deadline + TDuration::Seconds(1));
            UNIT_ASSERT(result);
            return result->Get()->Record;
        }

        std::optional<TStored> Read(ui32 subgroupIdx, ui32 partId) {
            const auto vdiskId = VDisk(subgroupIdx);
            const auto target = Info->GetActorId(TVDiskIdShort(vdiskId));
            const auto queue = Env.CreateQueueActor(vdiskId, NKikimrBlobStorage::GetFastRead, 123, target.NodeId());
            const auto edge = Env.Runtime->AllocateEdgeActor(target.NodeId(), __FILE__, __LINE__);
            auto query = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(vdiskId, TInstant::Max(),
                NKikimrBlobStorage::FastRead, TEvBlobStorage::TEvVGet::EFlags::ShowInternals, {},
                {TLogoBlobID(FullId, partId)});
            query->SuppressCorruptedBlobRestoration = true;
            Env.Runtime->Send(IEventHandle::Create(queue, edge, query.release()), edge.NodeId());
            const auto result = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(edge);
            Env.Runtime->Send(IEventHandle::Create(TEvents::TSystem::Poison, 0, queue, {}, nullptr, 0), queue.NodeId());
            const auto& record = result->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), 1);
            const auto& item = record.GetResult(0);
            if (item.GetStatus() == NKikimrProto::NODATA) {
                return std::nullopt;
            }
            UNIT_ASSERT_VALUES_EQUAL(item.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT(item.HasIngress());
            return TStored{result->Get()->GetBlobData(item).ConvertToString(), TIngress(item.GetIngress())};
        }

        void CheckWritten(ui32 subgroupIdx, ui32 partId, bool keep = false) {
            const auto stored = Read(subgroupIdx, partId);
            UNIT_ASSERT(stored);
            UNIT_ASSERT_VALUES_EQUAL(stored->Data, Data);
            UNIT_ASSERT_VALUES_EQUAL(stored->Ingress.LocalParts(Info->Type).Raw(),
                NMatrix::TVectorType::MakeOneHot(partId - 1, Info->Type.TotalPartCount()).Raw());
            UNIT_ASSERT_VALUES_EQUAL(stored->Ingress.IsKeep(Info->Type), keep);
            UNIT_ASSERT(!stored->Ingress.IsDoNotKeep(Info->Type));
        }
    };

} // anonymous namespace

Y_UNIT_TEST_SUITE(VPut) {
    Y_UNIT_TEST(DuplicateSameData) {
        TFixture f;
        f.PutLocalPart(0, 1);
        f.PutLocalPart(0, 1);
        f.CheckWritten(0, 1);
    }

    Y_UNIT_TEST(DuplicateDifferentData) {
        TFixture f;
        // Model replacing conflicting local bytes without involving TEvVRestorePart.
        f.Env.PutBlob(f.VDisk(0), TLogoBlobID(f.FullId, 1), TString(f.Data.size(), 'z'));
        f.PutLocalPart(0, 1);
        f.CheckWritten(0, 1);
    }
}

Y_UNIT_TEST_SUITE(VRestorePart) {
    Y_UNIT_TEST(Mirror3dcRepairSyncer) {
        TFixture fixture;
        fixture.PutLocalPart(0, 1);
        fixture.PutLocalPart(3, 1);
        fixture.PutLocalPart(1, 2);
        fixture.PutLocalPart(4, 2);
        fixture.VDiskResponses[0] = {.Status = NKikimrProto::OK, .PartId = 1, .Data = fixture.Data};

        TActorId edge = fixture.Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        TInstant deadline = fixture.Env.Runtime->GetClock() + TDuration::Minutes(1);
        fixture.Env.Runtime->Register(NGroupSyncer::CreateMirror3dcRepairSyncer(fixture.Info, edge), 1);
        NGroupSyncer::TEvMirror3dcRepairScanResult::TPtr result =
            fixture.Env.WaitForEdgeActorEvent<NGroupSyncer::TEvMirror3dcRepairScanResult>(edge, true, deadline + TDuration::Seconds(1));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
        fixture.CheckWritten(2, 3);
        UNIT_ASSERT(!fixture.Read(5, 3));
        UNIT_ASSERT(!fixture.Read(8, 3));
    }

    Y_UNIT_TEST(RepairQueriesLeavingRealm) {
        TFixture f;
        f.Env.CommenceReplication();
        // A legal NORMAL write placed both pairs outside the realm that needs repair.
        for (ui32 disk : {0u, 1u, 3u, 4u}) {
            f.PutLocalPart(disk, disk % 3 + 1);
        }
        const ui32 leaving = f.VDisk(0).FailRealm;
        const ui32 groupId = f.Info->GroupID.GetRawId();
        const TActorId edge = f.Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        ui32 leavingReads = 0;
        f.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NGroupSyncer::TEvRunMirror3dcRepair::EventType && event->Sender != edge) {
                return false; // run one scan explicitly below
            }
            if (event->GetTypeRewrite() == TEvBlobStorage::EvVGet) {
                const auto *sender = f.Env.Runtime->GetActor(event->Sender);
                if (sender && sender->GetActivityType() == NKikimrServices::TActivity::BS_BLOB_RECOVERY_ACTOR) {
                    const auto& record = event->Get<TEvBlobStorage::TEvVGet>()->Record;
                    leavingReads += record.GetVDiskID().GetRing() == leaving;
                }
            }
            return true;
        };
        f.EnterLeaving(leaving);
        UNIT_ASSERT_VALUES_EQUAL(f.RestorePart(6, 1).GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT(!f.Read(6, 1));
        UNIT_ASSERT(!f.Read(2, 3));
        auto request = std::make_unique<NGroupSyncer::TEvRunMirror3dcRepair>();
        request->Record.SetGroupId(groupId);
        request->Record.SetGeneration(f.Info->GroupGeneration);
        f.Env.Runtime->Send(IEventHandle::Create(MakeBlobStorageNodeWardenID(1), edge, request.release()), 1);
        auto result = f.Env.WaitForEdgeActorEvent<NGroupSyncer::TEvRunMirror3dcRepairResult>(
            edge, false, f.Env.Runtime->GetClock() + TDuration::Minutes(1));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT(leavingReads);
        f.CheckWritten(2, 3);
        UNIT_ASSERT(!f.Read(5, 3));
        UNIT_ASSERT(!f.Read(8, 3));
    }

    Y_UNIT_TEST(Mirror3dcRepairSyncerPropagatesKeep) {
        TFixture fixture;
        fixture.PutLocalPart(0, 1);
        fixture.PutLocalPart(3, 1);
        fixture.PutLocalPart(1, 2);
        fixture.PutLocalPart(4, 2);
        fixture.VDiskResponses[0] = {.Status = NKikimrProto::OK, .PartId = 1, .Data = fixture.Data};

        auto previousFilter = fixture.Env.Runtime->FilterFunction;
        fixture.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::TEvAssimilateResult::EventType) {
                for (auto& blob : event->Get<TEvBlobStorage::TEvAssimilateResult>()->Blobs) {
                    if (blob.Id == fixture.FullId) {
                        blob.Keep = true;
                    }
                }
            }
            return previousFilter(node, event);
        };
        TActorId edge = fixture.Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        TInstant deadline = fixture.Env.Runtime->GetClock() + TDuration::Minutes(1);
        fixture.Env.Runtime->Register(NGroupSyncer::CreateMirror3dcRepairSyncer(fixture.Info, edge), 1);
        NGroupSyncer::TEvMirror3dcRepairScanResult::TPtr result =
            fixture.Env.WaitForEdgeActorEvent<NGroupSyncer::TEvMirror3dcRepairScanResult>(edge, true, deadline + TDuration::Seconds(1));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
        fixture.CheckWritten(2, 3, true);
        UNIT_ASSERT(!fixture.Read(5, 3));
        UNIT_ASSERT(!fixture.Read(8, 3));
    }

    Y_UNIT_TEST(Mirror3dcRepairSyncerPropagatesBlocks) {
        using TEv = TEvBlobStorage;
        TFeatureFlags flags;
        flags.SetEnableVDiskGroupConfigPersistence(true);
        TEnvironmentSetup env({
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .FeatureFlags = flags,
        });
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const ui32 groupId = env.GetGroups().front();
        const ui32 generation = 5;
        constexpr ui64 numTablets = 20; // more than the syncer keeps in flight
        const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);

        // Nodes 1-3, 4-6 and 7-9 make data centers 1, 2 and 3. The last one is cut off while the blocks get confirmed.
        auto isLate = [](ui32 nodeId) { return nodeId >= 7; };
        for (ui32 nodeId = 7; nodeId <= 9; ++nodeId) {
            env.Runtime->WrapInActorContext(env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__), [&] {
                for (ui32 peer = 1; peer <= 6; ++peer) {
                    TActivationContext::Send(IEventHandle::Create(TEvInterconnect::EvDisconnect, 0,
                        TActivationContext::InterconnectProxy(peer), {}, nullptr, 0));
                }
            });
        }
        env.Sim(TDuration::Seconds(5));
        for (ui64 tabletId = 1; tabletId <= numTablets; ++tabletId) {
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEv::TEvBlock>(tabletId, generation, TInstant::Max()));
            });
            const auto res = env.WaitForEdgeActorEvent<TEv::TEvBlockResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::OK, res->Get()->ErrorReason);
        }

        // Keep SyncLog blocked even after reconnect so only repair can supply the missing blocks.
        std::optional<ui32> repairedGeneration;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            const auto type = ev->GetTypeRewrite();
            if (type == NGroupSyncer::TEvRunMirror3dcRepairResult::EventType) {
                const auto& result = ev->Get<NGroupSyncer::TEvRunMirror3dcRepairResult>()->Record;
                if (result.GetGroupId() == groupId && result.GetStatus() == NKikimrProto::OK) {
                    repairedGeneration = result.GetGeneration();
                }
            }
            return !isLate(nodeId) || (type != TEv::EvVSyncResult && type != TEv::EvVSyncFullResult);
        };
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        for (ui32 nodeId = 7; nodeId <= 9; ++nodeId) {
            for (ui32 peer = 1; peer <= 6; ++peer) {
                env.Runtime->ReconnectNodes(nodeId, peer);
            }
        }
        env.Sim(TDuration::Seconds(30));

        auto checkBlocks = [&](bool repaired) {
            const auto info = env.GetGroupInfo(groupId);
            std::array<ui32, numTablets> copies{};
            ui32 numLateDisks = 0;
            for (const auto& disk : info->GetVDisks()) {
                if (!isLate(info->GetActorId(disk.OrderNumber).NodeId())) {
                    continue;
                }
                ++numLateDisks;
                const auto id = info->GetVDiskId(disk.OrderNumber);
                env.WithQueueId(id, NKikimrBlobStorage::GetFastRead, [&](TActorId queue) {
                    for (ui64 tablet = 1; tablet <= numTablets; ++tablet) {
                        const auto reply = env.SyncQuery<TEv::TEvVGetBlockResult, TEv::TEvVGetBlock>(
                            queue, tablet, id, TInstant::Max());
                        const auto& record = reply->Record;
                        if (record.GetStatus() != NKikimrProto::NODATA) {
                            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                            UNIT_ASSERT_VALUES_EQUAL(record.GetGeneration(), generation);
                            ++copies[tablet - 1];
                        }
                    }
                });
            }
            UNIT_ASSERT_VALUES_EQUAL(numLateDisks, 3);
            // DC_FAILURE writes require two copies in each remaining Included realm.
            for (ui64 tablet = 1; tablet <= numTablets; ++tablet) {
                const ui32 count = copies[tablet - 1];
                UNIT_ASSERT_C(repaired ? count >= 2 : count == 0, "tablet# " << tablet << " copies# " << count);
            }
        };
        checkBlocks(false);

        NKikimrBlobStorage::TConfigRequest request;
        auto *command = request.AddCommand()->MutableDefineDataCenterStates();
        for (const char *name : {"1", "2"}) {
            auto *dc = command->AddDataCenter();
            dc->SetName(name);
            dc->SetState(NKikimrBlobStorage::TDataCenterState::EXCLUDED);
        }
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        for (ui32 i = 0; i < 60 && !repairedGeneration; ++i) {
            env.Sim(TDuration::Seconds(5));
        }
        UNIT_ASSERT(repairedGeneration);
        // Repair can finish, but promotion still needs the third realm to finish GenerationSync.
        env.Sim(TDuration::Seconds(30));
        const auto info = env.GetGroupInfo(groupId);
        UNIT_ASSERT_VALUES_EQUAL(info->GroupGeneration, *repairedGeneration);
        UNIT_ASSERT(info->GetMirror3dcState().State == NKikimrBlobStorage::TGroupState::DC_FAILURE);
        checkBlocks(true);
    }

    Y_UNIT_TEST(NodeWardenStartsRepairSyncer) {
        TFixture fixture;
        fixture.PutLocalPart(0, 1);
        fixture.PutLocalPart(3, 1);
        fixture.PutLocalPart(1, 2);
        fixture.PutLocalPart(4, 2);
        fixture.VDiskResponses[0] = {.Status = NKikimrProto::OK, .PartId = 1, .Data = fixture.Data};
        ui32 node = fixture.Info->GetActorId(TVDiskIdShort(fixture.VDisk(0))).NodeId();
        TActorId edge = fixture.Env.Runtime->AllocateEdgeActor(node, __FILE__, __LINE__);
        std::unique_ptr<NGroupSyncer::TEvRunMirror3dcRepair> request = std::make_unique<NGroupSyncer::TEvRunMirror3dcRepair>();
        request->Record.SetGroupId(fixture.Info->GroupID.GetRawId());
        request->Record.SetGeneration(fixture.Info->GroupGeneration);
        fixture.Env.Runtime->Send(IEventHandle::Create(MakeBlobStorageNodeWardenID(node), edge, request.release(), 0, 17), node);
        NGroupSyncer::TEvRunMirror3dcRepairResult::TPtr result =
            fixture.Env.WaitForEdgeActorEvent<NGroupSyncer::TEvRunMirror3dcRepairResult>(
                edge, true, fixture.Env.Runtime->GetClock() + TDuration::Minutes(1));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 17);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetGeneration(), fixture.Info->GroupGeneration);
        fixture.CheckWritten(2, 3);
    }

    Y_UNIT_TEST(NodeWardenRejectsObsoleteRepairGeneration) {
        TFixture fixture;
        TActorId edge = fixture.Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        std::unique_ptr<NGroupSyncer::TEvRunMirror3dcRepair> request = std::make_unique<NGroupSyncer::TEvRunMirror3dcRepair>();
        request->Record.SetGroupId(fixture.Info->GroupID.GetRawId());
        request->Record.SetGeneration(fixture.Info->GroupGeneration - 1);
        fixture.Env.Runtime->Send(IEventHandle::Create(MakeBlobStorageNodeWardenID(1), edge, request.release(), 0, 18), 1);
        NGroupSyncer::TEvRunMirror3dcRepairResult::TPtr result =
            fixture.Env.WaitForEdgeActorEvent<NGroupSyncer::TEvRunMirror3dcRepairResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 18);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::RACE);
    }

    Y_UNIT_TEST(MissingPart) {
        TFixture f;
        f.VDiskResponses[1] = {.Status = NKikimrProto::OK, .PartId = 2, .Data = f.Data};
        UNIT_ASSERT_VALUES_EQUAL(f.RestorePart(0, 1).GetStatus(), NKikimrProto::OK);
        f.CheckWritten(0, 1);
    }

    Y_UNIT_TEST(HandoffPart) {
        TFixture f;
        f.VDiskResponses[1] = {.Status = NKikimrProto::OK, .PartId = 2, .Data = f.Data};
        UNIT_ASSERT_VALUES_EQUAL(f.RestorePart(3, 1).GetStatus(), NKikimrProto::OK);
        f.CheckWritten(3, 1);
    }

    Y_UNIT_TEST(LocalPartRecoveryTimeout) {
        TFixture f;
        f.PutLocalPart(0, 1);
        f.VDiskResponses[1].Status = NKikimrProto::UNKNOWN;
        UNIT_ASSERT_VALUES_EQUAL(f.RestorePart(0, 1, TDuration::Seconds(1)).GetStatus(), NKikimrProto::DEADLINE);
        f.CheckWritten(0, 1);
    }

    Y_UNIT_TEST(LocalPartNoRecoveryData) {
        TFixture f;
        f.PutLocalPart(0, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.RestorePart(0, 1).GetStatus(), NKikimrProto::NODATA);
        f.CheckWritten(0, 1);
    }

    Y_UNIT_TEST(RewriteLocalPart) {
        TFixture f;
        f.PutLocalPart(0, 1);
        f.VDiskResponses[1] = {.Status = NKikimrProto::OK, .PartId = 2, .Data = f.Data, .Keep = true};
        UNIT_ASSERT_VALUES_EQUAL(f.RestorePart(0, 1).GetStatus(), NKikimrProto::OK);
        f.CheckWritten(0, 1, /*keep=*/true);
    }

    Y_UNIT_TEST(DifferentLocalData) {
        TFixture f;
        const TString localData(f.Data.size(), 'z');
        // Write valid storage data whose contents differ from the recovered blob.
        f.Env.PutBlob(f.VDisk(0), TLogoBlobID(f.FullId, 1), localData);
        f.VDiskResponses[1] = {.Status = NKikimrProto::OK, .PartId = 2, .Data = f.Data};
        UNIT_ASSERT_VALUES_EQUAL(f.RestorePart(0, 1).GetStatus(), NKikimrProto::OK);
        f.CheckWritten(0, 1);
    }

    Y_UNIT_TEST(Corrupted) {
        TFixture f;
        f.VDiskResponses[1] = {.Status = NKikimrProto::OK, .PartId = 2, .Data = f.Data};
        f.VDiskResponses[2] = {.Status = NKikimrProto::OK, .PartId = 3, .Data = TString(f.Data.size(), 'y'),
            .ReplyDelay = TDuration::Seconds(1)};
        UNIT_ASSERT_VALUES_EQUAL(f.RestorePart(0, 1).GetStatus(), NKikimrProto::OK);
        f.Env.Sim(TDuration::Seconds(2));
        f.CheckWritten(0, 1);
    }

    Y_UNIT_TEST(NoData) {
        TFixture f;
        UNIT_ASSERT_VALUES_EQUAL(f.RestorePart(0, 1).GetStatus(), NKikimrProto::NODATA);
        UNIT_ASSERT(!f.Read(0, 1));
    }

    Y_UNIT_TEST(Keep) {
        TFixture f;
        f.VDiskResponses[1] = {.Status = NKikimrProto::OK, .PartId = 2, .Data = f.Data, .Keep = true};
        UNIT_ASSERT_VALUES_EQUAL(f.RestorePart(0, 1).GetStatus(), NKikimrProto::OK);
        f.CheckWritten(0, 1, /*keep=*/true);
    }

    Y_UNIT_TEST(DoNotKeep) {
        TFixture f;
        f.VDiskResponses[1] = {.Status = NKikimrProto::OK, .PartId = 2, .Data = f.Data, .DoNotKeep = true};
        UNIT_ASSERT_VALUES_EQUAL(f.RestorePart(0, 1).GetStatus(), NKikimrProto::OK);
        f.CheckWritten(0, 1);
    }

    Y_UNIT_TEST(IssueKeepFlag) {
        TFixture f;
        f.VDiskResponses[1] = {.Status = NKikimrProto::OK, .PartId = 2, .Data = f.Data};
        UNIT_ASSERT_VALUES_EQUAL(f.RestorePart(0, 1, TDuration::Seconds(30), /*issueKeepFlag=*/true).GetStatus(),
            NKikimrProto::OK);
        f.CheckWritten(0, 1, /*keep=*/true);
    }

    Y_UNIT_TEST(RecoveryTimeout) {
        TFixture f;
        f.VDiskResponses[1].Status = NKikimrProto::UNKNOWN;
        UNIT_ASSERT_VALUES_EQUAL(f.RestorePart(0, 1, TDuration::Seconds(1)).GetStatus(), NKikimrProto::DEADLINE);
        UNIT_ASSERT(!f.Read(0, 1));
    }
}
