#include <ydb/library/testlib/helpers.h>
#include <library/cpp/testing/unittest/registar.h>
#include <ydb/core/util/actorsys_test/testactorsys.h>
#include <ydb/core/mind/bscontroller/self_heal.h>
#include <ydb/core/base/blobstorage_common.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>
#include <ydb/core/mind/bscontroller/impl.h>
#include <ydb/core/mind/bscontroller/layout_helpers.h>

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NBsController;

using E = NKikimrBlobStorage::EVDiskStatus;

template<typename TCallback>
void RunTestCase(TCallback&& callback) {
    TTestActorSystem runtime(1);
    runtime.Start();
    const TActorId& parentId = runtime.AllocateEdgeActor(1);
    TBlobStorageController Controller({}, new TTabletStorageInfo(1, TTabletTypes::BSController));

    Controller.CreateEmptyHostRecordsMap();
    const TActorId& selfHealId = runtime.Register(Controller.CreateSelfHealActor(), parentId, {}, {}, 1);

    callback(selfHealId, parentId, runtime);
    runtime.Stop();
}

class TVDiskResponder : public TActor<TVDiskResponder> {
public:
    TVDiskResponder()
        : TActor(&TThis::StateFunc)
    {}

    void Handle(TEvBlobStorage::TEvVStatus::TPtr ev) {
        Send(ev->Sender, new TEvBlobStorage::TEvVStatusResult(NKikimrProto::OK,
            VDiskIDFromVDiskID(ev->Get()->Record.GetVDiskID()), true, true, false, 1));
    }

    STRICT_STFUNC(StateFunc,
        hFunc(TEvBlobStorage::TEvVStatus, Handle);
    )
};

void RegisterDiskResponders(TTestActorSystem& runtime, const TIntrusivePtr<TBlobStorageGroupInfo>& info) {
    for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
        runtime.RegisterService(info->GetActorId(i), runtime.Register(new TVDiskResponder, 1));
    }
}

TIntrusivePtr<TBlobStorageGroupInfo> CreateGroup(TBlobStorageGroupType::EErasureSpecies erasure =
        TBlobStorageGroupType::Erasure4Plus2Block,
        TGroupId groupId = TGroupId::FromValue(0x82000000)) {
    const TBlobStorageGroupType groupType(erasure);
    const ui32 numFailRealms = erasure == TBlobStorageGroupType::ErasureMirror3dc ? 3 : 1;
    const ui32 numFailDomains = erasure == TBlobStorageGroupType::ErasureMirror3dc ? 3 : 0;
    const ui32 numVDisks = numFailRealms * (numFailDomains ? numFailDomains : groupType.BlobSubgroupSize());
    TVector<TActorId> actorIds;
    for (ui32 i = 0; i < numVDisks; ++i) {
        actorIds.push_back(MakeBlobStorageVDiskID(1, 1000 + i, 1000));
    }
    return MakeIntrusive<TBlobStorageGroupInfo>(groupType, 1u, numFailDomains, numFailRealms, &actorIds,
        TBlobStorageGroupInfo::EEM_NONE, TBlobStorageGroupInfo::ELCP_INITIAL, TCypherKey(), groupId);
}

TEvControllerUpdateSelfHealInfo::TGroupContent Convert(const TIntrusivePtr<TBlobStorageGroupInfo>& info,
        std::set<ui32> faultyIndexes, std::vector<E> status, std::set<ui32> phantomsOnlyIndexes = {}) {
    TEvControllerUpdateSelfHealInfo::TGroupContent res;
    res.Generation = info->GroupGeneration;
    res.Type = info->Type;
    res.Geometry = std::make_shared<TGroupGeometryInfo>(CreateGroupGeometry(info->Type));
    for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
        auto& x = res.VDisks[info->GetVDiskId(i)];
        x.Location = {1, 1000 + i, 1000};
        x.ReassignmentPriority = faultyIndexes.count(i)
            ? ESelfHealReassignmentPriority::DriveStatus
            : ESelfHealReassignmentPriority::None;
        x.UnavailabilityRisk = faultyIndexes.count(i);
        x.Decommitted = false;
        x.VDiskStatus = i < status.size() ? status[i] : E::READY;
        x.OnlyPhantomsRemain = x.VDiskStatus == E::REPLICATING && phantomsOnlyIndexes.count(i);
        x.IsReady = x.VDiskStatus == E::READY;
        x.ReadySince = TMonotonic::Zero();
    }
    return res;
}

TActorId ValidateCmd(const TActorId& parentId, TTestActorSystem& runtime, ui32 groupId, ui32 groupGeneration,
        ui32 failRealmIdx, ui32 failDomainIdx, ui32 vdiskIdx, bool isSelfHealReasonDecommit = false) {
    const TActorId timeoutId = runtime.AllocateEdgeActor(1);
    runtime.Schedule(TDuration::Minutes(1), IEventHandle::Create(timeoutId, {}, NActors::NewEvent<TEvents::TEvWakeup>()), nullptr, 1);
    auto res = runtime.WaitForEdgeActorEvent({parentId, timeoutId});
    runtime.DestroyActor(timeoutId);
    UNIT_ASSERT_EQUAL(res->GetTypeRewrite(), TEvBlobStorage::TEvControllerConfigRequest::EventType);
    auto *m = res->Get<TEvBlobStorage::TEvControllerConfigRequest>();
    UNIT_ASSERT(m->RepairOperation == EGroupRepairOperation::SelfHeal);
    auto& record = m->Record;
    auto& request = record.GetRequest();
    UNIT_ASSERT_VALUES_EQUAL(request.GetIsSelfHealReasonDecommit(), isSelfHealReasonDecommit);
    UNIT_ASSERT_VALUES_EQUAL(request.CommandSize(), 1);
    auto& cmd = request.GetCommand(0);
    UNIT_ASSERT(cmd.HasReassignGroupDisk());
    auto& reassign = cmd.GetReassignGroupDisk();
    UNIT_ASSERT_VALUES_EQUAL(reassign.GetGroupId(), groupId);
    UNIT_ASSERT_VALUES_EQUAL(reassign.GetGroupGeneration(), groupGeneration);
    UNIT_ASSERT_VALUES_EQUAL(reassign.GetFailRealmIdx(), failRealmIdx);
    UNIT_ASSERT_VALUES_EQUAL(reassign.GetFailDomainIdx(), failDomainIdx);
    UNIT_ASSERT_VALUES_EQUAL(reassign.GetVDiskIdx(), vdiskIdx);
    return res->Sender;
}

void ValidateNoCmd(const TActorId& parentId, TTestActorSystem& runtime) {
    runtime.Schedule(TDuration::Minutes(30),
        new IEventHandle(TEvents::TSystem::Wakeup, 0, parentId, {}, nullptr, 0), nullptr, 1);
    auto res = runtime.WaitForEdgeActorEvent({parentId});
    UNIT_ASSERT_EQUAL(res->GetTypeRewrite(), TEvents::TSystem::Wakeup);
}

void TestGroupDeletion(bool queueNextGroup, bool completionInFlight) {
    RunTestCase([&](const TActorId& selfHealId, const TActorId& parentId, TTestActorSystem& runtime) {
        const auto first = CreateGroup();
        const auto second = CreateGroup(TBlobStorageGroupType::Erasure4Plus2Block, TGroupId::FromValue(0x82000001));
        const auto third = CreateGroup(TBlobStorageGroupType::Erasure4Plus2Block, TGroupId::FromValue(0x82000002));
        RegisterDiskResponders(runtime, first);

        auto updateGroup = [&](const TIntrusivePtr<TBlobStorageGroupInfo>& info, bool faulty) {
            auto ev = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
            ev->GroupsToUpdate[info->GroupID] = Convert(info, faulty ? std::set<ui32>{0} : std::set<ui32>{}, {});
            runtime.Send(IEventHandle::Create(selfHealId, parentId, ev.release()), 1);
        };

        updateGroup(first, true);
        const TActorId firstReassigner = ValidateCmd(parentId, runtime, 0x82000000, 1, 0, 0, 0);

        std::unique_ptr<IEventHandle> heldCompletion;
        if (completionInFlight) {
            runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->Sender == firstReassigner && ev->Recipient == selfHealId) {
                    heldCompletion = std::move(ev);
                    return false;
                }
                return true;
            };
            runtime.Send(new IEventHandle(firstReassigner, parentId, new TEvBlobStorage::TEvControllerConfigResponse), 1);
            const TInstant deadline = runtime.GetClock() + TDuration::Minutes(1);
            runtime.Sim([&] { return !heldCompletion && runtime.GetClock() < deadline; });
            UNIT_ASSERT(heldCompletion);
            runtime.FilterFunction = {};
        }

        if (queueNextGroup) {
            updateGroup(second, true);
            ValidateNoCmd(parentId, runtime);
        }

        auto deletion = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
        deletion->GroupsToUpdate[first->GroupID] = std::nullopt;
        runtime.Send(IEventHandle::Create(selfHealId, parentId, deletion.release()), 1);

        if (!queueNextGroup) {
            if (heldCompletion) {
                runtime.Send(std::move(heldCompletion), 1);
            }
            ValidateNoCmd(parentId, runtime);
            updateGroup(second, true);
        }

        const TActorId secondReassigner = ValidateCmd(parentId, runtime, 0x82000001, 1, 0, 0, 0);
        UNIT_ASSERT_UNEQUAL(firstReassigner, secondReassigner);
        updateGroup(third, true);
        if (heldCompletion) {
            runtime.Send(std::move(heldCompletion), 1);
        }
        ValidateNoCmd(parentId, runtime);

        updateGroup(second, false);
        auto response = std::make_unique<TEvBlobStorage::TEvControllerConfigResponse>();
        auto *result = response->Record.MutableResponse();
        result->SetSuccess(true);
        result->SetConfigTxSeqNo(1);
        result->AddStatus();
        runtime.Send(new IEventHandle(secondReassigner, parentId, response.release()), 1);
        ValidateCmd(parentId, runtime, 0x82000002, 1, 0, 0, 0);
    });
}

Y_UNIT_TEST_SUITE(SelfHealActorTest) {

    Y_UNIT_TEST(GroupDeletionStartsQueuedReassign) {
        TestGroupDeletion(true, false);
    }

    Y_UNIT_TEST(GroupDeletionAllowsNewReassign) {
        TestGroupDeletion(false, false);
    }

    Y_UNIT_TEST(GroupDeletionIgnoresLateCompletionWhileIdle) {
        TestGroupDeletion(false, true);
    }

    Y_UNIT_TEST(GroupDeletionIgnoresLateCompletionWhileReassigning) {
        TestGroupDeletion(true, true);
    }

    Y_UNIT_TEST_TWIN(BlockParityFailureModel, block82) {
        for (ui32 failures = 1; failures <= 3; ++failures) {
            RunTestCase([&](const TActorId& selfHealId, const TActorId& parentId, TTestActorSystem& runtime) {
                auto info = CreateGroup(block82 ? TBlobStorageGroupType::Erasure8Plus2Block : TBlobStorageGroupType::Erasure4Plus2Block);
                RegisterDiskResponders(runtime, info);
                const ui32 index = info->GetTotalVDisksNum() - 1;
                std::vector<E> status(info->GetTotalVDisksNum(), E::READY);
                for (ui32 i = 0; i < failures; ++i) {
                    status[index - i] = E::ERROR;
                }
                auto ev = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
                ev->GroupsToUpdate[info->GroupID] = Convert(info, {index}, status);
                runtime.Send(IEventHandle::Create(selfHealId, parentId, ev.release()), 1);
                if (failures <= 2) {
                    const auto id = info->GetVDiskId(index);
                    ValidateCmd(parentId, runtime, id.GroupID.GetRawId(), id.GroupGeneration,
                        id.FailRealm, id.FailDomain, id.VDisk);
                } else {
                    ValidateNoCmd(parentId, runtime);
                }
            });
        }
    }

    Y_UNIT_TEST(SingleErrorDisk) {
        RunTestCase([&](const TActorId& selfHealId, const TActorId& parentId, TTestActorSystem& runtime) {
            auto info = CreateGroup();
            RegisterDiskResponders(runtime, info);
            auto ev = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
            ev->GroupsToUpdate[info->GroupID] = Convert(info, {0}, {E::ERROR});
            runtime.Send(IEventHandle::Create(selfHealId, parentId, ev.release()), 1);
            ValidateCmd(parentId, runtime, 0x82000000, 1, 0, 0, 0);
        });
    }

    Y_UNIT_TEST_TWIN(ReadyFaultyDiskWithPhantomsOnlyIsNotReassigned, block82) {
        RunTestCase([&](const TActorId& selfHealId, const TActorId& parentId, TTestActorSystem& runtime) {
            auto info = CreateGroup(block82 ? TBlobStorageGroupType::Erasure8Plus2Block : TBlobStorageGroupType::Erasure4Plus2Block);
            RegisterDiskResponders(runtime, info);
            auto ev = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
            ev->GroupsToUpdate[info->GroupID] = Convert(info, {0}, {E::READY, E::REPLICATING}, {1});
            runtime.Send(IEventHandle::Create(selfHealId, parentId, ev.release()), 1);
            ValidateNoCmd(parentId, runtime);
        });
    }

    Y_UNIT_TEST_TWIN(ReadyFaultyDiskWaitsForPhantomsOnlyReplicationToFinish, block82) {
        RunTestCase([&](const TActorId& selfHealId, const TActorId& parentId, TTestActorSystem& runtime) {
            auto info = CreateGroup(block82 ? TBlobStorageGroupType::Erasure8Plus2Block : TBlobStorageGroupType::Erasure4Plus2Block);
            RegisterDiskResponders(runtime, info);

            auto ev = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
            ev->GroupsToUpdate[info->GroupID] = Convert(info, {0}, {E::READY, E::REPLICATING}, {1});
            runtime.Send(IEventHandle::Create(selfHealId, parentId, ev.release()), 1);
            ValidateNoCmd(parentId, runtime);

            auto update = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
            update->VDiskStatusUpdate.push_back({
                .VDiskId = info->GetVDiskId(1),
                .OnlyPhantomsRemain = false,
                .IsReady = true,
                .VDiskStatus = E::READY,
            });
            runtime.Send(IEventHandle::Create(selfHealId, parentId, update.release()), 1);
            ValidateCmd(parentId, runtime, 0x82000000, 1, 0, 0, 0);
        });
    }

    Y_UNIT_TEST_TWIN(UnavailableFaultyDiskWithPhantomsOnlyIsReassigned, block82) {
        RunTestCase([&](const TActorId& selfHealId, const TActorId& parentId, TTestActorSystem& runtime) {
            auto info = CreateGroup(block82 ? TBlobStorageGroupType::Erasure8Plus2Block : TBlobStorageGroupType::Erasure4Plus2Block);
            RegisterDiskResponders(runtime, info);
            auto ev = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
            ev->GroupsToUpdate[info->GroupID] = Convert(info, {0}, {E::ERROR, E::REPLICATING}, {1});
            runtime.Send(IEventHandle::Create(selfHealId, parentId, ev.release()), 1);
            ValidateCmd(parentId, runtime, 0x82000000, 1, 0, 0, 0);
        });
    }

    Y_UNIT_TEST(DriveStatusHasHighestPriority) {
        RunTestCase([&](const TActorId& selfHealId, const TActorId& parentId, TTestActorSystem& runtime) {
            auto info = CreateGroup();
            RegisterDiskResponders(runtime, info);
            auto ev = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
            auto& content = ev->GroupsToUpdate[info->GroupID].emplace(Convert(info, {2}, {}));
            content.VDisks.at(info->GetVDiskId(0)).ReassignmentPriority =
                ESelfHealReassignmentPriority::MaintenanceStatus;
            content.VDisks.at(info->GetVDiskId(1)).ReassignmentPriority =
                ESelfHealReassignmentPriority::DecommitStatus;
            runtime.Send(IEventHandle::Create(selfHealId, parentId, ev.release()), 1);
            const TVDiskID expected = info->GetVDiskId(2);
            ValidateCmd(parentId, runtime, expected.GroupID.GetRawId(), expected.GroupGeneration,
                expected.FailRealm, expected.FailDomain, expected.VDisk);
        });
    }

    Y_UNIT_TEST(DecommitIsUrgentAndPropagatesReason) {
        RunTestCase([&](const TActorId& selfHealId, const TActorId& parentId, TTestActorSystem& runtime) {
            auto info = CreateGroup(TBlobStorageGroupType::ErasureMirror3dc);
            RegisterDiskResponders(runtime, info);
            std::vector<E> status(4, E::READY);
            status[3] = E::ERROR;
            auto ev = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
            auto& content = ev->GroupsToUpdate[info->GroupID].emplace(Convert(info, {}, std::move(status)));
            const TVDiskID expected = info->GetVDiskId(4);
            content.VDisks.at(expected).ReassignmentPriority = ESelfHealReassignmentPriority::DecommitStatus;
            runtime.Send(IEventHandle::Create(selfHealId, parentId, ev.release()), 1);
            ValidateCmd(parentId, runtime, expected.GroupID.GetRawId(), expected.GroupGeneration,
                expected.FailRealm, expected.FailDomain, expected.VDisk, true);
        });
    }

    Y_UNIT_TEST(MaintenanceWaitsForOtherNonReadyVDisk) {
        RunTestCase([&](const TActorId& selfHealId, const TActorId& parentId, TTestActorSystem& runtime) {
            auto info = CreateGroup(TBlobStorageGroupType::ErasureMirror3dc);
            RegisterDiskResponders(runtime, info);
            std::vector<E> status(4, E::READY);
            status[3] = E::ERROR;
            auto ev = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
            auto& content = ev->GroupsToUpdate[info->GroupID].emplace(Convert(info, {}, std::move(status)));
            content.VDisks.at(info->GetVDiskId(4)).ReassignmentPriority =
                ESelfHealReassignmentPriority::MaintenanceStatus;
            runtime.Send(IEventHandle::Create(selfHealId, parentId, ev.release()), 1);
            ValidateNoCmd(parentId, runtime);
        });
    }

    Y_UNIT_TEST(TriesEveryCandidateWithSamePriority) {
        RunTestCase([&](const TActorId& selfHealId, const TActorId& parentId, TTestActorSystem& runtime) {
            auto info = CreateGroup(TBlobStorageGroupType::ErasureMirror3dc);
            RegisterDiskResponders(runtime, info);
            std::vector<E> status(4, E::READY);
            status[3] = E::ERROR;
            auto ev = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
            ev->GroupsToUpdate[info->GroupID] = Convert(info, {0, 4}, std::move(status));
            runtime.Send(IEventHandle::Create(selfHealId, parentId, ev.release()), 1);
            const TVDiskID expected = info->GetVDiskId(4);
            ValidateCmd(parentId, runtime, expected.GroupID.GetRawId(), expected.GroupGeneration,
                expected.FailRealm, expected.FailDomain, expected.VDisk);
        });
    }

    Y_UNIT_TEST_TWIN(NoMoreThanOneReplicating, block82) {
        RunTestCase([&](const TActorId& selfHealId, const TActorId& parentId, TTestActorSystem& runtime) {
            auto info = CreateGroup(block82 ? TBlobStorageGroupType::Erasure8Plus2Block : TBlobStorageGroupType::Erasure4Plus2Block);
            RegisterDiskResponders(runtime, info);
            auto ev = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
            ev->GroupsToUpdate[info->GroupID] = Convert(info, {0}, {E::ERROR, E::REPLICATING});
            runtime.Send(IEventHandle::Create(selfHealId, parentId, ev.release()), 1);
            ValidateNoCmd(parentId, runtime);
        });
    }

    Y_UNIT_TEST(StaticGroupUsesPlacementPolicyFromPreviousSettingsUpdate) {
        RunTestCase([&](const TActorId& selfHealId, const TActorId& parentId, TTestActorSystem& runtime) {
            runtime.RegisterService(MakeBlobStorageNodeWardenID(1), parentId);
            auto info = CreateGroup(TBlobStorageGroupType::Erasure4Plus2Block, TGroupId::Zero());
            RegisterDiskResponders(runtime, info);

            auto settings = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
            settings->DonorMode = true;
            settings->UseSelfHealLocalPolicy = true;
            settings->TryToRelocateBrokenDisksLocallyFirst = true;
            runtime.Send(IEventHandle::Create(selfHealId, parentId, settings.release()), 1);

            auto ev = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
            ev->GroupsToUpdate[info->GroupID] = Convert(info, {0}, {E::ERROR});
            runtime.Send(IEventHandle::Create(selfHealId, parentId, ev.release()), 1);

            auto res = runtime.WaitForEdgeActorEvent({parentId});
            auto *msg = res->Get<NStorage::TEvNodeConfigInvokeOnRoot>();
            UNIT_ASSERT(msg->Record.HasReassignGroupDisk());
            const auto& command = msg->Record.GetReassignGroupDisk();
            UNIT_ASSERT(command.GetFromSelfHeal());
            UNIT_ASSERT(command.GetConvertToDonor());
            UNIT_ASSERT(command.GetSettleOnlyOnOperationalDisks());
            UNIT_ASSERT(command.GetUseSelfHealLocalPolicy());
            UNIT_ASSERT(command.GetTryToRelocateBrokenDisksLocallyFirst());
        });
    }

}
