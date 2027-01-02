#include "bridge_common.h"

#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/base/blobstorage_database_space_events.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_util_space_color.h>
#include <ydb/core/protos/blob_depot_config.pb.h>

Y_UNIT_TEST_SUITE(DatabaseSpace) {

    using TColor = NKikimrBlobStorage::TPDiskSpaceColor;
    using TState = NKikimrBlobStorage::TEvControllerDatabaseSpaceState;

    constexpr ui64 DatabaseSchemeShardId = 72075186224037888ull;
    constexpr ui64 DatabasePathId = 42;
    const TPathId DatabaseScope(DatabaseSchemeShardId, DatabasePathId);

    // subscribes through the local NodeWarden and records every state it gets; notifications arrive at any moment,
    // so a regular edge actor can't be used here
    class TStateCollector : public TActorBootstrapped<TStateCollector> {
        std::shared_ptr<std::vector<TState>> States;

    public:
        TStateCollector(std::shared_ptr<std::vector<TState>> states)
            : States(std::move(states))
        {}

        void Bootstrap() {
            auto ev = std::make_unique<TEvBlobStorage::TEvControllerSubscribeDatabaseSpace>();
            DatabaseScope.ToProto(ev->Record.AddSubscribe());
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), ev.release());
            Become(&TThis::StateFunc);
        }

        void Handle(TEvBlobStorage::TEvControllerDatabaseSpaceState::TPtr ev) {
            auto& record = ev->Get()->Record;
            Cerr << "Got database space state# " << record.ShortDebugString() << " at# " << SelfId() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(TPathId::FromProto(record.GetScope()), DatabaseScope);
            States->push_back(std::move(record));
        }

        STRICT_STFUNC(StateFunc,
            hFunc(TEvBlobStorage::TEvControllerDatabaseSpaceState, Handle);
        )
    };

    struct TSubscriber {
        std::shared_ptr<std::vector<TState>> States = std::make_shared<std::vector<TState>>();
        TActorId ActorId;
    };

    struct TTestContext {
        TEnvironmentSetup Env;

        static TEnvironmentSetup::TSettings MakeSettings(ui32 nodeCount) {
            return {
                .NodeCount = nodeCount,
                .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            };
        }

        explicit TTestContext(ui32 nodeCount = 8)
            : TTestContext(MakeSettings(nodeCount))
        {}

        explicit TTestContext(TEnvironmentSetup::TSettings settings, ui32 groupCount = 2)
            : Env(std::move(settings))
        {
            if (Env.Settings.NumPiles) {
                Env.CreatePool(1);
            } else {
                Env.CreateBoxAndPool(1, groupCount);
            }
            Env.Sim(TDuration::Seconds(30));
            BindPoolToDatabase();
        }

        void BindPoolToDatabase() {
            // the same way console does it for tenant pools
            NKikimrBlobStorage::TConfigRequest request;
            auto *read = request.AddCommand()->MutableReadStoragePool();
            read->SetBoxId(1);
            read->AddName(Env.StoragePoolName);
            auto response = Env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
            UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(0).StoragePoolSize(), 1);

            NKikimrBlobStorage::TDefineStoragePool pool = response.GetStatus(0).GetStoragePool(0);
            pool.MutableScopeId()->SetX1(DatabaseSchemeShardId);
            pool.MutableScopeId()->SetX2(DatabasePathId);

            request.Clear();
            request.AddCommand()->MutableDefineStoragePool()->CopyFrom(pool);
            response = Env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        }

        void SetThresholds(TColor::E block, TColor::E unblock) {
            NKikimrBlobStorage::TConfigRequest request;
            auto *us = request.AddCommand()->MutableUpdateSettings();
            us->AddDatabaseSpaceBlockColor(block);
            us->AddDatabaseSpaceUnblockColor(unblock);
            auto response = Env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        }

        TSubscriber Subscribe(ui32 nodeId) {
            TSubscriber subscriber;
            subscriber.ActorId = Env.Runtime->Register(new TStateCollector(subscriber.States), nodeId);
            return subscriber;
        }

        // wait until the subscriber gets more than `minStates` states and the last one matches
        const TState& WaitState(const TSubscriber& subscriber, bool exhausted, TDuration timeout, size_t minStates = 0) {
            const TInstant deadline = Env.Runtime->GetClock() + timeout;
            auto matches = [&] {
                return subscriber.States->size() > minStates && subscriber.States->back().GetExhausted() == exhausted;
            };
            Env.Runtime->Sim([&] { return !matches() && Env.Runtime->GetClock() < deadline; });
            UNIT_ASSERT_C(matches(), "subscriber " << subscriber.ActorId << " has not got state with Exhausted# "
                << exhausted << " within " << timeout);
            return subscriber.States->back();
        }

        // restart BS_CONTROLLER and check that the database stays blocked all the time
        void RestartControllerKeepingBlocked(const TSubscriber& subscriber, const char *what) {
            const size_t numStates = subscriber.States->size();
            Env.RestartNode(Env.Settings.ControllerNodeId);
            WaitState(subscriber, true, TDuration::Seconds(60), numStates);
            Env.Sim(TDuration::Seconds(20));
            for (size_t i = numStates; i < subscriber.States->size(); ++i) {
                UNIT_ASSERT_C((*subscriber.States)[i].GetExhausted(), "database got unblocked after " << what);
            }
        }

        // sequence numbers of injected VDisk reports, above the ones real VDisks of the test use
        ui64 LastSpaceSequence = 1'000'000'000;

        ui64 NextSpaceSequence() {
            return ++LastSpaceSequence;
        }

        static std::unique_ptr<TEvBlobStorage::TEvControllerUpdateDiskStatus> MakeVDiskReport(const TVDiskID& vdiskId,
                const NKikimrBlobStorage::TVSlotId& vslotId, TColor::E color, ui64 sequence) {
            return std::make_unique<TEvBlobStorage::TEvControllerUpdateDiskStatus>(vdiskId, vslotId.GetNodeId(),
                vslotId.GetPDiskId(), vslotId.GetVSlotId(), SpaceColorToStatusFlag(color), sequence);
        }

        static TVDiskID GetVDiskId(const NKikimrBlobStorage::TBaseConfig::TVSlot& vslot) {
            return TVDiskID(TGroupId::FromValue(vslot.GetGroupId()), vslot.GetGroupGeneration(), vslot.GetFailRealmIdx(),
                vslot.GetFailDomainIdx(), vslot.GetVDiskIdx());
        }

        void SendToNodeWarden(std::unique_ptr<TEvBlobStorage::TEvControllerUpdateDiskStatus> ev, ui32 nodeId) {
            Env.Runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(nodeId), TActorId(), ev.release()), nodeId);
        }

        // report VDisk's space color through its NodeWarden the way VDisk does
        void ReportColor(const NKikimrBlobStorage::TBaseConfig::TVSlot& vslot, TColor::E color) {
            SendToNodeWarden(MakeVDiskReport(GetVDiskId(vslot), vslot.GetVSlotId(), color, NextSpaceSequence()),
                vslot.GetVSlotId().GetNodeId());
        }

        // report VDisk's space color the way periodic PDisk metrics do (with no sequence number)
        void ReportColorInPDiskMetrics(const NKikimrBlobStorage::TBaseConfig::TVSlot& vslot, TColor::E color) {
            auto ev = MakeVDiskReport(GetVDiskId(vslot), vslot.GetVSlotId(), color, 0);
            ev->Record.ClearVDiskSpaceSequence();
            SendToNodeWarden(std::move(ev), vslot.GetVSlotId().GetNodeId());
        }

        std::tuple<ui32, ui32> GetSomePDisk() {
            const auto groups = Env.GetGroups();
            UNIT_ASSERT(!groups.empty());
            const auto groupInfo = Env.GetGroupInfo(groups.front());
            ui32 nodeId, pdiskId;
            std::tie(nodeId, pdiskId, std::ignore) = DecomposeVDiskServiceId(groupInfo->GetActorId(0));
            return {nodeId, pdiskId};
        }
    };

    Y_UNIT_TEST(SubscribeBlockAndUnblock) {
        TTestContext ctx;

        // subscribe from two actors on the same node and from another node
        const std::vector<TSubscriber> subscribers{ctx.Subscribe(1), ctx.Subscribe(1), ctx.Subscribe(2)};
        for (const auto& subscriber : subscribers) {
            ctx.WaitState(subscriber, false, TDuration::Seconds(10));
        }

        // PDisk mock does not report status flags in metrics, so BS_CONTROLLER learns the color only from VDisks
        // reporting it through the NodeWarden right away; every group has a VDisk over this PDisk and a group is as
        // bad as its worst VDisk, so the whole pool becomes exhausted
        const auto [nodeId, pdiskId] = ctx.GetSomePDisk();
        ctx.Env.SetPDiskStatusFlags(nodeId, pdiskId, TColor::YELLOW);
        for (const auto& subscriber : subscribers) {
            // must be faster than the regular NodeWarden metrics reporting period (10 seconds)
            ctx.WaitState(subscriber, true, TDuration::Seconds(9));
        }

        // raising the block color unblocks the database, once every VDisk of some group has reported its color (PDisk
        // mock doesn't report colors at all, so do it the way VDisks do)
        const auto baseConfig = ctx.Env.FetchBaseConfig();
        for (const auto& vslot : baseConfig.GetVSlot()) {
            ctx.ReportColor(vslot, TColor::YELLOW);
        }
        ctx.SetThresholds(TColor::RED, TColor::GREEN);
        for (const auto& subscriber : subscribers) {
            ctx.WaitState(subscriber, false, TDuration::Seconds(10));
        }

        // and lowering it back blocks it again
        ctx.SetThresholds(TColor::YELLOW, TColor::YELLOW);
        for (const auto& subscriber : subscribers) {
            ctx.WaitState(subscriber, true, TDuration::Seconds(10));
        }

        // disabling the feature unblocks the database
        ctx.SetThresholds(TColor::GREEN, TColor::GREEN);
        for (const auto& subscriber : subscribers) {
            ctx.WaitState(subscriber, false, TDuration::Seconds(10));
        }
    }

    Y_UNIT_TEST(Mirror3dcRecoveringRedDoesNotBlockWritesOrAllowPromotion) {
        using R = NKikimrBlobStorage::TDataCenterState;
        using S = NKikimrBlobStorage::TGroupState;
        TFeatureFlags flags;
        flags.SetEnableVDiskGroupConfigPersistence(true);
        TTestContext ctx(TEnvironmentSetup::TSettings{
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .FeatureFlags = flags,
        }, /*groupCount=*/1);
        auto& env = ctx.Env;
        ctx.SetThresholds(TColor::RED, TColor::RED);
        const auto subscriber = ctx.Subscribe(1);
        ctx.WaitState(subscriber, false, TDuration::Seconds(10));
        const ui32 groupId = env.GetGroups().front();
        const auto info = env.GetGroupInfo(groupId);
        // A mock without quota tracking starts with unknown space on every disk.
        for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
            const auto [node, pdisk, slot] = DecomposeVDiskServiceId(info->GetActorId(i));
            env.SetPDiskStatusFlags(node, pdisk, i == 6 ? TColor::RED : TColor::GREEN);
        }
        ctx.WaitState(subscriber, true, TDuration::Seconds(10));
        auto groupRed = [&] {
            const TActorId edge = env.Runtime->AllocateEdgeActor(1);
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, new TEvBlobStorage::TEvStatus(TInstant::Max()));
            });
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvStatusResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            return bool(res->Get()->StatusFlags.Raw & NKikimrBlobStorage::StatusDiskSpaceRed);
        };
        env.Sim(TDuration::Seconds(15));
        UNIT_ASSERT(groupRed());
        const auto included = env.SyncQuery<TEvBlobStorage::TEvVStatusResult, TEvBlobStorage::TEvVStatus>(
            info->GetActorId(0), info->GetVDiskId(0));
        UNIT_ASSERT(included->Record.GetStatusFlags() & NKikimrBlobStorage::StatusDiskSpaceRed);

        NKikimrBlobStorage::TConfigRequest request;
        request.SetIgnoreGroupFailModelChecks(true);
        auto* definition = request.AddCommand()->MutableDefineGroupState()->AddGroups();
        definition->SetGroupId(groupId);
        definition->SetGroupState(S::DC_FAILURE_INV1);
        for (auto role : {R::INCLUDED, R::INCLUDED, R::EXCLUDED}) {
            definition->AddFailRealmStates(role);
        }
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        // The excluded disk cannot send an improved report. Recompute on the role change itself.
        ctx.WaitState(subscriber, false, TDuration::Seconds(10));
        const size_t unblocked = subscriber.States->size();
        env.Sim(TDuration::Seconds(15));
        UNIT_ASSERT(!groupRed());

        definition->SetGroupState(S::DC_RECOVERY_INV1);
        definition->MutableFailRealmStates()->Set(2, R::RECOVERING);
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        const auto recovering = env.GetGroupInfo(groupId);
        const ui32 recoveringGeneration = recovering->GroupGeneration;
        env.Sim(TDuration::Seconds(60));
        const auto returning = env.SyncQuery<TEvBlobStorage::TEvVStatusResult, TEvBlobStorage::TEvVStatus>(
            recovering->GetActorId(6), recovering->GetVDiskId(6));
        UNIT_ASSERT(returning->Record.GetStatusFlags() & NKikimrBlobStorage::StatusDiskSpaceRed);
        UNIT_ASSERT_VALUES_EQUAL(env.GetGroupInfo(groupId)->GroupGeneration, recoveringGeneration);
        UNIT_ASSERT(!groupRed());
        const TActorId edge = env.Runtime->AllocateEdgeActor(1);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, new TEvBlobStorage::TEvPut(
                TLogoBlobID(1, 1, 1, 0, 16, 0), TString(16, 'S'), TInstant::Max()));
        });
        auto put = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(put->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT(!(put->Get()->StatusFlags.Raw & NKikimrBlobStorage::StatusDiskSpaceRed));
        UNIT_ASSERT(!subscriber.States->back().GetExhausted());

        const auto [node, pdisk, slot] = DecomposeVDiskServiceId(info->GetActorId(6));
        env.SetPDiskStatusFlags(node, pdisk, TColor::GREEN);
        env.Sim(TDuration::Seconds(60));
        UNIT_ASSERT_VALUES_EQUAL(env.GetGroupInfo(groupId)->GroupGeneration, recoveringGeneration + 1);
        UNIT_ASSERT(!groupRed());
        // A stale metric must not transiently block the database when the realm rejoins.
        for (size_t i = unblocked; i < subscriber.States->size(); ++i) {
            UNIT_ASSERT(!subscriber.States->at(i).GetExhausted());
        }
    }

    Y_UNIT_TEST(SeparateDatabaseSpaceErrors) {
        TTestContext ctx;
        const ui32 nodeId = ctx.Env.Settings.ControllerNodeId + 1;
        const TSubscriber subscriber = ctx.Subscribe(nodeId);
        const auto timeout = TDuration::Seconds(10);
        UNIT_ASSERT(!ctx.WaitState(subscriber, false, timeout).HasSeparateStorageSpaceErrors());

        const auto [diskNodeId, pdiskId] = ctx.GetSomePDisk();
        ctx.Env.SetPDiskStatusFlags(diskNodeId, pdiskId, TColor::YELLOW);
        UNIT_ASSERT(ctx.WaitState(subscriber, true, timeout).GetSeparateStorageSpaceErrors());

        auto setSeparateErrors = [&](bool enabled) {
            const size_t numStates = subscriber.States->size();
            NKikimrBlobStorage::TConfigRequest request;
            request.AddCommand()->MutableUpdateSettings()->AddEnableSeparateDatabaseSpaceErrors(enabled);
            const auto response = ctx.Env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
            const auto& state = ctx.WaitState(subscriber, true, timeout, numStates);
            UNIT_ASSERT_VALUES_EQUAL(state.HasSeparateStorageSpaceErrors(), enabled);
            UNIT_ASSERT_VALUES_EQUAL(state.GetSeparateStorageSpaceErrors(), enabled);
        };

        setSeparateErrors(false);
        setSeparateErrors(true);
        // A second subscriber on the same node receives the cached state from NodeWarden.
        const auto second = ctx.Subscribe(nodeId);
        UNIT_ASSERT(ctx.WaitState(second, true, timeout).GetSeparateStorageSpaceErrors());
        setSeparateErrors(false);

        // A single settings update must publish the new block and its reporting mode together.
        ctx.SetThresholds(TColor::GREEN, TColor::GREEN);
        ctx.WaitState(subscriber, false, timeout);
        const size_t numStates = subscriber.States->size();
        NKikimrBlobStorage::TConfigRequest request;
        auto* settings = request.AddCommand()->MutableUpdateSettings();
        settings->AddDatabaseSpaceBlockColor(TColor::YELLOW);
        settings->AddEnableSeparateDatabaseSpaceErrors(true);
        const auto response = ctx.Env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        UNIT_ASSERT(ctx.WaitState(subscriber, true, timeout, numStates).GetSeparateStorageSpaceErrors());
        UNIT_ASSERT((*subscriber.States)[numStates].GetSeparateStorageSpaceErrors());

        ctx.RestartControllerKeepingBlocked(subscriber, "BS_CONTROLLER restart with separate errors");
        UNIT_ASSERT(subscriber.States->back().GetSeparateStorageSpaceErrors());
        ctx.SetThresholds(TColor::GREEN, TColor::GREEN);
        UNIT_ASSERT(!ctx.WaitState(subscriber, false, timeout).HasSeparateStorageSpaceErrors());
    }

    Y_UNIT_TEST(InvalidThresholds) {
        TTestContext ctx;
        NKikimrBlobStorage::TConfigRequest request;
        auto *us = request.AddCommand()->MutableUpdateSettings();
        us->AddDatabaseSpaceBlockColor(TColor::YELLOW);
        us->AddDatabaseSpaceUnblockColor(TColor::ORANGE);
        auto response = ctx.Env.Invoke(request);
        UNIT_ASSERT(!response.GetSuccess());
    }

    Y_UNIT_TEST(StaleVDiskReportDoesNotUnblock) {
        TTestContext ctx;
        ctx.SetThresholds(TColor::BLACK, TColor::GREEN); // block at BLACK only, no hysteresis
        const TSubscriber subscriber = ctx.Subscribe(1);
        ctx.WaitState(subscriber, false, TDuration::Seconds(10));

        // report the first VDisk of every group the way VDisk does; VDisk reports come from different threads, so a
        // newer BLACK report may be delivered before an older RED one; note that group generations have just been
        // bumped by binding the pool to the database, which also checks that NodeWarden reports metrics with the
        // current generation
        auto report = [&](TColor::E color, ui64 sequence) {
            for (const ui32 groupId : ctx.Env.GetGroups()) {
                const auto info = ctx.Env.GetGroupInfo(groupId);
                const auto [nodeId, pdiskId, vslotId] = DecomposeVDiskServiceId(info->GetActorId(0));
                NKikimrBlobStorage::TVSlotId vslot;
                vslot.SetNodeId(nodeId);
                vslot.SetPDiskId(pdiskId);
                vslot.SetVSlotId(vslotId);
                ctx.SendToNodeWarden(TTestContext::MakeVDiskReport(info->GetVDiskId(0), vslot, color, sequence), nodeId);
            }
        };
        const ui64 redSequence = ctx.NextSpaceSequence(); // the RED report happened first...
        const ui64 blackSequence = ctx.NextSpaceSequence();
        report(TColor::BLACK, blackSequence); // ...but the BLACK one is delivered first
        ctx.WaitState(subscriber, true, TDuration::Seconds(9));
        report(TColor::RED, redSequence);

        // the stale report must not unblock the database, even after the regular metrics reporting
        const size_t numStates = subscriber.States->size();
        ctx.Env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(subscriber.States->size(), numStates);
        UNIT_ASSERT(subscriber.States->back().GetExhausted());
    }

    Y_UNIT_TEST(PDiskSnapshotDoesNotOverrideVDiskReport) {
        TTestContext ctx;
        ctx.SetThresholds(TColor::YELLOW, TColor::YELLOW);
        const TSubscriber subscriber = ctx.Subscribe(1);
        ctx.WaitState(subscriber, false, TDuration::Seconds(10));

        // every VDisk reports YELLOW, so the pool gets exhausted
        const auto baseConfig = ctx.Env.FetchBaseConfig();
        for (const auto& vslot : baseConfig.GetVSlot()) {
            ctx.ReportColor(vslot, TColor::YELLOW);
        }
        ctx.WaitState(subscriber, true, TDuration::Seconds(9));

        // a PDisk metrics snapshot taken before the change is delivered afterwards; VDisks report their colors
        // themselves, so it must be ignored
        for (const auto& vslot : baseConfig.GetVSlot()) {
            ctx.ReportColorInPDiskMetrics(vslot, TColor::GREEN);
        }
        const size_t numStates = subscriber.States->size();
        ctx.Env.Sim(TDuration::Seconds(30)); // longer than the regular metrics reporting period
        UNIT_ASSERT_VALUES_EQUAL(subscriber.States->size(), numStates);
        UNIT_ASSERT(subscriber.States->back().GetExhausted());
    }

    Y_UNIT_TEST(HysteresisSurvivesControllerRestart) {
        TTestContext ctx;
        ctx.SetThresholds(TColor::YELLOW, TColor::LIGHT_YELLOW);

        // use a node that is not restarted along with BS_CONTROLLER
        const ui32 nodeId = ctx.Env.Settings.ControllerNodeId + 1;
        const TSubscriber subscriber = ctx.Subscribe(nodeId);
        ctx.WaitState(subscriber, false, TDuration::Seconds(10));

        std::vector<NKikimrBlobStorage::TBaseConfig::TVSlot> vslots;
        const auto baseConfig = ctx.Env.FetchBaseConfig();
        for (const auto& vslot : baseConfig.GetVSlot()) {
            if (vslot.GetVSlotId().GetNodeId() == nodeId) {
                vslots.push_back(vslot);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(vslots.size(), 2); // one VDisk of every group

        // the PDisk hosts a VDisk of every group, so the pool gets exhausted
        ctx.Env.SetPDiskStatusFlags(nodeId, vslots.front().GetVSlotId().GetPDiskId(), TColor::YELLOW);
        ctx.WaitState(subscriber, true, TDuration::Seconds(9));

        // every VDisk reports LIGHT_YELLOW, which is between the unblock and block colors, so the pool stays exhausted
        for (const auto& vslot : baseConfig.GetVSlot()) {
            ctx.ReportColor(vslot, TColor::LIGHT_YELLOW);
        }
        ctx.Env.Sim(TDuration::Seconds(20)); // longer than the regular metrics reporting period
        const auto updatedBaseConfig = ctx.Env.FetchBaseConfig();
        for (const auto& vslot : updatedBaseConfig.GetVSlot()) {
            if (vslot.GetVSlotId().GetNodeId() == nodeId) {
                UNIT_ASSERT_VALUES_EQUAL(StatusFlagToSpaceColor(vslot.GetVDiskMetrics().GetStatusFlags()),
                    TColor::LIGHT_YELLOW);
            }
        }
        UNIT_ASSERT(subscriber.States->back().GetExhausted());

        // the latch must survive BS_CONTROLLER restart: the database stays blocked all the time
        ctx.RestartControllerKeepingBlocked(subscriber, "BS_CONTROLLER restart");
    }

    Y_UNIT_TEST(HysteresisSurvivesReassignmentAndRestart) {
        TTestContext ctx(9); // a spare node for reassigned VDisks
        ctx.SetThresholds(TColor::YELLOW, TColor::LIGHT_YELLOW);
        const ui32 controllerNodeId = ctx.Env.Settings.ControllerNodeId;
        const TSubscriber subscriber = ctx.Subscribe(controllerNodeId + 1);
        ctx.WaitState(subscriber, false, TDuration::Seconds(10));

        // in every group, pick the VDisk to be the worst one and a VDisk to reassign, both off the controller node
        std::map<ui32, NKikimrBlobStorage::TBaseConfig::TVSlot> worst, moved;
        const auto baseConfig = ctx.Env.FetchBaseConfig();
        for (const auto& vslot : baseConfig.GetVSlot()) {
            if (vslot.GetVSlotId().GetNodeId() == controllerNodeId) {
                continue;
            } else if (!worst.contains(vslot.GetGroupId())) {
                worst.emplace(vslot.GetGroupId(), vslot);
            } else if (!moved.contains(vslot.GetGroupId())) {
                moved.emplace(vslot.GetGroupId(), vslot);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(worst.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(moved.size(), 2);

        // the pool gets exhausted
        for (const auto& vslot : baseConfig.GetVSlot()) {
            ctx.ReportColor(vslot, TColor::YELLOW);
        }
        ctx.WaitState(subscriber, true, TDuration::Seconds(9));

        // then improves: the worst VDisk of every group is LIGHT_YELLOW, which is within the hysteresis band, and the
        // other ones are CYAN, which is below the unblock color
        for (const auto& vslot : baseConfig.GetVSlot()) {
            const auto& w = worst.at(vslot.GetGroupId());
            const bool isWorst = w.GetVSlotId().ShortDebugString() == vslot.GetVSlotId().ShortDebugString();
            ctx.ReportColor(vslot, isWorst ? TColor::LIGHT_YELLOW : TColor::CYAN);
        }
        ctx.Env.Sim(TDuration::Seconds(20)); // longer than the regular metrics reporting period
        UNIT_ASSERT(subscriber.States->back().GetExhausted());

        // reassignment bumps group generations and drops the persisted metrics of the groups' VDisks; restart
        // BS_CONTROLLER before the metrics get persisted anew, so it starts without knowing the groups' colors
        NKikimrBlobStorage::TConfigRequest request;
        for (const auto& [groupId, vslot] : moved) {
            auto *cmd = request.AddCommand()->MutableReassignGroupDisk();
            cmd->SetGroupId(vslot.GetGroupId());
            cmd->SetGroupGeneration(vslot.GetGroupGeneration());
            cmd->SetFailRealmIdx(vslot.GetFailRealmIdx());
            cmd->SetFailDomainIdx(vslot.GetFailDomainIdx());
            cmd->SetVDiskIdx(vslot.GetVDiskIdx());
        }
        const auto response = ctx.Env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());

        // the latch must be kept while colors are unknown or partially reported (CYAN VDisks may report before the
        // worst one), and after they are refreshed within the hysteresis band
        ctx.RestartControllerKeepingBlocked(subscriber, "reassignment and restart");
    }

    Y_UNIT_TEST(ResubscribeAfterControllerRestart) {
        TTestContext ctx;
        ctx.SetThresholds(TColor::YELLOW, TColor::YELLOW);

        // subscribe on a node that does not run BS_CONTROLLER
        const TSubscriber subscriber = ctx.Subscribe(ctx.Env.Settings.ControllerNodeId + 1);
        ctx.WaitState(subscriber, false, TDuration::Seconds(10));

        const auto [nodeId, pdiskId] = ctx.GetSomePDisk();
        ctx.Env.SetPDiskStatusFlags(nodeId, pdiskId, TColor::YELLOW);
        ctx.WaitState(subscriber, true, TDuration::Seconds(9));

        // BS_CONTROLLER forgets subscriptions on restart; NodeWarden subscribes again after it registers and gets
        // the state anew
        const size_t numStates = subscriber.States->size();
        ctx.Env.RestartNode(ctx.Env.Settings.ControllerNodeId);
        ctx.WaitState(subscriber, true, TDuration::Seconds(60), numStates);

        // and the restored subscription gets notified about changes
        ctx.SetThresholds(TColor::GREEN, TColor::GREEN);
        ctx.WaitState(subscriber, false, TDuration::Seconds(10));
    }

    Y_UNIT_TEST(DelayedRegistrationReplyAfterReconnect) {
        TTestContext ctx;
        auto& env = ctx.Env;
        const ui32 controller = env.Settings.ControllerNodeId;
        const ui32 node = controller + 1;
        const auto subscriber = ctx.Subscribe(node);
        ctx.WaitState(subscriber, false, TDuration::Seconds(10));
        const size_t numStates = subscriber.States->size();

        TActorId pipe;
        std::unique_ptr<IEventHandle> reply;
        bool holdReply = true;
        ui32 subscriptions = 0;
        ui32 reports = 0;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (nodeId != node) {
                return true;
            }
            if (ev->GetTypeRewrite() == TEvTabletPipe::EvSend) {
                if (ev->Type == TEvBlobStorage::EvControllerRegisterNode) {
                    pipe = ev->Recipient;
                }
                subscriptions += ev->Type == TEvBlobStorage::EvControllerSubscribeDatabaseSpace;
                reports += ev->Type == TEvBlobStorage::EvControllerUpdateGroupStat;
            } else if (holdReply && ev->GetTypeRewrite() == TEvBlobStorage::EvControllerNodeServiceSetUpdate &&
                    ev->Get<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>()->Record.GetComprehensive()) {
                UNIT_ASSERT(!reply);
                reply = std::move(ev);
                return false;
            }
            return true;
        };

        // Keep the registration reply in flight until the pipe that requested it is gone.
        env.RestartNode(controller);
        env.Sim(TDuration::Seconds(20));
        UNIT_ASSERT(pipe && reply);
        const auto oldPipe = pipe;
        env.StopNode(controller);
        env.Sim(TDuration::Seconds(5));
        UNIT_ASSERT(pipe != oldPipe);
        UNIT_ASSERT_VALUES_EQUAL(subscriptions, 0);

        reports = 0;
        holdReply = false;
        env.Runtime->Send(reply.release(), node);
        env.Sim(TDuration::Seconds(15));
        UNIT_ASSERT_VALUES_EQUAL(subscriptions, 0);
        UNIT_ASSERT_VALUES_EQUAL(reports, 0);

        // Even a connected pipe must wait for its own registration reply.
        holdReply = true;
        env.StartNode(controller);
        env.Sim(TDuration::Seconds(20));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(subscriptions, 0);
        UNIT_ASSERT_VALUES_EQUAL(reports, 0);

        holdReply = false;
        env.Runtime->Send(reply.release(), node);
        ctx.WaitState(subscriber, false, TDuration::Seconds(10), numStates);
        env.Sim(TDuration::Seconds(11));
        UNIT_ASSERT_VALUES_EQUAL(subscriptions, 1);
        UNIT_ASSERT(reports > 0);
    }

    Y_UNIT_TEST(BridgedGroupUsesDataQuorumParts) {
        TTestContext ctx(TEnvironmentSetup::TSettings{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = NBridgeTest::GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        });
        ctx.SetThresholds(TColor::YELLOW, TColor::LIGHT_YELLOW);
        const TSubscriber subscriber = ctx.Subscribe(ctx.Env.Settings.ControllerNodeId + 1);
        ctx.WaitState(subscriber, false, TDuration::Seconds(10));

        const auto groups = ctx.Env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const auto parts = NBridgeTest::GetPileGroups(ctx.Env, groups.front());
        UNIT_ASSERT_VALUES_EQUAL(parts.size(), 2);
        const auto baseConfig = ctx.Env.FetchBaseConfig();
        auto reportPart = [&](ui32 groupId, TColor::E color) {
            for (const auto& vslot : baseConfig.GetVSlot()) {
                if (vslot.GetGroupId() == groupId) {
                    ctx.ReportColor(vslot, color);
                }
            }
        };

        reportPart(parts[0], TColor::GREEN);
        ctx.Env.Sim(TDuration::Seconds(20));
        reportPart(parts[1], TColor::YELLOW);
        ctx.WaitState(subscriber, true, TDuration::Seconds(9));

        // The part gets between the unblock and block colors, so it is only the latch that keeps the pool exhausted:
        // the colors stored wouldn't make it exhausted anew.
        reportPart(parts[1], TColor::LIGHT_YELLOW);
        ctx.Env.Sim(TDuration::Seconds(20)); // let BSC persist the colors
        UNIT_ASSERT(subscriber.States->back().GetExhausted());

        // The exhaustion latch must survive a controller restart.
        ctx.RestartControllerKeepingBlocked(subscriber, "BS_CONTROLLER restart");

        // Removing the full part from the data quorum unblocks the pool without waiting for new metrics.
        const size_t numStates = subscriber.States->size();
        NBridgeTest::SwitchPileState(ctx.Env, 1, NKikimrBridge::TClusterState::SUSPENDED);
        ctx.WaitState(subscriber, false, TDuration::Seconds(10), numStates);

        // A healthy part outside the data quorum must not keep the remaining full part unblocked.
        reportPart(parts[1], TColor::GREEN);
        ctx.Env.Sim(TDuration::Seconds(20));
        reportPart(parts[0], TColor::YELLOW);
        ctx.WaitState(subscriber, true, TDuration::Seconds(9), numStates + 1);
    }

    // The group to be decommitted keeps taking writes into its VDisks until it is switched to BlobDepot, so it is still
    // counted; the test environment has no SchemeCache, so the decommission never goes beyond PENDING state.
    void CheckPendingDecommitKeepsDatabaseBlocked(TTestContext& ctx) {
        ctx.SetThresholds(TColor::YELLOW, TColor::YELLOW);
        const TSubscriber subscriber = ctx.Subscribe(ctx.Env.Settings.ControllerNodeId + 1);
        ctx.WaitState(subscriber, false, TDuration::Seconds(10));

        const auto baseConfig = ctx.Env.FetchBaseConfig();
        for (const auto& vslot : baseConfig.GetVSlot()) {
            ctx.ReportColor(vslot, TColor::YELLOW);
        }
        ctx.WaitState(subscriber, true, TDuration::Seconds(9));

        const auto groups = ctx.Env.GetGroups();
        UNIT_ASSERT(!groups.empty());
        NKikimrBlobStorage::TConfigRequest request;
        auto *cmd = request.AddCommand()->MutableDecommitGroups();
        for (const ui32 groupId : groups) {
            cmd->AddGroupIds(groupId);
        }
        cmd->SetDatabase(TStringBuilder() << '/' << ctx.Env.Runtime->GetDomainsInfo()->GetDomain()->Name);
        for (auto kind : {NKikimrBlobDepot::TChannelKind::System, NKikimrBlobDepot::TChannelKind::Data}) {
            auto *prof = cmd->AddChannelProfiles();
            prof->SetStoragePoolName(ctx.Env.StoragePoolName);
            prof->SetChannelKind(kind);
            prof->SetCount(2);
        }
        const auto response = ctx.Env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());

        const size_t numStates = subscriber.States->size();
        ctx.Env.Sim(TDuration::Seconds(20));
        size_t numPending = 0;
        const auto decommitConfig = ctx.Env.FetchBaseConfig();
        for (const auto& group : decommitConfig.GetGroup()) {
            if (Find(groups, group.GetGroupId()) != groups.end()) {
                const auto status = group.GetVirtualGroupInfo().GetDecommitStatus();
                UNIT_ASSERT_C(status == NKikimrBlobStorage::TGroupDecommitStatus::PENDING,
                    NKikimrBlobStorage::TGroupDecommitStatus::E_Name(status));
                ++numPending;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(numPending, groups.size());
        for (size_t i = numStates; i < subscriber.States->size(); ++i) {
            UNIT_ASSERT_C((*subscriber.States)[i].GetExhausted(), "database got unblocked by pending decommission");
        }
        UNIT_ASSERT(subscriber.States->back().GetExhausted());
    }

    Y_UNIT_TEST(PendingDecommitKeepsDatabaseBlocked) {
        TTestContext ctx;
        CheckPendingDecommitKeepsDatabaseBlocked(ctx);
    }

    Y_UNIT_TEST(PendingDecommitKeepsDatabaseBlockedBridged) {
        TTestContext ctx(TEnvironmentSetup::TSettings{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = NBridgeTest::GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        });
        CheckPendingDecommitKeepsDatabaseBlocked(ctx);
    }

}
