#include "board_reset.h"
#include "statestorage_impl.h"
#include "tabletid.h"

#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {
namespace {

using TBoard = TEvStateStorage;
using TResult = TEvBoardReset::TEvResult;

struct TQuorumRuntime : TTestBasicRuntime {
    const TString Path = "rediscovery+1/100";
    TActorId Edge;
    NKikimrConfig::TStateStorageConfig Config;

    TQuorumRuntime() : TTestBasicRuntime(3) {
        // All majorities span groups. The final group repeats the first voter.
        for (ui32 node : {0, 1, 2, 0}) {
            auto* group = Config.AddRingGroups();
            group->SetNToSelect(1);
            group->AddNode(GetNodeId(node));
        }
        Config.MutableRingGroups(0)->SetPileState(NKikimrConfig::TStateStorageConfig::SYNCHRONIZED);
        Config.MutableRingGroups(3)->SetWriteOnly(true);
        auto info = BuildStateStorageBoardInfo(Config);
        for (ui32 i = 0; i < GetNodeCount(); ++i) {
            AddLocalService(info->RingGroups[i].Rings.front().Replicas.front(),
                TActorSetupCmd(CreateStateStorageBoardReplica(info, 0), TMailboxType::Revolving, 0), i);
        }
        AddLocalService(MakeStateStorageProxyID(), TActorSetupCmd(CreateStateStorageProxy(info, info, info), TMailboxType::Revolving, 0));
        Initialize(TAppPrepare().Unwrap());
        GetAppData().DomainsConfig.MutableExplicitStateStorageBoardConfig()->CopyFrom(Config);
        Edge = AllocateEdgeActor();
    }

    TActorId Start(bool watch) {
        const auto id = Register(watch ? CreateBoardResetWatch(Path, Edge) : CreateBoardReset(Path, Edge, TDuration::Seconds(2)));
        EnableScheduleForActor(id);
        return id;
    }

    void Expect(TActorId sender, bool success) {
        auto event = GrabEdgeEventIf<TResult>(Edge, [&](const auto& ev) { return ev->Sender == sender; }, TDuration::Seconds(10));
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->Path, Path);
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->Success, success);
    }
};

Y_UNIT_TEST_SUITE(TBoardResetQuorum) {
    Y_UNIT_TEST(IntersectingMajorities) {
        TQuorumRuntime r;
        TBlockEvents<TBoard::TEvReplicaBoardLookup> spare(r, [](const auto& ev) { return ev->Cookie == 3; });
        TBlockEvents<TBoard::TEvReplicaBoardReset> missing(r, [](const auto& ev) { return ev->Cookie == 1; });
        TBlockEvents<TBoard::TEvReplicaBoardReset> common(r, [](const auto& ev) { return ev->Cookie == 2; });
        const auto watch = r.Start(true);
        r.Expect(watch, true);
        TBlockEvents<TResult> results(r);
        const auto reset = r.Start(false);
        r.SimulateSleep(TDuration::MilliSeconds(20));
        UNIT_ASSERT_VALUES_EQUAL(common.size(), 1);
        UNIT_ASSERT(results.empty());
        results.Stop();
        common.Stop().Unblock();
        r.Expect(reset, true);
        r.Expect(watch, false);
    }

    Y_UNIT_TEST(LateRegistrationCannotReplaceLostSession) {
        TQuorumRuntime r;
        TBlockEvents<TBoard::TEvReplicaBoardResetAck> spare(r, [](const auto& ev) { return ev->Cookie == 3; });
        const auto watch = r.Start(true);
        r.Expect(watch, true);
        r.WaitFor("third registration", [&] { return spare.size() == 1; });
        spare.Stop().Unblock();
        r.DisconnectNodes(0, 1);
        r.Expect(watch, false);
    }

    Y_UNIT_TEST(OnlyDistinctAppliedRepliesCount) {
        TQuorumRuntime r;
        TBlockEvents<TBoard::TEvReplicaBoardResetAck> acks(r);
        TBlockEvents<TBoard::TEvReplicaBoardUnsubscribe> releases(r);
        const auto watch = r.Start(true);
        r.WaitFor("three registrations", [&] { return acks.size() == 3; });
        auto sendReply = [&](const auto& ack, IEventBase* msg) {
            r.Send(new IEventHandle(watch, ack->Sender, msg, 0, ack->Cookie), ack->Sender.NodeId() - r.GetFirstNodeId(), true);
        };
        auto duplicate = MakeHolder<TBoard::TEvReplicaBoardResetAck>();
        duplicate->Record.CopyFrom(acks.front()->Get()->Record);
        sendReply(acks.front(), duplicate.Release());
        acks[1]->Get()->Record.ClearApplied();
        acks[2]->Get()->Record.ClearReplica();
        sendReply(acks[2], new TBoard::TEvReplicaBoardInfo(r.Path, true, 0, 0));
        acks.Stop().Unblock();
        r.Expect(watch, false);
        r.WaitFor("three cancellations", [&] { return releases.size() == 3; });

        TBlockEvents<TBoard::TEvReplicaBoardResetAck> missing(r, [](const auto& ev) { return ev->Cookie != 1; });
        r.Expect(r.Start(false), false);
    }

    Y_UNIT_TEST(ProxyUpdatesAndBootstrapVoters) {
        TQuorumRuntime r;
        const auto watch = r.Start(true);
        r.Expect(watch, true);
        // Keep only node 0 readable and node 1 write-only. Node 0 appears twice.
        r.Config.MutableRingGroups(1)->SetWriteOnly(true);
        r.Config.MutableRingGroups(2)->SetPileState(NKikimrConfig::TStateStorageConfig::DISCONNECTED);
        auto info = BuildStateStorageBoardInfo(r.Config);
        r.Send(MakeStateStorageProxyID(), r.Edge, new TBoard::TEvUpdateGroupConfig(info, info, info));
        r.Expect(watch, false);
        for (const auto& service : info->SelectAllReplicas()) {
            r.Send(service, r.Edge, new TBoard::TEvUpdateGroupConfig(nullptr, info, nullptr), service.NodeId() - r.GetFirstNodeId());
        }
        r.SimulateSleep(TDuration::MilliSeconds(1));
        r.Expect(r.Start(true), false);
        r.Expect(r.Start(false), true);

        // A live pair cannot form a majority of five startup voters.
        auto& domains = r.GetAppData().DomainsConfig;
        auto* extra = domains.MutableExplicitStateStorageBoardConfig()->AddRingGroups();
        extra->SetNToSelect(2);
        extra->AddNode(r.GetNodeId(2) + 1);
        extra->AddNode(r.GetNodeId(2) + 2);
        r.Expect(r.Start(false), false);
        domains.Clear();
        r.Expect(r.Start(false), false);
    }
}

} // namespace
} // namespace NKikimr
