#include "bridge_common.h"

#include <ydb/core/tablet/tablet_setup.h>
#include <ydb/core/tablet_flat/test/libs/exec/leases.h>

using namespace NBridgeTest;

namespace {

    using TState = NKikimrBridge::TClusterState;

    constexpr TDuration FailoverWait = TDuration::Seconds(20);

    void SetFailoverWait(TEnvironmentSetup& env, ui32 nodeId, TDuration wait, i64 maxBytes = 256 << 20) {
        auto& controls = env.Runtime->GetNode(nodeId)->AppData->Icb->DSProxyControls;
        UNIT_ASSERT_C(controls.BridgeFailoverWaitMs.AtomicLoad(), "no bridge proxy has started on the node yet");
        TControlBoard::SetValue(wait.MilliSeconds(), controls.BridgeFailoverWaitMs);
        TControlBoard::SetValue(maxBytes, controls.BridgeFailoverWaitMaxBytes);
    }

    i64 GetWaitCounter(TEnvironmentSetup& env, ui32 nodeId, const TString& name, bool derivative = true) {
        return GetServiceCounters(env.Runtime->GetNode(nodeId)->AppData->Counters, "dsproxynode")
            ->GetSubgroup("subsystem", "bridge_failover_wait")->GetCounter(name, derivative)->Val();
    }

    // the requests that need every pile in data quorum
#define FULL_QUORUM_REQUESTS(XX) \
    XX(TEvPut) \
    XX(TEvPatch) \
    XX(TEvBlock) \
    XX(TEvGetBlock) \
    XX(TEvCollectGarbage) \
    XX(TEvStatus) \
    // END

    bool IsFullQuorumRequest(IEventHandle& ev) {
        switch (ev.GetTypeRewrite()) {
#define REQUEST_TYPE(TYPE) case TEvBlobStorage::TYPE::EventType:
            FULL_QUORUM_REQUESTS(REQUEST_TYPE)
#undef REQUEST_TYPE
                return true;
            default:
                return false;
        }
    }

    std::unique_ptr<IEventBase> MakeErrorResponse(IEventHandle& ev, NKikimrProto::EReplyStatus status, ui32 groupId) {
        switch (ev.GetTypeRewrite()) {
#define MAKE_ERROR(TYPE) \
            case TEvBlobStorage::TYPE::EventType: \
                return ev.Get<TEvBlobStorage::TYPE>()->MakeErrorResponse(status, "pile failure", TGroupId::FromValue(groupId));
            FULL_QUORUM_REQUESTS(MAKE_ERROR)
#undef MAKE_ERROR
            default:
                Y_ABORT();
        }
    }

    // Sends requests to a bridged group from the first node. The full quorum requests to the parts of the designated piles
    // are stopped, and the test decides when they are answered and with what.
    class TFailoverWaitTest {
        struct TReply {
            TInstant ReceivedAt;
            std::unique_ptr<IEventHandle> Event;
        };

    public:
        static constexpr ui64 TabletId = 100500;

        TEnvironmentSetup Env;
        const ui32 GroupId;
        const std::vector<ui32> Parts;
        const TActorId Edge;
        TActorId Proxy; // the bridge proxy of the first node
        std::map<ui32, std::vector<std::unique_ptr<IEventHandle>>> Stopped; // by the index of the pile
        std::map<ui64, TReply> Replies; // by cookie

    private:
        ui64 LastCookie = 0;
        ui32 LastStep = 0;
        TFilterChain Chain;

    public:
        explicit TFailoverWaitTest(ui32 numPiles = 2)
            : Env(MakeLocalPileFirstSettings(false, numPiles))
            , GroupId(CreatePoolAndGetGroup(Env))
            , Parts(GetPileGroups(Env, GroupId))
            , Edge(Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__))
            , Chain(Env)
        {
            UNIT_ASSERT_VALUES_EQUAL(Parts.size(), numPiles);
            SetFailoverWait(Env, 1, FailoverWait);
            Chain.Add([this](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetRecipientRewrite() == Edge) {
                    const ui64 cookie = ev->Cookie;
                    const bool inserted = Replies.try_emplace(cookie, Env.Runtime->GetClock(), std::move(ev)).second;
                    UNIT_ASSERT_C(inserted, "second reply to the request " << cookie);
                    return false;
                }
                if (nodeId == 1 && IsFullQuorumRequest(*ev)) {
                    for (auto& [pile, requests] : Stopped) {
                        if (ev->Recipient == MakeBlobStorageProxyID(Parts[pile])) {
                            Proxy = ev->Sender;
                            requests.push_back(std::move(ev));
                            return false;
                        }
                    }
                }
                return true;
            });
            CheckReply(SendPut(), NKikimrProto::OK); // start the bridge proxy
        }

        void Stop(ui32 pile) {
            Stopped.try_emplace(pile);
        }

        void WaitForStopped(ui32 pile, size_t num) {
            WaitUntil(Env, [&] { return Stopped.at(pile).size() == num; }, "requests to the pile",
                TDuration::MilliSeconds(10), 100);
        }

        // the pile answers the requests stopped by now, the later ones are still stopped
        void Fail(ui32 pile, NKikimrProto::EReplyStatus status = NKikimrProto::ERROR) {
            for (auto& ev : std::exchange(Stopped.at(pile), {})) {
                Env.Runtime->Send(IEventHandle::New(ev->Sender, ev->Recipient,
                    MakeErrorResponse(*ev, status, Parts[pile]).release(), 0, ev->Cookie), 1);
            }
            Env.Sim(TDuration::MilliSeconds(1));
        }

        void Resume(ui32 pile) {
            auto node = Stopped.extract(pile);
            for (auto& ev : node.mapped()) {
                ResendEvent(Env, 1, std::move(ev));
            }
        }

        ui64 Send(IEventBase *request) {
            const ui64 cookie = ++LastCookie;
            Env.Runtime->WrapInActorContext(Edge, [&] { SendToBSProxy(Edge, GroupId, request, cookie); });
            return cookie;
        }

        TLogoBlobID MakeBlobId() {
            return TLogoBlobID(TabletId, 1, ++LastStep, 0, Data.size(), 0);
        }

        ui64 SendPut(const TLogoBlobID& id, TInstant deadline = TInstant::Max()) {
            return Send(NActors::NewEvent<TEvBlobStorage::TEvPut>(id, Data, deadline));
        }

        ui64 SendPut(TInstant deadline = TInstant::Max()) {
            return SendPut(MakeBlobId(), deadline);
        }

        template<typename TResult>
        const TResult& GetReply(ui64 cookie) {
            WaitUntil(Env, [&] { return Replies.contains(cookie); }, "reply", TDuration::MilliSeconds(10), 1000);
            return *Replies.at(cookie).Event->Get<TResult>();
        }

        void CheckReply(ui64 cookie, NKikimrProto::EReplyStatus status, const TString& errorReason = {}) {
            WaitUntil(Env, [&] { return Replies.contains(cookie); }, "reply", TDuration::MilliSeconds(10), 1000);
            const auto& ev = *Replies.at(cookie).Event;
            const auto& result = dynamic_cast<const TEvBlobStorage::TEvResultCommon&>(*const_cast<IEventHandle&>(ev).GetBase());
            UNIT_ASSERT_VALUES_EQUAL_C(result.Status, status, result.ErrorReason);
            UNIT_ASSERT_STRING_CONTAINS(result.ErrorReason, errorReason);
        }

        void CheckReplyTime(ui64 cookie, TInstant expected) {
            const TInstant at = Replies.at(cookie).ReceivedAt;
            UNIT_ASSERT_C(expected <= at && at <= expected + TDuration::MilliSeconds(100), at << " expected# " << expected);
        }

        void CheckBlob(const TLogoBlobID& id) {
            const ui64 cookie = Send(NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
                NKikimrBlobStorage::FastRead));
            CheckGetResult(GetReply<TEvBlobStorage::TEvGetResult>(cookie), Data);
        }

        void ExcludePiles(const std::vector<ui32>& piles) {
            const auto res = InvokeDistconf(Env, [&, state = QueryStorageConfig(Env).GetClusterState()](auto& record) mutable {
                for (const ui32 pile : piles) {
                    state.SetPerPileState(pile, TState::DISCONNECTED);
                }
                state.SetGeneration(state.GetGeneration() + 1);
                *record.MutableSwitchBridgeClusterState()->MutableNewClusterState() = state;
            });
            UNIT_ASSERT_EQUAL_C(res.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
                res.GetErrorReason());
        }

        i64 GetCounter(const TString& name, bool derivative = true) {
            return GetWaitCounter(Env, 1, name, derivative);
        }

        void CheckHeld(i64 numRequests) {
            UNIT_ASSERT_VALUES_EQUAL(GetCounter("RequestsHeld", false), numRequests);
            const i64 bytes = GetCounter("BytesHeld", false);
            UNIT_ASSERT_C(numRequests ? numRequests * 1024 <= bytes : !bytes, bytes);
        }

        const TString Data = "bridge failover wait data";
    };

    // Every full quorum request gets an error of the pile, waits, and is executed by the remaining pile alone once the
    // failing one is out.
    void TestPileExcluded(bool localPileFirst) {
        TFailoverWaitTest test;
        constexpr ui64 blockedTablet = 100501;
        constexpr ui64 tabletToBlock = 100502;
        const TLogoBlobID original = test.MakeBlobId();
        const TLogoBlobID written = test.MakeBlobId();
        const TLogoBlobID patched = test.MakeBlobId();
        test.CheckReply(test.SendPut(original), NKikimrProto::OK);
        test.CheckReply(test.Send(NActors::NewEvent<TEvBlobStorage::TEvBlock>(blockedTablet, 5, TInstant::Max())),
            NKikimrProto::OK);

        test.Stop(1);
        if (!localPileFirst) {
            test.Stop(0);
        }
        using TDiff = TEvBlobStorage::TEvPatch::TDiff;
        TArrayHolder<TDiff> diffs(new TDiff[1]);
        diffs[0].Set(TString("X"), 0);
        const ui64 getBlock = test.Send(NActors::NewEvent<TEvBlobStorage::TEvGetBlock>(blockedTablet, TInstant::Max()));
        const std::vector<ui64> requests{
            getBlock,
            test.SendPut(written),
            test.Send(NActors::NewEvent<TEvBlobStorage::TEvPatch>(test.GroupId, original, patched, 0, std::move(diffs), 1,
                TInstant::Max())),
            test.Send(NActors::NewEvent<TEvBlobStorage::TEvBlock>(tabletToBlock, 3, TInstant::Max())),
            test.Send(NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(TFailoverWaitTest::TabletId, 1, 1, 0, false, 0, 0,
                new TVector<TLogoBlobID>{original}, nullptr, TInstant::Max(), false)),
            test.Send(NActors::NewEvent<TEvBlobStorage::TEvStatus>(TInstant::Max())),
        };
        test.WaitForStopped(1, requests.size());
        if (localPileFirst) {
            test.Env.Sim(TDuration::Seconds(1)); // the first pile answers
            test.Fail(1);
        } else {
            test.WaitForStopped(0, requests.size());
            test.Fail(1);
            test.Resume(0);
        }
        test.Env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(!test.Replies.contains(requests.front()));
        test.CheckHeld(requests.size());

        test.ExcludePiles({1});
        for (const ui64 cookie : requests) {
            test.CheckReply(cookie, NKikimrProto::OK);
        }
        UNIT_ASSERT_VALUES_EQUAL(test.GetReply<TEvBlobStorage::TEvGetBlockResult>(getBlock).BlockedGeneration, 5);
        UNIT_ASSERT_VALUES_EQUAL(test.GetCounter("RequestsRestarted"), requests.size());
        test.CheckHeld(0);
        test.CheckBlob(written);
        const auto patchedData = test.GetReply<TEvBlobStorage::TEvGetResult>(test.Send(
            NActors::NewEvent<TEvBlobStorage::TEvGet>(patched, 0, 0, TInstant::Max(), NKikimrBlobStorage::FastRead)))
            .Responses[0].Buffer.ConvertToString();
        UNIT_ASSERT_VALUES_EQUAL(patchedData, "X" + test.Data.substr(1));
        UNIT_ASSERT_VALUES_EQUAL(test.GetReply<TEvBlobStorage::TEvGetBlockResult>(test.Send(
            NActors::NewEvent<TEvBlobStorage::TEvGetBlock>(tabletToBlock, TInstant::Max()))).BlockedGeneration, 3);

        test.Env.Sim(FailoverWait); // there are no second replies
        UNIT_ASSERT_VALUES_EQUAL(test.GetCounter("ErrorsExpired"), 0);
    }

    // The third pile fails the request restarted without the second one. The time it has already waited counts.
    void TestSecondPileFailsLater(bool secondPileLeaves) {
        TFailoverWaitTest test(3);
        test.Stop(1);
        test.Stop(2);
        const TLogoBlobID id = test.MakeBlobId();
        const ui64 put = test.SendPut(id);
        test.WaitForStopped(1, 1);
        test.WaitForStopped(2, 1);
        const TInstant failedAt = test.Env.Runtime->GetClock();
        test.Fail(1);
        test.Env.Sim(TDuration::Seconds(10));
        test.ExcludePiles({1});
        test.WaitForStopped(2, 2); // the restarted request too
        test.Fail(2);
        UNIT_ASSERT(!test.Replies.contains(put));
        test.CheckHeld(1);

        if (secondPileLeaves) {
            test.ExcludePiles({2});
            test.CheckReply(put, NKikimrProto::OK);
            test.CheckBlob(id);
        } else {
            test.CheckReply(put, NKikimrProto::ERROR, "pile failure");
            test.CheckReplyTime(put, failedAt + FailoverWait);
        }
        test.CheckHeld(0);
    }

    // a tablet leader with a client on its node
    class TLeader {
        using TEvents = NTabletFlatExecutor::NTest::TEvLeasesTablet;

        TEnvironmentSetup& Env;
        const TActorId Client;
        TActorId Pipe;

        void Send(IEventBase *event) {
            Env.Runtime->WrapInActorContext(Client, [&] { NTabletPipe::SendData(Client, Pipe, event); });
        }

    public:
        bool Ready = false;
        std::optional<TInstant> StoppedAt;
        TString StopReason;
        ui32 NumWritten = 0;
        std::optional<ui64> ReadValue;

        TLeader(TEnvironmentSetup& env, TFilterChain& chain, ui32 nodeId)
            : Env(env)
            , Client(env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__))
        {
            chain.Add([this](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetRecipientRewrite() != Client) {
                    return true;
                }
                switch (ev->GetTypeRewrite()) {
                    case TEvTablet::EvReady:
                        Ready = true;
                        break;
                    case TEvTablet::EvTabletDead:
                        StoppedAt = Env.Runtime->GetClock();
                        StopReason = TEvTablet::TEvTabletDead::Str(ev->Get<TEvTablet::TEvTabletDead>()->Reason);
                        break;
                    case TEvents::EvWriteAck:
                        ++NumWritten;
                        break;
                    case TEvents::EvReadResult:
                        ReadValue = ev->Get<TEvents::TEvReadResult>()->Value;
                        break;
                }
                return false;
            });

            const ui64 tabletId = MakeTabletID(false, 0x8ffffe);
            auto info = TIntrusivePtr<TTabletStorageInfo>(TTestActorSystem::CreateTestTabletInfo(tabletId,
                TTabletTypes::Dummy, env.Settings.Erasure.GetErasure(), 0, 3));
            auto setup = MakeIntrusive<TTabletSetupInfo>([](const TActorId& tablet, TTabletStorageInfo *info) {
                return new NTabletFlatExecutor::NTest::TLeasesTablet(tablet, info, true);
            }, TMailboxType::Simple, 0u, TMailboxType::Simple, 0u);
            env.Runtime->Register(CreateTablet(Client, info.Get(), setup.Get(), 0), nodeId);
            Wait([&] { return Ready; }, "leader boots", TDuration::Seconds(30));
            auto options = TTestActorSystem::GetPipeConfigWithRetries();
            options.ForceLocal = true;
            Pipe = env.Runtime->Register(NTabletPipe::CreateClient(Client, tabletId, options), nodeId);
        }

        void Wait(const std::function<bool()>& condition, const TString& what, TDuration timeout = TDuration::Seconds(10)) {
            constexpr TDuration step = TDuration::MilliSeconds(100);
            WaitUntil(Env, condition, what, step, timeout / step);
        }

        void SendWrite(ui64 value) {
            Send(NActors::NewEvent<TEvents::TEvWrite>(1, value));
        }

        void SendRead() {
            ReadValue.reset();
            Send(NActors::NewEvent<TEvents::TEvRead>(1));
        }
    };

} // anonymous

Y_UNIT_TEST_SUITE(BridgeFailoverWait) {

    Y_UNIT_TEST(PileExcludedAfterLocalPileAnswers) { TestPileExcluded(true); }
    Y_UNIT_TEST(PileExcludedBeforeLocalPileAnswers) { TestPileExcluded(false); }

    // The error is returned when the wait is over, or at the deadline of the caller if it is earlier.
    Y_UNIT_TEST(ErrorIsReturnedWhenPileStays) {
        TFailoverWaitTest test;
        auto& runtime = *test.Env.Runtime;
        test.Stop(1);
        const TInstant deadline = runtime.GetClock() + TDuration::Seconds(5);
        const ui64 put = test.SendPut();
        const ui64 putWithDeadline = test.SendPut(deadline);
        test.WaitForStopped(1, 2);
        const TInstant failedAt = runtime.GetClock();
        test.Fail(1);
        test.CheckHeld(2);

        // the update that leaves the pile in data quorum changes nothing
        const TActorId edge = runtime.AllocateEdgeActor(1, __FILE__, __LINE__);
        runtime.Send(IEventHandle::New(MakeBlobStorageNodeWardenID(1), edge,
            NActors::NewEvent<TEvNodeWardenQueryStorageConfig>(false)), 1);
        const auto config = test.Env.WaitForEdgeActorEvent<TEvNodeWardenStorageConfig>(edge);
        runtime.Send(IEventHandle::New(test.Proxy, edge, NActors::NewEvent<TEvNodeWardenStorageConfig>(config->Get()->Config,
            true, config->Get()->BridgeInfo)), 1);

        test.CheckReply(putWithDeadline, NKikimrProto::ERROR, "pile failure");
        test.CheckReplyTime(putWithDeadline, deadline);
        test.CheckHeld(1);
        test.Env.Sim(FailoverWait - TDuration::Seconds(6));
        UNIT_ASSERT(!test.Replies.contains(put));
        test.CheckReply(put, NKikimrProto::ERROR, "pile failure");
        test.CheckReplyTime(put, failedAt + FailoverWait);
        test.CheckHeld(0);
        UNIT_ASSERT_VALUES_EQUAL(test.GetCounter("ErrorsExpired"), 2);
    }

    Y_UNIT_TEST(HeldRequestIsAnsweredWhenProxyStops) {
        TFailoverWaitTest test;
        test.Stop(1);
        const ui64 put = test.SendPut();
        test.WaitForStopped(1, 1);
        test.Fail(1);
        test.CheckHeld(1);
        test.Env.Runtime->Send(IEventHandle::New(TEvents::TSystem::Poison, 0, test.Proxy, {}, nullptr, 0), 1);
        test.CheckReply(put, NKikimrProto::ERROR, "stopped");
        test.CheckHeld(0);
        test.Env.Sim(FailoverWait); // there is no second reply
    }

    // The new leader blocks the generation of the old one in the remaining pile while the requests of the old one wait.
    Y_UNIT_TEST(RestartedRequestsSeeNewBlock) {
        TFailoverWaitTest test;
        test.Stop(1);
        const ui64 put = test.SendPut();
        const ui64 getBlock = test.Send(NActors::NewEvent<TEvBlobStorage::TEvGetBlock>(TFailoverWaitTest::TabletId,
            TInstant::Max()));
        test.WaitForStopped(1, 2);
        test.Env.Sim(TDuration::Seconds(1)); // the first pile answers
        test.Fail(1);
        const auto block = QueryPileGroup<TEvBlobStorage::TEvBlockResult>(test.Env, test.Parts[0], 1,
            NActors::NewEvent<TEvBlobStorage::TEvBlock>(TFailoverWaitTest::TabletId, 1, TInstant::Max()));
        UNIT_ASSERT_VALUES_EQUAL_C(block->Status, NKikimrProto::OK, block->ToString());
        test.CheckHeld(2);

        test.ExcludePiles({1});
        test.CheckReply(put, NKikimrProto::BLOCKED);
        test.CheckReply(getBlock, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(test.GetReply<TEvBlobStorage::TEvGetBlockResult>(getBlock).BlockedGeneration, 1);
        test.CheckHeld(0);
    }

    Y_UNIT_TEST(OtherErrorsAreReturnedAtOnce) {
        TFailoverWaitTest test;
        auto check = [&](ui32 pile, NKikimrProto::EReplyStatus status) {
            test.Stop(pile);
            const ui64 put = test.SendPut();
            test.WaitForStopped(pile, 1);
            test.Fail(pile, status);
            UNIT_ASSERT(test.Replies.contains(put));
            test.CheckReply(put, status, "pile failure");
            test.Resume(pile);
        };
        check(0, NKikimrProto::ERROR); // the pile of the node itself
        check(1, NKikimrProto::BLOCKED);
        check(1, NKikimrProto::DEADLINE);

        // the write that isn't needed anymore
        test.Stop(1);
        auto owner = std::make_shared<TMessageRelevanceTracker>();
        const ui64 put = test.Send(NActors::NewEvent<TEvBlobStorage::TEvPut>(TEvBlobStorage::TEvPut::TParameters{
            .BlobId = test.MakeBlobId(),
            .Buffer = TRope(test.Data),
            .Deadline = TInstant::Max(),
            .ExternalRelevanceWatcher = owner,
        }));
        test.WaitForStopped(1, 1);
        owner.reset();
        test.Fail(1);
        UNIT_ASSERT(test.Replies.contains(put));

        // the write restoring the blob the second pile lacks on behalf of a read
        const TLogoBlobID id = test.MakeBlobId();
        PutToPileGroup(test.Env, test.Parts[0], 1, id, test.Data);
        const ui64 get = test.Send(NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
            NKikimrBlobStorage::FastRead, true));
        test.WaitForStopped(1, 1);
        test.Fail(1);
        UNIT_ASSERT(test.Replies.contains(get));
        UNIT_ASSERT_VALUES_EQUAL(test.GetReply<TEvBlobStorage::TEvGetResult>(get).Responses[0].Status, NKikimrProto::ERROR);
        test.Resume(1);

        UNIT_ASSERT_VALUES_EQUAL(test.GetCounter("ErrorsOverBudget"), 0);
        SetFailoverWait(test.Env, 1, FailoverWait, 1024); // less than a write takes
        check(1, NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(test.GetCounter("ErrorsOverBudget"), 1);

        SetFailoverWait(test.Env, 1, TDuration::Zero());
        check(1, NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(test.GetCounter("ErrorsHeld"), 0);
        test.CheckHeld(0);
    }

    Y_UNIT_TEST(TwoPilesExcludedTogether) {
        TFailoverWaitTest test(3);
        test.Stop(1);
        test.Stop(2);
        const TLogoBlobID id = test.MakeBlobId();
        const ui64 put = test.SendPut(id);
        test.WaitForStopped(1, 1);
        test.WaitForStopped(2, 1);
        test.Fail(1);
        test.Env.Sim(TDuration::Seconds(1));
        test.Fail(2);
        UNIT_ASSERT_VALUES_EQUAL(test.GetCounter("ErrorsHeld"), 2);
        test.CheckHeld(1);
        test.ExcludePiles({1, 2});
        test.CheckReply(put, NKikimrProto::OK);
        test.CheckBlob(id);
        test.CheckHeld(0);
    }

    Y_UNIT_TEST(TwoPilesExcludedInTurn) { TestSecondPileFailsLater(true); }
    Y_UNIT_TEST(SecondPileDoesNotRenewWait) { TestSecondPileFailsLater(false); }

    // The nodes of the second pile are gone. The leader in the first one can neither write its log nor confirm its lease
    // until the pile is out, but it keeps running, and so do the system tablets.
    Y_UNIT_TEST(LeaderSurvivesLossOfPile) {
        TEnvironmentSetup env(MakeLocalPileFirstSettings(false));
        TFilterChain chain(env);
        TLeader leader(env, chain, 1);
        leader.SendWrite(11);
        leader.Wait([&] { return leader.NumWritten == 1; }, "first write");
        SetFailoverWait(env, 1, FailoverWait);
        env.Sim(TDuration::Seconds(1)); // the lease runs out

        ui32 systemTabletDeaths = 0;
        ui32 failedPuts = 0;
        ui32 failedLeaseChecks = 0;
        chain.Add([&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvTablet::EvTabletDead) {
                ++systemTabletDeaths; // the test bootstrapper restarts tablets without a delay, and the time would stop
                return false;
            }
            if (nodeId == 1 && ev->GetTypeRewrite() == TEvBlobStorage::EvPutResult) {
                failedPuts += ev->Get<TEvBlobStorage::TEvPutResult>()->Status == NKikimrProto::ERROR;
            } else if (nodeId == 1 && ev->GetTypeRewrite() == TEvBlobStorage::EvGetBlockResult) {
                failedLeaseChecks += ev->Get<TEvBlobStorage::TEvGetBlockResult>()->Status == NKikimrProto::ERROR;
            }
            return true;
        });
        for (ui32 nodeId = 9; nodeId <= 16; ++nodeId) {
            env.StopNode(nodeId);
        }
        leader.SendRead();
        env.Sim(TDuration::Seconds(1));
        leader.SendWrite(12);
        leader.Wait([&] { return failedPuts && failedLeaseChecks; }, "errors of the lost pile", TDuration::Seconds(15));
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(leader.NumWritten, 1);
        UNIT_ASSERT(!leader.ReadValue);

        SwitchBridgePileState(env, 1, TState::DISCONNECTED);
        leader.Wait([&] { return leader.NumWritten == 2 && leader.ReadValue; }, "requests of the leader complete");
        leader.SendRead();
        leader.Wait([&] { return leader.ReadValue == 12; }, "read of the last write");
        UNIT_ASSERT_C(!leader.StoppedAt, leader.StopReason);
        UNIT_ASSERT_VALUES_EQUAL(systemTabletDeaths, 0);
        UNIT_ASSERT_VALUES_EQUAL(GetWaitCounter(env, 1, "ErrorsExpired"), 0);
        UNIT_ASSERT_VALUES_EQUAL(GetWaitCounter(env, 1, "RequestsHeld", false), 0);
    }

    // The leader cut off with its pile doesn't learn that the pile is out. Its write isn't acknowledged, and it stops when
    // the wait is over.
    Y_UNIT_TEST(IsolatedLeaderStops) {
        TEnvironmentSetup env(MakeLocalPileFirstSettings(false));
        auto& runtime = *env.Runtime;
        TFilterChain chain(env);
        TLeader isolated(env, chain, 9);
        isolated.SendWrite(11);
        isolated.Wait([&] { return isolated.NumWritten == 1; }, "first write");
        SetFailoverWait(env, 1, FailoverWait);
        SetFailoverWait(env, 9, FailoverWait);
        std::optional<TInstant> failedAt;
        chain.Add([&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (nodeId != 9) {
                return true;
            }
            if (!failedAt && ev->GetTypeRewrite() == TEvBlobStorage::EvPutResult &&
                    ev->Get<TEvBlobStorage::TEvPutResult>()->Status == NKikimrProto::ERROR) {
                failedAt = runtime.GetClock();
            }
            // every replica of the state storage is on the first node here, and the leader would be stopped for losing
            // them all, while a pile of a real cluster has its own ones
            return ev->GetTypeRewrite() != TEvTablet::EvDemoted;
        });

        for (ui32 nodeId = 9; nodeId <= 16; ++nodeId) {
            const auto local = runtime.AllocateEdgeActor(nodeId, __FILE__, __LINE__);
            runtime.WrapInActorContext(local, [&] {
                for (ui32 peer = 1; peer <= 8; ++peer) {
                    TActivationContext::Send(IEventHandle::New(TEvInterconnect::EvDisconnect, 0,
                        TActivationContext::InterconnectProxy(peer), {}, nullptr, 0));
                }
            });
        }
        isolated.SendWrite(12);
        env.Sim(TDuration::Seconds(3));
        SwitchBridgePileState(env, 1, TState::DISCONNECTED);
        TLeader leader(env, chain, 1);
        leader.SendRead();
        leader.Wait([&] { return leader.ReadValue == 11; }, "read of the acknowledged write");

        isolated.Wait([&] { return isolated.StoppedAt.has_value(); }, "isolated leader stops", TDuration::Seconds(40));
        UNIT_ASSERT(failedAt);
        const TDuration waited = *isolated.StoppedAt - *failedAt;
        UNIT_ASSERT_C(FailoverWait <= waited && waited <= FailoverWait + TDuration::Seconds(1), waited << " " <<
            isolated.StopReason);
        UNIT_ASSERT_VALUES_EQUAL(isolated.NumWritten, 1);
        UNIT_ASSERT_LT(0, GetWaitCounter(env, 9, "ErrorsExpired"));
    }

}
