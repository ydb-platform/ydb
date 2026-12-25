#include <ydb/services/scheme_secret/service.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSecret {
namespace {

using TDescription = NKqp::TEvDescribeSecretsResponse::TDescription;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;

struct TRetryTest {
    TTestBasicRuntime Runtime;
    TActorId Service;
    TActorId Cache;
    TActorId Proxy;
    // The paths returned by the fake SchemeCache do not exist in the runtime's SchemeBoard.
    TBlockEvents<TSchemeBoardEvents::TEvNotifyDelete> UnpublishedPathDeletes{
        Runtime, [this](const auto& ev) { return ev->GetRecipientRewrite() == Service; }};
    struct TRead {
        ui64 Cookie;
        TString Path;
    };
    TVector<TRead> Reads;

    TRetryTest() {
        SetupTabletServices(Runtime, nullptr, /* mockDisk */ true);
        Service = Runtime.Register(new TDescribeSchemaSecretsService);
        Runtime.EnableScheduleForActor(Service);
        Cache = Runtime.AllocateEdgeActor();
        Proxy = Runtime.AllocateEdgeActor();
        Runtime.RegisterService(MakeSchemeCacheID(), Cache);
        Runtime.RegisterService(MakeTxProxyID(), Proxy);
    }

    auto Start(const TVector<TString>& paths, TPathId pathId = {1, 2}, ui64 version = 0,
        ERetryPolicy policy = ERetryPolicy::ShortRetries, const TString& database = "/Root")
    {
        auto promise = NThreading::NewPromise<TDescription>();
        Runtime.Send(Service, Cache, new TDescribeSchemaSecretsService::TEvResolveSecret(
            nullptr, database, paths, promise, {.RetryPolicy = policy}), 0, /* viaActorSystem */ true);
        auto ev = Runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(Cache, TDuration::Seconds(1));
        UNIT_ASSERT(ev);
        auto request = ev->Get()->Request;
        for (auto& entry : request->ResultSet) {
            entry.Status = TNavigate::EStatus::Ok;
            entry.TableId.PathId = pathId;
            auto info = MakeIntrusive<TNavigate::TSecretInfo>();
            info->Description.SetVersion(version);
            entry.SecretInfo = info;
        }
        Runtime.Send(new IEventHandle(Service, Cache, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(request), 0, ev->Cookie));
        Advance(1);
        return promise.GetFuture();
    }

    void Reply(size_t index, NKikimrScheme::EStatus status, const TString& value = {},
        TPathId pathId = {1, 2}, ui64 version = 0)
    {
        const auto& read = Reads.at(index);
        auto reply = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>(read.Path, pathId);
        reply->Record.SetStatus(status);
        if (status == NKikimrScheme::StatusSuccess) {
            auto* secret = reply->Record.MutablePathDescription()->MutableSecretDescription();
            secret->SetValue(value);
            secret->SetVersion(version);
        }
        Runtime.Send(new IEventHandle(Service, Proxy, reply.Release(), 0, read.Cookie));
    }

    void Advance(ui32 milliseconds) {
        Runtime.SimulateSleep(TDuration::MilliSeconds(milliseconds));
        for (auto& ev : Runtime.CaptureMailboxEvents(Proxy.Hint(), Proxy.NodeId())) {
            UNIT_ASSERT_VALUES_EQUAL(ev->GetTypeRewrite(), TEvTxUserProxy::TEvNavigate::EventType);
            Reads.push_back({ev->Cookie, ev->Get<TEvTxUserProxy::TEvNavigate>()->Record.GetDescribePath().GetPath()});
        }
    }
};

Y_UNIT_TEST_SUITE(SchemeShardSharedRetries) {
    Y_UNIT_TEST(JoinDuringFirstReadBackoffAndRetry) {
        TRetryTest t;
        auto batch = t.Start({"/Root/s", "/Root/s"});
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 1);
        auto early = t.Start({"/Root/s"});
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 2);

        t.Reply(1, NKikimrScheme::StatusNotAvailable);
        t.Advance(1);
        auto duringBackoff = t.Start({"/Root/s"});
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 3);
        t.Advance(150);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 3);
        t.Reply(2, NKikimrScheme::StatusNotAvailable);
        t.Advance(250);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 4);
        auto duringRetry = t.Start({"/Root/s"});
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 5);
        t.Reply(0, NKikimrScheme::StatusSuccess, "shared");
        t.Advance(1000);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 5);
        UNIT_ASSERT(batch.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(batch.GetValue().SecretValues, (std::vector<TString>{"shared", "shared"}));
        for (const auto& result : {early, duringBackoff, duringRetry}) {
            UNIT_ASSERT(result.HasValue());
            UNIT_ASSERT_VALUES_EQUAL(result.GetValue().SecretValues, (std::vector<TString>{"shared"}));
        }
    }

    Y_UNIT_TEST(SharedFirstReadSurvivesFailedBatch) {
        TRetryTest t;
        auto batch = t.Start({"/Root/a", "/Root/b"});
        auto single = t.Start({"/Root/a"});
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 3);
        const size_t a = t.Reads.front().Path == "/Root/a" ? 0 : 1;
        t.Reply(1 - a, NKikimrScheme::StatusPathDoesNotExist);
        t.Advance(1);
        UNIT_ASSERT(batch.HasValue() && !single.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(batch.GetValue().Status, Ydb::StatusIds::BAD_REQUEST);
        t.Reply(a, NKikimrScheme::StatusSuccess, "a");
        t.Advance(1);
        UNIT_ASSERT(single.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(single.GetValue().SecretValues, (std::vector<TString>{"a"}));
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 3);
    }

    Y_UNIT_TEST(FirstReadsInDifferentDatabases) {
        TRetryTest t;
        auto first = t.Start({"/Root/s"});
        auto other = t.Start({"/Root/s"}, {1, 2}, 0, ERetryPolicy::ShortRetries, "/Root/tenant");
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 2);
        t.Reply(0, NKikimrScheme::StatusSuccess, "s");
        t.Advance(1);
        UNIT_ASSERT(first.HasValue() && !other.HasValue());
        t.Reply(1, NKikimrScheme::StatusPathDoesNotExist);
        t.Advance(1);
        UNIT_ASSERT(other.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(other.GetValue().Status, Ydb::StatusIds::BAD_REQUEST);
    }

    Y_UNIT_TEST(FailedBatchDropsOrphanedNoRetriesRead) {
        TRetryTest t;
        auto batch = t.Start({"/Root/a", "/Root/b"}, {1, 2}, 0, ERetryPolicy::NoRetries);
        const size_t a = t.Reads.front().Path == "/Root/a" ? 0 : 1;
        t.Reply(1 - a, NKikimrScheme::StatusPathDoesNotExist);
        t.Advance(1);
        UNIT_ASSERT(batch.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(batch.GetValue().Status, Ydb::StatusIds::BAD_REQUEST);

        auto next = t.Start({"/Root/a"}, {1, 2}, 0, ERetryPolicy::NoRetries);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 3);
        t.Reply(a, NKikimrScheme::StatusSuccess, "orphaned");
        t.Advance(1);
        UNIT_ASSERT(!next.HasValue());
        t.Reply(2, NKikimrScheme::StatusSuccess, "fresh");
        t.Advance(1);
        UNIT_ASSERT(next.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(next.GetValue().SecretValues.front(), "fresh");
    }

    Y_UNIT_TEST(LostRetryAndLateReplies) {
        TRetryTest t;
        auto first = t.Start({"/Root/a"});
        auto second = t.Start({"/Root/b"}, {3, 2});
        t.Reply(0, NKikimrScheme::StatusNotAvailable);
        t.Reply(1, NKikimrScheme::StatusNotAvailable);
        t.Advance(150);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 4);
        const size_t a = t.Reads[2].Path == "/Root/a" ? 2 : 3;
        const size_t b = a == 2 ? 3 : 2;
        t.Reply(b, NKikimrScheme::StatusSuccess, "b", {3, 2});
        t.Advance(1);
        UNIT_ASSERT(second.HasValue() && !first.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(second.GetValue().SecretValues.front(), "b");

        t.Advance(5300);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 4);
        auto joined = t.Start({"/Root/a"});
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 5);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.back().Path, "/Root/a");
        UNIT_ASSERT_UNEQUAL(t.Reads[a].Cookie, t.Reads.back().Cookie);
        t.Reply(a, NKikimrScheme::StatusPathDoesNotExist);
        t.Advance(1);
        t.Reply(a, NKikimrScheme::StatusSuccess, "stale");
        t.Advance(1);
        UNIT_ASSERT(!first.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 5);
        t.Reply(4, NKikimrScheme::StatusSuccess, "a");
        t.Advance(1);
        UNIT_ASSERT(first.HasValue() && joined.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(joined.GetValue().SecretValues.front(), "a");
        UNIT_ASSERT_VALUES_EQUAL(first.GetValue().SecretValues.front(), "a");
        auto cached = t.Start({"/Root/a"});
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 5);
        UNIT_ASSERT(cached.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(cached.GetValue().SecretValues.front(), "a");
    }

    Y_UNIT_TEST(CurrentReplyMustMatchRequestedRevision) {
        TRetryTest t;
        auto result = t.Start({"/Root/s"}, {1, 2}, 7);
        t.Reply(0, NKikimrScheme::StatusSuccess, "different revision", {1, 2}, 8);
        t.Advance(150);
        UNIT_ASSERT(!result.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 2);

        t.Reply(1, NKikimrScheme::StatusSuccess, "expected", {1, 2}, 7);
        t.Advance(1);
        UNIT_ASSERT(result.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(result.GetValue().SecretValues, (std::vector<TString>{"expected"}));
    }

    Y_UNIT_TEST(LateSuccessDuringLongBackoff) {
        TRetryTest t;
        auto first = t.Start({"/Root/s"}, {1, 2}, 7, ERetryPolicy::LongRetries);
        auto second = t.Start({"/Root/s"}, {1, 2}, 7, ERetryPolicy::LongRetries);
        t.Reply(1, NKikimrScheme::StatusNotAvailable);
        t.Advance(1);
        t.Reply(0, NKikimrScheme::StatusSuccess, "late", {1, 2}, 7);
        t.Advance(1);
        for (const auto& result : {first, second}) {
            UNIT_ASSERT(result.HasValue());
            UNIT_ASSERT_VALUES_EQUAL(result.GetValue().SecretValues, (std::vector<TString>{"late"}));
        }
        t.Advance(15000);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 2);
    }

    Y_UNIT_TEST(NoRetriesJoinSendsAgainAfterLostRead) {
        TRetryTest t;
        auto first = t.Start({"/Root/s"}, {1, 2}, 7, ERetryPolicy::NoRetries);
        t.Advance(12000);
        UNIT_ASSERT(!first.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 1);
        auto second = t.Start({"/Root/s"}, {1, 2}, 7, ERetryPolicy::NoRetries);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 2);
        t.Advance(6000);
        UNIT_ASSERT(!first.HasValue() && !second.HasValue());
        t.Reply(1, NKikimrScheme::StatusSuccess, "shared", {1, 2}, 7);
        t.Advance(1);
        for (const auto& result : {first, second}) {
            UNIT_ASSERT(result.HasValue());
            UNIT_ASSERT_VALUES_EQUAL(result.GetValue().SecretValues.front(), "shared");
        }
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 2);
    }

    Y_UNIT_TEST(LateSuccessWhileRetryInFlight) {
        TRetryTest t;
        auto first = t.Start({"/Root/s"}, {1, 2}, 7, ERetryPolicy::LongRetries);
        auto second = t.Start({"/Root/s"}, {1, 2}, 7, ERetryPolicy::LongRetries);
        auto third = t.Start({"/Root/s"}, {1, 2}, 7, ERetryPolicy::LongRetries);
        auto fourth = t.Start({"/Root/s"}, {1, 2}, 7, ERetryPolicy::LongRetries);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 4);
        t.Reply(3, NKikimrScheme::StatusNotAvailable);
        t.Advance(11000);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 5);

        t.Reply(0, NKikimrScheme::StatusSuccess, "recreated", {1, 3}, 7);
        t.Reply(1, NKikimrScheme::StatusSuccess, "rotated", {1, 2}, 8);
        t.Advance(1);
        UNIT_ASSERT(!first.HasValue() && !second.HasValue() && !third.HasValue());

        t.Reply(2, NKikimrScheme::StatusSuccess, "matching", {1, 2}, 7);
        t.Advance(1);
        for (const auto& result : {first, second, third, fourth}) {
            UNIT_ASSERT(result.HasValue());
            UNIT_ASSERT_VALUES_EQUAL(result.GetValue().SecretValues, (std::vector<TString>{"matching"}));
        }
        t.Reply(4, NKikimrScheme::StatusSuccess, "duplicate", {1, 2}, 7);
        t.Advance(6000);
        auto cached = t.Start({"/Root/s"}, {1, 2}, 7);
        UNIT_ASSERT(cached.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(cached.GetValue().SecretValues, (std::vector<TString>{"matching"}));
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 5);
    }

    Y_UNIT_TEST(LateRetrySuccessRespectsWaiterDeadlines) {
        TRetryTest t;
        auto oldest = t.Start({"/Root/s"});
        t.Reply(0, NKikimrScheme::StatusNotAvailable);
        t.Advance(5500);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 2);

        auto later = t.Start({"/Root/s"});
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 3);
        t.Advance(5000);
        UNIT_ASSERT(oldest.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(oldest.GetValue().Status, Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT(!later.HasValue());

        t.Reply(1, NKikimrScheme::StatusSuccess, "late");
        t.Advance(1);
        UNIT_ASSERT(later.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(later.GetValue().SecretValues, (std::vector<TString>{"late"}));
    }

    Y_UNIT_TEST(CacheFillRespectsWaiterDeadlines) {
        TRetryTest t;
        auto oldest = t.Start({"/Root/s"});
        t.Reply(0, NKikimrScheme::StatusNotAvailable);
        t.Advance(150);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 2); // Leave the shared retry in flight.
        TBlockEvents<TDescribeSchemaSecretsService::TEvSchemeShardWakeup> wakeups(t.Runtime,
            [&](const auto& ev) { return ev->GetRecipientRewrite() == t.Service; });
        t.Advance(1850);

        auto later = t.Start({"/Root/s"});
        auto longPolicy = t.Start({"/Root/s"}, {1, 2}, 0, ERetryPolicy::LongRetries);
        auto otherVersion = t.Start({"/Root/s"}, {1, 2}, 1);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 5);
        t.Reply(3, NKikimrScheme::StatusNotAvailable);
        t.Reply(4, NKikimrScheme::StatusNotAvailable);
        t.Advance(8500); // Only the oldest waiter's deadline has passed.
        UNIT_ASSERT(!oldest.HasValue() && !later.HasValue());

        auto publisher = t.Start({"/Root/s"}, {1, 2}, 0, ERetryPolicy::NoRetries);
        t.Reply(5, NKikimrScheme::StatusSuccess, "cached");
        t.Advance(1);
        UNIT_ASSERT(oldest.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(oldest.GetValue().Status, Ydb::StatusIds::UNAVAILABLE);
        for (const auto& result : {later, longPolicy, publisher}) {
            UNIT_ASSERT(result.HasValue());
            UNIT_ASSERT_VALUES_EQUAL(result.GetValue().SecretValues, (std::vector<TString>{"cached"}));
        }
        UNIT_ASSERT(!otherVersion.HasValue());

        t.Reply(1, NKikimrScheme::StatusSuccess, "stale");
        t.Advance(1);
        auto cached = t.Start({"/Root/s"});
        UNIT_ASSERT(cached.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(cached.GetValue().SecretValues, (std::vector<TString>{"cached"}));

        wakeups.Stop().Unblock();
        t.Advance(2000);
        UNIT_ASSERT(otherVersion.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(otherVersion.GetValue().Status, Ydb::StatusIds::UNAVAILABLE);
    }

    Y_UNIT_TEST(IndependentRevisionsPoliciesAndDeadlines) {
        TRetryTest t;
        auto oldest = t.Start({"/Root/s"});
        auto newerRevision = t.Start({"/Root/s"}, {1, 2}, 1);
        auto longPolicy = t.Start({"/Root/s"}, {1, 2}, 0, ERetryPolicy::LongRetries);
        t.Reply(0, NKikimrScheme::StatusNotAvailable);
        t.Reply(1, NKikimrScheme::StatusNotAvailable);
        t.Reply(2, NKikimrScheme::StatusNotAvailable);
        t.Advance(150);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 5); // two independent short retries
        t.Advance(4150);
        auto late = t.Start({"/Root/s"});
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 6);
        t.Advance(6000);
        UNIT_ASSERT(oldest.HasValue() && newerRevision.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(oldest.GetValue().Status, Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(newerRevision.GetValue().Status, Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT(!late.HasValue() && !longPolicy.HasValue());
        t.Advance(4500);
        UNIT_ASSERT(late.HasValue() && !longPolicy.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(late.GetValue().Status, Ydb::StatusIds::UNAVAILABLE);
    }

    Y_UNIT_TEST(JoinExpiresLostFirstReadBeforeItsWakeup) {
        TRetryTest t;
        auto oldest = t.Start({"/Root/s"});
        TBlockEvents<TDescribeSchemaSecretsService::TEvSchemeShardWakeup> wakeups(t.Runtime,
            [&](const auto& ev) { return ev->GetRecipientRewrite() == t.Service; });
        t.Advance(11000);
        UNIT_ASSERT(!oldest.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 1);
        auto next = t.Start({"/Root/s"});
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 2);
        UNIT_ASSERT(oldest.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(oldest.GetValue().Status, Ydb::StatusIds::UNAVAILABLE);

        wakeups.Stop().Unblock();
        t.Reply(0, NKikimrScheme::StatusSuccess, "old");
        t.Advance(1);
        UNIT_ASSERT(!next.HasValue());
        t.Advance(10500);
        UNIT_ASSERT(next.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(next.GetValue().Status, Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(t.Reads.size(), 2);
    }
}

} // namespace
} // namespace NKikimr::NSecret
