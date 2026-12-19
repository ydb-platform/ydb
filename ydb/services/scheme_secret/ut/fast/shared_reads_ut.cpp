#include <ydb/services/scheme_secret/service.h>

#include <ydb/core/testlib/basics/appdata.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSecret {
namespace {

using TService = TDescribeSchemaSecretsService;
using TRetryEvent = TService::TEvResolveSecretSchemeShardRetry;
using TDescription = NKqp::TEvDescribeSecretsResponse::TDescription;
using EStatus = NKikimrScheme::EStatus;

struct TSharedReadFixture : NUnitTest::TBaseFixture {
    const TString A = "/Root/A";
    const TString B = "/Root/B";
    THashMap<TString, TVector<ui64>> Describes;
    TVector<TAutoPtr<TRetryEvent>> Retries;
    TDuration RetryDelay;
    TActorId Edge;
    TActorId Service;
    TTestActorRuntime Runtime;

    void SetUp(NUnitTest::TTestContext&) override {
        TAppPrepare app(TAppPrepare::TLightweightTag{});
        app.AddDomain(TDomainsInfo::TDomain::ConstructEmptyDomain("Root").Release());
        Runtime.Initialize(app.Unwrap());
        Edge = Runtime.AllocateEdgeActor();
        Runtime.RegisterService(MakeSchemeCacheID(), Edge);
        Runtime.RegisterService(MakeTxProxyID(), Edge);
        Service = Runtime.Register(new TService());
        Runtime.SetEventFilter([this](auto&, TAutoPtr<IEventHandle>& ev) {
            if (ev->Sender == Service && ev->GetTypeRewrite() == TEvTxUserProxy::EvNavigate) {
                const auto& describe = ev->Get<TEvTxUserProxy::TEvNavigate>()->Record.GetDescribePath();
                Describes[describe.GetPath()].push_back(ev->Cookie);
                return true;
            }
            return false;
        });
        Runtime.SetScheduledEventFilter([this](auto&, TAutoPtr<IEventHandle>& ev, TDuration delay, auto&) {
            if (ev->GetRecipientRewrite() == Service && ev->GetTypeRewrite() == TRetryEvent::EventType) {
                Retries.push_back(ev->Release<TRetryEvent>());
                RetryDelay = delay;
            }
            return true;
        });
    }

    NThreading::TFuture<TDescription> Resolve(const TVector<TString>& paths,
        ERetryPolicy policy = ERetryPolicy::ShortRetries, ui64 version = 1, const TString& database = "/Root")
    {
        auto promise = NThreading::NewPromise<TDescription>();
        Runtime.Send(Service, Edge, new TService::TEvResolveSecret(nullptr, database, paths, promise, {policy}), 0, true);
        auto nav = Runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(Edge);
        auto request = std::move(nav->Get()->Request);
        for (auto& entry : request->ResultSet) {
            entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
            entry.TableId.PathId = TPathId(1, 100 + version);
            auto info = MakeIntrusive<NSchemeCache::TSchemeCacheNavigate::TSecretInfo>();
            info->Description.SetVersion(version);
            entry.SecretInfo = std::move(info);
        }
        Runtime.Send(new IEventHandle(Service, Edge, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(request), 0, nav->Cookie));
        return promise.GetFuture();
    }

    void Reply(const TString& path, size_t sendIndex, EStatus status, const TString& value = "value") {
        auto reply = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>(path, TPathId(1, 101));
        auto* record = reply->MutableRecord();
        record->SetStatus(status);
        if (status == EStatus::StatusSuccess) {
            auto* secret = record->MutablePathDescription()->MutableSecretDescription();
            secret->SetVersion(1);
            secret->SetValue(value);
        }
        Runtime.Send(new IEventHandle(Service, Edge, reply.Release(), 0, Describes.at(path).at(sendIndex)));
    }

    void FireRetry() {
        UNIT_ASSERT_VALUES_EQUAL(Retries.size(), 1);
        Runtime.Send(Service, Service, Retries.back().Release());
        Retries.clear();
    }
};

} // namespace

Y_UNIT_TEST_SUITE(SharedSchemeShardReads) {
    Y_UNIT_TEST_F(OneDescribeAndOneRetryForAllWaiters, TSharedReadFixture) {
        auto batch = Resolve({A, "/Root//A/"});
        auto concurrent = Resolve({A}, ERetryPolicy::ShortRetries, 2);
        UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), 1);
        Reply(A, 0, EStatus::StatusNotAvailable);
        UNIT_ASSERT_VALUES_EQUAL(Retries.size(), 1);
        auto late = Resolve({A});
        UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), 1);
        FireRetry();
        UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(Describes[A][0], Describes[A][1]);
        Reply(A, 1, EStatus::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetValue().SecretValues, (std::vector<TString>{"value", "value"}));
        for (const auto& client : {batch, concurrent, late}) {
            const auto& result = client.GetValue();
            UNIT_ASSERT_VALUES_EQUAL(result.Status, Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(result.SecretRevisions);
            UNIT_ASSERT_VALUES_EQUAL(result.SecretRevisions->size(), result.SecretValues.size());
            for (const auto& revision : *result.SecretRevisions) {
                UNIT_ASSERT_VALUES_EQUAL(revision.LocalPathId, 101);
                UNIT_ASSERT_VALUES_EQUAL(revision.Version, 1);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(concurrent.GetValue().SecretValues, std::vector<TString>{"value"});
        UNIT_ASSERT_VALUES_EQUAL(late.GetValue().SecretValues, std::vector<TString>{"value"});
        UNIT_ASSERT_VALUES_EQUAL(Resolve({A}).GetValue().Status, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), 2);
    }

    Y_UNIT_TEST_F(RetryBudgetsStartAtEachWaitersFirstFailure, TSharedReadFixture) {
        auto first = Resolve({A, A});
        Reply(A, 0, EStatus::StatusNotAvailable);
        auto late = Resolve({A});
        // ShortRetries permits ten retries. Deliver the timers immediately to exercise maxRetries.
        for (size_t attempt = 1; attempt <= 10; ++attempt) {
            FireRetry();
            UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), attempt + 1);
            UNIT_ASSERT(!first.HasValue());
            Reply(A, attempt, EStatus::StatusNotAvailable);
            if (attempt == 1) {
                // The first waiter's second delay is [100, 200) ms, the late waiter's first is [50, 100) ms.
                UNIT_ASSERT_GE(RetryDelay, TDuration::MilliSeconds(100));
                UNIT_ASSERT_LT(RetryDelay, TDuration::MilliSeconds(200));
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(first.GetValue().Status, Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(first.GetValue().Issues.ToString(), "<main>: Error: Retry limit exceeded for secret `/Root/A`\n");
        UNIT_ASSERT(!late.HasValue());
        FireRetry();
        UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), 12);
        Reply(A, 11, EStatus::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(late.GetValue().SecretValues, std::vector<TString>{"value"});
    }

    Y_UNIT_TEST_F(GroupByDatabaseAndPolicyIncludingNoRetries, TSharedReadFixture) {
        auto first = Resolve({A}, ERetryPolicy::NoRetries);
        auto second = Resolve({A}, ERetryPolicy::NoRetries);
        auto shortRetries = Resolve({A});
        auto longRetries = Resolve({A}, ERetryPolicy::LongRetries);
        auto otherDatabase = Resolve({A}, ERetryPolicy::NoRetries, 1, "/Other");
        UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), 4);
        Reply(A, 0, EStatus::StatusNotAvailable);
        for (const auto& client : {first, second}) {
            UNIT_ASSERT_VALUES_EQUAL(client.GetValue().Status, Ydb::StatusIds::UNAVAILABLE);
            UNIT_ASSERT_VALUES_EQUAL(client.GetValue().Issues.ToString(), "<main>: Error: Schemeshard is not available for secret `/Root/A`\n");
        }
        UNIT_ASSERT(Retries.empty());
        Reply(A, 2, EStatus::StatusNotAvailable);
        Reply(A, 1, EStatus::StatusSuccess, "short");
        Reply(A, 3, EStatus::StatusSuccess, "other");
        FireRetry();
        UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), 5);
        UNIT_ASSERT_VALUES_EQUAL(Describes[A][4], Describes[A][2]);
        Reply(A, 4, EStatus::StatusSuccess, "long");
        UNIT_ASSERT_VALUES_EQUAL(shortRetries.GetValue().SecretValues, std::vector<TString>{"short"});
        UNIT_ASSERT_VALUES_EQUAL(longRetries.GetValue().SecretValues, std::vector<TString>{"long"});
        UNIT_ASSERT_VALUES_EQUAL(otherDatabase.GetValue().SecretValues, std::vector<TString>{"other"});
    }

    Y_UNIT_TEST_F(FailedBatchLeavesSharedRetryForOtherWaiter, TSharedReadFixture) {
        auto batch = Resolve({A, B});
        auto other = Resolve({A});
        Reply(A, 0, EStatus::StatusNotAvailable);
        Reply(B, 0, EStatus::StatusPathDoesNotExist);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetValue().Status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT(!other.HasValue());
        FireRetry();
        UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(Describes[B].size(), 1);
        Reply(A, 1, EStatus::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(other.GetValue().SecretValues, std::vector<TString>{"value"});
    }

    Y_UNIT_TEST_F(SuccessCompletesSharedReadWhileBatchWaitsForAnotherSecret, TSharedReadFixture) {
        auto batch = Resolve({A, B});
        auto concurrent = Resolve({A}, ERetryPolicy::ShortRetries, 2);
        UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), 1);
        Reply(A, 0, EStatus::StatusSuccess, "first");
        UNIT_ASSERT_VALUES_EQUAL(concurrent.GetValue().SecretValues, std::vector<TString>{"first"});
        UNIT_ASSERT(!batch.HasValue());

        auto next = Resolve({A}, ERetryPolicy::ShortRetries, 2);
        UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), 2);
        Reply(B, 0, EStatus::StatusSuccess, "second");
        UNIT_ASSERT_VALUES_EQUAL(batch.GetValue().SecretValues, (std::vector<TString>{"first", "second"}));
        Reply(A, 1, EStatus::StatusSuccess, "updated");
        UNIT_ASSERT_VALUES_EQUAL(next.GetValue().SecretValues, std::vector<TString>{"updated"});
    }

    Y_UNIT_TEST_F(AbandonedRetryIgnoresNewGroupForSameKey, TSharedReadFixture) {
        auto batch = Resolve({A, B});
        Reply(A, 0, EStatus::StatusNotAvailable);
        Reply(B, 0, EStatus::StatusPathDoesNotExist);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetValue().Status, Ydb::StatusIds::BAD_REQUEST);
        auto next = Resolve({A});
        UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), 2);
        UNIT_ASSERT_UNEQUAL(Describes[A][0], Describes[A][1]);
        FireRetry();
        UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), 2);
        UNIT_ASSERT(!next.HasValue());
        Reply(A, 1, EStatus::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(next.GetValue().SecretValues, std::vector<TString>{"value"});
    }

    Y_UNIT_TEST_F(AbandonedDescribeIgnoresNewGroupForSameKey, TSharedReadFixture) {
        auto batch = Resolve({A, B});
        Reply(B, 0, EStatus::StatusPathDoesNotExist);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetValue().Status, Ydb::StatusIds::BAD_REQUEST);
        auto next = Resolve({A});
        Reply(A, 0, EStatus::StatusSuccess, "old");
        auto concurrent = Resolve({A});
        UNIT_ASSERT(!next.HasValue());
        UNIT_ASSERT(!concurrent.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(Describes[A].size(), 2);
        Reply(A, 1, EStatus::StatusSuccess, "new");
        UNIT_ASSERT_VALUES_EQUAL(next.GetValue().SecretValues, std::vector<TString>{"new"});
        UNIT_ASSERT_VALUES_EQUAL(concurrent.GetValue().SecretValues, std::vector<TString>{"new"});
    }
}

} // namespace NKikimr::NSecret
