#include "quoter_service.h"

#include <ydb/core/kesus/tablet/events.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/helpers.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/base/path.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <ydb/library/ydb_issue/proto/issue_id.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/system/compiler.h>
#include <util/system/valgrind.h>

namespace NKikimr {
using namespace Tests;

Y_UNIT_TEST_SUITE(TQuoterServiceTest) {
    Y_UNIT_TEST(StaticRateLimiter) {
        TServerSettings serverSettings(0);
        TServer server = TServer(serverSettings, true);
        TTestActorRuntime *runtime = server.GetRuntime();

        const TActorId serviceId = MakeQuoterServiceID();
        const TActorId serviceActorId = runtime->Register(CreateQuoterService());
        runtime->RegisterService(serviceId, serviceActorId);

        TActorId sender = runtime->AllocateEdgeActor();
        {
            runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::ResourceForbid, 1)
                    }, TDuration::Max())));

            THolder<TEvQuota::TEvClearance> reply = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>();
            UNIT_ASSERT(reply->Result == TEvQuota::TEvClearance::EResult::Deadline);
        }
        {
            runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::ResourceNocheck, 1)
                    }, TDuration::Max())));

            THolder<TEvQuota::TEvClearance> reply = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>();
            UNIT_ASSERT(reply->Result == TEvQuota::TEvClearance::EResult::Success);
        }

        {
            runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::MakeTaggedRateRes(1, 1000), 1)
                    }, TDuration::Max())));

            THolder<TEvQuota::TEvClearance> reply = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>();
            UNIT_ASSERT(reply->Result == TEvQuota::TEvClearance::EResult::Success);

            auto checkBounds = [](const NMonitoring::THistogramPtr& histogram, const NMonitoring::TBucketBounds& expected) {
                UNIT_ASSERT(histogram);
                const auto snapshot = histogram->Snapshot();
                UNIT_ASSERT_VALUES_EQUAL(snapshot->Count(), expected.size());
                for (ui32 i = 0; i < snapshot->Count(); ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(snapshot->UpperBound(i), expected[i]);
                }
            };
            const auto service = runtime->GetAppData().Counters->GetSubgroup("counters", "quoter_service");
            const auto resource = service->GetSubgroup("quoter", "__StaticRatedQuoter")->GetSubgroup("resource", "__StaticRatedResource");
            const NMonitoring::TBucketBounds resourceBounds = {
                0, 20, 50, 100, 500, 1000, 2000, 5000, 10000, 30000, 50000, NMonitoring::HISTOGRAM_INF_BOUND};
            checkBounds(resource->FindHistogram("RequestQueueTimeMs"), resourceBounds);
            checkBounds(resource->FindHistogram("RequestTimeMs"), resourceBounds);
            checkBounds(service->FindHistogram("RequestLatencyMs"), {
                0, 1, 2, 5, 10, 20, 50, 100, 500, 1000, 2000, 5000, 10000, 30000, 50000, NMonitoring::HISTOGRAM_INF_BOUND});
        }

        {
            // test static quter queues processing
            size_t cnt = 100;
            for (size_t i = 0; i < cnt; ++i) {
                runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                    NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                        TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::MakeTaggedRateRes(2, 50), 1)
                        }, TDuration::Max()), 0, 300 + i));
            }

            TAutoPtr<IEventHandle> ev;
            for (size_t i = 0; i < cnt; ++i) {
                TEvQuota::TEvClearance* reply = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>(ev);
                UNIT_ASSERT(reply->Result == TEvQuota::TEvClearance::EResult::Success);
                UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 300 + i);
            }
        }

        {
            auto resId = TEvQuota::TResourceLeaf::MakeTaggedRateRes(1, 1);

            runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, resId, 1)
                    }, TDuration::Max())));

            THolder<TEvQuota::TEvClearance> reply = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>();
            UNIT_ASSERT(reply->Result == TEvQuota::TEvClearance::EResult::Success);

            runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, resId, 1000, true)
                    }, TDuration::Seconds(1))));

            reply = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>();
            UNIT_ASSERT(reply->Result == TEvQuota::TEvClearance::EResult::Success);

            runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, resId, 1000)
                    }, TDuration::Seconds(1))));

            reply = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>();
            UNIT_ASSERT(reply->Result == TEvQuota::TEvClearance::EResult::Deadline);

            runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, resId, 1000, true)
                    }, TDuration::Seconds(1))));

            reply = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>();
            UNIT_ASSERT(reply->Result == TEvQuota::TEvClearance::EResult::Success);
        }
    }

    // Send a scheme operation and wait for it to be accepted (ExecInProgress).
    // Use SimulateSleep after calling this to give schemeshard time to complete.
    void SendSchemeOpAndWaitAccepted(TTestActorRuntime* runtime, THolder<TEvTxUserProxy::TEvProposeTransaction> propose, const TString& opName) {
        TActorId sender = runtime->AllocateEdgeActor();
        runtime->Send(new IEventHandle(MakeTxProxyID(), sender, propose.Release()));

        TAutoPtr<IEventHandle> handle;
        auto event = runtime->GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(handle);
        auto status = static_cast<TEvTxUserProxy::TResultStatus::EStatus>(event->Record.GetStatus());
        UNIT_ASSERT_C(status == TEvTxUserProxy::TResultStatus::ExecComplete
            || status == TEvTxUserProxy::TResultStatus::ExecInProgress,
            opName << " failed with status: " << event->Record.GetStatus());
    }

    // Async helper: initialize root scheme storage pools (equivalent of TClient::InitRootScheme)
    void InitRootSchemeAsync(TTestActorRuntime* runtime) {
        auto propose = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto* tx = propose->Record.MutableTransaction()->MutableModifyScheme();
        tx->SetWorkingDir("/");
        tx->SetOperationType(NKikimrSchemeOp::ESchemeOpAlterSubDomain);
        auto* op = tx->MutableSubDomain();
        op->SetName(Tests::TestDomainName);
        auto* pool = op->AddStoragePools();
        pool->SetKind("test");
        pool->SetName(TStringBuilder() << "/" << Tests::TestDomainName << ":test");

        SendSchemeOpAndWaitAccepted(runtime, std::move(propose), "InitRootScheme");
        runtime->SimulateSleep(TDuration::MilliSeconds(500));
    }

    // Async helper: create Kesus node via tx proxy
    void CreateKesusAsync(TTestActorRuntime* runtime) {
        auto propose = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto* tx = propose->Record.MutableTransaction()->MutableModifyScheme();
        tx->SetWorkingDir(TStringBuilder() << "/" << Tests::TestDomainName);
        tx->SetOperationType(NKikimrSchemeOp::ESchemeOpCreateKesus);
        tx->MutableKesus()->SetName("KesusQuoter");

        SendSchemeOpAndWaitAccepted(runtime, std::move(propose), "CreateKesus");
        runtime->SimulateSleep(TDuration::MilliSeconds(500));
    }

    // Async helper: get Kesus tablet ID via scheme cache
    ui64 GetKesusTabletIdAsync(TTestActorRuntime* runtime) {
        TActorId sender = runtime->AllocateEdgeActor();

        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        auto& entry = request->ResultSet.emplace_back();
        entry.Path = SplitPath(TStringBuilder() << "/" << Tests::TestDomainName << "/KesusQuoter");
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;

        runtime->Send(IEventHandle::Create(MakeSchemeCacheID(), sender,
            NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(std::move(request))));

        TAutoPtr<IEventHandle> handle;
        runtime->GrabEdgeEventRethrow<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(handle);
        auto* result = handle->Get<TEvTxProxySchemeCache::TEvNavigateKeySetResult>();
        auto& resultEntry = result->Request->ResultSet.at(0);
        UNIT_ASSERT_C(resultEntry.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::Ok,
            "Navigate failed: " << static_cast<int>(resultEntry.Status));
        UNIT_ASSERT(resultEntry.KesusInfo);
        return resultEntry.KesusInfo->Description.GetKesusTabletId();
    }

    // Async helper: create resource on Kesus tablet
    void CreateKesusResourceAsync(TTestActorRuntime* runtime, double rate, const TString& resourcePath = "/Res") {
        const ui64 tabletId = GetKesusTabletIdAsync(runtime);

        TAutoPtr<NKesus::TEvKesus::TEvAddQuoterResource> request(new NKesus::TEvKesus::TEvAddQuoterResource());
        request->Record.MutableResource()->SetResourcePath(resourcePath);
        request->Record.MutableResource()->MutableHierarchicalDRRResourceConfig()->SetMaxUnitsPerSecond(rate);

        TActorId sender = runtime->AllocateEdgeActor();
        ForwardToTablet(*runtime, tabletId, sender, request.Release(), 0);

        TAutoPtr<IEventHandle> handle;
        runtime->GrabEdgeEvent<NKesus::TEvKesus::TEvAddQuoterResourceResult>(handle);
        const NKikimrKesus::TEvAddQuoterResourceResult& record = handle->Get<NKesus::TEvKesus::TEvAddQuoterResourceResult>()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS);
    }

#if defined(OPTIMIZED)
#error "Macro conflict."
#endif

#if defined(_MSC_VER)

#if defined(NDEBUG)
#define OPTIMIZED // release builds
#endif

#else // non msvc compiler: use __OPTIMIZE__ flag to include relwithdebinfo builds

#if defined(__OPTIMIZE__)
#define OPTIMIZED // release builds and relwithdebinfo builds
#endif

#endif

#if defined(OPTIMIZED) && !defined(_san_enabled_) && !defined(WITH_VALGRIND)
    enum class ESpeedTestResourceType {
        StaticTaggedRateResource,
        KesusResource,
    };

    // Tests that quoter service rate-limits correctly at the configured rate.
    // Uses simulated time (UseRealThreads=false) for deterministic results.
    void SpeedTest(ESpeedTestResourceType resType) {
        TPortManager portManager;
        TServerSettings serverSettings(portManager.GetPort());
        serverSettings.SetUseRealThreads(false);
        TServer server = TServer(serverSettings, true);

        TTestActorRuntime* runtime = server.GetRuntime();

        // Raise the scheduled events limit for the full server simulation
        runtime->SetScheduledLimit(1'000'000);

        const TActorId serviceId = MakeQuoterServiceID();
        const TActorId serviceActorId = runtime->Register(CreateQuoterService());
        runtime->RegisterService(serviceId, serviceActorId);

        const TActorId sender = runtime->AllocateEdgeActor();

        constexpr TDuration testDuration = TDuration::Seconds(2);
        constexpr TDuration waitDuration = TDuration::MilliSeconds(150);
        constexpr ui32 rate = 2000;
        constexpr double doubleRate = static_cast<double>(rate);

        TString database;
        TString quoter;
        TString resource;
        if (resType == ESpeedTestResourceType::KesusResource) {
            // Initialize root scheme (storage pools needed for Kesus tablet)
            InitRootSchemeAsync(runtime);
            CreateKesusAsync(runtime);
            CreateKesusResourceAsync(runtime, doubleRate);
            database = TStringBuilder() << "/" << Tests::TestDomainName;
            quoter = TStringBuilder() << "/" << Tests::TestDomainName << "/KesusQuoter";
            resource = "Res";

            // Let Kesus allocate initial quota to the proxy
            runtime->SimulateSleep(TDuration::Seconds(2));
        }

        const TEvQuota::TResourceLeaf resLeaf = resType == ESpeedTestResourceType::StaticTaggedRateResource ?
            TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::MakeTaggedRateRes(42, rate), 1) :
            TEvQuota::TResourceLeaf(database, quoter, resource, 1);

        // Send requests in batches over simulated time, with 2x oversubscription
        constexpr TDuration step = TDuration::MilliSeconds(100);
        constexpr size_t numSteps = testDuration / step; // 20
        const size_t requestsPerStep = static_cast<size_t>(doubleRate * step.SecondsFloat() * 2); // 400

        for (size_t iteration = 0; iteration < 2; ++iteration) {
            size_t sent = 0;
            for (size_t s = 0; s < numSteps; ++s) {
                for (size_t i = 0; i < requestsPerStep; ++i) {
                    runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                        NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{ resLeaf }, waitDuration), 0, 0));
                    ++sent;
                }
                // Advance simulated time and process quoter ticks, Kesus allocations, etc.
                runtime->SimulateSleep(step);
            }
            Cerr << "Requests sent: " << sent << Endl;

            // Advance past the last deadline window so all remaining requests resolve
            runtime->SimulateSleep(waitDuration + TDuration::MilliSeconds(10));

            // Collect all responses
            TAutoPtr<IEventHandle> ev;
            int ok = 0;
            int deadline = 0;
            for (size_t i = 0; i < sent; ++i) {
                TEvQuota::TEvClearance* reply = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>(ev);
                if (reply->Result == TEvQuota::TEvClearance::EResult::Success) {
                    ++ok;
                } else if (reply->Result == TEvQuota::TEvClearance::EResult::Deadline) {
                    ++deadline;
                } else {
                    UNIT_ASSERT(false);
                }
            }

            Cerr << "OK: " << ok << Endl;
            Cerr << "Deadline: " << deadline << Endl;
            const double expectedSuccesses = (testDuration.SecondsFloat() + waitDuration.SecondsFloat()) * doubleRate;
            Cerr << "Expected OK's: " << expectedSuccesses << Endl;
            const double maxDeviation = expectedSuccesses * 0.15;
            UNIT_ASSERT_DOUBLES_EQUAL_C(static_cast<double>(ok), expectedSuccesses, maxDeviation,
                                        "ok: " << ok << ", deadline: " << deadline << ", sent: " << sent
                                        << ", expectedSuccesses: " << expectedSuccesses);

            if (iteration == 0) {
                // Simulate a pause to check that the algorithm handles idle periods correctly
                runtime->SimulateSleep(TDuration::MilliSeconds(300));
            }
        }
    }

    Y_UNIT_TEST(StaticRateLimiterSpeed) {
        SpeedTest(ESpeedTestResourceType::StaticTaggedRateResource);
    }

    Y_UNIT_TEST(KesusResourceSpeed) {
        SpeedTest(ESpeedTestResourceType::KesusResource);
    }
#endif

    Y_UNIT_TEST(StaticMultipleAndResources) {
        TServerSettings serverSettings(0);
        TServer server = TServer(serverSettings, true);
        TTestActorRuntime *runtime = server.GetRuntime();

        const TActorId serviceId = MakeQuoterServiceID();
        const TActorId serviceActorId = runtime->Register(CreateQuoterService());
        runtime->RegisterService(serviceId, serviceActorId);

        TActorId sender = runtime->AllocateEdgeActor();
        {
            runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::ResourceForbid, 1),
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::ResourceNocheck, 1),
                    }, TDuration::Max())));

            THolder<TEvQuota::TEvClearance> reply = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>();
            UNIT_ASSERT(reply->Result == TEvQuota::TEvClearance::EResult::Deadline);
        }
        {
            runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::ResourceNocheck, 1),
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::ResourceNocheck, 1),
                    }, TDuration::Max())));

            THolder<TEvQuota::TEvClearance> reply = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>();
            UNIT_ASSERT(reply->Result == TEvQuota::TEvClearance::EResult::Success);
        }

        {
            runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::MakeTaggedRateRes(1, 1000), 1),
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::ResourceNocheck, 1),
                    }, TDuration::Max())));

            THolder<TEvQuota::TEvClearance> reply = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>();
            UNIT_ASSERT(reply->Result == TEvQuota::TEvClearance::EResult::Success);
        }
    }

    Y_UNIT_TEST(StaticDeadlines) {
        TServerSettings serverSettings(0);
        TServer server = TServer(serverSettings, true);
        TTestActorRuntime *runtime = server.GetRuntime();

        const TActorId serviceId = MakeQuoterServiceID();
        const TActorId serviceActorId = runtime->Register(CreateQuoterService());
        runtime->RegisterService(serviceId, serviceActorId);

        TActorId sender = runtime->AllocateEdgeActor();
        {
            runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::MakeTaggedRateRes(1, 10), 20)
                    }, TDuration::Seconds(3))));

            runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::MakeTaggedRateRes(1, 10), 20)
                    }, TDuration::Seconds(3))));

            runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{
                    TEvQuota::TResourceLeaf(TEvQuota::TResourceLeaf::QuoterSystem, TEvQuota::TResourceLeaf::MakeTaggedRateRes(1, 10), 20)
                    }, TDuration::Seconds(3))));

            THolder<TEvQuota::TEvClearance> reply1 = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>();
            UNIT_ASSERT_C(reply1->Result == TEvQuota::TEvClearance::EResult::Success, "Result: " << static_cast<int>(reply1->Result));

            THolder<TEvQuota::TEvClearance> reply2 = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>();
            UNIT_ASSERT_C(reply2->Result == TEvQuota::TEvClearance::EResult::Success, "Result: " << static_cast<int>(reply2->Result));

            THolder<TEvQuota::TEvClearance> reply3 = runtime->GrabEdgeEvent<TEvQuota::TEvClearance>();
            UNIT_ASSERT_C(reply3->Result == TEvQuota::TEvClearance::EResult::Deadline, "Result: " << static_cast<int>(reply3->Result));
        }
    }

    Y_UNIT_TEST(CleanupDoesNotCloseKesusResourceBeforeOneHour) {
        TPortManager portManager;
        TServerSettings serverSettings(portManager.GetPort());
        serverSettings.SetUseRealThreads(false);
        TServer server = TServer(serverSettings, true);
        TTestActorRuntime* runtime = server.GetRuntime();

        const TActorId serviceId = MakeQuoterServiceID();
        const TActorId serviceActorId = runtime->Register(CreateQuoterService());
        runtime->RegisterService(serviceId, serviceActorId);

        auto dispatchEvents = [&]() {
            TDispatchOptions options;
            options.FinalEvents.emplace_back([](IEventHandle&) { return false; });
            runtime->DispatchEvents(options, TDuration::MilliSeconds(1));
        };

        InitRootSchemeAsync(runtime);
        CreateKesusAsync(runtime);
        CreateKesusResourceAsync(runtime, 10.0);
        runtime->AdvanceCurrentTime(TDuration::Seconds(2));
        dispatchEvents();

        const TActorId sender = runtime->AllocateEdgeActor();
        const TEvQuota::TResourceLeaf resLeaf(
            TStringBuilder() << "/" << Tests::TestDomainName,
            TStringBuilder() << "/" << Tests::TestDomainName << "/KesusQuoter",
            "Res",
            1);

        ui32 proxySessions = 0;
        ui32 proxyCloseSessions = 0;
        ui64 requestCookie = 1;
        auto proxySessionObserver = runtime->AddObserver<TEvQuota::TEvProxySession>(
            [&](TEvQuota::TEvProxySession::TPtr& ev) {
                if (ev->Get()->Result == TEvQuota::TEvProxySession::Success) {
                    ++proxySessions;
                }
            });
        auto proxyCloseObserver = runtime->AddObserver<TEvQuota::TEvProxyCloseSession>(
            [&](TEvQuota::TEvProxyCloseSession::TPtr&) {
                ++proxyCloseSessions;
            });

        auto requestQuota = [&] {
            const ui64 cookie = requestCookie++;
            runtime->Send(IEventHandle::Create(
                MakeQuoterServiceID(),
                sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{resLeaf}, TDuration::Max()),
                0,
                cookie));
            runtime->AdvanceCurrentTime(TDuration::Seconds(10));

            auto event = runtime->GrabEdgeEventIf<TEvQuota::TEvClearance>(
                {sender},
                [cookie](const TEvQuota::TEvClearance::TPtr& ev) {
                    return ev->Cookie == cookie;
                });
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Result, TEvQuota::TEvClearance::EResult::Success);
        };

        requestQuota();
        UNIT_ASSERT_VALUES_EQUAL(proxySessions, 1);
        UNIT_ASSERT_VALUES_EQUAL(proxyCloseSessions, 0);

        runtime->AdvanceCurrentTime(TDuration::Minutes(59));
        dispatchEvents();

        UNIT_ASSERT_VALUES_EQUAL(proxyCloseSessions, 0);

        requestQuota();
        UNIT_ASSERT_VALUES_EQUAL(proxySessions, 1);
        UNIT_ASSERT_VALUES_EQUAL(proxyCloseSessions, 0);
    }

    Y_UNIT_TEST(CleanupClosesAndReopensIdleKesusResource) {
        TPortManager portManager;
        TServerSettings serverSettings(portManager.GetPort());
        serverSettings.SetUseRealThreads(false);
        TServer server = TServer(serverSettings, true);
        TTestActorRuntime* runtime = server.GetRuntime();

        const TActorId serviceId = MakeQuoterServiceID();
        const TActorId serviceActorId = runtime->Register(CreateQuoterService());
        runtime->RegisterService(serviceId, serviceActorId);

        auto dispatchEvents = [&]() {
            TDispatchOptions options;
            options.FinalEvents.emplace_back([](IEventHandle&) { return false; });
            runtime->DispatchEvents(options, TDuration::MilliSeconds(1));
        };

        InitRootSchemeAsync(runtime);
        CreateKesusAsync(runtime);
        CreateKesusResourceAsync(runtime, 10.0);
        runtime->AdvanceCurrentTime(TDuration::Seconds(2));
        dispatchEvents();

        const TActorId sender = runtime->AllocateEdgeActor();
        const TEvQuota::TResourceLeaf resLeaf(
            TStringBuilder() << "/" << Tests::TestDomainName,
            TStringBuilder() << "/" << Tests::TestDomainName << "/KesusQuoter",
            "Res",
            1);

        ui32 proxySessions = 0;
        ui32 proxyCloseSessions = 0;
        ui64 requestCookie = 1;
        auto proxySessionObserver = runtime->AddObserver<TEvQuota::TEvProxySession>(
            [&](TEvQuota::TEvProxySession::TPtr& ev) {
                if (ev->Get()->Result == TEvQuota::TEvProxySession::Success) {
                    ++proxySessions;
                }
            });
        auto proxyCloseObserver = runtime->AddObserver<TEvQuota::TEvProxyCloseSession>(
            [&](TEvQuota::TEvProxyCloseSession::TPtr&) {
                ++proxyCloseSessions;
            });

        auto requestQuota = [&] {
            const ui64 cookie = requestCookie++;
            runtime->Send(IEventHandle::Create(
                MakeQuoterServiceID(),
                sender,
                NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{resLeaf}, TDuration::Max()),
                0,
                cookie));
            runtime->AdvanceCurrentTime(TDuration::Seconds(10));

            auto event = runtime->GrabEdgeEventIf<TEvQuota::TEvClearance>(
                {sender},
                [cookie](const TEvQuota::TEvClearance::TPtr& ev) {
                    return ev->Cookie == cookie;
                });
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Result, TEvQuota::TEvClearance::EResult::Success);
        };

        requestQuota();
        UNIT_ASSERT_VALUES_EQUAL(proxySessions, 1);
        UNIT_ASSERT_VALUES_EQUAL(proxyCloseSessions, 0);

        runtime->AdvanceCurrentTime(TDuration::Hours(1) + TDuration::Minutes(2));
        dispatchEvents();
        UNIT_ASSERT_VALUES_EQUAL(proxySessions, 1);
        UNIT_ASSERT_VALUES_EQUAL(proxyCloseSessions, 1);

        requestQuota();
        UNIT_ASSERT_VALUES_EQUAL(proxySessions, 2);
        UNIT_ASSERT_VALUES_EQUAL(proxyCloseSessions, 1);
    }

    // The request deadline must be accounted only from the moment the resource
    // session is established, not from the request arrival: the (possibly slow)
    // session setup time must not count against the deadline.
    Y_UNIT_TEST(DeadlineCountsFromSessionEstablished) {
        TPortManager portManager;
        TServerSettings serverSettings(portManager.GetPort());
        serverSettings.SetUseRealThreads(false);
        TServer server = TServer(serverSettings, true);
        TTestActorRuntime* runtime = server.GetRuntime();

        const TActorId serviceId = MakeQuoterServiceID();
        const TActorId serviceActorId = runtime->Register(CreateQuoterService());
        runtime->RegisterService(serviceId, serviceActorId);

        auto dispatch = [&] {
            TDispatchOptions options;
            options.FinalEvents.emplace_back([](IEventHandle&) { return false; });
            runtime->DispatchEvents(options, TDuration::MilliSeconds(1));
        };

        InitRootSchemeAsync(runtime);
        CreateKesusAsync(runtime);
        CreateKesusResourceAsync(runtime, 1000.0);
        runtime->AdvanceCurrentTime(TDuration::Seconds(2));
        dispatch();

        const TActorId sender = runtime->AllocateEdgeActor();
        const TEvQuota::TResourceLeaf resLeaf(
            TStringBuilder() << "/" << Tests::TestDomainName,
            TStringBuilder() << "/" << Tests::TestDomainName << "/KesusQuoter",
            "Res",
            1);

        // Intercept the resource session together with the proxy updates that
        // carry the initial quota, so they can be replayed later, after a delay
        // that is longer than the request deadline. The updates are needed too:
        // after the session the service has no balance until an update arrives,
        // and the next real update is only sent on the proxy's 100ms tick, which
        // is well past the 1ms deadline.
        THolder<IEventHandle> heldSession;
        TVector<THolder<IEventHandle>> heldUpdates;
        bool replaying = false;
        auto sessionObserver = runtime->AddObserver<TEvQuota::TEvProxySession>(
            [&](TEvQuota::TEvProxySession::TPtr& ev) {
                if (replaying || heldSession) {
                    return;
                }
                if (ev->Get()->Result == TEvQuota::TEvProxySession::Success) {
                    heldSession.Reset(ev.Release());
                }
            });
        auto updateObserver = runtime->AddObserver<TEvQuota::TEvProxyUpdate>(
            [&](TEvQuota::TEvProxyUpdate::TPtr& ev) {
                if (replaying) {
                    return;
                }
                heldUpdates.emplace_back(ev.Release());
            });

        // Request with a 1ms deadline that has to start a new session.
        runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
            NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{resLeaf},
                TDuration::MilliSeconds(1)), 0, 1));

        // Let the session be established and the initial quota update be produced
        // (and intercepted). This takes far longer than the 1ms deadline.
        runtime->WaitFor("resource session and initial quota update",
            [&] { return heldSession && !heldUpdates.empty(); });

        // Sleep well past the deadline while the session is still not delivered.
        runtime->AdvanceCurrentTime(TDuration::MilliSeconds(10));

        // Deliver the session (and the quota) now: the deadline must be counted
        // from this moment, so the request must succeed.
        replaying = true;
        runtime->Send(heldSession.Release());
        for (auto& update : heldUpdates) {
            runtime->Send(update.Release());
        }

        auto event = runtime->GrabEdgeEventIf<TEvQuota::TEvClearance>(
            {sender},
            [](const TEvQuota::TEvClearance::TPtr& ev) { return ev->Cookie == 1; });
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->Result, TEvQuota::TEvClearance::EResult::Success);
    }

    // If the quoter resolve hangs (no answer ever comes), the cleanup must
    // eventually cancel the waiting request instead of leaving it stuck.
    Y_UNIT_TEST(CancelsHangingQuoterResolve) {
        TPortManager portManager;
        TServerSettings serverSettings(portManager.GetPort());
        serverSettings.SetUseRealThreads(false);
        TServer server = TServer(serverSettings, true);
        TTestActorRuntime* runtime = server.GetRuntime();

        const TActorId serviceId = MakeQuoterServiceID();
        const TActorId serviceActorId = runtime->Register(CreateQuoterService());
        runtime->RegisterService(serviceId, serviceActorId);

        auto dispatch = [&] {
            TDispatchOptions options;
            options.FinalEvents.emplace_back([](IEventHandle&) { return false; });
            runtime->DispatchEvents(options, TDuration::MilliSeconds(1));
        };

        InitRootSchemeAsync(runtime);
        CreateKesusAsync(runtime);
        CreateKesusResourceAsync(runtime, 1000.0);
        runtime->AdvanceCurrentTime(TDuration::Seconds(2));
        dispatch();

        const TActorId sender = runtime->AllocateEdgeActor();
        const TEvQuota::TResourceLeaf resLeaf(
            TStringBuilder() << "/" << Tests::TestDomainName,
            TStringBuilder() << "/" << Tests::TestDomainName << "/KesusQuoter",
            "Res",
            1);

        // Drop the quoter path resolve answer so the quoter never gets resolved.
        THolder<IEventHandle> heldNavigate;
        auto observer = runtime->AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(
            [&](TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
                if (!heldNavigate && ev->Recipient == serviceActorId) {
                    heldNavigate.Reset(ev.Release());
                }
            });

        runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
            NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{resLeaf},
                TDuration::Max()), 0, 1));

        // The quoter resolve is now hung.
        runtime->WaitFor("intercepted quoter resolve", [&] { return (bool)heldNavigate; });

        // Advance past the hang threshold (CleanupPeriod) so cleanup cancels it.
        runtime->AdvanceCurrentTime(TDuration::Minutes(2));
        dispatch();

        auto event = runtime->GrabEdgeEventIf<TEvQuota::TEvClearance>(
            {sender},
            [](const TEvQuota::TEvClearance::TPtr& ev) { return ev->Cookie == 1; });
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->Result, TEvQuota::TEvClearance::EResult::GenericError);

        // A late resolve answer after cleanup must be ignored, not crash.
        // Remove the observer first so the re-sent answer is delivered.
        observer.Remove();
        runtime->Send(heldNavigate.Release());
        dispatch();

        // The dropped quoter was fully cleaned up, so a new request must
        // re-resolve it from scratch and succeed.
        runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
            NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{resLeaf},
                TDuration::Max()), 0, 2));
        {
            auto event = runtime->GrabEdgeEventIf<TEvQuota::TEvClearance>(
                {sender}, [](const TEvQuota::TEvClearance::TPtr& ev) { return ev->Cookie == 2; });
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Result, TEvQuota::TEvClearance::EResult::Success);
        }
    }

    // If the resource resolve hangs (the session answer never comes), the cleanup
    // must cancel the waiting request, and a late session must not crash the
    // service (the resolve entry is already gone).
    Y_UNIT_TEST(CancelsHangingResourceResolve) {
        TPortManager portManager;
        TServerSettings serverSettings(portManager.GetPort());
        serverSettings.SetUseRealThreads(false);
        TServer server = TServer(serverSettings, true);
        TTestActorRuntime* runtime = server.GetRuntime();

        const TActorId serviceId = MakeQuoterServiceID();
        const TActorId serviceActorId = runtime->Register(CreateQuoterService());
        runtime->RegisterService(serviceId, serviceActorId);

        auto dispatch = [&] {
            TDispatchOptions options;
            options.FinalEvents.emplace_back([](IEventHandle&) { return false; });
            runtime->DispatchEvents(options, TDuration::MilliSeconds(1));
        };

        InitRootSchemeAsync(runtime);
        CreateKesusAsync(runtime);
        CreateKesusResourceAsync(runtime, 1000.0, "/Res");
        CreateKesusResourceAsync(runtime, 1000.0, "/Res2");
        runtime->AdvanceCurrentTime(TDuration::Seconds(2));
        dispatch();

        const TActorId sender = runtime->AllocateEdgeActor();
        const TString database = TStringBuilder() << "/" << Tests::TestDomainName;
        const TString quoter = TStringBuilder() << "/" << Tests::TestDomainName << "/KesusQuoter";

        // Establish "Res" first so the quoter stays alive after the hung "Res2"
        // resolve is cancelled (this is what lets us exercise the late-session
        // path with the quoter still present).
        runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
            NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And,
                TVector<TEvQuota::TResourceLeaf>{TEvQuota::TResourceLeaf(database, quoter, "Res", 1)}, TDuration::Max()), 0, 1));
        {
            auto event = runtime->GrabEdgeEventIf<TEvQuota::TEvClearance>(
                {sender}, [](const TEvQuota::TEvClearance::TPtr& ev) { return ev->Cookie == 1; });
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Result, TEvQuota::TEvClearance::EResult::Success);
        }

        // Drop the "Res2" session answer so its resource resolve hangs.
        THolder<IEventHandle> heldSession;
        auto observer = runtime->AddObserver<TEvQuota::TEvProxySession>(
            [&](TEvQuota::TEvProxySession::TPtr& ev) {
                if (!heldSession && ev->Get()->Resource == "Res2") {
                    heldSession.Reset(ev.Release());
                }
            });

        runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
            NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And,
                TVector<TEvQuota::TResourceLeaf>{TEvQuota::TResourceLeaf(database, quoter, "Res2", 1)}, TDuration::Max()), 0, 2));

        // The "Res2" resource resolve is now hung.
        runtime->WaitFor("intercepted resource resolve", [&] { return (bool)heldSession; });

        // Advance past the hang threshold (CleanupPeriod) so cleanup cancels it.
        runtime->AdvanceCurrentTime(TDuration::Minutes(2));
        dispatch();

        {
            auto event = runtime->GrabEdgeEventIf<TEvQuota::TEvClearance>(
                {sender}, [](const TEvQuota::TEvClearance::TPtr& ev) { return ev->Cookie == 2; });
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Result, TEvQuota::TEvClearance::EResult::GenericError);
        }

        // A late session after cleanup must not crash: the resolve entry is gone,
        // but the session is established on the proxy, so the service registers
        // the resource to stay consistent with it. Remove the observer first so
        // the re-sent session is delivered.
        observer.Remove();
        runtime->Send(heldSession.Release());
        dispatch();

        // Sanity: the quoter still serves requests for the established resource.
        runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
            NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And,
                TVector<TEvQuota::TResourceLeaf>{TEvQuota::TResourceLeaf(database, quoter, "Res", 1)}, TDuration::Max()), 0, 3));
        {
            auto event = runtime->GrabEdgeEventIf<TEvQuota::TEvClearance>(
                {sender}, [](const TEvQuota::TEvClearance::TPtr& ev) { return ev->Cookie == 3; });
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Result, TEvQuota::TEvClearance::EResult::Success);
        }

        // A new request for "Res2" must succeed via the resource registered from
        // the late session.
        runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
            NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And,
                TVector<TEvQuota::TResourceLeaf>{TEvQuota::TResourceLeaf(database, quoter, "Res2", 1)}, TDuration::Max()), 0, 4));
        {
            auto event = runtime->GrabEdgeEventIf<TEvQuota::TEvClearance>(
                {sender}, [](const TEvQuota::TEvClearance::TPtr& ev) { return ev->Cookie == 4; });
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Result, TEvQuota::TEvClearance::EResult::Success);
        }
    }

    // SchemeShard publishes the Kesus path before the Kesus tablet is configured,
    // so the quoter path may resolve without a tablet id. Such a request must be
    // declined instead of crashing the quoter proxy.
    Y_UNIT_TEST(KesusBeingCreated) {
        TPortManager portManager;
        TServerSettings serverSettings(portManager.GetPort());
        serverSettings.SetUseRealThreads(false);
        TServer server = TServer(serverSettings, true);
        TTestActorRuntime* runtime = server.GetRuntime();

        const TActorId serviceId = MakeQuoterServiceID();
        const TActorId serviceActorId = runtime->Register(CreateQuoterService());
        runtime->RegisterService(serviceId, serviceActorId);

        InitRootSchemeAsync(runtime);

        // Holding the config keeps the CreateKesus operation in ConfigureParts.
        TVector<THolder<IEventHandle>> heldSetConfig;
        auto observer = runtime->AddObserver<NKesus::TEvKesus::TEvSetConfig>(
            [&](NKesus::TEvKesus::TEvSetConfig::TPtr& ev) {
                heldSetConfig.emplace_back(ev.Release());
            });

        CreateKesusAsync(runtime);
        runtime->WaitFor("held kesus config", [&] { return !heldSetConfig.empty(); });

        const TActorId sender = runtime->AllocateEdgeActor();
        const TEvQuota::TResourceLeaf resLeaf(
            TStringBuilder() << "/" << Tests::TestDomainName,
            TStringBuilder() << "/" << Tests::TestDomainName << "/KesusQuoter",
            "Res",
            1);

        bool resolvedWithoutTablet = false;
        auto navigateObserver = runtime->AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(
            [&](TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
                if (ev->Recipient != serviceActorId) {
                    return;
                }
                const auto& entry = ev->Get()->Request->ResultSet.at(0);
                resolvedWithoutTablet = entry.Kind == NSchemeCache::TSchemeCacheNavigate::KindKesus
                    && entry.KesusInfo
                    && !entry.KesusInfo->Description.GetKesusTabletId();
            });

        runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
            NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{resLeaf},
                TDuration::Max()), 0, 1));
        {
            auto event = runtime->GrabEdgeEventIf<TEvQuota::TEvClearance>(
                {sender}, [](const TEvQuota::TEvClearance::TPtr& ev) { return ev->Cookie == 1; });
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Result, TEvQuota::TEvClearance::EResult::UnknownResource);
        }
        UNIT_ASSERT(resolvedWithoutTablet);
        navigateObserver.Remove();

        observer.Remove();
        for (auto& ev : heldSetConfig) {
            runtime->Send(ev.Release());
        }
        heldSetConfig.clear();
        runtime->SimulateSleep(TDuration::MilliSeconds(500));

        CreateKesusResourceAsync(runtime, 1000.0);

        // The broken quoter was dropped, so a new request resolves it again.
        runtime->Send(IEventHandle::Create(MakeQuoterServiceID(), sender,
            NActors::NewEvent<TEvQuota::TEvRequest>(TEvQuota::EResourceOperator::And, TVector<TEvQuota::TResourceLeaf>{resLeaf},
                TDuration::Max()), 0, 2));
        {
            auto event = runtime->GrabEdgeEventIf<TEvQuota::TEvClearance>(
                {sender}, [](const TEvQuota::TEvClearance::TPtr& ev) { return ev->Cookie == 2; });
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Result, TEvQuota::TEvClearance::EResult::Success);
        }
    }
}

}
