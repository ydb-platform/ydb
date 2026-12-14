#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/kqp/common/compilation/column_expressions.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/interconnect/interconnect.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {
namespace {

using TRequest = NPrivateEvents::TEvValidateColumnExpressionsRequest;
using TResponse = NPrivateEvents::TEvValidateColumnExpressionsResponse;
using TCancel = NPrivateEvents::TEvCancelColumnExpressionValidation;
using TBoardInfo = TEvStateStorage::TEvBoardInfo;
using TNavigate = TEvTxProxySchemeCache::TEvNavigateKeySet;
using TNavigateResult = TEvTxProxySchemeCache::TEvNavigateKeySetResult;

class TValidationTest {
public:
    explicit TValidationTest(ui32 nodes = 1, TString database = "/Root", TDuration timeout = TDuration::Max())
        : Runtime(nodes)
    {
        RegisterNameservice();
        NActors::TTestActorRuntime::TEgg egg;
        egg.App0 = new TAppData(0, 0, 0, 0, {}, nullptr, nullptr, nullptr, nullptr);
        Runtime.Initialize(std::move(egg));

        Edge = Runtime.AllocateEdgeActor();
        LocalCompiler = RegisterCompiler(0);
        SchemeCache = Runtime.AllocateEdgeActor();
        BoardProxy = Runtime.AllocateEdgeActor();
        Runtime.RegisterService(MakeSchemeCacheID(), SchemeCache);
        Runtime.RegisterService(MakeStateStorageProxyID(), BoardProxy);

        Validator = Runtime.Register(CreateColumnExpressionValidator(Edge, std::move(database), {}, Runtime.GetCurrentTime() + timeout));
        Runtime.EnableScheduleForActor(Validator);
    }

    void RegisterNameservice() {
        auto table = MakeIntrusive<NActors::TTableNameserverSetup>();
        for (ui32 node = 0; node < Runtime.GetNodeCount(); ++node) {
            table->StaticNodeTable[Runtime.GetNodeId(node)] = std::pair<TString, ui32>("::1", 12001 + node);
        }
        for (ui32 node = 0; node < Runtime.GetNodeCount(); ++node) {
            Runtime.AddLocalService(NActors::GetNameserviceActorId(),
                NActors::TActorSetupCmd(NActors::CreateNameserverTable(table), NActors::TMailboxType::Simple, 0), node);
        }
    }

    TActorId RegisterCompiler(ui32 node) {
        const auto compiler = Runtime.AllocateEdgeActor(node);
        Runtime.RegisterService(MakeKqpColumnExpressionValidationID(Runtime.GetNodeId(node)), compiler, node);
        return compiler;
    }

    TActorId StartDiscovery() {
        const auto local = Runtime.GrabEdgeEvent<TRequest>(LocalCompiler);
        ReplyToValidation(*local, Ydb::StatusIds::OVERLOADED);
        return ResolveDiscovery();
    }

    TActorId ResolveDiscovery(const TString& resourcesDatabase = {}) {
        auto navigate = Runtime.GrabEdgeEvent<TNavigate>(SchemeCache, TDuration::Seconds(20));
        UNIT_ASSERT(navigate);
        auto request = std::move(navigate->Get()->Request);
        const TPathId domain(1, 1);
        const TPathId resourcesDomain(1, 2);
        request->ResultSet.front().DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(
            domain, resourcesDatabase.empty() ? domain : resourcesDomain);
        Runtime.Send(new IEventHandle(Validator, SchemeCache, new TNavigateResult(request.Release()), 0, navigate->Cookie));
        if (!resourcesDatabase.empty()) {
            navigate = Runtime.GrabEdgeEvent<TNavigate>(SchemeCache, TDuration::Seconds(1));
            UNIT_ASSERT(navigate);
            request = std::move(navigate->Get()->Request);
            auto& entry = request->ResultSet.front();
            UNIT_ASSERT_VALUES_EQUAL(entry.TableId.PathId, resourcesDomain);
            entry.Path = SplitPath(resourcesDatabase);
            entry.DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(resourcesDomain, resourcesDomain);
            Runtime.Send(new IEventHandle(Validator, SchemeCache, new TNavigateResult(request.Release()), 0, navigate->Cookie));
        }

        return Runtime.GrabEdgeEvent<TEvStateStorage::TEvResolveBoard>(BoardProxy)->Sender;
    }

    void ReplyToDiscovery(TActorId lookup, const TVector<TActorId>& compilers) {
        auto reply = MakeHolder<TBoardInfo>(TBoardInfo::EStatus::Ok, MakeKqpResourceExchangeBoardPath("/Root"));
        for (const auto& compiler : compilers) {
            reply->InfoEntries.emplace(compiler, TEvStateStorage::TBoardInfoEntry{});
        }
        Runtime.Send(new IEventHandle(Validator, lookup, reply.Release()));
    }

    void ReplyFromBoardReplicas(TActorId lookup, const TVector<TVector<TActorId>>& compilersByReplica,
        bool silentEmptyReplicas = false, TDuration lastReplicaDelay = {})
    {
        Runtime.EnableScheduleForActor(lookup);
        TVector<TActorId> replicas;
        for (size_t i = 0; i < compilersByReplica.size(); ++i) {
            replicas.push_back(Runtime.AllocateEdgeActor());
        }

        auto resolved = MakeHolder<TEvStateStorage::TEvResolveReplicasList>();
        resolved->ClusterStateGeneration = 1;
        resolved->ClusterStateGuid = 1;
        resolved->ReplicaGroups.push_back({replicas, false, ERingGroupState::PRIMARY});
        Runtime.Send(new IEventHandle(lookup, BoardProxy, resolved.Release()));

        for (size_t i = 0; i < replicas.size(); ++i) {
            const auto& replica = replicas[i];
            const auto request = Runtime.GrabEdgeEvent<TEvStateStorage::TEvReplicaBoardLookup>(replica, TDuration::Seconds(1));
            UNIT_ASSERT(request);

            const auto& compilers = compilersByReplica[i];
            if (compilers.empty() && silentEmptyReplicas) {
                continue;
            }

            const auto& record = request->Get()->Record;
            auto reply = MakeHolder<TEvStateStorage::TEvReplicaBoardInfo>(
                record.GetPath(), compilers.empty(), record.GetClusterStateGeneration(), record.GetClusterStateGuid());
            for (const auto& compiler : compilers) {
                NActors::ActorIdToProto(compiler, reply->Record.AddInfo()->MutableOwner());
            }

            if (i + 1 == replicas.size() && lastReplicaDelay) {
                Runtime.SimulateSleep(lastReplicaDelay);
            }
            Runtime.Send(new IEventHandle(lookup, replica, reply.Release(), 0, request->Cookie));
        }
    }

    void ReplyToValidation(const IEventHandle& request, Ydb::StatusIds::StatusCode status) {
        auto reply = MakeHolder<TResponse>();
        reply->Record.SetStatus(status);
        if (status == Ydb::StatusIds::SUCCESS) {
            reply->Record.MutableResult();
        }
        Runtime.Send(new IEventHandle(Validator, request.GetRecipientRewrite(), reply.Release(), 0, request.Cookie));
    }

    void CheckSuccess() {
        const auto result = Runtime.GrabEdgeEvent<TResponse>(Edge, TDuration::Seconds(15));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS, result->Get()->Record.GetError());
    }

    NActors::TTestActorRuntime Runtime;
    TActorId Edge;
    TActorId Validator;
    TActorId LocalCompiler;
    TActorId SchemeCache;
    TActorId BoardProxy;
};

void CheckSingleBoardReplicaFallback(bool silentReplicas) {
    TValidationTest test(2, "/Root/serverless");
    const auto compiler = test.RegisterCompiler(1);
    const TString computeDatabase = "/Root/compute";
    const auto primary = test.ResolveDiscovery(computeDatabase);
    test.ReplyFromBoardReplicas(primary, {{compiler}, {}, {}}, silentReplicas);

    const auto fallback = test.ResolveDiscovery(computeDatabase);
    UNIT_ASSERT_UNEQUAL(fallback, primary);
    test.ReplyFromBoardReplicas(fallback, {{compiler}, {}, {}}, silentReplicas);

    const auto request = test.Runtime.GrabEdgeEvent<TRequest>(compiler, TDuration::Seconds(2));
    UNIT_ASSERT(request);
    UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetExpectedComputeDatabase(), computeDatabase);
    test.ReplyToValidation(*request, Ydb::StatusIds::SUCCESS);
    test.CheckSuccess();
}

Y_UNIT_TEST_SUITE(ColumnExpressionValidation) {
    Y_UNIT_TEST(UsesCallerDeadlineAndCancelsOutstandingRequest) {
        const auto timeout = TDuration::Seconds(2);
        TValidationTest test(1, "/Root", timeout);
        const auto deadline = test.Runtime.GetCurrentTime() + timeout;

        const auto request = test.Runtime.GrabEdgeEvent<TRequest>(test.LocalCompiler, timeout);
        UNIT_ASSERT(request);
        UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetDeadlineMicros(), deadline.MicroSeconds());

        const auto result = test.Runtime.GrabEdgeEvent<TResponse>(test.Edge, timeout + TDuration::Seconds(1));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(test.Runtime.GetCurrentTime(), deadline);

        const auto cancel = test.Runtime.GrabEdgeEvent<TCancel>(test.LocalCompiler, TDuration::Seconds(1));
        UNIT_ASSERT(cancel);
        UNIT_ASSERT_VALUES_EQUAL(cancel->Cookie, request->Cookie);
    }

    Y_UNIT_TEST(UsesSingleBoardReplicaAfterLookupFails) {
        CheckSingleBoardReplicaFallback(/*silentReplicas=*/false);
    }

    Y_UNIT_TEST(UsesSingleBoardReplicaAfterLookupTimeout) {
        CheckSingleBoardReplicaFallback(/*silentReplicas=*/true);
    }

    Y_UNIT_TEST(CollectsSlowerBoardRepliesBeforeWaitingOnStalledCandidates) {
        constexpr ui32 stalledNodes = 6;
        TValidationTest test(stalledNodes + 2, "/Root/serverless");
        TVector<TActorId> stalled;
        for (ui32 node = 1; node <= stalledNodes; ++node) {
            stalled.push_back(test.RegisterCompiler(node));
        }
        const auto healthy = test.RegisterCompiler(stalledNodes + 1);
        const TString computeDatabase = "/Root/compute";
        test.ReplyFromBoardReplicas(test.ResolveDiscovery(computeDatabase), {stalled, stalled, {healthy}},
            /*silentEmptyReplicas=*/false, TDuration::MilliSeconds(100));

        const auto request = test.Runtime.GrabEdgeEvent<TRequest>(healthy, TDuration::Seconds(60));
        UNIT_ASSERT_C(request, "Stalled candidates kept the validator from reaching the healthy compiler");
        UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetExpectedComputeDatabase(), computeDatabase);
        test.ReplyToValidation(*request, Ydb::StatusIds::SUCCESS);
        test.CheckSuccess();
    }

    Y_UNIT_TEST(RetriesPartialBoardLookupWhenCandidatesStall) {
        constexpr ui32 stalledNodes = 6;
        TValidationTest test(stalledNodes + 2, "/Root/serverless");
        TVector<TActorId> stalled;
        for (ui32 node = 1; node <= stalledNodes; ++node) {
            stalled.push_back(test.RegisterCompiler(node));
        }
        const auto healthy = test.RegisterCompiler(stalledNodes + 1);
        const TVector<TVector<TActorId>> compilersByReplica{stalled, stalled, {healthy}};
        const TString computeDatabase = "/Root/compute";
        const auto replicaDelay = TDuration::Seconds(7);
        const auto firstLookup = test.ResolveDiscovery(computeDatabase);
        test.ReplyFromBoardReplicas(firstLookup, compilersByReplica, /*silentEmptyReplicas=*/false, replicaDelay);

        const auto retry = test.Runtime.GrabEdgeEvent<TEvStateStorage::TEvResolveBoard>(test.BoardProxy, TDuration::Seconds(55));
        UNIT_ASSERT_C(retry, "The partial snapshot exhausted the discovery budget");
        UNIT_ASSERT_UNEQUAL(firstLookup, retry->Sender);
        test.ReplyFromBoardReplicas(retry->Sender, compilersByReplica, /*silentEmptyReplicas=*/false, replicaDelay);

        const auto request = test.Runtime.GrabEdgeEvent<TRequest>(healthy, TDuration::Seconds(1));
        UNIT_ASSERT_C(request, "The wider board lookup missed the healthy compiler");
        UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetExpectedComputeDatabase(), computeDatabase);
        test.ReplyToValidation(*request, Ydb::StatusIds::SUCCESS);
        test.CheckSuccess();
    }

    Y_UNIT_TEST(ValidationRequestOmitsLiteralDefaults) {
        NKikimrSchemeOp::TTableDescription schema;
        auto& literal = *schema.AddColumns();
        literal.SetName("value");
        literal.SetType("String");
        literal.MutableDefaultFromLiteral()->mutable_value()->set_bytes_value(TString(256 * 1024, 'x'));

        auto& column = *schema.AddColumns();
        column.SetName("generated");
        column.SetType("Uint64");
        column.MutableDefaultFromExpression()->SetExprText("Length(value)");

        TRequest request(schema);
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetInput().ColumnsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetInput().GetColumns(0).GetType(), "String");
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetInput().GetColumns(1).GetExpression().GetSql().GetText(), "Length(value)");
        UNIT_ASSERT(request.Record.ByteSizeLong() < 1024);
    }

    Y_UNIT_TEST(RetriesLocalAfterDiscoveryTimeout) {
        TValidationTest test;
        const auto lookup = test.StartDiscovery();
        const auto retry = test.Runtime.GrabEdgeEvent<TRequest>(test.LocalCompiler, TDuration::Seconds(20));
        UNIT_ASSERT_C(retry, "Discovery exhausted the time for a local retry");

        NActors::TBlockEvents<TNavigate> lateDiscovery(test.Runtime, [&](const auto& ev) { return ev->Sender == test.Validator; });
        test.ReplyToDiscovery(lookup, {});
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT(lateDiscovery.empty());

        test.ReplyToValidation(*retry, Ydb::StatusIds::SUCCESS);
        test.CheckSuccess();
    }

    Y_UNIT_TEST(LeavesTimeForAllCandidates) {
        constexpr ui32 remoteNodes = 7;
        TValidationTest test(remoteNodes + 1);
        TVector<TActorId> compilers;
        for (ui32 node = 1; node <= remoteNodes; ++node) {
            compilers.push_back(test.RegisterCompiler(node));
        }
        const auto lookup = test.StartDiscovery();

        NActors::TBlockEvents<TRequest> requests(test.Runtime, [&](const auto& ev) { return ev->Sender == test.Validator; });
        NActors::TBlockEvents<TResponse> results(test.Runtime, [&](const auto& ev) { return ev->GetRecipientRewrite() == test.Edge; });
        test.ReplyToDiscovery(lookup, compilers);

        test.Runtime.WaitFor("all candidates tried or validation timed out", [&] {
            return requests.size() == remoteNodes || !results.empty();
        });
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), remoteNodes);

        THashSet<ui32> visitedNodes;
        for (const auto& request : requests) {
            visitedNodes.insert(request->GetRecipientRewrite().NodeId());
        }
        UNIT_ASSERT_VALUES_EQUAL(visitedNodes.size(), remoteNodes);

        results.Stop();
        test.ReplyToValidation(*requests.back(), Ydb::StatusIds::SUCCESS);
        test.CheckSuccess();
    }

    Y_UNIT_TEST(LeavesTimeForLocalRetryAfterStalledRemoteCandidates) {
        constexpr ui32 remoteNodes = 7;
        TValidationTest test(remoteNodes + 1, "//Root/");
        TVector<TActorId> compilers;
        for (ui32 node = 1; node <= remoteNodes; ++node) {
            compilers.push_back(test.RegisterCompiler(node));
        }
        const auto lookup = test.StartDiscovery();

        NActors::TBlockEvents<TRequest> requests(test.Runtime, [&](const auto& ev) { return ev->Sender == test.Validator; });
        NActors::TBlockEvents<TResponse> results(test.Runtime, [&](const auto& ev) { return ev->GetRecipientRewrite() == test.Edge; });

        test.ReplyToDiscovery(lookup, compilers);
        test.Runtime.WaitFor("local retry or validation timeout", [&] {
            return requests.size() > remoteNodes || !results.empty();
        });
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), remoteNodes + 1);
        UNIT_ASSERT_VALUES_EQUAL(requests.back()->GetRecipientRewrite().NodeId(), test.LocalCompiler.NodeId());
        UNIT_ASSERT_VALUES_EQUAL(requests.back()->Get()->Record.GetExpectedComputeDatabase(), "/Root");

        results.Stop();
        test.ReplyToValidation(*requests.back(), Ydb::StatusIds::SUCCESS);
        test.CheckSuccess();
    }

    Y_UNIT_TEST(RetiresStalledFallbacksBeforeReachingHealthyCandidate) {
        constexpr ui32 candidateCount = 7;
        TValidationTest test(candidateCount + 1, "/Root/serverless");
        TVector<TActorId> compilers;
        for (ui32 node = 1; node <= candidateCount; ++node) {
            compilers.push_back(test.RegisterCompiler(node));
        }
        const auto lookup = test.ResolveDiscovery();

        TVector<TInstant> requestTimes;
        NActors::TBlockEvents<TRequest> requests(test.Runtime, [&](const auto& ev) {
            if (ev->Sender != test.Validator) {
                return false;
            }
            requestTimes.push_back(test.Runtime.GetCurrentTime());
            return true;
        });
        NActors::TBlockEvents<TCancel> cancellations(test.Runtime);
        NActors::TBlockEvents<TResponse> results(test.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == test.Edge;
        });
        test.ReplyToDiscovery(lookup, compilers);

        for (size_t count = 1; count <= candidateCount; ++count) {
            const auto retiredCount = count > 1 ? count - 2 : 0;
            test.Runtime.WaitFor("next candidate and retirement of the previous fallback", [&] {
                return (requests.size() >= count && cancellations.size() >= retiredCount) || !results.empty();
            }, TDuration::Seconds(15));
            UNIT_ASSERT(results.empty());
            UNIT_ASSERT_VALUES_EQUAL(requests.size(), count);
            UNIT_ASSERT_VALUES_EQUAL(cancellations.size(), retiredCount);
            UNIT_ASSERT(requests.size() - cancellations.size() <= 2);

            const auto deadline = TInstant::MicroSeconds(requests.back()->Get()->Record.GetDeadlineMicros());
            const auto overallDeadline = TInstant::MicroSeconds(requests.front()->Get()->Record.GetDeadlineMicros());
            if (count > 1) {
                const auto remainingCandidates = candidateCount - count + 1;
                const auto candidateWait = Min(TDuration::Seconds(10),
                    (overallDeadline - requestTimes.back()) / remainingCandidates);
                UNIT_ASSERT(deadline <= requestTimes.back() + candidateWait);
                UNIT_ASSERT(deadline <= overallDeadline);
                UNIT_ASSERT(deadline > requestTimes.back());
            }
            if (retiredCount) {
                const auto& cancel = cancellations.back();
                const auto& retired = requests[count - 2];
                UNIT_ASSERT_VALUES_EQUAL(cancel->Cookie, retired->Cookie);
                UNIT_ASSERT_VALUES_EQUAL(cancel->GetRecipientRewrite().NodeId(), retired->GetRecipientRewrite().NodeId());
                UNIT_ASSERT_VALUES_EQUAL(NActors::ActorIdFromProto(cancel->Get()->Record.GetOwner()), test.Edge);
            }

            if (count == 3) {
                // Cancellation wins once a fallback is retired, even if its response was already in flight.
                const auto& retired = requests[1];
                test.ReplyToValidation(*retired, Ydb::StatusIds::SUCCESS);
                test.Runtime.Send(new IEventHandle(test.Validator, {}, new TEvents::TEvWakeup(retired->Cookie)));
                test.Runtime.Send(new IEventHandle(test.Validator, {}, new TEvents::TEvUndelivered(
                    TRequest::EventType, TEvents::TEvUndelivered::ReasonActorUnknown), 0, retired->Cookie));
                test.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
                UNIT_ASSERT(results.empty());
                UNIT_ASSERT_VALUES_EQUAL(requests.size(), count);
            }
        }

        THashSet<ui32> visitedNodes;
        for (const auto& request : requests) {
            visitedNodes.insert(request->GetRecipientRewrite().NodeId());
        }
        UNIT_ASSERT_VALUES_EQUAL(visitedNodes.size(), candidateCount);

        results.Stop();
        test.ReplyToValidation(*requests.back(), Ydb::StatusIds::SUCCESS);
        test.CheckSuccess();
        test.Runtime.WaitFor("terminal cancellation of the primary", [&] {
            return cancellations.size() == candidateCount - 1;
        }, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(cancellations.back()->Cookie, requests.front()->Cookie);
    }

    Y_UNIT_TEST(RetiresLastFallbackBeforeDiscoveryAndAcceptsLatePrimarySuccess) {
        TValidationTest test(4, "/Root/serverless");
        const TVector<TActorId> compilers{test.RegisterCompiler(1), test.RegisterCompiler(2), test.RegisterCompiler(3)};
        const auto lookup = test.ResolveDiscovery();
        NActors::TBlockEvents<TRequest> requests(test.Runtime, [&](const auto& ev) { return ev->Sender == test.Validator; });
        NActors::TBlockEvents<TCancel> cancellations(test.Runtime);
        test.ReplyToDiscovery(lookup, compilers);

        const auto discovery = test.Runtime.GrabEdgeEvent<TNavigate>(test.SchemeCache, TDuration::Seconds(40));
        UNIT_ASSERT(discovery);
        test.Runtime.WaitFor("retirement of both fallbacks", [&] { return cancellations.size() == 2; }, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 3);
        for (size_t i = 0; i < cancellations.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(cancellations[i]->Cookie, requests[i + 1]->Cookie);
        }

        test.ReplyToValidation(*requests.front(), Ydb::StatusIds::SUCCESS);
        test.CheckSuccess();
    }

    Y_UNIT_TEST(RetriesRecoveredLocalCompilerAfterPrimaryFailsDuringFallback) {
        TValidationTest test(3);
        const auto primary = test.Runtime.GrabEdgeEvent<TRequest>(test.LocalCompiler);
        const auto overallDeadline = primary->Get()->Record.GetDeadlineMicros();
        const auto lookup = test.ResolveDiscovery();
        const TVector<TActorId> compilers{test.RegisterCompiler(1), test.RegisterCompiler(2)};
        NActors::TBlockEvents<TRequest> requests(test.Runtime, [&](const auto& ev) { return ev->Sender == test.Validator; });
        test.ReplyToDiscovery(lookup, compilers);

        test.Runtime.WaitFor("first remote fallback", [&] { return requests.size() == 1; }, TDuration::Seconds(1));
        UNIT_ASSERT(requests.front()->Get()->Record.GetDeadlineMicros() < overallDeadline);
        test.ReplyToValidation(*primary, Ydb::StatusIds::UNAVAILABLE);
        test.ReplyToValidation(*requests.front(), Ydb::StatusIds::OVERLOADED);

        test.Runtime.WaitFor("new primary after retryable replies", [&] { return requests.size() == 2; }, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(requests.back()->Get()->Record.GetDeadlineMicros(), overallDeadline);
        test.Runtime.Send(new IEventHandle(test.Validator, {}, new TEvents::TEvWakeup(requests.front()->Cookie)));
        test.Runtime.Send(new IEventHandle(test.Validator, {}, new TEvents::TEvUndelivered(
            TRequest::EventType, TEvents::TEvUndelivered::ReasonActorUnknown), 0, requests.front()->Cookie));
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 2);

        requests.Stop();
        test.ReplyToValidation(*requests.back(), Ydb::StatusIds::UNAVAILABLE);
        const auto localRetry = test.Runtime.GrabEdgeEvent<TRequest>(test.LocalCompiler, TDuration::Seconds(1));
        UNIT_ASSERT(localRetry);
        UNIT_ASSERT_VALUES_EQUAL(localRetry->Get()->Record.GetDeadlineMicros(), overallDeadline);
        test.ReplyToValidation(*localRetry, Ydb::StatusIds::SUCCESS);
        test.CheckSuccess();
    }

    Y_UNIT_TEST(CancelsOutstandingAttemptAfterLateSuccess) {
        TValidationTest test(3);
        const TVector<TActorId> compilers{test.RegisterCompiler(1), test.RegisterCompiler(2)};
        const auto lookup = test.StartDiscovery();

        NActors::TBlockEvents<TRequest> requests(test.Runtime, [&](const auto& ev) { return ev->Sender == test.Validator; });
        NActors::TBlockEvents<TCancel> cancellations(test.Runtime);

        test.ReplyToDiscovery(lookup, compilers);
        test.Runtime.WaitFor("second remote attempt", [&] { return requests.size() == 2; });
        test.ReplyToValidation(*requests.front(), Ydb::StatusIds::SUCCESS);
        test.CheckSuccess();

        test.Runtime.WaitFor("cancellation of the losing attempt", [&] { return !cancellations.empty(); });
        const auto& cancel = cancellations.front();
        UNIT_ASSERT_VALUES_EQUAL(cancel->Sender, test.Validator);
        UNIT_ASSERT_VALUES_EQUAL(cancel->Cookie, requests.back()->Cookie);
        UNIT_ASSERT_VALUES_EQUAL(cancel->GetRecipientRewrite().NodeId(), requests.back()->GetRecipientRewrite().NodeId());
        UNIT_ASSERT_VALUES_EQUAL(NActors::ActorIdFromProto(cancel->Get()->Record.GetOwner()), test.Edge);
    }
}

} // namespace
} // namespace NKikimr::NKqp
