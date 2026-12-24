#include <ydb/core/kqp/common/column_expression_validation/client.h>

#include <ydb/core/discovery/discovery.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/ydb_convert/table_description.h>

#include <library/cpp/testing/unittest/registar.h>

#include <functional>

namespace NKikimr::NKqp {
namespace {

using namespace NActors;
using TClient = TColumnExpressionValidationClient;
using TRequest = NPrivateEvents::TEvValidateColumnExpressionsRequest;
using TResponse = NPrivateEvents::TEvValidateColumnExpressionsResponse;
using TEvNavigate = TEvTxProxySchemeCache::TEvNavigateKeySet;
using Ydb::StatusIds;

struct TEvRun : TEventLocal<TEvRun, EventSpaceBegin(TEvents::ES_PRIVATE)> {
    explicit TEvRun(std::function<void(const TActorContext&)> run)
        : Run(std::move(run))
    {}

    std::function<void(const TActorContext&)> Run;
};

class TOwner : public TActor<TOwner> {
public:
    TOwner()
        : TActor(&TOwner::StateWork)
    {}

    STFUNC(StateWork) {
        if (ev->GetTypeRewrite() == TEvRun::EventType) {
            ev->Get<TEvRun>()->Run(TActivationContext::AsActorContext());
            Send(ev->Sender, new TEvents::TEvWakeup());
        }
    }
};

void AddDefaultColumn(NKikimrSchemeOp::TTableDescription& schema) {
    auto& column = *schema.AddColumns();
    column.SetName("v");
    column.SetType("Uint64");
    auto& expression = *column.MutableDefaultFromExpression();
    expression.SetWritable(true);
    expression.SetStored(true);
    expression.SetExprText("RandomNumber(1)");
}

THolder<TResponse> MakeDefaultValidationSuccess() {
    auto response = MakeHolder<TResponse>();
    response->Record.SetStatus(StatusIds::SUCCESS);
    auto& column = *response->Record.MutableResult()->AddColumns();
    column.SetName("v");
    column.MutableDefaultFromExpression();
    return response;
}

class TFixture {
public:
    TFixture()
        : Runtime(2)
    {
        TAppPrepare app(TAppPrepare::TLightweightTag{});
        app.AddDomain(TDomainsInfo::TDomain::ConstructEmptyDomain("Root").Release());
        Runtime.Initialize(app.Unwrap());
        Edge = Runtime.AllocateEdgeActor();
        SchemeCache = Runtime.AllocateEdgeActor();
        LocalCompiler = Runtime.AllocateEdgeActor();
        RemoteCompiler = Runtime.AllocateEdgeActor(1);
        Owner = Runtime.Register(new TOwner);
        Runtime.RegisterService(MakeSchemeCacheID(), SchemeCache);
        Runtime.RegisterService(LocalService(), LocalCompiler);
        Runtime.RegisterService(RemoteService(), RemoteCompiler, 1);
        Deadline = Runtime.GetCurrentTime() + TDuration::Minutes(1);
    }

    TActorId LocalService() {
        return MakeKqpCompileServiceID(Runtime.GetNodeId());
    }

    TActorId RemoteService() {
        return MakeKqpColumnExpressionValidationID(Runtime.GetNodeId(1));
    }

    TClient::TStep Run(const std::function<TClient::TStep(const TActorContext&)>& action) {
        TClient::TStep result;
        Runtime.Send(Owner, Edge, new TEvRun([&](const auto& ctx) { result = action(ctx); }));
        UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvents::TEvWakeup>(Edge, TDuration::Seconds(5)));
        return result;
    }

    TClient::TStep Begin(ui64 cookie, const TString& database = "/Root", TClient::ERouteMode mode = TClient::ERouteMode::PreferLocal,
        const THashSet<TString>* targets = nullptr)
    {
        NKikimrSchemeOp::TTableDescription schema;
        AddDefaultColumn(schema);
        return Run([&](const auto& ctx) { return Client.Begin(ctx, {database, Deadline, cookie, mode}, schema, targets); });
    }

    TClient::TStep Dispatch() {
        return Run([&](const auto& ctx) { return Client.Dispatch(ctx); });
    }

    TClient::TStep Timeout(ui64 cookie) {
        return Run([&](const auto& ctx) { return Client.OnTimeout(ctx, cookie); });
    }

    void Stop() {
        Run([&](const auto& ctx) {
            Client.Stop(ctx);
            return TClient::TPending{};
        });
    }

    TClient::TStep Deliver(const TActorId& sender, IEventBase* message, ui64 cookie = 0) {
        IEventHandle handle(Owner, sender, message, 0, cookie);
        return Run([&](const auto& ctx) { return Client.Handle(ctx, handle); });
    }

    TClient::TStep Respond(ui64 cookie) {
        return Deliver(LocalCompiler, MakeDefaultValidationSuccess().Release(), cookie);
    }

    TEvNavigate::TPtr GrabNavigation() {
        auto event = Runtime.GrabEdgeEvent<TEvNavigate>(SchemeCache, TDuration::Seconds(5));
        UNIT_ASSERT(event);
        return event;
    }

    TRequest::TPtr CheckRequest(TActorId service, const TString& database, const TString& compute, ui64 cookie, ui32 defaults = 1) {
        auto event = Runtime.GrabEdgeEvent<TRequest>(LocalCompiler, TDuration::Seconds(5));
        UNIT_ASSERT(event);
        CheckRequest(*event, service, database, compute, cookie, defaults);
        return event;
    }

    void CheckRequest(IEventHandle& event, TActorId service, const TString& database, const TString& compute, ui64 cookie, ui32 defaults) {
        UNIT_ASSERT_VALUES_EQUAL(event.Sender, Owner);
        UNIT_ASSERT_VALUES_EQUAL(event.Recipient, service);
        UNIT_ASSERT_VALUES_EQUAL(event.Cookie, cookie);
        UNIT_ASSERT(event.Flags & IEventHandle::FlagTrackDelivery);
        const auto& request = event.Get<TRequest>()->Record;
        UNIT_ASSERT_VALUES_EQUAL(request.GetLogicalDatabase(), database);
        UNIT_ASSERT_VALUES_EQUAL(request.GetExpectedComputeDatabase(), compute);
        UNIT_ASSERT_VALUES_EQUAL(request.GetDeadlineMicros(), Deadline.MicroSeconds());
        UNIT_ASSERT_VALUES_EQUAL(request.GetInput().ArbitraryDefaultsSize(), defaults);
    }

    TTestActorRuntime Runtime;
    TClient Client;
    TActorId Edge;
    TActorId Owner;
    TActorId SchemeCache;
    TActorId LocalCompiler;
    TActorId RemoteCompiler;
    TInstant Deadline;
};

template <class T>
void CheckStep(const TClient::TStep& step) {
    UNIT_ASSERT(std::holds_alternative<T>(step));
}

void CheckFailure(const TClient::TStep& step, TClient::EFailure reason, StatusIds::StatusCode status) {
    const auto& failure = std::get<TClient::TFailure>(step);
    UNIT_ASSERT(failure.Kind == reason);
    UNIT_ASSERT_VALUES_EQUAL(failure.Status, status);
}

} // namespace

Y_UNIT_TEST_SUITE(ColumnExpressionValidationClient) {
    Y_UNIT_TEST(DirectLocalDispatchOwnsRequestAndPreservesFilter) {
        TFixture fixture;
        THashSet<TString> filter = {"v"};
        CheckStep<TClient::TReadyToSend>(fixture.Begin(41, "/Root", TClient::ERouteMode::PreferLocal, &filter));
        filter.clear();

        fixture.Dispatch();
        fixture.Dispatch();
        const auto event = fixture.CheckRequest(fixture.LocalService(), "/Root", "/Root", 41);
        auto queued = fixture.Runtime.CaptureEvents();
        for (const auto& message : queued) {
            UNIT_ASSERT_VALUES_UNEQUAL(message->Type, TRequest::EventType);
        }
        fixture.Runtime.PushEventsFront(queued);
        const auto& definition = event->Get()->Record.GetInput().GetArbitraryDefaults(0).GetDefaultFromExpression();
        UNIT_ASSERT_VALUES_EQUAL(definition.GetExprText(), "RandomNumber(1)");
        UNIT_ASSERT(definition.GetWritable());
        UNIT_ASSERT(definition.GetStored());
        UNIT_ASSERT_VALUES_EQUAL(definition.DependencyColumnNamesSize(), 0);

        const auto outcome = fixture.Respond(41);
        const auto& success = std::get<TClient::TSuccess>(outcome);
        UNIT_ASSERT_VALUES_EQUAL(success.Cookie, 41u);
        UNIT_ASSERT(success.Route.Origin == TClient::ERouteOrigin::DirectLocal);
        UNIT_ASSERT(success.Route.IsLocal);
        UNIT_ASSERT_VALUES_EQUAL(success.Columns.ColumnsSize(), 1);
        const auto& column = success.Columns.GetColumns(0);
        UNIT_ASSERT_VALUES_EQUAL(column.GetName(), "v");
        UNIT_ASSERT(column.HasDefaultFromExpression());
        UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromExpression().ByteSizeLong(), 0u);
        UNIT_ASSERT(!fixture.Client.IsActive());

        CheckStep<TClient::TReadyToSend>(fixture.Begin(42, "/Root", TClient::ERouteMode::PreferLocal, &filter));
        fixture.Dispatch();
        fixture.CheckRequest(fixture.LocalService(), "/Root", "/Root", 42, 0);
    }

    Y_UNIT_TEST(CompactResultAppliesDependenciesByColumnName) {
        TFixture fixture;
        NKikimrSchemeOp::TTableDescription schema;
        auto& key = *schema.AddColumns();
        key.SetName("key");
        key.SetType("Uint64");
        key.SetNotNull(true);
        auto& generated = *schema.AddColumns();
        generated.SetName("derived");
        generated.SetType("Uint64");
        auto& expression = *generated.MutableDefaultFromExpression();
        expression.SetExprText("key + 1ul");
        expression.SetExprTextVersion(1);
        expression.SetStored(true);
        expression.SetWritable(false);
        expression.AddDependencyColumnNames("obsolete");
        AddDefaultColumn(schema);

        CheckStep<TClient::TReadyToSend>(fixture.Run([&](const auto& ctx) {
            return fixture.Client.Begin(ctx, {"/Root", fixture.Deadline, 1, TClient::ERouteMode::PreferLocal}, schema);
        }));
        fixture.Dispatch();
        const auto request = fixture.CheckRequest(fixture.LocalService(), "/Root", "/Root", 1);
        const auto& input = request->Get()->Record.GetInput();
        UNIT_ASSERT_VALUES_EQUAL(input.GeneratedSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(input.GetGenerated(0).GetName(), "derived");
        UNIT_ASSERT_VALUES_EQUAL(input.ContextColumnsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(input.GetContextColumns(0).GetName(), "key");

        auto response = MakeDefaultValidationSuccess();
        auto& validated = *response->Record.MutableResult()->AddColumns();
        validated.SetName("derived");
        validated.MutableDefaultFromExpression()->AddDependencyColumnNames("key");
        const auto outcome = fixture.Deliver(fixture.LocalCompiler, response.Release(), 1);
        const auto& success = std::get<TClient::TSuccess>(outcome);

        auto expected = schema;
        auto& expectedExpression = *expected.MutableColumns(1)->MutableDefaultFromExpression();
        expectedExpression.ClearDependencyColumnNames();
        expectedExpression.AddDependencyColumnNames("key");
        TString error;
        UNIT_ASSERT_C(ApplyColumnExpressionValidationResult(schema, success.Columns, error), error);
        UNIT_ASSERT_VALUES_EQUAL(schema.SerializeAsString(), expected.SerializeAsString());
    }

    Y_UNIT_TEST(DiscoveredRoutesKeepLogicalAndComputeDatabases) {
        using EMode = TClient::ERouteMode;
        using EOrigin = TClient::ERouteOrigin;
        struct TScenario {
            EMode Mode;
            EOrigin Origin;
            bool Local;
            TString Tenant;
            TString Compute;
            size_t NavigationPaths;
        };
        const TString database = "/Root/Tenant";
        const TScenario scenarios[] = {
            {EMode::PreferLocal, EOrigin::DiscoveredLocal, true, "/Root/Shared", "/Root/Shared", 2},
            {EMode::BoardOnly, EOrigin::Board, true, database, database, 1},
            {EMode::PreferLocal, EOrigin::Board, false, "/Root/Other", "/Root/Shared", 2},
        };
        for (const auto& scenario : scenarios) {
            TFixture fixture;
            fixture.Runtime.GetAppData().TenantName = scenario.Tenant;
            CheckStep<TClient::TPending>(fixture.Begin(1, database, scenario.Mode));
            const auto navigation = fixture.GrabNavigation();
            UNIT_ASSERT_VALUES_EQUAL(navigation->Get()->Request->ResultSet.size(), scenario.NavigationPaths);

            const auto compiler = scenario.Local ? fixture.LocalCompiler : fixture.RemoteCompiler;
            auto result = MakeHolder<TEvDiscovery::TEvDiscoveryData>();
            result->Database = scenario.Compute;
            if (scenario.Origin == EOrigin::DiscoveredLocal) {
                result->LocalNodeId = fixture.Runtime.GetNodeId();
            } else {
                result->InfoEntries[compiler] = {};
            }
            CheckStep<TClient::TReadyToSend>(fixture.Deliver(navigation->Sender, result.Release()));

            const auto service = scenario.Local ? fixture.LocalService() : fixture.RemoteService();
            if (scenario.Local) {
                fixture.Dispatch();
                fixture.CheckRequest(service, database, scenario.Compute, 1);
            } else {
                TBlockEvents<IEventHandle> forwards(fixture.Runtime, [](const auto& ev) {
                    return ev->Type == TRequest::EventType && ev->GetTypeRewrite() == TEvInterconnect::EvForward;
                });
                fixture.Dispatch();
                fixture.Runtime.WaitFor("remote validation request", [&] { return !forwards.empty(); }, TDuration::Seconds(5));
                fixture.CheckRequest(*forwards.front(), service, database, scenario.Compute, 1, 1);
            }

            const auto outcome = fixture.Deliver(compiler, MakeDefaultValidationSuccess().Release(), 1);
            const auto& success = std::get<TClient::TSuccess>(outcome);
            UNIT_ASSERT(success.Route.Origin == scenario.Origin);
            UNIT_ASSERT_VALUES_EQUAL(success.Route.IsLocal, scenario.Local);
        }
    }

    Y_UNIT_TEST(OversizedRemoteRequestIsRejectedWithoutSending) {
        TFixture fixture;
        const TString database = "/Root/Tenant";
        const auto start = fixture.Run([&](const auto& ctx) {
            NKikimrSchemeOp::TTableDescription schema;
            AddDefaultColumn(schema);
            auto& expression = *schema.MutableColumns(0)->MutableDefaultFromExpression();
            expression.SetExprText(TString(EventMaxByteSize, ' '));
            return fixture.Client.Begin(ctx, {database, fixture.Deadline, 1, TClient::ERouteMode::BoardOnly}, schema);
        });
        CheckStep<TClient::TPending>(start);
        const auto discoverer = fixture.GrabNavigation()->Sender;
        auto result = MakeHolder<TEvDiscovery::TEvDiscoveryData>();
        result->Database = database;
        result->InfoEntries[fixture.RemoteCompiler] = {};
        CheckStep<TClient::TReadyToSend>(fixture.Deliver(discoverer, result.Release()));

        bool requestSent = false;
        // Intercept attempts to send before the event reaches interconnect.
        auto previousFilter = fixture.Runtime.SetEventFilter([&](auto&, auto& event) {
            if (event->Type == TRequest::EventType) {
                requestSent = true;
                return true;
            }
            return false;
        });
        const auto step = fixture.Dispatch();
        fixture.Runtime.SetEventFilter(std::move(previousFilter));

        UNIT_ASSERT(!requestSent);
        CheckFailure(step, TClient::EFailure::RequestTooLarge, StatusIds::BAD_REQUEST);
        UNIT_ASSERT(!IsRetryableColumnExpressionValidationStatus(std::get<TClient::TFailure>(step).Status));
        UNIT_ASSERT(!fixture.Client.IsActive());
    }

    Y_UNIT_TEST(DiscoveryErrorsMapToYdbStatusesAndAreTerminal) {
        using TDiscoveryError = TEvDiscovery::TEvError;
        struct TScenario {
            TDiscoveryError::EStatus Error;
            StatusIds::StatusCode ExpectedStatus;
        };
        const TScenario scenarios[] = {
            {TDiscoveryError::DATABASE_NOT_EXIST, StatusIds::NOT_FOUND},
            {TDiscoveryError::ACCESS_DENIED, StatusIds::NOT_FOUND},
            {TDiscoveryError::KEY_PARSE_ERROR, StatusIds::BAD_REQUEST},
            {TDiscoveryError::RESOLVE_ERROR, StatusIds::UNAVAILABLE},
        };
        for (const auto& scenario : scenarios) {
            TFixture fixture;
            CheckStep<TClient::TPending>(fixture.Begin(1, "/Root/Tenant"));
            const auto discoverer = fixture.GrabNavigation()->Sender;

            const auto result = fixture.Deliver(discoverer, new TDiscoveryError(scenario.Error, "discovery failed"));
            CheckFailure(result, TClient::EFailure::DiscoveryError, scenario.ExpectedStatus);
            UNIT_ASSERT(!fixture.Client.IsActive());
        }
    }

    Y_UNIT_TEST(DiscoveryFailureAndEmptyBoardAreTerminal) {
        TFixture fixture;
        size_t sent = 0;
        auto observer = fixture.Runtime.AddObserver<TRequest>([&](const auto&) { ++sent; });
        CheckStep<TClient::TPending>(fixture.Begin(1, "/Root/Tenant"));
        const auto old = fixture.GrabNavigation()->Sender;
        const auto error = fixture.Deliver(old, new TEvDiscovery::TEvError(TEvDiscovery::TEvError::RESOLVE_ERROR, "board offline"));
        CheckFailure(error, TClient::EFailure::DiscoveryError, StatusIds::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(std::get<TClient::TFailure>(error).Message, "board offline");
        UNIT_ASSERT(!fixture.Client.IsActive());

        CheckStep<TClient::TPending>(fixture.Begin(2, "/Root/Tenant"));
        const auto current = fixture.GrabNavigation()->Sender;
        CheckStep<TClient::TPending>(fixture.Deliver(old, new TEvDiscovery::TEvDiscoveryData()));
        UNIT_ASSERT(fixture.Client.IsActive());
        const auto emptyBoard = fixture.Deliver(current, new TEvDiscovery::TEvDiscoveryData());
        CheckFailure(emptyBoard, TClient::EFailure::EmptyBoard, StatusIds::UNAVAILABLE);
        UNIT_ASSERT(!std::get<TClient::TFailure>(emptyBoard).GetErrorMessage().empty());
        UNIT_ASSERT(!fixture.Client.IsActive());
        UNIT_ASSERT_VALUES_EQUAL(sent, 0u);
    }

    Y_UNIT_TEST(OnlyMatchingValidationEventsConsumeAnAttempt) {
        TFixture fixture;
        fixture.Begin(1);
        fixture.Dispatch();
        fixture.CheckRequest(fixture.LocalService(), "/Root", "/Root", 1);

        const auto wrongType = fixture.Deliver(fixture.LocalCompiler,
            new TEvents::TEvUndelivered(TEvNavigate::EventType, TEvents::TEvUndelivered::ReasonActorUnknown), 1);
        CheckStep<TClient::TNotHandled>(wrongType);
        CheckStep<TClient::TPending>(fixture.Respond(2));
        CheckStep<TClient::TPending>(fixture.Deliver(fixture.RemoteCompiler, new TResponse, 1));
        UNIT_ASSERT(fixture.Client.IsActive());
        CheckFailure(fixture.Deliver(fixture.LocalService(),
            new TEvents::TEvUndelivered(TRequest::EventType, TEvents::TEvUndelivered::ReasonActorUnknown), 1),
            TClient::EFailure::Undelivered, StatusIds::UNAVAILABLE);
        CheckStep<TClient::TPending>(fixture.Respond(1));

        fixture.Begin(2);
        fixture.Dispatch();
        fixture.CheckRequest(fixture.LocalService(), "/Root", "/Root", 2);
        CheckStep<TClient::TPending>(fixture.Timeout(1));
        CheckStep<TClient::TPending>(fixture.Respond(1));
        CheckStep<TClient::TPending>(fixture.Deliver(fixture.LocalService(),
            new TEvents::TEvUndelivered(TRequest::EventType, TEvents::TEvUndelivered::ReasonActorUnknown), 1));
        UNIT_ASSERT(fixture.Client.IsActive());
        CheckStep<TClient::TSuccess>(fixture.Respond(2));
        UNIT_ASSERT(!fixture.Client.IsActive());

        fixture.Begin(3);
        fixture.Dispatch();
        fixture.CheckRequest(fixture.LocalService(), "/Root", "/Root", 3);
        auto missingResult = MakeHolder<TResponse>();
        missingResult->Record.SetStatus(StatusIds::SUCCESS);
        CheckFailure(fixture.Deliver(fixture.LocalCompiler, missingResult.Release(), 3), TClient::EFailure::MissingResult, StatusIds::UNAVAILABLE);
        CheckStep<TClient::TPending>(fixture.Respond(3));
    }

    Y_UNIT_TEST(ExpirationAndLateSuccessAreDifferentFailures) {
        TFixture fixture;
        fixture.Begin(1);
        fixture.Dispatch();
        fixture.CheckRequest(fixture.LocalService(), "/Root", "/Root", 1);
        fixture.Runtime.UpdateCurrentTime(fixture.Deadline);

        CheckFailure(fixture.Respond(1), TClient::EFailure::LateSuccess, StatusIds::UNAVAILABLE);
        CheckStep<TClient::TPending>(fixture.Timeout(1));
        CheckFailure(fixture.Begin(2), TClient::EFailure::Expired, StatusIds::TIMEOUT);

        fixture.Deadline += TDuration::Minutes(1);
        fixture.Begin(3);
        fixture.Runtime.UpdateCurrentTime(fixture.Deadline);
        CheckFailure(fixture.Dispatch(), TClient::EFailure::Expired, StatusIds::TIMEOUT);

        fixture.Deadline += TDuration::Minutes(1);
        fixture.Begin(4);
        fixture.Dispatch();
        fixture.CheckRequest(fixture.LocalService(), "/Root", "/Root", 4);
        fixture.Runtime.UpdateCurrentTime(fixture.Deadline);
        CheckFailure(fixture.Timeout(4), TClient::EFailure::Expired, StatusIds::TIMEOUT);
        CheckStep<TClient::TPending>(fixture.Respond(4));

        fixture.Deadline += TDuration::Minutes(1);
        fixture.Begin(5);
        CheckFailure(fixture.Timeout(5), TClient::EFailure::Expired, StatusIds::TIMEOUT);
    }

    Y_UNIT_TEST(KqpFailureKeepsStatusAndNestedIssuesAtDeadline) {
        TFixture fixture;
        fixture.Begin(1);
        fixture.Dispatch();
        fixture.CheckRequest(fixture.LocalService(), "/Root", "/Root", 1);
        fixture.Runtime.UpdateCurrentTime(fixture.Deadline);
        auto response = MakeHolder<TResponse>();
        response->Record.SetStatus(StatusIds::BAD_REQUEST);
        auto* issue = response->Record.AddIssues();
        issue->set_message("parent");
        issue->add_issues()->set_message("child");

        const auto step = fixture.Deliver(fixture.LocalCompiler, response.Release(), 1);

        CheckFailure(step, TClient::EFailure::KqpError, StatusIds::BAD_REQUEST);
        const auto& failure = std::get<TClient::TFailure>(step);
        UNIT_ASSERT(failure.DeadlineExpired);
        UNIT_ASSERT_STRING_CONTAINS(failure.GetErrorMessage(), "parent");
        UNIT_ASSERT_STRING_CONTAINS(failure.GetErrorMessage(), "child");
    }

    Y_UNIT_TEST(StopTerminatesDiscoveryAndInvalidatesReplies) {
        TFixture fixture;
        fixture.Begin(1, "/Root/Tenant");
        const auto discoverer = fixture.GrabNavigation()->Sender;

        fixture.Stop();
        fixture.Stop();

        fixture.Runtime.WaitFor("discoverer stopped", [&] { return !fixture.Runtime.FindActor(discoverer); }, TDuration::Seconds(5));
        UNIT_ASSERT(!fixture.Client.IsActive());
        CheckStep<TClient::TPending>(fixture.Deliver(discoverer, new TEvDiscovery::TEvDiscoveryData()));
        fixture.Begin(2);
        fixture.Dispatch();
        fixture.CheckRequest(fixture.LocalService(), "/Root", "/Root", 2);
        fixture.Stop();
        CheckStep<TClient::TPending>(fixture.Respond(2));
    }
}

} // namespace NKikimr::NKqp
