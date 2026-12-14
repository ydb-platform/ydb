#include <ydb/core/base/iam_delegation.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/security/iam_delegation/iam_actor_base.h>
#include <ydb/core/security/iam_delegation/iam_delegation_service.h>
#include <ydb/core/security/token_manager/token_manager.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/ycloud/api/operation_service.h>
#include <ydb/library/ycloud/api/service_control_service.h>

#include <library/cpp/testing/common/scope.h>
#include <library/cpp/testing/unittest/registar.h>

#include <google/protobuf/empty.pb.h>
#include <google/rpc/error_details.pb.h>

#include <algorithm>
#include <deque>
#include <optional>

namespace NKikimr::NIamDelegation {
namespace {

using namespace NActors;
using TTokenStatus = TEvTokenManager::TStatus;
using TControl = NCloud::TEvServiceControlService;
using TOperation = NCloud::TEvOperationService;

google::rpc::Status AbsentReferenceError() {
    google::rpc::Status absent;
    absent.set_code(grpc::StatusCode::NOT_FOUND);
    google::rpc::PreconditionFailure failure;
    failure.add_violations()->set_type("DELEGATION_REFERENCE_NOT_FOUND");
    absent.add_details()->PackFrom(failure);
    return absent;
}

struct TFixture {
    class TRecipient : public TActor<TRecipient> {
    public:
        TRecipient()
            : TActor(&TRecipient::StateWork)
        {}

        STFUNC(StateWork) {
            Y_UNUSED(ev);
        }
    };

    std::optional<NStructuredLog::TStructuredMessage> FailureLog;

    struct TRuntime : TTestActorRuntimeBase {
        TRuntime() {
            InitNodes();
            AppendToLogSettings(NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX,
                NKikimrServices::EServiceKikimr_Name<NLog::EComponent>);
            SetScheduledEventFilter([](auto&, auto&, auto, auto&) { return false; });
        }

        void AdvanceWithoutPublishing(TDuration delta) {
            const auto published = GetActorSystem(0)->Monotonic();
            AdvanceCurrentTime(delta);
            AtomicStore(GetRawNode(0)->ActorSystemMonotonic, published.MicroSeconds());
        }
    } Runtime;

    struct TResult {
        TDelegationResult Result;
        ui64 Cookie;
        TMonotonic Time;
    };

    const TMonotonic ProcessStart = TMonotonic::Now();
    TIamDelegationSettings Settings;
    TActorId Sender = Runtime.Register(new TRecipient());
    TActorId Manager = Runtime.AllocateEdgeActor();
    TActorId Service;
    ui32 Subscriptions = 0;
    TString SubscribedId;
    TActorId Subscriber;
    std::deque<TAutoPtr<IEventHandle>> Setups;
    std::deque<TAutoPtr<IEventHandle>> Revokes;
    std::deque<TAutoPtr<IEventHandle>> Polls;
    std::deque<TResult> Results;
    TVector<TMonotonic> PollTimes;
    TVector<TActorId> PoisonedClients;

    enum class ETokenManager {
        Present,
        Missing,
    };

    explicit TFixture(ETokenManager tokenManager = ETokenManager::Present) {
        Settings.Config.SetTokenServiceEndpoint("localhost:1");
        Settings.Config.SetServiceControlEndpoint("localhost:1");
        Settings.Config.SetEnableSsl(true);
        Settings.Config.SetServiceId("ydb");
        Settings.Config.SetMicroserviceId("data-plane");
        Settings.Config.SetResourceType("resource-manager.cloud");
        Settings.Config.SetSystemTokenName("delegation-system-account");
        if (tokenManager == ETokenManager::Present) {
            Runtime.RegisterService(MakeTokenManagerID(), Manager);
        }
        Runtime.SetObserverFunc([this](TAutoPtr<IEventHandle>& ev) {
            using EAction = TTestActorRuntimeBase::EEventAction;
            switch (ev->GetTypeRewrite()) {
                case TEvTokenManager::TEvSubscribeUpdateToken::EventType:
                    ++Subscriptions;
                    Subscriber = ev->Sender;
                    SubscribedId = ev->Get<TEvTokenManager::TEvSubscribeUpdateToken>()->Id;
                    return EAction::DROP;
                case TControl::TEvSetupDelegationRequest::EventType:
                    Setups.push_back(ev.Release());
                    return EAction::DROP;
                case TControl::TEvRevokeDelegationRequest::EventType:
                    Revokes.push_back(ev.Release());
                    return EAction::DROP;
                case TOperation::TEvGetOperationRequest::EventType:
                    PollTimes.push_back(Now());
                    Polls.push_back(ev.Release());
                    return EAction::DROP;
                case TEvIamDelegation::TEvSetupDelegationResult::EventType:
                    Results.push_back({ev->Get<TEvIamDelegation::TEvSetupDelegationResult>()->Result, ev->Cookie, Now()});
                    return EAction::DROP;
                case TEvIamDelegation::TEvRevokeDelegationResult::EventType:
                    Results.push_back({ev->Get<TEvIamDelegation::TEvRevokeDelegationResult>()->Result, ev->Cookie, Now()});
                    return EAction::DROP;
                case TEvents::TEvPoison::EventType:
                    if (ev->Sender == Service) {
                        PoisonedClients.push_back(ev->Recipient);
                    }
                    break;
            }
            return EAction::PROCESS;
        });
        Service = Runtime.Register(CreateIamDelegationService(Settings, Runtime.GetMonotonicTimeProvider()));
        Runtime.EnableScheduleForActor(Service);
        if (tokenManager == ETokenManager::Present) {
            Until([&] { return Subscriptions == 1; });
        } else {
            TDispatchOptions options;
            options.CustomFinalCondition = [] { return true; };
            Runtime.DispatchEvents(options);
        }
    }

    ~TFixture() {
        Runtime.SetObserverFunc(TTestActorRuntimeBase::DefaultObserverFunc);
    }

    void CaptureFailureLog() {
        Runtime.SetEventFilter([this](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NLog::TEvLog::EventType) {
                const auto& log = *event->Get<NLog::TEvLog>();
                if (log.Component == NKikimrServices::IAM_DELEGATION && log.Level.ToPrio() == NLog::EPrio::Warn
                    && log.Line == "IAM delegation failed" && log.StructuredMessage)
                {
                    FailureLog = *log.StructuredMessage;
                }
            }
            return TTestActorRuntimeBase::DefaultFilterFunc(runtime, event);
        });
    }

    TMonotonic Now() const {
        return Runtime.GetCurrentMonotonicTime();
    }

    void AssertTransportBudget(TMonotonic deadline, TDuration budget) const {
        UNIT_ASSERT_GE(deadline, ProcessStart + budget);
        UNIT_ASSERT_LE(deadline, TMonotonic::Now() + budget);
    }

    template<class TCondition>
    void Until(TCondition condition) {
        if (!condition()) {
            TDispatchOptions options;
            options.CustomFinalCondition = condition;
            options.FinalEvents.emplace_back([](IEventHandle&) { return false; });
            Runtime.DispatchEvents(options, TDuration::Minutes(5));
        }
        UNIT_ASSERT(condition());
    }

    void Update(TTokenStatus::ECode code = TTokenStatus::ECode::SUCCESS, const TString& token = "first-token",
            const TString& message = {}, const TString& id = "delegation-system-account")
    {
        Runtime.Send(new IEventHandle(Service, Manager, new TEvTokenManager::TEvUpdateToken(id, token, {code, message})));
    }

    static TDelegationSpec Spec() {
        return {.ServiceAccountId = "target-account", .CloudId = "cloud", .ReferrerId = "referrer"};
    }

    void Setup(ui64 cookie = 42) {
        Runtime.Send(new IEventHandle(Service, Sender, new TEvIamDelegation::TEvSetupDelegation(Spec(), "user-subject"), 0, cookie), 0, true);
    }

    void Revoke(ui64 cookie = 43) {
        Runtime.Send(new IEventHandle(Service, Sender, new TEvIamDelegation::TEvRevokeDelegation(Spec()), 0, cookie));
    }

    TAutoPtr<IEventHandle> Take(std::deque<TAutoPtr<IEventHandle>>& requests) {
        Until([&] { return !requests.empty(); });
        TAutoPtr<IEventHandle> result(requests.front().Release());
        requests.pop_front();
        return result;
    }

    template<class TResponse>
    void Reply(const IEventHandle& request, bool done = true, grpc::StatusCode code = grpc::StatusCode::OK,
            std::optional<ui64> cookie = {})
    {
        auto response = MakeHolder<TResponse>();
        response->Response.set_id("operation");
        response->Response.set_done(done);
        if (done && code == grpc::StatusCode::OK) {
            response->Response.mutable_response()->PackFrom(google::protobuf::Empty{});
        }
        response->Status.GRpcStatusCode = code;
        Runtime.Send(new IEventHandle(request.Sender, request.Recipient, response.Release(), 0, cookie.value_or(request.Cookie)));
    }

    template<class TResponse>
    void ReplyWithOperationError(const IEventHandle& request, const google::rpc::Status& error) {
        auto response = MakeHolder<TResponse>();
        response->Response.set_id("operation");
        response->Response.set_done(true);
        *response->Response.mutable_error() = error;
        Runtime.Send(new IEventHandle(request.Sender, request.Recipient, response.Release(), 0, request.Cookie));
    }

    TResult Result(Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS, ui64 cookie = 42) {
        Until([&] { return !Results.empty(); });
        auto result = std::move(Results.front());
        Results.pop_front();
        UNIT_ASSERT_VALUES_EQUAL_C(result.Result.Status, status, result.Result.Issues.ToOneLineString());
        UNIT_ASSERT_VALUES_EQUAL(result.Cookie, cookie);
        return result;
    }

    TMonotonic BeginPolling(const EDelegationAction action = EDelegationAction::Setup) {
        Update();
        if (action == EDelegationAction::Revoke) {
            Revoke();
            auto request = Take(Revokes);
            Reply<TControl::TEvRevokeDelegationResponse>(*request, false);
        } else {
            Setup();
            auto request = Take(Setups);
            Reply<TControl::TEvSetupDelegationResponse>(*request, false);
        }
        return Now() + TIamDelegationSettings::OperationPollTimeout;
    }

    void BeforeDeadline(TMonotonic deadline) {
        Runtime.SimulateSleep(deadline - Now() - TDuration::MicroSeconds(1));
        UNIT_ASSERT(Results.empty());
        UNIT_ASSERT(Now() < deadline);
    }

    void ExpectDeadline(TMonotonic deadline, ui64 cookie = 42) {
        const auto result = Result(Ydb::StatusIds::TIMEOUT, cookie);
        UNIT_ASSERT_VALUES_EQUAL(result.Time, deadline);
        UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), "polling deadline");
        for (const auto time : PollTimes) {
            UNIT_ASSERT(time < deadline);
        }
    }

    void Poison() {
        Runtime.Send(new IEventHandle(Service, Sender, new TEvents::TEvPoison()));
        const auto edge = Runtime.AllocateEdgeActor();
        Runtime.Send(new IEventHandle(Service, edge, new TEvIamDelegation::TEvSetupDelegation(Spec(), "user-subject"),
            IEventHandle::FlagTrackDelivery, 123));
        auto undelivered = Runtime.GrabEdgeEvent<TEvents::TEvUndelivered>(edge, TDuration::Seconds(1));
        UNIT_ASSERT(undelivered);
        UNIT_ASSERT_VALUES_EQUAL(undelivered->Cookie, 123u);
        Until([&] { return PoisonedClients.size() == 2; });
        UNIT_ASSERT(PoisonedClients[0] != PoisonedClients[1]);
    }
};

}

Y_UNIT_TEST_SUITE(IamDelegationActor) {
    Y_UNIT_TEST(DelegationResultRequiresExplicitSuccess) {
        const TDelegationResult initial;
        UNIT_ASSERT_VALUES_EQUAL(initial.Status, Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
        UNIT_ASSERT(!initial.IsSuccess());
        UNIT_ASSERT(initial.Outcome == EDelegationOperationOutcome::Failed);
        UNIT_ASSERT(initial.IamOperationId.empty());

        const auto success = TDelegationResult::Success("operation");
        UNIT_ASSERT_VALUES_EQUAL(success.Status, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(success.IsSuccess());
        UNIT_ASSERT(success.Outcome == EDelegationOperationOutcome::Succeeded);
        UNIT_ASSERT_VALUES_EQUAL(success.IamOperationId, "operation");
    }

    Y_UNIT_TEST(InvalidRequestsIdentifyTheMissingFields) {
        TFixture f;
        auto check = [&](TDelegationSpec spec, TString subject, const EDelegationAction action, TStringBuf fields) {
            IEventBase* request;
            if (action == EDelegationAction::Setup) {
                request = new TEvIamDelegation::TEvSetupDelegation(std::move(spec), std::move(subject));
            } else {
                request = new TEvIamDelegation::TEvRevokeDelegation(std::move(spec));
            }
            f.Runtime.Send(new IEventHandle(f.Service, f.Sender, request, 0, 42));
            const auto result = f.Result(Ydb::StatusIds::BAD_REQUEST).Result;
            UNIT_ASSERT(result.Outcome == EDelegationOperationOutcome::Failed);
            UNIT_ASSERT(result.IamOperationId.empty());
            UNIT_ASSERT_VALUES_EQUAL(result.Issues.Size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.Issues.begin()->GetMessage(), TStringBuilder() << "Missing IAM delegation fields:" << fields);
        };
        check({}, {}, EDelegationAction::Setup, " ServiceAccountId CloudId ReferrerId SubjectId");
        check({}, {}, EDelegationAction::Revoke, " ServiceAccountId CloudId ReferrerId");
        check(f.Spec(), {}, EDelegationAction::Setup, " SubjectId");
        auto spec = f.Spec();
        spec.CloudId.clear();
        check(spec, "user", EDelegationAction::Setup, " CloudId");
        UNIT_ASSERT(f.Setups.empty() && f.Revokes.empty());
    }

    Y_UNIT_TEST(SetupTimeoutLogsUnknownOutcomeWithoutOperationId) {
        TFixture f;
        f.CaptureFailureLog();
        f.Update();
        f.Setup();
        f.Take(f.Setups);
        f.Result(Ydb::StatusIds::TIMEOUT, 42);
        UNIT_ASSERT(f.FailureLog);
        UNIT_ASSERT_VALUES_EQUAL(f.FailureLog->GetValue<TString>("outcome").value(), "Unknown");
        UNIT_ASSERT(f.FailureLog->GetValue<TString>("operationId").value().empty());
    }

    Y_UNIT_TEST(RevokePollTimeoutLogsAcceptedOutcomeAndOperationId) {
        TFixture f;
        f.CaptureFailureLog();
        f.Update();
        f.Revoke();
        auto revoke = f.Take(f.Revokes);
        f.Reply<TControl::TEvRevokeDelegationResponse>(*revoke, false);
        f.Take(f.Polls);
        f.Result(Ydb::StatusIds::TIMEOUT, 43);
        UNIT_ASSERT(f.FailureLog);
        UNIT_ASSERT_VALUES_EQUAL(f.FailureLog->GetValue<TString>("outcome").value(), "Accepted");
        UNIT_ASSERT_VALUES_EQUAL(f.FailureLog->GetValue<TString>("operationId").value(), "operation");
    }

    Y_UNIT_TEST(PollTimeoutLogsLastTransientStatusAndDispatchedRetries) {
        TFixture f;
        f.CaptureFailureLog();
        const auto deadline = f.BeginPolling();
        f.Runtime.AdvanceCurrentTime(deadline - f.Now() - TDuration::Seconds(5));

        auto pending = f.Take(f.Polls);
        f.Reply<TOperation::TEvGetOperationResponse>(*pending, false);
        auto next = f.Take(f.Polls);
        f.Reply<TOperation::TEvGetOperationResponse>(*next, false, grpc::StatusCode::INTERNAL);
        auto retry = f.Take(f.Polls);
        f.Runtime.AdvanceCurrentTime(deadline - f.Now() - TDuration::MicroSeconds(1));
        f.Reply<TOperation::TEvGetOperationResponse>(*retry, false, grpc::StatusCode::UNAVAILABLE);

        const auto result = f.Result(Ydb::StatusIds::TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL(result.Time, deadline);
        UNIT_ASSERT(result.Result.Outcome == EDelegationOperationOutcome::Accepted);
        UNIT_ASSERT_VALUES_EQUAL(result.Result.IamOperationId, "operation");
        UNIT_ASSERT_VALUES_EQUAL(f.PollTimes.size(), 3u);
        UNIT_ASSERT(f.FailureLog);
        UNIT_ASSERT_VALUES_EQUAL(f.FailureLog->GetValue<TString>("lastTransientPollStatus").value(), "UNAVAILABLE");
        UNIT_ASSERT_VALUES_EQUAL(f.FailureLog->GetValue<ui64>("pollRetries").value(), 1u);
    }

    Y_UNIT_TEST(SubscribesOnceAndUsesConfiguredSystemIdentity) {
        TFixture f;
        f.Runtime.AdvanceCurrentTime(TDuration::Days(1));
        UNIT_ASSERT_VALUES_EQUAL(f.Subscriber, f.Service);
        UNIT_ASSERT_VALUES_EQUAL(f.SubscribedId, "delegation-system-account");
        f.Setup();
        f.Update(TTokenStatus::ECode::NOT_READY);
        f.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(f.Setups.empty());
        UNIT_ASSERT(f.Results.empty());
        f.Update(TTokenStatus::ECode::SUCCESS, "other-token", {}, "access-service-account");
        f.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(f.Setups.empty());
        f.Update();
        auto setup = f.Take(f.Setups);
        const auto& request = *setup->Get<TControl::TEvSetupDelegationRequest>();
        f.AssertTransportBudget(request.Deadline, TIamDelegationSettings::RequestTimeout + TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(request.Token, "first-token");
        UNIT_ASSERT_VALUES_EQUAL(request.Request.target_service_account_id(), "target-account");
        UNIT_ASSERT_VALUES_EQUAL(request.Request.on_behalf_of_subject_id(), "user-subject");
        f.Reply<TControl::TEvSetupDelegationResponse>(*setup);
        f.Result();
        f.Revoke();
        auto revoke = f.Take(f.Revokes);
        UNIT_ASSERT_VALUES_EQUAL(revoke->Get<TControl::TEvRevokeDelegationRequest>()->Token, "first-token");
        f.AssertTransportBudget(revoke->Get<TControl::TEvRevokeDelegationRequest>()->Deadline,
            TIamDelegationSettings::RequestTimeout + TDuration::Seconds(1));
        f.Reply<TControl::TEvRevokeDelegationResponse>(*revoke);
        f.Result(Ydb::StatusIds::SUCCESS, 43);
        UNIT_ASSERT_VALUES_EQUAL(f.Subscriptions, 1u);
    }

    Y_UNIT_TEST(CachedTokenNeedsNoCredentialTimeout) {
        TFixture f;
        f.Update();
        f.Setup();
        auto request = f.Take(f.Setups);
        const auto tokenDeadline = TInstant::MicroSeconds((f.Now() + TIamDelegationSettings::RequestTimeout).GetValue());
        for (const auto& item : f.Runtime.CaptureScheduledEvents()) {
            UNIT_ASSERT_C(item.Event->Recipient != f.Service || item.Deadline != tokenDeadline,
                "A ready token left a credential timer in the scheduler");
        }
        f.Reply<TControl::TEvSetupDelegationResponse>(*request);
        f.Result();
    }

    Y_UNIT_TEST(RotationIsUsedOnNextIndependentRequest) {
        TFixture f;
        f.Update();
        f.Setup();
        auto first = f.Take(f.Setups);
        f.Update(TTokenStatus::ECode::SUCCESS, "rotated-token");
        f.Reply<TControl::TEvSetupDelegationResponse>(*first, false, grpc::StatusCode::UNAVAILABLE);
        f.Result(Ydb::StatusIds::UNAVAILABLE);
        f.Setup(44);
        auto retry = f.Take(f.Setups);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get<TControl::TEvSetupDelegationRequest>()->Token, "rotated-token");
        UNIT_ASSERT(retry->Get<TControl::TEvSetupDelegationRequest>()->RequestId !=
            first->Get<TControl::TEvSetupDelegationRequest>()->RequestId);
        f.Reply<TControl::TEvSetupDelegationResponse>(*retry);
        f.Result(Ydb::StatusIds::SUCCESS, 44);
        UNIT_ASSERT_VALUES_EQUAL(f.Subscriptions, 1u);
    }

    Y_UNIT_TEST(ErrorInvalidatesCachedTokenUntilSuccess) {
        TFixture f;
        f.Update();
        f.Update(TTokenStatus::ECode::ERROR, "first-token", "refresh failed");
        f.Setup();
        auto error = f.Result(Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_STRING_CONTAINS(error.Result.Issues.ToOneLineString(), "system service account token is unavailable");
        UNIT_ASSERT(!error.Result.Issues.ToOneLineString().Contains("refresh failed"));
        UNIT_ASSERT(f.Setups.empty());
        f.Update(TTokenStatus::ECode::NOT_READY, "first-token");
        f.Setup(44);
        f.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(f.Setups.empty());
        f.Update(TTokenStatus::ECode::SUCCESS, "recovered-token");
        auto setup = f.Take(f.Setups);
        UNIT_ASSERT_VALUES_EQUAL(setup->Get<TControl::TEvSetupDelegationRequest>()->Token, "recovered-token");
        f.Reply<TControl::TEvSetupDelegationResponse>(*setup);
        f.Result(Ydb::StatusIds::SUCCESS, 44);
        UNIT_ASSERT_VALUES_EQUAL(f.Subscriptions, 1u);
    }

    Y_UNIT_TEST(EmptySystemTokenReturnsUnavailableWithoutSendingSetup) {
        TFixture f;
        f.Update(TTokenStatus::ECode::SUCCESS, "");
        f.Setup();
        f.Result(Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT(f.Setups.empty());
    }

    Y_UNIT_TEST(NotReadyHasBoundedWaitAndLateSuccessRecovers) {
        TFixture f;
        const auto start = f.Now();
        f.Setup();
        const auto result = f.Result(Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), "timeout while obtaining");
        UNIT_ASSERT(result.Result.Outcome == EDelegationOperationOutcome::Failed);
        UNIT_ASSERT(result.Result.IamOperationId.empty());
        UNIT_ASSERT(result.Time >= start + TIamDelegationSettings::RequestTimeout);
        UNIT_ASSERT(result.Time < start + TDuration::Seconds(60));
        UNIT_ASSERT(f.Setups.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Subscriptions, 1u);
        f.Update();
        f.Setup(44);
        auto request = f.Take(f.Setups);
        f.Reply<TControl::TEvSetupDelegationResponse>(*request);
        f.Result(Ydb::StatusIds::SUCCESS, 44);
    }

    Y_UNIT_TEST(UnknownProviderIsReportedByRealTokenManager) {
        TFixture f;
        f.Runtime.RegisterService(MakeTokenManagerID(), f.Runtime.Register(CreateTokenManager({})));
        f.Runtime.SetObserverFunc(TTestActorRuntimeBase::DefaultObserverFunc);
        const auto service = f.Runtime.Register(CreateIamDelegationService(f.Settings, f.Runtime.GetMonotonicTimeProvider()));
        f.Runtime.EnableScheduleForActor(service);
        const auto edge = f.Runtime.AllocateEdgeActor();
        f.Runtime.Send(new IEventHandle(service, edge, new TEvIamDelegation::TEvSetupDelegation(f.Spec(), "user-subject"), 0, 71), 0, true);
        auto result = f.Runtime.GrabEdgeEvent<TEvIamDelegation::TEvSetupDelegationResult>(edge, TDuration::Seconds(20));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 71u);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Result.Status, Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Result.Issues.ToOneLineString(), "system service account token is unavailable");
        UNIT_ASSERT(!result->Get()->Result.Issues.ToOneLineString().Contains("delegation-system-account"));
    }

    Y_UNIT_TEST(MissingTokenManagerIsBounded) {
        TFixture f(TFixture::ETokenManager::Missing);
        f.Setup();
        auto result = f.Result(Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), "system service account token is unavailable");
        UNIT_ASSERT(f.Setups.empty());
    }

    Y_UNIT_TEST(ConcurrentRequestsMatchOnlyTheirOwnCookies) {
        TFixture f;
        f.Setup(41);
        f.Setup(42);
        f.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(f.Setups.empty());
        f.Update();
        auto first = f.Take(f.Setups);
        auto second = f.Take(f.Setups);
        UNIT_ASSERT(first->Cookie != second->Cookie);
        f.Reply<TControl::TEvSetupDelegationResponse>(*first, true, grpc::StatusCode::OK, first->Cookie + 100000);
        f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
        UNIT_ASSERT(f.Results.empty());
        f.Reply<TControl::TEvSetupDelegationResponse>(*second);
        f.Result(Ydb::StatusIds::SUCCESS, 42);
        f.Reply<TControl::TEvSetupDelegationResponse>(*first);
        f.Result(Ydb::StatusIds::SUCCESS, 41);
        UNIT_ASSERT_VALUES_EQUAL(f.Subscriptions, 1u);
    }

    Y_UNIT_TEST(UndeliveredMutationIsNotReplayedAndLateRepliesAreIgnored) {
        TFixture f;
        f.Update();
        f.Setup();
        auto last = f.Take(f.Setups);
        f.Runtime.Send(new IEventHandle(last->Sender, last->Recipient,
            new TEvents::TEvUndelivered(last->GetTypeRewrite(), TEvents::TEvUndelivered::ReasonActorUnknown), 0, last->Cookie));
        const auto result = f.Result(Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), "IAM client is unavailable");
        UNIT_ASSERT(result.Result.Outcome == EDelegationOperationOutcome::Failed);
        f.Reply<TControl::TEvSetupDelegationResponse>(*last);
        f.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(f.Results.empty());
        UNIT_ASSERT(f.Setups.empty());
    }

    Y_UNIT_TEST(NoPollStartsAtTheDeadline) {
        for (const auto action : {EDelegationAction::Setup, EDelegationAction::Revoke}) {
            TFixture f;
            const auto deadline = f.BeginPolling(action);
            auto poll = f.Take(f.Polls);
            f.Runtime.AdvanceCurrentTime(deadline - f.Now() - TIamDelegationSettings::OperationPollInterval);
            f.Reply<TOperation::TEvGetOperationResponse>(*poll, false);
            f.BeforeDeadline(deadline);
            f.ExpectDeadline(deadline, action == EDelegationAction::Revoke ? 43 : 42);
            UNIT_ASSERT_VALUES_EQUAL(f.PollTimes.size(), 1u);
        }
    }

    Y_UNIT_TEST(PollResponseWaitIsClippedToDeadline) {
        TFixture f;
        const auto deadline = f.BeginPolling();
        f.Runtime.AdvanceCurrentTime(TIamDelegationSettings::OperationPollTimeout - TDuration::Seconds(2));
        auto poll = f.Take(f.Polls);
        f.AssertTransportBudget(poll->Get<TOperation::TEvGetOperationRequest>()->Deadline, deadline - f.Now());
        f.BeforeDeadline(deadline);
        f.ExpectDeadline(deadline);
        f.Reply<TOperation::TEvGetOperationResponse>(*poll);
        f.Runtime.SimulateSleep(TDuration::Seconds(20));
        UNIT_ASSERT_VALUES_EQUAL(f.PollTimes.size(), 1u);
    }

    Y_UNIT_TEST(CredentialsCannotOverrunPollDeadline) {
        TFixture f;
        const auto deadline = f.BeginPolling();
        f.Update(TTokenStatus::ECode::NOT_READY, "old-token");
        f.Runtime.AdvanceCurrentTime(TIamDelegationSettings::OperationPollTimeout - TDuration::Seconds(2));
        f.BeforeDeadline(deadline);
        f.ExpectDeadline(deadline);
        UNIT_ASSERT(f.PollTimes.empty());
        f.Update();
        f.Runtime.SimulateSleep(TDuration::Seconds(20));
        UNIT_ASSERT(f.Results.empty());
        UNIT_ASSERT(f.PollTimes.empty());
    }

    Y_UNIT_TEST(RetryBackoffCannotStartAPollAfterDeadline) {
        TFixture f;
        const auto deadline = f.BeginPolling();
        auto poll = f.Take(f.Polls);
        f.Runtime.AdvanceCurrentTime(deadline - f.Now() - TDuration::MicroSeconds(1));
        f.Reply<TOperation::TEvGetOperationResponse>(*poll, false, grpc::StatusCode::UNAVAILABLE);
        f.ExpectDeadline(deadline);
        UNIT_ASSERT_VALUES_EQUAL(f.PollTimes.size(), 1u);
    }

    Y_UNIT_TEST(ReplyAtDeadlineCannotStartARetry) {
        TFixture f;
        const auto deadline = f.BeginPolling();
        auto poll = f.Take(f.Polls);
        f.Runtime.AdvanceCurrentTime(deadline - f.Now());
        f.Reply<TOperation::TEvGetOperationResponse>(*poll, false, grpc::StatusCode::UNAVAILABLE);
        f.ExpectDeadline(deadline);
        UNIT_ASSERT_VALUES_EQUAL(f.PollTimes.size(), 1u);
    }

    Y_UNIT_TEST(InitialRequestHasItsOwnBudgetBeforePollingStarts) {
        TFixture f;
        f.Update();
        f.Setup();
        auto setup = f.Take(f.Setups);
        const auto initialStart = f.Now();
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(5));
        f.Reply<TControl::TEvSetupDelegationResponse>(*setup, false);
        const auto deadline = f.Now() + TIamDelegationSettings::OperationPollTimeout;
        f.Runtime.AdvanceCurrentTime(TIamDelegationSettings::OperationPollTimeout - TDuration::Seconds(2));
        auto poll = f.Take(f.Polls);
        f.ExpectDeadline(deadline);
        UNIT_ASSERT_VALUES_EQUAL(deadline - initialStart, TDuration::Seconds(65));
    }

    Y_UNIT_TEST(ShutdownReleasesTheRegisteredServiceNames) {
        TFixture f;
        const auto local = MakeIamDelegationServiceId();
        const auto onNode = MakeIamDelegationServiceId(f.Service.NodeId());
        f.Runtime.RegisterService(local, f.Service);
        f.Runtime.RegisterService(onNode, f.Service);
        f.Poison();
        UNIT_ASSERT(!f.Runtime.GetLocalServiceId(onNode));
        UNIT_ASSERT(!f.Runtime.GetLocalServiceId(local));
    }

    Y_UNIT_TEST(EventOriginUsesTheTransportProvenance) {
        const TActorId id(1, 1, 1, 1);
        IEventHandle local(id, id, new TEvents::TEvWakeup());
        UNIT_ASSERT(IsLocalIamEvent(local));
        IEventHandle transported(id, TEvents::TEvWakeup::EventType, 0, id, id,
            TIntrusivePtr<TEventSerializedData>(), 0, TScopeId::LocallyGenerated, {});
        UNIT_ASSERT(!IsLocalIamEvent(transported));
    }

    Y_UNIT_TEST(LateTokenAfterShutdownDoesNotSendSetup) {
        TFixture f;
        f.Setup();
        f.Poison();
        f.Update();
        f.Runtime.SimulateSleep(TDuration::Minutes(2));
        UNIT_ASSERT(f.Setups.empty());
    }

    Y_UNIT_TEST(LatePollReplyAfterShutdownDoesNotSendAnotherGet) {
        TFixture f;
        f.BeginPolling();
        auto poll = f.Take(f.Polls);
        f.Poison();
        f.Reply<TOperation::TEvGetOperationResponse>(*poll);
        f.Update();
        f.Runtime.SimulateSleep(TDuration::Minutes(2));
        UNIT_ASSERT(f.Results.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.PollTimes.size(), 1u);
    }

    Y_UNIT_TEST(RuntimeShutdownWhileWaitingForCredentials) {
        TFixture f;
        f.Setup();
        f.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(f.Setups.empty());
        UNIT_ASSERT(f.Results.empty());
    }
}

Y_UNIT_TEST_SUITE(IamSharedRetries) {
    Y_UNIT_TEST(FreshRevokeProbesWhileOlderSetupTimesOutBeforeDispatch) {
        TFixture f;
        f.Update();
        for (size_t i = 0; i < 9; ++i) {
            f.Setup();
            auto request = f.Take(f.Setups);
            f.Reply<TControl::TEvSetupDelegationResponse>(*request, false, grpc::StatusCode::UNAVAILABLE);
            f.Result(Ydb::StatusIds::UNAVAILABLE);
        }

        const auto setupDeadline = f.Now() + TIamDelegationSettings::RequestRetryTimeout;
        f.Setup(44);
        f.Runtime.SimulateSleep(TDuration::Seconds(30));
        f.Revoke(45);
        f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
        f.Runtime.AdvanceCurrentTime(setupDeadline - f.Now() - TDuration::MilliSeconds(100));
        f.Until([&] { return !f.Setups.empty() || !f.Revokes.empty(); });
        UNIT_ASSERT_C(f.Setups.empty(), "The older setup dispatched a mutation with only 100ms left");
        auto revoke = f.Take(f.Revokes);
        f.AssertTransportBudget(revoke->Get<TControl::TEvRevokeDelegationRequest>()->Deadline,
            TIamDelegationSettings::RequestTimeout + TDuration::Seconds(1));

        const auto expired = f.Result(Ydb::StatusIds::TIMEOUT, 44);
        UNIT_ASSERT_VALUES_EQUAL(expired.Time, setupDeadline);
        UNIT_ASSERT_STRING_CONTAINS(expired.Result.Issues.ToOneLineString(), "before dispatch");
        f.Reply<TControl::TEvRevokeDelegationResponse>(*revoke);
        f.Result(Ydb::StatusIds::SUCCESS, 45);
        UNIT_ASSERT(f.Setups.empty());
    }

    Y_UNIT_TEST(SetupFailureDelaysRevokeAndPollWithOneRecoveryCall) {
        TFixture f;
        f.BeginPolling();
        auto oldPoll = f.Take(f.Polls);
        f.Setup(44);
        auto setup = f.Take(f.Setups);
        f.Reply<TControl::TEvSetupDelegationResponse>(*setup, false, grpc::StatusCode::UNAVAILABLE);
        f.Result(Ydb::StatusIds::UNAVAILABLE, 44);
        const auto failedAt = f.Now();
        f.Reply<TOperation::TEvGetOperationResponse>(*oldPoll, false);
        f.Revoke();
        f.Runtime.SimulateSleep(TDuration::MilliSeconds(999));
        UNIT_ASSERT(f.Polls.empty());
        UNIT_ASSERT(f.Revokes.empty());
        f.Until([&] { return !f.Polls.empty() || !f.Revokes.empty(); });
        UNIT_ASSERT(f.Now() >= failedAt + TDuration::Seconds(1));
        UNIT_ASSERT(f.Polls.empty() != f.Revokes.empty());
        if (!f.Polls.empty()) {
            auto poll = f.Take(f.Polls);
            f.Reply<TOperation::TEvGetOperationResponse>(*poll);
            f.Result();
            auto revoke = f.Take(f.Revokes);
            f.Reply<TControl::TEvRevokeDelegationResponse>(*revoke);
            f.Result(Ydb::StatusIds::SUCCESS, 43);
        } else {
            auto revoke = f.Take(f.Revokes);
            f.Reply<TControl::TEvRevokeDelegationResponse>(*revoke, false, grpc::StatusCode::PERMISSION_DENIED);
            f.Result(Ydb::StatusIds::UNAUTHORIZED, 43);
            auto poll = f.Take(f.Polls);
            f.Reply<TOperation::TEvGetOperationResponse>(*poll);
            f.Result();
        }
        UNIT_ASSERT(f.Now() < failedAt + TDuration::Seconds(2));
        UNIT_ASSERT(f.Setups.empty());
    }

    Y_UNIT_TEST(CredentialFailureReturnsUndispatchedRecoverySlot) {
        TFixture f;
        f.Update();
        f.Setup();
        auto first = f.Take(f.Setups);
        f.Reply<TControl::TEvSetupDelegationResponse>(*first, false, grpc::StatusCode::UNAVAILABLE);
        f.Result(Ydb::StatusIds::UNAVAILABLE);

        f.Setup(44);
        f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
        f.Update(TTokenStatus::ECode::ERROR, {}, "token refresh failed during cooldown");
        const auto failure = f.Result(Ydb::StatusIds::UNAVAILABLE, 44);
        UNIT_ASSERT_STRING_CONTAINS(failure.Result.Issues.ToOneLineString(), "system service account token");
        UNIT_ASSERT(f.Setups.empty());

        f.Update(TTokenStatus::ECode::SUCCESS, "recovered-token");
        f.Revoke();
        auto probe = f.Take(f.Revokes);
        UNIT_ASSERT_VALUES_EQUAL(f.Now(), failure.Time);
        UNIT_ASSERT_VALUES_EQUAL(probe->Get<TControl::TEvRevokeDelegationRequest>()->Token, "recovered-token");
        f.Reply<TControl::TEvRevokeDelegationResponse>(*probe);
        f.Result(Ydb::StatusIds::SUCCESS, 43);
    }

    Y_UNIT_TEST(LocalCredentialFailureDoesNotChangeIamBackoff) {
        TFixture f;
        f.Update(TTokenStatus::ECode::ERROR, {}, "node-local provider unavailable");
        f.Setup();
        f.Result(Ydb::StatusIds::UNAVAILABLE);
        const auto start = f.Now();
        f.Update();
        f.Revoke();
        auto revoke = f.Take(f.Revokes);
        UNIT_ASSERT_VALUES_EQUAL(f.Now(), start);
        f.Reply<TControl::TEvRevokeDelegationResponse>(*revoke);
        f.Result(Ydb::StatusIds::SUCCESS, 43);
    }

    Y_UNIT_TEST(ShutdownCancelsSharedBackoffWaiters) {
        TFixture f;
        f.Update();
        f.Setup();
        auto setup = f.Take(f.Setups);
        f.Reply<TControl::TEvSetupDelegationResponse>(*setup, false, grpc::StatusCode::UNAVAILABLE);
        f.Result(Ydb::StatusIds::UNAVAILABLE);
        f.Setup(44);
        f.Revoke();
        f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
        f.Poison();
        f.Runtime.SimulateSleep(TDuration::Minutes(2));
        UNIT_ASSERT(f.Setups.empty());
        UNIT_ASSERT(f.Revokes.empty());
        UNIT_ASSERT(f.Results.empty());
    }

    Y_UNIT_TEST(LostMutationReplyIsNotResubmitted) {
        TFixture f;
        f.Update();
        f.Setup();
        auto setup = f.Take(f.Setups);
        auto result = f.Result(Ydb::StatusIds::TIMEOUT);
        UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), "outcome is unknown");
        f.Runtime.SimulateSleep(TDuration::Minutes(1));
        UNIT_ASSERT(f.Setups.empty());
        f.Reply<TControl::TEvSetupDelegationResponse>(*setup);
        f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
        UNIT_ASSERT(f.Results.empty());
    }

    Y_UNIT_TEST(UnexpectedReplyDelaysTheNextIamCall) {
        TFixture f;
        f.Update();
        f.Setup();
        auto setup = f.Take(f.Setups);
        f.Runtime.Send(new IEventHandle(f.Service, setup->Recipient, new TEvents::TEvPing(), 0, setup->Cookie));
        const auto failure = f.Result(Ydb::StatusIds::INTERNAL_ERROR);
        UNIT_ASSERT_STRING_CONTAINS(failure.Result.Issues.ToOneLineString(), "Unexpected IAM response");

        f.Revoke();
        auto recovery = f.Take(f.Revokes);
        UNIT_ASSERT(f.Now() >= failure.Time + TDuration::Seconds(1));
        f.Reply<TControl::TEvRevokeDelegationResponse>(*recovery);
        f.Result(Ydb::StatusIds::SUCCESS, 43);
    }

    Y_UNIT_TEST(TransientPollFailureRetriesOnlyTheKnownOperation) {
        TFixture f;
        f.BeginPolling();
        auto first = f.Take(f.Polls);
        f.Reply<TOperation::TEvGetOperationResponse>(*first, false, grpc::StatusCode::UNAVAILABLE);
        auto next = f.Take(f.Polls);
        UNIT_ASSERT_VALUES_EQUAL(first->Get<TOperation::TEvGetOperationRequest>()->Request.operation_id(),
            next->Get<TOperation::TEvGetOperationRequest>()->Request.operation_id());
        UNIT_ASSERT(f.Setups.empty());
        f.Reply<TOperation::TEvGetOperationResponse>(*next);
        f.Result();
    }

    Y_UNIT_TEST(PollReturnsDataLossWithoutRetrying) {
        TFixture f;
        f.BeginPolling();
        auto request = f.Take(f.Polls);
        f.Reply<TOperation::TEvGetOperationResponse>(*request, false, grpc::StatusCode::DATA_LOSS);
        const auto result = f.Result(Ydb::StatusIds::INTERNAL_ERROR);
        UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), "gRPC status 15");
        UNIT_ASSERT_VALUES_EQUAL(f.PollTimes.size(), 1u);
    }

    Y_UNIT_TEST(PollRejectsMismatchedOperationWithoutRetrying) {
        TFixture f;
        f.BeginPolling();
        auto request = f.Take(f.Polls);
        auto response = MakeHolder<TOperation::TEvGetOperationResponse>();
        response->Response.set_id("other-operation");
        response->Response.set_done(true);
        f.Runtime.Send(new IEventHandle(request->Sender, request->Recipient, response.Release(), 0, request->Cookie));
        const auto result = f.Result(Ydb::StatusIds::INTERNAL_ERROR);
        UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), "operation ID");
        UNIT_ASSERT(result.Result.Outcome == EDelegationOperationOutcome::Accepted);
        UNIT_ASSERT_VALUES_EQUAL(result.Result.IamOperationId, "operation");
        UNIT_ASSERT_VALUES_EQUAL(f.PollTimes.size(), 1u);
    }

    Y_UNIT_TEST(PollRetriesInternalAndLocalTransportFailures) {
        TFixture f;
        f.BeginPolling();
        auto first = f.Take(f.Polls);
        f.Reply<TOperation::TEvGetOperationResponse>(*first, false, grpc::StatusCode::INTERNAL);
        auto second = f.Take(f.Polls);
        auto response = MakeHolder<TOperation::TEvGetOperationResponse>();
        response->Status.InternalError = true;
        response->Status.GRpcStatusCode = grpc::StatusCode::DATA_LOSS;
        f.Runtime.Send(new IEventHandle(second->Sender, second->Recipient, response.Release(), 0, second->Cookie));
        auto third = f.Take(f.Polls);
        UNIT_ASSERT_VALUES_EQUAL(third->Get<TOperation::TEvGetOperationRequest>()->Request.operation_id(), "operation");
        f.Reply<TOperation::TEvGetOperationResponse>(*third);
        f.Result();
        UNIT_ASSERT_VALUES_EQUAL(f.PollTimes.size(), 3u);
        UNIT_ASSERT(f.Setups.empty());
    }

    Y_UNIT_TEST(InternalTransportFailureNeverBecomesSuccessOrAnAuthRefusal) {
        for (auto code : {grpc::StatusCode::OK, grpc::StatusCode::UNAUTHENTICATED, grpc::StatusCode::PERMISSION_DENIED}) {
            TFixture f;
            f.Update();
            f.Setup();
            auto request = f.Take(f.Setups);
            auto reply = MakeHolder<TControl::TEvSetupDelegationResponse>();
            reply->Status.InternalError = true;
            reply->Status.GRpcStatusCode = code;
            reply->Status.Msg = "credential-sentinel";
            f.Runtime.Send(new IEventHandle(request->Sender, request->Recipient, reply.Release(), 0, request->Cookie));
            const auto result = f.Result(Ydb::StatusIds::UNAVAILABLE);
            const auto issue = result.Result.Issues.ToOneLineString();
            UNIT_ASSERT(!issue.Contains("credential-sentinel"));
            UNIT_ASSERT(result.Result.Outcome == EDelegationOperationOutcome::Unknown);
            UNIT_ASSERT(result.Result.IamOperationId.empty());
            UNIT_ASSERT(!issue.Contains("iam.serviceAccounts.use"));
        }
    }

    Y_UNIT_TEST(PollRetriesWithReplacementTokenAfterAuthenticationFailure) {
        TFixture f;
        const auto deadline = f.BeginPolling();
        auto first = f.Take(f.Polls);
        const auto& original = *first->Get<TOperation::TEvGetOperationRequest>();
        UNIT_ASSERT_VALUES_EQUAL(original.Token, "first-token");
        f.Update(TTokenStatus::ECode::SUCCESS, "rotated-token");
        f.Reply<TOperation::TEvGetOperationResponse>(*first, false, grpc::StatusCode::UNAUTHENTICATED);
        f.Until([&] { return !f.Results.empty() || !f.Polls.empty(); });
        UNIT_ASSERT_C(f.Results.empty(), "A rejection of the old token terminated the operation");
        auto retry = f.Take(f.Polls);
        const auto& next = *retry->Get<TOperation::TEvGetOperationRequest>();
        UNIT_ASSERT_VALUES_EQUAL(next.Token, "rotated-token");
        UNIT_ASSERT_VALUES_EQUAL(next.Request.operation_id(), original.Request.operation_id());
        f.AssertTransportBudget(next.Deadline, Min(deadline - f.Now(),
            TIamDelegationSettings::RequestTimeout + TDuration::Seconds(1)));
        f.Reply<TOperation::TEvGetOperationResponse>(*retry);
        f.Result();
        UNIT_ASSERT_VALUES_EQUAL(f.PollTimes.size(), 2u);
        UNIT_ASSERT(f.Setups.empty());
    }

    Y_UNIT_TEST(PollRefusalRetainsTheAcceptedMutation) {
        {
            TFixture direct;
            direct.Update();
            direct.Setup();
            auto setup = direct.Take(direct.Setups);
            direct.Reply<TControl::TEvSetupDelegationResponse>(*setup, false, grpc::StatusCode::UNAUTHENTICATED);
            const auto refused = direct.Result(Ydb::StatusIds::UNAUTHORIZED);
            UNIT_ASSERT(refused.Result.Outcome == EDelegationOperationOutcome::Failed);
            UNIT_ASSERT(refused.Result.IamOperationId.empty());
        }

        TFixture accepted;
        accepted.BeginPolling();
        auto get = accepted.Take(accepted.Polls);
        accepted.Reply<TOperation::TEvGetOperationResponse>(*get, false, grpc::StatusCode::UNAUTHENTICATED);
        const auto interrupted = accepted.Result(Ydb::StatusIds::UNAUTHORIZED);
        UNIT_ASSERT(interrupted.Result.Outcome == EDelegationOperationOutcome::Accepted);
        UNIT_ASSERT_VALUES_EQUAL(interrupted.Result.IamOperationId, "operation");
    }

    Y_UNIT_TEST(PollRefusalsRequireAUsableReplacementAndAnAuthenticationFailure) {
        for (const auto& token : {TString("first-token"), TString(), TString("rotated-token")}) {
            TFixture f;
            f.BeginPolling();
            auto poll = f.Take(f.Polls);
            f.Update(TTokenStatus::ECode::SUCCESS, token);
            const auto code = token == "rotated-token" ? grpc::StatusCode::PERMISSION_DENIED : grpc::StatusCode::UNAUTHENTICATED;
            f.Reply<TOperation::TEvGetOperationResponse>(*poll, false, code);
            f.Result(Ydb::StatusIds::UNAUTHORIZED);
            UNIT_ASSERT_VALUES_EQUAL(f.PollTimes.size(), 1u);
        }
    }

    Y_UNIT_TEST(PollPermissionFailureNamesTheServiceInItsContainer) {
        TFixture f;
        f.BeginPolling();
        auto request = f.Take(f.Polls);
        f.Reply<TOperation::TEvGetOperationResponse>(*request, false, grpc::StatusCode::PERMISSION_DENIED);
        const auto result = f.Result(Ydb::StatusIds::UNAUTHORIZED);
        const auto issue = result.Result.Issues.ToOneLineString();
        UNIT_ASSERT_STRING_CONTAINS(issue, "service-control.services.get");
        UNIT_ASSERT_STRING_CONTAINS(issue, "service-control.service");
        UNIT_ASSERT_STRING_CONTAINS(issue, "ServiceId");
        UNIT_ASSERT_STRING_CONTAINS(issue, "container");
    }

    Y_UNIT_TEST(CredentialAndPermissionRefusalsStayDistinctWithoutReplay) {
        for (auto code : {grpc::StatusCode::UNAUTHENTICATED, grpc::StatusCode::PERMISSION_DENIED}) {
            TFixture f;
            f.Update();
            f.Setup();
            auto request = f.Take(f.Setups);
            f.Update(TTokenStatus::ECode::SUCCESS, "rotated-token");
            auto reply = MakeHolder<TControl::TEvSetupDelegationResponse>();
            reply->Status.GRpcStatusCode = code;
            reply->Status.Msg = "credential-sentinel";
            f.Runtime.Send(new IEventHandle(request->Sender, request->Recipient, reply.Release(), 0, request->Cookie));
            const auto result = f.Result(Ydb::StatusIds::UNAUTHORIZED);
            const auto issue = result.Result.Issues.ToOneLineString();
            UNIT_ASSERT_STRING_CONTAINS(issue, "ServiceControl.SetupDelegation");
            UNIT_ASSERT(!issue.Contains("credential-sentinel"));
            if (code == grpc::StatusCode::PERMISSION_DENIED) {
                UNIT_ASSERT_STRING_CONTAINS(issue, "iam.serviceAccounts.use");
                UNIT_ASSERT_STRING_CONTAINS(issue, "internal.service-control.delegator");
            } else {
                UNIT_ASSERT(!issue.Contains("iam.serviceAccounts.use"));
            }
            f.Runtime.SimulateSleep(TDuration::Seconds(2));
            UNIT_ASSERT(f.Setups.empty());
        }
    }

    Y_UNIT_TEST(DisabledServiceIsExplainedInDirectAndPolledFailures) {
        TFixture f;
        google::rpc::Status error;
        error.set_code(grpc::StatusCode::FAILED_PRECONDITION);
        error.set_message("private-provider-message");
        auto* detail = error.add_details();
        detail->set_type_url("type.googleapis.com/yandex.cloud.priv.iam.v1.ServiceRequiredFailure");
        detail->set_value("\x12\x08\x0a\x06" "hidden" "\x18\x01\x20\x01");
        const auto expectDisabled = [&] {
            const auto result = f.Result(Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT(result.Result.Outcome == EDelegationOperationOutcome::Failed);
            const auto issue = result.Result.Issues.ToOneLineString();
            UNIT_ASSERT_STRING_CONTAINS(issue, "SERVICE_NOT_ENABLED");
            UNIT_ASSERT_STRING_CONTAINS(issue, "YDB service is not enabled in the cloud of the delegation");
            UNIT_ASSERT(!issue.Contains("private-provider-message"));
            UNIT_ASSERT(!issue.Contains("hidden"));
        };

        f.Update();
        f.Setup();
        auto setup = f.Take(f.Setups);
        auto direct = MakeHolder<TControl::TEvSetupDelegationResponse>();
        direct->Status.GRpcStatusCode = error.code();
        direct->Status.Details = error.SerializeAsString();
        f.Runtime.Send(new IEventHandle(setup->Sender, setup->Recipient, direct.Release(), 0, setup->Cookie));
        expectDisabled();

        f.BeginPolling();
        auto poll = f.Take(f.Polls);
        f.ReplyWithOperationError<TOperation::TEvGetOperationResponse>(*poll, error);
        expectDisabled();
    }

    Y_UNIT_TEST(AbsentReferenceAcknowledgesOnlyTheRevokeOperation) {
        TFixture f;
        const auto absent = AbsentReferenceError();

        f.Update();
        f.Revoke();
        auto revoke = f.Take(f.Revokes);
        f.ReplyWithOperationError<TControl::TEvRevokeDelegationResponse>(*revoke, absent);
        f.Result(Ydb::StatusIds::SUCCESS, 43);

        f.BeginPolling(EDelegationAction::Revoke);
        auto poll = f.Take(f.Polls);
        f.ReplyWithOperationError<TOperation::TEvGetOperationResponse>(*poll, absent);
        const auto completed = f.Result(Ydb::StatusIds::SUCCESS, 43);
        UNIT_ASSERT(completed.Result.Outcome == EDelegationOperationOutcome::Succeeded);
        UNIT_ASSERT_VALUES_EQUAL(completed.Result.IamOperationId, "operation");

        f.Setup();
        auto setup = f.Take(f.Setups);
        f.ReplyWithOperationError<TControl::TEvSetupDelegationResponse>(*setup, absent);
        const auto terminalError = f.Result(Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT(terminalError.Result.Outcome == EDelegationOperationOutcome::Failed);
        UNIT_ASSERT_VALUES_EQUAL(terminalError.Result.IamOperationId, "operation");

        f.BeginPolling(EDelegationAction::Revoke);
        poll = f.Take(f.Polls);
        auto failedGet = MakeHolder<TOperation::TEvGetOperationResponse>();
        failedGet->Status.GRpcStatusCode = absent.code();
        failedGet->Status.Details = absent.SerializeAsString();
        f.Runtime.Send(new IEventHandle(poll->Sender, poll->Recipient, failedGet.Release(), 0, poll->Cookie));
        f.Result(Ydb::StatusIds::NOT_FOUND, 43);

        const auto deadline = f.Now() + TIamDelegationSettings::RequestRetryTimeout;
        f.Revoke();
        revoke = f.Take(f.Revokes);
        auto absentAtDeadline = MakeHolder<TControl::TEvRevokeDelegationResponse>();
        absentAtDeadline->Status.GRpcStatusCode = absent.code();
        absentAtDeadline->Status.Details = absent.SerializeAsString();
        f.Runtime.Send(new IEventHandle(revoke->Sender, revoke->Recipient, absentAtDeadline.Release(), 0, revoke->Cookie), 0, true);
        f.Runtime.CaptureScheduledEvents();
        f.Runtime.AdvanceWithoutPublishing(deadline - f.Now());
        const auto expired = f.Result(Ydb::StatusIds::TIMEOUT, 43);
        UNIT_ASSERT(expired.Result.Outcome == EDelegationOperationOutcome::Succeeded);
        UNIT_ASSERT(expired.Result.IamOperationId.empty());
    }

    Y_UNIT_TEST(CompletedOperationWithoutAResultDoesNotAcknowledgeTheMutation) {
        TFixture f;
        f.Update();
        f.Setup();
        auto request = f.Take(f.Setups);
        auto reply = MakeHolder<TControl::TEvSetupDelegationResponse>();
        reply->Response.set_id("operation");
        reply->Response.set_done(true);
        f.Runtime.Send(new IEventHandle(request->Sender, request->Recipient, reply.Release(), 0, request->Cookie));
        const auto result = f.Result(Ydb::StatusIds::INTERNAL_ERROR);
        UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), "outcome is unknown");
        UNIT_ASSERT(f.Setups.empty());
    }

    Y_UNIT_TEST(InvalidTerminalErrorCodesRetainTheAcceptedOperation) {
        for (const int code : {0, -1, 17}) {
            TFixture f;
            f.Update();
            f.Setup();
            auto request = f.Take(f.Setups);
            google::rpc::Status error;
            error.set_code(code);
            f.ReplyWithOperationError<TControl::TEvSetupDelegationResponse>(*request, error);
            const auto result = f.Result(Ydb::StatusIds::INTERNAL_ERROR);
            UNIT_ASSERT(result.Result.Outcome == EDelegationOperationOutcome::Accepted);
            UNIT_ASSERT_VALUES_EQUAL(result.Result.IamOperationId, "operation");
            UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), "outcome is unknown");
        }
    }
}

Y_UNIT_TEST_SUITE(IamEventLifecycle) {
    Y_UNIT_TEST(LateCredentialsCannotOverrunDispatchDeadline) {
        TFixture f;
        f.Update();
        f.Setup();
        auto failed = f.Take(f.Setups);
        f.Reply<TControl::TEvSetupDelegationResponse>(*failed, false, grpc::StatusCode::UNAVAILABLE);
        f.Result(Ydb::StatusIds::UNAVAILABLE);
        f.Setup(44);
        f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
        f.Update(TTokenStatus::ECode::NOT_READY);
        f.Runtime.SimulateSleep(TDuration::Seconds(2));
        UNIT_ASSERT(f.Setups.empty());
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(30));
        const auto tokenAt = f.Now();
        f.Update();
        const auto result = f.Result(Ydb::StatusIds::TIMEOUT, 44);
        UNIT_ASSERT_VALUES_EQUAL(result.Time, tokenAt);
        UNIT_ASSERT(f.Setups.empty());
        UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), "before dispatch");
    }

    Y_UNIT_TEST(LatePollReplyCannotCompleteNewerAttempt) {
        TFixture f;
        f.BeginPolling();
        auto old = f.Take(f.Polls);
        f.Reply<TOperation::TEvGetOperationResponse>(*old, false, grpc::StatusCode::UNAVAILABLE);
        auto current = f.Take(f.Polls);
        UNIT_ASSERT(old->Cookie != current->Cookie);
        f.Reply<TOperation::TEvGetOperationResponse>(*old);
        f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
        UNIT_ASSERT(f.Results.empty());
        f.Reply<TOperation::TEvGetOperationResponse>(*current);
        f.Result();
        f.Reply<TOperation::TEvGetOperationResponse>(*old, false, grpc::StatusCode::UNAVAILABLE);
        f.Runtime.SimulateSleep(TDuration::Seconds(20));
        UNIT_ASSERT(f.Results.empty());
        UNIT_ASSERT(f.Polls.empty());
    }

    Y_UNIT_TEST(BulkCredentialDeadlinesLeaveLaterCallerAlive) {
        for (const size_t count : {512, 4096}) {
            TFixture f;
            for (size_t i = 0; i < count; ++i) {
                f.Setup(100 + i);
            }
            f.Runtime.SimulateSleep(TDuration::Seconds(9));
            f.Setup(9000);
            f.Runtime.SimulateSleep(TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(f.Results.size(), count);
            for (const auto& result : f.Results) {
                UNIT_ASSERT_VALUES_EQUAL(result.Result.Status, Ydb::StatusIds::UNAVAILABLE);
                UNIT_ASSERT(result.Cookie != 9000);
            }
            f.Results.clear();
            f.Update();
            auto survivor = f.Take(f.Setups);
            UNIT_ASSERT(f.Setups.empty());
            f.Reply<TControl::TEvSetupDelegationResponse>(*survivor);
            f.Result(Ydb::StatusIds::SUCCESS, 9000);
            f.Runtime.SimulateSleep(TDuration::Seconds(20));
            UNIT_ASSERT(f.Results.empty());
        }
    }

    Y_UNIT_TEST(BulkBackoffDeadlinesLeaveLaterCallerAlive) {
        for (const size_t count : {512, 4096}) {
            TFixture f;
            f.Update();
            for (size_t i = 0; i < 11; ++i) {
                f.Runtime.SimulateSleep(TDuration::Seconds(30));
                f.Setup();
                auto request = f.Take(f.Setups);
                f.Reply<TControl::TEvSetupDelegationResponse>(*request, false, grpc::StatusCode::UNAVAILABLE);
                f.Result(Ydb::StatusIds::UNAVAILABLE);
            }
            for (size_t i = 0; i < count; ++i) {
                f.Setup(100 + i);
            }
            f.Runtime.SimulateSleep(TDuration::Seconds(30));
            f.Setup(9000);
            f.Runtime.SimulateSleep(TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(f.Results.size(), count);
            for (const auto& result : f.Results) {
                UNIT_ASSERT_VALUES_EQUAL(result.Result.Status, Ydb::StatusIds::TIMEOUT);
                UNIT_ASSERT(result.Cookie != 9000);
            }
            f.Results.clear();
            auto survivor = f.Take(f.Setups);
            UNIT_ASSERT(f.Setups.empty());
            f.Reply<TControl::TEvSetupDelegationResponse>(*survivor);
            f.Result(Ydb::StatusIds::SUCCESS, 9000);
            f.Runtime.SimulateSleep(TDuration::Minutes(2));
            UNIT_ASSERT(f.Results.empty());
            UNIT_ASSERT(f.Setups.empty());
        }
    }

    Y_UNIT_TEST(HardShutdownWithRpcAndCredentialWaiters) {
        TFixture f;
        f.BeginPolling();
        auto poll = f.Take(f.Polls);
        f.Update(TTokenStatus::ECode::NOT_READY);
        f.Setup(44);
        f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
        UNIT_ASSERT(f.Results.empty());
    }
}

Y_UNIT_TEST_SUITE(IamEventArbitration) {
    template<class TResponse>
    static void QueueReply(TFixture& f, const IEventHandle& request, bool done = true,
            grpc::StatusCode code = grpc::StatusCode::OK) {
        auto response = MakeHolder<TResponse>();
        response->Response.set_id("operation");
        response->Response.set_done(done);
        if (done && code == grpc::StatusCode::OK) {
            response->Response.mutable_response()->PackFrom(google::protobuf::Empty{});
        }
        response->Status.GRpcStatusCode = code;
        f.Runtime.Send(new IEventHandle(request.Sender, request.Recipient, response.Release(), 0, request.Cookie), 0, true);
    }

    static void QueueToken(TFixture& f, TTokenStatus::ECode code = TTokenStatus::ECode::SUCCESS) {
        f.Runtime.Send(new IEventHandle(f.Service, f.Manager,
            new TEvTokenManager::TEvUpdateToken("delegation-system-account", "first-token", {code, {}})), 0, true);
    }

    static void Publish(TFixture& f, const TScheduledEventQueueItem& item) {
        if (item.Event && item.Event->Recipient == f.Service
                && (!item.Cookie->Get() || item.Cookie->Detach())) {
            f.Runtime.Send(item.Event, 0, true);
        }
    }

    Y_UNIT_TEST(ExpiredRecoveryPollDelaysTheNextKnownOperationFromItsDeadline) {
        TFixture f;
        f.Update();
        f.Setup();
        auto setup = f.Take(f.Setups);
        auto pending = MakeHolder<TControl::TEvSetupDelegationResponse>();
        pending->Response.set_id("first-operation");
        f.Runtime.Send(new IEventHandle(setup->Sender, setup->Recipient, pending.Release(), 0, setup->Cookie));
        const auto firstDeadline = f.Now() + TIamDelegationSettings::OperationPollTimeout;
        auto firstTimers = f.Runtime.CaptureScheduledEvents();

        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(2));
        const auto secondDeadline = f.BeginPolling(EDelegationAction::Revoke);
        auto secondTimers = f.Runtime.CaptureScheduledEvents();

        f.Runtime.AdvanceCurrentTime(firstDeadline - f.Now() - TDuration::Seconds(2));
        for (const auto& item : firstTimers) {
            Publish(f, item);
        }
        auto first = f.Take(f.Polls);
        f.Reply<TOperation::TEvGetOperationResponse>(*first, false, grpc::StatusCode::UNAVAILABLE);
        auto probe = f.Take(f.Polls);
        UNIT_ASSERT_VALUES_EQUAL(probe->Get<TOperation::TEvGetOperationRequest>()->Request.operation_id(), "first-operation");
        f.AssertTransportBudget(probe->Get<TOperation::TEvGetOperationRequest>()->Deadline, firstDeadline - f.Now());

        for (const auto& item : secondTimers) {
            Publish(f, item);
        }
        f.BeforeDeadline(firstDeadline);
        UNIT_ASSERT(f.Polls.empty());
        const auto observedAt = firstDeadline + TDuration::MilliSeconds(500);
        f.Runtime.AdvanceCurrentTime(observedAt - f.Now());
        const auto expired = f.Result(Ydb::StatusIds::TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL(expired.Time, observedAt);
        f.Until([&] { return !f.Polls.empty() || !f.Results.empty(); });
        UNIT_ASSERT_C(f.Results.empty(), "Second operation timed out waiting for the expired probe");
        auto next = f.Take(f.Polls);
        UNIT_ASSERT(f.Now() >= firstDeadline + TDuration::Seconds(1));
        UNIT_ASSERT(f.Now() < firstDeadline + TDuration::MilliSeconds(1250));
        UNIT_ASSERT_VALUES_EQUAL(next->Get<TOperation::TEvGetOperationRequest>()->Request.operation_id(), "operation");
        f.AssertTransportBudget(next->Get<TOperation::TEvGetOperationRequest>()->Deadline, secondDeadline - f.Now());
        f.Reply<TOperation::TEvGetOperationResponse>(*probe);
        f.Reply<TOperation::TEvGetOperationResponse>(*next);
        f.Result(Ydb::StatusIds::SUCCESS, 43);
        UNIT_ASSERT(f.Setups.empty());
        UNIT_ASSERT(f.Revokes.empty());
    }

    Y_UNIT_TEST(DelayedPollWakePreservesQueuedMutationReply) {
        for (const auto action : {EDelegationAction::Setup, EDelegationAction::Revoke}) {
            TFixture f;
            f.BeginPolling();
            f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
            if (action == EDelegationAction::Setup) {
                f.Setup(99);
            } else {
                f.Revoke(99);
            }
            auto request = f.Take(action == EDelegationAction::Setup ? f.Setups : f.Revokes);
            auto scheduled = f.Runtime.CaptureScheduledEvents();
            const auto pollLimit = TInstant::MicroSeconds((f.Now() + TDuration::Seconds(2)).GetValue());
            f.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
            size_t early = 0;
            for (const auto& item : scheduled) {
                if (item.Event->Recipient == f.Service && item.Deadline < pollLimit) {
                    Publish(f, item);
                    ++early;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(early, 1);
            f.Runtime.AdvanceCurrentTime(TDuration::Seconds(4));
            if (action == EDelegationAction::Setup) {
                QueueReply<TControl::TEvSetupDelegationResponse>(f, *request);
            } else {
                QueueReply<TControl::TEvRevokeDelegationResponse>(f, *request);
            }
            f.Runtime.AdvanceCurrentTime(TDuration::Seconds(7));
            for (const auto& item : scheduled) {
                Publish(f, item);
            }
            f.Result(Ydb::StatusIds::SUCCESS, 99);
        }
    }

    Y_UNIT_TEST(OwnTimeoutAheadOfReplyStillWins) {
        TFixture f;
        QueueToken(f);
        f.Setup();
        auto request = f.Take(f.Setups);
        auto scheduled = f.Runtime.CaptureScheduledEvents();
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(12));
        for (const auto& item : scheduled) {
            Publish(f, item);
        }
        QueueReply<TControl::TEvSetupDelegationResponse>(f, *request);
        const auto result = f.Result(Ydb::StatusIds::TIMEOUT);
        UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), "outcome is unknown");
    }

    Y_UNIT_TEST(DelayedPollWakePreservesQueuedCredentials) {
        TFixture f;
        f.BeginPolling();
        f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
        QueueToken(f, TTokenStatus::ECode::NOT_READY);
        f.Setup(99);
        f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
        auto scheduled = f.Runtime.CaptureScheduledEvents();
        const auto pollLimit = TInstant::MicroSeconds((f.Now() + TDuration::Seconds(2)).GetValue());
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        for (const auto& item : scheduled) {
            if (item.Event->Recipient == f.Service && item.Deadline < pollLimit) {
                Publish(f, item);
            }
        }
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(4));
        QueueToken(f);
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(7));
        for (const auto& item : scheduled) {
            Publish(f, item);
        }
        f.Until([&] { return !f.Setups.empty() || !f.Results.empty(); });
        UNIT_ASSERT_C(f.Results.empty(), "An unrelated poll wake expired the credential waiter");
        auto request = f.Take(f.Setups);
        QueueReply<TControl::TEvSetupDelegationResponse>(f, *request);
        f.Result(Ydb::StatusIds::SUCCESS, 99);
    }

    Y_UNIT_TEST(RetiredTimerCannotExpireLaterPoll) {
        TFixture f;
        QueueToken(f);
        f.Setup();
        auto request = f.Take(f.Setups);
        auto retired = f.Runtime.CaptureScheduledEvents();
        for (const auto& item : retired) {
            if (item.Cookie->Get()) {
                item.Cookie->Detach();
            }
        }
        QueueReply<TControl::TEvSetupDelegationResponse>(f, *request, false);
        auto poll = f.Take(f.Polls);
        for (const auto& item : retired) {
            Publish(f, item);
        }
        QueueReply<TOperation::TEvGetOperationResponse>(f, *poll);
        f.Result();
        UNIT_ASSERT(f.Results.empty());
    }

    static void ProcessQueuedRecoverySuccess(TFixture& f, TDuration mailboxDelay) {
        QueueToken(f);
        f.Setup();
        auto failed = f.Take(f.Setups);
        QueueReply<TControl::TEvSetupDelegationResponse>(f, *failed, false, grpc::StatusCode::UNAVAILABLE);
        f.Result(Ydb::StatusIds::UNAVAILABLE);
        for (ui64 cookie : {44, 45, 46}) {
            f.Setup(cookie);
        }
        f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
        QueueToken(f, TTokenStatus::ECode::NOT_READY);
        f.Runtime.SimulateSleep(TDuration::Seconds(9));
        QueueToken(f);
        auto probe = f.Take(f.Setups);
        UNIT_ASSERT(f.Setups.empty());
        auto scheduled = f.Runtime.CaptureScheduledEvents();
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(9));
        QueueReply<TControl::TEvSetupDelegationResponse>(f, *failed);
        QueueReply<TControl::TEvSetupDelegationResponse>(f, *probe);
        f.Runtime.AdvanceCurrentTime(mailboxDelay);
        const auto now = TInstant::MicroSeconds(f.Now().GetValue());
        for (const auto& item : scheduled) {
            if (item.Deadline <= now) {
                Publish(f, item);
            }
        }
        f.Until([&] { return !f.Results.empty(); });
        UNIT_ASSERT_VALUES_EQUAL_C(f.Results.front().Result.Status, Ydb::StatusIds::SUCCESS,
            f.Results.front().Result.Issues.ToOneLineString());
        f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
    }

    Y_UNIT_TEST(ObsoleteReplyCannotStealRecoveryFromQueuedSuccess) {
        TFixture f;
        ProcessQueuedRecoverySuccess(f, TDuration::Seconds(3));
        UNIT_ASSERT_VALUES_EQUAL_C(f.Setups.size(), 2,
            "Queued successful recovery must release both remaining callers");
    }

    Y_UNIT_TEST(QueuedSuccessAfterProbeExpiryRequiresAnotherRecoveryCall) {
        TFixture f;
        ProcessQueuedRecoverySuccess(f, TDuration::Seconds(6));
        UNIT_ASSERT_VALUES_EQUAL(f.Setups.size(), 1);
        auto replacement = f.Take(f.Setups);
        const auto recoveredAt = f.Now();
        QueueReply<TControl::TEvSetupDelegationResponse>(f, *replacement);
        auto remaining = f.Take(f.Setups);
        UNIT_ASSERT_VALUES_EQUAL(f.Now(), recoveredAt);
        QueueReply<TControl::TEvSetupDelegationResponse>(f, *remaining);
        f.Until([&] { return f.Results.size() == 3; });
        for (const auto& result : f.Results) {
            UNIT_ASSERT_VALUES_EQUAL(result.Result.Status, Ydb::StatusIds::SUCCESS);
        }
    }

    Y_UNIT_TEST(GateAndAttemptTimeoutKeepEventOrder) {
        enum class EOrder {
            GateFirst,
            AttemptTimeoutFirst,
        };
        for (auto order : {EOrder::GateFirst, EOrder::AttemptTimeoutFirst}) {
            TFixture f;
            QueueToken(f);
            f.Setup();
            auto failed = f.Take(f.Setups);
            QueueReply<TControl::TEvSetupDelegationResponse>(f, *failed, false, grpc::StatusCode::UNAVAILABLE);
            f.Result(Ydb::StatusIds::UNAVAILABLE);
            const auto deadline = f.Now() + TIamDelegationSettings::RequestRetryTimeout;
            f.Setup(44);
            f.Runtime.SimulateSleep(TDuration::MilliSeconds(500));
            f.Revoke(45);
            f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
            auto scheduled = f.Runtime.CaptureScheduledEvents();
            const auto gateLimit = TInstant::MicroSeconds((f.Now() + TDuration::Seconds(2)).GetValue());
            f.Runtime.AdvanceCurrentTime(deadline - f.Now());
            for (bool gate : {order == EOrder::GateFirst, order != EOrder::GateFirst}) {
                for (const auto& item : scheduled) {
                    if (item.Deadline <= TInstant::MicroSeconds(deadline.GetValue()) && (item.Deadline < gateLimit) == gate) {
                        Publish(f, item);
                    }
                }
            }
            const auto result = f.Result(Ydb::StatusIds::TIMEOUT, 44);
            UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), "before dispatch");
            UNIT_ASSERT(f.Setups.empty());
            auto next = f.Take(f.Revokes);
            UNIT_ASSERT_VALUES_EQUAL(f.Now(), deadline);
            QueueReply<TControl::TEvRevokeDelegationResponse>(f, *next);
            f.Result(Ydb::StatusIds::SUCCESS, 45);
        }
    }

    Y_UNIT_TEST(ExpiringBackoffOwnerWakesSuccessorBeforeNextMailboxEvent) {
        TFixture f;
        QueueToken(f);
        for (size_t i = 0; i < 10; ++i) {
            f.Runtime.SimulateSleep(TDuration::Seconds(30));
            f.Setup();
            auto failed = f.Take(f.Setups);
            QueueReply<TControl::TEvSetupDelegationResponse>(f, *failed, false, grpc::StatusCode::UNAVAILABLE);
            f.Result(Ydb::StatusIds::UNAVAILABLE);
        }
        f.Runtime.SimulateSleep(TDuration::Seconds(30));
        f.Setup();
        auto failingProbe = f.Take(f.Setups);
        const auto ownerStarted = f.Now();
        f.Setup(44);
        f.Runtime.SimulateSleep(TDuration::Seconds(1));
        QueueReply<TControl::TEvSetupDelegationResponse>(f, *failingProbe, false, grpc::StatusCode::UNAVAILABLE);
        f.Result(Ydb::StatusIds::UNAVAILABLE);
        f.Runtime.SimulateSleep(TDuration::Seconds(29));
        auto setup = [&](TString referrer, ui64 cookie) {
            auto spec = TFixture::Spec();
            spec.ReferrerId = std::move(referrer);
            f.Runtime.Send(new IEventHandle(f.Service, f.Sender,
                new TEvIamDelegation::TEvSetupDelegation(spec, "user-subject"), 0, cookie), 0, true);
        };
        setup("successor", 45);
        f.Runtime.SimulateSleep(TDuration::MicroSeconds(1));
        auto scheduled = f.Runtime.CaptureScheduledEvents();
        const auto ownerTimeout = TInstant::MicroSeconds((ownerStarted + TIamDelegationSettings::RequestRetryTimeout).GetValue());
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(47));
        size_t ownerTimers = 0;
        for (const auto& item : scheduled) {
            if (item.Event->Recipient == f.Service && item.Deadline == ownerTimeout) {
                Publish(f, item);
                ++ownerTimers;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(ownerTimers, 1);
        setup("newcomer", 46);
        const auto now = TInstant::MicroSeconds(f.Now().GetValue());
        for (const auto& item : scheduled) {
            if (item.Deadline <= now) {
                Publish(f, item);
            }
        }
        f.Result(Ydb::StatusIds::TIMEOUT, 44);
        auto next = f.Take(f.Setups);
        UNIT_ASSERT_VALUES_EQUAL(next->Get<TControl::TEvSetupDelegationRequest>()->Request.referrer().id(), "successor");
        QueueReply<TControl::TEvSetupDelegationResponse>(f, *next);
        f.Result(Ydb::StatusIds::SUCCESS, 45);
    }

    Y_UNIT_TEST(QueuedRepliesAtUnpublishedCallerDeadlineTimeOut) {
        enum class EReply {
            Setup,
            Poll,
            RevokePoll,
            Undelivered,
        };
        using EOutcome = EDelegationOperationOutcome;
        using TReceipt = ydb::yc::priv::operation::Operation;
        TReceipt pending;
        pending.set_id("operation");
        auto missingResult = pending;
        missingResult.set_done(true);
        auto success = missingResult;
        success.mutable_response()->PackFrom(google::protobuf::Empty{});
        auto failed = missingResult;
        failed.mutable_error()->set_code(grpc::StatusCode::PERMISSION_DENIED);
        auto successCodedError = missingResult;
        successCodedError.mutable_error()->set_code(grpc::StatusCode::OK);
        auto invalidCode = missingResult;
        invalidCode.mutable_error()->set_code(17);
        auto absent = missingResult;
        *absent.mutable_error() = AbsentReferenceError();
        auto mismatched = success;
        mismatched.set_id("other-operation");
        auto missingId = success;
        missingId.clear_id();

        const struct {
            EReply Reply;
            const TReceipt& Receipt;
            EOutcome Outcome;
            TStringBuf IamOperationId;
            grpc::StatusCode Code = grpc::StatusCode::OK;
        } cases[] = {
            {EReply::Setup, success, EOutcome::Succeeded, "operation"},
            {EReply::Setup, failed, EOutcome::Failed, "operation"},
            {EReply::Setup, pending, EOutcome::Accepted, "operation"},
            {EReply::Setup, missingResult, EOutcome::Accepted, "operation"},
            {EReply::Setup, successCodedError, EOutcome::Accepted, "operation"},
            {EReply::Setup, invalidCode, EOutcome::Accepted, "operation"},
            {EReply::Setup, missingId, EOutcome::Unknown, ""},
            {EReply::Poll, success, EOutcome::Succeeded, "operation"},
            {EReply::Poll, failed, EOutcome::Failed, "operation"},
            {EReply::Poll, pending, EOutcome::Accepted, "operation"},
            {EReply::Poll, missingResult, EOutcome::Accepted, "operation"},
            {EReply::Poll, successCodedError, EOutcome::Accepted, "operation"},
            {EReply::Poll, invalidCode, EOutcome::Accepted, "operation"},
            {EReply::Poll, mismatched, EOutcome::Accepted, "operation"},
            {EReply::Poll, missingId, EOutcome::Accepted, "operation"},
            {EReply::RevokePoll, absent, EOutcome::Succeeded, "operation"},
            {EReply::Setup, success, EOutcome::Failed, "", grpc::StatusCode::PERMISSION_DENIED},
            {EReply::Setup, success, EOutcome::Unknown, "", grpc::StatusCode::UNAVAILABLE},
            {EReply::Undelivered, {}, EOutcome::Failed, ""},
        };
        for (const auto& [reply, receipt, outcome, operationId, code] : cases) {
            TFixture f;
            auto queueResult = [&](const IEventHandle& request, auto response) {
                response->Status.GRpcStatusCode = code;
                response->Response = receipt;
                f.Runtime.Send(new IEventHandle(request.Sender, request.Recipient, response.Release(), 0, request.Cookie), 0, true);
            };
            TMonotonic deadline;
            const bool polling = reply == EReply::Poll || reply == EReply::RevokePoll;
            if (polling) {
                deadline = f.BeginPolling(reply == EReply::RevokePoll ? EDelegationAction::Revoke : EDelegationAction::Setup);
                auto request = f.Take(f.Polls);
                queueResult(*request, MakeHolder<TOperation::TEvGetOperationResponse>());
            } else {
                QueueToken(f);
                deadline = f.Now() + TIamDelegationSettings::RequestRetryTimeout;
                f.Setup();
                auto request = f.Take(f.Setups);
                if (reply == EReply::Undelivered) {
                    f.Runtime.Send(new IEventHandle(request->Sender, request->Recipient,
                        new TEvents::TEvUndelivered(request->GetTypeRewrite(), TEvents::TEvUndelivered::ReasonActorUnknown),
                        0, request->Cookie), 0, true);
                } else {
                    queueResult(*request, MakeHolder<TControl::TEvSetupDelegationResponse>());
                }
            }
            auto timers = f.Runtime.CaptureScheduledEvents();
            UNIT_ASSERT(!timers.empty());
            f.Runtime.AdvanceCurrentTime(deadline - f.Now() - TDuration::MicroSeconds(1));
            f.Runtime.AdvanceWithoutPublishing(TDuration::MicroSeconds(1));
            const auto result = f.Result(Ydb::StatusIds::TIMEOUT, reply == EReply::RevokePoll ? 43 : 42);
            UNIT_ASSERT_C(result.Result.Outcome == outcome, receipt.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(result.Result.IamOperationId, operationId);
            UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), polling ? "polling deadline" : "response deadline");
            f.Runtime.SimulateSleep(TIamDelegationSettings::OperationPollTimeout);
            UNIT_ASSERT(f.Setups.empty() && f.Revokes.empty());
            UNIT_ASSERT_VALUES_EQUAL(f.PollTimes.size(), polling ? 1u : 0u);
        }
    }

    Y_UNIT_TEST(UnknownReplyAfterAbsoluteDeadlineReportsTimeout) {
        TFixture f;
        QueueToken(f);
        f.Setup();
        auto request = f.Take(f.Setups);
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(61));
        f.Runtime.Send(new IEventHandle(f.Service, request->Recipient, new TEvents::TEvPing(), 0, request->Cookie), 0, true);
        const auto result = f.Result(Ydb::StatusIds::TIMEOUT);
        UNIT_ASSERT_STRING_CONTAINS(result.Result.Issues.ToOneLineString(), "outcome is unknown");
    }
}

Y_UNIT_TEST_SUITE(IamDelegationSettings) {
    Y_UNIT_TEST(ProtobufAndReplicationFallbackPreserveIdentity) {
        NKikimrProto::TIamDelegationConfig config;
        config.SetServiceControlEndpoint("control");
        config.SetSystemTokenName("system-account");
        NKikimrReplication::TReplicationDefaults defaults;
        auto& shared = *defaults.MutableIamServiceControl();
        shared.SetEndpoint("token");
        shared.SetServiceId("ydb");
        shared.SetMicroserviceId("data-plane");
        shared.SetResourceType("resource-manager.cloud");
        shared.SetEnableSsl(false);
        const auto settings = TIamDelegationSettings::FromConfig(config, defaults);
        UNIT_ASSERT(settings.ValidateForDelegation().empty());
        UNIT_ASSERT_VALUES_EQUAL(settings.Config.GetTokenServiceEndpoint(), "token");
        UNIT_ASSERT_VALUES_EQUAL(settings.Config.GetServiceId(), "ydb");
        UNIT_ASSERT_VALUES_EQUAL(settings.Config.GetMicroserviceId(), "data-plane");
        UNIT_ASSERT_VALUES_EQUAL(settings.Config.GetResourceType(), "resource-manager.cloud");
        UNIT_ASSERT_VALUES_EQUAL(settings.Config.GetSystemTokenName(), "system-account");
        UNIT_ASSERT(settings.Config.GetEnableSsl());
        UNIT_ASSERT(!settings.Config.HasEnableSsl());
        UNIT_ASSERT(!config.HasServiceId());

        config.GetReflection()->MutableUnknownFields(&config)->AddLengthDelimited(50000, "future-config");
        config.SetEnableSsl(true);
        config.SetTokenServiceEndpoint("own-token");
        config.SetServiceId("own-service");
        config.SetMicroserviceId("own-microservice");
        config.SetResourceType("own-resource");
        const auto explicitSettings = TIamDelegationSettings::FromConfig(config, defaults);
        UNIT_ASSERT_VALUES_EQUAL(explicitSettings.Config.SerializeAsString(), config.SerializeAsString());
        const auto copy = TIamDelegationSettings::FromConfig(config);
        UNIT_ASSERT_VALUES_EQUAL(copy.Config.SerializeAsString(), config.SerializeAsString());
    }

    Y_UNIT_TEST(PlaintextControlPlaneRequiresALocalUnixSocket) {
        NTesting::TScopedEnvironment noAddressProxy("GRPC_ADDRESS_HTTP_PROXY", "");
        TIamDelegationSettings settings;
        auto& iam = settings.Config;
        iam.SetServiceId("ydb");
        iam.SetMicroserviceId("data-plane");
        iam.SetResourceType("resource-manager.cloud");
        iam.SetSystemTokenName("system-account");
        iam.SetEnableSsl(false);
        for (const auto* endpoint : {"iam.example:443", "127.0.0.1:443", "[::1]:443", "dns:///localhost:443",
                "unix-abstract:iam", "unix:relative.sock", "unix://host/tmp/iam.sock", "unix:/tmp/a,/tmp/b"}) {
            iam.SetServiceControlEndpoint(endpoint);
            UNIT_ASSERT_STRING_CONTAINS(settings.ValidateForDelegation(), "TLS");
        }
        iam.SetServiceControlEndpoint("unix:///tmp/iam.sock");
        UNIT_ASSERT(settings.ValidateForDelegation().empty());
        NTesting::TScopedEnvironment addressProxy("GRPC_ADDRESS_HTTP_PROXY", "127.0.0.1:8080");
        UNIT_ASSERT_STRING_CONTAINS(settings.ValidateForDelegation(), "TLS");
        iam.SetEnableSsl(true);
        iam.SetServiceControlEndpoint("iam.example:443");
        UNIT_ASSERT(settings.ValidateForDelegation().empty());
    }

    Y_UNIT_TEST(ReplicationTlsDoesNotOverrideTheControlPlaneSetting) {
        NKikimrProto::TIamDelegationConfig config;
        config.SetServiceControlEndpoint("unix:/run/iam.sock");
        config.SetEnableSsl(false);
        NKikimrReplication::TReplicationDefaults defaults;
        defaults.MutableIamServiceControl()->SetEndpoint("token");
        defaults.MutableIamServiceControl()->SetEnableSsl(true);
        const auto settings = TIamDelegationSettings::FromConfig(config, defaults);
        UNIT_ASSERT(settings.Config.HasEnableSsl());
        UNIT_ASSERT(!settings.Config.GetEnableSsl());
    }

    Y_UNIT_TEST(ValidationRequiresControlPlaneAndSystemToken) {
        NKikimrProto::TIamDelegationConfig config;
        config.SetServiceId("ydb");
        config.SetMicroserviceId("data-plane");
        config.SetResourceType("resource-manager.cloud");
        auto settings = TIamDelegationSettings::FromConfig(config);
        UNIT_ASSERT_STRING_CONTAINS(settings.ValidateForDelegation(), "ServiceControlEndpoint");
        UNIT_ASSERT_STRING_CONTAINS(settings.ValidateForDelegation(), "SystemTokenName");
        config.SetServiceControlEndpoint("control");
        config.SetSystemTokenName("system-account");
        settings = TIamDelegationSettings::FromConfig(config);
        UNIT_ASSERT(settings.ValidateForDelegation().empty());
    }
}

}
