#include <ydb/core/base/iam_delegation.h>
#include <ydb/core/security/iam_delegation/iam_errors.h>
#include <ydb/core/security/iam_delegation/iam_delegation_service.h>
#include <ydb/core/security/iam_delegation/settings.h>
#include <ydb/core/security/token_manager/token_manager.h>

#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/testlib/service_mocks/operation_service_mock.h>
#include <ydb/library/testlib/service_mocks/service_control_service_mock.h>

#include <library/cpp/testing/common/scope.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/tempdir.h>

#include <grpcpp/server_builder.h>
#include <utility>

namespace NKikimr::NIamDelegation {

using namespace NActors;

namespace {

class TFakeTokenManager : public TActor<TFakeTokenManager> {
public:
    explicit TFakeTokenManager(TString error = {})
        : TActor(&TThis::StateWork)
        , Error(std::move(error))
    {}

    STRICT_STFUNC(StateWork,
        hFunc(TEvTokenManager::TEvSubscribeUpdateToken, Handle);
        cFunc(TEvents::TEvPoison::EventType, PassAway);
    )

private:
    void Handle(TEvTokenManager::TEvSubscribeUpdateToken::TPtr& ev) {
        const TEvTokenManager::TStatus status{Error.empty() ? TEvTokenManager::TStatus::ECode::SUCCESS : TEvTokenManager::TStatus::ECode::ERROR, Error};
        Send(ev->Sender, new TEvTokenManager::TEvUpdateToken(ev->Get()->Id, "ssa-token", status));
    }

    const TString Error;
};

struct TFixture {
    TTestActorRuntimeBase Runtime{1, true};
    TActorId Sender;

    TTempDir IamSocketDir = TTempDir::NewTempDir("/tmp");
    NTesting::TScopedEnvironment NoAddressProxy{"GRPC_ADDRESS_HTTP_PROXY", ""};
    TServiceControlServiceMock ServiceControlMock;
    TOperationServiceMock OperationMock;
    std::unique_ptr<grpc::Server> IamServer;

    TIamDelegationSettings Settings;

    TFixture() {
        Runtime.SetupNodeSubSystems = [this](ui32, TActorSystemSetup*) {
            Runtime.AppendToLogSettings(NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX,
                NKikimrServices::EServiceKikimr_Name<NLog::EComponent>);
        };
        Runtime.Initialize();
        Runtime.SetLogPriority(NKikimrServices::IAM_DELEGATION, NLog::PRI_DEBUG);
        Sender = Runtime.AllocateEdgeActor();

        const TString endpoint = "unix:" + (IamSocketDir.Path() / "iam.sock").GetPath();
        {
            grpc::ServerBuilder builder;
            builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
            builder.RegisterService(&ServiceControlMock);
            builder.RegisterService(&OperationMock);
            IamServer = builder.BuildAndStart();
            UNIT_ASSERT(IamServer);
        }

        Settings.Config.SetServiceControlEndpoint(endpoint);
        Settings.Config.SetEnableSsl(false);
        Settings.Config.SetServiceId("ydb");
        Settings.Config.SetMicroserviceId("data-plane");
        Settings.Config.SetResourceType("resource-manager.cloud");
        Settings.Config.SetSystemTokenName("delegation-system-account");

        ServiceControlMock.ExpectedAuthorization = "Bearer ssa-token";
    }

    ~TFixture() {
        IamServer->Shutdown();
        IamServer->Wait();
    }

    TActorId StartDelegationService(const TString& tokenError = {}) {
        Runtime.RegisterService(MakeTokenManagerID(), Runtime.Register(new TFakeTokenManager(tokenError)));
        const TActorId id = Runtime.Register(CreateIamDelegationService(Settings, CreateDefaultMonotonicTimeProvider()));
        Runtime.RegisterService(MakeIamDelegationServiceId(), id);
        return id;
    }

    static TDelegationSpec Spec(const TString& sa = "sa-1", const TString& referrer = "ref-1") {
        TDelegationSpec spec;
        spec.ServiceAccountId = sa;
        spec.CloudId = "cloud-1";
        spec.ReferrerId = referrer;
        return spec;
    }

    template <class TResultEv>
    TDelegationResult Call(const TActorId& service, IEventBase* request) {
        Runtime.Send(new IEventHandle(service, Sender, request, 0, 42));
        TAutoPtr<IEventHandle> handle;
        auto* result = Runtime.GrabEdgeEvent<TResultEv>(handle, TDuration::Seconds(120));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, 42u);
        return result->Result;
    }

    TDelegationResult Setup(const TActorId& service, const TDelegationSpec& spec) {
        return Call<TEvIamDelegation::TEvSetupDelegationResult>(service, new TEvIamDelegation::TEvSetupDelegation(spec, "user-1"));
    }

    TDelegationResult Revoke(const TActorId& service, const TDelegationSpec& spec) {
        return Call<TEvIamDelegation::TEvRevokeDelegationResult>(service, new TEvIamDelegation::TEvRevokeDelegation(spec));
    }

    TDelegationResult Setup(const TDelegationSpec& spec = Spec()) {
        return Setup(DefaultService(), spec);
    }

    TDelegationResult Revoke(const TDelegationSpec& spec = Spec()) {
        return Revoke(DefaultService(), spec);
    }

    TActorId DefaultService() {
        if (!Service) {
            Service = StartDelegationService();
        }
        return Service;
    }

    TActorId Service;
};

void ExpectSuccess(const TDelegationResult& result) {
    UNIT_ASSERT_C(result.IsSuccess(), result.Issues.ToOneLineString());
}

void ExpectError(const TDelegationResult& result, Ydb::StatusIds::StatusCode status, TStringBuf text = {}) {
    UNIT_ASSERT_VALUES_EQUAL_C(result.Status, status, result.Issues.ToOneLineString());
    UNIT_ASSERT_STRING_CONTAINS(result.Issues.ToOneLineString(), text);
}

}

Y_UNIT_TEST_SUITE(IamDelegationService) {
    Y_UNIT_TEST(SetupDone) {
        TFixture f;
        ExpectSuccess(f.Setup());
        UNIT_ASSERT_VALUES_EQUAL(f.ServiceControlMock.SetupCalls(), 1u);
        const auto call = f.ServiceControlMock.LastCall().Setup;
        UNIT_ASSERT_VALUES_EQUAL(call.service_id(), "ydb");
        UNIT_ASSERT_VALUES_EQUAL(call.microservice_id(), "data-plane");
        UNIT_ASSERT_VALUES_EQUAL(call.resource().id(), "cloud-1");
        UNIT_ASSERT_VALUES_EQUAL(call.resource().type(), "resource-manager.cloud");
        UNIT_ASSERT_VALUES_EQUAL(call.target_service_account_id(), "sa-1");
        UNIT_ASSERT_VALUES_EQUAL(call.referrer().id(), "ref-1");
        UNIT_ASSERT_VALUES_EQUAL(call.referrer().type(), "ydb.secret");
        UNIT_ASSERT_VALUES_EQUAL(call.on_behalf_of_subject_id(), "user-1");
        UNIT_ASSERT_VALUES_EQUAL(f.OperationMock.GetCalls.load(), 0u);
    }

    Y_UNIT_TEST(RevokeAndNotFound) {
        TFixture f;
        ExpectSuccess(f.Revoke());
        UNIT_ASSERT_VALUES_EQUAL(f.ServiceControlMock.RevokeCalls(), 1u);
        const auto call = f.ServiceControlMock.LastCall();
        UNIT_ASSERT_VALUES_EQUAL(call.Method, "RevokeDelegation");
        UNIT_ASSERT_VALUES_EQUAL(call.Revoke.referrer().id(), "ref-1");
        UNIT_ASSERT_VALUES_EQUAL(call.Revoke.target_service_account_id(), "sa-1");

        f.ServiceControlMock.FailCount = 1;
        f.ServiceControlMock.FailStatus = grpc::StatusCode::NOT_FOUND;
        f.ServiceControlMock.FailureType = "DELEGATION_REFERENCE_NOT_FOUND";
        ExpectSuccess(f.Revoke());
    }

    Y_UNIT_TEST(RevokePropagatesUnclassifiedOrUnrelatedNotFound) {
        TFixture f;
        f.ServiceControlMock.FailStatus = grpc::StatusCode::NOT_FOUND;
        for (const auto* reason : {"SERVICE_NOT_FOUND", ""}) {
            f.ServiceControlMock.FailCount = 1;
            f.ServiceControlMock.FailureType = reason;
            ExpectError(f.Revoke(), Ydb::StatusIds::NOT_FOUND, "gRPC status");
        }
        UNIT_ASSERT_VALUES_EQUAL(f.ServiceControlMock.RevokeCalls(), 2u);
    }

    Y_UNIT_TEST(InvalidServiceOrResourceTypeNamesTheConfigurationField) {
        TFixture f;
        for (const auto& [reason, field] : {std::pair{"SERVICE_NOT_FOUND", "MicroserviceId"},
                                           std::pair{"BAD_RESOURCE_TYPE", "ResourceType"}}) {
            f.ServiceControlMock.FailCount = 1;
            f.ServiceControlMock.FailStatus = grpc::StatusCode::NOT_FOUND;
            f.ServiceControlMock.FailureType = reason;
            const auto result = f.Revoke();
            ExpectError(result, Ydb::StatusIds::NOT_FOUND, reason);
            UNIT_ASSERT_STRING_CONTAINS(result.Issues.ToOneLineString(), field);
        }
        f.ServiceControlMock.FailCount = 1;
        f.ServiceControlMock.FailStatus = grpc::StatusCode::FAILED_PRECONDITION;
        f.ServiceControlMock.FailureType = "BAD_RESOURCE_TYPE";
        const auto invalidSetup = f.Setup();
        ExpectError(invalidSetup, Ydb::StatusIds::BAD_REQUEST, "BAD_RESOURCE_TYPE");
        UNIT_ASSERT(invalidSetup.Outcome == EDelegationOperationOutcome::Failed);
        UNIT_ASSERT(invalidSetup.IamOperationId.empty());
        f.ServiceControlMock.FailCount = 1;
        const auto invalidRevoke = f.Revoke();
        ExpectError(invalidRevoke, Ydb::StatusIds::BAD_REQUEST, "BAD_RESOURCE_TYPE");
        UNIT_ASSERT(invalidRevoke.Outcome == EDelegationOperationOutcome::Failed);
        UNIT_ASSERT(invalidRevoke.IamOperationId.empty());
    }

    Y_UNIT_TEST(OperationIsPolled) {
        TFixture f;
        f.ServiceControlMock.NotDoneCount = 2;
        f.OperationMock.GetsUntilDone = 3;
        ExpectSuccess(f.Setup());
        UNIT_ASSERT_VALUES_EQUAL(f.OperationMock.GetCalls.load(), 3u);
        ExpectSuccess(f.Revoke());
        UNIT_ASSERT_VALUES_EQUAL(f.OperationMock.GetCalls.load(), 6u);
    }

    Y_UNIT_TEST(OperationErrorIsMapped) {
        TFixture f;
        f.ServiceControlMock.OperationErrorCount = 1;
        ExpectError(f.Setup(), Ydb::StatusIds::UNAUTHORIZED, "iam.serviceAccounts.use");
        UNIT_ASSERT_VALUES_EQUAL(f.OperationMock.GetCalls.load(), 0u);

        f.ServiceControlMock.NotDoneCount = 1;
        f.OperationMock.OperationError = "permission denied";
        ExpectError(f.Setup(), Ydb::StatusIds::UNAUTHORIZED, "iam.serviceAccounts.use");
        UNIT_ASSERT_VALUES_EQUAL(f.OperationMock.GetCalls.load(), 1u);
    }

    Y_UNIT_TEST(IamFailuresAreExplained) {
        TFixture f;
        f.ServiceControlMock.FailCount = 1;
        f.ServiceControlMock.FailStatus = grpc::StatusCode::FAILED_PRECONDITION;
        f.ServiceControlMock.FailureType = "BAD_SERVICE_ACCOUNT_CLOUD";
        auto result = f.Setup();
        ExpectError(result, Ydb::StatusIds::BAD_REQUEST, "BAD_SERVICE_ACCOUNT_CLOUD");
        UNIT_ASSERT(result.Outcome == EDelegationOperationOutcome::Failed);
        UNIT_ASSERT(result.IamOperationId.empty());
        UNIT_ASSERT_STRING_CONTAINS(result.Issues.ToOneLineString(), "set RESOURCE to the cloud of the service account");
        UNIT_ASSERT_VALUES_EQUAL(f.ServiceControlMock.SetupCalls(), 1u);

        f.ServiceControlMock.OperationErrorCount = 1;
        f.ServiceControlMock.FailureType = "SERVICE_NOT_ENABLED";
        result = f.Setup();
        ExpectError(result, Ydb::StatusIds::UNAUTHORIZED, "SERVICE_NOT_ENABLED");
        UNIT_ASSERT_STRING_CONTAINS(result.Issues.ToOneLineString(), "YDB service is not enabled");
    }

    Y_UNIT_TEST(AmbiguousMutationIsNotReplayed) {
        for (const auto status : {grpc::StatusCode::DEADLINE_EXCEEDED,
                grpc::StatusCode::RESOURCE_EXHAUSTED, grpc::StatusCode::UNKNOWN,
                grpc::StatusCode::INTERNAL, grpc::StatusCode::ABORTED}) {
            TFixture f;
            f.ServiceControlMock.FailStatus = status;
            f.ServiceControlMock.FailCount = 1;
            const auto result = f.Setup();
            ExpectError(result, MapGrpcStatus(status), "gRPC status");
            UNIT_ASSERT(!result.Issues.ToOneLineString().Contains("injected"));
            UNIT_ASSERT_VALUES_EQUAL(f.ServiceControlMock.SetupCalls(), 1u);
        }
    }

    Y_UNIT_TEST(PermissionRefusalDoesNotBlockIndependentBinding) {
        TFixture f;
        f.ServiceControlMock.FailStatus = grpc::StatusCode::PERMISSION_DENIED;
        f.ServiceControlMock.FailCount = 1;
        auto refused = f.Setup();
        ExpectError(refused, Ydb::StatusIds::UNAUTHORIZED, "iam.serviceAccounts.use");
        UNIT_ASSERT_STRING_CONTAINS(refused.Issues.ToOneLineString(), "iam.serviceAccounts.use");
        ExpectSuccess(f.Setup(f.Spec("another-account")));
        UNIT_ASSERT_VALUES_EQUAL(f.ServiceControlMock.SetupCalls(), 2u);
    }

    Y_UNIT_TEST(SystemTokenFailure) {
        TFixture f;
        ExpectError(f.Setup(f.StartDelegationService("metadata is down"), f.Spec()),
            Ydb::StatusIds::UNAVAILABLE, "system service account token is unavailable");
        UNIT_ASSERT_VALUES_EQUAL(f.ServiceControlMock.SetupCalls(), 0u);
    }

}

}
