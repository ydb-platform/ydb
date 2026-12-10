#include <ydb/core/testlib/test_client.h>
#include <ydb/core/testlib/audit_helpers/audit_helper.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/grpc_services/grpc_request_check_actor.h>
#include <ydb/core/grpc_services/base/http_database_access_verdict.h>
#include <ydb/core/grpc_services/counters/proxy_counters.h>
#include <ydb/core/tx/scheme_board/events.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/library/testlib/service_mocks/access_service_mock.h>
#include <ydb/library/cloud_permissions/cloud_permissions.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>

using namespace NKikimr;
using namespace Tests;

namespace {

struct TTestSetup {
    TPortManager PortManager;
    const ui16 KikimrPort;
    const TString AccessServiceEndpoint;
    TTicketParserAccessServiceMock AccessServiceMock;
    std::unique_ptr<grpc::Server> AccessServiceServer;
    std::unique_ptr<TServer> Server;
    // Keep request-check counters independent of resets by TLabelsMaintainer
    NMonitoring::TDynamicCounterPtr GrpcCounters = MakeIntrusive<NMonitoring::TDynamicCounters>();
    TActorId FakeMonActor;
    TSchemeBoardEvents::TDescribeSchemeResult DescribeSchemeResult;
    TVector<std::pair<TString, TString>> RootAttributes;
    const TString UserSid;
    const TString DbPath;

    static const TString PeerName;
    static const TString CloudId;
    static const TString FolderId;
    static const TString DatabaseId;
    static const TString ClusterCloudId;
    static const TString ClusterFolderId;
    static const TString GizmoId;

    static const THashSet<TString> GizmoPermissions;
    static const THashSet<TString> ClusterPermissions;

    TTestSetup(const TString& userSid, const TString& dbPath, const std::vector<std::pair<TString, TString>>& userAttributes,
        bool useRealThreads = false, std::shared_ptr<std::vector<std::string>> auditLines = {})
        : KikimrPort(PortManager.GetPort(2134))
        , AccessServiceEndpoint("localhost:" + ToString(PortManager.GetPort(4284)))
        , Server(std::make_unique<TServer>(GetSettings(useRealThreads, std::move(auditLines))))
        , UserSid(userSid)
        , DbPath(dbPath)
    {
        StartAccessServiceMock();
        StartYdb();
        InitializeDb(userAttributes);
    }

    TTestActorRuntime* GetRuntime() {
        return Server->GetRuntime();
    }

    TServerSettings GetSettings(bool useRealThreads, std::shared_ptr<std::vector<std::string>> auditLines) {
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseAccessService(true);
        authConfig.SetAccessServiceType("Yandex_v2");
        authConfig.SetUseAccessServiceApiKey(false);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(AccessServiceEndpoint);
        authConfig.SetUseStaff(false);

        auto settings = TServerSettings(KikimrPort, authConfig);
        settings.SetUseRealThreads(useRealThreads);
        settings.SetAuditLogBackendLines(std::move(auditLines));
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        return settings;
    }

    void StartAccessServiceMock() {
        InitAccessServiceMock();
        grpc::ServerBuilder accessServiceServerBuilder;
        accessServiceServerBuilder.AddListeningPort(AccessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&AccessServiceMock);
        AccessServiceServer = accessServiceServerBuilder.BuildAndStart();
    }

    void InitAccessServiceMock() {
        AccessServiceMock.AllowedResourceIds = {
            CloudId,
            FolderId,
            DatabaseId,
            ClusterCloudId,
            ClusterFolderId,
            GizmoId
        };

        AccessServiceMock.AllowedUserPermissions.clear();
        for (const auto& permission : NCloudPermissions::TCloudPermissions<NCloudPermissions::EType::DEFAULT>::Get()) {
            AccessServiceMock.AllowedUserPermissions.insert(UserSid + "-" + permission);
        }
        for (const auto& permission : GizmoPermissions) {
            AccessServiceMock.AllowedUserPermissions.insert(UserSid + "-" + permission);
        }
        for (const auto& permission : ClusterPermissions) {
            AccessServiceMock.AllowedUserPermissions.insert(UserSid + "-" + permission);
        }
    }

    void StartYdb() {
        TTestActorRuntime* runtime = Server->GetRuntime();
        runtime->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        runtime->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        runtime->SetLogPriority(NKikimrServices::GRPC_PROXY_NO_CONNECT_ACCESS, NLog::PRI_DEBUG);
        runtime->SetLogPriority(NKikimrServices::GRPC_SERVER, NLog::PRI_DEBUG);
        runtime->GetAppData().EnforceUserTokenRequirement = true;
        FakeMonActor = runtime->AllocateEdgeActor();
    }

    void InitializeDb(const std::vector<std::pair<TString, TString>>& userAttributes) {
        DescribeSchemeResult.SetPath(DbPath);
        auto pathDescription = DescribeSchemeResult.MutablePathDescription();
        for (const auto& [key, value] : userAttributes) {
            auto userAttribute = pathDescription->AddUserAttributes();
            userAttribute->SetKey(key);
            userAttribute->SetValue(value);
        }

        RootAttributes =  {
            {"cloud_id", ClusterCloudId},
            {"folder_id", ClusterFolderId}
        };
    }

    template <typename TEvType>
    void RequestCheckActor(std::unique_ptr<TEvType>&& ev) {
        NACLib::TSecurityObject object("owner", false);
        object.AddAccess(NACLib::EAccessType::Allow, NACLib::EAccessRights::ConnectDatabase, UserSid);
        TIntrusivePtr<TSecurityObject> securityObject = MakeIntrusive<TSecurityObject>(object.GetOwnerSID(), object.GetACL().SerializeAsString(), false);

        std::unique_ptr<IEventHandle> ieh = std::make_unique<IEventHandle>(NGRpcService::CreateGRpcRequestProxyId(),
            FakeMonActor,
            ev.release(),
            IEventHandle::FlagTrackDelivery);

        TAutoPtr<TEventHandle<TEvType>> request = reinterpret_cast<TEventHandle<TEvType>*>(ieh.release());

        TTestActorRuntime* runtime = Server->GetRuntime();
        TActorId fakeGrpcRequestProxy = runtime->AllocateEdgeActor();
        runtime->Register(CreateGrpcRequestCheckActor<TEvType>(fakeGrpcRequestProxy,
            DescribeSchemeResult,
            securityObject,
            request,
            NGRpcService::CreateGRpcProxyCounters(GrpcCounters), // Counters
            false,
            RootAttributes,
            nullptr, // FacilityProvider
            {
                .UseAccessService = true,
                .NeedClusterAccessResourceCheck = true,
                .AccessServiceType = runtime->GetAppData().AuthConfig.GetAccessServiceType()
            }));
    }
};

const TString TTestSetup::PeerName = "ipv4:192.168.0.101:2135";
const TString TTestSetup::CloudId = "cloud12345";
const TString TTestSetup::FolderId = "folder12345";
const TString TTestSetup::DatabaseId = "database12345";
const TString TTestSetup::ClusterCloudId = "cluster.cloud98765";
const TString TTestSetup::ClusterFolderId = "cluster.folder98765";
const TString TTestSetup::GizmoId = "gizmo";

const THashSet<TString> TTestSetup::GizmoPermissions {
    "ydb.developerApi.get",
    "ydb.developerApi.update",
};

const THashSet<TString> TTestSetup::ClusterPermissions {
    "ydb.clusters.get",
    "ydb.clusters.monitor",
    "ydb.clusters.manage",
};

} // namespace

Y_UNIT_TEST_SUITE(RequestAuditSubject) {
    Y_UNIT_TEST(PreservesAssignedSubjectsWithoutAnonymousRootFallback) {
        struct TCase {
            TString DefaultSID;
            TMaybe<TString> Token;
            TString ExpectedSID;
        };
        for (const auto& test : TVector<TCase>{
            {{}, Nothing(), {}},
            {"defaultUser", Nothing(), "defaultUser"},
            {"root@builtin", Nothing(), "root@builtin"},
            {{}, TString("Bearer user1"), "user1@as"},
        }) {
            TTestSetup setup(test.DefaultSID.empty() ? "user1" : test.DefaultSID, "/Root/db", {}, false);
            auto* runtime = setup.GetRuntime();
            runtime->GetAppData().EnforceUserTokenRequirement = false;
            runtime->GetAppData().DefaultUserSIDs.clear();
            if (!test.DefaultSID.empty()) {
                runtime->GetAppData().DefaultUserSIDs = {test.DefaultSID};
            }
            NKikimrConfig::TAuditConfig auditConfig;
            auto* logClass = auditConfig.AddLogClassConfig();
            logClass->SetLogClass(NKikimrConfig::TAuditConfig::TLogClassConfig::Default);
            logClass->SetEnableLogging(true);
            runtime->GetAppData().AuditConfig = auditConfig;
            auto request = std::make_unique<NGRpcService::TEvHttpRequestAuthAndCheck>(
                setup.DbPath, test.Token, setup.FakeMonActor,
                NGRpcService::TAuditMode::Modifying(NGRpcService::TAuditMode::TLogClassConfig::Default),
                TTestSetup::PeerName, "audit-subject-test");
            setup.RequestCheckActor(std::move(request));
            TAutoPtr<IEventHandle> handle;
            const auto* response = runtime->GrabEdgeEvent<NGRpcService::TEvRequestAuthAndCheckResult>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Status, Ydb::StatusIds::SUCCESS);
            ui32 subjects = 0;
            for (const auto& [name, value] : response->AuditLogParts) {
                if (name == "subject") {
                    UNIT_ASSERT_VALUES_EQUAL(value, test.ExpectedSID);
                    ++subjects;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(subjects, 1);
        }
    }
}

Y_UNIT_TEST_SUITE(TestSetCloudPermissions) {

Y_UNIT_TEST(CanSetAllPermissions) {
    TTestSetup setup("user1", "/Root/db", {
        {"cloud_id", TTestSetup::CloudId},
        {"folder_id", TTestSetup::FolderId},
        {"database_id", TTestSetup::DatabaseId}
    });
    const TString userToken = "Bearer " + setup.UserSid;
    const TString requestId = "request-id-12345";
    // Use TEvHttpRequestAuthAndCheck to check permissions for gizmo resource
    std::unique_ptr<NGRpcService::TEvHttpRequestAuthAndCheck> ev = std::make_unique<NGRpcService::TEvHttpRequestAuthAndCheck>(
        setup.DbPath,
        TMaybe<TString>(userToken),
        setup.FakeMonActor,
        NGRpcService::TAuditMode::Modifying(NGRpcService::TAuditMode::TLogClassConfig::ClusterAdmin),
        "192.168.0.101",
        requestId);
    UNIT_ASSERT(ev->GetTraceId());
    UNIT_ASSERT_VALUES_EQUAL(*ev->GetTraceId(), requestId);

    setup.RequestCheckActor(std::move(ev));

    TAutoPtr<IEventHandle> handle;
    NGRpcService::TEvRequestAuthAndCheckResult* requestAuthAndCheckResultEv = setup.GetRuntime()->GrabEdgeEvent<NGRpcService::TEvRequestAuthAndCheckResult>(handle);
    UNIT_ASSERT_EQUAL(requestAuthAndCheckResultEv->Status, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT(requestAuthAndCheckResultEv->UserToken);
    UNIT_ASSERT_VALUES_EQUAL(setup.AccessServiceMock.CapturedRequestId, requestId);
    UNIT_ASSERT_EQUAL_C(requestAuthAndCheckResultEv->UserToken->GetUserSID(), "user1@as", requestAuthAndCheckResultEv->UserToken->GetUserSID());
    UNIT_ASSERT_EQUAL_C(requestAuthAndCheckResultEv->UserToken->GetGroupSIDs().size(), 23, requestAuthAndCheckResultEv->UserToken->GetGroupSIDs().size());
    THashSet<TString> groups;
    for (const auto& p : requestAuthAndCheckResultEv->UserToken->GetGroupSIDs()) {
        groups.insert(p);
    }
    // Check that user has all permissions, check_actor sends all permissions to exam them
    for (const auto& permission : NCloudPermissions::TCloudPermissions<NCloudPermissions::EType::DEFAULT>::Get()) {
        UNIT_ASSERT_C(groups.contains(permission + "@as"), permission + "@as");
        UNIT_ASSERT_C(groups.contains(permission + "-" + TTestSetup::DatabaseId + "@as"), permission + "-" + TTestSetup::DatabaseId + "@as");
    }
    for (const auto& permission : TTestSetup::GizmoPermissions) {
        UNIT_ASSERT_C(groups.contains(permission + "@as"), permission + "@as");
        UNIT_ASSERT_C(groups.contains(permission + "-" + TTestSetup::GizmoId + "@as"), permission + "-" + TTestSetup::GizmoId + "@as");
    }
    for (const auto& permission : TTestSetup::ClusterPermissions) {
        UNIT_ASSERT_C(groups.contains(permission + "@as"), permission + "@as");
    }
}

Y_UNIT_TEST(CanSetPermissionsWithoutGizmoResourse) {
    TTestSetup setup("user1", "/Root/db", {
        {"cloud_id", TTestSetup::CloudId},
        {"folder_id", TTestSetup::FolderId},
        {"database_id", TTestSetup::DatabaseId}
    });
    const TString userToken = "Bearer " + setup.UserSid;
    const TString requestId = "refresh-token-without-gizmo-request-id";
    // Use TRefreshTokenGenericRequest to simple initialize it
    std::unique_ptr<NGRpcService::TRefreshTokenGenericRequest> ev = std::make_unique<NGRpcService::TRefreshTokenGenericRequest>(
        userToken,
        setup.DbPath,
        TTestSetup::PeerName,
        requestId,
        setup.FakeMonActor);
    setup.RequestCheckActor(std::move(ev));

    TAutoPtr<IEventHandle> handle;
    NGRpcService::TRefreshTokenGenericRequest* refreshTokenGenericRequestEv = setup.GetRuntime()->GrabEdgeEvent<NGRpcService::TRefreshTokenGenericRequest>(handle);
    UNIT_ASSERT_EQUAL(refreshTokenGenericRequestEv->GetPeerName(), TTestSetup::PeerName);
    UNIT_ASSERT_VALUES_EQUAL(setup.AccessServiceMock.CapturedRequestId, requestId);
    UNIT_ASSERT_EQUAL(refreshTokenGenericRequestEv->GetAuthState().State, NYdbGrpc::TAuthState::AS_OK);
    UNIT_ASSERT(refreshTokenGenericRequestEv->GetInternalToken());
    UNIT_ASSERT_EQUAL_C(refreshTokenGenericRequestEv->GetInternalToken()->GetUserSID(), "user1@as", refreshTokenGenericRequestEv->GetInternalToken()->GetUserSID());
    UNIT_ASSERT_EQUAL_C(refreshTokenGenericRequestEv->GetInternalToken()->GetGroupSIDs().size(), 19, refreshTokenGenericRequestEv->GetInternalToken()->GetGroupSIDs().size());
    THashSet<TString> groups;
    for (const auto& p : refreshTokenGenericRequestEv->GetInternalToken()->GetGroupSIDs()) {
        groups.insert(p);
    }
    // Check that user has all permissions, check_actor sends all permissions to exam them except for ydb.developerApi.get and ydb.developerApi.update
    for (const auto& permission : NCloudPermissions::TCloudPermissions<NCloudPermissions::EType::DEFAULT>::Get()) {
        UNIT_ASSERT_C(groups.contains(permission + "@as"), permission + "@as");
        UNIT_ASSERT_C(groups.contains(permission + "-" + TTestSetup::DatabaseId + "@as"), permission + "-" + TTestSetup::DatabaseId + "@as");
    }
    for (const auto& permission : TTestSetup::ClusterPermissions) {
        UNIT_ASSERT_C(groups.contains(permission + "@as"), permission + "@as");
    }
    // Check that permissions for gizmo resourse are absent
    for (const auto& permission : TTestSetup::GizmoPermissions) {
        UNIT_ASSERT_C(!groups.contains(permission + "@as"), permission + "@as");
        UNIT_ASSERT_C(!groups.contains(permission + "-" + TTestSetup::GizmoId + "@as"), permission + "-" + TTestSetup::GizmoId + "@as");
    }
}

Y_UNIT_TEST(CanSetPermissionsForRootDb) {
    TTestSetup setup("user1", "/Root", {
        {"cloud_id", TTestSetup::ClusterCloudId},
        {"folder_id", TTestSetup::ClusterFolderId},
    });
    const TString userToken = "Bearer " + setup.UserSid;
    const TString requestId = "refresh-token-root-db-request-id";
    // Use TRefreshTokenGenericRequest to simple initialize it
    std::unique_ptr<NGRpcService::TRefreshTokenGenericRequest> ev = std::make_unique<NGRpcService::TRefreshTokenGenericRequest>(
        userToken,
        setup.DbPath,
        TTestSetup::PeerName,
        requestId,
        setup.FakeMonActor);
    setup.RequestCheckActor(std::move(ev));

    TAutoPtr<IEventHandle> handle;
    NGRpcService::TRefreshTokenGenericRequest* refreshTokenGenericRequestEv = setup.GetRuntime()->GrabEdgeEvent<NGRpcService::TRefreshTokenGenericRequest>(handle);
    UNIT_ASSERT_EQUAL(refreshTokenGenericRequestEv->GetPeerName(), TTestSetup::PeerName);
    UNIT_ASSERT_VALUES_EQUAL(setup.AccessServiceMock.CapturedRequestId, requestId);
    UNIT_ASSERT_EQUAL(refreshTokenGenericRequestEv->GetAuthState().State, NYdbGrpc::TAuthState::AS_OK);
    UNIT_ASSERT(refreshTokenGenericRequestEv->GetInternalToken());
    UNIT_ASSERT_EQUAL_C(refreshTokenGenericRequestEv->GetInternalToken()->GetUserSID(), "user1@as", refreshTokenGenericRequestEv->GetInternalToken()->GetUserSID());
    UNIT_ASSERT_EQUAL_C(refreshTokenGenericRequestEv->GetInternalToken()->GetGroupSIDs().size(), 12, refreshTokenGenericRequestEv->GetInternalToken()->GetGroupSIDs().size());
    THashSet<TString> groups;
    for (const auto& p : refreshTokenGenericRequestEv->GetInternalToken()->GetGroupSIDs()) {
        groups.insert(p);
    }
    // Check that user has all permissions, check_actor sends all permissions to exam them
    for (const auto& permission : NCloudPermissions::TCloudPermissions<NCloudPermissions::EType::DEFAULT>::Get()) {
        UNIT_ASSERT_C(groups.contains(permission + "@as"), permission + "@as");
        // Attribute database_id is not set for root db, user has not virtual group in format <permission>-<database_id>@as
        UNIT_ASSERT_C(!groups.contains(permission + "-" + TTestSetup::DatabaseId + "@as"), permission + "-" + TTestSetup::DatabaseId + "@as");
    }
    for (const auto& permission : TTestSetup::ClusterPermissions) {
        UNIT_ASSERT_C(groups.contains(permission + "@as"), permission + "@as");
    }
    // Check that permissions for gizmo resourse are absent
    for (const auto& permission : TTestSetup::GizmoPermissions) {
        UNIT_ASSERT_C(!groups.contains(permission + "@as"), permission + "@as");
        UNIT_ASSERT_C(!groups.contains(permission + "-" + TTestSetup::GizmoId + "@as"), permission + "-" + TTestSetup::GizmoId + "@as");
    }
}

Y_UNIT_TEST(CanSetPermissionsForDbWithoutCloudUserAttributes) {
    TTestSetup setup("user1", "/Root/db", {
        {"test_attr_1", "111"},
        {"test_attr_2", "222"},
        {"test_attr_1", "333"}
    });
    const TString userToken = "Bearer " + setup.UserSid;
    const TString requestId = "refresh-token-without-cloud-attributes-request-id";
    // Use TRefreshTokenGenericRequest to simple initialize it
    std::unique_ptr<NGRpcService::TRefreshTokenGenericRequest> ev = std::make_unique<NGRpcService::TRefreshTokenGenericRequest>(
        userToken,
        setup.DbPath,
        TTestSetup::PeerName,
        requestId,
        setup.FakeMonActor);
    setup.RequestCheckActor(std::move(ev));

    TAutoPtr<IEventHandle> handle;
    NGRpcService::TRefreshTokenGenericRequest* refreshTokenGenericRequestEv = setup.GetRuntime()->GrabEdgeEvent<NGRpcService::TRefreshTokenGenericRequest>(handle);
    UNIT_ASSERT_EQUAL(refreshTokenGenericRequestEv->GetPeerName(), TTestSetup::PeerName);
    UNIT_ASSERT_VALUES_EQUAL(setup.AccessServiceMock.CapturedRequestId, requestId);
    UNIT_ASSERT_EQUAL(refreshTokenGenericRequestEv->GetAuthState().State, NYdbGrpc::TAuthState::AS_OK);
    UNIT_ASSERT(refreshTokenGenericRequestEv->GetInternalToken());
    UNIT_ASSERT_EQUAL_C(refreshTokenGenericRequestEv->GetInternalToken()->GetUserSID(), "user1@as", refreshTokenGenericRequestEv->GetInternalToken()->GetUserSID());
    UNIT_ASSERT_EQUAL_C(refreshTokenGenericRequestEv->GetInternalToken()->GetGroupSIDs().size(), 5, refreshTokenGenericRequestEv->GetInternalToken()->GetGroupSIDs().size());
    THashSet<TString> groups;
    for (const auto& p : refreshTokenGenericRequestEv->GetInternalToken()->GetGroupSIDs()) {
        groups.insert(p);
    }
    // /Root/db has not user attributes associated with cloud resources cloud_id, folder_id, database_id
    for (const auto& permission : NCloudPermissions::TCloudPermissions<NCloudPermissions::EType::DEFAULT>::Get()) {
        UNIT_ASSERT_C(!groups.contains(permission + "@as"), permission + "@as");
        UNIT_ASSERT_C(!groups.contains(permission + "-" + TTestSetup::DatabaseId + "@as"), permission + "-" + TTestSetup::DatabaseId + "@as");
    }
    for (const auto& permission : TTestSetup::ClusterPermissions) {
        UNIT_ASSERT_C(groups.contains(permission + "@as"), permission + "@as");
    }
    // Check that permissions for gizmo resourse are absent
    for (const auto& permission : TTestSetup::GizmoPermissions) {
        UNIT_ASSERT_C(!groups.contains(permission + "@as"), permission + "@as");
        UNIT_ASSERT_C(!groups.contains(permission + "-" + TTestSetup::GizmoId + "@as"), permission + "-" + TTestSetup::GizmoId + "@as");
    }
}

} // CheckCloudPermissions

namespace {

constexpr TStringBuf DatabaseOnlySid = "database-only@as";
constexpr TStringBuf ViewerOnlySid = "viewer-only@as";
constexpr TStringBuf MonitoringOnlySid = "monitoring-only@as";
constexpr TStringBuf AdminOnlySid = "admin-only@as";
constexpr TStringBuf NodeRegistrationSid = "node-registration@as";

void ConfigureSecurityConfig(TTestActorRuntime* runtime) {
    auto& securityConfig = *runtime->GetAppData().DomainsConfig.MutableSecurityConfig();
    securityConfig.AddDatabaseAllowedSIDs(TString{DatabaseOnlySid});
    securityConfig.AddViewerAllowedSIDs(TString{ViewerOnlySid});
    securityConfig.AddMonitoringAllowedSIDs(TString{MonitoringOnlySid});
    securityConfig.AddAdministrationAllowedSIDs(TString{AdminOnlySid});
    runtime->GetAppData().AdministrationAllowedSIDs = {TString{AdminOnlySid}};
    // The list must be non-empty: an empty one is treated as allowing node registration to
    // everyone, which would make every user exempt from the connect right check.
    securityConfig.AddRegisterDynamicNodeAllowedSIDs(TString{NodeRegistrationSid});
    runtime->GetAppData().RegisterDynamicNodeAllowedSIDs = {TString{NodeRegistrationSid}};
}

void SetupDedicatedSubDomain(
    TSchemeBoardEvents::TDescribeSchemeResult& describeSchemeResult,
    const TString& path,
    const ui64 pathId = 100,
    const ui64 schemeShard = 1)
{
    describeSchemeResult.SetPath(CanonizePath(path));
    auto* pathDescription = describeSchemeResult.MutablePathDescription();
    auto* self = pathDescription->MutableSelf();
    const TVector<TString> parts = SplitPath(path);
    self->SetName(parts.back());
    self->SetPathType(NKikimrSchemeOp::EPathTypeSubDomain);
    self->SetPathId(pathId);
    self->SetSchemeshardId(schemeShard);

    auto* domainDescription = pathDescription->MutableDomainDescription();
    domainDescription->MutableDomainKey()->SetSchemeShard(schemeShard);
    domainDescription->MutableDomainKey()->SetPathId(pathId);
    domainDescription->MutableResourcesDomainKey()->SetSchemeShard(schemeShard);
    domainDescription->MutableResourcesDomainKey()->SetPathId(pathId);
}

void SetupTopicInDedicatedSubDomain(
    TSchemeBoardEvents::TDescribeSchemeResult& describeSchemeResult,
    const TString& databasePath,
    const TString& topicName,
    const ui64 databasePathId = 100,
    const ui64 topicPathId = 101,
    const ui64 schemeShard = 1)
{
    const TString path = databasePath + "/" + topicName;
    describeSchemeResult.SetPath(CanonizePath(path));
    auto* pathDescription = describeSchemeResult.MutablePathDescription();
    auto* self = pathDescription->MutableSelf();
    self->SetName(topicName);
    self->SetPathType(NKikimrSchemeOp::EPathTypePersQueueGroup);
    self->SetPathId(topicPathId);
    self->SetSchemeshardId(schemeShard);

    auto* domainDescription = pathDescription->MutableDomainDescription();
    domainDescription->MutableDomainKey()->SetSchemeShard(schemeShard);
    domainDescription->MutableDomainKey()->SetPathId(databasePathId);
    domainDescription->MutableResourcesDomainKey()->SetSchemeShard(schemeShard);
    domainDescription->MutableResourcesDomainKey()->SetPathId(databasePathId);
}

TIntrusivePtr<TSecurityObject> MakeSecurityObjectWithConnect(const TString& userSid) {
    NACLib::TSecurityObject object("owner", false);
    object.AddAccess(NACLib::EAccessType::Allow, NACLib::EAccessRights::ConnectDatabase, userSid);
    return MakeIntrusive<TSecurityObject>(object.GetOwnerSID(), object.GetACL().SerializeAsString(), false);
}

TIntrusivePtr<TSecurityObject> MakeSecurityObjectWithoutConnect() {
    NACLib::TSecurityObject object("owner", false);
    return MakeIntrusive<TSecurityObject>(object.GetOwnerSID(), object.GetACL().SerializeAsString(), false);
}

struct THttpAuthCheckResponse {
    TAutoPtr<IEventHandle> Handle;
    const NGRpcService::TEvRequestAuthAndCheckResult* Result = nullptr;
};

struct TDatabaseAccessCounters {
    i64 HttpAccessDeny = 0;
    i64 AccessDeny = 0;
};

TDatabaseAccessCounters ReadDatabaseAccessCounters(const TTestSetup& setup) {
    const auto serviceCounters = GetServiceCounters(setup.GrpcCounters, "grpc");
    return {
        .HttpAccessDeny = serviceCounters->GetCounter("databaseHttpAccessDeny", true)->Val(),
        .AccessDeny = serviceCounters->GetCounter("databaseAccessDeny", true)->Val(),
    };
}

THttpAuthCheckResponse RunAuthAndCheck(
    TTestSetup& setup,
    const TString& requestDatabase,
    TSchemeBoardEvents::TDescribeSchemeResult& describeSchemeResult,
    TIntrusivePtr<TSecurityObject> securityObject
)
{
    TTestActorRuntime* runtime = setup.GetRuntime();

    const TString userToken = "Bearer " + setup.UserSid;
    auto ev = std::make_unique<NGRpcService::TEvHttpRequestAuthAndCheck>(
        requestDatabase,
        TMaybe<TString>(userToken),
        setup.FakeMonActor,
        NGRpcService::TAuditMode::Modifying(NGRpcService::TAuditMode::TLogClassConfig::ClusterAdmin),
        "192.168.0.101",
        "http-auth-check-request-id");

    std::unique_ptr<IEventHandle> ieh = std::make_unique<IEventHandle>(
        NGRpcService::CreateGRpcRequestProxyId(),
        setup.FakeMonActor,
        ev.release(),
        IEventHandle::FlagTrackDelivery);

    TAutoPtr<TEventHandle<NGRpcService::TEvHttpRequestAuthAndCheck>> request =
        reinterpret_cast<TEventHandle<NGRpcService::TEvHttpRequestAuthAndCheck>*>(ieh.release());

    TActorId fakeGrpcRequestProxy = runtime->AllocateEdgeActor();
    runtime->Register(CreateGrpcRequestCheckActor<NGRpcService::TEvHttpRequestAuthAndCheck>(
        fakeGrpcRequestProxy,
        describeSchemeResult,
        std::move(securityObject),
        request,
        NGRpcService::CreateGRpcProxyCounters(setup.GrpcCounters),
        false,
        setup.RootAttributes,
        nullptr,
        {
            .UseAccessService = true,
            .NeedClusterAccessResourceCheck = true,
            .AccessServiceType = runtime->GetAppData().AuthConfig.GetAccessServiceType(),
        }));

    THttpAuthCheckResponse response;
    response.Result = runtime->GrabEdgeEvent<NGRpcService::TEvRequestAuthAndCheckResult>(response.Handle);
    UNIT_ASSERT_C(response.Result, "Expected TEvRequestAuthAndCheckResult");
    return response;
}

THttpAuthCheckResponse RunHttpAuthCheck(
    TTestSetup& setup,
    const TString& requestDatabase,
    TSchemeBoardEvents::TDescribeSchemeResult& describeSchemeResult,
    TIntrusivePtr<TSecurityObject> securityObject
)
{
    // The HTTP verdict is independent of the gRPC-only CheckConnectRight() check.
    setup.GetRuntime()->GetAppData().FeatureFlags.SetCheckDatabaseAccessPermission(false);
    return RunAuthAndCheck(
        setup, requestDatabase, describeSchemeResult, std::move(securityObject));
}

THttpAuthCheckResponse RunHttpAuthCheckWithDatabaseAccessEnforce(
    TTestSetup& setup,
    const TString& requestDatabase,
    TSchemeBoardEvents::TDescribeSchemeResult& describeSchemeResult,
    TIntrusivePtr<TSecurityObject> securityObject
)
{
    setup.GetRuntime()->GetAppData().FeatureFlags.SetEnableDatabaseAccessCheckForHttpMonitoring(true);
    return RunHttpAuthCheck(setup, requestDatabase, describeSchemeResult, std::move(securityObject));
}

void CheckResourceDatabaseResolution(
    NSchemeCache::TSchemeCacheNavigate::EStatus status,
    Ydb::StatusIds::StatusCode expectedStatus)
{
    TTestSetup setup("user1", "/Root/serverless", {}, false);
    SetupDedicatedSubDomain(setup.DescribeSchemeResult, setup.DbPath);
    const TPathId resourceDomainKey(1, 200);
    auto* resourcesDomainKey = setup.DescribeSchemeResult.MutablePathDescription()
                                                ->MutableDomainDescription()->MutableResourcesDomainKey();
    resourcesDomainKey->SetSchemeShard(resourceDomainKey.OwnerId);
    resourcesDomainKey->SetPathId(resourceDomainKey.LocalPathId);

    auto* runtime = setup.GetRuntime();
    size_t resolveRequests = 0;
    const auto observer = runtime->AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>(
        [&](TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr& ev) {
            auto& navigate = ev->Get()->Request;
            if (navigate->ResultSet.size() != 1 || navigate->ResultSet.front().TableId.PathId != resourceDomainKey) {
                return;
            }
            ++resolveRequests;
            UNIT_ASSERT(!navigate->UserToken);
            auto& entry = navigate->ResultSet.front();
            entry.Status = status;
            entry.Path = SplitPath("/Root/shared");
            navigate->ErrorCount = status == NSchemeCache::TSchemeCacheNavigate::EStatus::Ok ? 0 : 1;
            runtime->Send(new IEventHandle(ev->Sender, ev->Recipient,
                new TEvTxProxySchemeCache::TEvNavigateKeySetResult(navigate), 0, ev->Cookie));
            ev.Reset();
        });

    const auto response = RunHttpAuthCheck(
        setup, setup.DbPath, setup.DescribeSchemeResult, MakeSecurityObjectWithConnect(setup.UserSid));
    UNIT_ASSERT_VALUES_EQUAL(resolveRequests, 1);
    UNIT_ASSERT_VALUES_EQUAL_C(response.Result->Status, expectedStatus, status);

    if (expectedStatus == Ydb::StatusIds::SUCCESS) {
        UNIT_ASSERT(response.Result->UserToken);
        UNIT_ASSERT(response.Result->Issues.Empty());
    } else {
        UNIT_ASSERT_VALUES_EQUAL(response.Result->Issues.Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response.Result->Issues.begin()->GetMessage(), "Unknown resource database");
        if (expectedStatus == Ydb::StatusIds::UNAVAILABLE) {
            UNIT_ASSERT_VALUES_EQUAL(response.Result->Issues.begin()->GetCode(), ui32(NKikimrIssues::TIssuesIds::GENERIC_RESOLVE_ERROR));
        }
    }
}

} // namespace

Y_UNIT_TEST_SUITE(HttpDatabaseAccessObserveMode) {

Y_UNIT_TEST(DedicatedOwnDbOk) {
    TTestSetup setup("database-only", "/Root/db", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/db");
    const auto response = RunHttpAuthCheck(
        setup, "/Root/db", describeSchemeResult, MakeSecurityObjectWithConnect(TString{DatabaseOnlySid}));
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::Ok);
    UNIT_ASSERT_EQUAL(response.Result->Database, "/Root/db");
}

Y_UNIT_TEST(DedicatedNoConnectRightButSuccess) {
    TTestSetup setup("database-only", "/Root/db", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/db");
    const auto before = ReadDatabaseAccessCounters(setup);
    const auto response = RunHttpAuthCheck(setup, "/Root/db", describeSchemeResult, MakeSecurityObjectWithoutConnect());
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::NoConnectRight);
    const auto after = ReadDatabaseAccessCounters(setup);
    UNIT_ASSERT_VALUES_EQUAL(after.HttpAccessDeny, before.HttpAccessDeny);
    UNIT_ASSERT_VALUES_EQUAL(after.AccessDeny, before.AccessDeny);
}

Y_UNIT_TEST(NodeRegistrationSubjectOk) {
    TTestSetup setup("database-only", "/Root/db", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    setup.GetRuntime()->GetAppData().RegisterDynamicNodeAllowedSIDs = {TString{DatabaseOnlySid}};
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/db");
    const auto response = RunHttpAuthCheck(setup, "/Root/db", describeSchemeResult, MakeSecurityObjectWithoutConnect());
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::Ok);
}

Y_UNIT_TEST(NoSecurityObject) {
    TTestSetup setup("database-only", "/Root/db", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/db");
    const auto response = RunHttpAuthCheck(setup, "/Root/db", describeSchemeResult, nullptr);
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_EQUAL(
        response.Result->DatabaseAccessVerdict,
        NGRpcService::EHttpDatabaseAccessVerdict::NoSecurityObject
    );
}

Y_UNIT_TEST(ServerlessOwnDbOk) {
    TTestSetup setup("database-only", "/Root/serverless", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/serverless", 2);
    describeSchemeResult.MutablePathDescription()->MutableSelf()->SetPathType(NKikimrSchemeOp::EPathTypeExtSubDomain);
    const auto response = RunHttpAuthCheck(
        setup, "/Root/serverless", describeSchemeResult, MakeSecurityObjectWithConnect(TString{DatabaseOnlySid}));
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::Ok);
}

Y_UNIT_TEST(ServerlessForeignNoConnectRight) {
    TTestSetup setup("database-only", "/Root/foreign", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/foreign", 3);
    describeSchemeResult.MutablePathDescription()->MutableSelf()->SetPathType(NKikimrSchemeOp::EPathTypeExtSubDomain);
    const auto response = RunHttpAuthCheck(
        setup, "/Root/foreign", describeSchemeResult, MakeSecurityObjectWithoutConnect()
    );
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::NoConnectRight);
}

Y_UNIT_TEST(TopicPathNotADatabaseDespiteConnectRight) {
    TTestSetup setup("database-only", "/Root/db", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupTopicInDedicatedSubDomain(describeSchemeResult, "/Root/db", "mytopic");
    const auto response = RunHttpAuthCheck(
        setup, "/Root/db/mytopic", describeSchemeResult, MakeSecurityObjectWithConnect(TString{DatabaseOnlySid}));
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::NotADatabase);
}

Y_UNIT_TEST(EmptyDatabase) {
    TTestSetup setup("database-only", "/Root/db", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/db");
    const auto response = RunHttpAuthCheck(
        setup, "", describeSchemeResult, MakeSecurityObjectWithConnect(TString{DatabaseOnlySid}));
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::EmptyDatabase);
}

Y_UNIT_TEST(RootDatabase) {
    TTestSetup setup("database-only", "/Root", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root", 1);
    const auto response = RunHttpAuthCheck(
        setup, "/Root", describeSchemeResult, MakeSecurityObjectWithConnect(TString{DatabaseOnlySid}));
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::Ok);
}

Y_UNIT_TEST(ViewerTokenSkipsVerdict) {
    TTestSetup setup("viewer-only", "/Root/db", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/db");
    const auto response = RunHttpAuthCheck(setup, "/Root/db", describeSchemeResult, MakeSecurityObjectWithoutConnect());
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::Ok);
}

} // HttpDatabaseAccessObserveMode

Y_UNIT_TEST_SUITE(HttpDatabaseAccessEnforceMode) {

Y_UNIT_TEST(DedicatedOwnDbOk) {
    TTestSetup setup("database-only", "/Root/db", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/db");
    const auto before = ReadDatabaseAccessCounters(setup);
    const auto response = RunHttpAuthCheckWithDatabaseAccessEnforce(
        setup, "/Root/db", describeSchemeResult, MakeSecurityObjectWithConnect(TString{DatabaseOnlySid}));
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::Ok);
    const auto after = ReadDatabaseAccessCounters(setup);
    UNIT_ASSERT_VALUES_EQUAL(after.HttpAccessDeny, before.HttpAccessDeny);
    UNIT_ASSERT_VALUES_EQUAL(after.AccessDeny, before.AccessDeny);
}

Y_UNIT_TEST(DedicatedNoConnectRightUnauthorized) {
    auto auditLines = std::make_shared<std::vector<std::string>>();
    TTestSetup setup("database-only", "/Root/db", {}, false, auditLines);
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/db");
    const auto before = ReadDatabaseAccessCounters(setup);
    const auto response = RunHttpAuthCheckWithDatabaseAccessEnforce(
        setup, "/Root/db", describeSchemeResult, MakeSecurityObjectWithoutConnect());
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::UNAUTHORIZED);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::NoConnectRight);
    const auto after = ReadDatabaseAccessCounters(setup);
    UNIT_ASSERT_VALUES_EQUAL(after.HttpAccessDeny - before.HttpAccessDeny, 1);
    UNIT_ASSERT_VALUES_EQUAL(after.AccessDeny, before.AccessDeny);
    setup.GetRuntime()->WaitFor("access-denied audit record", [&] {
        for (const auto& line : *auditLines) {
            if (line.find("component=grpc-proxy") != std::string::npos) {
                return true;
            }
        }
        return false;
    }, TDuration::Seconds(10));
    const auto line = FindAuditLine(*auditLines, "component=grpc-proxy");
    UNIT_ASSERT_STRING_CONTAINS(line, TStringBuilder() << "subject=" << DatabaseOnlySid << ",");
    UNIT_ASSERT_STRING_CONTAINS(line, "status=ERROR,");
    UNIT_ASSERT_STRING_CONTAINS(line, "reason=HTTP monitoring database access denied: no_connect_right,");
}

Y_UNIT_TEST(NodeRegistrationPermissionsStillBypassHttpConnectCheck) {
    for (bool allowEveryone : {false, true}) {
        TTestSetup setup("database-only", "/Root/db", {});
        ConfigureSecurityConfig(setup.GetRuntime());
        auto& appData = setup.GetRuntime()->GetAppData();
        appData.RegisterDynamicNodeAllowedSIDs.clear();
        appData.DomainsConfig.MutableSecurityConfig()->ClearRegisterDynamicNodeAllowedSIDs();
        if (!allowEveryone) {
            appData.RegisterDynamicNodeAllowedSIDs.emplace_back(DatabaseOnlySid);
            appData.DomainsConfig.MutableSecurityConfig()->AddRegisterDynamicNodeAllowedSIDs(TString{DatabaseOnlySid});
        }
        TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
        SetupDedicatedSubDomain(describeSchemeResult, "/Root/db");
        const auto response = RunHttpAuthCheckWithDatabaseAccessEnforce(
            setup, "/Root/db", describeSchemeResult, MakeSecurityObjectWithoutConnect());
        UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::Ok);
    }
}

Y_UNIT_TEST(EmptyDatabaseUnauthorized) {
    TTestSetup setup("database-only", "/Root/db", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/db");
    const auto response = RunHttpAuthCheckWithDatabaseAccessEnforce(
        setup, "", describeSchemeResult, MakeSecurityObjectWithConnect(TString{DatabaseOnlySid}));
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::UNAUTHORIZED);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::EmptyDatabase);
}

Y_UNIT_TEST(TopicPathNotADatabaseUnauthorized) {
    TTestSetup setup("database-only", "/Root/db", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupTopicInDedicatedSubDomain(describeSchemeResult, "/Root/db", "mytopic");
    const auto response = RunHttpAuthCheckWithDatabaseAccessEnforce(
        setup, "/Root/db/mytopic", describeSchemeResult, MakeSecurityObjectWithConnect(TString{DatabaseOnlySid}));
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::UNAUTHORIZED);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::NotADatabase);
}

Y_UNIT_TEST(NoSecurityObjectUnauthorized) {
    TTestSetup setup("database-only", "/Root/db", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/db");
    const auto response = RunHttpAuthCheckWithDatabaseAccessEnforce(setup, "/Root/db", describeSchemeResult, nullptr);
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::UNAUTHORIZED);
    UNIT_ASSERT_EQUAL(
        response.Result->DatabaseAccessVerdict,
        NGRpcService::EHttpDatabaseAccessVerdict::NoSecurityObject
    );
}

Y_UNIT_TEST(ViewerTokenStillAllowedWithoutConnect) {
    TTestSetup setup("viewer-only", "/Root/db", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/db");
    const auto response = RunHttpAuthCheckWithDatabaseAccessEnforce(
        setup, "/Root/db", describeSchemeResult, MakeSecurityObjectWithoutConnect());
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::Ok);
}

Y_UNIT_TEST(ServerlessNoConnectRightUnauthorized) {
    TTestSetup setup("database-only", "/Root/foreign", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/foreign", 3);
    describeSchemeResult.MutablePathDescription()->MutableSelf()->SetPathType(NKikimrSchemeOp::EPathTypeExtSubDomain);
    const auto response = RunHttpAuthCheckWithDatabaseAccessEnforce(
        setup, "/Root/foreign", describeSchemeResult, MakeSecurityObjectWithoutConnect());
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::UNAUTHORIZED);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::NoConnectRight);
}

} // HttpDatabaseAccessEnforceMode

Y_UNIT_TEST_SUITE(ResourceDatabaseResolution) {

Y_UNIT_TEST(LookupErrorIsRetryable) {
    CheckResourceDatabaseResolution(NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError,
        Ydb::StatusIds::UNAVAILABLE);
}

Y_UNIT_TEST(RedirectLookupErrorIsRetryable) {
    CheckResourceDatabaseResolution(NSchemeCache::TSchemeCacheNavigate::EStatus::RedirectLookupError,
        Ydb::StatusIds::UNAVAILABLE);
}

Y_UNIT_TEST(AccessDenied) {
    CheckResourceDatabaseResolution(NSchemeCache::TSchemeCacheNavigate::EStatus::AccessDenied,
        Ydb::StatusIds::UNAUTHORIZED);
}

Y_UNIT_TEST(PermanentErrors) {
    using EStatus = NSchemeCache::TSchemeCacheNavigate::EStatus;
    for (const auto status : {EStatus::Unknown, EStatus::RootUnknown, EStatus::PathErrorUnknown,
        EStatus::PathNotTable, EStatus::PathNotPath, EStatus::TableCreationNotComplete})
    {
        CheckResourceDatabaseResolution(status, Ydb::StatusIds::UNAUTHORIZED);
    }
}

Y_UNIT_TEST(Success) {
    CheckResourceDatabaseResolution(NSchemeCache::TSchemeCacheNavigate::EStatus::Ok,
        Ydb::StatusIds::SUCCESS);
}

}

// The HTTP enforce flag in combination with the pre-existing
// gRPC-only CheckDatabaseAccessPermission check.
Y_UNIT_TEST_SUITE(DatabaseAccessCheckFlagsInterplay) {

Y_UNIT_TEST(HttpEnforceDeniesWithoutGrpcAccessDenyCounter) {
    TTestSetup setup("database-only", "/Root/db", {});
    ConfigureSecurityConfig(setup.GetRuntime());
    setup.GetRuntime()->GetAppData().FeatureFlags.SetEnableDatabaseAccessCheckForHttpMonitoring(true);
    setup.GetRuntime()->GetAppData().FeatureFlags.SetCheckDatabaseAccessPermission(true);
    TSchemeBoardEvents::TDescribeSchemeResult describeSchemeResult;
    SetupDedicatedSubDomain(describeSchemeResult, "/Root/db");
    const auto before = ReadDatabaseAccessCounters(setup);
    const auto response = RunAuthAndCheck(
        setup, "/Root/db", describeSchemeResult, MakeSecurityObjectWithoutConnect());
    UNIT_ASSERT_EQUAL(response.Result->Status, Ydb::StatusIds::UNAUTHORIZED);
    UNIT_ASSERT_EQUAL(response.Result->DatabaseAccessVerdict, NGRpcService::EHttpDatabaseAccessVerdict::NoConnectRight);
    const auto after = ReadDatabaseAccessCounters(setup);
    UNIT_ASSERT_VALUES_EQUAL(after.HttpAccessDeny - before.HttpAccessDeny, 1);
    UNIT_ASSERT_VALUES_EQUAL(after.AccessDeny, before.AccessDeny);
}

} // DatabaseAccessCheckFlagsInterplay
