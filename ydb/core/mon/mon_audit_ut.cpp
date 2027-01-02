#include <ydb/core/mon/mon.h>
#include <ydb/core/mon/ut_utils/ut_utils.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/testlib/audit_helpers/audit_helper.h>
#include <ydb/core/testlib/test_client.h>

#include <library/cpp/http/misc/httpcodes.h>
#include <library/cpp/http/simple/http_client.h>
#include <library/cpp/testing/unittest/registar.h>
#include <ydb/library/security/util.h>

namespace NMonitoring::NTests {

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::Tests;

namespace {

const TString& ExpectedSanitizedToken() {
    static const TString token = NKikimr::SanitizeTicket(VALID_TOKEN);
    return token;
}

void AssertMonitoringAuditIdentity(const std::string& line, const TString& subject, const TString& sanitizedToken) {
    UNIT_ASSERT_STRING_CONTAINS(line, "component=monitoring");
    UNIT_ASSERT_STRING_CONTAINS(line, TStringBuilder() << "subject=" << subject);
    UNIT_ASSERT_STRING_CONTAINS(line, TStringBuilder() << "sanitized_token=" << sanitizedToken);
    UNIT_ASSERT_VALUES_EQUAL(line.find("subject="), line.rfind("subject="));
    UNIT_ASSERT_VALUES_EQUAL(line.find("sanitized_token="), line.rfind("sanitized_token="));
    UNIT_ASSERT_STRING_CONTAINS(line, "remote_address=");
    UNIT_ASSERT(line.find("remote_address={none}") == std::string::npos);
    UNIT_ASSERT(line.find(VALID_TOKEN) == std::string::npos);
}

class THttpMonAuditTestEnv {
public:
    explicit THttpMonAuditTestEnv(TVector<TString> ticketParserGroupSIDs = {"ydb.clusters.monitor@as"})
        : Port(PortManager.GetPort(2134))
        , GrpcPort(PortManager.GetPort(2135))
        , MonPort(PortManager.GetPort(8765))
        , Settings(Port)
        , TicketParserGroupSIDs(std::move(ticketParserGroupSIDs))
    {
        Settings.InitKikimrRunConfig()
            .SetNodeCount(1)
            .SetUseRealThreads(true)
            .SetDomainName("Root")
            .SetUseSectorMap(true)
            .SetMonitoringPortOffset(MonPort, true);

        auto& securityConfig = *Settings.AppConfig->MutableDomainsConfig()->MutableSecurityConfig();
        securityConfig.SetEnforceUserTokenRequirement(true);
        securityConfig.SetEnforceUserTokenCheckRequirement(true);
        securityConfig.MutableMonitoringAllowedSIDs()->Add("ydb.clusters.monitor@as");

        AuditLogLines = std::make_shared<std::vector<std::string>>();
        Settings.SetAuditLogBackendLines(AuditLogLines);

        auto* logClassConfig = Settings.AppConfig->MutableAuditConfig()->AddLogClassConfig();
        logClassConfig->SetLogClass(NKikimrConfig::TAuditConfig::TLogClassConfig::ClusterAdmin);
        logClassConfig->SetEnableLogging(true);
        logClassConfig->AddLogPhase(NKikimrConfig::TAuditConfig::TLogClassConfig::Received);
        logClassConfig->AddLogPhase(NKikimrConfig::TAuditConfig::TLogClassConfig::Completed);

        Settings.CreateTicketParser = [&](const TTicketParserSettings&) -> NActors::IActor* {
            return new TFakeTicketParserActor(TicketParserGroupSIDs);
        };

        Server = std::make_unique<TServer>(Settings);
        Server->EnableGRpc(GrpcPort);
        Client = std::make_unique<TClient>(Settings);
        Client->SetSecurityToken(ROOT_TOKEN);
        Client->InitRootScheme();
        GrantConnect(*Client);

        RegisterTestPage("audit-no-auth");
        HttpClient = std::make_unique<TKeepAliveHttpClient>("localhost", MonPort);
    }

    void RegisterTestPage(const TString& path, TMon::EAuthMode authMode = TMon::EAuthMode::Disabled) {
        auto* runtime = Server->GetRuntime();
        const auto& allowedSIDs = runtime->GetAppData().DomainsConfig.GetSecurityConfig().GetMonitoringAllowedSIDs();
        runtime->GetAppData().Mon->RegisterActorPage({
            .RelPath = path,
            .ActorSystem = runtime->GetActorSystem(0),
            .ActorId = runtime->Register(new TTestActorPage()),
            .AuthMode = authMode,
            .AllowedSIDs = {allowedSIDs.begin(), allowedSIDs.end()},
        });
    }

    TActorId SetRequestProxy(TActorId proxy) {
        return Server->GetRuntime()->GetActorSystem(0)->RegisterLocalService(NGRpcService::CreateGRpcRequestProxyId(), proxy);
    }

    TKeepAliveHttpClient::THeaders MakeAuthHeaders(const TString& token = VALID_TOKEN) const {
        TKeepAliveHttpClient::THeaders headers;
        headers[AUTHORIZATION_HEADER] = token;
        return headers;
    }

    TKeepAliveHttpClient& GetHttpClient() const {
        return *HttpClient;
    }

    ui16 GetMonPort() const {
        return MonPort;
    }

    std::string GetAuditLine(const TString& reason) const {
        std::string line;
        UNIT_ASSERT_C(WaitAndFindAuditLine(*AuditLogLines, reason.c_str(), line),
            "Audit log line did not appear: " << reason);
        return line;
    }

    void AssertAuditIdentity(const TString& completedReason, const TString& subject, const TString& sanitizedToken,
            const TString& rawToken = VALID_TOKEN) const {
        for (const TString& reason : {TString("reason=Execute"), completedReason}) {
            const auto line = GetAuditLine(reason);
            AssertMonitoringAuditIdentity(line, subject, sanitizedToken);
            UNIT_ASSERT(line.find(rawToken.c_str()) == std::string::npos);
        }
    }

private:
    TPortManager PortManager;
    ui16 Port;
    ui16 GrpcPort;
    ui16 MonPort;
    TServerSettings Settings;
    std::unique_ptr<TServer> Server;
    std::unique_ptr<TClient> Client;
    std::unique_ptr<TKeepAliveHttpClient> HttpClient;
    TVector<TString> TicketParserGroupSIDs;
    std::shared_ptr<std::vector<std::string>> AuditLogLines;
};

} // namespace

Y_UNIT_TEST_SUITE(MonitoringAudit) {
    Y_UNIT_TEST(GrpcAuditPreservesIPv6SocketAddress) {
        THttpMonAuditTestEnv env;
        TKeepAliveHttpClient httpClient("::1", env.GetMonPort());

        TStringStream responseStream;
        const auto status = httpClient.DoGet("/trace", &responseStream, env.MakeAuthHeaders());
        UNIT_ASSERT_VALUES_EQUAL(status, HTTP_OK);

        const auto line = env.GetAuditLine("operation=request auth and check internal request");
        UNIT_ASSERT_STRING_CONTAINS(line, "component=grpc-proxy");
        UNIT_ASSERT_STRING_CONTAINS(line, "remote_address=::1,");
    }

    Y_UNIT_TEST(AuditLogContainsSubjectAndSanitizedToken) {
        THttpMonAuditTestEnv env;

        TStringStream responseStream;
        const auto status = env.GetHttpClient().DoGet("/trace", &responseStream, env.MakeAuthHeaders());
        UNIT_ASSERT_VALUES_EQUAL(status, HTTP_OK);

        env.AssertAuditIdentity("reason=200 Ok", "username", ExpectedSanitizedToken());
        const auto line = env.GetAuditLine("reason=200 Ok");
        UNIT_ASSERT_STRING_CONTAINS(line, "folder_id=test_folder_id");
        UNIT_ASSERT_STRING_CONTAINS(line, "resource_id=test_database_id");
        UNIT_ASSERT(line.find("cloud_id=") == std::string::npos);
        UNIT_ASSERT(line.find("body=") == std::string::npos);
    }

    Y_UNIT_TEST(AuditLogContainsIdentityWhenAccessDenied) {
        THttpMonAuditTestEnv env({"not-allowed"});

        TStringStream responseStream;
        const auto status = env.GetHttpClient().DoGet("/trace", &responseStream, env.MakeAuthHeaders());
        UNIT_ASSERT_VALUES_EQUAL(status, HTTP_FORBIDDEN);

        env.AssertAuditIdentity("reason=403 Forbidden", "username", ExpectedSanitizedToken());
    }

    Y_UNIT_TEST(AuditLogContainsEmptyIdentityWithoutCredentials) {
        THttpMonAuditTestEnv env;

        TStringStream responseStream;
        const auto status = env.GetHttpClient().DoGet("/trace", &responseStream);
        UNIT_ASSERT_VALUES_EQUAL(status, HTTP_UNAUTHORIZED);

        env.AssertAuditIdentity("reason=401 Unauthorized", "{none}", "{none}");
    }

    Y_UNIT_TEST(AuditLogContainsEmptyIdentityForInvalidCredentials) {
        THttpMonAuditTestEnv env;

        TStringStream responseStream;
        const TString invalidToken = "Bearer invalid";
        const auto status = env.GetHttpClient().DoGet("/trace", &responseStream, env.MakeAuthHeaders(invalidToken));
        UNIT_ASSERT_VALUES_EQUAL(status, HTTP_FORBIDDEN);

        env.AssertAuditIdentity("reason=403 Forbidden", "{none}", "{none}", invalidToken);
    }

    Y_UNIT_TEST(AuditLogContainsEmptyIdentityWithoutAuthorizer) {
        THttpMonAuditTestEnv env;

        TStringStream responseStream;
        const auto status = env.GetHttpClient().DoGet("/audit-no-auth", &responseStream, env.MakeAuthHeaders());
        UNIT_ASSERT_VALUES_EQUAL(status, HTTP_OK);

        env.AssertAuditIdentity("reason=200 Ok", "{none}", "{none}");
    }

    Y_UNIT_TEST(TabletViewerOmitsRowKeys) {
        THttpMonAuditTestEnv env;
        env.RegisterTestPage("tablets/db");

        const TString padding(80, '0');
        TStringStream responseStream;
        const auto status = env.GetHttpClient().DoRequest(
            "POST", "/tablets/db?TabletID=" + padding + "42&TableID=4294967296&FollowerID=0x7&Key=private-query",
            "After=private-next&Before=private-prev&KeyPart=private-part&At=private-cell&Column=3&ValueOffset=65536"
            "&EscapedKeyPart=private-escaped&Tablet%49D=0x" + padding +
            "%30%32a&TabletID=99&TableID=%31&FollowerID=2&RestartTabletID=private-bad", &responseStream,
            {{"Content-Type", " application/x-www-form-urlencoded; charset=UTF-8"}});
        UNIT_ASSERT_VALUES_EQUAL(status, HTTP_OK);
        UNIT_ASSERT_STRING_CONTAINS(responseStream.Str(), TEST_RESPONSE);

        for (const TString& reason : {TString("reason=Execute"), TString("reason=200 Ok")}) {
            const auto line = env.GetAuditLine(reason);
            UNIT_ASSERT_STRING_CONTAINS(line, "operation=HTTP REQUEST");
            UNIT_ASSERT_STRING_CONTAINS(line, "method=POST");
            UNIT_ASSERT_STRING_CONTAINS(line, "url=/tablets/db");
            UNIT_ASSERT_STRING_CONTAINS(line, "params=TabletID=42");
            UNIT_ASSERT(line.find("TableID=4294967296") == std::string::npos);
            UNIT_ASSERT(line.find("FollowerID=7") == std::string::npos);
            UNIT_ASSERT_STRING_CONTAINS(line, "body=TabletID=42&TableID=1&FollowerID=2");
            UNIT_ASSERT(line.find("private-") == std::string::npos);
        }
    }

    Y_UNIT_TEST(TabletViewerAuditsLateAction) {
        TString body;
        for (size_t i = 0; i < 1024; ++i) {
            body += "OtherID=1&";
        }
        // The proxy handles actions before the viewer checks the form size.
        body += "RestartTablet%49D=0x2a&Tablet%49D=7&TableID=8&FollowerID=2&Ss%49d=9"
                "&KeyPart=private-part&At=private-cell&RestartTabletID=99";

        for (bool allowed : {false, true}) {
            THttpMonAuditTestEnv env({allowed ? "ydb.clusters.monitor@as" : "not-allowed"});
            env.RegisterTestPage("tablets/db", TMon::EAuthMode::Enforce);
            auto headers = env.MakeAuthHeaders();
            headers["Content-Type"] = "application/x-www-form-urlencoded";
            TStringStream responseStream;
            const auto status = env.GetHttpClient().DoRequest(
                "POST", "/tablets/db?database=/Root&TabletID=91&At=private-query", body, &responseStream, headers);
            UNIT_ASSERT_VALUES_EQUAL(status, allowed ? HTTP_OK : HTTP_FORBIDDEN);
            UNIT_ASSERT_STRING_CONTAINS(responseStream.Str(), allowed ? TEST_RESPONSE : "SID is not allowed");

            const TString completed = allowed ? "reason=200 Ok" : "reason=403 Forbidden";
            for (const TString& reason : {TString("reason=Execute"), completed}) {
                const auto line = env.GetAuditLine(reason);
                UNIT_ASSERT_STRING_CONTAINS(line, "params=TabletID=91");
                if (allowed) {
                    UNIT_ASSERT_STRING_CONTAINS(line, "body=TabletID=7&TableID=8&FollowerID=2&RestartTabletID=42&SsId=9");
                } else {
                    UNIT_ASSERT(line.find("body=") == std::string::npos);
                }
                UNIT_ASSERT(line.find("private-") == std::string::npos);
            }
        }
    }

    Y_UNIT_TEST(TabletViewerAuditsUndeliveredAuthorization) {
        THttpMonAuditTestEnv env;
        env.RegisterTestPage("tablets/db", TMon::EAuthMode::Enforce);
        const auto proxy = env.SetRequestProxy({});
        UNIT_ASSERT(proxy);

        TStringStream responseStream;
        const auto status = env.GetHttpClient().DoGet(
            "/tablets/db?TabletID=42&At=private-key", &responseStream, env.MakeAuthHeaders());
        env.SetRequestProxy(proxy);
        UNIT_ASSERT_VALUES_EQUAL(status, HTTP_SERVICE_UNAVAILABLE);

        for (const TString& reason : {TString("reason=Execute"), TString("reason=503 Service Unavailable")}) {
            const auto line = env.GetAuditLine(reason);
            UNIT_ASSERT_STRING_CONTAINS(line, "params=TabletID=42");
            UNIT_ASSERT(line.find("private-key") == std::string::npos);
        }
    }

    Y_UNIT_TEST(TabletViewerBoundsDeniedForm) {
        THttpMonAuditTestEnv env({"not-allowed"});
        env.RegisterTestPage("tablets/db", TMon::EAuthMode::Enforce);
        auto headers = env.MakeAuthHeaders();
        headers["Content-Type"] = "application/x-www-form-urlencoded";

        // A number cut by the byte limit must not be logged as a different ID.
        TString body = "TabletID=42&RestartTabletID=";
        body.resize(2 * 1024 * 1024, '0');
        body += "7&TableID=7";
        TStringStream responseStream;
        const auto status = env.GetHttpClient().DoRequest(
            "POST", "/tablets/db?database=/Root", body, &responseStream, headers);
        UNIT_ASSERT_VALUES_EQUAL(status, HTTP_FORBIDDEN);
        UNIT_ASSERT_STRING_CONTAINS(responseStream.Str(), "SID is not allowed");

        for (const TString& reason : {TString("reason=Execute"), TString("reason=403 Forbidden")}) {
            const auto line = env.GetAuditLine(reason);
            UNIT_ASSERT_STRING_CONTAINS(line, "body=TabletID=42");
            UNIT_ASSERT(line.find("RestartTabletID") == std::string::npos);
            UNIT_ASSERT(line.find("TableID=7") == std::string::npos);
        }
    }

    Y_UNIT_TEST(AuditLogContainsRequestFieldsWithoutAuthorizer) {
        THttpMonAuditTestEnv env;

        TStringStream responseStream;
        const TString body = "restoreDefaults=1";
        const auto status = env.GetHttpClient().DoRequest(
            "POST", "/audit-no-auth/tablets/db?audit_test=value", body, &responseStream,
            {{"Content-Type", "application/x-www-form-urlencoded"}});
        UNIT_ASSERT_VALUES_EQUAL(status, HTTP_OK);

        for (const TString& reason : {TString("reason=Execute"), TString("reason=200 Ok")}) {
            const auto line = env.GetAuditLine(reason);
            AssertMonitoringAuditIdentity(line, "{none}", "{none}");
            UNIT_ASSERT_STRING_CONTAINS(line, "operation=HTTP REQUEST");
            UNIT_ASSERT_STRING_CONTAINS(line, "method=POST");
            UNIT_ASSERT_STRING_CONTAINS(line, "url=/audit-no-auth/tablets/db");
            UNIT_ASSERT_STRING_CONTAINS(line, "params=audit_test=value");
            UNIT_ASSERT_STRING_CONTAINS(line, TStringBuilder() << "body=" << body);
            UNIT_ASSERT(line.find("cloud_id=") == std::string::npos);
            UNIT_ASSERT(line.find("folder_id=") == std::string::npos);
            UNIT_ASSERT(line.find("resource_id=") == std::string::npos);
        }
    }
}

} // namespace NMonitoring::NTests
