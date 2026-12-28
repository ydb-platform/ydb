#include <ydb/core/testlib/test_client.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/audit_helpers/audit_helper.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <ydb/library/ycloud/api/access_service.h>
#include <ydb/library/ycloud/api/user_account_service.h>
#include <ydb/library/testlib/service_mocks/user_account_service_mock.h>
#include <ydb/library/testlib/service_mocks/access_service_mock.h>
#include <ydb/library/testlib/service_mocks/nebius_access_service_mock.h>
#include <ydb/library/actors/http/http_proxy.h>
#include <ydb/public/lib/deprecated/kicli/kicli.h>
#include <util/system/tempfile.h>

#include <ydb/core/security/certificate_check/test_utils/test_cert_auth_utils.h>
#include <ydb/core/security/external_idp/test_utils/rsa_key_pair.h>
#include <ydb/core/security/token_manager/token_manager.h>
#include <ydb/core/util/actorsys_test/testactorsys.h>
#include "ticket_parser_impl.h"
#include "ticket_parser.h"

#include <library/cpp/json/json_writer.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <contrib/libs/jwt-cpp/include/jwt-cpp/jwt.h>
#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rsa.h>
#include <openssl/x509.h>
#include <algorithm>
#include <chrono>

namespace NKikimr {

namespace {

using TAccessServiceMock = TTicketParserAccessServiceMock;
using TNebiusAccessServiceMock = TTicketParserNebiusAccessServiceMock;
using TEvAuthorizeTicket = TEvTicketParser::TEvAuthorizeTicket;

const TString PEER_NAME = "192.168.0.101";
const TString REQUEST_ID = "ticket-parser-test-request-id";

// Precomputed argon2id + SCRAM-SHA-256 hashes from scram_ut.cpp
// Password: "password1"
static const TString PASSWORD1_HASHES = R"({
    "version": 1,
    "argon2id": "flbr3YnA9kG67qegwDTaYg==$wsTryyX+vdkLiZ4PfYabvgVwHf8tbxBVVtDluhiz3fo=",
    "scram-sha-256": "4096:s0QSrrFVkMTh3k2TTk860A==$LmCubRpIYV1zHMLucTtu7XjhB+PgWwH8ABCYGyVF1mo=:eUrie0C98tEFgygSOtom/fwPmgnMxeq53l7YTFfYncc="
})";

// The ServerKey of the SCRAM-SHA-256 hash above.
static const TString PASSWORD1_SCRAM_SERVER_KEY = "eUrie0C98tEFgygSOtom/fwPmgnMxeq53l7YTFfYncc=";

NLogin::TLoginProvider::TCreateUserRequest MakeCreateUserRequest(const TString& user) {
    return {
        .User = user,
        .HashedPassword = Base64Encode(PASSWORD1_HASHES),
    };
}

NLogin::TLoginProvider::TLoginUserRequest MakeLoginUserRequest(const TString& user) {
    return {
        .User = user,
        .HashToValidate = NLogin::TLoginProvider::THashToValidate{
            .AuthMech = NLoginProto::ESaslAuthMech::Plain,
            .HashType = NLoginProto::EHashType::ScramSha256,
            .Hash = PASSWORD1_SCRAM_SERVER_KEY,
        },
    };
}

template <class TAccessServiceMock>
void SetUseAccessService(NKikimrProto::TAuthConfig& authConfig);

template <>
void SetUseAccessService<NKikimr::TAccessServiceMock>(NKikimrProto::TAuthConfig& authConfig) {
    authConfig.SetUseAccessService(true);
    authConfig.SetAccessServiceType("Yandex_v2");
}

template <>
void SetUseAccessService<NKikimr::TNebiusAccessServiceMock>(NKikimrProto::TAuthConfig& authConfig) {
    authConfig.SetUseAccessService(true);
    authConfig.SetAccessServiceType("Nebius_v1");
}

template <class TAccessServiceMock>
constexpr bool IsNebiusAccessService() {
    return false;
}

template <>
constexpr bool IsNebiusAccessService<NKikimr::TNebiusAccessServiceMock>() {
    return true;
}

template <class TAccessServiceMock>
constexpr bool IsApiKeySupported() {
    return !IsNebiusAccessService<TAccessServiceMock>();
}

template <class TAccessServiceMock>
constexpr bool IsSignatureSupported() {
    return !IsNebiusAccessService<TAccessServiceMock>();
}

template <typename HttpType>
void EatWholeString(TIntrusivePtr<HttpType>& request, const TString& data) {
    request->EnsureEnoughSpaceAvailable(data.size());
    auto size = std::min(request->Avail(), data.size());
    memcpy(request->Pos(), data.data(), size);
    request->Advance(size);
}

// Parser with a custom GetExpireTime that returns a shorter TTL.
// Used to verify that the parser correctly uses the overridden expire time
// from a subclass (e.g. for TVM tokens with their own TTL from the TVM service).
class TTicketParserWithCustomExpireTime : public TTicketParserImpl<TTicketParserWithCustomExpireTime> {
    using TBase = TTicketParserImpl<TTicketParserWithCustomExpireTime>;
    using TBase::TBase;
    friend TBase;

public:
    enum class ETokenType {
        Unknown,
        Unsupported,
        AccessService,
        NebiusAccessService,
        Builtin,
        Login,
        ApiKey,
        Certificate,
        ExternalIdp,
    };

    using TTokenRecord = TBase::TTokenRecordBase;

    bool* GetExpireTimeCalled;

    TTicketParserWithCustomExpireTime(const TTicketParserSettings& settings, bool* flag)
        : TBase(settings)
        , GetExpireTimeCalled(flag)
    {}

    template <typename TRecord>
    TInstant GetExpireTime(const TRecord& /*record*/, TInstant now) const {
        *GetExpireTimeCalled = true;
        return now + TDuration::Hours(1);
    }

    static TString RenderTokenRecordInfoForMonitoring(const TString& requestId) {
        TTokenRecord record("ticket", PEER_NAME, requestId);
        TStringBuilder html;
        TBase::WriteTokenRecordInfo(html, record);
        return html;
    }

    static TString RenderTokenRecordValuesForMonitoring(const TString& requestId) {
        TTokenRecord record("ticket", PEER_NAME, requestId);
        TStringBuilder html;
        TBase::WriteTokenRecordValues(html, "key", record);
        return html;
    }

private:
    THashMap<TString, TTokenRecord> UserTokens;

    THashMap<TString, TTokenRecord>& GetUserTokens() {
        return UserTokens;
    }
};

// Parser with UseAccessServiceAuthenticationOnly() enabled. Used to verify that with this flag
// the parser asks Access Service for authentication even when the request comes with permissions.
class TTicketParserAuthenticationOnly : public TTicketParserImpl<TTicketParserAuthenticationOnly> {
    using TBase = TTicketParserImpl<TTicketParserAuthenticationOnly>;
    using TBase::TBase;
    friend TBase;

public:
    enum class ETokenType {
        Unknown,
        Unsupported,
        AccessService,
        NebiusAccessService,
        Builtin,
        Login,
        ApiKey,
        Certificate,
        ExternalIdp,
    };

    using TTokenRecord = TBase::TTokenRecordBase;

    bool UseAccessServiceAuthenticationOnly() const {
        return true;
    }

    static TString GetCacheKey(TEvTicketParser::TEvAuthorizeTicket* request) {
        return GetKey(request);
    }

private:
    THashMap<TString, TTokenRecord> UserTokens;

    THashMap<TString, TTokenRecord>& GetUserTokens() {
        return UserTokens;
    }
};

} // namespace

} // namespace NKikimr

namespace NKikimr::NCertTestUtils {

Y_UNIT_TEST_SUITE(TTicketParserTest) {

    Y_UNIT_TEST(MonitoringPageIncludesRequestId) {
        const TString requestId = "monitoring-request-id";
        const TString infoHtml = TTicketParserWithCustomExpireTime::RenderTokenRecordInfoForMonitoring(requestId);
        const TString valuesHtml = TTicketParserWithCustomExpireTime::RenderTokenRecordValuesForMonitoring(requestId);

        UNIT_ASSERT_STRING_CONTAINS(infoHtml, "Request ID");
        UNIT_ASSERT_STRING_CONTAINS(infoHtml, requestId);
        UNIT_ASSERT_STRING_CONTAINS(valuesHtml, requestId);
    }

    struct TClearCachedErrorsFixture {
        using TAccessService = NCloud::TEvAccessService;
        using TBlockedReplies = TBlockEvents<TAccessService::TEvAuthenticateResponse>;
        using TResult = TEvTicketParser::TEvAuthorizeTicketResult;

        std::vector<std::string> AuditLines;
        NKikimr::TAccessServiceMock Mock;
        TTestActorRuntime Runtime;
        TTestActorRuntime::TEventObserverHolder AccessService;
        TActorId ParserId;
        TActorId Sender;

        TClearCachedErrorsFixture() {
            Runtime.AuditLogBackends = Tests::CreateTestAuditLogBackends(AuditLines);
            Runtime.Initialize(TAppPrepare().Unwrap());
            Runtime.GetAppData().AdministrationAllowedSIDs = {"admin"};
            TTicketParserSettings settings;
            SetUseAccessService<NKikimr::TAccessServiceMock>(settings.AuthConfig);
            settings.AuthConfig.SetUseAccessServiceTLS(false);
            settings.AuthConfig.SetAccessServiceEndpoint("localhost:0");
            ParserId = Runtime.Register(CreateTicketParser(settings));
            Sender = Runtime.AllocateEdgeActor();

            // Keep the provider in the test runtime so replies can be delayed without sleeps.
            AccessService = Runtime.AddObserver<TAccessService::TEvAuthenticateRequest>(
                [this](TAccessService::TEvAuthenticateRequest::TPtr& ev) {
                    const auto sender = ev->Sender;
                    const auto provider = ev->Recipient;
                    grpc::ServerContext context;
                    auto reply = MakeHolder<TAccessService::TEvAuthenticateResponse>();
                    reply->Status = Mock.Authenticate(&context, &ev->Get()->Request, &reply->Response);
                    reply->Request.Reset(ev.Release());
                    Runtime.SendAsync(new IEventHandle(sender, provider, reply.Release()));
                });
        }

        void SendAuthorize(const TString& token) {
            Runtime.SendAsync(new IEventHandle(ParserId, Sender, new TEvAuthorizeTicket({
                .Ticket = "Bearer " + token,
                .Database = "/Root/test",
                .TraceContext = {PEER_NAME, REQUEST_ID},
            })));
        }

        THolder<TResult> GrabResult() {
            auto result = Runtime.GrabEdgeEvent<TResult>(TDuration::Seconds(5));
            UNIT_ASSERT_C(result, "Missing authorization result");
            return result;
        }

        THolder<TResult> Authorize(const TString& token) {
            SendAuthorize(token);
            return GrabResult();
        }

        static void AssertAuthorized(const THolder<TResult>& result, const TString& expectedSid) {
            UNIT_ASSERT_C(!result->HasError(), result->Error);
            UNIT_ASSERT(result->Token);
            UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), expectedSid);
        }

        void WaitForReply(const TBlockedReplies& replies) {
            Runtime.WaitFor("Access Service reply", [&] { return !replies.empty(); }, TDuration::Seconds(5));
        }

        TString StartFailedRefresh(const TString& token, TBlockedReplies& replies) {
            Mock.UnavailableTokens.insert(token);
            SendAuthorize(token);
            WaitForReply(replies);
            // Deliver the initial failure, keeping the failed background refresh in flight.
            replies.Unblock(1);
            auto result = GrabResult();
            UNIT_ASSERT(result->HasError() && result->Error.Retryable);
            WaitForReply(replies);
            UNIT_ASSERT(!replies.front()->Get()->Status.Ok());
            Mock.UnavailableTokens.erase(token);
            return result->Error.Message;
        }

        void Clear() {
            struct TClearRequest : NMonitoring::TMonService2HttpRequest {
                TClearRequest()
                    : TMonService2HttpRequest(nullptr, nullptr, nullptr, nullptr, "/actors/ticket_parser", nullptr)
                {}

                HTTP_METHOD GetMethod() const override {
                    return HTTP_METHOD_POST;
                }

                const TCgiParameters& GetPostParams() const override {
                    return Params;
                }

                TStringBuf GetHeader(TStringBuf) const override {
                    return {};
                }

                TString GetRemoteAddr() const override {
                    return PEER_NAME;
                }

                const TCgiParameters Params{"action=clear_cache"};
            } request;

            Runtime.SendAsync(new IEventHandle(ParserId, Sender,
                new NMon::TEvHttpInfo(request, NACLib::TUserToken("admin", {}).SerializeAsString())));
            auto response = Runtime.GrabEdgeEvent<NMon::IEvHttpInfoRes>(Sender, TDuration::Seconds(5));
            UNIT_ASSERT(response);
            TStringStream output;
            response->Get()->Output(output);
            UNIT_ASSERT_STRING_CONTAINS(output.Str(), "303 See Other");
        }
    };

    Y_UNIT_TEST(ClearCachedErrorsAllowsReauthorization) {
        TClearCachedErrorsFixture f;
        f.Mock.InvalidTokens.insert("user1");
        auto denied = f.Authorize("user1");
        UNIT_ASSERT(denied->HasError() && !denied->Error.Retryable);

        f.Mock.InvalidTokens.erase("user1");
        UNIT_ASSERT(f.Authorize("user1")->HasError());

        f.Clear();
        f.AssertAuthorized(f.Authorize("user1"), "user1@as");
    }

    Y_UNIT_TEST(ClearCachedErrorsPreservesValidTokens) {
        TClearCachedErrorsFixture f;
        f.AssertAuthorized(f.Authorize("user1"), "user1@as");
        UNIT_ASSERT(f.Authorize("invalid")->HasError());

        f.Mock.UnavailableTokens.insert("user1");
        f.Clear();
        f.AssertAuthorized(f.Authorize("user1"), "user1@as");
    }

    Y_UNIT_TEST(ClearCachedErrorsPreservesInFlightAuthorization) {
        TClearCachedErrorsFixture f;
        UNIT_ASSERT(f.Authorize("invalid")->HasError());

        TClearCachedErrorsFixture::TBlockedReplies replies(f.Runtime);
        f.SendAuthorize("user1");
        f.WaitForReply(replies);
        f.Clear();
        replies.Stop().Unblock();

        f.AssertAuthorized(f.GrabResult(), "user1@as");
    }

    Y_UNIT_TEST(LateFailedRefreshDoesNotRestoreClearedError) {
        TClearCachedErrorsFixture f;
        TClearCachedErrorsFixture::TBlockedReplies replies(f.Runtime);
        f.StartFailedRefresh("user1", replies);
        f.Clear();
        replies.Stop().Unblock();

        f.AssertAuthorized(f.Authorize("user1"), "user1@as");
    }

    Y_UNIT_TEST(ClearCachedErrorsAudit) {
        TClearCachedErrorsFixture f;
        // A disabled audit class must not affect the clear itself.
        f.Mock.InvalidTokens.insert("user1");
        UNIT_ASSERT(f.Authorize("user1")->HasError());
        f.Mock.InvalidTokens.erase("user1");
        f.Clear();
        UNIT_ASSERT(!f.Authorize("user1")->HasError());

        using TLogClass = NKikimrConfig::TAuditConfig::TLogClassConfig;
        NKikimrConfig::TAuditConfig config;
        auto* logClass = config.AddLogClassConfig();
        logClass->SetLogClass(TLogClass::ClusterAdmin);
        logClass->SetEnableLogging(true);
        logClass->AddLogPhase(TLogClass::Completed);
        f.Runtime.GetAppData().AuditConfig = config;

        const TString rejected = "rejected-ticket";
        const TString refreshing = "secret-ticket";
        f.Mock.InvalidTokens.insert(rejected);
        auto denied = f.Authorize(rejected);
        UNIT_ASSERT(denied->HasError() && !denied->Error.Message.empty());
        TClearCachedErrorsFixture::TBlockedReplies replies(f.Runtime);
        const auto refreshError = f.StartFailedRefresh(refreshing, replies);
        f.Clear();
        f.Clear();
        replies.Stop().Unblock();

        // Wait for all prior messages in the audit writer's mailbox.
        const auto& lines = f.AuditLines;
        NAudit::SendAuditLog(f.Runtime.SingleSys(), {{"operation", "END OF TEST"}});
        f.Runtime.WaitFor("audit writer", [&] {
            return !lines.empty() && lines.back().find("END OF TEST") != std::string::npos;
        }, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(CountIf(lines, [](const auto& line) {
            return line.find("operation=CLEAR CACHED TICKET ERROR") != std::string::npos;
        }), 4); // Two summaries and one record per ticket.
        const auto marked = Tests::FindAuditLine(lines, "action=MARKED_FOR_DELETION");
        UNIT_ASSERT_STRING_CONTAINS(marked, "ticket=" + MaskTicket(refreshing));
        UNIT_ASSERT_STRING_CONTAINS(marked, "database=/Root/test");
        UNIT_ASSERT_STRING_CONTAINS(marked, "error_retryable=true");
        const auto removed = Tests::FindAuditLine(lines, "action=REMOVED");
        UNIT_ASSERT_STRING_CONTAINS(removed, "ticket=" + MaskTicket(rejected));
        UNIT_ASSERT_STRING_CONTAINS(removed, "error_retryable=false");
        UNIT_ASSERT_STRING_CONTAINS(Tests::FindAuditLine(lines, "marked=1"), "removed=1");
        UNIT_ASSERT_STRING_CONTAINS(Tests::FindAuditLine(lines, "marked=0"), "removed=0");
        for (const auto& line : lines) {
            UNIT_ASSERT(line.find(refreshing.c_str()) == std::string::npos);
            UNIT_ASSERT(line.find(rejected.c_str()) == std::string::npos);
            UNIT_ASSERT(line.find(denied->Error.Message.c_str()) == std::string::npos);
            UNIT_ASSERT(line.find(refreshError.c_str()) == std::string::npos);
        }
    }

    Y_UNIT_TEST(LoginGood) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(true);
        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        NLogin::TLoginProvider provider;

        provider.Audience = "/Root";
        provider.RotateKeys();

        TActorId sender = runtime->AllocateEdgeActor();
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(provider.GetSecurityState())), 0);

        provider.CreateUser(MakeCreateUserRequest("user1"));
        auto loginResponse = provider.LoginUser(MakeLoginUserRequest("user1"));

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = loginResponse.Token,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);

        TAutoPtr<IEventHandle> handle;

        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1");
    }

    Y_UNIT_TEST(LoginGoodWithGroups) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(true);
        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        NLogin::TLoginProvider provider;

        provider.Audience = "/Root";
        provider.RotateKeys();

        TActorId sender = runtime->AllocateEdgeActor();

        provider.CreateGroup({.Group = "group1"});
        provider.CreateUser(MakeCreateUserRequest("user1"));
        provider.AddGroupMembership({.Group = "group1", .Member = "user1"});

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(provider.GetSecurityState())), 0);

        auto loginResponse = provider.LoginUser(MakeLoginUserRequest("user1"));

        UNIT_ASSERT_VALUES_EQUAL(loginResponse.Error, "");

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = loginResponse.Token,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);

        TAutoPtr<IEventHandle> handle;

        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1");
        UNIT_ASSERT(result->Token->IsExist("group1"));
    }

    Y_UNIT_TEST(LoginGoodWithDelayUpdateSecurityState) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(true);
        authConfig.SetDomainLoginOnly(false);
        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        {
            NLogin::TLoginProvider loginProviderDb1;
            loginProviderDb1.Audience = "/Root/Db1";
            loginProviderDb1.RotateKeys();

            TActorId sender = runtime->AllocateEdgeActor();

            loginProviderDb1.CreateGroup({.Group = "group1"});
            loginProviderDb1.CreateUser(MakeCreateUserRequest("user1"));
            loginProviderDb1.AddGroupMembership({.Group = "group1", .Member = "user1"});


            auto loginResponse = loginProviderDb1.LoginUser(MakeLoginUserRequest("user1"));

            UNIT_ASSERT_VALUES_EQUAL(loginResponse.Error, "");

            // Send token without type
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = loginResponse.Token,
                .Database = "/Root/Db1",
                .TraceContext = {PEER_NAME, REQUEST_ID},
            })), 0);
            Sleep(TDuration::Seconds(1));
            // Send update security state in 1 second after send TEvAuthorizeTicket
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(loginProviderDb1.GetSecurityState())), 0);

            TAutoPtr<IEventHandle> handle;

            TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
            UNIT_ASSERT(!result->HasError());
            UNIT_ASSERT(result->Token != nullptr);
            UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1");
            UNIT_ASSERT(result->Token->IsExist("group1"));
        }

        {
            NLogin::TLoginProvider loginProviderDb2;
            loginProviderDb2.Audience = "/Root/Db2";
            loginProviderDb2.RotateKeys();

            TActorId sender = runtime->AllocateEdgeActor();

            loginProviderDb2.CreateGroup({.Group = "group1"});
            loginProviderDb2.CreateUser(MakeCreateUserRequest("user1"));
            loginProviderDb2.AddGroupMembership({.Group = "group1", .Member = "user1"});


            auto loginResponse = loginProviderDb2.LoginUser(MakeLoginUserRequest("user1"));

            UNIT_ASSERT_VALUES_EQUAL(loginResponse.Error, "");

            // Send token with type Login
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = "Login " + loginResponse.Token,
                .Database = "/Root/Db2",
                .TraceContext = {PEER_NAME, REQUEST_ID},
            })), 0);
            Sleep(TDuration::Seconds(1));
            // Send update security state in 1 second after send TEvAuthorizeTicket
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(loginProviderDb2.GetSecurityState())), 0);

            TAutoPtr<IEventHandle> handle;

            TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
            UNIT_ASSERT(!result->HasError());
            UNIT_ASSERT(result->Token != nullptr);
            UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1");
            UNIT_ASSERT(result->Token->IsExist("group1"));
        }
    }

    Y_UNIT_TEST(CanGetErrorIfAppropriateLoginProviderIsAbsent) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(true);
        authConfig.SetDomainLoginOnly(false);
        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        NLogin::TLoginProvider loginProviderDb1;
        loginProviderDb1.Audience = "/Root/Db1";
        loginProviderDb1.RotateKeys();

        TActorId sender = runtime->AllocateEdgeActor();

        loginProviderDb1.CreateGroup({.Group = "group1"});
        loginProviderDb1.CreateUser(MakeCreateUserRequest("user1"));
        loginProviderDb1.AddGroupMembership({.Group = "group1", .Member = "user1"});


        auto loginResponse = loginProviderDb1.LoginUser(MakeLoginUserRequest("user1"));

        UNIT_ASSERT_VALUES_EQUAL(loginResponse.Error, "");

        // Send token without type
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = loginResponse.Token,
            .Database = "/Root/Db1",
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);
        // Do no send update security state
        // runtime->Send(new IEventHandle(MakeTicketParserID(), sender, new TEvTicketParser::TEvUpdateLoginSecurityState(loginProviderDb1.GetSecurityState())), 0);

        TAutoPtr<IEventHandle> handle;

        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(result->Token == nullptr);
        UNIT_ASSERT_EQUAL_C(result->Error.Message, "Login state is not available", result->Error);
        UNIT_ASSERT_EQUAL_C(result->Error.Retryable, false, result->Error.Retryable);
    }


    Y_UNIT_TEST(LoginBad) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(true);
        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        NLogin::TLoginProvider provider;

        provider.Audience = "/Root";
        provider.RotateKeys();

        TActorId sender = runtime->AllocateEdgeActor();
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(provider.GetSecurityState())), 0);

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = "Login bad-token",
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);

        TAutoPtr<IEventHandle> handle;

        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Token is not in correct format");
    }

    Y_UNIT_TEST(LoginRefreshGroupsGood) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(true);
        authConfig.SetRefreshTime("5s");
        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        NLogin::TLoginProvider provider;

        provider.Audience = "/Root";
        provider.RotateKeys();

        TActorId sender = runtime->AllocateEdgeActor();

        provider.CreateGroup({.Group = "group1"});
        provider.CreateUser(MakeCreateUserRequest("user1"));
        provider.AddGroupMembership({.Group = "group1", .Member = "user1"});

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(provider.GetSecurityState())), 0);

        auto loginResponse = provider.LoginUser(MakeLoginUserRequest("user1"));

        UNIT_ASSERT_VALUES_EQUAL(loginResponse.Error, "");

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = loginResponse.Token,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);

        TAutoPtr<IEventHandle> handle;

        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1");
        UNIT_ASSERT(result->Token->IsExist("group1"));
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetGroupSIDs().size(), 2);

        provider.CreateGroup({.Group = "group2"});
        provider.AddGroupMembership({.Group = "group2", .Member = "group1"});
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(provider.GetSecurityState())), 0);

        Sleep(TDuration::Seconds(10));

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = loginResponse.Token,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);

        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);

        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1");
        UNIT_ASSERT(result->Token->IsExist("group1"));
        UNIT_ASSERT(result->Token->IsExist("group2"));
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetGroupSIDs().size(), 3);

        provider.RemoveGroup("group2");
        provider.CreateGroup({.Group = "group3"});
        provider.AddGroupMembership({.Group = "group3", .Member = "user1"});
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(provider.GetSecurityState())), 0);

        Sleep(TDuration::Seconds(10));

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = loginResponse.Token,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);

        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);

        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1");
        UNIT_ASSERT(result->Token->IsExist("group1"));
        UNIT_ASSERT(result->Token->IsExist("group3"));
        UNIT_ASSERT(!result->Token->IsExist("group2"));
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetGroupSIDs().size(), 3);
    }

    Y_UNIT_TEST(LoginRefreshGroupsWithError) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(true);
        authConfig.SetRefreshTime("5s");
        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        NLogin::TLoginProvider provider;

        provider.Audience = "/Root";
        provider.RotateKeys();

        TActorId sender = runtime->AllocateEdgeActor();

        provider.CreateGroup({.Group = "group1"});
        provider.CreateUser(MakeCreateUserRequest("user1"));
        provider.AddGroupMembership({.Group = "group1", .Member = "user1"});

        NLogin::TLoginProvider emptyProvider;
        emptyProvider.Audience = "/Root";

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(emptyProvider.GetSecurityState())), 0);

        auto loginResponse = provider.LoginUser(MakeLoginUserRequest("user1"));

        UNIT_ASSERT_VALUES_EQUAL(loginResponse.Error, "");

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = loginResponse.Token,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);

        TAutoPtr<IEventHandle> handle;

        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(result->HasError(), "Expected return error message");
        UNIT_ASSERT(result->Token == nullptr);
        UNIT_ASSERT_STRINGS_EQUAL(result->Error.Message, "Security state is empty");
        UNIT_ASSERT_EQUAL(result->Error.Retryable, true);

        Sleep(TDuration::Seconds(3));
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(provider.GetSecurityState())), 0);
        Sleep(TDuration::Seconds(7));

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = loginResponse.Token,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);

        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);

        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1");
        UNIT_ASSERT(result->Token->IsExist("group1"));
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetGroupSIDs().size(), 2);
    }

    Y_UNIT_TEST(LoginCheckRemovedUser) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(true);
        authConfig.SetRefreshTime("5s");
        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        NLogin::TLoginProvider provider;

        provider.Audience = "/Root";
        provider.RotateKeys();

        TActorId sender = runtime->AllocateEdgeActor();

        provider.CreateGroup({.Group = "group1"});
        provider.CreateUser(MakeCreateUserRequest("user1"));
        provider.AddGroupMembership({.Group = "group1", .Member = "user1"});

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(provider.GetSecurityState())), 0);

        auto loginResponse = provider.LoginUser(MakeLoginUserRequest("user1"));

        UNIT_ASSERT_VALUES_EQUAL(loginResponse.Error, "");

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = loginResponse.Token,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);

        TAutoPtr<IEventHandle> handle;

        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1");
        UNIT_ASSERT(result->Token->IsExist("group1"));
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetGroupSIDs().size(), 2);

        provider.RemoveUser("user1");

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(provider.GetSecurityState())), 0);

        Sleep(TDuration::Seconds(10));

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = loginResponse.Token,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);

        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);

        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT_EQUAL(result->Error.Message, "User not found");
        UNIT_ASSERT(result->Token == nullptr);
    }

    Y_UNIT_TEST(LoginEmptyTicketBad) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(true);
        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        NLogin::TLoginProvider provider;

        provider.Audience = "/Root";
        provider.RotateKeys();

        TActorId sender = runtime->AllocateEdgeActor();
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvUpdateLoginSecurityState>(provider.GetSecurityState())), 0);

        provider.CreateUser(MakeCreateUserRequest("user1"));
        auto loginResponse = provider.LoginUser(MakeLoginUserRequest("user1"));

        TString emptyUserToken = "";

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = emptyUserToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);

        TAutoPtr<IEventHandle> handle;

        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(result->Token == nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Ticket is empty");
    }

    Y_UNIT_TEST(TicketFromCertificateCheckIssuerGood) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(kikimrPort);
        settings.SetDomainName("Root");

        const TCertAndKey ca = GenerateCA(TProps::AsCA());
        const TCertAndKey serverCert = GenerateSignedCert(ca, TProps::AsServer());
        const TCertAndKey clientCert = GenerateSignedCert(ca, TProps::AsClient());

        TTempFileHandle serverCertificateFile;
        serverCertificateFile.Write(serverCert.Certificate.data(), serverCert.Certificate.size());
        settings.ServerCertFilePath = serverCertificateFile.Name();

        const TString expectedGroup = settings.AppConfig->GetClientCertificateAuthorization().GetDefaultGroup();

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), runtime->AllocateEdgeActor(), NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = TString(clientCert.Certificate),
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .TicketIsClientCertificate = true,
        })), 0);

        TAutoPtr<IEventHandle> handle;
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT_C(result->Token->IsExist("C=RU,ST=MSK,L=MSK,O=YA,OU=UtTest,CN=localhost@cert"), result->Token->ShortDebugString());
        const auto& groups = result->Token->GetGroupSIDs();
        const std::unordered_set<TString> groupsSet(groups.cbegin(), groups.cend());
        UNIT_ASSERT_C(groupsSet.contains(expectedGroup), "Groups should contain " + expectedGroup);
    }

    Y_UNIT_TEST(CertificateAsBearerTicketIsRejected) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(kikimrPort);
        settings.SetDomainName("Root");

        const TCertAndKey ca = GenerateCA(TProps::AsCA());
        const TCertAndKey serverCert = GenerateSignedCert(ca, TProps::AsServer());
        const TCertAndKey clientCert = GenerateSignedCert(ca, TProps::AsClient());

        TTempFileHandle serverCertificateFile;
        serverCertificateFile.Write(serverCert.Certificate.data(), serverCert.Certificate.size());
        settings.ServerCertFilePath = serverCertificateFile.Name();

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        const TString certificate(clientCert.Certificate);

        auto authorize = [&](const TString& ticket, bool isClientCertificate) {
            runtime->Send(new IEventHandle(MakeTicketParserID(), runtime->AllocateEdgeActor(), new TEvTicketParser::TEvAuthorizeTicket({
                .Ticket = ticket,
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .TicketIsClientCertificate = isClientCertificate,
            })), 0);
            TAutoPtr<IEventHandle> handle;
            auto* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
            return std::make_pair(result->Error, result->Token);
        };

        auto checkRejected = [&] {
            for (const TString& ticket : {certificate, "Certificate " + certificate, "Certificate \n" + certificate}) {
                const auto [error, token] = authorize(ticket, false);
                UNIT_ASSERT_STRINGS_EQUAL_C(error.Message, "Certificate is not accepted as a ticket", ticket);
                UNIT_ASSERT_C(!error.Retryable, ticket);
                UNIT_ASSERT_C(token == nullptr, ticket);
            }
        };

        checkRejected();

        const auto [verifiedError, verifiedToken] = authorize(certificate, true);
        UNIT_ASSERT_C(verifiedError.empty(), verifiedError);
        UNIT_ASSERT(verifiedToken != nullptr);

        // The token cached for the verified peer must not be handed out for the same certificate sent as a ticket
        checkRejected();
    }

    Y_UNIT_TEST(TicketFromCertificateCheckIssuerBad) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(kikimrPort);
        settings.SetDomainName("Root");

        const TCertAndKey caForServerCert = GenerateCA(TProps::AsCA());
        const TCertAndKey serverCert = GenerateSignedCert(caForServerCert, TProps::AsServer());
        TProps caPropertiesForClientCert = TProps::AsCA();
        caPropertiesForClientCert.Organization = "Other org";
        const TCertAndKey caForClientCert = GenerateCA(caPropertiesForClientCert);
        const TCertAndKey clientCert = GenerateSignedCert(caForClientCert, TProps::AsClient());

        TTempFileHandle serverCertificateFile;
        serverCertificateFile.Write(serverCert.Certificate.data(), serverCert.Certificate.size());
        settings.ServerCertFilePath = serverCertificateFile.Name();

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), runtime->AllocateEdgeActor(), NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = TString(clientCert.Certificate),
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .TicketIsClientCertificate = true,
        })), 0);

        TAutoPtr<IEventHandle> handle;
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(result->HasError(), "Expected return error message");
        UNIT_ASSERT_STRINGS_EQUAL(result->Error.Message, "Cannot create token from certificate. Client`s certificate and server`s certificate have different issuers");
        UNIT_ASSERT(result->Token == nullptr);
    }

    Y_UNIT_TEST(TicketFromCertificateWithValidationGood) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(kikimrPort);
        settings.SetDomainName("Root");
        auto& clientCertDefinitions = *settings.AppConfig->MutableClientCertificateAuthorization()->MutableClientCertificateDefinitions();
        auto& firstCertDef = *clientCertDefinitions.Add();
        *firstCertDef.AddSubjectTerms() = MakeSubjectTerm("C", {"RU"});
        *firstCertDef.AddSubjectTerms() = MakeSubjectTerm("ST", {"MSK"});
        *firstCertDef.AddSubjectTerms() = MakeSubjectTerm("L", {"MSK"});
        *firstCertDef.AddSubjectTerms() = MakeSubjectTerm("O", {"YA"});
        *firstCertDef.AddSubjectTerms() = MakeSubjectTerm("OU", {"UtTest"});
        *firstCertDef.AddSubjectTerms() = MakeSubjectTerm("CN", {"localhost"}, {".test.ut.ru"});
        firstCertDef.AddMemberGroups("first.Register.Node.Group@cert");
        firstCertDef.AddMemberGroups("second.Register.Node.Group@cert");

        auto& secondCertDef = *clientCertDefinitions.Add();
        *secondCertDef.AddSubjectTerms() = MakeSubjectTerm("C", {"RU"});
        *secondCertDef.AddSubjectTerms() = MakeSubjectTerm("ST", {"MSK"});
        *secondCertDef.AddSubjectTerms() = MakeSubjectTerm("L", {"MSK"});
        secondCertDef.AddMemberGroups("first.Common.Group@cert");
        secondCertDef.AddMemberGroups("second.Common.Group@cert");

        const TCertAndKey ca = GenerateCA(TProps::AsCA());
        const TCertAndKey serverCert = GenerateSignedCert(ca, TProps::AsServer());
        const TCertAndKey clientCert = GenerateSignedCert(ca, TProps::AsClient());

        TTempFileHandle serverCertificateFile;
        serverCertificateFile.Write(serverCert.Certificate.data(), serverCert.Certificate.size());
        settings.ServerCertFilePath = serverCertificateFile.Name();

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), runtime->AllocateEdgeActor(), NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = TString(clientCert.Certificate),
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .TicketIsClientCertificate = true,
        })), 0);

        TAutoPtr<IEventHandle> handle;
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT_C(result->Token->IsExist("C=RU,ST=MSK,L=MSK,O=YA,OU=UtTest,CN=localhost@cert"), result->Token->ShortDebugString());
        const auto& groups = result->Token->GetGroupSIDs();
        const std::unordered_set<TString> groupsSet(groups.cbegin(), groups.cend());
        std::vector<TString> expectedGroups(firstCertDef.GetMemberGroups().cbegin(), firstCertDef.GetMemberGroups().cend());
        expectedGroups.insert(expectedGroups.end(), secondCertDef.GetMemberGroups().cbegin(), secondCertDef.GetMemberGroups().cend());
        for (const auto& expectedGroup : expectedGroups) {
            UNIT_ASSERT_C(groupsSet.contains(expectedGroup), "Groups should contain: " + expectedGroup);
        }
    }

    Y_UNIT_TEST(TicketFromCertificateWithValidationDifferentIssuersGood) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(kikimrPort);
        settings.SetDomainName("Root");
        auto& clientCertDefinitions = *settings.AppConfig->MutableClientCertificateAuthorization()->MutableClientCertificateDefinitions();
        auto& certDef = *clientCertDefinitions.Add();
        *certDef.AddSubjectTerms() = MakeSubjectTerm("C", {"RU"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("ST", {"MSK"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("L", {"MSK"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("O", {"YA"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("OU", {"UtTest"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("CN", {"localhost"}, {".test.ut.ru"});
        certDef.SetRequireSameIssuer(false);
        certDef.AddMemberGroups("test.Register.Node.Group@cert");

        const TCertAndKey caForServerCert = GenerateCA(TProps::AsCA());
        const TCertAndKey serverCert = GenerateSignedCert(caForServerCert, TProps::AsServer());
        TProps caPropertiesForClientCert = TProps::AsCA();
        caPropertiesForClientCert.Organization = "Other org";
        const TCertAndKey caForClientCert = GenerateCA(caPropertiesForClientCert);
        const TCertAndKey clientCert = GenerateSignedCert(caForClientCert, TProps::AsClient());

        TTempFileHandle serverCertificateFile;
        serverCertificateFile.Write(serverCert.Certificate.data(), serverCert.Certificate.size());
        settings.ServerCertFilePath = serverCertificateFile.Name();

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), runtime->AllocateEdgeActor(), NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = TString(clientCert.Certificate),
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .TicketIsClientCertificate = true,
        })), 0);

        TAutoPtr<IEventHandle> handle;
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT_C(result->Token->IsExist("C=RU,ST=MSK,L=MSK,O=YA,OU=UtTest,CN=localhost@cert"), result->Token->ShortDebugString());
        const auto& groups = result->Token->GetGroupSIDs();
        const std::unordered_set<TString> groupsSet(groups.cbegin(), groups.cend());
        const std::vector<TString> expectedGroups(certDef.GetMemberGroups().cbegin(), certDef.GetMemberGroups().cend());
        for (const auto& expectedGroup : expectedGroups) {
            UNIT_ASSERT_C(groupsSet.contains(expectedGroup), "Groups should contain: " + expectedGroup);
        }
    }

    Y_UNIT_TEST(TicketFromCertificateWithValidationDifferentIssuersBad) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(kikimrPort);
        settings.SetDomainName("Root");
        auto& clientCertDefinitions = *settings.AppConfig->MutableClientCertificateAuthorization()->MutableClientCertificateDefinitions();
        auto& certDef = *clientCertDefinitions.Add();
        *certDef.AddSubjectTerms() = MakeSubjectTerm("C", {"RU"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("ST", {"MSK"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("L", {"MSK"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("O", {"YA"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("OU", {"UtTest"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("CN", {"localhost"}, {".test.ut.ru"});
        certDef.AddMemberGroups("test.Register.Node.Group@cert");

        const TCertAndKey caForServerCert = GenerateCA(TProps::AsCA());
        const TCertAndKey serverCert = GenerateSignedCert(caForServerCert, TProps::AsServer());
        TProps caPropertiesForClientCert = TProps::AsCA();
        caPropertiesForClientCert.Organization = "Other org";
        const TCertAndKey caForClientCert = GenerateCA(caPropertiesForClientCert);
        const TCertAndKey clientCert = GenerateSignedCert(caForClientCert, TProps::AsClient());

        TTempFileHandle serverCertificateFile;
        serverCertificateFile.Write(serverCert.Certificate.data(), serverCert.Certificate.size());
        settings.ServerCertFilePath = serverCertificateFile.Name();

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), runtime->AllocateEdgeActor(), NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = TString(clientCert.Certificate),
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .TicketIsClientCertificate = true,
        })), 0);

        TAutoPtr<IEventHandle> handle;
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(result->HasError(), "Expected return error message");
        UNIT_ASSERT_STRINGS_EQUAL(result->Error.Message, "Cannot create token from certificate. Client certificate failed verification");
        UNIT_ASSERT(result->Token == nullptr);
    }

    Y_UNIT_TEST(TicketFromCertificateWithValidationDefaultGroupGood) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(kikimrPort);
        settings.SetDomainName("Root");
        auto& clientCertDefinitions = *settings.AppConfig->MutableClientCertificateAuthorization()->MutableClientCertificateDefinitions();
        auto& certDef = *clientCertDefinitions.Add();
        *certDef.AddSubjectTerms() = MakeSubjectTerm("C", {"RU"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("ST", {"MSK"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("L", {"MSK"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("O", {"YA"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("OU", {"UtTest"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("CN", {"localhost"}, {".test.ut.ru"});

        const TCertAndKey ca = GenerateCA(TProps::AsCA());
        const TCertAndKey serverCert = GenerateSignedCert(ca, TProps::AsServer());
        const TCertAndKey clientCert = GenerateSignedCert(ca, TProps::AsClient());

        TTempFileHandle serverCertificateFile;
        serverCertificateFile.Write(serverCert.Certificate.data(), serverCert.Certificate.size());
        settings.ServerCertFilePath = serverCertificateFile.Name();

        const TString expectedGroup = settings.AppConfig->GetClientCertificateAuthorization().GetDefaultGroup();

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), runtime->AllocateEdgeActor(), NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = TString(clientCert.Certificate),
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .TicketIsClientCertificate = true,
        })), 0);

        TAutoPtr<IEventHandle> handle;
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT_C(result->Token->IsExist("C=RU,ST=MSK,L=MSK,O=YA,OU=UtTest,CN=localhost@cert"), result->Token->ShortDebugString());
        const auto& groups = result->Token->GetGroupSIDs();
        const std::unordered_set<TString> groupsSet(groups.cbegin(), groups.cend());
        UNIT_ASSERT_C(groupsSet.contains(expectedGroup), "Groups should contain: " + expectedGroup);
    }

    Y_UNIT_TEST(TicketFromCertificateWithValidationBad) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(kikimrPort);
        settings.SetDomainName("Root");
        auto& clientCertDefinitions = *settings.AppConfig->MutableClientCertificateAuthorization()->MutableClientCertificateDefinitions();
        auto& certDef = *clientCertDefinitions.Add();
        *certDef.AddSubjectTerms() = MakeSubjectTerm("C", {"RU"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("ST", {"MSK"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("L", {"MSK"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("O", {"Other org"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("OU", {"UtTest"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("CN", {"localhost"}, {".test.ut.ru"});

        const TCertAndKey ca = GenerateCA(TProps::AsCA());
        const TCertAndKey serverCert = GenerateSignedCert(ca, TProps::AsServer());
        const TCertAndKey clientCert = GenerateSignedCert(ca, TProps::AsClient());

        TTempFileHandle serverCertificateFile;
        serverCertificateFile.Write(serverCert.Certificate.data(), serverCert.Certificate.size());
        settings.ServerCertFilePath = serverCertificateFile.Name();

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), runtime->AllocateEdgeActor(), NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = TString(clientCert.Certificate),
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .TicketIsClientCertificate = true,
        })), 0);

        TAutoPtr<IEventHandle> handle;
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(result->HasError(), "Expected return error message");
        UNIT_ASSERT_STRINGS_EQUAL(result->Error.Message, "Cannot create token from certificate. Client certificate failed verification");
        UNIT_ASSERT(result->Token == nullptr);
    }

    Y_UNIT_TEST(TicketFromCertificateWithValidationCheckIssuerBad) {
        using namespace Tests;
        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(kikimrPort);
        settings.SetDomainName("Root");
        auto& clientCertDefinitions = *settings.AppConfig->MutableClientCertificateAuthorization()->MutableClientCertificateDefinitions();
        auto& certDef = *clientCertDefinitions.Add();
        *certDef.AddSubjectTerms() = MakeSubjectTerm("C", {"RU"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("ST", {"MSK"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("L", {"MSK"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("O", {"Other org"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("OU", {"UtTest"});
        *certDef.AddSubjectTerms() = MakeSubjectTerm("CN", {"localhost"}, {".test.ut.ru"});

        const TCertAndKey caForServerCert = GenerateCA(TProps::AsCA());
        const TCertAndKey serverCert = GenerateSignedCert(caForServerCert, TProps::AsServer());
        TProps caPropertiesForClientCert = TProps::AsCA();
        caPropertiesForClientCert.Organization = "Other org";
        const TCertAndKey caForClientCert = GenerateCA(caPropertiesForClientCert);
        const TCertAndKey clientCert = GenerateSignedCert(caForClientCert, TProps::AsClient());

        TTempFileHandle serverCertificateFile;
        serverCertificateFile.Write(serverCert.Certificate.data(), serverCert.Certificate.size());
        settings.ServerCertFilePath = serverCertificateFile.Name();

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), runtime->AllocateEdgeActor(), NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = TString(clientCert.Certificate),
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .TicketIsClientCertificate = true,
        })), 0);

        TAutoPtr<IEventHandle> handle;
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(result->HasError(), "Expected return error message");
        UNIT_ASSERT_STRINGS_EQUAL(result->Error.Message, "Cannot create token from certificate. Client certificate failed verification");
        UNIT_ASSERT(result->Token == nullptr);
    }

    template <typename TAccessServiceMock>
    void AccessServiceAuthenticationOk() {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 accessServicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(accessServicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        TString userToken = "user1";
        TString requestId = "authenticate-request-id";

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), runtime->AllocateEdgeActor(), NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = "Bearer " + userToken,
            .TraceContext = {PEER_NAME, requestId},
        })), 0);

        TAutoPtr<IEventHandle> handle;
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.AuthorizeCount.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.AuthenticateCount.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Ticket, userToken);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), userToken + "@as");
        UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.CapturedXUserIP, PEER_NAME);
        UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.CapturedRequestId, requestId);
    }

    Y_UNIT_TEST(AccessServiceAuthenticationOk) {
        AccessServiceAuthenticationOk<NKikimr::TAccessServiceMock>();
    }

    Y_UNIT_TEST(NebiusAccessServiceAuthenticationOk) {
        AccessServiceAuthenticationOk<NKikimr::TNebiusAccessServiceMock>();
    }

    Y_UNIT_TEST(AccessServiceAuthenticationOnlyIgnoresAuthorizeEntries) {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 accessServicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(accessServicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<NKikimr::TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = [](const TTicketParserSettings& s) -> IActor* {
            return new TTicketParserAuthenticationOnly(s);
        };
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        TClient client(settings);
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        NKikimr::TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;
        const TString userToken = "user1";
        const TVector<std::pair<TString, TString>> dbAttrs = {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}};
        const TVector<std::pair<TString, TString>> gizmoAttrs = {{"gizmo_id", "gizmo"}};

        auto request = NActors::MakeEventUnique<TEvTicketParser::TEvAuthorizeTicket>(
            TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = "Bearer " + userToken,
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = {
                    {TEvAuthorizeTicket::ToPermissions({"ydb.databases.connect"}), dbAttrs},
                    {TEvAuthorizeTicket::ToPermissions({"ydb.developerApi.get"}), gizmoAttrs},
                },
            }
        );
        const TString key = TTicketParserAuthenticationOnly::GetCacheKey(request.get());
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, request.release()), 0);

        TEvTicketParser::TEvAuthorizeTicketResult* result =
            runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.AuthorizeCount.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.AuthenticateCount.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), userToken + "@as");
        UNIT_ASSERT_C(!result->Token->IsExist("ydb.databases.connect@as"), result->Token->ShortDebugString());
        UNIT_ASSERT_C(!result->Token->IsExist("ydb.databases.connect-bbbb4554@as"), result->Token->ShortDebugString());
        UNIT_ASSERT_C(!result->Token->IsExist("ydb.developerApi.get-gizmo@as"), result->Token->ShortDebugString());

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvRefreshTicket>(key)), 0);
        NActors::TDispatchOptions options;
        options.CustomFinalCondition = [&] {
            return accessServiceMock.AuthenticateCount.load() >= 2;
        };
        runtime->DispatchEvents(options, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.AuthenticateCount.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.AuthorizeCount.load(), 0);
    }

    Y_UNIT_TEST(CacheHitTraceContextIsUsedForAccessServiceRefresh) {
        using namespace Tests;

        TPortManager tp;
        const ui16 port = tp.GetPort(2134);
        const ui16 grpcPort = tp.GetPort(2135);
        const ui16 servicePort = tp.GetPort(4284);
        const TString accessServiceEndpoint = "localhost:" + ToString(servicePort);

        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<NKikimr::TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        authConfig.SetRefreshPeriod("1h");
        authConfig.SetRefreshTime("1h");

        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        NKikimr::TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        const TActorId sender = runtime->AllocateEdgeActor();
        const TString ticket = "Bearer user1";

        const auto authorize = [&](const TString& peerName, const TString& requestId) {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = ticket,
                .TraceContext = {peerName, requestId},
            })), 0);

            TAutoPtr<IEventHandle> handle;
            auto* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
            UNIT_ASSERT_C(!result->HasError(), result->Error);
        };

        authorize("192.168.0.1", "initial-request-id");
        UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.AuthenticateCount.load(), 1);

        const TString latestPeerName = "192.168.0.2";
        const TString latestRequestId = "latest-request-id";
        authorize(latestPeerName, latestRequestId);
        UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.AuthenticateCount.load(), 1);

        runtime->Send(IEventHandle::Create(
            MakeTicketParserID(),
            sender,
            NActors::NewEvent<TEvTicketParser::TEvRefreshTicket>(ticket + ":")), 0);

        const TInstant deadline = TInstant::Now() + TDuration::Seconds(5);
        while (accessServiceMock.AuthenticateCount.load() < 2 && TInstant::Now() < deadline) {
            Sleep(TDuration::MilliSeconds(20));
        }
        UNIT_ASSERT_C(accessServiceMock.AuthenticateCount.load() >= 2, "AccessService refresh request did not arrive");

        with_lock (accessServiceMock.MetadataMutex) {
            UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.CapturedXUserIP, latestPeerName);
            UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.CapturedRequestId, latestRequestId);
        }
    }

    Y_UNIT_TEST(AccessServiceAuthenticationApiKeyOk) {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 accessServicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(accessServicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseAccessService(true);
        authConfig.SetUseAccessServiceApiKey(IsApiKeySupported<TAccessServiceMock>());
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        TString userToken = "ApiKey ApiKey-value-valid";

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        accessServiceMock.AllowedUserApiKeys.insert("ApiKey-value-valid");
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), runtime->AllocateEdgeActor(), NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);

        TAutoPtr<IEventHandle> handle;
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
    }

    Y_UNIT_TEST(AuthenticationWithUserAccount) {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        TString accessServiceEndpoint = "localhost:" + ToString(tp.GetPort(4284));
        TString userAccountServiceEndpoint = "localhost:" + ToString(tp.GetPort(4285));
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseStaff(false);
        authConfig.SetUseAccessService(true);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseUserAccountService(true);
        authConfig.SetUseUserAccountServiceTLS(false);
        authConfig.SetUserAccountServiceEndpoint(userAccountServiceEndpoint);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TString userToken = "user1";

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        accessServiceMock.AllowedUserTokens.insert("user1");
        grpc::ServerBuilder builder1;
        builder1.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder1.BuildAndStart());

        // User Account Service Mock
        TUserAccountServiceMock userAccountServiceMock;
        auto& user1 = userAccountServiceMock.UserAccountData["user1"];
        user1.mutable_yandex_passport_user_account()->set_login("login1");
        grpc::ServerBuilder builder2;
        builder2.AddListeningPort(userAccountServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&userAccountServiceMock);
        std::unique_ptr<grpc::Server> userAccountServer(builder2.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "login1@passport");
    }

    template <typename TAccessServiceMock>
    void AuthenticationUnavailable() {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TString userToken = "user1";

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        accessServiceMock.UnavailableTokens.insert(userToken);
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Service Unavailable");
        UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.AuthorizeCount.load(), 0);
        UNIT_ASSERT_GE(accessServiceMock.AuthenticateCount.load(), 1);
    }

    Y_UNIT_TEST(AuthenticationUnavailable) {
        AuthenticationUnavailable<NKikimr::TAccessServiceMock>();
    }

    Y_UNIT_TEST(NebiusAuthenticationUnavailable) {
        AuthenticationUnavailable<NKikimr::TNebiusAccessServiceMock>();
    }

    template <typename TAccessServiceMock>
    void AuthenticationRetryError() {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        authConfig.SetMinErrorRefreshTime("300ms");
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        accessServiceMock.ShouldGenerateRetryableError = true;

        // for signature
        TEvTicketParser::TEvAuthorizeTicket::TAccessKeySignature signature {.AccessKeyId = "AKIAIOSFODNN7EXAMPLE"};
        TEvTicketParser::TEvAuthorizeTicket::TAccessKeySignature retrySignature = signature;

        if (IsSignatureSupported<TAccessServiceMock>()) {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithSignature{
                .Signature = std::move(signature),
                .TraceContext = {PEER_NAME, REQUEST_ID},
            })), 0);
        } else {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = "user1",
                .TraceContext = {PEER_NAME, REQUEST_ID},
            })), 0);
        }
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Service Unavailable");

        Sleep(TDuration::Seconds(2));
        accessServiceMock.ShouldGenerateRetryableError = false;
        Sleep(TDuration::Seconds(10));

        if (IsSignatureSupported<TAccessServiceMock>()) {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithSignature{
                .Signature = std::move(retrySignature),
                .TraceContext = {PEER_NAME, REQUEST_ID},
            })), 0);
        } else {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = "user1",
                .TraceContext = {PEER_NAME, REQUEST_ID},
            })), 0);
        }
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1@as");
        UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.AuthorizeCount.load(), 0);
        UNIT_ASSERT_GE(accessServiceMock.AuthenticateCount.load(), 2);
    }

    Y_UNIT_TEST(AuthenticationRetryError) {
        AuthenticationRetryError<NKikimr::TAccessServiceMock>();
    }

    Y_UNIT_TEST(NebiusAuthenticationRetryError) {
        AuthenticationRetryError<NKikimr::TNebiusAccessServiceMock>();
    }

    template <typename TAccessServiceMock>
    void AuthenticationRetryErrorImmediately() {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        authConfig.SetRefreshPeriod("5s");
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        accessServiceMock.ShouldGenerateOneRetryableError = true;

        // for signature
        TEvTicketParser::TEvAuthorizeTicket::TAccessKeySignature signature {.AccessKeyId = "AKIAIOSFODNN7EXAMPLE"};
        TEvTicketParser::TEvAuthorizeTicket::TAccessKeySignature retrySignature = signature;

        if (IsSignatureSupported<TAccessServiceMock>()) {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithSignature{
                .Signature = std::move(signature),
                .TraceContext = {PEER_NAME, REQUEST_ID},
            })), 0);
        } else {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = TString("user1"),
                .TraceContext = {PEER_NAME, REQUEST_ID},
            })), 0);
        }
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Service Unavailable");

        Sleep(TDuration::Seconds(2));

        if (IsSignatureSupported<TAccessServiceMock>()) {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithSignature{
                .Signature = std::move(retrySignature),
                .TraceContext = {PEER_NAME, REQUEST_ID},
            })), 0);
        } else {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = TString("user1"),
                .TraceContext = {PEER_NAME, REQUEST_ID},
            })), 0);
        }
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1@as");
        UNIT_ASSERT_VALUES_EQUAL(accessServiceMock.AuthorizeCount.load(), 0);
        UNIT_ASSERT_GE(accessServiceMock.AuthenticateCount.load(), 2);
    }

    Y_UNIT_TEST(AuthenticationRetryErrorImmediately) {
        AuthenticationRetryErrorImmediately<NKikimr::TAccessServiceMock>();
    }

    Y_UNIT_TEST(NebiusAuthenticationRetryErrorImmediately) {
        AuthenticationRetryErrorImmediately<NKikimr::TNebiusAccessServiceMock>();
    }

    template <typename TAccessServiceMock>
    void AuthorizationRetryError() {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        authConfig.SetMinErrorRefreshTime("300ms");
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        accessServiceMock.ShouldGenerateRetryableError = true;

        // for signature
        TEvTicketParser::TEvAuthorizeTicket::TAccessKeySignature signature {.AccessKeyId = "AKIAIOSFODNN7EXAMPLE"};
        TEvTicketParser::TEvAuthorizeTicket::TAccessKeySignature retrySignature = signature;

        const TVector<TEvTicketParser::TEvAuthorizeTicket::TEntry> entries {
            {
                TEvAuthorizeTicket::ToPermissions({"something.read"}),
                {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
            }
        };

        if (IsSignatureSupported<TAccessServiceMock>()) {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithSignature{
                .Signature = std::move(signature),
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = entries,
            })), 0);
        } else {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = "user1",
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = entries,
            })), 0);
        }

        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Service Unavailable");

        Sleep(TDuration::Seconds(2));
        accessServiceMock.ShouldGenerateRetryableError = false;
        Sleep(TDuration::Seconds(10));

        if (IsSignatureSupported<TAccessServiceMock>()) {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithSignature{
                .Signature = std::move(retrySignature),
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = entries,
            })), 0);
        } else {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = "user1",
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = entries,
            })), 0);
        }

        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1@as");
        UNIT_ASSERT(result->Token->IsExist("something.read-bbbb4554@as"));
        UNIT_ASSERT(!result->Token->IsExist("something.write-bbbb4554@as"));
    }

    Y_UNIT_TEST(BulkAuthorizationRetryError) {
        AuthorizationRetryError<NKikimr::TAccessServiceMock>();
    }

    Y_UNIT_TEST(NebiusAuthorizationRetryError) {
        AuthorizationRetryError<NKikimr::TNebiusAccessServiceMock>();
    }

    template <typename TAccessServiceMock>
    void AuthorizationRetryErrorImmediately() {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        authConfig.SetRefreshPeriod("5s");
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        accessServiceMock.ShouldGenerateOneRetryableError = true;

        // for signature
        TEvTicketParser::TEvAuthorizeTicket::TAccessKeySignature signature {.AccessKeyId = "AKIAIOSFODNN7EXAMPLE"};
        TEvTicketParser::TEvAuthorizeTicket::TAccessKeySignature retrySignature = signature;

        const TVector<TEvTicketParser::TEvAuthorizeTicket::TEntry> entries {
            {
                TEvAuthorizeTicket::ToPermissions({"something.read"}),
                {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
            }
        };

        if (IsSignatureSupported<TAccessServiceMock>()) {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithSignature{
                .Signature = std::move(signature),
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = entries,
            })), 0);
        } else {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = "user1",
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = entries,
            })), 0);
        }

        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Service Unavailable");

        Sleep(TDuration::Seconds(2));

        if (IsSignatureSupported<TAccessServiceMock>()) {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithSignature{
                .Signature = std::move(retrySignature),
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = entries,
            })), 0);
        } else {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = "user1",
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = entries,
            })), 0);
        }

        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1@as");
        UNIT_ASSERT(result->Token->IsExist("something.read-bbbb4554@as"));
        UNIT_ASSERT(!result->Token->IsExist("something.write-bbbb4554@as"));
    }

    Y_UNIT_TEST(BulkAuthorizationRetryErrorImmediately) {
        AuthorizationRetryErrorImmediately<NKikimr::TAccessServiceMock>();
    }

    Y_UNIT_TEST(NebiusAuthorizationRetryErrorImmediately) {
        AuthorizationRetryErrorImmediately<NKikimr::TNebiusAccessServiceMock>();
    }

    Y_UNIT_TEST(AuthenticationUnsupported) {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(false);
        authConfig.SetUseAccessService(true);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TString userToken = "Login user1";

        // Access Server Mock
        NKikimr::TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        accessServiceMock.UnavailableTokens.insert(userToken);
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(!result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Token is not supported");
    }

    Y_UNIT_TEST(NebiusAccessKeySignatureUnsupported) {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(false);
        authConfig.SetUseAccessService(true);
        authConfig.SetAccessServiceType("Nebius_v1");
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        // Access Server Mock
        NKikimr::TNebiusAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        TEvTicketParser::TEvAuthorizeTicket::TAccessKeySignature signature {.AccessKeyId = "AKIAIOSFODNN7EXAMPLE"};
        TEvTicketParser::TEvAuthorizeTicket::TAccessKeySignature retrySignature = signature;
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithSignature{
            .Signature = std::move(signature),
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);

        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(!result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Access key signature is not supported");
    }

    Y_UNIT_TEST(AuthenticationUnknown) {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseAccessService(true);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TString userToken = "bebebe user1";

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        accessServiceMock.UnavailableTokens.insert(userToken);
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
        })), 0);
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(!result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Unknown token");
    }

    template <typename TAccessServiceMock>
    void Authorization() {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceApiKey(IsApiKeySupported<TAccessServiceMock>());
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TString userToken = "user1";

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        TVector<std::pair<TString, TString>> attrs = {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}};
        if constexpr (IsNebiusAccessService<TAccessServiceMock>()) {
            accessServiceMock.ContainerId = "aaaa1234";
        }

        // Authorization successful.
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions({"something.read"}),
                    attrs
                }
            },
        })), 0);
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT_EQUAL(result->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_USER);
        UNIT_ASSERT_C(result->Token->IsExist("something.read-bbbb4554@as"), result->Token->ShortDebugString());
        UNIT_ASSERT_C(!result->Token->IsExist("something.write-bbbb4554@as"), result->Token->ShortDebugString());

        accessServiceMock.AllowedUserPermissions.insert("user1-something.connect");
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions(
                        {"something.read", "something.connect", "something.list", "something.update"}
                    ),
                    attrs
                }
            },
        })), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT_EQUAL(result->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_USER);
        UNIT_ASSERT_C(result->Token->IsExist("something.read-bbbb4554@as"), result->Token->ShortDebugString());
        UNIT_ASSERT_C(result->Token->IsExist("something.connect-bbbb4554@as"), result->Token->ShortDebugString());
        UNIT_ASSERT_C(!result->Token->IsExist("something.list-bbbb4554@as"), result->Token->ShortDebugString());
        UNIT_ASSERT_C(!result->Token->IsExist("something.update-bbbb4554@as"), result->Token->ShortDebugString());

        // Authorization ApiKey successful.
        if constexpr (IsApiKeySupported<TAccessServiceMock>()) {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = "ApiKey ApiKey-value-valid",
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = {
                    {
                        TEvAuthorizeTicket::ToPermissions({"something.read"}),
                        attrs
                    }
                },
            })), 0);
            result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
            UNIT_ASSERT_C(!result->HasError(), result->Error);
            UNIT_ASSERT_EQUAL(result->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_USER);
            UNIT_ASSERT_C(result->Token->IsExist("something.read-bbbb4554@as"), result->Token->ShortDebugString());
            UNIT_ASSERT_C(!result->Token->IsExist("something.write-bbbb4554@as"), result->Token->ShortDebugString());
        }

        if constexpr (IsNebiusAccessService<TAccessServiceMock>()) {
            // check wrong container
            accessServiceMock.ContainerId = "other_container";
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = userToken,
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = {
                    {
                        TEvAuthorizeTicket::ToPermissions(
                            {"something.read", "read.something", "something.connect", "something.list", "something.update"}
                        ),
                        attrs
                    }
                },
            })), 0);
            TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
            UNIT_ASSERT_C(result->HasError(), result->Token->ShortDebugString());

            // switch off this check
            accessServiceMock.ContainerId = "";
        }

        // Authorization failure with not enough permissions.
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {{
                {
                    TEvAuthorizeTicket::ToPermissions({"something.write"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
                },
            }},
        })), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Access Denied");
        UNIT_ASSERT(!result->Error.Retryable);

        // Authorization successful.
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {{
                {
                    TEvAuthorizeTicket::ToPermissions({"something.read"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
                },
            }},
        })), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT_EQUAL(result->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_USER);
        UNIT_ASSERT_C(result->Token->IsExist("something.read-bbbb4554@as"), result->Token->ShortDebugString());
        UNIT_ASSERT_C(!result->Token->IsExist("something.write-bbbb4554@as"), result->Token->ShortDebugString());

        // Authorization failure with invalid token.
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = "invalid",
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions({"something.read"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
                }
            },
        })), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(!result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Access Denied");

        // Authorization failure with access denied token.
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = "invalid-token1",
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions({"something.read"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
                }
            },
        })), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(!result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Access Denied");

        // Authorization failure with wrong folder_id.
        accessServiceMock.AllowedResourceIds.emplace("cccc1234");
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions({"something.read"}),
                    {{"folder_id", "XXXXXXXX"}, {"database_id", "XXXXXXXX"}}
                }
            },
        })), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(!result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Access Denied");

        if constexpr (IsNebiusAccessService<TAccessServiceMock>()) {
            accessServiceMock.ContainerId = "aaaa1234";
        }
        accessServiceMock.AllowedResourceIds.clear();
        accessServiceMock.AllowedResourceIds.emplace("aaaa1234");
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions({"something.read"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "XXXXXXXX"}}
                }
            },
        })), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT_EQUAL(result->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_USER);
        UNIT_ASSERT_C(result->Token->IsExist("something.read-XXXXXXXX@as"), result->Token->ShortDebugString());

        if constexpr (IsNebiusAccessService<TAccessServiceMock>()) {
            accessServiceMock.ContainerId = "";
        } else {
            accessServiceMock.AllowedResourceIds.clear();
        }

        // Authorization successful with right database_id.
        accessServiceMock.AllowedResourceIds.emplace("bbbb4554");
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions({"something.read"}),
                    {{"folder_id", "XXXXXXXX"}, {"database_id", "bbbb4554"}}
                }
            },
        })), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT_EQUAL(result->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_USER);
        UNIT_ASSERT_C(result->Token->IsExist("something.read-bbbb4554@as"), result->Token->ShortDebugString());

        if constexpr (!IsNebiusAccessService<TAccessServiceMock>()) {
            // Authorization successful for gizmo resource
            accessServiceMock.AllowedResourceIds.clear();
            accessServiceMock.AllowedResourceIds.emplace("gizmo");
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = userToken,
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = {
                    { TEvAuthorizeTicket::ToPermissions({"monitoring.view"}), {{"gizmo_id", "gizmo"}} }
                },
            })), 0);
            result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
            UNIT_ASSERT_C(!result->HasError(), result->Error);
            UNIT_ASSERT_EQUAL(result->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_USER);
            UNIT_ASSERT_VALUES_EQUAL_C(result->Token->GetGroupSIDs().size(), 4, result->Token->ShortDebugString());
            UNIT_ASSERT_C(result->Token->IsExist("all-users@well-known"), result->Token->ShortDebugString());
            UNIT_ASSERT_C(result->Token->IsExist("monitoring.view@as"), result->Token->ShortDebugString());
            UNIT_ASSERT_C(result->Token->IsExist("monitoring.view-gizmo@as"), result->Token->ShortDebugString());
            UNIT_ASSERT_C(result->Token->IsExist("user1@as"), result->Token->ShortDebugString());
        } else {
            // Authorization successful for cluster resource
            accessServiceMock.AllowedResourceIds.clear();
            accessServiceMock.AllowedResourceIds.emplace("folder");
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = userToken,
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = {
                    { TEvAuthorizeTicket::ToPermissions({"monitoring.view"}), {{"folder_id", "folder"}} }
                },
            })), 0);
            result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
            UNIT_ASSERT_C(!result->HasError(), result->Error);
            UNIT_ASSERT_EQUAL(result->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_USER);
            UNIT_ASSERT_VALUES_EQUAL_C(result->Token->GetGroupSIDs().size(), 3, result->Token->ShortDebugString());
            UNIT_ASSERT_C(result->Token->IsExist("all-users@well-known"), result->Token->ShortDebugString());
            UNIT_ASSERT_C(result->Token->IsExist("monitoring.view@as"), result->Token->ShortDebugString());
            UNIT_ASSERT_C(result->Token->IsExist("user1@as"), result->Token->ShortDebugString());
        }

        {
            if constexpr (IsNebiusAccessService<TAccessServiceMock>()) {
                accessServiceMock.AllowedServiceTokens["service1"] =
                    accessServiceMock.AllowedServiceTokens["service2"] =
                    accessServiceMock.AllowedServiceTokens["service3"];
            }
            accessServiceMock.AllowedServicePermissions["service1-something.write"] =
                accessServiceMock.AllowedServicePermissions["service2-something.write"] =
                accessServiceMock.AllowedServicePermissions["service3-something.write"];

            TString serviceToken = "service1";
            accessServiceMock.AllowedResourceIds.clear();
            accessServiceMock.AllowedResourceIds.emplace("folder");
            TVector<std::pair<TString, TString>> serviceAttrs = {{"folder_id", "folder"}, {"database_id", "123"}};

            runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = serviceToken,
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = {
                    { TEvAuthorizeTicket::ToPermissions({"something.write"}), serviceAttrs }
                },
            })), 0);
            result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
            UNIT_ASSERT_C(!result->HasError(), result->Error);
            UNIT_ASSERT_EQUAL(result->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_SERVICE);
            UNIT_ASSERT_C(result->Token->IsExist("service1@as"), result->Token->ShortDebugString());

            // Service with impersonation chain
            if constexpr (IsNebiusAccessService<TAccessServiceMock>()) {
                accessServiceMock
                    .BuildImpersonationChain()
                    .ServiceAccount("srv");

                serviceToken = "service2";
                runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                    .Ticket = serviceToken,
                    .TraceContext = {PEER_NAME, REQUEST_ID},
                    .Entries = {
                        { TEvAuthorizeTicket::ToPermissions({"something.write"}), serviceAttrs }
                    },
                })), 0);
                result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
                UNIT_ASSERT_C(!result->HasError(), result->Error);
                UNIT_ASSERT_EQUAL(result->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_SERVICE);
                UNIT_ASSERT_C(result->Token->IsExist("service2@as"), result->Token->ShortDebugString());

                accessServiceMock
                    .BuildImpersonationChain()
                    .ServiceAccount("one_more_service")
                    .ChainLink()
                    .ServiceAccount("srv")
                    .ServiceAccount("srv2")
                    .UserAccount("user1")
                    .ServiceAccount("srv3");

                serviceToken = "service3";
                runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                    .Ticket = serviceToken,
                    .TraceContext = {PEER_NAME, REQUEST_ID},
                    .Entries = {
                        { TEvAuthorizeTicket::ToPermissions({"something.write"}), serviceAttrs }
                    },
                })), 0);
                result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
                UNIT_ASSERT_C(!result->HasError(), result->Error);
                UNIT_ASSERT_EQUAL(result->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_SERVICE_IMPERSONATED_FROM_USER);
                UNIT_ASSERT_C(result->Token->IsExist("service3@as"), result->Token->ShortDebugString());
            }
        }
    }

    Y_UNIT_TEST(BulkAuthorization) {
        Authorization<NKikimr::TAccessServiceMock>();
    }

    Y_UNIT_TEST(NebiusAuthorization) {
        Authorization<NKikimr::TNebiusAccessServiceMock>();
    }

    struct TSetup : NUnitTest::TBaseFixture {
        using TBatch = TEvTicketParser::TEvBulkAuthorizeTicket;
        using TResult = TEvTicketParser::TEvBulkAuthorizeTicketResult;
        using TPermissions = TVector<TEvAuthorizeTicket::TPermission>;

        TPortManager Ports;
        NKikimr::TAccessServiceMock AccessService;
        std::unique_ptr<grpc::Server> AccessServer;
        Tests::TServer::TPtr Server;

        const TVector<std::pair<TString, TString>> Folder1 = {{"database_id", "db"}, {"folder_id", "folder-1"}};
        const TVector<std::pair<TString, TString>> Folder2 = {{"database_id", "db"}, {"folder_id", "folder-2"}};
        const TEvAuthorizeTicket::TPermission Read = TEvAuthorizeTicket::Optional("something.read");
        const TEvAuthorizeTicket::TPermission RequiredRead = TEvAuthorizeTicket::Required("something.read");
        const TEvAuthorizeTicket::TPermission View = TEvAuthorizeTicket::Optional("monitoring.view");

        void SetUp(NUnitTest::TTestContext&) override {
            const TString endpoint = "localhost:" + ToString(Ports.GetPort(4284));
            grpc::ServerBuilder builder;
            builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials()).RegisterService(&AccessService);
            AccessServer = builder.BuildAndStart();
            UNIT_ASSERT(AccessServer);

            NKikimrProto::TAuthConfig authConfig;
            SetUseAccessService<NKikimr::TAccessServiceMock>(authConfig);
            authConfig.SetUseAccessServiceTLS(false);
            authConfig.SetAccessServiceEndpoint(endpoint);
            Tests::TServerSettings settings(Ports.GetPort(2134), authConfig);
            settings.SetDomainName("Root");
            settings.CreateTicketParser = NKikimr::CreateTicketParser;
            Server = MakeIntrusive<Tests::TServer>(settings);
        }

        TAutoPtr<TResult> Authorize(const TString& ticket, std::vector<TEvAuthorizeTicket::TEntry> entries) {
            auto* runtime = Server->GetRuntime();
            const auto sender = runtime->AllocateEdgeActor();
            auto request = MakeHolder<TBatch>(ticket, TEvAuthorizeTicket::TTraceContext{PEER_NAME, REQUEST_ID});
            request->Entries = std::move(entries);
            runtime->Send(new IEventHandle(MakeTicketParserID(), sender, request.Release(), 0, 42));
            auto response = runtime->GrabEdgeEvent<TResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 42);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Ticket, ticket);
            return response->Release();
        }

        static bool SameEntry(const TEvAuthorizeTicket::TEntry& lhs, const TEvAuthorizeTicket::TEntry& rhs) {
            const auto samePermission = [](const auto& a, const auto& b) {
                return a.Permission == b.Permission && a.Required == b.Required;
            };
            return std::ranges::is_permutation(lhs.Attributes, rhs.Attributes)
                && std::ranges::is_permutation(lhs.Permissions, rhs.Permissions, samePermission);
        }
    };

    Y_UNIT_TEST_F(BulkAuthorizeTicketFiltersPermissions, TSetup) {
        AccessService.AllowedResourceIds = {"folder-2"};
        AccessService.ReverseBulkAuthorizeResults = true;

        const auto write = TEvAuthorizeTicket::Optional("something.write");
        auto result = Authorize("user1", {
            {{Read}, {{"database_id", "db"}}},
            {{Read}, Folder1},
            {{Read}, Folder2},
            {{write}, Folder2},
            {{Read}, Folder1},
            {TPermissions{Read, write, View}, Folder2},
            {TPermissions{RequiredRead, write}, Folder2},
            {TPermissions{Read, TEvAuthorizeTicket::Required("something.write")}, Folder2},
            {{Read}, Folder2},
        });
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        const std::vector<TEvAuthorizeTicket::TEntry> expected = {
            {{Read}, Folder2},
            {TPermissions{Read, View}, Folder2},
            {{RequiredRead}, Folder2},
            {{Read}, Folder2},
        };
        UNIT_ASSERT(std::ranges::is_permutation(result->GrantedEntries, expected, SameEntry));
        UNIT_ASSERT_VALUES_EQUAL(AccessService.AuthorizeCount.load(), 1);
        with_lock (AccessService.MetadataMutex) {
            UNIT_ASSERT_VALUES_EQUAL(AccessService.CapturedXUserIP, PEER_NAME);
            UNIT_ASSERT_VALUES_EQUAL(AccessService.CapturedRequestId, REQUEST_ID);
        }
    }

    Y_UNIT_TEST_F(BulkAuthorizeTicketAllPermissionsGranted, TSetup) {
        AccessService.BulkAuthorizeData["anonymous"].Response.mutable_subject()->mutable_anonymous_account();

        const std::vector<TEvAuthorizeTicket::TEntry> entries = {{TPermissions{RequiredRead, View}, Folder2}};
        for (const auto* ticket : {"user1", "anonymous"}) {
            auto result = Authorize(ticket, entries);
            UNIT_ASSERT_C(!result->HasError(), result->Error);
            UNIT_ASSERT_C(std::ranges::is_permutation(result->GrantedEntries, entries, SameEntry), ticket);
        }
    }

    Y_UNIT_TEST_F(BulkAuthorizeTicketAllPermissionsDenied, TSetup) {
        auto result = Authorize("denied", {{{Read}, Folder1}, {{Read}, Folder2}});
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT(result->GrantedEntries.empty());
    }

    Y_UNIT_TEST_F(BulkAuthorizeTicketAccessServiceErrors, TSetup) {
        AccessService.UnavailableUserPermissions = {"unavailable-something.read"};
        auto& responses = AccessService.BulkAuthorizeData;
        responses["timeout"].Status = grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "Timeout");
        responses["expired"].Response.mutable_unauthenticated_error()->set_message("Expired token");
        responses["empty-response"] = {};
        responses["empty-user"].Response.mutable_subject()->mutable_user_account();
        responses["empty-service"].Response.mutable_subject()->mutable_service_account();

        auto& wrongFolder = responses["wrong-folder"].Response;
        wrongFolder.mutable_subject()->mutable_user_account()->set_id("user1");
        auto* denied = wrongFolder.mutable_results()->add_items();
        denied->set_permission(Read.Permission);
        auto* database = denied->add_resource_path();
        database->set_type("ydb.database");
        database->set_id("db");
        auto* folder = denied->add_resource_path();
        folder->set_type("resource-manager.folder");
        folder->set_id("other-folder");
        denied->mutable_permission_denied_error()->set_message("Denied");

        const std::pair<TString, bool> cases[] = {
            {"unavailable", true},
            {"timeout", true},
            {"expired", false},
            {"empty-response", false},
            {"empty-user", false},
            {"empty-service", false},
            {"wrong-folder", false},
        };
        for (const auto& [ticket, retryable] : cases) {
            auto result = Authorize(ticket, {{{Read}, Folder2}});
            UNIT_ASSERT_C(result->HasError(), ticket);
            UNIT_ASSERT_VALUES_EQUAL_C(result->Error.Retryable, retryable, ticket);
            UNIT_ASSERT_C(result->GrantedEntries.empty(), ticket);
        }
    }

    Y_UNIT_TEST_F(BulkAuthorizeTicketRejectsEmptyPermissions, TSetup) {
        auto result = Authorize("user1", {});
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(!result->Error.Retryable);
        UNIT_ASSERT(result->GrantedEntries.empty());

        result = Authorize("user1", {{{Read}, Folder2}, {TPermissions{}, Folder1}});
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(!result->Error.Retryable);
        UNIT_ASSERT(result->GrantedEntries.empty());

        result = Authorize("user1", {{TPermissions{Read, TEvAuthorizeTicket::Optional("")}, Folder2}});
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(!result->Error.Retryable);
        UNIT_ASSERT(result->GrantedEntries.empty());
        UNIT_ASSERT_VALUES_EQUAL(AccessService.AuthorizeCount.load(), 0);
    }

    Y_UNIT_TEST_F(BulkAuthorizeTicketAcceptsMaxPermissions, TSetup) {
        const TPermissions permissions(TBatch::MaxPermissions, Read);
        auto result = Authorize("user1", {{permissions, Folder2}});
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->GrantedEntries.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result->GrantedEntries.front().Permissions.size(), TBatch::MaxPermissions);
        UNIT_ASSERT_VALUES_EQUAL(AccessService.AuthorizeCount.load(), 1);
    }

    Y_UNIT_TEST_F(BulkAuthorizeTicketRejectsTooManyPermissions, TSetup) {
        auto result = Authorize("user1", {{TPermissions(TBatch::MaxPermissions + 1, Read), Folder2}});
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(!result->Error.Retryable);
        UNIT_ASSERT(result->GrantedEntries.empty());

        const TPermissions permissions(TBatch::MaxPermissions - 1, Read);
        result = Authorize("user1", {{permissions, Folder1}, {TPermissions{Read, View}, Folder2}});
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(!result->Error.Retryable);
        UNIT_ASSERT(result->GrantedEntries.empty());
        UNIT_ASSERT_VALUES_EQUAL(AccessService.AuthorizeCount.load(), 0);
    }

    template <typename TAccessServiceMock>
    void AuthorizationWithRequiredPermissions() {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TString userToken = "user1";

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        if constexpr (IsNebiusAccessService<TAccessServiceMock>()) {
            accessServiceMock.ContainerId = "aaaa1234";
        }
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        {
            // Authorization successful.
            const TVector<TEvTicketParser::TEvAuthorizeTicket::TPermission> permissions{
                TEvTicketParser::TEvAuthorizeTicket::Optional("something.read"),
                TEvTicketParser::TEvAuthorizeTicket::Optional("something.write"),
            };
            const TVector<std::pair<TString, TString>> attributes{
                {"folder_id", "aaaa1234"},
                {"database_id", "bbbb4554"},
            };
            runtime->Send(IEventHandle::Create(
                MakeTicketParserID(), sender,
                NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                    .Ticket = userToken,
                    .TraceContext = {PEER_NAME, REQUEST_ID},
                    .Entries = {{permissions, attributes}},
                })
            ));
            auto* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
            UNIT_ASSERT(!result->HasError());
            UNIT_ASSERT(result->Token->IsExist("something.read-bbbb4554@as"));
            UNIT_ASSERT(!result->Token->IsExist("something.write-bbbb4554@as"));
        }

        {
            // Authorization failure with not enough permissions.
            const TVector<TEvTicketParser::TEvAuthorizeTicket::TPermission> permissions{
                TEvTicketParser::TEvAuthorizeTicket::Optional("something.read"),
                TEvTicketParser::TEvAuthorizeTicket::Required("something.write"),
            };
            const TVector<std::pair<TString, TString>> attributes{
                {"folder_id", "aaaa1234"},
                {"database_id", "bbbb4554"},
            };
            runtime->Send(IEventHandle::Create(
                MakeTicketParserID(), sender,
                NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                    .Ticket = userToken,
                    .TraceContext = {PEER_NAME, REQUEST_ID},
                    .Entries = {{permissions, attributes}},
                })
            ));
            auto* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
            UNIT_ASSERT(result->HasError());
            UNIT_ASSERT(!result->Error.Retryable);
            UNIT_ASSERT_STRING_CONTAINS(result->Error.Message, "something.write for ");
            UNIT_ASSERT_STRING_CONTAINS(result->Error.Message, "aaaa1234");
        }
    }

    Y_UNIT_TEST(BulkAuthorizationWithRequiredPermissions) {
        AuthorizationWithRequiredPermissions<NKikimr::TAccessServiceMock>();
    }

    Y_UNIT_TEST(NebiusAuthorizationWithRequiredPermissions) {
        AuthorizationWithRequiredPermissions<NKikimr::TNebiusAccessServiceMock>();
    }

    template <typename TAccessServiceMock>
    void AuthorizationWithUserAccount() {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        TString accessServiceEndpoint = "localhost:" + ToString(tp.GetPort(4284));
        TString userAccountServiceEndpoint = "localhost:" + ToString(tp.GetPort(4285));
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseStaff(false);
        authConfig.SetUseAccessService(true);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseUserAccountService(true);
        authConfig.SetUseUserAccountServiceTLS(false);
        authConfig.SetUserAccountServiceEndpoint(userAccountServiceEndpoint);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TString userToken = "user1";

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder1;
        builder1.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder1.BuildAndStart());

        // User Account Service Mock
        TUserAccountServiceMock userAccountServiceMock;
        auto& user1 = userAccountServiceMock.UserAccountData["user1"];
        user1.mutable_yandex_passport_user_account()->set_login("login1");
        grpc::ServerBuilder builder2;
        builder2.AddListeningPort(userAccountServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&userAccountServiceMock);
        std::unique_ptr<grpc::Server> userAccountServer(builder2.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        // Authorization successful.
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions({"something.read"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
                }
            },
        })), 0);
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(result->Token->IsExist("something.read-bbbb4554@as"));
        UNIT_ASSERT(!result->Token->IsExist("something.write-bbbb4554@as"));
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "login1@passport");

        // Authorization failure with not enough permissions.
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions({"something.write"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
                }
            },
        })), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(!result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Access Denied");

        // Authorization successful.
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions({"something.read"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
                }
            },
        })), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(result->Token->IsExist("something.read-bbbb4554@as"));
        UNIT_ASSERT(!result->Token->IsExist("something.write-bbbb4554@as"));
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "login1@passport");

        accessServiceMock.AllowedUserPermissions.insert("user1-something.write");

        // Authorization successful - 2
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions(TVector<TString>{"something.read", "something.write"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
                }
            },
        })), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(result->Token->IsExist("something.read-bbbb4554@as"));
        UNIT_ASSERT(result->Token->IsExist("something.write-bbbb4554@as"));
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "login1@passport");
    }

    Y_UNIT_TEST(BulkAuthorizationWithUserAccount) {
        AuthorizationWithUserAccount<NKikimr::TAccessServiceMock>();
    }

    template <typename TAccessServiceMock>
    void AuthorizationWithUserAccount2() {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        TString accessServiceEndpoint = "localhost:" + ToString(tp.GetPort(4284));
        TString userAccountServiceEndpoint = "localhost:" + ToString(tp.GetPort(4285));
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseStaff(false);
        authConfig.SetUseAccessService(true);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseUserAccountService(true);
        authConfig.SetUseUserAccountServiceTLS(false);
        authConfig.SetUserAccountServiceEndpoint(userAccountServiceEndpoint);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TString userToken = "user1";

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder1;
        builder1.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder1.BuildAndStart());

        // User Account Service Mock
        TUserAccountServiceMock userAccountServiceMock;
        auto& user1 = userAccountServiceMock.UserAccountData["user1"];
        user1.mutable_yandex_passport_user_account()->set_login("login1");
        grpc::ServerBuilder builder2;
        builder2.AddListeningPort(userAccountServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&userAccountServiceMock);
        std::unique_ptr<grpc::Server> userAccountServer(builder2.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        accessServiceMock.AllowedUserPermissions.insert("user1-something.write");
        accessServiceMock.AllowedUserPermissions.erase("user1-something.list");
        accessServiceMock.AllowedUserPermissions.erase("user1-something.read");

        // Authorization successful - 2
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions({"something.list", "something.read", "something.write", "something.eat", "somewhere.sleep"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
                }
            },
        })), 0);
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(!result->Token->IsExist("something.read-bbbb4554@as"));
        UNIT_ASSERT(!result->Token->IsExist("something.list-bbbb4554@as"));
        UNIT_ASSERT(result->Token->IsExist("something.write-bbbb4554@as"));
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "login1@passport");
    }

    Y_UNIT_TEST(BulkAuthorizationWithUserAccount2) {
        AuthorizationWithUserAccount2<NKikimr::TAccessServiceMock>();
    }

    template <typename TAccessServiceMock>
    void AuthorizationUnavailable() {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TString userToken = "user1";

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        accessServiceMock.UnavailableUserPermissions.insert(userToken + "-something.write");

        // Authorization unsuccessfull.
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions(TVector<TString>{"something.read", "something.write"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
                }
            },
        })), 0);
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Service Unavailable");
    }

    Y_UNIT_TEST(BulkAuthorizationUnavailable) {
        AuthorizationUnavailable<NKikimr::TAccessServiceMock>();
    }

    Y_UNIT_TEST(NebiusAuthorizationUnavailable) {
        AuthorizationUnavailable<NKikimr::TNebiusAccessServiceMock>();
    }

    template <typename TAccessServiceMock>
    void AuthorizationModify() {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TString userToken = "user1";

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        // Authorization successful.
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions({"something.read"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
                }
            },
        })), 0);
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(result->Token->IsExist("something.read-bbbb4554@as"));
        UNIT_ASSERT(!result->Token->IsExist("something.write-bbbb4554@as"));

        accessServiceMock.AllowedUserPermissions.insert(userToken + "-something.write");
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvDiscardTicket>(userToken)), 0);

        // Authorization successful with new permissions.
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions(TVector<TString>{"something.read", "something.write"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
                }
            },
        })), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(result->Token->IsExist("something.read-bbbb4554@as"));
        UNIT_ASSERT(result->Token->IsExist("something.write-bbbb4554@as"));
    }

    Y_UNIT_TEST(BulkAuthorizationModify) {
        AuthorizationModify<NKikimr::TAccessServiceMock>();
    }

    Y_UNIT_TEST(NebiusAuthorizationModify) {
        AuthorizationModify<NKikimr::TNebiusAccessServiceMock>();
    }

    Y_UNIT_TEST(CanProperHandleErrorWithEmptyMessage) {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TString userToken = "user1";

        // Access Server Mock
        NKikimr::TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        accessServiceMock.isUserAuthenticated = false;
        accessServiceMock.UnauthenticatedErrorMessage = ""; // Empty error message

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        // Authorization unsuccessfull.
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                {
                    TEvAuthorizeTicket::ToPermissions(TVector<TString>{"something.read", "something.write"}),
                    {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}
                }
            },
        })), 0);
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(result->HasError(), result->Error.Message);
        UNIT_ASSERT_STRINGS_EQUAL_C(result->Error.Message, "", result->Error.Message);
        UNIT_ASSERT(!result->Error.Retryable);
    }

    Y_UNIT_TEST(CustomExpireTimeFromSubclassIsUsed) {
        // Regression test: token expire time must come from the parser subclass override,
        // not from the base class default. This matters for parsers that derive TTL from
        // the auth service response (e.g. TVM tokens carry their own expiry from TVM service).
        using namespace Tests;

        bool expireTimeCalledFlag = false;

        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(false);

        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = [&expireTimeCalledFlag](const TTicketParserSettings& s) -> IActor* {
            return new TTicketParserWithCustomExpireTime(s, &expireTimeCalledFlag);
        };

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();
        TTestActorRuntime* runtime = server.GetRuntime();

        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender,
            NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = "user@builtin",
                .TraceContext = {PEER_NAME, REQUEST_ID},
            })), 0);

        TEvTicketParser::TEvAuthorizeTicketResult* result =
            runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user@builtin");

        UNIT_ASSERT_C(expireTimeCalledFlag,
            "Token expire time was not taken from the parser subclass override");
    }

    template <typename TAccessServiceMock>
    void AuthorizationWithPeerName() {
        using namespace Tests;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 servicePort = tp.GetPort(4284);
        TString accessServiceEndpoint = "localhost:" + ToString(servicePort);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        SetUseAccessService<TAccessServiceMock>(authConfig);
        authConfig.SetUseAccessServiceApiKey(IsApiKeySupported<TAccessServiceMock>());
        authConfig.SetUseAccessServiceTLS(false);
        authConfig.SetAccessServiceEndpoint(accessServiceEndpoint);
        authConfig.SetUseStaff(false);
        auto settings = TServerSettings(port, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TString userToken = "user1";
        TString testPeerName = "192.168.1.100";
        TString testRequestId = "request-id-12345";

        // Access Server Mock
        TAccessServiceMock accessServiceMock;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
        std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());

        TTestActorRuntime* runtime = server.GetRuntime();
        TActorId sender = runtime->AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        if constexpr (IsNebiusAccessService<TAccessServiceMock>()) {
            accessServiceMock.ContainerId = "aaaa1234";
        }

        // Authorization successful.
        TVector<TEvTicketParser::TEvAuthorizeTicket::TEntry> entries = {
            {{"something.read"}, {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}}}
        };
        runtime->Send(IEventHandle::Create(
            MakeTicketParserID(),
            sender,
            NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = userToken,
                .TraceContext = {testPeerName, testRequestId},
                .Entries = entries,
            })
        ), 0);
        TEvTicketParser::TEvAuthorizeTicketResult* result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(!result->HasError());
        UNIT_ASSERT(result->Token->IsExist("something.read-bbbb4554@as"));
        UNIT_ASSERT(!result->Token->IsExist("something.write-bbbb4554@as"));
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "user1@as");

        // Verify that x-user-ip header was set with the correct value
        UNIT_ASSERT_VALUES_EQUAL_C(accessServiceMock.CapturedXUserIP, testPeerName,
                                   "Expected x-user-ip header to be '" << testPeerName
                                   << "' but got '" << accessServiceMock.CapturedXUserIP << "'");
        UNIT_ASSERT_VALUES_EQUAL_C(accessServiceMock.CapturedRequestId, testRequestId,
                                   "Expected x-request-id header to be '" << testRequestId
                                   << "' but got '" << accessServiceMock.CapturedRequestId << "'");

        accessServiceMock.CapturedXUserIP.clear();
        accessServiceMock.CapturedRequestId.clear();

        // Authorization failure with not enough permissions.
        const TString failedRequestId = "authorization-failure-request-id";
        entries = {
            {{"something.write"}, {{"folder_id", "test_folder"}, {"database_id", "test_db"}}}
        };
        runtime->Send(IEventHandle::Create(
            MakeTicketParserID(),
            sender,
            NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = userToken,
                .TraceContext = {testPeerName, failedRequestId},
                .Entries = entries,
            })
        ), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT(result->HasError());
        UNIT_ASSERT(!result->Error.Retryable);
        UNIT_ASSERT_VALUES_EQUAL(result->Error.Message, "Access Denied");

        // Verify that x-user-ip header was set with the correct value
        UNIT_ASSERT_VALUES_EQUAL_C(accessServiceMock.CapturedXUserIP, testPeerName,
                                   "Expected x-user-ip header to be '" << testPeerName
                                   << "' but got '" << accessServiceMock.CapturedXUserIP << "'");
        UNIT_ASSERT_VALUES_EQUAL_C(accessServiceMock.CapturedRequestId, failedRequestId,
                                   "Expected x-request-id header to be '" << failedRequestId
                                   << "' but got '" << accessServiceMock.CapturedRequestId << "'");
    }

    Y_UNIT_TEST(XUserIPHeaderIsSetInTicketParserBulkAuthorization) {
        AuthorizationWithPeerName<NKikimr::TAccessServiceMock>();
    }

    Y_UNIT_TEST(XUserIPHeaderIsSetInTicketParserNebiusAuthorization) {
        AuthorizationWithPeerName<NKikimr::TNebiusAccessServiceMock>();
    }

    THolder<TEvTicketParser::TEvAuthorizeTicketResult> RunPeernameQuery(
        TTestActorRuntime* runtime,
        const TString& peername) {
        TActorId sender = runtime->AllocateEdgeActor();

        runtime->Send(IEventHandle::Create(
            MakeTicketParserID(),
            sender,
            NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = "user@builtin",
                .Database = "",
                .TraceContext = {peername, REQUEST_ID},
                .Entries = {},
            })
        ), 0);
        return runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>();
    }

    Y_UNIT_TEST(TicketParserPeerNameValidationWithFeatureFlagEnabled) {
        using namespace Tests;

        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(false);

        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        settings.FeatureFlags.SetEnableTicketParserErrorBasedOnPeernameFormat(true);

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TTestActorRuntime* runtime = server.GetRuntime();

        // IPv4
        {
            auto res = RunPeernameQuery(runtime, "192.168.1.1");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "10.0.0.1:65535");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv4:127.0.0.1");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv4:172.10.0.1:1234");
            UNIT_ASSERT(!res->HasError());
        }

        // IPv6
        {
            auto res = RunPeernameQuery(runtime, "2001:0db8:85a3:0000:0000:8a2e:0370:7334");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "2001:db8::1");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "[::1]");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "[::1]:0");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "[fe80::1]:22");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:2001:db8::1");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:[::1]");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:[::1]:0");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:[2001:0db8:85a3:0000:0000:8a2e:0370:7334]:80");
            UNIT_ASSERT(!res->HasError());
        }

        // Invalid peername formats
        {
            auto res = RunPeernameQuery(runtime, "");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "invalid_format");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "[127.0.0.1]");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "127.0.0.1:65536");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "256.1.1.1");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "1.-1.1.1");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv4:");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv4:256.1.1.1");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv4:[127.0.0.1]:1234");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "2001:0db8:85a3:0000:0000:8a2e:0370:7334:1234");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "2001:0db8:85a3:0000:0000:8a2e5:0370:7334");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "[::1]:");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "[::1]:65536");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "[::1]:port");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, ":::1");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime,  "ipv6:");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:[::1]:");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:[::1]:65536");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:[::1]:port");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:invalid");
            UNIT_ASSERT(res->HasError());
            UNIT_ASSERT(!res->Error.Retryable);
        }
    }

    Y_UNIT_TEST(TicketParserPeerNameValidationWithFeatureFlagDisabled) {
        using namespace Tests;

        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(false);

        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;
        settings.FeatureFlags.SetEnableTicketParserErrorBasedOnPeernameFormat(false);

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        TClient client(settings);
        NClient::TKikimr kikimr(client.GetClientConfig());
        client.InitRootScheme();

        TTestActorRuntime* runtime = server.GetRuntime();

        // IPv4
        {
            auto res = RunPeernameQuery(runtime, "192.168.1.1");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "10.0.0.1:65535");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv4:127.0.0.1");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv4:172.10.0.1:1234");
            UNIT_ASSERT(!res->HasError());
        }

        // IPv6
        {
            auto res = RunPeernameQuery(runtime, "2001:0db8:85a3:0000:0000:8a2e:0370:7334");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "2001:db8::1");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "[fe80::1]:22");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:2001:db8::1");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:[2001:0db8:85a3:0000:0000:8a2e:0370:7334]:80");
            UNIT_ASSERT(!res->HasError());
        }

        // Invalid peername formats
        {
            auto res = RunPeernameQuery(runtime, "");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "invalid_format");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "[127.0.0.1]");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "127.0.0.1:65536");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "256.1.1.1");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "1.-1.1.1");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv4:");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv4:256.1.1.1");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv4:[127.0.0.1]:1234");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "[::1]");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "2001:0db8:85a3:0000:0000:8a2e:0370:7334:1234");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "2001:0db8:85a3:0000:0000:8a2e5:0370:7334");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "[::1]:");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "[::1]:0");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "[::1]:65536");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "[::1]:port");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, ":::1");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:[::1]");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:[::1]:");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:[::1]:0");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:[::1]:65536");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:[::1]:port");
            UNIT_ASSERT(!res->HasError());
        }
        {
            auto res = RunPeernameQuery(runtime, "ipv6:invalid");
            UNIT_ASSERT(!res->HasError());
        }
    }
} // Test suite TTicketParserTest

Y_UNIT_TEST_SUITE(AuthorizeRequestToAccessService) {

struct TAuthConfigSettings {
    struct TProviderSettings {
        TString SuccessRefreshPeriod = "1h";
        TString MinErrorRefreshPeriod = "1s";
        TString MaxErrorRefreshPeriod = "1m";
        TString RequestTimeout = "1m";
    };

    struct TVmMetadataInfoSettings {
        TString Id;
        TString Endpoint;
    };

    struct TVmMetadataProviderInitializer {
        std::vector<TVmMetadataInfoSettings> VmMetadataInfo;
        TProviderSettings Settings;
    };

    bool UseBlackBox = false;
    bool UseStaff = false;
    bool UseAccessServiceTLS = false;
    TString AccessServiceEndpoint;
    TString AccessServiceTokenName;
    bool EnableTokenManager = true;
    TVmMetadataProviderInitializer VmMetadataProviderInitializer;
};

NKikimrProto::TAuthConfig CreateAuthConfig(const TAuthConfigSettings& authConfigSettings) {
    NKikimrProto::TAuthConfig authConfig;
    authConfig.SetUseBlackBox(authConfigSettings.UseBlackBox);
    SetUseAccessService<NKikimr::TAccessServiceMock>(authConfig);
    authConfig.SetUseAccessServiceApiKey(IsApiKeySupported<NKikimr::TAccessServiceMock>());
    authConfig.SetUseAccessServiceTLS(authConfigSettings.UseAccessServiceTLS);
    authConfig.SetAccessServiceEndpoint(authConfigSettings.AccessServiceEndpoint);
    authConfig.SetUseStaff(authConfigSettings.UseStaff);
    authConfig.SetAccessServiceTokenName(authConfigSettings.AccessServiceTokenName);
    auto tokenManagerConfig = authConfig.MutableTokenManager();
    tokenManagerConfig->SetEnable(authConfigSettings.EnableTokenManager);
    auto vmMetadataTokenProviderConfig = tokenManagerConfig->MutableVmMetadataProvider();
    auto vmMetadataInfos = vmMetadataTokenProviderConfig->MutableProvidersInfo();
    const auto& vmMetadataInitializer = authConfigSettings.VmMetadataProviderInitializer;
    for (const auto& infoSettings : vmMetadataInitializer.VmMetadataInfo) {
        auto vmMetadataInfo = vmMetadataInfos->Add();
        vmMetadataInfo->SetId(infoSettings.Id);
        vmMetadataInfo->SetEndpoint(infoSettings.Endpoint);
    }
    auto vmMetadataProviderSettings = vmMetadataTokenProviderConfig->MutableSettings();
    vmMetadataProviderSettings->SetSuccessRefreshPeriod(vmMetadataInitializer.Settings.SuccessRefreshPeriod);
    vmMetadataProviderSettings->SetMinErrorRefreshPeriod(vmMetadataInitializer.Settings.MinErrorRefreshPeriod);
    vmMetadataProviderSettings->SetMaxErrorRefreshPeriod(vmMetadataInitializer.Settings.MaxErrorRefreshPeriod);
    vmMetadataProviderSettings->SetRequestTimeout(vmMetadataInitializer.Settings.RequestTimeout);
    return authConfig;
}

struct TVmMetadataHandlerSettings {
    struct TResponse {
        TString Code = "200";
        TString Message = "OK";
    };

    TString AccessTokenField = "\"access_token\":\"ydb.service.token\"";
    TString ExpiresInField = "\"expires_in\":86400";
    bool IsNetworkUnreachable = false;
    TResponse Response;
};

void HandleVmMetadataRequest(TTestActorRuntime* runtime, const TVmMetadataHandlerSettings& settings) {
    TAutoPtr<IEventHandle> handle;
    NHttp::TEvHttpProxy::TEvHttpOutgoingRequest* outgoingRequestEv = runtime->GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(handle);
    TActorId fakeHttpProxy = runtime->AllocateEdgeActor();
    if (settings.IsNetworkUnreachable) {
        runtime->Send(IEventHandle::Create(handle->Sender, fakeHttpProxy, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(outgoingRequestEv->Request, nullptr, "Network is unreachable")));
        return;
    }
    const TString contentResponse = "{"
                                        + settings.AccessTokenField + (settings.AccessTokenField.empty() ? "" : ",")
                                        + settings.ExpiresInField + (settings.ExpiresInField.empty() ? "" : ",") +
                                        "\"token_type\":\"Bearer\""
                                    "}";
    NHttp::THttpIncomingResponsePtr incomingResponse = new NHttp::THttpIncomingResponse(outgoingRequestEv->Request);
    EatWholeString(incomingResponse, "HTTP/1.1 " + settings.Response.Code + " " + settings.Response.Message + "\r\n"
                                                "Connection: close\r\n"
                                                "Content-Type: application/json; charset=utf-8\r\n"
                                                "Content-Length: " + ToString(contentResponse.length()) + "\r\n\r\n" + contentResponse);
    runtime->Send(IEventHandle::Create(handle->Sender, fakeHttpProxy, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(outgoingRequestEv->Request, incomingResponse)));
}

Y_UNIT_TEST(CanAuthorizeYdbInAccessService) {
    using namespace Tests;

    TPortManager tp;
    const ui16 port = tp.GetPort(2134);
    const ui16 accessServicePort = tp.GetPort(4284);
    const TString accessServiceEndpoint = "localhost:" + ToString(accessServicePort);

    const TString accessServiceTokenName = "token-for-access-service";
    NKikimrProto::TAuthConfig authConfig = CreateAuthConfig({
        .UseBlackBox = false,
        .UseStaff = false,
        .UseAccessServiceTLS = false,
        .AccessServiceEndpoint = accessServiceEndpoint,
        .AccessServiceTokenName = accessServiceTokenName,
        .VmMetadataProviderInitializer = {
            .VmMetadataInfo = {
                {
                    .Id = accessServiceTokenName,
                    .Endpoint = "http://169.254.169.254/computeMetadata/v1/instance/service-accounts/default/token"
                }
            },
            .Settings = {}
        }
    });

    auto settings = TServerSettings(port, authConfig);
    settings.SetDomainName("Root");
    settings.CreateTicketParser = NKikimr::CreateTicketParser;

    TServer server(settings);
    TTestActorRuntime* runtime = server.GetRuntime();
    runtime->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
    runtime->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
    runtime->SetLogPriority(NKikimrServices::TOKEN_MANAGER, NLog::PRI_TRACE);

    // Create Access Service mock
    NKikimr::TAccessServiceMock accessServiceMock;
    grpc::ServerBuilder builder;
    builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
    std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());
    accessServiceMock.AllowedServiceAuthTokens = {"Bearer ydb-service-account"};

    // Handle vm metadata request
    HandleVmMetadataRequest(runtime, {
        .AccessTokenField = "\"access_token\":\"ydb-service-account\"",
        .ExpiresInField = "\"expires_in\":41133",
        .Response = {}
    });

    TString userToken = "Bearer user1";
    TActorId ticketParserClient = runtime->AllocateEdgeActor();
    TVector<std::pair<TString, TString>> attrs = {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}};

    // Authorization successful.
    runtime->Send(IEventHandle::Create(MakeTicketParserID(), ticketParserClient, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
        .Ticket = userToken,
        .TraceContext = {PEER_NAME, REQUEST_ID},
        .Entries = {
            { TEvAuthorizeTicket::ToPermissions({"something.read"}), attrs }
        },
    })));
    TAutoPtr<IEventHandle> handle;
    TEvTicketParser::TEvAuthorizeTicketResult* authorizeTicketResultEv = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
    // waiting for ticket parser get success token for access service from service token manager
    while (authorizeTicketResultEv->Error.Retryable && authorizeTicketResultEv->Error.Message == "Unauthenticated service") {
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), ticketParserClient, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                { TEvAuthorizeTicket::ToPermissions({"something.read"}), attrs }
            },
        })));
        authorizeTicketResultEv = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
    }
    UNIT_ASSERT_C(!authorizeTicketResultEv->HasError(), authorizeTicketResultEv->Error);
    UNIT_ASSERT_EQUAL_C(authorizeTicketResultEv->Token->GetUserSID(), "user1@as", authorizeTicketResultEv->Token->GetUserSID());
    UNIT_ASSERT_EQUAL(authorizeTicketResultEv->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_USER);
    UNIT_ASSERT_C(authorizeTicketResultEv->Token->IsExist("something.read-bbbb4554@as"), authorizeTicketResultEv->Token->ShortDebugString());
    UNIT_ASSERT_C(!authorizeTicketResultEv->Token->IsExist("something.write-bbbb4554@as"), authorizeTicketResultEv->Token->ShortDebugString());
}

Y_UNIT_TEST(CanRefreshTokenForAccessService) {
    using namespace Tests;

    TPortManager tp;
    const ui16 port = tp.GetPort(2134);
    const ui16 accessServicePort = tp.GetPort(4284);
    const TString accessServiceEndpoint = "localhost:" + ToString(accessServicePort);

    const TString accessServiceTokenName = "token-for-access-service";
    NKikimrProto::TAuthConfig authConfig = CreateAuthConfig({
        .UseBlackBox = false,
        .UseStaff = false,
        .UseAccessServiceTLS = false,
        .AccessServiceEndpoint = accessServiceEndpoint,
        .AccessServiceTokenName = accessServiceTokenName,
        .VmMetadataProviderInitializer = {
            .VmMetadataInfo = {
                {
                    .Id = accessServiceTokenName,
                    .Endpoint = "http://169.254.169.254/computeMetadata/v1/instance/service-accounts/default/token"
                }
            },
            .Settings = {
                .SuccessRefreshPeriod = "2s",
                .MinErrorRefreshPeriod = "1s",
                .MaxErrorRefreshPeriod = "5s"
            }
        }
    });

    auto settings = TServerSettings(port, authConfig);
    settings.SetDomainName("Root");
    settings.CreateTicketParser = NKikimr::CreateTicketParser;

    TServer server(settings);
    TTestActorRuntime* runtime = server.GetRuntime();
    runtime->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
    runtime->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
    runtime->SetLogPriority(NKikimrServices::TOKEN_MANAGER, NLog::PRI_TRACE);

    // Create Access Service mock
    NKikimr::TAccessServiceMock accessServiceMock;
    grpc::ServerBuilder builder;
    builder.AddListeningPort(accessServiceEndpoint, grpc::InsecureServerCredentials()).RegisterService(&accessServiceMock);
    std::unique_ptr<grpc::Server> accessServer(builder.BuildAndStart());
    accessServiceMock.AllowedUserPermissions.insert("user2-something.read");
    accessServiceMock.AllowedServiceAuthTokens = {"Bearer ydb-service-account"};

    // Handle vm metadata request
    TAutoPtr<IEventHandle> handle;
     HandleVmMetadataRequest(runtime, {
        .AccessTokenField = "\"access_token\":\"ydb-service-account\"",
        .ExpiresInField = "\"expires_in\":41133",
        .Response = {}
    });

    TActorId ticketParserClient = runtime->AllocateEdgeActor();
    TVector<std::pair<TString, TString>> attrs = {{"folder_id", "aaaa1234"}, {"database_id", "bbbb4554"}};

    // Authorization successful.
    {
        TString userToken = "Bearer user1";
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), ticketParserClient, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                { TEvAuthorizeTicket::ToPermissions({"something.read"}), attrs }
            },
        })));
        TEvTicketParser::TEvAuthorizeTicketResult* authorizeTicketResultEv = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        // waiting for ticket parser get success token for access service from service token manager
        while (authorizeTicketResultEv->Error.Retryable && authorizeTicketResultEv->Error.Message == "Unauthenticated service") {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), ticketParserClient, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = userToken,
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = {
                    { TEvAuthorizeTicket::ToPermissions({"something.read"}), attrs }
                },
            })));
            authorizeTicketResultEv = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        }
        UNIT_ASSERT_C(!authorizeTicketResultEv->HasError(), authorizeTicketResultEv->Error);
        UNIT_ASSERT_EQUAL_C(authorizeTicketResultEv->Token->GetUserSID(), "user1@as", authorizeTicketResultEv->Token->GetUserSID());
        UNIT_ASSERT_EQUAL(authorizeTicketResultEv->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_USER);
        UNIT_ASSERT_C(authorizeTicketResultEv->Token->IsExist("something.read-bbbb4554@as"), authorizeTicketResultEv->Token->ShortDebugString());
        UNIT_ASSERT_C(!authorizeTicketResultEv->Token->IsExist("something.write-bbbb4554@as"), authorizeTicketResultEv->Token->ShortDebugString());
    }

    // Change allowed token for authorization in access service. Jld token is not accepted
    accessServiceMock.AllowedServiceAuthTokens = {"Bearer new-ydb-service-account"};

    // Update token in token manager
     HandleVmMetadataRequest(runtime, {
        .AccessTokenField = "\"access_token\":\"new-ydb-service-account\"",
        .ExpiresInField = "\"expires_in\":41133",
        .Response = {}
    });

    // Authorization successful.
    {
        TString userToken = "Bearer user2";
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), ticketParserClient, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
            .Ticket = userToken,
            .TraceContext = {PEER_NAME, REQUEST_ID},
            .Entries = {
                { TEvAuthorizeTicket::ToPermissions({"something.read"}), attrs }
            },
        })));
        TEvTicketParser::TEvAuthorizeTicketResult* authorizeTicketResultEv = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        // waiting for ticket parser get success token for access service from service token manager
        while (authorizeTicketResultEv->Error.Retryable && authorizeTicketResultEv->Error.Message == "Unauthenticated service") {
            runtime->Send(IEventHandle::Create(MakeTicketParserID(), ticketParserClient, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = userToken,
                .TraceContext = {PEER_NAME, REQUEST_ID},
                .Entries = {
                    { TEvAuthorizeTicket::ToPermissions({"something.read"}), attrs }
                },
            })));
            authorizeTicketResultEv = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        }
        UNIT_ASSERT_C(!authorizeTicketResultEv->HasError(), authorizeTicketResultEv->Error);
        UNIT_ASSERT_EQUAL_C(authorizeTicketResultEv->Token->GetUserSID(), "user2@as", authorizeTicketResultEv->Token->GetUserSID());
        UNIT_ASSERT_EQUAL(authorizeTicketResultEv->Token->GetSubjectType(), NACLibProto::ESubjectType::SUBJECT_TYPE_USER);
        UNIT_ASSERT_C(authorizeTicketResultEv->Token->IsExist("something.read-bbbb4554@as"), authorizeTicketResultEv->Token->ShortDebugString());
        UNIT_ASSERT_C(!authorizeTicketResultEv->Token->IsExist("something.write-bbbb4554@as"), authorizeTicketResultEv->Token->ShortDebugString());
    }
}

} // Test suite AuthorizeRequestToAccessService

namespace {

using NExternalIdpTestUtils::GenerateRsaKeyPair;
using TExternalIdpRsaKeyPair = NExternalIdpTestUtils::TRsaKeyPair;

TString BuildExternalIdpDiscoveryJson(const TString& issuer, const TString& jwksUri) {
    NJson::TJsonValue json;
    json["issuer"] = issuer;
    json["jwks_uri"] = jwksUri;
    return NJson::WriteJson(json, false);
}

TString BuildExternalIdpJwksJson(const TString& kid, const TString& x5c) {
    NJson::TJsonValue keys(NJson::JSON_ARRAY);
    NJson::TJsonValue key;
    key["kid"] = kid;
    key["kty"] = "RSA";
    key["alg"] = "RS256";
    NJson::TJsonValue x5cArr(NJson::JSON_ARRAY);
    x5cArr.AppendValue(x5c);
    key["x5c"] = x5cArr;
    keys.AppendValue(key);

    NJson::TJsonValue json;
    json["keys"] = keys;
    return NJson::WriteJson(json, false);
}

TString CreateExternalIdpJwt(
    const TExternalIdpRsaKeyPair& keys, const TString& kid,
    const TString& issuer, const TString& subject,
    const std::set<std::string>& aud,
    const std::vector<std::string>& groups = {},
    std::chrono::seconds exp = std::chrono::seconds(3600))
{
    auto now = std::chrono::system_clock::now();
    auto token = jwt::create()
        .set_key_id(std::string(kid))
        .set_issuer(std::string(issuer))
        .set_subject(std::string(subject))
        .set_issued_at(now)
        .set_expires_at(now + exp)
        .set_audience(aud);
    if (!groups.empty()) {
        std::vector<picojson::value> jsonGroups;
        for (const auto& g : groups) {
            jsonGroups.emplace_back(g);
        }
        token.set_payload_claim("groups", jwt::claim(picojson::value(jsonGroups)));
    }
    return TString(token.sign(jwt::algorithm::rs256("", std::string(keys.PrivateKeyPem), "", "")));
}

void HandleExternalIdpHttpRequest(
    TTestActorRuntime* runtime,
    const TActorId& serverId,
    const TString& discoveryJson,
    const TString& jwksJson)
{
    TAutoPtr<IEventHandle> handle;
    NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request =
        runtime->GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

    TString url(request->Request->URL);
    TString body;
    if (url.Contains("openid-configuration")) {
        body = discoveryJson;
    } else if (url.Contains("jwks")) {
        body = jwksJson;
    } else {
        body = "{}";
    }

    NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseOK(body, "application/json");
    runtime->Send(NActors::IEventHandle::Create(
        handle->Sender, serverId,
        NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true
    );
}

} // namespace

Y_UNIT_TEST_SUITE(TExternalIdpTicketParserTest) {

    Y_UNIT_TEST(ExternalIdpAuthenticationOk) {
        using namespace Tests;

        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 idpHttpPort = tp.GetPort(18080);

        const TString ISS = "https://[::1]:" + ToString(idpHttpPort);
        const TString DISC = ISS + "/.well-known/openid-configuration";
        const TString JWKS_URL = ISS + "/.well-known/jwks.json";
        const TString KID = "test-key-1";
        const TString DOM = "test-idp";

        auto keys = GenerateRsaKeyPair();
        TString discoveryJson = BuildExternalIdpDiscoveryJson(ISS, JWKS_URL);
        TString jwksJson = BuildExternalIdpJwksJson(KID, keys.X5cBase64);

        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(false);
        authConfig.SetUseAccessService(false);
        authConfig.SetUseStaff(false);

        authConfig.SetExternalIdpAuthenticationDomain(DOM);
        auto* idpSettings = authConfig.MutableExternalIdpConfig();
        idpSettings->SetIssuer(ISS);
        idpSettings->SetSubjectClaimName("sub");
        idpSettings->SetGroupsClaimName("groups");
        idpSettings->SetAllowedClockSkew("30s");

        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;

        const TCertAndKey ca = GenerateCA(TProps::AsCA());
        TTempFileHandle serverCertificateFile;
        serverCertificateFile.Write(ca.Certificate.data(), ca.Certificate.size());
        TTempFileHandle privateKeyFile;
        privateKeyFile.Write(ca.PrivateKey.data(), ca.PrivateKey.size());

        TServer server(settings);
        TTestActorRuntime* runtime = server.GetRuntime();
        runtime->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        runtime->SetLogPriority(NKikimrServices::EXTERNAL_IDP_PROVIDER, NLog::PRI_TRACE);

        TActorId httpProxyId = runtime->Register(NHttp::CreateHttpProxy());
        TActorId serverId = runtime->AllocateEdgeActor();

        auto* listeningPort = NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(idpHttpPort);
        listeningPort->Secure = true;
        listeningPort->CertificateFile = serverCertificateFile.Name();
        listeningPort->PrivateKeyFile = privateKeyFile.Name();
        runtime->Send(NActors::IEventHandle::Create(httpProxyId, serverId, listeningPort), 0, true);

        TAutoPtr<IEventHandle> handle;
        runtime->GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        runtime->Send(
            NActors::IEventHandle::Create(httpProxyId, serverId,
                NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/.well-known/openid-configuration", serverId)),
            0, true
        );
        runtime->Send(
            NActors::IEventHandle::Create(httpProxyId, serverId,
                NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/.well-known/jwks.json", serverId)),
            0, true
        );

        HandleExternalIdpHttpRequest(runtime, serverId, discoveryJson, jwksJson);
        HandleExternalIdpHttpRequest(runtime, serverId, discoveryJson, jwksJson);
        runtime->DispatchEvents();

        auto jwtToken = CreateExternalIdpJwt(keys, KID, ISS, "testuser", {"/Root"}, {"admins", "devs"});
        TString bearerToken = "Bearer " + jwtToken;

        // Send authorize request
        TActorId sender = runtime->AllocateEdgeActor();
        runtime->Send(
            IEventHandle::Create(MakeTicketParserID(), sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = bearerToken,
                .Database = "/Root",
                .TraceContext = {PEER_NAME, REQUEST_ID},
            }))
        );

        TEvTicketParser::TEvAuthorizeTicketResult* result =
            runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);

        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "testuser@" + DOM);
        UNIT_ASSERT_C(result->Token->IsExist("admins@" + DOM), result->Token->ShortDebugString());
        UNIT_ASSERT_C(result->Token->IsExist("devs@" + DOM), result->Token->ShortDebugString());
    }

    Y_UNIT_TEST(ExternalIdpTokenRefresh) {
        using namespace Tests;

        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 idpHttpPort = tp.GetPort(18080);

        const TString ISS = "https://[::1]:" + ToString(idpHttpPort);
        const TString DISC = ISS + "/.well-known/openid-configuration";
        const TString JWKS_URL = ISS + "/.well-known/jwks.json";
        const TString KID = "test-key-1";
        const TString DOM = "test-idp";

        auto keys = GenerateRsaKeyPair();
        TString discoveryJson = BuildExternalIdpDiscoveryJson(ISS, JWKS_URL);
        TString jwksJson = BuildExternalIdpJwksJson(KID, keys.X5cBase64);

        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(false);
        authConfig.SetUseAccessService(false);
        authConfig.SetUseStaff(false);
        authConfig.SetRefreshPeriod("100ms");
        authConfig.SetRefreshTime("200ms");

        authConfig.SetExternalIdpAuthenticationDomain(DOM);
        auto* idpSettings = authConfig.MutableExternalIdpConfig();
        idpSettings->SetIssuer(ISS);
        idpSettings->SetSubjectClaimName("sub");
        idpSettings->SetGroupsClaimName("groups");
        idpSettings->SetAllowedClockSkew("30s");

        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;

        const TCertAndKey ca = GenerateCA(TProps::AsCA());
        TTempFileHandle serverCertificateFile;
        serverCertificateFile.Write(ca.Certificate.data(), ca.Certificate.size());
        TTempFileHandle privateKeyFile;
        privateKeyFile.Write(ca.PrivateKey.data(), ca.PrivateKey.size());

        TServer server(settings);
        TTestActorRuntime* runtime = server.GetRuntime();
        runtime->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        runtime->SetLogPriority(NKikimrServices::EXTERNAL_IDP_PROVIDER, NLog::PRI_TRACE);

        TActorId httpProxyId = runtime->Register(NHttp::CreateHttpProxy());
        TActorId serverId = runtime->AllocateEdgeActor();

        auto* listeningPort = NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(idpHttpPort);
        listeningPort->Secure = true;
        listeningPort->CertificateFile = serverCertificateFile.Name();
        listeningPort->PrivateKeyFile = privateKeyFile.Name();
        runtime->Send(NActors::IEventHandle::Create(httpProxyId, serverId, listeningPort), 0, true);

        TAutoPtr<IEventHandle> handle;
        runtime->GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        runtime->Send(
            NActors::IEventHandle::Create(httpProxyId, serverId,
                NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/.well-known/openid-configuration", serverId)),
            0, true
        );
        runtime->Send(
            NActors::IEventHandle::Create(httpProxyId, serverId,
                NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/.well-known/jwks.json", serverId)),
            0, true
        );

        HandleExternalIdpHttpRequest(runtime, serverId, discoveryJson, jwksJson);
        HandleExternalIdpHttpRequest(runtime, serverId, discoveryJson, jwksJson);
        runtime->DispatchEvents();

        auto jwtToken = CreateExternalIdpJwt(keys, KID, ISS, "refreshuser", {"/Root"}, {}, std::chrono::seconds(90));
        TString bearerToken = "Bearer " + jwtToken;

        TActorId sender = runtime->AllocateEdgeActor();
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender,
            NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = bearerToken,
                .Database = "/Root",
                .TraceContext = {PEER_NAME, REQUEST_ID},
            }))
        );

        TEvTicketParser::TEvAuthorizeTicketResult* result =
            runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "refreshuser@" + DOM);

        Sleep(TDuration::MilliSeconds(300));

        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender,
            NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = bearerToken,
                .Database = "/Root",
                .TraceContext = {PEER_NAME, REQUEST_ID},
            })), 0);
        result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);
        UNIT_ASSERT_C(!result->HasError(), result->Error);
        UNIT_ASSERT(result->Token != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(result->Token->GetUserSID(), "refreshuser@" + DOM);
    }

    Y_UNIT_TEST(ExternalIdpAuthenticationExpiredToken) {
        using namespace Tests;

        TPortManager tp;
        ui16 kikimrPort = tp.GetPort(2134);
        ui16 idpHttpPort = tp.GetPort(18080);

        const TString ISS = "https://[::1]:" + ToString(idpHttpPort);
        const TString DISC = ISS + "/.well-known/openid-configuration";
        const TString JWKS_URL = ISS + "/.well-known/jwks.json";
        const TString KID = "test-key-1";
        const TString DOM = "test-idp";

        auto keys = GenerateRsaKeyPair();
        TString discoveryJson = BuildExternalIdpDiscoveryJson(ISS, JWKS_URL);
        TString jwksJson = BuildExternalIdpJwksJson(KID, keys.X5cBase64);

        NKikimrProto::TAuthConfig authConfig;
        authConfig.SetUseBlackBox(false);
        authConfig.SetUseLoginProvider(false);
        authConfig.SetUseAccessService(false);
        authConfig.SetUseStaff(false);

        authConfig.SetExternalIdpAuthenticationDomain(DOM);
        auto* idpSettings = authConfig.MutableExternalIdpConfig();
        idpSettings->SetIssuer(ISS);
        idpSettings->SetSubjectClaimName("sub");
        idpSettings->SetGroupsClaimName("groups");
        idpSettings->SetAllowedClockSkew("5s");

        auto settings = TServerSettings(kikimrPort, authConfig);
        settings.SetDomainName("Root");
        settings.CreateTicketParser = NKikimr::CreateTicketParser;

        const TCertAndKey ca = GenerateCA(TProps::AsCA());
        TTempFileHandle serverCertificateFile;
        serverCertificateFile.Write(ca.Certificate.data(), ca.Certificate.size());
        TTempFileHandle privateKeyFile;
        privateKeyFile.Write(ca.PrivateKey.data(), ca.PrivateKey.size());

        TServer server(settings);
        TTestActorRuntime* runtime = server.GetRuntime();
        runtime->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
        runtime->SetLogPriority(NKikimrServices::EXTERNAL_IDP_PROVIDER, NLog::PRI_TRACE);

        TActorId httpProxyId = runtime->Register(NHttp::CreateHttpProxy());
        TActorId serverId = runtime->AllocateEdgeActor();

        auto* listeningPort = NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(idpHttpPort);
        listeningPort->Secure = true;
        listeningPort->CertificateFile = serverCertificateFile.Name();
        listeningPort->PrivateKeyFile = privateKeyFile.Name();
        runtime->Send(NActors::IEventHandle::Create(httpProxyId, serverId, listeningPort), 0, true);

        TAutoPtr<IEventHandle> handle;
        runtime->GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        runtime->Send(
            NActors::IEventHandle::Create(httpProxyId, serverId,
                NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/.well-known/openid-configuration", serverId)),
            0, true
        );
        runtime->Send(
            NActors::IEventHandle::Create(httpProxyId, serverId,
                NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/.well-known/jwks.json", serverId)),
            0, true
        );

        HandleExternalIdpHttpRequest(runtime, serverId, discoveryJson, jwksJson);
        HandleExternalIdpHttpRequest(runtime, serverId, discoveryJson, jwksJson);
        runtime->DispatchEvents();

        auto now = std::chrono::system_clock::now();
        auto t = jwt::create()
            .set_key_id(std::string(KID))
            .set_issuer(std::string(ISS))
            .set_subject("expireduser")
            .set_issued_at(now - std::chrono::hours(2))
            .set_expires_at(now - std::chrono::hours(1))
            .set_audience(std::set<std::string>{"/Root"});
        TString expiredJwt(t.sign(jwt::algorithm::rs256("", std::string(keys.PrivateKeyPem), "", "")));
        TString bearerToken = "Bearer " + expiredJwt;

        TActorId sender = runtime->AllocateEdgeActor();
        runtime->Send(IEventHandle::Create(MakeTicketParserID(), sender,
            NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicket>(TEvTicketParser::TEvAuthorizeTicket::TInitializationFieldsWithTicket{
                .Ticket = bearerToken,
                .Database = "/Root",
                .TraceContext = {PEER_NAME, REQUEST_ID},
            }))
        );

        TEvTicketParser::TEvAuthorizeTicketResult* result =
            runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(handle);

        UNIT_ASSERT_C(result->HasError(), "Expected error for expired token but got success");
        UNIT_ASSERT(result->Token == nullptr);
    }
}

} // NKikimr
