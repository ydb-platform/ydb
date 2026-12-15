#include <ydb/core/audit/audit_log_service.h>
#include <ydb/core/audit/audit_log.h>

#include <ydb/core/audit/audit_config/audit_config.h>
#include <ydb/core/audit/heartbeat_actor/heartbeat_actor.h>
#include <ydb/core/log_backend/log_backend_build.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/interconnect/address/interconnect_address.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/logger/stream.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/unified_agent_client/proto/unified_agent.pb.h>

#include <util/charset/utf8.h>

#include <algorithm>
#include <chrono>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <utility>

namespace NKikimr::NAudit {

template <typename T>
class TWaitableQueue {
public:
    void Push(const T& value) {
        {
            std::lock_guard<std::mutex> lock(Mutex);
            Queue.push(value);
        }
        CondVar.notify_one();
    }

    T Pop() {
        std::unique_lock<std::mutex> lock(Mutex);
        UNIT_ASSERT(CondVar.wait_for(lock, std::chrono::seconds(10), [this] { return !Queue.empty(); }));
        T value = Queue.front();
        Queue.pop();
        return value;
    }

    bool Empty() const {
        std::lock_guard<std::mutex> lock(Mutex);
        return Queue.empty();
    }

private:
    mutable std::mutex Mutex;
    std::condition_variable CondVar;
    std::queue<T> Queue;
};

using TLogQueue = TWaitableQueue<TString>;
using TLogQueuePtr = std::shared_ptr<TWaitableQueue<TString>>;

class TTestLogBackend : public TLogBackend {
public:
    explicit TTestLogBackend(TLogQueuePtr queue)
        : Queue(std::move(queue))
    {
    }

    void WriteData(const TLogRecord& rec) override {
        Queue->Push(TString(rec.Data, rec.Len));
    }

    void ReopenLog() override {
    }

private:
    TLogQueuePtr Queue;
};

class TTestAgentSession : public NUnifiedAgent::IClientSession {
public:
    void Send(NUnifiedAgent::TClientMessage&& message) override {
        Messages.Push(message);
    }

    NThreading::TFuture<void> CloseAsync(TInstant) override {
        return NThreading::MakeFuture();
    }

    TWaitableQueue<NUnifiedAgent::TClientMessage> Messages;
};

class TExceptionLogBackend : public TLogBackend {
public:
    void WriteData(const TLogRecord&) override {
        throw std::runtime_error("test");
    }

    void ReopenLog() override {
    }
};

struct TTestAuditLogActorSystem : public NActors::TTestActorRuntimeBase {
    TTestAuditLogActorSystem()
        : TTestActorRuntimeBase(1, true)
    {
    }

    void Init(TAuditLogBackends&& backends) {
        AddLocalService(MakeAuditServiceID(), NActors::TActorSetupCmd(CreateAuditWriter(std::move(backends)), NActors::TMailboxType::Simple, 0));
        InitNodes();
        SetLogBackend(new TStreamLogBackend(&Cerr));
        AppendToLogSettings(
            NKikimrServices::EServiceKikimr_MIN,
            NKikimrServices::EServiceKikimr_MAX,
            NKikimrServices::EServiceKikimr_Name<NActors::NLog::EComponent>
        );
        SetLogPriority(NKikimrServices::AUDIT_LOG_WRITER, NActors::NLog::PRI_DEBUG);
    }
};

class TTestAuditLogService {
public:
    explicit TTestAuditLogService(TAuditLogBackends&& backends) {
        Init(std::move(backends));
    }

    explicit TTestAuditLogService(NKikimrConfig::TAuditConfig::EFormat format) {
        Init(MakeBackends(format));
    }

    TTestAuditLogService(NKikimrConfig::TAuditConfig::EFormat format, const NKikimrConfig::TAppConfig& config,
            TLogQueuePtr file = nullptr) {
        Agent = MakeIntrusive<TTestAgentSession>();
        TAuditLogBackends backends;
        backends[format].push_back(TLogBackendBuildHelper::WrapAuditLogUnifiedAgentBackend(
            NUnifiedAgent::AsLogBackend(Agent), config));
        if (file) {
            backends[format].emplace_back(new TTestLogBackend(file));
        }
        Init(std::move(backends));
    }

    void Init(TAuditLogBackends&& backends) {
        Runtime.Init(std::move(backends));
    }

    TAuditLogBackends MakeBackends(NKikimrConfig::TAuditConfig::EFormat format) {
        TAuditLogBackends backends;
        backends[format].emplace_back(MakeHolder<TTestLogBackend>(LogQueue));
        backends[format].emplace_back(MakeHolder<TExceptionLogBackend>());
        return backends;
    }

    TString FormatAgentPayload(size_t limit) const {
        UNIT_ASSERT(LastMessage.DeferredPayload.Formatter);
        auto line = LastMessage.DeferredPayload.Format(LastMessage.Payload, limit);
        UNIT_ASSERT(line);
        UNIT_ASSERT_LE(line.size(), limit);
        return line + "\n";
    }

    TString SendAuditLog(TAuditLogParts&& parts) { // Send log and wait for result
        NAudit::SendAuditLog(Runtime.SingleSys(), std::move(parts));
        if (Agent) {
            LastMessage = Agent->Messages.Pop();
            const auto size = LastMessage.DeferredPayload.Size;
            UNIT_ASSERT_LE(LastMessage.Payload.capacity(), size);
            const auto line = FormatAgentPayload(size);
            UNIT_ASSERT_VALUES_EQUAL(line.size() - 1, size);
            return line;
        }
        return WaitAuditLog();
    }

    TString WaitAuditLog() {
        return LogQueue->Pop();
    }

    NActors::TActorId MakeHeartbeatActor(const TAuditConfig& auditConfig,
            TNetworkInterfacesProvider networkInterfacesProvider) {
        auto actor = CreateHeartbeatActor(auditConfig, std::move(networkInterfacesProvider));
        return Runtime.Register(actor.release());
    }

private:
    TLogQueuePtr LogQueue = std::make_shared<TLogQueue>();
    TIntrusivePtr<TTestAgentSession> Agent;
    NUnifiedAgent::TClientMessage LastMessage;
    TTestAuditLogActorSystem Runtime;
};

Y_UNIT_TEST_SUITE(AuditLogWriterServiceTest) {
    Y_UNIT_TEST(LoggingTxt) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT);

        TAuditLogParts parts = {
            {"component", "grpc-login"},
            {"operation", "LOGIN"},
            {"subject", "Doe, Jane@ldap"},
            {"login_user", R"(Doe\u002C Jane@ldap)"},
            {"name", "value"},
            {"fe", "\xfe\xfe"},
        };

        const TString result = test.SendAuditLog(std::move(parts));
        UNIT_ASSERT_STRING_CONTAINS(result, "fe=FEFE"); // non utf-8 is in hex
        UNIT_ASSERT_STRING_CONTAINS(result, "name=value");
        UNIT_ASSERT_STRING_CONTAINS(result, R"(subject="Doe\u002C Jane@ldap",)");
        UNIT_ASSERT_STRING_CONTAINS(result, R"(login_user=Doe\u002C Jane@ldap,)");

        const auto logout = test.SendAuditLog({
            {"component", "web-login"},
            {"operation", "LOGOUT"},
            {"subject", "Doe, Jane@ldap"},
        });
        UNIT_ASSERT_STRING_CONTAINS(logout, R"(subject="Doe\u002C Jane@ldap",)");
    }

    Y_UNIT_TEST(LoggingTxtKeepsLiteralBackslashes) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT);
        for (const TString subject : {R"(alice\ops@ldap)", R"(alice\\ops@ldap)", R"(Doe\u002C Jane@ldap)"}) {
            const auto login = test.SendAuditLog({
                {"component", "grpc-login"}, {"operation", "LOGIN"}, {"subject", subject},
            });
            const auto logout = test.SendAuditLog({
                {"component", "web-login"}, {"operation", "LOGOUT"}, {"subject", subject},
            });
            UNIT_ASSERT_STRING_CONTAINS(login, "subject=" + subject + ",");
            UNIT_ASSERT_STRING_CONTAINS(logout, "subject=" + subject + ",");
        }
    }

    Y_UNIT_TEST(LoggingTxtDistinguishesQuotedValues) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT);
        const auto result = test.SendAuditLog({
            {"component", "kafka-login"}, {"operation", "LOGIN"},
            {"subject", R"("alice)"},
            {"login_user", R"("Doe\u002C Jane@ldap")"}, {"reason", "Line one\nLine two"},
        });
        UNIT_ASSERT_STRING_CONTAINS(result, R"(subject="\"alice",)");
        UNIT_ASSERT_STRING_CONTAINS(result, R"(login_user="\"Doe\\u002C Jane@ldap\"")");
        UNIT_ASSERT_STRING_CONTAINS(result, R"(reason="Line one\nLine two",)");
    }

    Y_UNIT_TEST(LoggingTxtOnlyEscapesCommasAtFieldBoundaries) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT);
        const TString commas(256 * 1024, ',');
        const auto result = test.SendAuditLog({
            {"component", "grpc-login"}, {"operation", "LOGIN"}, {"status", "ERROR"},
            {"login_user", "Doe, Jane" + commas}, {"reason", "Unknown user, name=" + commas},
        });
        UNIT_ASSERT_LT(result.size(), 2 * commas.size() + 256);
        UNIT_ASSERT_STRING_CONTAINS(result, R"(login_user="Doe\u002C Jane,,,)");
        UNIT_ASSERT_STRING_CONTAINS(result, R"(reason="Unknown user\u002C name=,,,)");
    }

    Y_UNIT_TEST(LoggingTxtKeepsFailedLoginWhenEscapingExpandsFields) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT, NKikimrConfig::TAppConfig{});
        TString name = "Doe, ";
        while (name.size() < 512 * 1024) {
            name += ", ";
        }
        const auto result = test.SendAuditLog({
            {"component", "grpc-login"}, {"operation", "LOGIN"}, {"status", "ERROR"},
            {"subject", "{none}"}, {"login_user", name}, {"reason", "Cannot find user '" + name + "'"},
        });
        UNIT_ASSERT_LT(result.size(), 1024 * 1024);
        UNIT_ASSERT_STRING_CONTAINS(result, "operation=LOGIN, status=ERROR,");
        UNIT_ASSERT(!result.Contains("login_user="));
        UNIT_ASSERT_STRING_CONTAINS(result, R"(login_user_preview="Doe\u002C )");
        UNIT_ASSERT_STRING_CONTAINS(result, R"(reason="Cannot find user 'Doe\u002C )");
        UNIT_ASSERT_STRING_CONTAINS(result, "truncated_fields=reason login_user");
    }

    static NUnifiedAgent::TClientMessage AgentMessage(const TString& line) {
        return NUnifiedAgent::MakeDefaultRecordConverter()->Convert(
            TLogRecord(ELogPriority::TLOG_INFO, line.data(), line.size()));
    }

    static size_t AgentRequestSize(const TString& line, ui64 seqNo = Max<ui64>(), ui64 timestamp = Max<ui64>()) {
        const auto message = AgentMessage(line);
        NUnifiedAgentProto::Request request;
        auto* batch = request.MutableDataBatch();
        batch->AddSeqNo(seqNo);
        batch->AddTimestamp(timestamp);
        batch->AddPayload(message.Payload);
        for (const auto& [key, value] : *message.Meta) {
            auto* item = batch->AddMeta();
            item->SetKey(key);
            item->AddValue(value);
        }
        return request.ByteSizeLong();
    }

    static TString FormatForReceiver(const TTestAuditLogService& test, size_t limit) {
        const auto timestamp = Now().MicroSeconds();
        const size_t overhead = AgentRequestSize(TString(limit, 'x'), 1, timestamp) - limit;
        const auto result = test.FormatAgentPayload(limit - overhead);
        UNIT_ASSERT_LE(AgentRequestSize(result, 1, timestamp), limit);
        return result;
    }

    Y_UNIT_TEST(LoggingFailedLoginFitsSingleAgentRequest) {
        NKikimrConfig::TAppConfig config;
        config.MutableAuditConfig()->MutableUnifiedAgentBackend()->MutableUAClientConfig()->SetGrpcMaxMessageSize(1024);
        auto file = std::make_shared<TLogQueue>();
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON, config, file);
        const TString name(367, 'a');
        const auto primary = test.SendAuditLog({
            {"component", "grpc-login"}, {"subject", "{none}"}, {"remote_address", "127.0.0.1"},
            {"sanitized_token", "{none}"}, {"operation", "LOGIN"}, {"status", "ERROR"},
            {"detailed_status", "UNAUTHORIZED"}, {"reason", "Cannot find user '" + name + "'"},
            {"database", "/Root"}, {"login_user", name},
        });
        const auto full = file->Pop();
        UNIT_ASSERT_VALUES_EQUAL(primary, full);
        const auto timestamp = Now().MicroSeconds();
        const auto line = FormatForReceiver(test, 1030);
        UNIT_ASSERT_LE(NUnifiedAgent::SizeOf(AgentMessage(full)), 1024);
        UNIT_ASSERT_GT(AgentRequestSize(full, 1, timestamp), 1030);
        UNIT_ASSERT_LE(AgentRequestSize(line, 1, timestamp), 1030);
        UNIT_ASSERT_LE(NUnifiedAgent::SizeOf(AgentMessage(line)), 1024);
        UNIT_ASSERT_STRING_CONTAINS(line, R"("status":"ERROR")");
        UNIT_ASSERT_STRING_CONTAINS(line, R"("truncated_fields":"reason")");
        UNIT_ASSERT_STRING_CONTAINS(line, name);
    }

    Y_UNIT_TEST(LoggingLoginPreservesAttemptedName) {
        NKikimrConfig::TAppConfig config;
        config.MutableLogConfig()->MutableUAClientConfig()->SetGrpcMaxMessageSize(432);
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON, config);
        const TString name(80, 'a');
        const auto result = test.SendAuditLog({
            {"component", "grpc-login"}, {"subject", "{none}"}, {"remote_address", "127.0.0.1"},
            {"sanitized_token", "{none}"}, {"operation", "LOGIN"}, {"status", "ERROR"},
            {"detailed_status", "UNAUTHORIZED"}, {"reason", "Cannot find user '" + name + "'"},
            {"database", "/Root"}, {"login_user", name},
        });
        UNIT_ASSERT_LE(NUnifiedAgent::SizeOf(AgentMessage(result)), 432);
        UNIT_ASSERT_STRING_CONTAINS(result, R"("login_user":")" + name + "\"");
        UNIT_ASSERT_STRING_CONTAINS(result, R"("truncated_fields":"reason")");
    }

    Y_UNIT_TEST_TWIN(LoggingOversizedLoginFailureLimitsQueuedPreview, Escaped) {
        auto file = std::make_shared<TLogQueue>();
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON, NKikimrConfig::TAppConfig{}, file);
        const TString name = Escaped ? TString(480 * 1024, '"') : TString(600000, 'a');
        const auto result = test.SendAuditLog({
            {"component", "grpc-login"}, {"subject", "{none}"}, {"remote_address", "127.0.0.1"},
            {"sanitized_token", "{none}"}, {"operation", "LOGIN"}, {"status", "ERROR"},
            {"detailed_status", "UNAUTHORIZED"}, {"reason", "Cannot find user '" + name + "'"},
            {"database", "/Root"}, {"login_user", name},
        });
        const auto full = file->Pop();
        UNIT_ASSERT_GT(NUnifiedAgent::SizeOf(AgentMessage(full)), 1024 * 1024);
        UNIT_ASSERT(!full.Contains("truncated_fields"));
        UNIT_ASSERT_LE(result.size() - 1, 8 * 1024);
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(result.substr(result.find('{')), &json));
        UNIT_ASSERT_VALUES_EQUAL(json["subject"].GetStringSafe(), "{none}");
        UNIT_ASSERT_VALUES_EQUAL(json["remote_address"].GetStringSafe(), "127.0.0.1");
        UNIT_ASSERT_VALUES_EQUAL(json["detailed_status"].GetStringSafe(), "UNAUTHORIZED");
        UNIT_ASSERT(!json.Has("login_user"));
        UNIT_ASSERT(json["login_user_preview"].GetStringSafe().StartsWith(name.substr(0, 1024)));
        UNIT_ASSERT(json["reason"].GetStringSafe().StartsWith("Cannot find user '"));
        UNIT_ASSERT_VALUES_EQUAL(json["truncated_fields"].GetStringSafe(), "reason login_user");
    }

    Y_UNIT_TEST(LoggingLoginRespectsSmallerReceiverLimit) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON, NKikimrConfig::TAppConfig{});
        const TString name(130919, 'a');
        const auto primary = test.SendAuditLog({
            {"component", "grpc-login"}, {"subject", "{none}"}, {"remote_address", "127.0.0.1"},
            {"sanitized_token", "{none}"}, {"operation", "LOGIN"}, {"status", "ERROR"},
            {"detailed_status", "UNAUTHORIZED"}, {"reason", "Cannot find user '" + name + "'"},
            {"database", "/Root"}, {"login_user", name},
        });
        UNIT_ASSERT_GT(AgentRequestSize(primary, 1, Now().MicroSeconds()), 256 * 1024);
        UNIT_ASSERT(!primary.Contains("truncated_fields"));
        const auto line = FormatForReceiver(test, 256 * 1024);
        UNIT_ASSERT_STRING_CONTAINS(line, R"("login_user":")" + name + "\"");
        UNIT_ASSERT_STRING_CONTAINS(line, R"("truncated_fields":"reason")");
    }

    Y_UNIT_TEST(LoggingLoginKeepsSidAtNegotiatedLimit) {
        NKikimrConfig::TAppConfig config;
        config.MutableLogConfig()->MutableUAClientConfig()->SetGrpcMaxMessageSize(234);
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT, config);
        const auto primary = test.SendAuditLog({
            {"component", "grpc-login"}, {"subject", "ouruser"}, {"remote_address", "127.0.0.1"},
            {"sanitized_token", TString(550, 'b')}, {"operation", "LOGIN"}, {"status", "SUCCESS"},
            {"login_user_level", "admin"}, {"database", "/Root"}, {"login_user", "ouruser"},
        });
        UNIT_ASSERT_LE(NUnifiedAgent::SizeOf(AgentMessage(primary)), 234);
        const auto line = FormatForReceiver(test, 235);
        UNIT_ASSERT_STRING_CONTAINS(line, "subject=ouruser,");
        UNIT_ASSERT_STRING_CONTAINS(line, "status=SUCCESS");
        UNIT_ASSERT_STRING_CONTAINS(line, "remote_address=127.0.0.1,");
        UNIT_ASSERT_STRING_CONTAINS(line, "login_user=ouruser, login_user_level=admin, truncated_fields=...");
    }

    Y_UNIT_TEST(LoggingLoginAbbreviatesMetadataBeforeRemovingTheDatabase) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON, NKikimrConfig::TAppConfig{});
        const TString token(550, 'b');
        const auto full = test.SendAuditLog({
            {"component", "grpc-login"}, {"subject", "alice"}, {"remote_address", "127.0.0.1"},
            {"sanitized_token", token}, {"operation", "LOGIN"}, {"status", "SUCCESS"},
            {"database", "/Root"}, {"login_user", "alice"},
        });
        UNIT_ASSERT_STRING_CONTAINS(full, R"("sanitized_token":")" + token + "\"");
        for (const auto limit : {210, 250, 350}) {
            const auto compact = test.FormatAgentPayload(limit);
            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(compact.substr(compact.find('{')), &json));
            UNIT_ASSERT_VALUES_EQUAL(json["database"].GetStringSafe(), "/Root");
            UNIT_ASSERT(!json.Has("sanitized_token"));
            UNIT_ASSERT_VALUES_EQUAL(json["truncated_fields"].GetStringSafe(), limit == 210 ? "..." : "sanitized_token");
        }
    }

    Y_UNIT_TEST(LoggingLoginKeepsSidWhenShorterPreviewsFit) {
        NKikimrConfig::TAppConfig config;
        config.MutableLogConfig()->MutableUAClientConfig()->SetGrpcMaxMessageSize(1024);
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON, config);
        const TString name(700, 'a');
        const auto result = test.SendAuditLog({
            {"component", "grpc-login"}, {"operation", "LOGIN"}, {"status", "SUCCESS"},
            {"subject", name}, {"login_user", name}, {"sanitized_token", TString(940, 'b')},
            {"remote_address", "127.0.0.1"}, {"database", "/Root"},
        });
        UNIT_ASSERT_LE(NUnifiedAgent::SizeOf(AgentMessage(result)), 1024);
        UNIT_ASSERT_STRING_CONTAINS(result, R"("subject":")" + name + "\"");
        UNIT_ASSERT_STRING_CONTAINS(result, R"("truncated_fields":"sanitized_token login_user")");
        const auto compact = FormatForReceiver(test, 1024);
        UNIT_ASSERT_STRING_CONTAINS(compact, R"("subject":")" + name + "\"");
        UNIT_ASSERT_STRING_CONTAINS(compact, R"("database":"/Root")");
        UNIT_ASSERT_STRING_CONTAINS(compact, R"("truncated_fields":"...")");
    }

    Y_UNIT_TEST(LoggingLoginKeepsSidWhenOnlyRemovingDuplicatesFits) {
        NKikimrConfig::TAppConfig config;
        config.MutableAuditConfig()->MutableUnifiedAgentBackend()->MutableUAClientConfig()->SetMaxInflightBytes(260);
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT, config);
        const TString name = "serviceauthenticationaccount1234";
        const auto result = test.SendAuditLog({
            {"component", "grpc-login"}, {"operation", "LOGIN"}, {"status", "SUCCESS"},
            {"subject", name}, {"login_user", name}, {"sanitized_token", TString(256, 'b')},
            {"remote_address", "2001:db8:85a3:1234:127a:8a2e:370:7334"}, {"database", "/Root"},
        });
        UNIT_ASSERT_VALUES_EQUAL(NUnifiedAgent::SizeOf(AgentMessage(result)), 260);
        UNIT_ASSERT_STRING_CONTAINS(result, "subject=" + name + ",");
        UNIT_ASSERT_STRING_CONTAINS(result, "database=/Root, truncated_fields=sanitized_token login_user");
    }

    Y_UNIT_TEST(LoggingLoginKeepsAllFieldsWhenReceiverAllowsFraming) {
        NKikimrConfig::TAppConfig config;
        config.MutableAuditConfig()->MutableUnifiedAgentBackend()->MutableUAClientConfig()->SetGrpcMaxMessageSize(275);
        auto file = std::make_shared<TLogQueue>();
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT, config, file);
        const auto result = test.SendAuditLog({
            {"component", "grpc-login"}, {"subject", "{none}"}, {"remote_address", "::1"},
            {"sanitized_token", "{none}"}, {"operation", "LOGIN"}, {"status", "ERROR"},
            {"detailed_status", "UNAUTHORIZED"}, {"reason", "Cannot find user 'bob'"},
            {"database", "/Root"}, {"login_user", "bob"},
        });
        const auto full = file->Pop();
        UNIT_ASSERT_LE(NUnifiedAgent::SizeOf(AgentMessage(full)), 275);
        UNIT_ASSERT_GT(AgentRequestSize(full), 275);
        UNIT_ASSERT_LE(AgentRequestSize(full), 512);
        UNIT_ASSERT_VALUES_EQUAL(result, full);
    }

    Y_UNIT_TEST(LoggingLoginDoesNotIdentifyAnotherAccountBySidPrefix) {
        NKikimrConfig::TAppConfig config;
        config.MutableAuditConfig()->MutableUnifiedAgentBackend()->MutableUAClientConfig()->SetMaxInflightBytes(400);
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT, config);
        const TString name(300, 'a');
        const auto result = test.SendAuditLog({
            {"component", "grpc-login"}, {"operation", "LOGIN"}, {"status", "SUCCESS"},
            {"subject", name}, {"login_user", name}, {"sanitized_token", TString(550, 'b')},
            {"remote_address", "::1"}, {"database", "/Root"}, {"login_user_level", "admin"},
        });
        UNIT_ASSERT(!result.Contains("subject="));
        UNIT_ASSERT_STRING_CONTAINS(result, "subject_preview=" + TString(64, 'a'));
        UNIT_ASSERT_STRING_CONTAINS(result, "remote_address=::1, operation=LOGIN, status=SUCCESS, database=/Root");
        UNIT_ASSERT_STRING_CONTAINS(result, "truncated_fields=sanitized_token login_user subject");
        UNIT_ASSERT_VALUES_EQUAL(NUnifiedAgent::SizeOf(AgentMessage(result)), 400);
    }

    Y_UNIT_TEST(LoggingLoginKeepsSubjectPreviewAndPeerWithShortMarker) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON, NKikimrConfig::TAppConfig{});
        const TString name = "serviceprod" + TString(89, 'a');
        test.SendAuditLog({
            {"component", "grpc-login"}, {"operation", "LOGIN"}, {"status", "SUCCESS"},
            {"subject", name}, {"login_user", name}, {"sanitized_token", TString(320, 'b')},
            {"remote_address", "192.0.2.1"}, {"database", "/Root"},
        });
        const auto compact = test.FormatAgentPayload(180);
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(compact.substr(compact.find('{')), &json));
        UNIT_ASSERT(!json.Has("subject"));
        UNIT_ASSERT_VALUES_EQUAL(json["subject_preview"].GetStringSafe(), "serviceprod");
        UNIT_ASSERT_VALUES_EQUAL(json["remote_address"].GetStringSafe(), "192.0.2.1");
        UNIT_ASSERT_VALUES_EQUAL(json["truncated_fields"].GetStringSafe(), "...");
    }

    Y_UNIT_TEST(LoggingAnonymousSuccessKeepsSubjectBeforeAttemptedName) {
        struct TCase {
            size_t Limit;
            TString Name;
            TString Peer;
            bool NameFits;
        };
        for (const auto& [limit, name, peer, nameFits] : {
                TCase{230, "myserviceaccount", "::1", true},
                TCase{192, "bob", "::1", true},
                TCase{184, "ouruser", "127.0.0.1", false}}) {
            NKikimrConfig::TAppConfig config;
            auto* ua = config.MutableAuditConfig()->MutableUnifiedAgentBackend();
            ua->MutableUAClientConfig()->SetGrpcMaxMessageSize(limit);
            TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT, config);
            const auto result = test.SendAuditLog({
                {"component", "kafka-login"}, {"operation", "LOGIN"}, {"status", "SUCCESS"},
                {"subject", "{none}"}, {"login_user", name}, {"database", "/Root"},
                {"remote_address", peer}, {"sanitized_token", TString(300, 'b')},
            });
            UNIT_ASSERT_LE(NUnifiedAgent::SizeOf(AgentMessage(result)), limit);
            UNIT_ASSERT_STRING_CONTAINS(result, "subject={none}");
            UNIT_ASSERT_STRING_CONTAINS(result, "status=SUCCESS");
            UNIT_ASSERT_STRING_CONTAINS(result, "truncated_fields=");
            if (nameFits) {
                UNIT_ASSERT_STRING_CONTAINS(result, "login_user=" + name);
            } else {
                UNIT_ASSERT(!result.Contains("login_user="));
            }
            const auto compact = test.FormatAgentPayload(128);
            UNIT_ASSERT_STRING_CONTAINS(compact, "subject={none}");
            UNIT_ASSERT_STRING_CONTAINS(compact, "status=SUCCESS");
            UNIT_ASSERT_STRING_CONTAINS(compact, "truncated_fields=...");
        }
    }

    Y_UNIT_TEST_TWIN(LoggingLoginKeepsFailureAtSmallSenderLimit, WithEnvelope) {
        const size_t limit = WithEnvelope ? 256 : 238;
        NKikimrConfig::TAppConfig config;
        auto* ua = config.MutableAuditConfig()->MutableUnifiedAgentBackend();
        ua->MutableUAClientConfig()->SetGrpcMaxMessageSize(limit);
        if (WithEnvelope) {
            ua->SetLogJsonEnvelope(R"({"message":"%message%"})");
        }
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT, config);
        const auto result = test.SendAuditLog({
            {"component", "grpc-login"}, {"subject", "{none}"}, {"remote_address", "::1"},
            {"sanitized_token", "{none}"}, {"operation", "LOGIN"}, {"status", "ERROR"},
            {"detailed_status", "UNAUTHORIZED"}, {"reason", "Cannot find user 'bob'"},
            {"database", "/Root"}, {"login_user", "bob"},
        });
        UNIT_ASSERT_LE(NUnifiedAgent::SizeOf(AgentMessage(result)), limit);
        const auto compact = FormatForReceiver(test, limit + 1);
        UNIT_ASSERT_STRING_CONTAINS(result, "subject={none}");
        UNIT_ASSERT_STRING_CONTAINS(compact, "subject={none}");
        UNIT_ASSERT_STRING_CONTAINS(compact, "login_user=bob");
        UNIT_ASSERT_LE(AgentRequestSize(result), 512);
        NJson::TJsonValue envelope;
        if (WithEnvelope) {
            UNIT_ASSERT(NJson::ReadJsonTree(result, &envelope));
        }
        const auto& line = WithEnvelope ? envelope["message"].GetStringSafe() : result;
        UNIT_ASSERT_STRING_CONTAINS(line, "component=grpc-login");
        UNIT_ASSERT_STRING_CONTAINS(line, "operation=LOGIN, status=ERROR, detailed_status=UNAUTHORIZED");
        UNIT_ASSERT_STRING_CONTAINS(line, "reason=Cann, database=/Root, login_user=bob");
        UNIT_ASSERT_STRING_CONTAINS(line, "truncated_fields=...");
    }

    Y_UNIT_TEST_TWIN(LoggingFailedLoginPrefersIdentityAndPeerToTruncationMetadata, NameFits) {
        const auto limit = NameFits ? 254u : 181u;
        NKikimrConfig::TAppConfig config;
        config.MutableLogConfig()->MutableUAClientConfig()->SetGrpcMaxMessageSize(limit);
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT, config);
        const auto result = test.SendAuditLog({
            {"component", "grpc-login"}, {"subject", "{none}"}, {"remote_address", "localhost"},
            {"sanitized_token", "{none}"}, {"operation", "LOGIN"}, {"status", "ERROR"},
            {"detailed_status", "UNAUTHORIZED"}, {"reason", "Invalid password"},
            {"database", "/Root"}, {"login_user", "aliceexampleaccount"},
        });
        UNIT_ASSERT_LE(NUnifiedAgent::SizeOf(AgentMessage(result)), limit);
        UNIT_ASSERT_STRING_CONTAINS(result, "subject={none}, remote_address=localhost");
        UNIT_ASSERT_STRING_CONTAINS(result, "operation=LOGIN, status=ERROR");
        UNIT_ASSERT_STRING_CONTAINS(result, "truncated_fields=...");
        if (NameFits) {
            UNIT_ASSERT_STRING_CONTAINS(result, "login_user=aliceexampleaccount,");
        } else {
            UNIT_ASSERT(!result.Contains("login_user="));
        }
    }

    Y_UNIT_TEST(LoggingFailedLoginKeepsPeerAndNameWithAbbreviatedMarker) {
        NKikimrConfig::TAppConfig config;
        config.MutableLogConfig()->MutableUAClientConfig()->SetGrpcMaxMessageSize(238);
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT, config);
        const auto result = test.SendAuditLog({
            {"component", "grpc-login"}, {"subject", "{none}"}, {"remote_address", "192.0.2.1"},
            {"sanitized_token", "{none}"}, {"operation", "LOGIN"}, {"status", "ERROR"},
            {"detailed_status", "UNAUTHORIZED"}, {"reason", "Invalid password"},
            {"database", "/Root"}, {"login_user", "bob"},
        });
        UNIT_ASSERT_LE(NUnifiedAgent::SizeOf(AgentMessage(result)), 238);
        UNIT_ASSERT_STRING_CONTAINS(result, "subject={none}, remote_address=192.0.2.1");
        UNIT_ASSERT_STRING_CONTAINS(result, "status=ERROR, detailed_status=UNAUTHORIZED");
        UNIT_ASSERT_STRING_CONTAINS(result, "login_user=bob");
    }

    Y_UNIT_TEST(LoggingLoginKeepsFailureWhenTheAttemptedNameIsTooLong) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT, NKikimrConfig::TAppConfig{});
        const TString name(93, 'a');
        for (const TString status : {"UNAUTHORIZED", "UNAVAILABLE"}) {
            test.SendAuditLog({
                {"component", "grpc-login"}, {"subject", "{none}"}, {"remote_address", "::1"},
                {"sanitized_token", "{none}"}, {"operation", "LOGIN"}, {"status", "ERROR"},
                {"detailed_status", status}, {"reason", status == "UNAUTHORIZED"
                    ? "Cannot find user '" + name + "'" : TString("SchemeShard is unreachable")},
                {"database", "/Root"}, {"login_user", name},
            });
            const auto compact = FormatForReceiver(test, 320);
            UNIT_ASSERT_STRING_CONTAINS(compact, "subject={none}");
            UNIT_ASSERT_STRING_CONTAINS(compact, "status=ERROR, detailed_status=" + status);
            UNIT_ASSERT_STRING_CONTAINS(compact, "login_user=" + name + ",");
            UNIT_ASSERT_STRING_CONTAINS(compact, "truncated_fields=");
            const auto smaller = FormatForReceiver(test, 280);
            UNIT_ASSERT(!smaller.Contains("login_user="));
            UNIT_ASSERT_STRING_CONTAINS(smaller, "login_user_preview=aaaa");
        }
    }

    Y_UNIT_TEST(LoggingLoginKeepsPeerAndNameBeforeReasonPreview) {
        NKikimrConfig::TAppConfig config;
        config.MutableLogConfig()->MutableUAClientConfig()->SetGrpcMaxMessageSize(294);
        auto file = std::make_shared<TLogQueue>();
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON, config, file);
        const auto primary = test.SendAuditLog({
            {"component", "grpc-login"}, {"subject", "{none}"}, {"remote_address", "::1"},
            {"sanitized_token", "{none}"}, {"operation", "LOGIN"}, {"status", "ERROR"},
            {"detailed_status", "UNAUTHORIZED"}, {"reason", "Invalid password"},
            {"database", "/Root"}, {"login_user", "myserviceaccount"},
        });
        UNIT_ASSERT_VALUES_EQUAL(primary, file->Pop());
        const auto compact = FormatForReceiver(test, 296);
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(compact.substr(compact.find('{')), &json));
        UNIT_ASSERT_VALUES_EQUAL(json["subject"].GetString(), "{none}");
        UNIT_ASSERT_VALUES_EQUAL(json["remote_address"].GetString(), "::1");
        UNIT_ASSERT_VALUES_EQUAL(json["login_user"].GetString(), "myserviceaccount");
        UNIT_ASSERT_VALUES_EQUAL(json["detailed_status"].GetString(), "UNAUTHORIZED");
        UNIT_ASSERT_VALUES_EQUAL(json["reason"].GetStringSafe(), "Inva");
        UNIT_ASSERT_VALUES_EQUAL(json["truncated_fields"].GetStringSafe(), "...");
    }

    static void CheckLoginFitsDestination(NKikimrConfig::TAuditConfig::EFormat format, size_t limit, size_t nameSize) {
        const TString name(nameSize, 'a');
        const TString token = "header." + TString(name.size() * 4 / 3, 'b') + ".**";
        NKikimrConfig::TAppConfig config;
        if (format == NKikimrConfig::TAuditConfig::TXT) {
            config.MutableLogConfig()->MutableUAClientConfig()->SetGrpcMaxMessageSize(limit);
        }
        auto file = std::make_shared<TLogQueue>();
        TTestAuditLogService test(format, config, file);
        const auto result = test.SendAuditLog({
            {"component", "grpc-login"}, {"operation", "LOGIN"}, {"status", "SUCCESS"},
            {"subject", name}, {"login_user", name}, {"sanitized_token", token},
        });
        UNIT_ASSERT_LE(AgentRequestSize(result), limit);
        const bool txt = format == NKikimrConfig::TAuditConfig::TXT;
        UNIT_ASSERT_STRING_CONTAINS(result, txt ? "status=SUCCESS" : R"("status":"SUCCESS")");
        UNIT_ASSERT_STRING_CONTAINS(result, txt ? "subject=" + name : R"("subject":")" + name);
        UNIT_ASSERT_STRING_CONTAINS(result, txt ? "truncated_fields=sanitized_token" : R"("truncated_fields":"sanitized_token")");
        const auto full = file->Pop();
        UNIT_ASSERT_GT(AgentRequestSize(full), limit);
        UNIT_ASSERT_STRING_CONTAINS(full, token);
        UNIT_ASSERT(!full.Contains("truncated_fields"));
    }

    Y_UNIT_TEST(LoggingSuccessfulLoginFitsDestinationJson) {
        CheckLoginFitsDestination(NKikimrConfig::TAuditConfig::JSON, 1024 * 1024, 350 * 1024);
    }

    Y_UNIT_TEST(LoggingSuccessfulLoginFitsDestinationTxt) {
        CheckLoginFitsDestination(NKikimrConfig::TAuditConfig::TXT, 8192, 3000);
    }

    Y_UNIT_TEST(LoggingLoginCountsEnvelopeAndPrefersAuditConfig) {
        NKikimrConfig::TAppConfig config;
        config.MutableLogConfig()->MutableUAClientConfig()->SetGrpcMaxMessageSize(8192);
        auto* ua = config.MutableAuditConfig()->MutableUnifiedAgentBackend();
        ua->MutableUAClientConfig()->SetGrpcMaxMessageSize(512);
        ua->SetLogJsonEnvelope(R"({"message":"%message%"})");
        auto file = std::make_shared<TLogQueue>();
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT, config, file);
        const auto result = test.SendAuditLog({
            {"component", "kafka-login"}, {"operation", "LOGIN"}, {"status", "ERROR"},
            {"subject", "{none}"}, {"login_user", TString(300, '\\')}, {"reason", "Access denied"},
        });
        UNIT_ASSERT_LE(AgentRequestSize(file->Pop()), 512);
        UNIT_ASSERT_LE(NUnifiedAgent::SizeOf(AgentMessage(result)), 512);
        const auto received = FormatForReceiver(test, 512);
        NJson::TJsonValue envelope;
        UNIT_ASSERT(NJson::ReadJsonTree(received, &envelope));
        const auto& line = envelope["message"].GetStringSafe();
        UNIT_ASSERT_STRING_CONTAINS(line, "status=ERROR, reason=Access denied");
        UNIT_ASSERT_STRING_CONTAINS(line, "truncated_fields=login_user");
    }

    Y_UNIT_TEST_TWIN(LoggingLoginDoesNotQueueUnusedFields, ConstantEnvelope) {
        NKikimrConfig::TAppConfig config;
        auto* ua = config.MutableAuditConfig()->MutableUnifiedAgentBackend();
        if (ConstantEnvelope) {
            ua->SetLogJsonEnvelope("{}");
        } else {
            ua->MutableUAClientConfig()->SetGrpcMaxMessageSize(64);
        }
        auto agent = MakeIntrusive<TTestAgentSession>();
        TAuditLogBackends backends;
        backends[NKikimrConfig::TAuditConfig::JSON].push_back(TLogBackendBuildHelper::WrapAuditLogUnifiedAgentBackend(
            NUnifiedAgent::AsLogBackend(agent), config));
        TTestAuditLogActorSystem runtime;
        runtime.Init(std::move(backends));
        NAudit::SendAuditLog(runtime.SingleSys(), {
            {"component", "grpc-login"}, {"operation", "LOGIN"}, {"status", "ERROR"},
            {"subject", "{none}"}, {"login_user", TString(100000, 'a')}, {"reason", "Access denied"},
        });
        const auto message = agent->Messages.Pop();
        if (ConstantEnvelope) {
            UNIT_ASSERT_VALUES_EQUAL(message.Payload, "{}");
            UNIT_ASSERT(!message.DeferredPayload);
        } else {
            UNIT_ASSERT(message.Payload.empty());
            UNIT_ASSERT(message.DeferredPayload);
            UNIT_ASSERT(!message.DeferredPayload.Formatter);
            UNIT_ASSERT_GE(message.DeferredPayload.Size, 100000);
        }
    }

    Y_UNIT_TEST(LoggingLoginSharesTheFormatterAndPreservesEachRecord) {
        auto agent = MakeIntrusive<TTestAgentSession>();
        NUnifiedAgent::TClientMessage first, second;
        {
            TAuditLogBackends backends;
            backends[NKikimrConfig::TAuditConfig::JSON].push_back(TLogBackendBuildHelper::WrapAuditLogUnifiedAgentBackend(
                NUnifiedAgent::AsLogBackend(agent), NKikimrConfig::TAppConfig{}));
            TTestAuditLogActorSystem runtime;
            runtime.Init(std::move(backends));
            for (const auto* name : {"alice", "bob"}) {
                NAudit::SendAuditLog(runtime.SingleSys(), {
                    {"component", "grpc-login"}, {"operation", "LOGIN"}, {"subject", name},
                    {"login_user", TString("a\0b", 3)},
                });
            }
            first = agent->Messages.Pop();
            second = agent->Messages.Pop();
        }
        UNIT_ASSERT(first.DeferredPayload.Formatter);
        UNIT_ASSERT(first.DeferredPayload.Formatter == second.DeferredPayload.Formatter);
        const auto format = [](const auto& message) {
            const auto& deferred = message.DeferredPayload;
            UNIT_ASSERT_LE(message.Payload.capacity(), deferred.Size);
            return deferred.Format(message.Payload, deferred.Size);
        };
        UNIT_ASSERT_STRING_CONTAINS(format(first), R"("subject":"alice")");
        UNIT_ASSERT_STRING_CONTAINS(format(second), R"("subject":"bob")");
        UNIT_ASSERT_STRING_CONTAINS(format(first), R"("login_user":"a\u0000b")");
    }

    Y_UNIT_TEST(LoggingLoginCountsAgentMetadataAtSizeLimit) {
        const TAuditLogParts parts = {
            {"component", "grpc-login"}, {"operation", "LOGIN"}, {"status", "SUCCESS"},
            {"subject", "user"}, {"login_user", "user"}, {"sanitized_token", TString(256, 'b')},
        };
        TString full;
        {
            TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON_LOG_COMPATIBLE);
            full = test.SendAuditLog(TAuditLogParts(parts));
        }
        const auto wire = AgentRequestSize(full);
        const auto raw = NUnifiedAgent::SizeOf(AgentMessage(full));
        for (const auto [grpcLimit, inflightLimit] :
                {std::pair{wire, raw}, std::pair{wire - 1, raw}, std::pair{wire, raw - 1}}) {
            NKikimrConfig::TAppConfig config;
            auto* client = config.MutableLogConfig()->MutableUAClientConfig();
            client->SetGrpcMaxMessageSize(grpcLimit);
            client->SetMaxInflightBytes(inflightLimit);
            TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON_LOG_COMPATIBLE, config);
            const auto result = test.SendAuditLog(TAuditLogParts(parts));
            UNIT_ASSERT_LE(NUnifiedAgent::SizeOf(AgentMessage(result)), inflightLimit);
            UNIT_ASSERT_VALUES_EQUAL(result.Contains("truncated_fields"), inflightLimit < raw);
            if (grpcLimit < wire) {
                UNIT_ASSERT_LE(AgentRequestSize(test.FormatAgentPayload(full.size() - 2)), grpcLimit);
            }
        }
    }

    Y_UNIT_TEST(LoggingLoginKeepsOutcomeUnderSmallLimit) {
        for (const size_t limit : {320, 265}) {
            NKikimrConfig::TAppConfig config;
            config.MutableLogConfig()->MutableUAClientConfig()->SetGrpcMaxMessageSize(limit);
            TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT, config);
            const auto result = test.SendAuditLog({
                {"component", "grpc-login"}, {"operation", "LOGIN"}, {"status", "ERROR"},
                {"detailed_status", "UNAUTHORIZED"}, {"subject", "{none}"}, {"login_user", TString(512, 'a')},
                {"reason", TString(512, 'b')}, {"sanitized_token", "{none}"}, {"remote_address", "::1"},
            });
            UNIT_ASSERT_LE(NUnifiedAgent::SizeOf(AgentMessage(result)), limit);
            UNIT_ASSERT_STRING_CONTAINS(result, "operation=LOGIN, status=ERROR, detailed_status=UNAUTHORIZED");
            UNIT_ASSERT_STRING_CONTAINS(result, "subject={none}, remote_address=::1");
            UNIT_ASSERT_STRING_CONTAINS(result, "reason=bbbb");
            UNIT_ASSERT(!result.Contains("login_user="));
            UNIT_ASSERT_STRING_CONTAINS(result, "login_user_preview=aaaa");
            UNIT_ASSERT_STRING_CONTAINS(result, "truncated_fields=");
            if (limit == 265) {
                const auto received = FormatForReceiver(test, limit);
                UNIT_ASSERT_STRING_CONTAINS(received, "subject={none}, remote_address=::1");
                UNIT_ASSERT_STRING_CONTAINS(received, "detailed_status=UNAUTHORIZED, reason=bbbb");
                UNIT_ASSERT_STRING_CONTAINS(received, "login_user_preview=aaaa");
                // Maximum-width sequence and timestamp leave less payload space.
                const auto overhead = AgentRequestSize(result) - (result.size() - 1);
                const auto compact = test.FormatAgentPayload(limit - overhead);
                UNIT_ASSERT_LE(AgentRequestSize(compact), limit);
                UNIT_ASSERT_STRING_CONTAINS(compact, "subject={none}, remote_address=::1");
                UNIT_ASSERT_STRING_CONTAINS(compact, "detailed_status=UNAUTHORIZED, reason=bbbb");
                UNIT_ASSERT_STRING_CONTAINS(compact, "login_user_preview=aaaa");
                UNIT_ASSERT_STRING_CONTAINS(compact, "truncated_fields=...");
            }
        }
    }

    Y_UNIT_TEST_TWIN(LoggingLoginFitsEscapedPrefixesExactly, WithEnvelope) {
        NKikimrConfig::TAppConfig config;
        if (WithEnvelope) {
            config.MutableAuditConfig()->MutableUnifiedAgentBackend()->SetLogJsonEnvelope(
                R"({"type":"audit","messages":["\"[%message%]\"\n"]})");
        }
        for (auto format : {NKikimrConfig::TAuditConfig::TXT, NKikimrConfig::TAuditConfig::JSON,
                            NKikimrConfig::TAuditConfig::JSON_LOG_COMPATIBLE}) {
            TTestAuditLogService original(format, config);
            TTestAuditLogService reference(format, config);
            const TString sample = "ё\\a\", b\n/<>\u2028, \t'🤔";
            TString sid;
            while (sid.size() < 8192) {
                sid += sample;
            }
            original.SendAuditLog({{"component", "web-login"}, {"operation", "LOGOUT"}, {"subject", sid}});
            for (size_t n = 1; n <= sample.size(); ++n) {
                const auto prefix = Utf8TruncateRobust(sample, n);
                if (prefix.size() != n) {
                    continue;
                }
                const auto expected = reference.SendAuditLog({
                    {"component", "web-login"}, {"operation", "LOGOUT"},
                    {"subject_preview", TString(prefix)}, {"truncated_fields", "subject"},
                });
                const auto actual = original.FormatAgentPayload(expected.size() - 1);
                UNIT_ASSERT_VALUES_EQUAL(actual.size(), expected.size());
                UNIT_ASSERT(IsUtf(actual));
            }
        }
    }

    Y_UNIT_TEST(LoggingTxtTruncatesOnlyAtUtf8Boundaries) {
        NKikimrConfig::TAppConfig config;
        config.MutableAuditConfig()->MutableUnifiedAgentBackend()->MutableUAClientConfig()->SetGrpcMaxMessageSize(8192);
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT, config);
        TString subject = "a";
        while (subject.size() < 256 * 1024) {
            subject += "й";
        }
        const auto result = test.SendAuditLog({
            {"component", "web-login"}, {"operation", "LOGOUT"}, {"subject", subject},
        });
        UNIT_ASSERT(IsUtf(result));
        UNIT_ASSERT(!result.Contains("subject="));
        UNIT_ASSERT_STRING_CONTAINS(result, "subject_preview=aй");
        UNIT_ASSERT_STRING_CONTAINS(result, "truncated_fields=subject");
        UNIT_ASSERT_STRING_CONTAINS(result, "operation=LOGOUT");
        const auto smaller = test.FormatAgentPayload(256);
        UNIT_ASSERT(IsUtf(smaller));
        UNIT_ASSERT(!smaller.Contains("subject="));
        UNIT_ASSERT_STRING_CONTAINS(smaller, "subject_preview=aй");
        UNIT_ASSERT(smaller.EndsWith("truncated_fields=subject\n"));
    }

    Y_UNIT_TEST(LoggingTxtKeepsCertificateSubject) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT);
        const auto result = test.SendAuditLog({
            {"component", "schemeshard"},
            {"operation", "CREATE TABLE"},
            {"subject", "O=YDB,CN=user1@cert"},
        });
        UNIT_ASSERT_STRING_CONTAINS(result, "subject=O=YDB,CN=user1@cert,");
    }

    Y_UNIT_TEST(LoggingJson) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON);

        TAuditLogParts parts = {
            {"component", "grpc-login"},
            {"operation", "LOGIN"},
            {"subject", "Doe, Jane@ldap"},
            {"reason", "LDAP search failed for uid=Doe, Jane"},
            {"name", "value"},
            {"fe", "\xfe\xfe"},
        };

        const TString result = test.SendAuditLog(std::move(parts));
        UNIT_ASSERT_STRING_CONTAINS(result, R"("name":"value")");
        UNIT_ASSERT_STRING_CONTAINS(result, R"("subject":"Doe, Jane@ldap")");
        UNIT_ASSERT_STRING_CONTAINS(result, R"("reason":"LDAP search failed for uid=Doe, Jane")");
        UNIT_ASSERT_STRING_CONTAINS(result, R"("fe":"FEFE")"); // non utf-8 is in hex
    }

    Y_UNIT_TEST(LoggingJsonLog) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON_LOG_COMPATIBLE);

        TAuditLogParts parts = {
            {"name", "value"},
            {"fe", "\xfe\xfe"},
        };

        const TString result = test.SendAuditLog(std::move(parts));
        UNIT_ASSERT_STRING_CONTAINS(result, R"("@timestamp":)");
        UNIT_ASSERT_STRING_CONTAINS(result, R"("@log_type":"audit")");
        UNIT_ASSERT_STRING_CONTAINS(result, R"("fe":"FEFE")"); // non utf-8 is in hex
        UNIT_ASSERT_STRING_CONTAINS(result, R"("name":"value")");
    }

    // Parts are intentionally given in random priority order to verify sorting
    TAuditLogParts MakeUnsortedParts() {
        return {
            {"remote_address",  "192.168.1.1"},
            {"status",          "ERROR"},
            {"operation",       "DESCRIBE TABLE"},
            {"subject",         "user@domain"},
            {"component",       "schemeshard"},
            {"tx_id",           "281474976710656"},
            {"resource_id",     "resource-abc"},
            {"folder_id",       "folder-abc"},
            {"cloud_id",        "cloud-abc"},
            {"reason",          "Access denied"},
            {"detailed_status", "UNAUTHORIZED"},
            {"paths",           "/my/db/table1, /my/db/table2"},
            {"database",        "/my/db"},
            {"masked_token",    "user***"},
            {"sanitized_token", "user@domain"},
        };
    }

    Y_UNIT_TEST(SortParts) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT);

        // Verify the full sorted output in one assertion:
        // known fields ordered by priority (0..12), then unknown fields lexicographically (paths < tx_id)
        UNIT_ASSERT_STRING_CONTAINS(
            test.SendAuditLog(MakeUnsortedParts()),
            "component=schemeshard, subject=user@domain, remote_address=192.168.1.1, "
            "sanitized_token=user@domain, masked_token=user***, operation=DESCRIBE TABLE, "
            "status=ERROR, detailed_status=UNAUTHORIZED, reason=Access denied, "
            "cloud_id=cloud-abc, folder_id=folder-abc, resource_id=resource-abc, "
            "database=/my/db, paths=/my/db/table1, /my/db/table2, tx_id=281474976710656"
        );
    }

    Y_UNIT_TEST(SortPartsJson) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON);

        UNIT_ASSERT_STRING_CONTAINS(
            test.SendAuditLog(MakeUnsortedParts()),
            R"({"component":"schemeshard","subject":"user@domain","remote_address":"192.168.1.1",)"
            R"("sanitized_token":"user@domain","masked_token":"user***","operation":"DESCRIBE TABLE",)"
            R"("status":"ERROR","detailed_status":"UNAUTHORIZED","reason":"Access denied",)"
            R"("cloud_id":"cloud-abc","folder_id":"folder-abc","resource_id":"resource-abc",)"
            R"("database":"/my/db","paths":"/my/db/table1, /my/db/table2","tx_id":"281474976710656"})"
        );
    }

    Y_UNIT_TEST(SortPartsJsonLogCompatible) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON_LOG_COMPATIBLE);

        UNIT_ASSERT_STRING_CONTAINS(
            test.SendAuditLog(MakeUnsortedParts()),
            R"("component":"schemeshard","subject":"user@domain","remote_address":"192.168.1.1",)"
            R"("sanitized_token":"user@domain","masked_token":"user***","operation":"DESCRIBE TABLE",)"
            R"("status":"ERROR","detailed_status":"UNAUTHORIZED","reason":"Access denied",)"
            R"("cloud_id":"cloud-abc","folder_id":"folder-abc","resource_id":"resource-abc",)"
            R"("database":"\/my\/db","paths":"\/my\/db\/table1, \/my\/db\/table2","tx_id":"281474976710656"})"
        );
    }
}

Y_UNIT_TEST_SUITE(AuditLogHeartbeatTest) {
    NAddr::TNetworkInterfaceList MakeInterfaces(std::initializer_list<TString> addresses) {
        NAddr::TNetworkInterfaceList interfaces;
        for (const auto& ip : addresses) {
            const NInterconnect::TAddress address(ip, 2135);
            NAddr::TNetworkInterface interface;
            interface.Address = new NAddr::TOpaqueAddr(address.SockAddr());
            interfaces.push_back(std::move(interface));
        }
        return interfaces;
    }

    void CheckHeartbeat(TNetworkInterfacesProvider networkInterfacesProvider,
            std::initializer_list<TString> expectedAddresses) {
        NKikimrConfig::TAuditConfig protoCfg;
        protoCfg.MutableHeartbeat()->SetIntervalSeconds(1);
        auto* logClassSettings = protoCfg.AddLogClassConfig();
        logClassSettings->SetLogClass(NKikimrConfig::TAuditConfig::TLogClassConfig::AuditHeartbeat);
        logClassSettings->SetEnableLogging(true);
        TAuditConfig cfg(protoCfg);
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT);
        const auto heartbeatId = test.MakeHeartbeatActor(cfg, std::move(networkInterfacesProvider));

        for (const auto& expectedAddress : expectedAddresses) {
            const TString log = test.WaitAuditLog();
            UNIT_ASSERT_STRING_CONTAINS(log, "component=audit-service");
            UNIT_ASSERT_STRING_CONTAINS(log, "remote_address=" + expectedAddress + ",");
            UNIT_ASSERT_STRING_CONTAINS(log, "subject=metadata@system");
            UNIT_ASSERT_STRING_CONTAINS(log, "sanitized_token={none}");
            UNIT_ASSERT_STRING_CONTAINS(log, "operation=HEARTBEAT");
            UNIT_ASSERT_STRING_CONTAINS(log, "status=SUCCESS");
            UNIT_ASSERT_STRING_CONTAINS(log, "node_id=" + ToString(heartbeatId.NodeId()));
        }
    }

    void CheckHeartbeat(std::initializer_list<TString> addresses, const TString& expectedAddress) {
        CheckHeartbeat([interfaces = MakeInterfaces(addresses)] { return interfaces; },
            {expectedAddress, expectedAddress, expectedAddress});
    }

    Y_UNIT_TEST(LoggingHeartbeat) {
        CheckHeartbeat({}, "{none}");
    }

    Y_UNIT_TEST(LoggingHeartbeatIPv4) {
        CheckHeartbeat({"192.0.2.10"}, "192.0.2.10");
    }

    Y_UNIT_TEST(LoggingHeartbeatIPv6) {
        CheckHeartbeat({"2001:db8::10"}, "2001:db8::10");
    }

    Y_UNIT_TEST(LoggingHeartbeatPrefersIPv4) {
        CheckHeartbeat({"2001:db8::10", "203.0.113.10", "2001:db8::20"}, "203.0.113.10");
    }

    Y_UNIT_TEST(LoggingHeartbeatSortsIPv4Lexicographically) {
        CheckHeartbeat({"192.0.2.2", "192.0.2.10", "192.0.2.3"}, "192.0.2.10");
    }

    Y_UNIT_TEST(LoggingHeartbeatSortsIPv6Lexicographically) {
        CheckHeartbeat({"2001:db8::2", "2001:db8::10", "2001:db8::3"}, "2001:db8::10");
    }

    Y_UNIT_TEST(LoggingHeartbeatIgnoresInterfaceOrder) {
        CheckHeartbeat([interfaces = MakeInterfaces({
            "2001:db8::2", "203.0.113.2", "2001:db8::10", "203.0.113.10"
        })]() mutable {
            std::rotate(interfaces.begin(), interfaces.begin() + 1, interfaces.end());
            return interfaces;
        }, {"203.0.113.10", "203.0.113.10", "203.0.113.10", "203.0.113.10"});
    }

    Y_UNIT_TEST(LoggingHeartbeatSkipsSpecialAddresses) {
        CheckHeartbeat({"127.0.0.1", "::1", "0.0.0.0", "::", "169.254.1.1", "fe80::1", "2001:db8::10"},
            "2001:db8::10");
    }

    Y_UNIT_TEST(LoggingHeartbeatOnlySpecialAddresses) {
        CheckHeartbeat({"127.0.0.1", "::1", "0.0.0.0", "::", "169.254.1.1", "fe80::1"}, "{none}");
    }

    Y_UNIT_TEST(LoggingHeartbeatRecoversInterfaceAddress) {
        CheckHeartbeat([calls = 0, interfaces = MakeInterfaces({"192.0.2.10"})]() mutable {
            return calls++ == 0 ? NAddr::TNetworkInterfaceList() : interfaces;
        }, {"{none}", "192.0.2.10", "192.0.2.10"});
    }
}

} // namespace NKikimr::NAudit
