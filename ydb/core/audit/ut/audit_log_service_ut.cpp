#include <ydb/core/audit/audit_log_service.h>
#include <ydb/core/audit/audit_log.h>
#include <ydb/core/audit/login_op.h>

#include <ydb/core/audit/audit_config/audit_config.h>
#include <ydb/core/audit/heartbeat_actor/heartbeat_actor.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/interconnect/address/interconnect_address.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/logger/stream.h>
#include <library/cpp/testing/unittest/registar.h>

#include <algorithm>
#include <queue>
#include <mutex>
#include <condition_variable>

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
        CondVar.wait(lock, [this] { return !Queue.empty(); });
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
    TTestLogBackend(TLogQueuePtr queue)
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

    void Init(TAuditLogBackends&& backends) {
        Runtime.Init(std::move(backends));
    }

    TAuditLogBackends MakeBackends(NKikimrConfig::TAuditConfig::EFormat format) {
        TAuditLogBackends backends;
        backends[format].emplace_back(MakeHolder<TTestLogBackend>(LogQueue));
        backends[format].emplace_back(MakeHolder<TExceptionLogBackend>());
        return backends;
    }

    TString SendAuditLog(TAuditLogParts&& parts) { // Send log and wait for result
        NAudit::SendAuditLog(Runtime.SingleSys(), std::move(parts));
        return WaitAuditLog();
    }

    TString WaitAuditLog() {
        return LogQueue->Pop();
    }

    template <typename TCallback>
    TString InvokeAuditLog(TCallback callback) {
        class TCallbackActor : public NActors::TActorBootstrapped<TCallbackActor> {
        public:
            explicit TCallbackActor(TCallback callback)
                : Callback(std::move(callback))
            {}

            void Bootstrap() {
                Callback();
                this->PassAway();
            }

        private:
            TCallback Callback;
        };

        Runtime.Register(new TCallbackActor(std::move(callback)));
        return WaitAuditLog();
    }

    NActors::TActorId MakeHeartbeatActor(const TAuditConfig& auditConfig,
            TNetworkInterfacesProvider networkInterfacesProvider) {
        auto actor = CreateHeartbeatActor(auditConfig, std::move(networkInterfacesProvider));
        return Runtime.Register(actor.release());
    }

private:
    TLogQueuePtr LogQueue = std::make_shared<TLogQueue>();
    TTestAuditLogActorSystem Runtime;
};

Y_UNIT_TEST_SUITE(AuditLogWriterServiceTest) {
    Y_UNIT_TEST(LoggingTxt) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT);

        TAuditLogParts parts = {
            {"name", "value"},
            {"fe", "\xfe\xfe"},
        };

        const TString result = test.SendAuditLog(std::move(parts));
        UNIT_ASSERT_STRING_CONTAINS(result, "fe=FEFE"); // non utf-8 is in hex
        UNIT_ASSERT_STRING_CONTAINS(result, "name=value");
    }

    Y_UNIT_TEST(LoggingJson) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::JSON);

        TAuditLogParts parts = {
            {"name", "value"},
            {"fe", "\xfe\xfe"},
        };

        const TString result = test.SendAuditLog(std::move(parts));
        UNIT_ASSERT_STRING_CONTAINS(result, R"("name":"value")");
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

Y_UNIT_TEST_SUITE(AuditLogLoginTest) {
    Y_UNIT_TEST_TWIN(ErrorWithoutDiagnosticsUsesStatus, UnknownStatus) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT);
        const auto status = UnknownStatus ? static_cast<Ydb::StatusIds::StatusCode>(987654) : Ydb::StatusIds::UNAVAILABLE;
        for (const TString component : {"grpc-login", "kafka-login"}) {
            const TString line = test.InvokeAuditLog([&] {
                LogLoginOperationResult(component, "ipv4:192.0.2.1:1234", "/Root", "alice", status, {}, {}, {});
            });
            UNIT_ASSERT_STRING_CONTAINS(line, "status=ERROR");
            UNIT_ASSERT_STRING_CONTAINS(line, UnknownStatus ? "detailed_status=987654" : "detailed_status=UNAVAILABLE");
            UNIT_ASSERT_STRING_CONTAINS(line, UnknownStatus ? "reason=987654" : "reason=UNAVAILABLE");
        }
    }

    Y_UNIT_TEST(IdenticalErrorDetailsAreNotRepeated) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT);
        const TString line = test.InvokeAuditLog([&] {
            LogLoginOperationResult("grpc-login", "ipv4:192.0.2.1:1234", "/Root", "alice",
                Ydb::StatusIds::UNAVAILABLE, "SchemeShard is unreachable", "SchemeShard is unreachable", {});
        });
        UNIT_ASSERT_STRING_CONTAINS(line, "reason=SchemeShard is unreachable,");
    }

    Y_UNIT_TEST(ErrorKeepsOriginalDiagnostics) {
        TTestAuditLogService test(NKikimrConfig::TAuditConfig::TXT);
        for (const TString component : {"grpc-login", "kafka-login"}) {
            for (const TString reason : {"", "Authentication failed"}) {
                const TString line = test.InvokeAuditLog([&] {
                    LogLoginOperationResult(component, "ipv4:192.0.2.1:1234", "/Root", "alice",
                        Ydb::StatusIds::UNAUTHORIZED, reason, "Invalid password", {});
                });
                UNIT_ASSERT_STRING_CONTAINS(line, reason
                    ? "reason=Authentication failed: Invalid password"
                    : "reason=Invalid password");
            }
        }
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
