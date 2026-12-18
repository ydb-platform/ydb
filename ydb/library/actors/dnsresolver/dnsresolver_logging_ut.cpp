#include "dnsresolver.h"

#include <ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/logger/backend.h>
#include <library/cpp/logger/record.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/system/mutex.h>

using namespace NActors;
using namespace NActors::NDnsResolver;

namespace {

class TCapturedLogs {
public:
    void Add(const TLogRecord& record) {
        TGuard<TMutex> guard(Mutex);
        Lines.emplace_back(record.Data, record.Len);
    }

    bool ContainsLine(std::initializer_list<TStringBuf> fragments) const {
        TGuard<TMutex> guard(Mutex);
        for (const auto& line : Lines) {
            bool matches = true;
            for (const auto fragment : fragments) {
                matches &= line.Contains(fragment);
            }
            if (matches) {
                return true;
            }
        }
        return false;
    }

private:
    mutable TMutex Mutex;
    TVector<TString> Lines;
};

class TCaptureLogBackend final : public TLogBackend {
public:
    explicit TCaptureLogBackend(std::shared_ptr<TCapturedLogs> logs)
        : Logs(std::move(logs))
    {}

    void WriteData(const TLogRecord& record) override {
        Logs->Add(record);
    }

    void ReopenLog() override {
    }

private:
    std::shared_ptr<TCapturedLogs> Logs;
};

class TLoggingTestActorRuntime final : public TTestActorRuntimeBase {
protected:
    void InitNodeImpl(TNodeDataBase* node, size_t nodeIndex) override {
        node->LogSettings->Append(
            NKikimrServices::EServiceKikimr_MIN,
            NKikimrServices::EServiceKikimr_MAX,
            NKikimrServices::EServiceKikimr_Name);
        TTestActorRuntimeBase::InitNodeImpl(node, nodeIndex);
    }
};

void ConfigureLogging(TTestActorRuntimeBase& runtime, const std::shared_ptr<TCapturedLogs>& logs) {
    runtime.SetLogBackend(TAutoPtr<TLogBackend>(new TCaptureLogBackend(logs)));
    runtime.Initialize();
    runtime.SetLogPriority(NKikimrServices::NAMESERVICE, NLog::PRI_DEBUG);
}

void WaitForLog(
        TTestActorRuntimeBase& runtime,
        const std::shared_ptr<TCapturedLogs>& logs,
        std::initializer_list<TStringBuf> fragments)
{
    TDispatchOptions options;
    options.CustomFinalCondition = [&] {
        return logs->ContainsLine(fragments);
    };
    options.Quiet = true;
    UNIT_ASSERT_C(
        runtime.DispatchEvents(options, TDuration::Seconds(5)),
        "Missing log line containing requested fragments");
}

class TMockDnsResolver final : public TActorBootstrapped<TMockDnsResolver> {
public:
    void Bootstrap() {
        Become(&TThis::StateWork);
    }

private:
    STRICT_STFUNC(StateWork, {
        hFunc(TEvDns::TEvGetHostByName, Handle);
    });

    void Handle(TEvDns::TEvGetHostByName::TPtr& ev) {
        auto result = MakeHolder<TEvDns::TEvGetHostByNameResult>();
        result->AddrsV4.emplace_back(in_addr{HostToInet(INADDR_LOOPBACK)});
        Send(ev->Sender, result.Release(), 0, ev->Cookie);
    }
};

} // namespace

Y_UNIT_TEST_SUITE(DnsResolverLogging) {

    Y_UNIT_TEST(LogsBackendQueueAndExecutionTime) {
        for (const auto [type, backend] : {
                 std::pair{EDnsResolverType::Ares, TStringBuf("c-ares")},
                 std::pair{EDnsResolverType::Libc, TStringBuf("libc")}})
        {
            auto logs = std::make_shared<TCapturedLogs>();
            TLoggingTestActorRuntime runtime;
            ConfigureLogging(runtime, logs);

            auto sender = runtime.AllocateEdgeActor();
            TSimpleDnsResolverOptions options;
            options.Type = type;
            auto resolver = runtime.Register(CreateSimpleDnsResolver(options));
            runtime.Send(
                new IEventHandle(
                    resolver,
                    sender,
                    new TEvDns::TEvGetHostByName("localhost", AF_UNSPEC)),
                0,
                true);

            auto response = runtime.GrabEdgeEventRethrow<TEvDns::TEvGetHostByNameResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, 0, response->Get()->ErrorText);

            const TString backendFragment = TStringBuilder() << "backend# " << backend;
            WaitForLog(runtime, logs, {
                "DNS backend started:",
                backendFragment,
                "queueTime# ",
            });
            WaitForLog(runtime, logs, {
                "DNS backend completed:",
                backendFragment,
                "backendTime# ",
            });
        }
    }

    Y_UNIT_TEST(LogsCachingBackendTime) {
        auto logs = std::make_shared<TCapturedLogs>();
        TLoggingTestActorRuntime runtime;
        ConfigureLogging(runtime, logs);

        auto upstream = runtime.Register(new TMockDnsResolver());
        auto resolver = runtime.Register(CreateCachingDnsResolver(upstream, {}));
        auto sender = runtime.AllocateEdgeActor();

        runtime.Send(
            new IEventHandle(
                resolver,
                sender,
                new TEvDns::TEvGetHostByName("localhost", AF_INET)),
            0,
            true);

        auto response = runtime.GrabEdgeEventRethrow<TEvDns::TEvGetHostByNameResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, 0, response->Get()->ErrorText);

        WaitForLog(runtime, logs, {
            "DNS cache received backend reply:",
            "elapsed# ",
        });
    }
}
