#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/library/actors/interconnect/events_local.h>
#include <ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/logger/backend.h>
#include <library/cpp/logger/record.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/system/mutex.h>

using namespace NActors;

namespace {

class TResolveLogCapture {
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

class TResolveLogBackend final : public TLogBackend {
public:
    explicit TResolveLogBackend(std::shared_ptr<TResolveLogCapture> logs)
        : Logs(std::move(logs))
    {}

    void WriteData(const TLogRecord& record) override {
        Logs->Add(record);
    }

    void ReopenLog() override {
    }

private:
    std::shared_ptr<TResolveLogCapture> Logs;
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

void WaitForLog(
        TTestActorRuntimeBase& runtime,
        const std::shared_ptr<TResolveLogCapture>& logs,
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

} // namespace

Y_UNIT_TEST_SUITE(InterconnectResolveLogging) {

    Y_UNIT_TEST(LogsDispatchAndResolveTime) {
        auto logs = std::make_shared<TResolveLogCapture>();
        TLoggingTestActorRuntime runtime;
        runtime.SetLogBackend(TAutoPtr<TLogBackend>(new TResolveLogBackend(logs)));
        runtime.Initialize();
        runtime.SetLogPriority(NKikimrServices::NAMESERVICE, NLog::PRI_DEBUG);
        runtime.AdvanceCurrentTime(TDuration::MilliSeconds(10));

        auto sender = runtime.AllocateEdgeActor();
        const auto dispatchDelay = TDuration::MilliSeconds(3);
        const auto dispatchedAt =
            runtime.GetCurrentMonotonicTime() - dispatchDelay;
        runtime.Register(CreateResolveActor(
            "localhost",
            // The configured address is only parsed into sockaddr; no socket is opened on this port.
            19001,
            42,
            "127.0.0.1",
            sender,
            sender,
            TMonotonic::Max(),
            dispatchedAt));

        auto response = runtime.GrabEdgeEventRethrow<TEvLocalNodeInfo>(sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->NodeId, 42);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Addresses.size(), 1);

        const TString dispatchDelayLog = TStringBuilder()
            << "dispatchDelay# " << dispatchDelay;
        WaitForLog(runtime, logs, {
            "Peer resolve started:",
            dispatchDelayLog,
        });
        WaitForLog(runtime, logs, {
            "Peer resolve reply:",
            "source# configured_address",
            "elapsed# ",
        });
    }
}
