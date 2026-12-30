#pragma once

#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/kqp/opt/rbo/kqp_plan_observer.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <util/generic/guid.h>

#include <mutex>

namespace NKikimr::NKqp::NFrontendTests {

struct TFrontendSelection {
    TString FallbackReason;
    bool LegacyStarted = false;
    bool NativeSelected = false;

    void AssertNative() const {
        UNIT_ASSERT_C(NativeSelected && !LegacyStarted && FallbackReason.empty(),
            "Native=" << NativeSelected << ", legacy=" << LegacyStarted << ", fallback=" << FallbackReason);
    }

    void AssertLegacy() const {
        UNIT_ASSERT_C(LegacyStarted && !NativeSelected,
            "Native=" << NativeSelected << ", legacy=" << LegacyStarted << ", fallback=" << FallbackReason);
    }

    void AssertFallback(TStringBuf reason) const {
        AssertLegacy();
        UNIT_ASSERT_C(!FallbackReason.empty() && FallbackReason.Contains(reason),
            "Expected fallback containing " << reason << ", got " << FallbackReason);
    }
};

class TFrontendObserver final : public IRBOPlanObserver {
public:
    void OnFrontendSelected(bool native, TStringBuf reason) noexcept override {
        std::lock_guard guard(Mutex);
        // KQP reports the fallback reason first, then starts the legacy frontend.
        if (native) {
            Selection.NativeSelected = true;
        } else if (reason.empty()) {
            Selection.LegacyStarted = true;
        } else {
            Selection.FallbackReason = reason;
        }
    }

    void OnPlanSerialized(const NKikimrKqpRbo::TPlanRoot&) noexcept override {}
    void OnPlanSerializationFailed(TStringBuf) noexcept override {}

    TFrontendSelection GetSelection() const {
        std::lock_guard guard(Mutex);
        return Selection;
    }

private:
    mutable std::mutex Mutex;
    TFrontendSelection Selection;
};

inline NYdb::NQuery::TSession CreateQuerySession(TKikimrRunner& kikimr) {
    return kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync().GetSession(); });
}

// Explicit runtime dispatch lets us attach before compilation. A query response
// guarantees the frontend callbacks have run, but does not flush the logger.
template <class TCall>
auto ObserveFrontend(TKikimrRunner& kikimr, TCall&& call) {
    auto* runtime = kikimr.GetTestServer().GetRuntime();
    UNIT_ASSERT(!runtime->IsRealThreads());
    const TString traceId = CreateGuidAsString();
    auto frontend = std::make_shared<TFrontendObserver>();
    auto observer = runtime->AddObserver<TEvKqp::TEvCompileRequest>(
        [traceId, frontend](TEvKqp::TEvCompileRequest::TPtr& event) {
            const auto& context = event->Get()->UserRequestContext;
            if (context && context->TraceId == traceId) {
                context->RBOPlanObserver = frontend;
            }
        });
    auto result = kikimr.RunCall([&] { return call(traceId); });
    return std::make_pair(std::move(result), frontend->GetSelection());
}

inline auto ExecuteObserved(TKikimrRunner& kikimr, NYdb::NQuery::TSession& session, const TString& sql,
    const NYdb::NQuery::TTxControl& tx, NYdb::NQuery::TExecuteQuerySettings settings = {})
{
    return ObserveFrontend(kikimr, [&](const TString& traceId) {
        return session.ExecuteQuery(sql, tx, settings.TraceId(traceId)).GetValueSync();
    });
}

} // namespace NKikimr::NKqp::NFrontendTests
