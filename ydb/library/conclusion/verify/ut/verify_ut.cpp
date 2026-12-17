#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/conclusion/verify/verify.h>

#include <library/cpp/logger/stream.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/guid.h>
#include <util/stream/str.h>

#include <functional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::ARROW_HELPER

namespace NKikimr::NConclusion {

#ifdef NDEBUG
namespace {

TString CheckDiagnostic(const std::function<TConclusionStatus()>& fail) {
    TStringStream log;
    NActors::TTestActorRuntimeBase runtime;
    runtime.SetLogBackend(new TStreamLogBackend(&log));
    runtime.Initialize();
    runtime.GetLogSettings(0)->Append(NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX,
        NKikimrServices::EServiceKikimr_Name);
    runtime.SetLogPriority(NKikimrServices::ARROW_HELPER, NActors::NLog::PRI_ERROR);

    const TString error = runtime.RunCall([&]() -> TString {
        YDB_LOG_CREATE_CONTEXT({"request", "private-log-context"});
        try {
            const auto status = fail();
            UNIT_ASSERT(status.IsFail());
            return status.GetErrorMessage();
        } catch (const TVerifyFailedException& e) {
            return e.what();
        }
    });

    // The entire client message must consist of the safe description and a generated ID.
    TStringBuf errorId(error);
    UNIT_ASSERT_C(errorId.SkipPrefix("Internal data processing error (error_id: "), error);
    UNIT_ASSERT_C(errorId.ChopSuffix(")"), error);
    TGUID guid;
    UNIT_ASSERT_C(GetGuid(errorId, guid), error);
    UNIT_ASSERT(guid);

    runtime.WaitFor("verification diagnostic", [&] { return log.Str().Contains(errorId); }, TDuration::Seconds(1));
    UNIT_ASSERT_STRING_CONTAINS(log.Str(), "error_id");
    UNIT_ASSERT_STRING_CONTAINS(log.Str(), "private-key-value");
    UNIT_ASSERT_STRING_CONTAINS(log.Str(), "private-log-context");
    UNIT_ASSERT_STRING_CONTAINS(log.Str(), "condition=false");
    UNIT_ASSERT_STRING_CONTAINS(log.Str(), "verify_ut.cpp");
    return TString(errorId);
}

} // namespace

Y_UNIT_TEST_SUITE(VerifyFailureDiagnostics) {
    Y_UNIT_TEST(StatusKeepsDetailsInLog) {
        const auto fail = []() -> TConclusionStatus {
            YDB_LOG_VERIFY_OR_FAIL(false, {"key", "private-key-value"});
            return TConclusionStatus::Success();
        };
        const TString firstId = CheckDiagnostic(fail);
        const TString secondId = CheckDiagnostic(fail);
        UNIT_ASSERT_VALUES_UNEQUAL(firstId, secondId);
    }

    Y_UNIT_TEST(StructuredExceptionKeepsDetailsInLog) {
        CheckDiagnostic([]() -> TConclusionStatus {
            YDB_LOG_VERIFY_OR_THROW(false, {"key", "private-key-value"});
            return TConclusionStatus::Success();
        });
    }

    Y_UNIT_TEST(FormattedExceptionKeepsDetailsInLog) {
        CheckDiagnostic([]() -> TConclusionStatus {
            YDB_ABORT_UNLESS_OR_THROW(false, "key=%s", "private-key-value");
            return TConclusionStatus::Success();
        });
    }
}
#endif

} // namespace NKikimr::NConclusion
