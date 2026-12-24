#pragma once

#include <ydb/library/actors/core/log.h>
#include <ydb/library/conclusion/status.h>

#include <util/generic/yexception.h>
#include <util/system/compiler.h>

namespace NKikimr::NConclusion {

// Thrown in release builds by YDB_LOG_VERIFY_OR_THROW / YDB_ABORT_UNLESS_OR_THROW instead of aborting the process.
class TVerifyFailedException: public yexception {
};

// Reports a violated invariant found on a data processing path. Debug builds abort the process exactly like
// YDB_LOG_VERIFY does. Release builds log the violation (ERROR, with the condition, the location and the structured
// fields) and return a failed TConclusionStatus with a client-safe description and an error_id linking it to the log.
[[nodiscard]] TConclusionStatus OnVerifyFailed(const NActors::NLog::EComponent component, const char* condition, const TStringBuf file,
    const ui64 line, NActors::NStructuredLog::TStructuredMessage&& message);

// The same for code that cannot return a status (constructors, getters, value types): release builds throw
// TVerifyFailedException, which the nearest execution boundary (conveyor task, scan actor, TConclusion-returning
// entry point) converts into an error of the request. Its text contains only a client-safe description and error_id;
// the diagnostic details stay in the log. Debug builds abort.
[[noreturn]] void ThrowVerifyFailed(
    const char* condition, const TStringBuf file, const ui64 line, NActors::NStructuredLog::TStructuredMessage&& message);
[[noreturn]] void ThrowVerifyFailedFormat(const char* condition, const char* file, const ui64 line, const char* format = "", ...)
    Y_PRINTF_FORMAT(4, 5);

// Number of invariant violations reported through the *_OR_FAIL / *_OR_THROW macros since the process start
// (release builds only).
ui64 GetVerifyFailedCount();

}   // namespace NKikimr::NConclusion

// Use in functions returning TConclusionStatus or TConclusion<T>: checks the invariant and, when it is violated, returns
// a failed conclusion (release) or aborts (debug). The structured fields are optional: `{"key", value}, ...`.
// The logging component is taken from YDB_LOG_THIS_FILE_COMPONENT defined by the source file.
#define YDB_LOG_VERIFY_OR_FAIL(condition, ...) YDB_LOG_VERIFY_OR_FAIL_COMP(YDB_LOG_THIS_FILE_COMPONENT, condition, __VA_ARGS__)

#define YDB_LOG_VERIFY_OR_FAIL_COMP(COMP, condition, ...)                                                                           \
    do {                                                                                                                            \
        if (condition) {                                                                                                            \
            static_assert(!std::is_array_v<std::remove_cvref_t<decltype(condition)>>, "The value of an array type is always true"); \
        } else [[unlikely]] {                                                                                                       \
            NActors::NStructuredLog::TStructuredMessage ydblogStructuredMessage;                                                    \
            YDB_LOG_UPDATE_MESSAGE(ydblogStructuredMessage, __VA_ARGS__);                                                           \
            const auto ydblogComponent = [&] { using namespace NKikimrServices; return (COMP); }();                                \
            return ::NKikimr::NConclusion::OnVerifyFailed(ydblogComponent, #condition, TStringBuf(__FILE__).RAfter(LOCSLASH_C),     \
                __LINE__, std::move(ydblogStructuredMessage));                                                                      \
        }                                                                                                                           \
    } while (false)

// Drop-in replacement of YDB_LOG_VERIFY: abort in debug, TVerifyFailedException in release.
#define YDB_LOG_VERIFY_OR_THROW(condition, ...)                                                                                     \
    do {                                                                                                                            \
        if (condition) {                                                                                                            \
            static_assert(!std::is_array_v<std::remove_cvref_t<decltype(condition)>>, "The value of an array type is always true"); \
        } else [[unlikely]] {                                                                                                       \
            NActors::NStructuredLog::TStructuredMessage ydblogStructuredMessage;                                                    \
            YDB_LOG_UPDATE_MESSAGE(ydblogStructuredMessage, __VA_ARGS__);                                                           \
            ::NKikimr::NConclusion::ThrowVerifyFailed(                                                                              \
                #condition, TStringBuf(__FILE__).RAfter(LOCSLASH_C), __LINE__, std::move(ydblogStructuredMessage));                 \
        }                                                                                                                           \
    } while (false)

// Drop-in replacements of Y_ABORT_UNLESS / Y_ABORT (printf-style message): abort in debug, TVerifyFailedException in release.
#ifndef NDEBUG
#define YDB_ABORT_UNLESS_OR_THROW(condition, ...) Y_ABORT_UNLESS(condition __VA_OPT__(, ) __VA_ARGS__)
#define YDB_ABORT_OR_THROW(...) Y_ABORT(__VA_ARGS__)
#else
#define YDB_ABORT_UNLESS_OR_THROW(condition, ...)                                                                         \
    do {                                                                                                                  \
        if (condition) {                                                                                                  \
        } else [[unlikely]] {                                                                                             \
            ::NKikimr::NConclusion::ThrowVerifyFailedFormat(#condition, __FILE_NAME__, __LINE__, "" __VA_ARGS__);         \
        }                                                                                                                 \
    } while (false)
#define YDB_ABORT_OR_THROW(...) ::NKikimr::NConclusion::ThrowVerifyFailedFormat("false", __FILE_NAME__, __LINE__, "" __VA_ARGS__)
#endif
