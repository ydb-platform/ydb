#include "verify.h"

#include <ydb/library/actors/struct_log/text_writer.h>

#include <util/string/builder.h>
#include <util/string/printf.h>

#include <atomic>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::ARROW_HELPER

namespace NKikimr::NConclusion {

namespace {

std::atomic<ui64> VerifyFailedCount = 0;

#ifdef NDEBUG
TString BuildVerifyFailedText(const char* condition, const TStringBuf file, const ui64 line,
    const NActors::NStructuredLog::TStructuredMessage& message, NActors::NStructuredLog::TStructuredMessage* structuredMessageOut) {
    VerifyFailedCount.fetch_add(1);
    NActors::NStructuredLog::TStructuredMessage structuredMessage = NActors::NStructuredLog::TLogStack::GetTop();
    YDB_LOG_UPDATE_MESSAGE(structuredMessage,
        {"condition", condition},
        {"file", file},
        {"line", line},
        message);

    TStringBuilder textMessage;
    textMessage << "Verify failed ";
    NActors::NStructuredLog::TTextWriter().Write(textMessage, structuredMessage);
    if (structuredMessageOut) {
        *structuredMessageOut = std::move(structuredMessage);
    }
    return textMessage;
}

void LogVerifyFailedText(const NActors::NLog::EComponent component, const TStringBuf file, const ui64 line,
    NActors::NStructuredLog::TStructuredMessage&& structuredMessage) {
    NActors::TActivationContext* ctx = NActors::TlsActivationContext;
    if (ctx && IS_CTX_LOG_PRIORITY_ENABLED(*ctx, NActors::NLog::PRI_ERROR, component, 0ull)) {
        // The file is a suffix of a string literal, so it stays null-terminated.
        ::NActors::MemStructLogAdapter(*ctx, NActors::NLog::PRI_ERROR, component, file.data(), line,
            "invariant violated, the request fails instead of the process", std::move(structuredMessage));
    }
}
#endif

}   // namespace

ui64 GetVerifyFailedCount() {
    return VerifyFailedCount.load();
}

TConclusionStatus OnVerifyFailed(const NActors::NLog::EComponent component, const char* condition, const TStringBuf file, const ui64 line,
    NActors::NStructuredLog::TStructuredMessage&& message) {
#ifndef NDEBUG
    Y_UNUSED(component);
    NActors::LogVerifyFailed(condition, file, line, message);
#else
    NActors::NStructuredLog::TStructuredMessage structuredMessage;
    const TString text = BuildVerifyFailedText(condition, file, line, message, &structuredMessage);
    LogVerifyFailedText(component, file, line, std::move(structuredMessage));
    return TConclusionStatus::Fail(text);
#endif
}

void ThrowVerifyFailed(const char* condition, const TStringBuf file, const ui64 line, NActors::NStructuredLog::TStructuredMessage&& message) {
#ifndef NDEBUG
    NActors::LogVerifyFailed(condition, file, line, message);
#else
    NActors::NStructuredLog::TStructuredMessage structuredMessage;
    const TString text = BuildVerifyFailedText(condition, file, line, message, &structuredMessage);
    LogVerifyFailedText(YDB_LOG_THIS_FILE_COMPONENT, file, line, std::move(structuredMessage));
    ythrow TVerifyFailedException() << text;
#endif
}

void ThrowVerifyFailedFormat(const char* condition, const char* file, const ui64 line, const char* format, ...) {
    TString text;
    if (format && *format) {
        va_list args;
        va_start(args, format);
        vsprintf(text, format, args);
        va_end(args);
    }
#ifndef NDEBUG
    Y_ABORT("Verify failed (%s) at %s:%" PRIu64 ": %s", condition, file, line, text.data());
#else
    NActors::NStructuredLog::TStructuredMessage message;
    if (text) {
        YDB_LOG_UPDATE_MESSAGE(message,
            {"message", text});
    }
    ThrowVerifyFailed(condition, file, line, std::move(message));
#endif
}

}   // namespace NKikimr::NConclusion
