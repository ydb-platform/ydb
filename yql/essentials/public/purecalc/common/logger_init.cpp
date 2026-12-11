#include "logger_init.h"

#include <yql/essentials/utils/log/log.h>
#include <library/cpp/logger/stream.h>

#include <atomic>

namespace NYql::NPureCalc {

namespace {
std::atomic_bool Initialized;
} // namespace

void InitLogging(const TLoggingOptions& options) {
    InitLogging(options.LogLevel, MakeHolder<TStreamLogBackend>(options.LogDestination));
}

void InitLogging(ELogPriority level, THolder<TLogBackend> backend) {
    NLog::InitLogger(TAutoPtr<TLogBackend>(backend.Release()));
    auto& logger = NLog::YqlLogger();
    logger.SetDefaultPriority(level);
    for (int i = 0; i < NLog::TComponentHelpers::ToInt(NLog::EComponent::MaxValue); ++i) {
        logger.SetComponentLevel((NLog::EComponent)i, (NLog::ELevel)level);
    }
    Initialized = true;
}

void EnsureLoggingInitialized() {
    if (Initialized.load()) {
        return;
    }
    InitLogging(TLoggingOptions());
}

} // namespace NYql::NPureCalc
