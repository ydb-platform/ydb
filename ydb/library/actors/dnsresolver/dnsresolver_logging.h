#pragma once

#include <ydb/library/actors/core/log.h>

// Standalone actor systems can use the resolver without registering YDB log components.
#define LOG_NAMESERVICE_DEBUG_S(context, message) \
    do { \
        auto& logContext = (context); \
        auto* logSettings = logContext.LoggerSettings(); \
        if (logSettings && logSettings->IsValidComponent(NKikimrServices::NAMESERVICE)) { \
            LOG_DEBUG_S(logContext, NKikimrServices::NAMESERVICE, message); \
        } \
    } while (false)
