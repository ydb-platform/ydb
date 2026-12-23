#pragma once

#include "mvp_log_context.h"

#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/log.h>

namespace NMVP {

enum EService : NActors::NLog::EComponent {
    MIN = 257,
    Logger,
    MVP,
    GRPC,
    QUERY,
    MAX
};

inline TStringBuf GetLogPrefix() {
    return {};
}

}

using NMVP::GetLogPrefix;