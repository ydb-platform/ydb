#pragma once
#include <ydb/core/ymq/actor/cfg/defs.h>
#include <ydb/library/actors/core/log.h>

#include <util/stream/output.h>

#include <limits>

namespace NKikimr::NSQS {

struct TQueuePath;

ui64 RequestIdSample(const TStringBuf& requestId);

// Lightweight class for simple logging queue name
class TLogQueueName {
public:
    TLogQueueName(const TString& userName, const TString& queueName, ui64 shard = std::numeric_limits<ui64>::max());
    TLogQueueName(const TQueuePath& queuePath, ui64 shard = std::numeric_limits<ui64>::max());

    void OutTo(IOutputStream& out) const;

private:
    const TString& UserName;
    const TString& QueueName;
    const ui64 Shard;
};

} // namespace NKikimr::NSQS


//
// Outside actor system
//

#define LOG_SQS_BASE(actorCtxOrSystem, priority, ...) \
    LOG_LOG_S(actorCtxOrSystem, priority, NKikimrServices::SQS, __VA_ARGS__)

#define RLOG_SQS_REQ_BASE(actorCtxOrSystem, priority, requestId, ...)                                                           \
    YDB_LOG_CTX_COMP_SAMPLED_BY(actorCtxOrSystem, priority, NKikimrServices::SQS, NKikimr::NSQS::RequestIdSample(requestId),    \
        __VA_ARGS__,                                                                                                            \
        {"requestId", requestId})

#define RLOG_SQS_BASE(actorCtxOrSystem, priority, ...) \
    RLOG_SQS_REQ_BASE(actorCtxOrSystem, priority, RequestId_, __VA_ARGS__)


// Log under SQS service component
#define LOG_SQS_BASE_EMERG(actorCtxOrSystem, ...)  LOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_EMERG, __VA_ARGS__)
#define LOG_SQS_BASE_ALERT(actorCtxOrSystem, ...)  LOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_ALERT, __VA_ARGS__)
#define LOG_SQS_BASE_CRIT(actorCtxOrSystem, ...)   LOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_CRIT, __VA_ARGS__)
#define LOG_SQS_BASE_ERROR(actorCtxOrSystem, ...)  LOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_ERROR, __VA_ARGS__)
#define LOG_SQS_BASE_WARN(actorCtxOrSystem, ...)   LOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_WARN, __VA_ARGS__)
#define LOG_SQS_BASE_NOTICE(actorCtxOrSystem, ...) LOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_NOTICE, __VA_ARGS__)
#define LOG_SQS_BASE_INFO(actorCtxOrSystem, ...)   LOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_INFO, __VA_ARGS__)
#define LOG_SQS_BASE_DEBUG(actorCtxOrSystem, ...)  LOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_DEBUG, __VA_ARGS__)
#define LOG_SQS_BASE_TRACE(actorCtxOrSystem, ...)  LOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_TRACE, __VA_ARGS__)

// Log with explicitly specified request id
#define RLOG_SQS_REQ_BASE_EMERG(actorCtxOrSystem, requestId, ...)  RLOG_SQS_REQ_BASE(actorCtxOrSystem, NActors::NLog::PRI_EMERG, requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_BASE_ALERT(actorCtxOrSystem, requestId, ...)  RLOG_SQS_REQ_BASE(actorCtxOrSystem, NActors::NLog::PRI_ALERT, requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_BASE_CRIT(actorCtxOrSystem, requestId, ...)   RLOG_SQS_REQ_BASE(actorCtxOrSystem, NActors::NLog::PRI_CRIT, requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_BASE_ERROR(actorCtxOrSystem, requestId, ...)  RLOG_SQS_REQ_BASE(actorCtxOrSystem, NActors::NLog::PRI_ERROR, requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_BASE_WARN(actorCtxOrSystem, requestId, ...)   RLOG_SQS_REQ_BASE(actorCtxOrSystem, NActors::NLog::PRI_WARN, requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_BASE_NOTICE(actorCtxOrSystem, requestId, ...) RLOG_SQS_REQ_BASE(actorCtxOrSystem, NActors::NLog::PRI_NOTICE, requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_BASE_INFO(actorCtxOrSystem, requestId, ...)   RLOG_SQS_REQ_BASE(actorCtxOrSystem, NActors::NLog::PRI_INFO, requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_BASE_DEBUG(actorCtxOrSystem, requestId, ...)  RLOG_SQS_REQ_BASE(actorCtxOrSystem, NActors::NLog::PRI_DEBUG, requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_BASE_TRACE(actorCtxOrSystem, requestId, ...)  RLOG_SQS_REQ_BASE(actorCtxOrSystem, NActors::NLog::PRI_TRACE, requestId, __VA_ARGS__)

// Log with imlicitly specified request id (RequestId_ member)
#define RLOG_SQS_BASE_EMERG(actorCtxOrSystem, ...)  RLOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_EMERG, __VA_ARGS__)
#define RLOG_SQS_BASE_ALERT(actorCtxOrSystem, ...)  RLOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_ALERT, __VA_ARGS__)
#define RLOG_SQS_BASE_CRIT(actorCtxOrSystem, ...)   RLOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_CRIT, __VA_ARGS__)
#define RLOG_SQS_BASE_ERROR(actorCtxOrSystem, ...)  RLOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_ERROR, __VA_ARGS__)
#define RLOG_SQS_BASE_WARN(actorCtxOrSystem, ...)   RLOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_WARN, __VA_ARGS__)
#define RLOG_SQS_BASE_NOTICE(actorCtxOrSystem, ...) RLOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_NOTICE, __VA_ARGS__)
#define RLOG_SQS_BASE_INFO(actorCtxOrSystem, ...)   RLOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_INFO, __VA_ARGS__)
#define RLOG_SQS_BASE_DEBUG(actorCtxOrSystem, ...)  RLOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_DEBUG, __VA_ARGS__)
#define RLOG_SQS_BASE_TRACE(actorCtxOrSystem, ...)  RLOG_SQS_BASE(actorCtxOrSystem, NActors::NLog::PRI_TRACE, __VA_ARGS__)



//
// Inside actor system
//

#define LOG_SQS(priority, ...) \
    LOG_SQS_BASE(TActivationContext::AsActorContext(), priority, __VA_ARGS__)

#define RLOG_SQS_REQ(priority, requestId, ...) \
    RLOG_SQS_REQ_BASE(TActivationContext::AsActorContext(), priority, requestId, __VA_ARGS__)

#define RLOG_SQS(priority, ...) \
    RLOG_SQS_BASE(TActivationContext::AsActorContext(), priority, __VA_ARGS__)


// Log under SQS service component
#define LOG_SQS_EMERG(...)  LOG_SQS_BASE_EMERG(TActivationContext::AsActorContext(), __VA_ARGS__)
#define LOG_SQS_ALERT(...)  LOG_SQS_BASE_ALERT(TActivationContext::AsActorContext(), __VA_ARGS__)
#define LOG_SQS_CRIT(...)   LOG_SQS_BASE_CRIT(TActivationContext::AsActorContext(), __VA_ARGS__)
#define LOG_SQS_ERROR(...)  LOG_SQS_BASE_ERROR(TActivationContext::AsActorContext(), __VA_ARGS__)
#define LOG_SQS_WARN(...)   LOG_SQS_BASE_WARN(TActivationContext::AsActorContext(), __VA_ARGS__)
#define LOG_SQS_NOTICE(...) LOG_SQS_BASE_NOTICE(TActivationContext::AsActorContext(), __VA_ARGS__)
#define LOG_SQS_INFO(...)   LOG_SQS_BASE_INFO(TActivationContext::AsActorContext(), __VA_ARGS__)
#define LOG_SQS_DEBUG(...)  LOG_SQS_BASE_DEBUG(TActivationContext::AsActorContext(), __VA_ARGS__)
#define LOG_SQS_TRACE(...)  LOG_SQS_BASE_TRACE(TActivationContext::AsActorContext(), __VA_ARGS__)

// Log with explicitly specified request id
#define RLOG_SQS_REQ_EMERG(requestId, ...)  RLOG_SQS_REQ_BASE_EMERG(TActivationContext::AsActorContext(), requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_ALERT(requestId, ...)  RLOG_SQS_REQ_BASE_ALERT(TActivationContext::AsActorContext(), requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_CRIT(requestId, ...)   RLOG_SQS_REQ_BASE_CRIT(TActivationContext::AsActorContext(), requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_ERROR(requestId, ...)  RLOG_SQS_REQ_BASE_ERROR(TActivationContext::AsActorContext(), requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_WARN(requestId, ...)   RLOG_SQS_REQ_BASE_WARN(TActivationContext::AsActorContext(), requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_NOTICE(requestId, ...) RLOG_SQS_REQ_BASE_NOTICE(TActivationContext::AsActorContext(), requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_INFO(requestId, ...)   RLOG_SQS_REQ_BASE_INFO(TActivationContext::AsActorContext(), requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_DEBUG(requestId, ...)  RLOG_SQS_REQ_BASE_DEBUG(TActivationContext::AsActorContext(), requestId, __VA_ARGS__)
#define RLOG_SQS_REQ_TRACE(requestId, ...)  RLOG_SQS_REQ_BASE_TRACE(TActivationContext::AsActorContext(), requestId, __VA_ARGS__)

// Log with imlicitly specified request id (RequestId_ member)
#define RLOG_SQS_EMERG(...)  RLOG_SQS_BASE_EMERG(TActivationContext::AsActorContext(), __VA_ARGS__)
#define RLOG_SQS_ALERT(...)  RLOG_SQS_BASE_ALERT(TActivationContext::AsActorContext(), __VA_ARGS__)
#define RLOG_SQS_CRIT(...)   RLOG_SQS_BASE_CRIT(TActivationContext::AsActorContext(), __VA_ARGS__)
#define RLOG_SQS_ERROR(...)  RLOG_SQS_BASE_ERROR(TActivationContext::AsActorContext(), __VA_ARGS__)
#define RLOG_SQS_WARN(...)   RLOG_SQS_BASE_WARN(TActivationContext::AsActorContext(), __VA_ARGS__)
#define RLOG_SQS_NOTICE(...) RLOG_SQS_BASE_NOTICE(TActivationContext::AsActorContext(), __VA_ARGS__)
#define RLOG_SQS_INFO(...)   RLOG_SQS_BASE_INFO(TActivationContext::AsActorContext(), __VA_ARGS__)
#define RLOG_SQS_DEBUG(...)  RLOG_SQS_BASE_DEBUG(TActivationContext::AsActorContext(), __VA_ARGS__)
#define RLOG_SQS_TRACE(...)  RLOG_SQS_BASE_TRACE(TActivationContext::AsActorContext(), __VA_ARGS__)
