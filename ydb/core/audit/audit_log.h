#pragma once

#include <utility>
#include <atomic>

#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/struct_log/string_value_extractor.h>
#include <ydb/library/actors/struct_log/structured_message.h>
#include <ydb/library/services/services.pb.h>

#define AUDIT_LOG_S(sys, expr)                                                                                                  \
    do {                                                                                                                        \
        if (::NKikimr::NAudit::AUDIT_LOG_ENABLED.load()) {                                                                      \
            TVector<std::pair<TString, TString>> auditParts;                                                                    \
            NActors::NStructuredLog::TStructuredMessage auditStructuredMessage;                                                 \
            expr                                                                                                                \
            ::NKikimr::NAudit::SendAuditLog(sys, std::move(auditParts));                                                        \
            ::NActors::NStructuredLog::TStringValueExtractor extractor;                                                         \
            TStringBuilder auditStructuredMessageText;                                                                          \
            auditStructuredMessageText << "Audit event";                                                                        \
            auto operation = extractor.ExtractValue(auditStructuredMessage, {"operation"});                                     \
            if (operation.has_value()) {                                                                                        \
                auditStructuredMessageText << ": " << operation.value();                                                        \
            }                                                                                                                   \
            YDB_LOG_NOTICE_COMP(NKikimrServices::EServiceKikimr::AUDIT_LOG_WRITER, auditStructuredMessageText, auditStructuredMessage);  \
        }                                                                                                                       \
    } while (0) /**/

#define AUDIT_LOG(expr) AUDIT_LOG_S((::NActors::TActivationContext::ActorSystem()), expr)

#define AUDIT_PART_NO_COND(key, value) AUDIT_PART_COND(key, value, true)
#define AUDIT_PART_COND(key, value, condition)                                                                                    \
    do {                                                                                                                          \
        if (condition && !TStringBuf(value).empty()) {                                                                            \
            auditParts.emplace_back(key, value);                                                                                  \
            auto update = YDB_LOG_CREATE_MESSAGE({key, value});                                                                   \
            YDB_LOG_UPDATE_MESSAGE(auditStructuredMessage, update);                                                               \
        }                                                                                                                         \
    } while (0);

#define GET_AUDIT_PART_MACRO(_1, _2, _3, NAME,...) NAME
#define AUDIT_PART(...) GET_AUDIT_PART_MACRO(__VA_ARGS__, AUDIT_PART_COND, AUDIT_PART_NO_COND)(__VA_ARGS__)

namespace NActors {
    class TActorSystem;
}

namespace NKikimr::NAudit {

using TAuditLogParts = TVector<std::pair<TString, TString>>;
using TAuditLogFields = THashMap<TString, TString>;

extern std::atomic<bool> AUDIT_LOG_ENABLED;

void SendAuditLog(const NActors::TActorSystem* sys, TAuditLogParts&& parts);

}   // namespace NKikimr::NAudit
