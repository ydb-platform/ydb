#include <util/charset/utf8.h>
#include <util/generic/algorithm.h>
#include <util/string/hex.h>

#include <library/cpp/json/writer/json.h>
#include <library/cpp/logger/record.h>
#include <library/cpp/logger/backend.h>
#include <library/cpp/string_utils/relaxed_escaper/relaxed_escaper.h>

#include <ydb/core/base/events.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/services/services.pb.h>

#include "audit_log_impl.h"
#include "audit_log_item_builder.h"
#include "audit_log_service.h"
#include "audit_log.h"

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::AUDIT_LOG_WRITER

namespace NKikimr::NAudit {

// TAuditLogActor
//

struct TEvAuditLog {
    //
    // Events declaration
    //

    enum EEvents {
        EvBegin = EventSpaceBegin(TKikimrEvents::ES_YDB_AUDIT_LOG),

        // Request actors
        EvWriteAuditLog = EvBegin + 0,

        EvEnd
    };

    static_assert(EvEnd <= EventSpaceEnd(TKikimrEvents::ES_YDB_AUDIT_LOG),
        "expected EvEnd <= EventSpaceEnd(TKikimrEvents::ES_YDB_AUDIT_LOG)"
    );

    struct TEvWriteAuditLog : public NActors::TEventLocal<TEvWriteAuditLog, EvWriteAuditLog> {
        TInstant Time;
        TAuditLogParts Parts;

        TEvWriteAuditLog(TInstant time, TAuditLogParts&& parts)
            : Time(time)
            , Parts(std::move(parts))
        {}
    };
};

TString GetJsonLog(TInstant time, const TAuditLogParts& parts) {
    TStringStream ss;
    ss << time << ": ";
    NJsonWriter::TBuf json(NJsonWriter::HEM_UNSAFE, &ss);
    {
        auto obj = json.BeginObject();
        for (auto& [k, v] : parts) {
            obj.WriteKey(k).WriteString(v);
        }
        json.EndObject();
    }
    ss << Endl;
    return ss.Str();
}

TString GetJsonLogCompatibleLog(TInstant time, const TAuditLogParts& parts) {
    TStringStream ss;
    NJsonWriter::TBuf json(NJsonWriter::HEM_DONT_ESCAPE_HTML, &ss);
    {
        auto obj = json.BeginObject();
        obj
            .WriteKey("@timestamp")
            .WriteString(time.ToString().data())
            .WriteKey("@log_type")
            .WriteString("audit");

        for (auto& [k, v] : parts) {
            obj.WriteKey(k).WriteString(v);
        }
        json.EndObject();
    }
    ss << Endl;
    return ss.Str();
}

static bool IsLoginOrLogout(const TAuditLogParts& parts) {
    TStringBuf component;
    TStringBuf operation;
    for (const auto& [key, value] : parts) {
        if (key == "component") {
            component = value;
        } else if (key == "operation") {
            operation = value;
        }
    }
    return (operation == "LOGIN" && (component == "grpc-login" || component == "kafka-login"))
        || (operation == "LOGOUT" && component == "web-login");
}

static bool NeedsTxtQuotes(TStringBuf value) {
    // Keep literal backslashes in ordinary SIDs. Quoted values are JSON strings,
    // so a literal that already looks quoted must itself be quoted.
    return value.Contains(", ") || (value.StartsWith('"') && value.EndsWith('"')) || AnyOf(value, NEscJ::IsControl);
}

static void WriteQuotedTxtValue(IOutputStream& out, TStringBuf value) {
    // Stream unchanged runs directly. Only a comma followed by a space separates fields.
    out << '"';
    size_t start = 0;
    for (size_t i = 0; i < value.size(); ++i) {
        const char next = i + 1 < value.size() ? value[i + 1] : 0;
        const bool delimiter = value[i] == ',' && next == ' ';
        if (!delimiter && value[i] != '\\' && value[i] != '"' && !NEscJ::IsControl(value[i])) {
            continue;
        }
        out.Write(value.SubStr(start, i - start));
        char buffer[NEscJ::TEscapeUtil::ESCAPE_C_BUFFER_SIZE];
        const auto size = NEscJ::TEscapeUtil::EscapeJ<true, true>(value[i], next, buffer, {}, ",");
        out.Write(buffer, size);
        start = i + 1;
    }
    out.Write(value.SubStr(start));
    out << '"';
}

TString GetTxtLog(TInstant time, const TAuditLogParts& parts) {
    const bool isLoginOrLogout = IsLoginOrLogout(parts);
    TStringStream ss;
    ss << time << ": ";
    for (auto it = parts.begin(); it != parts.end(); it++) {
        if (it != parts.begin())
            ss << ", ";
        ss << it->first << "=";
        if (isLoginOrLogout && (it->first == "subject" || it->first == "login_user" || it->first == "reason")
            && NeedsTxtQuotes(it->second)) {
            WriteQuotedTxtValue(ss, it->second);
        } else {
            ss << it->second;
        }
    }
    ss << Endl;
    return ss.Str();
}

// Array of functions for converting a audit event parameters to a string.
// Indexing in the array occurs by the value of the NKikimrConfig::TAuditConfig::EFormat enumeration.
// For each new format, we need to register the audit event conversion function.
// The size of AuditLogItemBuilders must be larger by one of the maximum value of the NKikimrConfig::TAuditConfig::EFormat enumeration.
// The first value of AuditLogItemBuilders is a stub for the convenience of indexing by enumeration value.
static std::vector<TAuditLogItemBuilder> AuditLogItemBuilders = { nullptr, GetJsonLog, GetTxtLog, GetJsonLogCompatibleLog, nullptr, nullptr };

// numbering enumeration starts from one
static constexpr size_t DefaultAuditLogItemBuilder = static_cast<size_t>(NKikimrConfig::TAuditConfig::JSON);

void RegisterAuditLogItemBuilder(NKikimrConfig::TAuditConfig::EFormat format, TAuditLogItemBuilder builder) {
    size_t index = static_cast<size_t>(format);
    if (index < AuditLogItemBuilders.size()) {
        AuditLogItemBuilders[index] = builder;
    }
}

static bool WriteLimitedLogin(ILimitedAuditLogBackend& backend, TAuditLogItemBuilder build,
        TInstant time, const TAuditLogParts& parts) {
    TString fallback;
    const auto tryWrite = [&](const TAuditLogParts& fields) {
        // Avoid expanding an unbounded submitted name that cannot fit even before escaping.
        size_t remaining = backend.MaxRecordBytes();
        for (const auto& [key, value] : fields) {
            if (value.size() > remaining) {
                return false;
            }
            remaining -= value.size();
        }
        const auto line = build(time, fields);
        return line.empty() || backend.TryWriteData(TLogRecord(ELogPriority::TLOG_INFO, line.data(), line.size()), fallback);
    };
    if (tryWrite(parts)) {
        return true;
    }

    const auto tryPreviews = [&](size_t preview, bool shortenSubject) {
        TAuditLogParts shortened = parts;
        TString truncated;
        for (const TStringBuf key : {"sanitized_token", "login_user", "database", "reason", "remote_address", "subject"}) {
            if (key == "subject" && !shortenSubject) {
                break;
            }
            const auto part = FindIf(shortened, [key](const auto& field) { return field.first == key; });
            if (part == shortened.end() || part->second.size() <= preview
                || (preview && (part->second == "{none}" || key == "remote_address"))) {
                continue;
            }

            if (preview) {
                part->second = TString(Utf8TruncateRobust(part->second, preview));
            } else {
                shortened.erase(part);
            }
            if (truncated) {
                truncated += ' ';
            }
            truncated += key;
            // The first pass already tried these combinations with the original SID.
            if (shortenSubject && key != "subject") {
                continue;
            }
            shortened.emplace_back("truncated_fields", truncated);
            if (tryWrite(shortened)) {
                return true;
            }
            shortened.pop_back();
        }
        return false;
    };

    // Both login_user and the token can repeat the SID. Omit them before
    // shortening the authenticated identity. Four bytes fit any UTF-8 character.
    for (const bool shortenSubject : {false, true}) {
        for (const size_t preview : {64, 4, 0}) {
            if (tryPreviews(preview, shortenSubject)) {
                return true;
            }
        }
    }
    if (fallback.empty()) {
        return false;
    }
    backend.WritePrepared(TLogRecord(ELogPriority::TLOG_INFO, fallback.data(), fallback.size()));
    return true;
}

static void WriteLog(TInstant time, const TAuditLogParts& parts, TAuditLogItemBuilder build,
        const TVector<THolder<TLogBackend>>& backends) {
    const bool login = IsLoginOrLogout(parts);
    std::optional<TString> line;
    for (const auto& backend : backends) {
        try {
            auto* limited = login ? dynamic_cast<ILimitedAuditLogBackend*>(backend.Get()) : nullptr;
            if (limited && limited->MaxRecordBytes() != Max<size_t>()) {
                if (!WriteLimitedLogin(*limited, build, time, parts)) {
                    YDB_LOG_ERROR("Audit login record exceeds the destination size limit",
                        {"maxRecordBytes", limited->MaxRecordBytes()}
                    );
                }
                continue;
            }
            if (!line) {
                line = build(time, parts);
            }
            if (!line->empty()) {
                backend->WriteData(TLogRecord(ELogPriority::TLOG_INFO, line->data(), line->size()));
            }
        } catch (const std::exception& e) {
            YDB_LOG_ERROR("WriteLog: unable to write audit log",
                {"error", e.what()}
            );
        }
    }
}

class TAuditLogActor final : public TActor<TAuditLogActor> {
private:
    const TAuditLogBackends LogBackends;

    static inline const std::unordered_map<TString, ui32> FieldsOrder =
    {
        // operation's kind
        {"component", 0},

        // subject
        {"subject", 1},
        {"remote_address", 2},
        {"sanitized_token", 3},
        {"masked_token", 4},

        // verb
        {"operation", 5},
        {"status", 6},
        {"detailed_status", 7},
        {"reason", 8},

        // object
        // (these fields are not required for all audit logs)
        {"cloud_id", 9},
        {"folder_id", 10},
        {"resource_id", 11},
        {"database", 12}

        // specific fields
        // ...
    };

public:
    TAuditLogActor(TAuditLogBackends&& logBackends)
        : TActor(&TThis::StateWork)
        , LogBackends(std::move(logBackends))
    {}

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::AUDIT_WRITER_ACTOR;
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
            hFunc(TEvAuditLog::TEvWriteAuditLog, HandleWriteAuditLog);
        default:
            HandleUnexpectedEvent(ev);
            break;
        }
    }

    void HandlePoisonPill(const TEvents::TEvPoisonPill::TPtr& ev, const TActorContext& ctx) {
        Y_UNUSED(ev);
        AUDIT_LOG_ENABLED.store(false);
        Die(ctx);
    }

    void EscapeNonUtf8LogParts(const TEvAuditLog::TEvWriteAuditLog::TPtr& ev) {
        NKikimr::NAudit::EscapeNonUtf8LogParts(ev->Get()->Parts);
    }

    void HandleWriteAuditLog(const TEvAuditLog::TEvWriteAuditLog::TPtr& ev) {
        EscapeNonUtf8LogParts(ev);
        auto sortedParts = ev->Get()->Parts;

        auto cmpToSort = [](const std::pair<TString, TString>& lhs, const std::pair<TString, TString>& rhs) {
            ui32 lhsOrder, rhsOrder;

            {
                auto it = FieldsOrder.find(lhs.first);
                lhsOrder = (it == FieldsOrder.end() ? FieldsOrder.size() : it->second);
            }

            {
                auto it = FieldsOrder.find(rhs.first);
                rhsOrder = (it == FieldsOrder.end() ? FieldsOrder.size() : it->second);
            }

            return std::make_pair(lhsOrder, lhs.first) < std::make_pair(rhsOrder, rhs.first);
        };

        std::sort(sortedParts.begin(), sortedParts.end(), cmpToSort);

        for (auto& logBackends : LogBackends) {
            const auto builderIndex = static_cast<size_t>(logBackends.first);
            const auto builder = builderIndex < AuditLogItemBuilders.size() && AuditLogItemBuilders[builderIndex] != nullptr
                ? AuditLogItemBuilders[builderIndex] : AuditLogItemBuilders[DefaultAuditLogItemBuilder];
            WriteLog(ev->Get()->Time, sortedParts, builder, logBackends.second);
        }
    }

    void HandleUnexpectedEvent(STFUNC_SIG) {
        YDB_LOG_WARN("TAuditLogActor: unhandled event type",
            {"evType", ev->GetTypeRewrite()},
            {"event", ev->GetTypeName()}
        );
    }
};

// Client interface implementation
//

std::atomic<bool> AUDIT_LOG_ENABLED = false;

void SendAuditLog(const NActors::TActorSystem* sys, TAuditLogParts&& parts)
{
    auto request = MakeHolder<TEvAuditLog::TEvWriteAuditLog>(Now(), std::move(parts));
    sys->Send(MakeAuditServiceID(), request.Release());
}

// Service interface implementation
//

std::unique_ptr<NActors::IActor> CreateAuditWriter(TAuditLogBackends&& logBackends)
{
    AUDIT_LOG_ENABLED.store(true);
    return std::make_unique<TAuditLogActor>(std::move(logBackends));
}

static void EscapeNonUtf8(TString& s) {
    if (!IsUtf(s)) {
        s = HexEncode(s);
    }
}

void EscapeNonUtf8LogParts(TAuditLogParts& parts) {
    for (auto& [k, v] : parts) {
        EscapeNonUtf8(k);
        EscapeNonUtf8(v);
    }
}

}    // namespace NKikimr::NAudit
