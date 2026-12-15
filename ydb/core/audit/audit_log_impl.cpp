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

#include <initializer_list>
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
    // Keep literal backslashes in ordinary SIDs. A leading quote always starts
    // a JSON string, so extending a SID prefix never switches it back to plain text.
    return value.StartsWith('"') || value.Contains(", ") || AnyOf(value, NEscJ::IsControl);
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

// The default Unified Agent converter removes one trailing newline.
static size_t PayloadBytes(TStringBuf line) {
    return line.size() - line.EndsWith('\n');
}

static TString FormatLimitedLogin(const ILimitedAuditLogBackend& backend, TAuditLogItemBuilder build,
        TInstant time, const TAuditLogParts& parts, size_t limit) {
    TString smallest;
    const auto tryFormat = [&](const TAuditLogParts& fields, bool keepAlternative = true) -> TString {
        // Avoid expanding an unbounded submitted name that cannot fit even before escaping.
        size_t remaining = backend.MaxRecordBytes();
        for (const auto& [key, value] : fields) {
            if (value.size() > remaining) {
                return {};
            }
            remaining -= value.size();
        }
        auto line = backend.Prepare(build(time, fields));
        const auto size = PayloadBytes(line);
        if (size <= limit) {
            return line;
        }
        // If even the smallest alternative exceeds the framing estimate, the
        // actual sequence number and timestamp may still allow the receiver to accept it.
        if (keepAlternative && size <= backend.MaxRecordBytes() && (!smallest || size < PayloadBytes(smallest))) {
            smallest = std::move(line);
        }
        return {};
    };
    if (auto line = tryFormat(parts)) {
        return line;
    }

    const auto fitSubject = [&](TAuditLogParts fields, const TString& truncated) -> TString {
        fields.emplace_back("truncated_fields", truncated ? truncated + " subject" : "subject");
        auto it = FindIf(fields, [](const auto& field) { return field.first == "subject"; });
        if (it == fields.end() || it->second == "{none}" || it->second.empty()) {
            return {};
        }
        const TString sid = std::move(it->second);
        it->second.clear();
        // An unescaped prefix can use all remaining bytes. For quoted or
        // enveloped values measure the actual encoded size at UTF-8 boundaries.
        const auto base = tryFormat(fields, false);
        if (!base || PayloadBytes(base) >= limit) {
            return {};
        }
        size_t lo = 1;
        size_t hi = Min(sid.size() - 1, limit - PayloadBytes(base));
        TString best;
        size_t n = hi;
        while (lo <= hi) {
            it->second = TString(Utf8TruncateRobust(sid, n));
            if (it->second.empty()) {
                lo = n + 1;
            } else if (auto line = tryFormat(fields)) {
                best = std::move(line);
                lo = n + 1;
            } else {
                hi = n - 1;
            }
            n = (lo + hi) / 2;
        }
        return best;
    };

    // Preserve the full SID first. Both login_user and the token may repeat
    // it. Four bytes fit any UTF-8 character, zero means omit a marked field.
    for (const size_t preview : {64, 4, 0}) {
        TAuditLogParts shortened = parts;
        TString truncated;
        const auto reduce = [&](std::initializer_list<TStringBuf> keys) -> TString {
            for (const auto key : keys) {
                auto it = FindIf(shortened, [key](const auto& field) { return field.first == key; });
                if (it == shortened.end() || it->second.size() <= preview
                    || (preview && (it->second == "{none}" || key == "remote_address"))) {
                    continue;
                }
                if (preview) {
                    it->second = TString(Utf8TruncateRobust(it->second, preview));
                } else {
                    shortened.erase(it);
                }
                if (truncated) {
                    truncated += ' ';
                }
                truncated += key;
                shortened.emplace_back("truncated_fields", truncated);
                auto line = tryFormat(shortened);
                shortened.pop_back();
                if (line) {
                    return line;
                }
            }
            return {};
        };
        if (auto line = reduce({"sanitized_token", "login_user"})) {
            return line;
        }
        auto withoutDuplicates = preview ? TAuditLogParts{} : shortened;
        const auto duplicates = truncated;
        if (auto line = reduce({"database", "reason", "remote_address"})) {
            return line;
        }
        if (!preview) {
            if (auto line = fitSubject(std::move(withoutDuplicates), duplicates)) {
                return line;
            }
            if (auto line = fitSubject(shortened, truncated)) {
                return line;
            }
            if (auto line = reduce({"subject"})) {
                return line;
            }
        }
    }
    return smallest;
}

static bool WriteLimitedLogin(ILimitedAuditLogBackend& backend, TAuditLogItemBuilder build,
        TInstant time, const TAuditLogParts& parts) {
    const auto primary = FormatLimitedLogin(backend, build, time, parts, backend.MaxRecordBytes());
    if (!primary) {
        return false;
    }
    TString fallback;
    if (PayloadBytes(primary) > backend.FallbackRecordBytes()) {
        fallback = FormatLimitedLogin(backend, build, time, parts, backend.FallbackRecordBytes());
        if (PayloadBytes(fallback) >= PayloadBytes(primary)) {
            fallback.clear();
        }
    }
    backend.WritePrepared(primary, fallback);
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
