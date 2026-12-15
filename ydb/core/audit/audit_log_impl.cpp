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
#include <span>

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

static size_t FieldBytes(const TAuditLogParts& fields) {
    size_t size = 0;
    for (const auto& [key, value] : fields) {
        size += key.size() + value.size();
    }
    return size;
}

static void MarkTruncated(TAuditLogParts& fields, TStringBuf key) {
    if (fields.empty() || fields.back().first != "truncated_fields") {
        fields.emplace_back("truncated_fields", key);
    } else if (!fields.back().second.Contains(key)) {
        fields.back().second += ' ';
        fields.back().second += key;
    }
}

static bool Shorten(TAuditLogParts& fields, TStringBuf key, size_t length) {
    auto it = FindIf(fields, [key](const auto& field) { return field.first == key; });
    if (it == fields.end() || it->second.size() <= length || (length && it->second == "{none}")) {
        return false;
    }
    if (length) {
        it->second = TString(Utf8TruncateRobust(it->second, length));
    } else {
        fields.erase(it);
    }
    MarkTruncated(fields, key);
    return true;
}

// Select the longest UTF-8 prefix after escaping and applying any envelope.
static TString FitPrefix(TAuditLogParts& parts, TStringBuf key, const auto& tryFormat, size_t limit) {
    auto fields = parts;
    MarkTruncated(fields, key);
    auto it = FindIf(fields, [key](const auto& field) { return field.first == key; });
    if (it == fields.end() || it->second == "{none}" || it->second.empty()) {
        return {};
    }
    const TString value = std::move(it->second);
    it->second.clear();
    const auto base = tryFormat(fields);
    if (!base || base.size() >= limit) {
        return {};
    }
    size_t lo = 1;
    size_t hi = Min(value.size() - 1, limit - base.size());
    TString best;
    TString prefix;
    size_t n = hi;
    while (lo <= hi) {
        it->second = TString(Utf8TruncateRobust(value, n));
        if (it->second.empty()) {
            lo = n + 1;
        } else if (auto line = tryFormat(fields)) {
            best = std::move(line);
            prefix = it->second;
            lo = n + 1;
        } else {
            hi = n - 1;
        }
        n = (lo + hi) / 2;
    }
    if (best) {
        it->second = std::move(prefix);
        parts = std::move(fields);
    }
    return best;
}

// Compact the source fields before putting them in the queue. The session can
// repeat this step with a smaller, negotiated limit without retaining two lines.
static TString FormatLimitedLogin(TAuditLogParts& parts, const auto& encode, size_t limit) {
    const auto tryFormat = [&](const TAuditLogParts& fields) -> TString {
        if (FieldBytes(fields) > limit) {
            return {};
        }
        auto line = encode(fields);
        return line.size() <= limit ? std::move(line) : TString{};
    };
    if (auto line = tryFormat(parts)) {
        return line;
    }

    // Without an authenticated SID the attempted name is the only account
    // identifier. A diagnostic may contain another copy of that name.
    const bool authenticated = AnyOf(parts, [](const auto& field) {
        return field.first == "subject" && field.second && field.second != "{none}";
    });
    const TStringBuf identity = authenticated ? "subject" : "login_user";
    const bool partial = !parts.empty() && parts.back().first == "truncated_fields"
        && parts.back().second.Contains(identity);
    if (partial || !authenticated) {
        if (auto line = FitPrefix(parts, partial ? identity : "reason", tryFormat, limit)) {
            return line;
        }
    }

    struct TReduction {
        TStringBuf Key;
        size_t Bytes; // Zero omits the field.
        bool TryPrefix = false;
    };
    // First keep the full identity. Only after exhausting these options try
    // a prefix, starting with the most context and excluding duplicate names.
    static constexpr TReduction bySid[] = {
        {"sanitized_token", 64}, {"login_user", 64}, {"sanitized_token", 4}, {"login_user", 4},
        {"sanitized_token", 0}, {"login_user", 0, true}, {"database", 0, true},
        {"reason", 4, true}, {"remote_address", 0, true}, {"reason", 0, true},
    };
    static constexpr TReduction byName[] = {
        {"reason", 64, true}, {"reason", 4, true}, {"sanitized_token", 0},
        {"database", 0}, {"subject", 0, true}, {"remote_address", 0, true}, {"reason", 0, true},
    };
    using TReductions = std::span<const TReduction>;
    const auto reductions = authenticated ? TReductions(bySid) : TReductions(byName);
    for (bool allowPrefix : {false, true}) {
        if (partial && !allowPrefix) {
            continue;
        }
        auto fields = parts;
        for (const auto& step : reductions) {
            if (Shorten(fields, step.Key, step.Bytes)) {
                if (auto line = tryFormat(fields)) {
                    parts = std::move(fields);
                    return line;
                }
            }
            if (allowPrefix && step.TryPrefix) {
                if (auto line = FitPrefix(fields, identity, tryFormat, limit)) {
                    parts = std::move(fields);
                    return line;
                }
            }
        }
        if (allowPrefix && Shorten(fields, identity, 0)) {
            if (auto line = tryFormat(fields)) {
                parts = std::move(fields);
                return line;
            }
        }
    }
    return {};
}

static void WriteLimitedLogin(ILimitedAuditLogBackend& backend, TAuditLogItemBuilder build,
        TInstant time, TAuditLogParts parts) {
    const auto encode = [build, time, encoder = backend.MakePayloadEncoder()](const TAuditLogParts& fields) {
        return encoder(build(time, fields));
    };
    const size_t size = FormatLimitedLogin(parts, encode, backend.MaxRecordBytes()).size();
    if (!size) {
        // Account for rejected input without expanding an unbounded name.
        backend.WriteDeferred(FieldBytes(parts), {});
        return;
    }
    backend.WriteDeferred(size, [encode, size, fields = std::move(parts)](size_t limit) {
        if (size <= limit) {
            return encode(fields);
        }
        auto compact = fields;
        return FormatLimitedLogin(compact, encode, limit);
    });
}

static void WriteLog(TInstant time, const TAuditLogParts& parts, TAuditLogItemBuilder build,
        const TVector<THolder<TLogBackend>>& backends) {
    const bool login = (build == GetJsonLog || build == GetTxtLog || build == GetJsonLogCompatibleLog)
        && IsLoginOrLogout(parts);
    std::optional<TString> line;
    for (const auto& backend : backends) {
        try {
            auto* limited = login ? dynamic_cast<ILimitedAuditLogBackend*>(backend.Get()) : nullptr;
            if (limited && limited->MaxRecordBytes() != Max<size_t>()) {
                WriteLimitedLogin(*limited, build, time, parts);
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
