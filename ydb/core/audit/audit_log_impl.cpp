#include <util/charset/utf8.h>
#include <util/generic/algorithm.h>
#include <util/stream/length.h>
#include <util/stream/mem.h>
#include <util/stream/null.h>
#include <util/stream/str.h>
#include <util/string/hex.h>

#include <library/cpp/json/writer/json.h>
#include <library/cpp/logger/record.h>
#include <library/cpp/logger/backend.h>
#include <library/cpp/monlib/encode/varint.h>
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
#include <utility>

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

static void WriteJsonLog(IOutputStream& ss, TInstant time, const TAuditLogParts& parts, bool compatible) {
    if (!compatible) {
        ss << time << ": ";
    }
    NJsonWriter::TBuf json(compatible ? NJsonWriter::HEM_DONT_ESCAPE_HTML : NJsonWriter::HEM_UNSAFE, &ss);
    {
        auto obj = json.BeginObject();
        if (compatible) {
            obj.WriteKey("@timestamp").WriteString(time.ToString().data())
                .WriteKey("@log_type").WriteString("audit");
        }
        for (auto& [k, v] : parts) {
            obj.WriteKey(k).WriteString(v);
        }
        json.EndObject();
    }
    ss << Endl;
}

TString GetJsonLog(TInstant time, const TAuditLogParts& parts) {
    TStringStream ss;
    WriteJsonLog(ss, time, parts, false);
    return ss.Str();
}

TString GetJsonLogCompatibleLog(TInstant time, const TAuditLogParts& parts) {
    TStringStream ss;
    WriteJsonLog(ss, time, parts, true);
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

static size_t PlainTxtPrefix(TStringBuf value) {
    if (value.StartsWith('"')) {
        return 0;
    }
    for (size_t i = 0; i != value.size(); ++i) {
        if (NEscJ::IsControl(value[i]) || (i && value[i - 1] == ',' && value[i] == ' ')) {
            return i;
        }
    }
    return value.size();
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

static bool QuoteTxtLoginValue(TStringBuf key, TStringBuf value) {
    return (key == "subject" || key == "subject_preview" || key == "login_user" || key == "login_user_preview" || key == "reason")
        && PlainTxtPrefix(value) != value.size();
}

static void WriteTxtLog(IOutputStream& ss, TInstant time, const TAuditLogParts& parts) {
    const bool isLoginOrLogout = IsLoginOrLogout(parts);
    ss << time << ": ";
    for (auto it = parts.begin(); it != parts.end(); it++) {
        if (it != parts.begin())
            ss << ", ";
        ss << it->first << "=";
        if (isLoginOrLogout && QuoteTxtLoginValue(it->first, it->second)) {
            WriteQuotedTxtValue(ss, it->second);
        } else {
            ss << it->second;
        }
    }
    ss << Endl;
}

TString GetTxtLog(TInstant time, const TAuditLogParts& parts) {
    TStringStream ss;
    WriteTxtLog(ss, time, parts);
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
    } else if (fields.back().second != "..." && !fields.back().second.Contains(key)) {
        fields.back().second += ' ';
        fields.back().second += key;
    }
}

static size_t Utf8PrefixLength(TStringBuf value, size_t limit) {
    // EscapeNonUtf8LogParts has already validated the input. At most three
    // continuation bytes separate the cut from the start of the character.
    if (limit >= value.size()) {
        return value.size();
    }
    while (limit && IsUTF8ContinuationByte(value[limit])) {
        --limit;
    }
    return limit;
}

// A shortened name or SID can be a different account. Only a complete
// identity belongs in the canonical field, including after a second reduction.
static TStringBuf PreviewKey(TStringBuf key) {
    if (key == "subject") {
        return "subject_preview";
    }
    if (key == "login_user") {
        return "login_user_preview";
    }
    return key;
}

static auto FindLoginField(TAuditLogParts& fields, TStringBuf key) {
    return FindIf(fields, [key, preview = PreviewKey(key)](const auto& field) {
        return field.first == key || field.first == preview;
    });
}

static bool Shorten(TAuditLogParts& fields, TStringBuf key, size_t length) {
    auto it = FindLoginField(fields, key);
    if (it == fields.end() || it->second.size() <= length || (length && it->second == "{none}")) {
        return false;
    }
    if (length) {
        it->first = PreviewKey(key);
        it->second = it->second.substr(0, Utf8PrefixLength(it->second, length));
    } else {
        fields.erase(it);
    }
    MarkTruncated(fields, key);
    return true;
}

// The built-in writers emit complete UTF-8 runs. Count their bytes as sent
// or escaped inside the envelope's message string, without building either.
class TLoginSizeOutput final : public IOutputStream {
public:
    explicit TLoginSizeOutput(bool wrapped) {
        if (wrapped) {
            Json.emplace(NJsonWriter::HEM_UNSAFE, &Bytes);
            Initial = Json->State();
        }
    }

    size_t Size = 0;

private:
    void DoWrite(const void* buf, size_t len) override {
        if (!Json) {
            Size += len;
            return;
        }
        Json->Reset(Initial);
        const auto before = Bytes.Counter();
        Json->WriteString(TStringBuf(static_cast<const char*>(buf), len));
        Size += Bytes.Counter() - before - 2; // The envelope already contains the quotes.
    }

    TCountingOutput Bytes{&Cnull};
    std::optional<NJsonWriter::TBuf> Json;
    NJsonWriter::TBufState Initial{};
};

struct TLoginEncoder {
    TAuditLogItemBuilder Build;
    TInstant Time;
    ILimitedAuditLogBackend::TEnvelope Envelope;

    TString operator()(const TAuditLogParts& fields) const {
        auto line = Build(Time, fields);
        if (Envelope.Apply) {
            line = Envelope.Apply(line);
        }
        // Match the default Unified Agent record converter.
        if (line.EndsWith('\n')) {
            line.pop_back();
        }
        return line;
    }

    size_t Measure(const TAuditLogParts& fields, TStringBuf rendered = {}) const {
        TLoginSizeOutput out{bool(Envelope.Apply)};
        if (rendered) {
            out.Write(rendered);
        } else if (Build == GetTxtLog) {
            WriteTxtLog(out, Time, fields);
        } else {
            WriteJsonLog(out, Time, fields, Build == GetJsonLogCompatibleLog);
        }
        // The default converter strips only the outermost newline.
        return Envelope.Apply ? Envelope.Overhead + out.Size : out.Size - 1;
    }

    // Count just the changing value. Only a JSON envelope needs to see the
    // escaped bytes of the inner string. Its fixed part is already in the base.
    size_t ValueBytes(TStringBuf value, bool quoted) const {
        TLoginSizeOutput out{bool(Envelope.Apply)};
        if (Build == GetTxtLog) {
            if (quoted) {
                WriteQuotedTxtValue(out, value);
            } else {
                out.Write(value);
            }
        } else {
            const auto mode = Build == GetJsonLog ? NJsonWriter::HEM_UNSAFE : NJsonWriter::HEM_DONT_ESCAPE_HTML;
            NJsonWriter::TBuf(mode, &out).WriteString(value);
        }
        return out.Size;
    }

    size_t PrefixBytes(TStringBuf value, size_t budget, bool quoted) const {
        const auto frame = ValueBytes({}, quoted);
        // JSON fields are already quoted in the empty record. TXT fields
        // acquire their quotes only when the prefix needs escaping.
        if (quoted) {
            if (frame >= budget) {
                return 0;
            }
            budget -= frame;
        }
        size_t used = 0;
        size_t lo = 1;
        size_t hi = Min(value.size(), budget);
        size_t n = hi;
        while (lo <= hi) {
            // Each probe measures only the new suffix. Keep a preceding comma
            // in view in case a space completes a TXT field delimiter.
            const size_t end = Utf8PrefixLength(value, n);
            const size_t start = used && value[used - 1] == ',' ? used - 1 : used;
            const size_t cost = ValueBytes(value.SubStr(start, end - start), quoted) - frame - (used - start);
            if (cost <= budget) {
                budget -= cost;
                used = end;
                lo = n + 1;
            } else {
                hi = n - 1;
            }
            n = (lo + hi) / 2;
        }
        return used;
    }

    size_t PrefixBytes(TStringBuf value, size_t budget) const {
        // No supported encoding shrinks the input. Avoid scanning a long
        // name for a TXT delimiter past the receiver's byte limit.
        value = value.Head(Utf8PrefixLength(value, budget));
        if (Build != GetTxtLog) {
            return PrefixBytes(value, budget, false);
        }
        const size_t plain = PlainTxtPrefix(value);
        const size_t fit = PrefixBytes(value.Head(plain), budget, false);
        if (fit < plain || plain == value.size()) {
            return fit;
        }
        return Max(plain, PrefixBytes(value, budget, true));
    }
};

struct TLoginSize {
    const TLoginEncoder& Encoder;
    size_t Limit;
    // Each key denotes one field. Reductions only ever take prefixes, so the
    // pair (key, source length) identifies the same bytes across attempts.
    TMap<std::pair<TString, size_t>, size_t> LargeValues{};

    size_t Measure(const TAuditLogParts& fields) {
        if (FieldBytes(fields) > Limit) {
            return 0;
        }
        // Keep ordinary records on the direct path. For large fields count
        // their escaped bytes once and serialize only the remaining structure.
        size_t extra = 0;
        TAuditLogParts small;
        for (size_t i = 0; i < fields.size(); ++i) {
            const auto& [key, value] = fields[i];
            if (value.size() < 4096) {
                continue;
            }
            auto [it, inserted] = LargeValues.try_emplace(std::make_pair(key, value.size()), 0);
            if (inserted) {
                const bool quoted = Encoder.Build == GetTxtLog && QuoteTxtLoginValue(key, value);
                it->second = Encoder.ValueBytes(value, quoted) - Encoder.ValueBytes({}, false);
            }
            extra += it->second;
            if (extra > Limit) {
                return 0;
            }
            if (small.empty()) {
                small = fields;
            }
            small[i].second.clear();
        }
        const auto size = Encoder.Measure(small.empty() ? fields : small) + extra;
        return size <= Limit ? size : 0;
    }

    size_t FitWithMarker(TAuditLogParts& fields) {
        const auto bytes = Measure(fields);
        if (bytes || fields.empty() || fields.back().first != "truncated_fields" || fields.back().second == "...") {
            return bytes;
        }
        // Prefer useful event data to a list of the fields already omitted.
        auto detailed = std::exchange(fields.back().second, "...");
        if (const auto compact = Measure(fields)) {
            return compact;
        }
        fields.back().second = std::move(detailed);
        return 0;
    }

    size_t FitPrefix(TAuditLogParts& parts, TStringBuf key) {
        auto fields = parts;
        MarkTruncated(fields, key);
        auto it = FindLoginField(fields, key);
        if (it == fields.end() || it->second == "{none}" || it->second.empty()) {
            return 0;
        }
        it->first = PreviewKey(key);
        const TString value = std::move(it->second);
        it->second.clear();
        auto prefixBytes = [&] {
            const auto base = Measure(fields);
            return base && base < Limit ? Encoder.PrefixBytes(value, Limit - base) : 0;
        };
        auto n = prefixBytes();
        if (!n && (key == "login_user" || key == "subject") && fields.back().second != "...") {
            fields.back().second = "...";
            n = prefixBytes();
        }
        if (!n) {
            return 0;
        }
        it->second = value.substr(0, n);
        const auto size = Measure(fields);
        if (size) {
            parts = std::move(fields);
        }
        return size;
    }
};

enum class ELoginLimit { Queue, Receiver };

// Compact the source fields before putting them in the queue. The session can
// repeat this step with a smaller, negotiated limit without retaining two lines.
static size_t FitLogin(TAuditLogParts& parts, const TLoginEncoder& encode, size_t limit, ELoginLimit target) {
    TLoginSize size{encode, limit};
    if (const auto bytes = size.FitWithMarker(parts)) {
        return bytes;
    }

    // Without an authenticated SID the attempted name is the only account
    // identifier. A diagnostic may contain another copy of that name.
    const bool authenticated = AnyOf(parts, [](const auto& field) {
        return field.first == "subject_preview" || (field.first == "subject" && field.second && field.second != "{none}");
    });
    if (target == ELoginLimit::Queue && !authenticated && AnyOf(parts, [](const auto& field) {
            return field.first == "status" && field.second == "ERROR";
        })) {
        // An oversized failed LOGIN can repeat a client-supplied name in
        // the diagnostic. Bound its preview in the shared queue independently
        // of the transport limit. Records that fit were returned above.
        constexpr size_t MaxFailurePreviewBytes = 8 * 1024;
        size.Limit = Min(limit, MaxFailurePreviewBytes + encode.Envelope.Overhead);
    }
    const TStringBuf identity = authenticated ? "subject" : "login_user";
    const bool partial = AnyOf(parts, [preview = PreviewKey(identity)](const auto& field) { return field.first == preview; });
    if (partial || !authenticated) {
        if (const auto bytes = size.FitPrefix(parts, partial ? identity : "reason")) {
            return bytes;
        }
    }

    struct TReduction {
        TStringBuf Key;
        size_t Bytes; // Zero omits the field.
        bool TryPrefix = false;
    };
    // Keep the authenticated SID in full whenever possible. A token prefix
    // cannot be used to correlate records, so omit an oversized token.
    static constexpr TReduction bySid[] = {
        {"sanitized_token", 0}, {"login_user", 64}, {"login_user", 4}, {"login_user", 0, true},
        {"database", 0, true},
        {"reason", 4, true}, {"login_user_level", 0, true}, {"remote_address", 0, true},
        {"reason", 0, true}, {"detailed_status", 0, true},
    };
    // Keep subject={none} on failed attempts and anonymous Kafka successes.
    static constexpr TReduction byName[] = {
        {"reason", 64, true}, {"reason", 4, true}, {"sanitized_token", 0, true},
        {"database", 0, true}, {"login_user_level", 0}, {"reason", 0, true},
        {"remote_address", 0, true}, {"detailed_status", 0, true},
        {"login_user", 0},
    };
    using TReductions = std::span<const TReduction>;
    const auto reductions = authenticated ? TReductions(bySid) : TReductions(byName);
    auto reduce = [&](TAuditLogParts& fields, TStringBuf key, size_t length) -> size_t {
        if (!Shorten(fields, key, length)) {
            return 0;
        }
        const auto bytes = size.FitWithMarker(fields);
        if (bytes) {
            parts = std::move(fields);
        }
        return bytes;
    };
    // Keep the address with the identities before considering any previews.
    // A verified SID takes precedence if both identities cannot fit together.
    enum class EKeep { Both, Sid, Preview };
    for (const auto keep : {EKeep::Both, EKeep::Sid, EKeep::Preview}) {
        if ((partial && keep != EKeep::Preview) || (!authenticated && keep == EKeep::Sid)) {
            continue;
        }
        auto fields = parts;
        for (const auto& step : reductions) {
            if (keep == EKeep::Both && step.Key == "login_user") {
                continue;
            }
            if (step.Key == "remote_address") {
                auto withPeer = fields;
                if (!authenticated && keep == EKeep::Preview) {
                    if (const auto bytes = reduce(withPeer, "login_user", 0)) {
                        return bytes;
                    }
                }
                if (const auto bytes = reduce(withPeer, "reason", 0)) {
                    return bytes;
                }
                if (const auto bytes = reduce(withPeer, "detailed_status", 0)) {
                    return bytes;
                }
                if (keep == EKeep::Both) {
                    break;
                }
            }
            if (const auto bytes = reduce(fields, step.Key, step.Bytes)) {
                return bytes;
            }
            if (keep == EKeep::Preview && step.TryPrefix) {
                if (const auto bytes = size.FitPrefix(fields, identity)) {
                    parts = std::move(fields);
                    return bytes;
                }
            }
        }
        if (keep == EKeep::Preview && authenticated) {
            if (const auto bytes = reduce(fields, identity, 0)) {
                return bytes;
            }
        }
    }
    return 0;
}

// Keep a single buffer per queued record. Length prefixes preserve field
// order, embedded zeroes and arbitrary values without escaping them twice.
static TString PackLogin(TInstant time, const TAuditLogParts& fields, size_t size) {
    TString buffer;
    TStringOutput out(buffer);
    out.Reserve(FieldBytes(fields) + 2 * fields.size() + NMonitoring::MAX_VAR_UINT64_SIZE);
    NMonitoring::WriteVarUInt64(&out, time.MicroSeconds());
    for (const auto& [key, value] : fields) {
        NMonitoring::WriteVarUInt64(&out, key.size());
        out.Write(key);
        NMonitoring::WriteVarUInt64(&out, value.size());
        out.Write(value);
    }
    // Long length prefixes can cause the string to grow past the queue budget.
    if (buffer.capacity() > size) {
        return TString(buffer.data(), buffer.size());
    }
    return buffer;
}

static TString FormatLogin(TAuditLogItemBuilder build, const ILimitedAuditLogBackend::TEnvelope& envelope,
        TStringBuf source, size_t size, size_t limit) {
    TMemoryInput in(source);
    const TLoginEncoder encode{build, TInstant::MicroSeconds(NMonitoring::ReadVarUInt64(&in)), envelope};
    TAuditLogParts fields;
    while (in.Avail()) {
        auto& field = fields.emplace_back();
        for (auto* part : {&field.first, &field.second}) {
            const auto length = NMonitoring::ReadVarUInt64(&in);
            if (length > in.Avail()) {
                return {};
            }
            part->assign(in.Buf(), length);
            in.Skip(length);
        }
    }
    if (size > limit && !FitLogin(fields, encode, limit, ELoginLimit::Receiver)) {
        return {};
    }
    return encode(fields);
}

void ILimitedAuditLogBackend::WriteLogin(TAuditLogItemBuilder build, TInstant time,
        TAuditLogParts parts, TStringBuf rendered) {
    const TLoginEncoder encode{build, time, GetJsonEnvelope()};
    const auto limit = MaxRecordBytes();
    const auto renderedBytes = rendered && rendered.size() - 1 <= limit ? encode.Measure(parts, rendered) : 0;
    const size_t size = renderedBytes && renderedBytes <= limit
        ? renderedBytes : FitLogin(parts, encode, limit, ELoginLimit::Queue);
    if (!size) {
        // Account for rejected input without expanding an unbounded name.
        WriteDeferred(FieldBytes(parts), {}, {});
        return;
    }
    if (!LoginFormatter) {
        LoginFormatter = std::make_shared<const TFormatter>(
            [build, envelope = encode.Envelope](TStringBuf source, size_t size, size_t limit) {
                return FormatLogin(build, envelope, source, size, limit);
            });
    }
    WriteDeferred(size, PackLogin(time, parts, size), LoginFormatter);
}

static void WriteLog(TInstant time, const TAuditLogParts& parts, TAuditLogItemBuilder build,
        const TVector<THolder<TLogBackend>>& backends) {
    const bool login = (build == GetJsonLog || build == GetTxtLog || build == GetJsonLogCompatibleLog)
        && IsLoginOrLogout(parts);
    std::optional<TString> line;
    for (const auto& backend : backends) {
        try {
            auto* limited = login ? dynamic_cast<ILimitedAuditLogBackend*>(backend.Get()) : nullptr;
            const bool deferred = limited && limited->MaxRecordBytes() != Max<size_t>();
            // A file or stderr sink needs the full line in the same format.
            if (!line && (!deferred || backends.size() > 1)) {
                line = build(time, parts);
            }
            if (deferred) {
                limited->WriteLogin(build, time, parts, line ? TStringBuf(*line) : TStringBuf());
                continue;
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
