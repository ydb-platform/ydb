#include "diagnostics.h"
#include "ydb_clients.h"

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/logger/record.h>
#include <util/charset/utf8.h>
#include <util/string/cast.h>

#include <algorithm>
#include <limits>
#include <vector>

namespace NBridgeSkipper {
namespace {

class TCaptureBackend final : public TLogBackend {
public:
    TCaptureBackend(std::shared_ptr<TDiagnosticStore> store, std::shared_ptr<const TTokenSource> tokens, TAutoPtr<TLogBackend> output)
        : Store(std::move(store))
        , Redactor(std::move(tokens))
        , Output(std::move(output)) {
    }

    void WriteData(const TLogRecord& record) override {
        // SDK issue strings have already been redacted at decode. Redact again
        // before retaining diagnostics, then tee exactly those bytes to the output.
        const auto text = Redactor.Redact(TStringBuf(record.Data, record.Len), std::numeric_limits<size_t>::max());
        NJson::TJsonValue json;
        TString level = "info";
        if (NJson::ReadJsonTree(text, &json) && json["priority"].IsString()) {
            level = json["priority"].GetString();
            level.to_lower();
            if (level == "warning") {
                level = "warn";
            }
            if (level == "crit" || level == "alert" || level == "emerg") {
                level = "fatal";
            }
        }
        TInstant eventAt = TInstant::Now();
        if (json["microseconds"].IsUInteger()) {
            eventAt = TInstant::MicroSeconds(json["microseconds"].GetUInteger());
        }
        constexpr size_t MaxRetainedBytes = 4096;
        const TStringBuf retained = text.size() > MaxRetainedBytes
            ? Utf8TruncateRobust(text, MaxRetainedBytes)
            : TStringBuf(text);
        Store->Log(level, TString(retained), eventAt);
        Output->WriteData(TLogRecord(record.Priority, text.data(), text.size(), record.MetaFlags));
    }

    void ReopenLog() override {
        Output->ReopenLog();
    }

private:
    std::shared_ptr<TDiagnosticStore> Store;
    TRedactor Redactor;
    TAutoPtr<TLogBackend> Output;
};

int Rank(TStringBuf level) {
    if (level == "trace") {
        return 0;
    }
    if (level == "debug") {
        return 1;
    }
    if (level == "info") {
        return 2;
    }
    if (level == "warn") {
        return 3;
    }
    if (level == "error") {
        return 4;
    }
    if (level == "fatal") {
        return 5;
    }
    return 2;
}

TString LogSummary(const TString& message) {
    NJson::TJsonValue structured;
    if (!NJson::ReadJsonTree(message, &structured) || !structured.IsMap() || !structured["message"].IsString()) {
        return message;
    }
    TString summary;
    for (const TStringBuf key : {"component", "event", "message"}) {
        const auto& part = structured[TString(key)];
        if (part.IsString() && !part.GetString().empty()) {
            if (!summary.empty()) {
                summary += " · ";
            }
            summary += part.GetString();
        }
    }
    if (structured["event"].GetString() == "mutation_outcome" && structured["status"].GetString() != "SUCCESS") {
        summary += " · " + structured["status"].GetString();
        if (!structured["issues"].GetString().empty()) {
            summary += ": " + structured["issues"].GetString();
        }
    }
    return summary;
}

TString HistoryOriginLabel(TStringBuf origin) {
    if (origin == "baseline") {
        return "Baseline";
    }
    if (origin == "inferred") {
        return "Inferred";
    }
    if (origin == "manual") {
        return "Manual";
    }
    if (origin == "auto") {
        return "Auto";
    }
    if (origin == "operator") {
        return "Operator";
    }
    if (origin == "skipper") {
        return "Skipper";
    }
    return "External/unknown";
}

TString HistorySummary(const NJson::TJsonValue& row) {
    TString summary;
    const auto& type = row["type"].GetString();
    if (row["message"].IsString()) {
        summary = row["message"].GetString();
    } else if (row["reason"].IsString()) {
        summary = row["reason"].GetString();
    } else if (type == "mode") {
        summary = "Mode " + row["mode"].GetString();
    } else if (type == "operation_sent") {
        summary = "Requested " + (row["kind"].IsString() ? row["kind"].GetString() : TString("operation"));
    } else if (type == "operation_outcome") {
        summary = row["outcome"].IsString() ? row["outcome"].GetString() : TString("Request outcome");
        if (!row["issues"].GetString().empty() && row["outcome"].GetString() != "SUCCESS") {
            summary += " · " + row["issues"].GetString();
        }
    } else if (type == "view") {
        summary = "Observed state";
    } else {
        summary = type.empty() ? TString("Event") : type;
    }
    if (row["coverage_gap"].GetBoolean()) {
        summary += " · " + (row["coverage_gap_text"].IsString() ? row["coverage_gap_text"].GetString()
            : TString("Coverage gap; intermediate events were not observed."));
    }
    return summary;
}

} // namespace


TAutoPtr<TLogBackend> CreateCaptureBackend(
    std::shared_ptr<TDiagnosticStore> store,
    std::shared_ptr<const TTokenSource> tokens,
    TAutoPtr<TLogBackend> output)
{
    return new TCaptureBackend(std::move(store), std::move(tokens), std::move(output));
}

TDiagnosticStore::TDiagnosticStore(TString bootId, TString captureLevel, size_t impactByteLimit)
    : BootId(std::move(bootId))
    , Level(std::move(captureLevel))
    , ImpactByteLimit(impactByteLimit) {
}

void TDiagnosticStore::History(TString type, NJson::TJsonValue details, TInstant at) {
    details["type"] = std::move(type);
    details["at"] = at.ToString();
    if (!details["origin"].IsString()) {
        if (details["type"].GetString() == "mode") {
            details["origin"] = "operator";
        } else if (details["type"].GetString() == "decision") {
            details["origin"] = "skipper";
        }
    }
    details["origin_label"] = HistoryOriginLabel(details["origin"].GetString());
    details["summary"] = HistorySummary(details);
    std::lock_guard lock(Mutex);
    details["cursor"] = BootId + ":" + ::ToString(++NextHistory);
    HistoryRows.push_back(std::move(details));
    if (HistoryRows.size() > 1000) {
        HistoryRows.pop_front();
    }
}

TDiagnosticStore::TSearchText::TSearchText(TString text)
    : Bytes(text)
{
    Bytes.to_lower();
    switch (UTF8Detect<StrictUTF8::Yes>(TStringBuf(text))) {
        case UTF8:
            Unicode = ToLowerUTF8(text);
            if (*Unicode == Bytes) {
                Unicode = Bytes;
            }
            break;
        case ASCII:
            Unicode = Bytes;
            break;
        case NotUTF8:
            break;
    }
}

bool TDiagnosticStore::TSearchText::Contains(const TSearchText& pattern) const {
    // Preserve the byte-based comparison if either operand is malformed.
    if (Unicode && pattern.Unicode) {
        return Unicode->Contains(*pattern.Unicode);
    }
    return Bytes.Contains(pattern.Bytes);
}

void TDiagnosticStore::Log(TString level, TString message, TInstant at) {
    NJson::TJsonValue row(NJson::JSON_MAP);
    row["level"] = std::move(level);
    row["summary"] = LogSummary(message);
    row["message"] = std::move(message);
    row["at"] = at.ToString();
    TSearchText pile(row["message"].GetString());
    std::lock_guard writerLock(LogWriteMutex);
    // Every writer takes both locks, so the next cursor is stable while preparing the row.
    row["cursor"] = BootId + ":" + ::ToString(NextLog + 1);
    TSearchText search(NJson::WriteJson(row, false, true));
    std::lock_guard lock(Mutex);
    LogRows.push_back({std::move(row), std::move(search), std::move(pile)});
    ++NextLog;
    if (LogRows.size() > 5000) {
        LogRows.pop_front();
    }
}

void TDiagnosticStore::ReleaseImpact(TOperation& operation) {
    if (operation.Impact) {
        const auto it = *operation.Impact;
        if (--it->second == 0) {
            ImpactBytes -= it->first.size();
            ImpactUses.erase(it);
        }
        operation.Impact.reset();
    }
}

void TDiagnosticStore::Operation(TString id, NJson::TJsonValue value, bool inFlight, const NJson::TJsonValue* impact) {
    auto serialized = impact ? NJson::WriteJson(*impact, false, true) : TString();
    value["operation_id"] = id;
    std::lock_guard lock(Mutex);
    auto& operation = Operations[id];
    operation.Details = std::move(value);
    if (impact) {
        ReleaseImpact(operation);
        auto it = ImpactUses.find(serialized);
        if (it == ImpactUses.end() && serialized.size() <= ImpactByteLimit - ImpactBytes) {
            it = ImpactUses.try_emplace(std::move(serialized), 0).first;
            ImpactBytes += it->first.size();
        }
        operation.ImpactOmitted = it == ImpactUses.end();
        if (!operation.ImpactOmitted) {
            ++it->second;
            operation.Impact = it;
        }
    }
    if (!inFlight && !operation.Completed) {
        operation.Completed = true;
        Completed.push_back(std::move(id));
        if (Completed.size() > 1000) {
            auto oldest = Operations.find(Completed.front());
            ReleaseImpact(oldest->second);
            Operations.erase(oldest);
            Completed.pop_front();
        }
    }
}

template <class TRow, class TMatches>
NJson::TJsonValue TDiagnosticStore::Read(
    const std::deque<TRow>& rows,
    ui64 produced,
    TStringBuf after,
    std::optional<size_t> tailLimit,
    TMatches matches) const
{
    NJson::TJsonValue result(NJson::JSON_MAP);
    result["boot_id"] = BootId;
    // Counts describe the whole current-boot retained stream before filtering.
    result["retained_count"] = static_cast<ui64>(rows.size());
    result["total_count"] = produced;
    result["dropped_count"] = produced - rows.size();
    result["oldest_at"] = rows.empty() ? NJson::TJsonValue() : RowValue(rows.front())["at"];
    result["newest_at"] = rows.empty() ? NJson::TJsonValue() : RowValue(rows.back())["at"];
    result["rows"] = NJson::TJsonValue(NJson::JSON_ARRAY);
    bool found = after.empty();
    size_t first = 0;
    if (!after.empty()) {
        for (size_t i = 0; i < rows.size(); ++i) {
            if (RowValue(rows[i])["cursor"].GetString() == after) {
                found = true;
                first = i + 1;
                break;
            }
        }
    }
    const bool gap = !found || (after.empty() && produced > rows.size());
    bool tailClipped = false;
    const size_t limit = tailLimit.value_or(rows.size());
    std::vector<const NJson::TJsonValue*> selected;
    selected.reserve(std::min(limit, rows.size()));
    // Select pointers before copying: state excerpts never materialize the full
    // captured ring. One additional match detects omitted cursor coverage.
    for (size_t i = rows.size(); i > first; --i) {
        const auto& row = rows[i - 1];
        if (matches(row)) {
            if (selected.size() == limit) {
                tailClipped = true;
                break;
            }
            selected.push_back(&RowValue(row));
        }
    }
    for (auto it = selected.rbegin(); it != selected.rend(); ++it) {
        result["rows"].AppendValue(**it);
    }
    result["coverage_gap"] = gap;
    result["tail_clipped"] = tailClipped;
    result["next_cursor"] = rows.empty() ? TString(after) : RowValue(rows.back())["cursor"].GetString();
    return result;
}

NJson::TJsonValue TDiagnosticStore::ReadHistory(TStringBuf after, std::optional<size_t> tailLimit) const {
    std::lock_guard lock(Mutex);
    return Read(HistoryRows, NextHistory, after, tailLimit, [](const auto&) { return true; });
}

NJson::TJsonValue TDiagnosticStore::ReadLogs(
    TStringBuf after,
    TStringBuf level,
    TStringBuf search,
    TStringBuf pile,
    std::optional<size_t> tailLimit) const
{
    const TSearchText searchPattern{TString(search)};
    const TSearchText pilePattern{TString(pile)};
    const int minimumRank = Rank(level);
    std::lock_guard lock(Mutex);
    auto result = Read(LogRows, NextLog, after, tailLimit, [&](const TLogRow& row) {
        return (level.empty() || Rank(row.Value["level"].GetString()) >= minimumRank)
            && (search.empty() || row.Search.Contains(searchPattern))
            && (pile.empty() || row.Pile.Contains(pilePattern));
    });
    result["capture_level"] = Level;
    result["debug_available"] = Level == "debug" || Level == "trace";
    return result;
}

std::optional<NJson::TJsonValue> TDiagnosticStore::ReadOperation(const TString& id, bool includeImpact) const {
    NJson::TJsonValue details;
    TString report;
    {
        std::lock_guard lock(Mutex);
        const auto it = Operations.find(id);
        if (it == Operations.end()) {
            return {};
        }
        details = it->second.Details;
        if (it->second.ImpactOmitted) {
            details["database_impact_omitted"] = true;
        }
        if (includeImpact && it->second.Impact) {
            report = (*it->second.Impact)->first;
        }
    }
    if (!report.empty()) {
        NJson::ReadJsonTree(report, &details["database_impact"], true);
    }
    return details;
}

const TString& TDiagnosticStore::CaptureLevel() const {
    return Level;
}

} // namespace NBridgeSkipper
