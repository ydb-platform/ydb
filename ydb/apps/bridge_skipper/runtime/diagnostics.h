#pragma once

#include "commands.h"
#include <library/cpp/logger/backend.h>
#include <util/generic/ptr.h>
#include <util/datetime/base.h>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>

namespace NBridgeSkipper {

// Bounded process-local diagnostics, deliberately outside the per-tick snapshot.
class TDiagnosticStore {
public:
    explicit TDiagnosticStore(TString bootId, TString captureLevel = "info", size_t impactByteLimit = 32 * 1024 * 1024);

    void History(TString type, NJson::TJsonValue details, TInstant at);
    void Log(TString level, TString message, TInstant at);
    void Operation(TString id, NJson::TJsonValue value, bool inFlight, const NJson::TJsonValue* impact = nullptr);
    // Tail limits bound returned row copies; metadata always describes the
    // whole retained stream. Full API/export reads leave the limit unset.
    // tail_clipped describes omitted retained rows, separately from a lost
    // cursor or an initial read whose older stream records were pruned.
    NJson::TJsonValue ReadHistory(TStringBuf after = {}, std::optional<size_t> tailLimit = {}) const;
    NJson::TJsonValue ReadLogs(
        TStringBuf after = {},
        TStringBuf level = {},
        TStringBuf search = {},
        TStringBuf pile = {},
        std::optional<size_t> tailLimit = {}) const;
    std::optional<NJson::TJsonValue> ReadOperation(const TString& id, bool includeImpact = true) const;
    const TString& CaptureLevel() const;

private:
    struct TSearchText {
        explicit TSearchText(TString text);
        bool Contains(const TSearchText& pattern) const;

        TString Bytes;
        std::optional<TString> Unicode;
    };

    struct TLogRow {
        NJson::TJsonValue Value;
        TSearchText Search;
        TSearchText Pile;
    };

    static const NJson::TJsonValue& RowValue(const NJson::TJsonValue& row) {
        return row;
    }

    static const NJson::TJsonValue& RowValue(const TLogRow& row) {
        return row.Value;
    }

    template <class TRow, class TMatches>
    NJson::TJsonValue Read(
        const std::deque<TRow>& rows,
        ui64 produced,
        TStringBuf after,
        std::optional<size_t> tailLimit,
        TMatches matches) const;
    TString BootId;
    TString Level;
    mutable std::mutex Mutex;
    ui64 NextHistory = 0;
    ui64 NextLog = 0;
    std::deque<NJson::TJsonValue> HistoryRows;
    // Serializes log writers while they prepare search text outside Mutex.
    std::mutex LogWriteMutex;
    std::deque<TLogRow> LogRows;
    // A canonical report is retained once, until its last operation is evicted.
    using TImpactUses = std::map<TString, size_t>;
    struct TOperation {
        NJson::TJsonValue Details;
        std::optional<TImpactUses::iterator> Impact;
        bool ImpactOmitted = false;
        bool Completed = false;
    };
    void ReleaseImpact(TOperation& operation);
    const size_t ImpactByteLimit;
    size_t ImpactBytes = 0;
    TImpactUses ImpactUses;
    std::map<TString, TOperation> Operations;
    std::deque<TString> Completed;
};

class TTokenSource;

// Retain redacted diagnostics and tee the same bytes to the owned output sink.
TAutoPtr<TLogBackend> CreateCaptureBackend(
    std::shared_ptr<TDiagnosticStore> store,
    std::shared_ptr<const TTokenSource> tokens,
    TAutoPtr<TLogBackend> output);

} // namespace NBridgeSkipper
