#pragma once

#include <library/cpp/threading/future/fwd.h>

#include <util/digest/multi.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <cmath>
#include <functional>
#include <memory>

namespace NKikimr::NKqp {

class TFdwGenericPlanKey {
public:
    TFdwGenericPlanKey(const TString& queryContext, bool disablePgCompatibility, ui64 configGeneration, TString normalizedPlan)
        : Hash_(MultiHash(queryContext, disablePgCompatibility, configGeneration, normalizedPlan))
        , ConfigGeneration_(configGeneration)
        , QueryContext_(queryContext)
        , DisablePgCompatibility_(disablePgCompatibility)
        , NormalizedPlan_(std::move(normalizedPlan))
    {}

    bool operator==(const TFdwGenericPlanKey&) const = default;
    size_t ByteSize() const { return QueryContext_.size() + NormalizedPlan_.size(); }

    size_t GetHash() const noexcept { return Hash_; }

private:
    size_t Hash_;
    ui64 ConfigGeneration_;
    TString QueryContext_;
    bool DisablePgCompatibility_;
    TString NormalizedPlan_;
};

struct TFdwTableSize {
    ui64 Rows;
    ui64 Bytes;
    ui64 Shards = 0;
    TVector<double> ColumnEstimates = {};

    // Called after schema and statistic kinds match. CBO levels 0-2 skip this check.
    // At higher levels, row count, byte size, shard count and each corresponding column
    // estimate must be within a factor of two, inclusive. Zero matches only zero.
    // Column estimates must be finite and non-negative.
    bool Fits(const TFdwTableSize& other) const {
        const auto withinFactorTwo = [](ui64 a, ui64 b) {
            return a < b ? b - a <= a : a - b <= b;
        };
        if (!withinFactorTwo(Rows, other.Rows) || !withinFactorTwo(Bytes, other.Bytes)
            || !withinFactorTwo(Shards, other.Shards) || ColumnEstimates.size() != other.ColumnEstimates.size()) {
            return false;
        }
        for (size_t i = 0; i < ColumnEstimates.size(); ++i) {
            const double a = ColumnEstimates[i], b = other.ColumnEstimates[i];
            if (!std::isfinite(a) || !std::isfinite(b) || a < 0 || b < 0 || (a < b ? b - a > a : a - b > b)) {
                return false;
            }
        }
        return true;
    }
};

// The text-level part of a generic plan key: the optimizer choice and the query text below the
// bindings line. The same bytes are produced by the compiler and by the session actor.
inline TString MakeFdwTextKey(bool newRbo, TStringBuf logicalText) {
    TString key;
    key.reserve(logicalText.size() + 1);
    key.push_back(newRbo ? '1' : '0');
    key.append(logicalText);
    return key;
}

// A table of the plan that keeps its identity: every table the request did not bind.
struct TFdwFixedTable {
    TString Path; // canonical
    ui64 OwnerId = 0;
    ui64 TableId = 0;
    ui64 SchemaVersion = 0;
};

struct TFdwGenericPlan {
    // Full identity of the entry: TextKey plus the signatures of the bound and the fixed tables.
    TFdwGenericPlanKey Key;
    // The part of the key a request can compute from its text alone, before compilation.
    TFdwGenericPlanKey TextKey;
    // Schema signature of the bound tables in the order of their logical names.
    TString BoundSignature;
    TVector<TFdwFixedTable> FixedTables;
    TString Graph;
    TVector<TFdwTableSize> Sizes;
    // Serialized NKikimrKqp::TPreparedQuery with logical table references: the parameter descriptions
    // and the physical query, so that a session can bind it without the compiler.
    TString PreparedQuery;
    TString ExplainJson; // NewRBO emits its explain plan together with the physical graph.

    static constexpr size_t MaxBytes = 256 * 1024;

    size_t ByteSize() const {
        size_t bytes = Key.ByteSize() + TextKey.ByteSize() + BoundSignature.size() + Graph.size() + PreparedQuery.size()
            + ExplainJson.size() + Sizes.size() * sizeof(TFdwTableSize) + FixedTables.size() * sizeof(TFdwFixedTable);
        for (const auto& size : Sizes) {
            bytes += size.ColumnEstimates.size() * sizeof(double);
        }
        for (const auto& table : FixedTables) {
            bytes += table.Path.size();
        }
        return bytes;
    }
};

using TFdwPlanPtr = std::shared_ptr<const TFdwGenericPlan>;
using TFdwPlanFuture = NThreading::TFuture<TFdwPlanPtr>;

// One instance belongs to a compilation attempt and its retry.
struct TFdwPlanRequest {
    std::function<TFdwPlanFuture(const TFdwGenericPlanKey&, const TVector<TFdwTableSize>&)> Lookup;
    std::function<void(const TFdwGenericPlan&)> Reject;
    TString QueryContext;
    bool DisablePgCompatibility = false;
    ui64 ConfigGeneration = 0;
    // The query text without its first line, the one with the bindings. Shared by every request
    // that differs only in the bound tables.
    TString LogicalText;
    // Canonical paths of the tables of the query, logical names included, in operation order.
    TVector<TString> Paths;
    std::shared_ptr<const TFdwGenericPlan> Candidate;
    std::shared_ptr<TFdwGenericPlan> Captured; // mutable until the compile actor publishes it
    bool Reused = false;
};

} // namespace NKikimr::NKqp

template <>
struct THash<NKikimr::NKqp::TFdwGenericPlanKey> {
    size_t operator()(const NKikimr::NKqp::TFdwGenericPlanKey& key) const noexcept {
        return key.GetHash();
    }
};
