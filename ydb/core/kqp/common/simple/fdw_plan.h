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

struct TFdwGenericPlan {
    // Identity of the entry: the optimizer choice, the query text below the bindings line and the
    // signatures of the bound and the fixed tables.
    TFdwGenericPlanKey Key;
    TString Graph;
    TVector<TFdwTableSize> Sizes;
    TString PhysicalQuery; // Serialized TKqpPhyQuery with logical table references.
    TString ExplainJson; // NewRBO emits its explain plan together with the physical graph.

    static constexpr size_t MaxBytes = 256 * 1024;

    size_t ByteSize() const {
        size_t bytes = Key.ByteSize() + Graph.size() + PhysicalQuery.size() + ExplainJson.size() + Sizes.size() * sizeof(TFdwTableSize);
        for (const auto& size : Sizes) {
            bytes += size.ColumnEstimates.size() * sizeof(double);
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
    std::shared_ptr<const TFdwGenericPlan> Captured;
    bool Reused = false;
};

} // namespace NKikimr::NKqp

template <>
struct THash<NKikimr::NKqp::TFdwGenericPlanKey> {
    size_t operator()(const NKikimr::NKqp::TFdwGenericPlanKey& key) const noexcept {
        return key.GetHash();
    }
};
