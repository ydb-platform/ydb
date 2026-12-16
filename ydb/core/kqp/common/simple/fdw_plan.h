#pragma once

#include <library/cpp/threading/future/fwd.h>

#include <util/digest/multi.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <algorithm>
#include <cmath>
#include <functional>
#include <memory>

namespace NKikimr::NKqp {

// The query cache also holds short UIDs. Keep its key small and share the immutable
// signature between the plan, the LRU and the in-flight compilation.
class TFdwGenericPlanKey {
    struct TData {
        size_t Hash;
        ui64 ConfigGeneration;
        TString QueryContext;
        bool DisablePgCompatibility;
        TString NormalizedPlan;

        bool operator==(const TData&) const = default;
    };

public:
    TFdwGenericPlanKey(const TString& queryContext, bool disablePgCompatibility, ui64 configGeneration, TString normalizedPlan)
        : Data_(std::make_shared<const TData>(TData{
            MultiHash(queryContext, disablePgCompatibility, configGeneration, normalizedPlan),
            configGeneration, queryContext, disablePgCompatibility, std::move(normalizedPlan)}))
    {}

    bool operator==(const TFdwGenericPlanKey& other) const {
        return Data_ == other.Data_ || *Data_ == *other.Data_;
    }

    size_t ByteSize() const { return Data_->QueryContext.size() + Data_->NormalizedPlan.size(); }
    size_t GetHash() const noexcept { return Data_->Hash; }

private:
    std::shared_ptr<const TData> Data_;
};

struct TFdwTableSize {
    ui64 Rows;
    ui64 Bytes;
    ui64 Shards = 0;
    TVector<double> ColumnEstimates = {};

    static bool Compatible(const TVector<TFdwTableSize>& a, const TVector<TFdwTableSize>& b) {
        return std::ranges::equal(a, b, &TFdwTableSize::Fits);
    }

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
