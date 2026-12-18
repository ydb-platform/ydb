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
class TGenericPlanKey {
    struct TData {
        size_t Hash;
        ui64 ConfigGeneration;
        TString QueryContext;
        bool DisablePgCompatibility;
        TString NormalizedPlan;

        bool operator==(const TData&) const = default;
    };

public:
    TGenericPlanKey(const TString& queryContext, bool disablePgCompatibility, ui64 configGeneration, TString normalizedPlan)
        : Data_(std::make_shared<const TData>(TData{
            MultiHash(queryContext, disablePgCompatibility, configGeneration, normalizedPlan),
            configGeneration, queryContext, disablePgCompatibility, std::move(normalizedPlan)}))
    {}

    bool operator==(const TGenericPlanKey& other) const {
        return Data_ == other.Data_ || *Data_ == *other.Data_;
    }

    size_t ByteSize() const { return Data_->QueryContext.size() + Data_->NormalizedPlan.size(); }
    size_t GetHash() const noexcept { return Data_->Hash; }

private:
    std::shared_ptr<const TData> Data_;
};

struct TGenericPlanTableStats {
    ui64 Rows;
    ui64 Bytes;
    ui64 Shards = 0;
    TVector<double> ColumnEstimates = {};

    static bool Compatible(const TVector<TGenericPlanTableStats>& a, const TVector<TGenericPlanTableStats>& b) {
        return std::ranges::equal(a, b, &TGenericPlanTableStats::Fits);
    }

    // Called after schema and statistic kinds match. CBO levels 0-2 skip this check.
    // At higher levels, row count, byte size, shard count and each corresponding column
    // estimate must be within a factor of two, inclusive. Zero matches only zero.
    // Column estimates must be finite and non-negative.
    bool Fits(const TGenericPlanTableStats& other) const {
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

// A reusable query plan for compatible temporary tables from a pool.
// The SQL names a logical slot such as __ydb_bind/0. Each request maps that slot to a physical
// table via PRAGMA ydb.TableBindings, e.g. /Root/_temp/_pool_17 on one execution and
// /Root/_temp/_pool_93 on the next.
//
// The cached graph uses TableSlot nodes for bound tables. The physical query stores their logical
// paths. On a cache hit, KQP binds a private copy of the plan to the current tables using their
// physical paths, IDs and schema versions. Fixed tables keep their original identities.
struct TGenericPlan {
    // Identity of the entry: the optimizer choice, the query text after the bindings pragma and the
    // signatures of the bound and the fixed tables.
    TGenericPlanKey Key;
    TString Graph;
    TVector<TGenericPlanTableStats> Sizes;
    TString PhysicalQuery; // Serialized TKqpPhyQuery with logical table references.
    TString ExplainJson; // NewRBO emits its explain plan together with the physical graph.

    static constexpr size_t MaxBytes = 256 * 1024;

    size_t ByteSize() const {
        size_t bytes = Key.ByteSize() + Graph.size() + PhysicalQuery.size() + ExplainJson.size() + Sizes.size() * sizeof(TGenericPlanTableStats);
        for (const auto& size : Sizes) {
            bytes += size.ColumnEstimates.size() * sizeof(double);
        }
        return bytes;
    }
};

using TGenericPlanPtr = std::shared_ptr<const TGenericPlan>;
using TGenericPlanFuture = NThreading::TFuture<TGenericPlanPtr>;

// Shared read-only across retries. A planner owns the mutable state of each attempt.
struct TGenericPlanSettings {
    std::function<TGenericPlanFuture(const TGenericPlanKey&, const TVector<TGenericPlanTableStats>&)> Lookup;
    std::function<void(const TGenericPlan&)> Reject;
    TString QueryContext;
    bool DisablePgCompatibility = false;
    ui64 ConfigGeneration = 0;
};

struct TGenericPlanResult {
    // Keep the exact candidate on failure so a retry can invalidate only the plan it tried.
    TGenericPlanPtr Reused;
    TGenericPlanPtr Captured;
    // The query declared table bindings, so its plan names the tables of this request.
    bool TableBindings = false;
};

} // namespace NKikimr::NKqp

template <>
struct THash<NKikimr::NKqp::TGenericPlanKey> {
    size_t operator()(const NKikimr::NKqp::TGenericPlanKey& key) const noexcept {
        return key.GetHash();
    }
};
