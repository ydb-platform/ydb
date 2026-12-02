#pragma once

#include <yql/essentials/ast/yql_pos_handle.h>

#include <util/digest/multi.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <cmath>
#include <functional>
#include <memory>

namespace NKikimr::NKqp {

class TFdwGenericPlanKey {
public:
    TFdwGenericPlanKey(const TString& queryContext, bool disablePgCompatibility, TString normalizedPlan)
        : Hash_(MultiHash(queryContext, disablePgCompatibility, normalizedPlan))
        , QueryContext_(queryContext)
        , DisablePgCompatibility_(disablePgCompatibility)
        , NormalizedPlan_(std::move(normalizedPlan))
    {}

    bool operator==(const TFdwGenericPlanKey&) const = default;
    size_t ByteSize() const { return QueryContext_.size() + NormalizedPlan_.size(); }

    struct THasher {
        size_t operator()(const TFdwGenericPlanKey& key) const { return key.Hash_; }
    };

private:
    size_t Hash_;
    TString QueryContext_;
    bool DisablePgCompatibility_;
    TString NormalizedPlan_;
};

struct TFdwTableSize {
    ui64 Rows;
    ui64 Bytes;
    ui64 Shards = 0;
    TVector<double> ColumnEstimates = {};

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
    TFdwGenericPlanKey Key;
    TString Graph;
    TVector<TFdwTableSize> Sizes;
    TVector<ui32> PositionAnchors;

    size_t ByteSize() const {
        size_t bytes = Key.ByteSize() + Graph.size() + Sizes.size() * sizeof(TFdwTableSize) + PositionAnchors.size() * sizeof(ui32);
        for (const auto& size : Sizes) {
            bytes += size.ColumnEstimates.size() * sizeof(double);
        }
        return bytes;
    }
};

// One instance belongs to a compilation attempt and its retry.
struct TFdwPlanRequest {
    std::function<std::shared_ptr<const TFdwGenericPlan>(const TFdwGenericPlanKey&, const TVector<TFdwTableSize>&)> Lookup;
    std::function<void(const TFdwGenericPlan&)> Reject;
    TString QueryContext;
    bool DisablePgCompatibility = false;
    TString Key;
    TVector<TString> Paths;
    TVector<NYql::TPositionHandle> SourcePositions;
    std::shared_ptr<const TFdwGenericPlan> Candidate;
    std::shared_ptr<const TFdwGenericPlan> Captured;
    bool Reused = false;
};

using TGetFdwPlanRequest = std::function<std::shared_ptr<TFdwPlanRequest>()>;

} // namespace NKikimr::NKqp
