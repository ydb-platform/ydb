#pragma once

#include <yql/essentials/ast/yql_pos_handle.h>

#include <util/digest/multi.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <cmath>
#include <functional>
#include <memory>

namespace NKikimr::NKqp {

bool IsFdwTablePath(TStringBuf path);

// During compilation a pool table is named `<directory>/__fdw_slot_<N>`; N indexes TFdwPlanRequest::PoolNames.
constexpr TStringBuf FdwSlotPrefix = "__fdw_slot_";
TString FdwSlotName(size_t slot);
// Replaces every `__fdw_slot_<N>` in text with poolNames[N], wherever it stands: the template admits
// no such text of its own, so each occurrence came from a table name. Unknown N stays as it is.
TString ReplaceFdwSlots(TStringBuf text, const TVector<TString>& poolNames);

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

struct TFdwProgramPosition {
    ui32 Anchor;
    ui32 Row;
    ui32 Column;
    TString File;
};

struct TFdwGenericPlan {
    TFdwGenericPlanKey Key;
    TString Graph;
    TVector<TFdwTableSize> Sizes;
    TVector<ui32> PositionAnchors;
    TVector<TFdwProgramPosition> EmbeddedPositions;
    TString PhysicalQuery; // Serialized TKqpPhyQuery, with table references relative to the template.
    TString ExplainJson; // NewRBO emits its explain plan together with the physical graph.

    size_t ByteSize() const {
        size_t bytes = Key.ByteSize() + Graph.size() + PhysicalQuery.size() + ExplainJson.size() + Sizes.size() * sizeof(TFdwTableSize) + PositionAnchors.size() * sizeof(ui32);
        for (const auto& pos : EmbeddedPositions) {
            bytes += sizeof(pos) + pos.File.size();
        }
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
    ui64 ConfigGeneration = 0;
    TString Key;
    TVector<TString> Paths;
    // Original last path component of each slot in the query template.
    TVector<TString> PoolNames;
    TVector<NYql::TPositionHandle> SourcePositions;
    TVector<NYql::TPositionHandle> EmbeddedPositions;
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
