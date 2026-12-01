#pragma once

#include <yql/essentials/ast/yql_pos_handle.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <functional>
#include <memory>

namespace NKikimr::NKqp {

struct TFdwTableSize {
    ui64 Rows;
    ui64 Bytes;

    bool Fits(const TFdwTableSize& other) const {
        // Subtract the smaller value to avoid overflow at the upper end of ui64.
        const auto withinFactorTwo = [](ui64 a, ui64 b) {
            return a < b ? b - a <= a : a - b <= b;
        };
        return withinFactorTwo(Rows, other.Rows) && withinFactorTwo(Bytes, other.Bytes);
    }
};

struct TPoolPlanTemplate {
    TString Key;
    TString Graph;
    TVector<TFdwTableSize> Sizes;
    TVector<ui32> PositionAnchors;

    size_t ByteSize() const {
        return Key.size() + Graph.size() + Sizes.size() * sizeof(TFdwTableSize) + PositionAnchors.size() * sizeof(ui32);
    }
};

// One instance belongs to a compilation attempt and its retry.
struct TPoolPlanRequest {
    std::function<std::shared_ptr<const TPoolPlanTemplate>(const TString&, const TVector<TFdwTableSize>&)> Lookup;
    std::function<void(const TPoolPlanTemplate&)> Reject;
    TString Key;
    TVector<TString> Paths;
    TVector<NYql::TPositionHandle> SourcePositions;
    std::shared_ptr<const TPoolPlanTemplate> Candidate;
    std::shared_ptr<const TPoolPlanTemplate> Captured;
    bool Reused = false;
};

using TGetFdwPlanRequest = std::function<std::shared_ptr<TPoolPlanRequest>()>;

} // namespace NKikimr::NKqp
