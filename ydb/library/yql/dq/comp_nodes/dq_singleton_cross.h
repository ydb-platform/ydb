#pragma once

#include <yql/essentials/minikql/computation/mkql_block_impl.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/public/udf/arrow/defs.h>

#include <arrow/array.h>
#include <arrow/compute/api.h>
#include <arrow/scalar.h>

namespace NKikimr::NMiniKQL::NSingletonCross {

using TValues = TVector<NUdf::TUnboxedValue>;
using TStatus = NUdf::EFetchStatus;

// Match only comparisons for which the Arrow kernel has the same numeric and
// NULL semantics. Filter drops NULLs, as does Coalesce(predicate, false).
struct TComparison {
    ui32 Probe;
    ui32 Build;
    bool Greater;
    std::optional<double> Scale;
};

inline TCallable* Binary(TRuntimeNode expr, TStringBuf name) {
    if (expr.IsImmediate()) {
        return nullptr;
    }
    auto* call = static_cast<TCallable*>(expr.GetNode());
    if (call->GetType()->GetName() == "Invoke" && call->GetInputsCount() == 3 &&
        TStringBuf(AS_VALUE(TDataLiteral, call->GetInput(0))->AsValue().AsStringRef()) == name) {
        return call;
    }
    return nullptr;
}

inline auto NumericType(TRuntimeNode arg) {
    TType* t = arg.GetStaticType();
    if (t->IsOptional()) {
        t = AS_TYPE(TOptionalType, t)->GetItemType();
    }
    return t->IsData() ? AS_TYPE(TDataType, t)->GetSchemeType() : 0;
}

inline std::optional<TComparison> Match(TCallable& join, ui32 offset, bool leftIsBuild) {
    const auto args = [&](ui32 i) { return AS_VALUE(TTupleLiteral, join.GetInput(offset + i)); };
    if (args(2)->GetValuesCount() || args(3)->GetValuesCount() || args(4)->GetValuesCount() != 1) {
        return {};
    }
    auto body = args(4)->GetValue(0);
    if (!body.IsImmediate()) {
        const auto* call = static_cast<TCallable*>(body.GetNode());
        if (call->GetType()->GetName() == "Coalesce" && call->GetInputsCount() == 2) {
            const auto def = call->GetInput(1);
            if (!def.IsImmediate() || !def.GetStaticType()->IsData() ||
                NumericType(def) != NUdf::TDataType<bool>::Id || AS_VALUE(TDataLiteral, def)->AsValue().Get<bool>()) {
                return {};
            }
            body = call->GetInput(0);
        }
    }
    auto* cmp = Binary(body, "Greater");
    bool greater = cmp != nullptr;
    if (!cmp) {
        cmp = Binary(body, "Less");
    }
    if (!cmp) {
        return {};
    }
    const auto index = [&](TRuntimeNode value, bool left) -> std::optional<ui32> {
        const auto* tuple = args(left ? 0 : 1);
        for (ui32 i = 0; i < tuple->GetValuesCount(); ++i) {
            if (tuple->GetValue(i).GetNode() == value.GetNode()) {
                return i;
            }
        }
        return {};
    };
    auto probe = cmp->GetInput(1);
    auto build = cmp->GetInput(2);
    if (!index(probe, !leftIsBuild)) {
        std::swap(probe, build);
        greater = !greater;
    }
    const auto type = NumericType(probe);
    if (type != NumericType(build) || (type != NUdf::TDataType<double>::Id &&
        type != NUdf::TDataType<ui64>::Id && type != NUdf::TDataType<i64>::Id)) {
        return {};
    }
    std::optional<double> scale;
    if (auto* mul = Binary(build, "Mul")) {
        auto literal = mul->GetInput(1);
        build = mul->GetInput(2);
        if (!literal.IsImmediate()) {
            std::swap(literal, build);
        }
        if (type != NUdf::TDataType<double>::Id || !literal.IsImmediate() || !literal.GetStaticType()->IsData() ||
            NumericType(literal) != type || NumericType(build) != type) {
            return {};
        }
        scale = AS_VALUE(TDataLiteral, literal)->AsValue().Get<double>();
    }
    auto p = index(probe, !leftIsBuild);
    auto b = index(build, leftIsBuild);
    if (!p || !b) {
        return {};
    }
    return TComparison{*p, *b, greater, scale};
}

// Inspect at most two nonempty build blocks. On fallback both are delivered
// to the regular join, in order, even when the stream yielded between them.
struct TInput {
    NUdf::TUnboxedValue Stream;
    std::span<NUdf::TUnboxedValue> Values;
    TValues First;
    unsigned Replay = 0;

    TStatus Fetch() {
        if (Replay) {
            --Replay;
            if (!First.empty()) {
                std::swap_ranges(First.begin(), First.end(), Values.begin());
                if (!Replay) {
                    First.clear();
                }
            }
            return TStatus::Ok;
        }
        return Stream.WideFetch(Values.data(), Values.size());
    }
};

inline arrow::Datum Scalar(const NUdf::TUnboxedValue& value) {
    const auto& d = TArrowBlock::From(value).GetDatum();
    return d.is_scalar() ? d : arrow::Datum(ARROW_RESULT(d.make_array()->GetScalar(0)));
}

} // namespace NKikimr::NMiniKQL::NSingletonCross
