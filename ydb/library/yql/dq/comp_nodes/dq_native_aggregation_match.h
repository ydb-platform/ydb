#pragma once

namespace NKikimr::NMiniKQL {

template <typename TGraph>
bool UnpackNativeIfPresent(typename TGraph::TNode& value, typename TGraph::TNode& input) {
    if (!TGraph::IfPresent(value, input) || !TGraph::Nothing(TGraph::Absent(value)) || !TGraph::Just(TGraph::Present(value))) {
        return false;
    }
    input = TGraph::Argument(value);
    value = TGraph::OptionalItem(TGraph::Present(value));
    return true;
}

template <typename TGraph>
bool MatchNativeSum(typename TGraph::TNode first, typename TGraph::TNode initInput, typename TGraph::TNode next,
    typename TGraph::TNode updateInput, typename TGraph::TNode state, bool optional) {
    using TNode = typename TGraph::TNode;
    const auto operand = [&](TNode value, TNode input) {
        const bool unpacked = optional && UnpackNativeIfPresent<TGraph>(value, input);
        return TGraph::SumOperand(value, input, state, unpacked);
    };
    if (!operand(first, initInput) || !TGraph::SumAdd(next)) {
        return false;
    }
    const auto left = TGraph::Child(next, 0);
    const auto right = TGraph::Child(next, 1);
    return (TGraph::Same(left, state) && operand(right, updateInput)) || (TGraph::Same(right, state) && operand(left, updateInput));
}

template <typename TGraph>
struct TNativeAvgMatcher {
    using TNode = typename TGraph::TNode;

    static bool Init(TNode value, TNode input, bool merge, bool optional) {
        if (merge) {
            return TGraph::Same(value, input);
        }
        if (optional && !UnpackNativeIfPresent<TGraph>(value, input)) {
            return false;
        }
        return TGraph::Tuple(value) && TGraph::AvgOperand(TGraph::Element(value, 0), input) &&
            TGraph::One(TGraph::Element(value, 1));
    }

    static bool UpdatePair(TNode value, TNode state, TNode input, bool merge) {
        if (!TGraph::Tuple(value)) {
            return false;
        }
        const auto sum = TGraph::Element(value, 0);
        const auto count = TGraph::Element(value, 1);
        if (!TGraph::SumAdd(sum) || !TGraph::Nth(TGraph::Child(sum, 0), state, 0)) {
            return false;
        }
        if (merge) {
            return TGraph::AvgNth(TGraph::Child(sum, 1), input) &&
                TGraph::Call(count, "AggrAdd", 2) && TGraph::Nth(TGraph::Child(count, 0), state, 1) &&
                TGraph::Nth(TGraph::Child(count, 1), input, 1);
        }
        return TGraph::AvgOperand(TGraph::Child(sum, 1), input) && TGraph::Call(count, "Inc", 1) &&
            TGraph::Nth(TGraph::Child(count, 0), state, 1);
    }

    static bool Update(TNode value, TNode state, TNode input, bool merge, bool optional) {
        if (!optional) {
            return UpdatePair(value, state, input, merge);
        }
        if (!TGraph::IfPresent(value, state) || !Init(TGraph::Absent(value), input, merge, true)) {
            return false;
        }
        state = TGraph::Argument(value);
        value = TGraph::Present(value);
        if (!TGraph::IfPresent(value, input) || !TGraph::Just(TGraph::Absent(value)) ||
            !TGraph::Same(TGraph::OptionalItem(TGraph::Absent(value)), state)) {
            return false;
        }
        input = TGraph::Argument(value);
        value = TGraph::Present(value);
        return TGraph::Just(value) && UpdatePair(TGraph::OptionalItem(value), state, input, merge);
    }

    static bool FinishUnwrapped(TNode value, TNode state, TNode& unwrap) {
        if (!TGraph::AvgDivision(value) || !TGraph::Call(TGraph::Child(value, 0), "Nth", 2)) {
            return false;
        }
        unwrap = TGraph::Child(TGraph::Child(value, 0), 0);
        return TGraph::Unwrap(unwrap, state) && DivisionOperands(value, unwrap);
    }

    static bool DivisionOperands(TNode value, TNode state) {
        return TGraph::Nth(TGraph::Child(value, 0), state, 0) && TGraph::Nth(TGraph::Child(value, 1), state, 1);
    }

    static bool Finish(TNode value, TNode state, bool optional) {
        if (optional && !UnpackNativeIfPresent<TGraph>(value, state)) {
            return false;
        }
        return TGraph::AvgDivision(value) && DivisionOperands(value, state);
    }
};

}
