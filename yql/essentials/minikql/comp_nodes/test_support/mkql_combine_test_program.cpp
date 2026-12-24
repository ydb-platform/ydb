#include "mkql_combine_test_program.h"

#include <yql/essentials/minikql/mkql_program_builder.h>

#include <util/generic/yexception.h>

namespace NKikimr::NMiniKQL::NTest {
namespace {

using TColumns = TRuntimeNode::TList;
constexpr i64 UnlimitedMemory = 0;

TRuntimeNode MakeTotals(TProgramBuilder& builder, TRuntimeNode value) {
    return builder.NewTuple({value, value, value});
}

TRuntimeNode AddToTotals(TProgramBuilder& builder, TRuntimeNode totals, TRuntimeNode value) {
    return builder.NewTuple({builder.AggrAdd(builder.Nth(totals, 0), value),
                             builder.AggrMin(builder.Nth(totals, 1), value),
                             builder.AggrMax(builder.Nth(totals, 2), value)});
}

TRuntimeNode CombineBySign(TProgramBuilder& builder, TRuntimeNode source, EAggregation aggregation) {
    const auto key = [&](TRuntimeNode item) { return builder.AggrGreater(item, builder.NewDataLiteral(0.0)); };
    const auto finish = [&](TRuntimeNode, TRuntimeNode totals) { return builder.NewOptional(totals); };
    if (aggregation == EAggregation::SumBySign) {
        return builder.CombineCore(source, key,
                                   [](TRuntimeNode, TRuntimeNode item) { return item; },
                                   [&](TRuntimeNode, TRuntimeNode item, TRuntimeNode sum) { return builder.AggrAdd(sum, item); },
                                   finish, UnlimitedMemory);
    }
    return builder.CombineCore(source, key,
                               [&](TRuntimeNode, TRuntimeNode item) { return MakeTotals(builder, item); },
                               [&](TRuntimeNode, TRuntimeNode item, TRuntimeNode totals) { return AddToTotals(builder, totals, item); },
                               finish, UnlimitedMemory);
}

TRuntimeNode CombineByKey(TProgramBuilder& builder, TRuntimeNode source, EAggregation aggregation) {
    const auto key = [&](TRuntimeNode item) { return builder.Nth(item, 0); };
    if (aggregation == EAggregation::SumByKey) {
        return builder.CombineCore(source, key,
                                   [&](TRuntimeNode, TRuntimeNode item) { return builder.Nth(item, 1); },
                                   [&](TRuntimeNode, TRuntimeNode item, TRuntimeNode sum) { return builder.AggrAdd(sum, builder.Nth(item, 1)); },
                                   [&](TRuntimeNode group, TRuntimeNode sum) { return builder.NewOptional(builder.NewTuple({group, sum})); },
                                   UnlimitedMemory);
    }
    const auto finish = [&](TRuntimeNode group, TRuntimeNode totals) {
        const auto row = builder.NewTuple({group, builder.Nth(totals, 0), builder.Nth(totals, 1), builder.Nth(totals, 2)});
        return builder.NewOptional(row);
    };
    return builder.CombineCore(source, key,
                               [&](TRuntimeNode, TRuntimeNode item) { return MakeTotals(builder, builder.Nth(item, 1)); },
                               [&](TRuntimeNode, TRuntimeNode item, TRuntimeNode totals) { return AddToTotals(builder, totals, builder.Nth(item, 1)); },
                               finish, UnlimitedMemory);
}

TRuntimeNode ApplyWideCombiner(TProgramBuilder& builder, ECombiner combiner, TRuntimeNode source,
                               const TProgramBuilder::TWideLambda& key, const TProgramBuilder::TBinaryWideLambda& init,
                               const TProgramBuilder::TTernaryWideLambda& update, const TProgramBuilder::TBinaryWideLambda& finish) {
    if (combiner == ECombiner::Wide) {
        return builder.WideCombiner(source, UnlimitedMemory, key, init, update, finish);
    }
    Y_ENSURE(combiner == ECombiner::WideLast, "Expected a wide combiner");
    return builder.WideLastCombiner(source, key, init, update, finish);
}

TColumns UpdateWideTotals(TProgramBuilder& builder, const TColumns& totals, TRuntimeNode value) {
    return {builder.AggrAdd(totals[0], value), builder.AggrMin(totals[1], value), builder.AggrMax(totals[2], value)};
}

TRuntimeNode WideCombineBySign(TProgramBuilder& builder, TRuntimeNode flow, ECombiner combiner, EAggregation aggregation) {
    const auto source = builder.ExpandMap(flow, [](TRuntimeNode item) -> TColumns { return {item}; });
    const auto key = [&](TColumns items) -> TColumns { return {builder.AggrGreater(items.front(), builder.NewDataLiteral(0.0))}; };
    const auto finish = [](TColumns, TColumns totals) { return totals; };
    if (aggregation == EAggregation::SumBySign) {
        const auto sums = ApplyWideCombiner(builder, combiner, source, key,
                                            [](TColumns, TColumns items) { return items; },
                                            [&](TColumns, TColumns items, TColumns sum) -> TColumns { return {builder.AggrAdd(sum.front(), items.front())}; },
                                            finish);
        return builder.NarrowMap(sums, [](TColumns items) { return items.front(); });
    }
    const auto totals = ApplyWideCombiner(builder, combiner, source, key,
                                          [](TColumns, TColumns items) -> TColumns { return {items.front(), items.front(), items.front()}; },
                                          [&](TColumns, TColumns items, TColumns previous) { return UpdateWideTotals(builder, previous, items.front()); },
                                          finish);
    return builder.NarrowMap(totals, [&](TColumns items) { return builder.NewTuple(items); });
}

TRuntimeNode ExpandKeyedRows(TProgramBuilder& builder, TRuntimeNode flow, bool tupleKey) {
    return builder.ExpandMap(flow, [&](TRuntimeNode item) -> TColumns {
        if (tupleKey) {
            return {builder.Nth(builder.Nth(item, 0), 0), builder.Nth(builder.Nth(item, 0), 1), builder.Nth(item, 1)};
        }
        return {builder.Nth(item, 0), builder.Nth(item, 1)};
    });
}

TRuntimeNode WideCombineByKey(TProgramBuilder& builder, TRuntimeNode flow, ECombiner combiner, EAggregation aggregation) {
    const bool tupleKey = aggregation == EAggregation::MinMaxSumByTuple;
    const auto source = ExpandKeyedRows(builder, flow, tupleKey);
    const auto key = [tupleKey](TColumns items) {
        return tupleKey ? TColumns{items[0], items[1]} : TColumns{items[0]};
    };
    const auto initial = [aggregation](TColumns, TColumns items) {
        const auto value = items.back();
        return aggregation == EAggregation::SumByKey ? TColumns{value} : TColumns{value, value, value};
    };
    const auto update = [&](TColumns, TColumns items, TColumns totals) -> TColumns {
        if (aggregation == EAggregation::SumByKey) {
            return {builder.AggrAdd(totals.front(), items.back())};
        }
        return UpdateWideTotals(builder, totals, items.back());
    };
    const auto finish = [](TColumns keys, TColumns totals) {
        keys.insert(keys.end(), totals.begin(), totals.end());
        return keys;
    };
    const auto result = ApplyWideCombiner(builder, combiner, source, key, initial, update, finish);
    return builder.NarrowMap(result, [&](TColumns items) {
        if (tupleKey) {
            return builder.NewTuple({builder.NewTuple({items[0], items[1]}), items[2], items[3], items[4]});
        }
        return builder.NewTuple(items);
    });
}

struct TLineAmounts {
    TRuntimeNode Price;
    TRuntimeNode Discount;
    TRuntimeNode Quantity;
    TRuntimeNode DiscountedPrice;
    TRuntimeNode Charge;
};

TLineAmounts MakeLineAmounts(TProgramBuilder& builder, TRuntimeNode price, TRuntimeNode tax, TRuntimeNode discount, TRuntimeNode quantity) {
    const auto discounted = builder.Mul(price, builder.Sub(builder.NewDataLiteral(1.0), discount));
    const auto charge = builder.Mul(discounted, builder.Add(builder.NewDataLiteral(1.0), tax));
    return {.Price = price, .Discount = discount, .Quantity = quantity, .DiscountedPrice = discounted, .Charge = charge};
}

TColumns InitialTpchTotals(TProgramBuilder& builder, const TLineAmounts& line) {
    return {builder.NewDataLiteral<ui64>(1), line.Price, line.Discount, line.Quantity, line.DiscountedPrice, line.Charge};
}

TColumns UpdateTpchTotals(TProgramBuilder& builder, const TColumns& totals, const TLineAmounts& line) {
    return {builder.Increment(totals[0]), builder.AggrAdd(totals[1], line.Price),
            builder.AggrAdd(totals[2], line.Discount), builder.AggrAdd(totals[3], line.Quantity),
            builder.AggrAdd(totals[4], line.DiscountedPrice), builder.AggrAdd(totals[5], line.Charge)};
}

TColumns FinishWideTpch(TProgramBuilder& builder, const TColumns& key, const TColumns& totals) {
    return {key[0], key[1], totals[0], totals[1], builder.Div(totals[2], totals[0]), totals[3], totals[4], totals[5]};
}

TRuntimeNode FinishTpch(TProgramBuilder& builder, TRuntimeNode key, TRuntimeNode totals) {
    const auto row = builder.NewTuple({builder.Nth(key, 0), builder.Nth(key, 1), builder.Nth(totals, 0), builder.Nth(totals, 1),
                                       builder.Div(builder.Nth(totals, 2), builder.Nth(totals, 0)),
                                       builder.Nth(totals, 3), builder.Nth(totals, 4), builder.Nth(totals, 5)});
    return builder.NewOptional(row);
}

TRuntimeNode CombineTpch(TProgramBuilder& builder, TRuntimeNode flow) {
    const auto filtered = builder.Filter(flow, [&](TRuntimeNode item) {
        return builder.AggrLessOrEqual(builder.Nth(item, 0), builder.NewDataLiteral(TpchLastIncludedShipDate));
    });
    const auto source = builder.Map(filtered, [&](TRuntimeNode item) {
        return builder.NewTuple({builder.Nth(item, 1), builder.Nth(item, 2), builder.Nth(item, 3),
                                 builder.Nth(item, 4), builder.Nth(item, 5), builder.Nth(item, 6)});
    });
    const auto amounts = [&](TRuntimeNode item) {
        return MakeLineAmounts(builder, builder.Nth(item, 2), builder.Nth(item, 3), builder.Nth(item, 4), builder.Nth(item, 5));
    };
    const auto unpack = [&](TRuntimeNode totals) -> TColumns {
        return {builder.Nth(totals, 0), builder.Nth(totals, 1), builder.Nth(totals, 2),
                builder.Nth(totals, 3), builder.Nth(totals, 4), builder.Nth(totals, 5)};
    };
    const auto update = [&](TRuntimeNode, TRuntimeNode item, TRuntimeNode totals) {
        return builder.NewTuple(UpdateTpchTotals(builder, unpack(totals), amounts(item)));
    };
    return builder.CombineCore(source,
                               [&](TRuntimeNode item) { return builder.NewTuple({builder.Nth(item, 0), builder.Nth(item, 1)}); },
                               [&](TRuntimeNode, TRuntimeNode item) { return builder.NewTuple(InitialTpchTotals(builder, amounts(item))); },
                               update,
                               [&](TRuntimeNode key, TRuntimeNode totals) { return FinishTpch(builder, key, totals); },
                               UnlimitedMemory);
}

TRuntimeNode WideCombineTpch(TProgramBuilder& builder, TRuntimeNode flow, ECombiner combiner) {
    const auto expanded = builder.ExpandMap(flow, [&](TRuntimeNode item) -> TColumns {
        return {builder.Nth(item, 0), builder.Nth(item, 1), builder.Nth(item, 2), builder.Nth(item, 3),
                builder.Nth(item, 4), builder.Nth(item, 5), builder.Nth(item, 6)};
    });
    const auto source = builder.WideFilter(expanded, [&](TColumns items) {
        return builder.AggrLessOrEqual(items.front(), builder.NewDataLiteral(TpchLastIncludedShipDate));
    });
    const auto amounts = [&](const TColumns& items) {
        return MakeLineAmounts(builder, items[3], items[4], items[5], items[6]);
    };
    const auto result = ApplyWideCombiner(builder, combiner, source,
                                          [](TColumns items) -> TColumns { return {items[1], items[2]}; },
                                          [&](TColumns, TColumns items) { return InitialTpchTotals(builder, amounts(items)); },
                                          [&](TColumns, TColumns items, TColumns totals) { return UpdateTpchTotals(builder, totals, amounts(items)); },
                                          [&](TColumns key, TColumns totals) { return FinishWideTpch(builder, key, totals); });
    return builder.NarrowMap(result, [&](TColumns items) { return builder.NewTuple(items); });
}

} // namespace

TRuntimeNode MakeCombineTestProgram(TProgramBuilder& builder, TRuntimeNode list, ECombiner combiner, EAggregation aggregation) {
    const bool bySign = aggregation == EAggregation::SumBySign || aggregation == EAggregation::MinMaxSumBySign;
    const auto source = combiner == ECombiner::Stream ? builder.Iterator(list, {}) : builder.ToFlow(list, {});
    if (combiner == ECombiner::Stream || combiner == ECombiner::Flow) {
        if (bySign) {
            const auto result = CombineBySign(builder, source, aggregation);
            return combiner == ECombiner::Flow ? builder.FromFlow(result) : result;
        }
        if (aggregation == EAggregation::Tpch) {
            return builder.Collect(CombineTpch(builder, source));
        }
        return builder.Collect(CombineByKey(builder, source, aggregation));
    }
    if (bySign) {
        return builder.Collect(WideCombineBySign(builder, source, combiner, aggregation));
    }
    if (aggregation == EAggregation::Tpch) {
        return builder.Collect(WideCombineTpch(builder, source, combiner));
    }
    return builder.Collect(WideCombineByKey(builder, source, combiner, aggregation));
}

} // namespace NKikimr::NMiniKQL::NTest
