#include "mkql_computation_node_ut.h"

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_program_builder_test_utils.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/minikql/udf_value_test_support/udf_value_comparator_utils.h>

namespace NKikimr::NMiniKQL {

namespace {

using TVarValue = std::variant<ui32, TString>;
using TYieldMark = std::monostate;
struct TRejectedVariantMark {
    ui32 Index = 65;
    ui32* TagReads = nullptr;
    size_t* MemorySample = nullptr;
};

class TRejectedVariant: public TComputationValue<TRejectedVariant> {
public:
    TRejectedVariant(TMemoryUsageInfo* memInfo, TRejectedVariantMark mark)
        : TComputationValue(memInfo)
        , Mark_(mark)
    {
    }

private:
    ui32 GetVariantIndex() const override {
        if (Mark_.TagReads) {
            ++*Mark_.TagReads;
        }
        if (Mark_.MemorySample) {
            *Mark_.MemorySample = TlsAllocState->GetUsed();
        }
        return Mark_.Index;
    }

    NUdf::TUnboxedValue GetVariantItem() const override {
        ythrow yexception() << "Switch accessed the payload of a rejected variant";
    }

    const TRejectedVariantMark Mark_;
};

struct TTaggedString {
    ui32 Index;
    TString Value;
};

using TStreamScript = std::variant<TVarValue, TYieldMark, TTaggedString, TRejectedVariantMark>;

class TScriptedStreamWrapper: public TMutableComputationNode<TScriptedStreamWrapper> {
    using TBaseComputation = TMutableComputationNode<TScriptedStreamWrapper>;

public:
    class TStreamValue: public TComputationValue<TStreamValue> {
    public:
        using TBase = TComputationValue<TStreamValue>;

        TStreamValue(TMemoryUsageInfo* memInfo, TComputationContext& compCtx, const TVector<TStreamScript>& script)
            : TBase(memInfo)
            , CompCtx_(compCtx)
            , Script_(script)
        {
        }

    private:
        NUdf::EFetchStatus Fetch(NUdf::TUnboxedValue& result) override {
            if (Index_ == Script_.size()) {
                return NUdf::EFetchStatus::Finish;
            }

            const auto& item = Script_[Index_++];
            if (std::holds_alternative<TYieldMark>(item)) {
                return NUdf::EFetchStatus::Yield;
            }

            if (const auto* rejected = std::get_if<TRejectedVariantMark>(&item)) {
                result = CompCtx_.HolderFactory.Create<TRejectedVariant>(*rejected);
                return NUdf::EFetchStatus::Ok;
            }
            if (const auto* tagged = std::get_if<TTaggedString>(&item)) {
                result = CompCtx_.HolderFactory.CreateVariantHolder(MakeString(tagged->Value), tagged->Index);
                return NUdf::EFetchStatus::Ok;
            }

            const auto& data = std::get<TVarValue>(item);
            if (std::holds_alternative<ui32>(data)) {
                result = CompCtx_.HolderFactory.CreateVariantHolder(NUdf::TUnboxedValuePod(std::get<ui32>(data)), 0);
            } else {
                result = CompCtx_.HolderFactory.CreateVariantHolder(MakeString(std::get<TString>(data)), 1);
            }

            return NUdf::EFetchStatus::Ok;
        }

        TComputationContext& CompCtx_;
        const TVector<TStreamScript>& Script_;
        ui64 Index_ = 0;
    };

    TScriptedStreamWrapper(TComputationMutables& mutables, const TVector<TStreamScript>& script)
        : TBaseComputation(mutables)
        , Script_(script)
    {
    }

    NUdf::TUnboxedValuePod DoCalculate(TComputationContext& ctx) const {
        return ctx.HolderFactory.Create<TStreamValue>(ctx, Script_);
    }

private:
    void RegisterDependencies() const final {
    }

    const TVector<TStreamScript>& Script_;
};

class TYieldMidBufferHandlerWrapper: public TMutableComputationNode<TYieldMidBufferHandlerWrapper> {
    using TBaseComputation = TMutableComputationNode<TYieldMidBufferHandlerWrapper>;

public:
    class TStreamValue: public TComputationValue<TStreamValue> {
    public:
        using TBase = TComputationValue<TStreamValue>;

        TStreamValue(TMemoryUsageInfo* memInfo, NUdf::TUnboxedValue&& input, ui32 yieldAfter)
            : TBase(memInfo)
            , Input_(std::move(input))
            , YieldAfter_(yieldAfter)
        {
        }

    private:
        NUdf::EFetchStatus Fetch(NUdf::TUnboxedValue& result) override {
            if (!Yielded_ && Forwarded_ == YieldAfter_) {
                Yielded_ = true;
                return NUdf::EFetchStatus::Yield;
            }

            const auto status = Input_.Fetch(result);
            if (status == NUdf::EFetchStatus::Ok) {
                ++Forwarded_;
            }

            return status;
        }

        const NUdf::TUnboxedValue Input_;
        const ui32 YieldAfter_;
        ui32 Forwarded_ = 0;
        bool Yielded_ = false;
    };

    TYieldMidBufferHandlerWrapper(TComputationMutables& mutables, IComputationNode* input, ui32 yieldAfter)
        : TBaseComputation(mutables)
        , Input_(input)
        , YieldAfter_(yieldAfter)
    {
    }

    NUdf::TUnboxedValuePod DoCalculate(TComputationContext& ctx) const {
        return ctx.HolderFactory.Create<TStreamValue>(Input_->GetValue(ctx), YieldAfter_);
    }

private:
    void RegisterDependencies() const final {
        this->DependsOn(Input_);
    }

    IComputationNode* const Input_;
    const ui32 YieldAfter_;
};

class TYieldOnFinishHandlerWrapper: public TMutableComputationNode<TYieldOnFinishHandlerWrapper> {
    using TBaseComputation = TMutableComputationNode<TYieldOnFinishHandlerWrapper>;

public:
    class TStreamValue: public TComputationValue<TStreamValue> {
    public:
        using TBase = TComputationValue<TStreamValue>;

        TStreamValue(TMemoryUsageInfo* memInfo, NUdf::TUnboxedValue&& input)
            : TBase(memInfo)
            , Input_(std::move(input))
        {
        }

    private:
        NUdf::EFetchStatus Fetch(NUdf::TUnboxedValue& result) override {
            if (Done_) {
                return NUdf::EFetchStatus::Finish;
            }

            if (!Collected_) {
                for (;;) {
                    NUdf::TUnboxedValue item;
                    const auto status = Input_.Fetch(item);
                    if (status == NUdf::EFetchStatus::Yield) {
                        return NUdf::EFetchStatus::Yield;
                    }
                    if (status == NUdf::EFetchStatus::Finish) {
                        break;
                    }

                    Buffer_.push_back(std::move(item));
                }

                Collected_ = true;
                return NUdf::EFetchStatus::Yield;
            }

            if (ReplayIndex_ < Buffer_.size()) {
                result = Buffer_[ReplayIndex_++];
                return NUdf::EFetchStatus::Ok;
            }

            Done_ = true;
            return NUdf::EFetchStatus::Finish;
        }

        const NUdf::TUnboxedValue Input_;
        TUnboxedValueVector Buffer_;
        ui64 ReplayIndex_ = 0;
        bool Collected_ = false;
        bool Done_ = false;
    };

    TYieldOnFinishHandlerWrapper(TComputationMutables& mutables, IComputationNode* input)
        : TBaseComputation(mutables)
        , Input_(input)
    {
    }

    NUdf::TUnboxedValuePod DoCalculate(TComputationContext& ctx) const {
        return ctx.HolderFactory.Create<TStreamValue>(Input_->GetValue(ctx));
    }

private:
    void RegisterDependencies() const final {
        this->DependsOn(Input_);
    }

    IComputationNode* const Input_;
};

class TYieldSkipHandlerWrapper: public TMutableComputationNode<TYieldSkipHandlerWrapper> {
    using TBaseComputation = TMutableComputationNode<TYieldSkipHandlerWrapper>;

public:
    class TStreamValue: public TComputationValue<TStreamValue> {
    public:
        using TBase = TComputationValue<TStreamValue>;

        TStreamValue(TMemoryUsageInfo* memInfo, NUdf::TUnboxedValue&& input)
            : TBase(memInfo)
            , Input_(std::move(input))
        {
        }

    private:
        NUdf::EFetchStatus Fetch(NUdf::TUnboxedValue& result) override {
            if (const auto status = Input_.Fetch(result); status != NUdf::EFetchStatus::Yield) {
                return status;
            }

            if (!SkippedYield_) {
                SkippedYield_ = true;
                return Input_.Fetch(result);
            }

            return NUdf::EFetchStatus::Yield;
        }

        const NUdf::TUnboxedValue Input_;
        bool SkippedYield_ = false;
    };

    TYieldSkipHandlerWrapper(TComputationMutables& mutables, IComputationNode* input)
        : TBaseComputation(mutables)
        , Input_(input)
    {
    }

    NUdf::TUnboxedValuePod DoCalculate(TComputationContext& ctx) const {
        return ctx.HolderFactory.Create<TStreamValue>(Input_->GetValue(ctx));
    }

private:
    void RegisterDependencies() const final {
        this->DependsOn(Input_);
    }

    IComputationNode* const Input_;
};

class TCountingStreamWrapper: public TMutableComputationNode<TCountingStreamWrapper> {
    using TBaseComputation = TMutableComputationNode<TCountingStreamWrapper>;

public:
    class TStreamValue: public TComputationValue<TStreamValue> {
    public:
        using TBase = TComputationValue<TStreamValue>;

        TStreamValue(TMemoryUsageInfo* memInfo, TComputationContext& compCtx, ui64 count)
            : TBase(memInfo)
            , CompCtx_(compCtx)
            , Count_(count)
        {
        }

    private:
        NUdf::EFetchStatus Fetch(NUdf::TUnboxedValue& result) override {
            if (Index_ >= Count_) {
                return NUdf::EFetchStatus::Finish;
            }

            result = CompCtx_.HolderFactory.CreateVariantHolder(NUdf::TUnboxedValuePod(static_cast<ui32>(Index_++)), 0);
            return NUdf::EFetchStatus::Ok;
        }

        TComputationContext& CompCtx_;
        const ui64 Count_;
        ui64 Index_ = 0;
    };

    TCountingStreamWrapper(TComputationMutables& mutables, ui64 count)
        : TBaseComputation(mutables)
        , Count_(count)
    {
    }

    NUdf::TUnboxedValuePod DoCalculate(TComputationContext& ctx) const {
        return ctx.HolderFactory.Create<TStreamValue>(ctx, Count_);
    }

private:
    void RegisterDependencies() const final {
    }

    const ui64 Count_;
};

TComputationNodeFactory GetCountingStreamFactory(ui64 count) {
    return [count](TCallable& callable, const TComputationNodeFactoryContext& ctx) -> IComputationNode* {
        if (callable.GetType()->GetName() == "TestCountingStream") {
            MKQL_ENSURE(!callable.GetInputsCount(), "Expected no args");
            return new TCountingStreamWrapper(ctx.Mutables, count);
        }
        return GetBuiltinFactory()(callable, ctx);
    };
}

TComputationNodeFactory GetSwitchTestFactory(const TVector<TStreamScript>& script, ui32 midBufferYieldAfter) {
    return [&script, midBufferYieldAfter](TCallable& callable, const TComputationNodeFactoryContext& ctx) -> IComputationNode* {
        const auto& name = callable.GetType()->GetName();
        if (name == "TestScriptedStream") {
            MKQL_ENSURE(!callable.GetInputsCount(), "Expected no args");
            return new TScriptedStreamWrapper(ctx.Mutables, script);
        }
        if (name == "TestYieldMidBufferHandler") {
            return new TYieldMidBufferHandlerWrapper(ctx.Mutables, LocateNode(ctx.NodeLocator, callable, 0), midBufferYieldAfter);
        }
        if (name == "TestYieldOnFinishHandler") {
            return new TYieldOnFinishHandlerWrapper(ctx.Mutables, LocateNode(ctx.NodeLocator, callable, 0));
        }
        if (name == "TestYieldSkipHandler") {
            return new TYieldSkipHandlerWrapper(ctx.Mutables, LocateNode(ctx.NodeLocator, callable, 0));
        }
        return GetBuiltinFactory()(callable, ctx);
    };
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(TMiniKQLSwitchTest) {

Y_UNIT_TEST_QUAD(TestSwitchEmptyInput, LLVM, StreamInput) {
    for (ui32 handlerCount : {1U, 2U, 3U}) {
        TSetup<LLVM> setup;
        setup.RuntimeSettings->FixedSwitchBehavior.Set(true);
        auto& pb = *setup.PgmBuilder;
        const auto list = NTest::ConvertValueToLiteralNode(pb, TVector<ui32>{});
        const auto input = StreamInput ? pb.Iterator(list, {}) : pb.ToFlow(list, {});
        const TSwitchInput branch{{0U}, input.GetStaticType(), std::nullopt};
        const TVector<TSwitchInput> handlers(handlerCount, branch);
        const auto handler = [&](ui32, TRuntimeNode items) {
            const auto marker = NTest::ConvertValueToLiteralNode(pb, TVector<ui32>{42U});
            return pb.OrderedExtend({items, StreamInput ? pb.Iterator(marker, {}) : pb.ToFlow(marker, {})});
        };
        const auto switched = pb.Switch(input, handlers, handler, 0ULL, input.GetStaticType());
        const auto graph = setup.BuildGraph(StreamInput ? switched : pb.FromFlow(switched));
        NUdf::TUnboxedValue item;
        UNIT_ASSERT_VALUES_EQUAL(graph->GetValue().Fetch(item), NUdf::EFetchStatus::Finish);
    }
}

Y_UNIT_TEST_QUAD(TestSwitchEmptyInputYieldsBeforeFinish, LLVM, StreamInput) {
    for (ui32 yieldCount : {1U, 3U}) {
        const TVector<TStreamScript> script(yieldCount, TYieldMark{});
        TSetup<LLVM> setup(GetSwitchTestFactory(script, 0U));
        setup.RuntimeSettings->FixedSwitchBehavior.Set(true);
        auto& pb = *setup.PgmBuilder;
        const auto variantType = NTest::ConvertToMinikqlType<std::variant<ui32, TStringBuf>>(pb);
        TCallableBuilder source(*setup.Env, "TestScriptedStream", pb.NewStreamType(variantType));
        const TRuntimeNode stream(source.Build(), /*isImmediate=*/false);
        const auto input = StreamInput ? stream : pb.ToFlow(stream, {});
        const auto itemType = NTest::ConvertToMinikqlType<ui32>(pb);
        const auto handlerType = StreamInput ? pb.NewStreamType(itemType) : pb.NewFlowType(itemType);
        const auto handler = [&](ui32, TRuntimeNode items) {
            const auto marker = NTest::ConvertValueToLiteralNode(pb, TVector<ui32>{42U});
            return pb.OrderedExtend({items, StreamInput ? pb.Iterator(marker, {}) : pb.ToFlow(marker, {})});
        };
        const auto switched = pb.Switch(input, {{{0U}, handlerType, std::nullopt}}, handler, 0ULL, handlerType);
        const auto graph = setup.BuildGraph(StreamInput ? switched : pb.FromFlow(switched));
        const auto output = graph->GetValue();
        NUdf::TUnboxedValue item;
        for (ui32 i = 0; i < yieldCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(output.Fetch(item), NUdf::EFetchStatus::Yield);
        }
        UNIT_ASSERT_VALUES_EQUAL(output.Fetch(item), NUdf::EFetchStatus::Finish);
    }
}

Y_UNIT_TEST_QUAD(TestSwitchStartsHandlerAfterYield, LLVM, StreamInput) {
    const TVector<TStreamScript> script = {
        TVarValue{TString("other")},
        TYieldMark{},
        TVarValue{7U},
        TYieldMark{},
        TVarValue{TString("other")},
    };
    TSetup<LLVM> setup(GetSwitchTestFactory(script, 0U));
    setup.RuntimeSettings->FixedSwitchBehavior.Set(true);
    auto& pb = *setup.PgmBuilder;
    const auto variantType = NTest::ConvertToMinikqlType<std::variant<ui32, TStringBuf>>(pb);
    TCallableBuilder source(*setup.Env, "TestScriptedStream", pb.NewStreamType(variantType));
    const TRuntimeNode stream(source.Build(), /*isImmediate=*/false);
    const auto input = StreamInput ? stream : pb.ToFlow(stream, {});
    const auto numbers = NTest::ConvertToMinikqlType<ui32>(pb);
    const auto handlerType = StreamInput ? pb.NewStreamType(numbers) : pb.NewFlowType(numbers);
    const auto handler = [&](ui32, TRuntimeNode items) {
        // Keep the matching value pending until the handler sees the end of its input.
        const auto pending = pb.Condense1(items, [](TRuntimeNode item) { return item; },
                                          [&](TRuntimeNode, TRuntimeNode) { return pb.NewDataLiteral(false); },
                                          [&](TRuntimeNode item, TRuntimeNode state) { return pb.Add(item, state); });
        const auto marker = NTest::ConvertValueToLiteralNode(pb, TVector<ui32>{42U});
        return pb.OrderedExtend({pending, StreamInput ? pb.Iterator(marker, {}) : pb.ToFlow(marker, {})});
    };
    const auto switched = pb.Switch(input, {{{0U}, handlerType, std::nullopt}}, handler, 0ULL, handlerType);
    const auto graph = setup.BuildGraph(StreamInput ? switched : pb.FromFlow(switched));
    const auto output = graph->GetValue();
    NUdf::TUnboxedValue item;
    UNIT_ASSERT_VALUES_EQUAL(output.Fetch(item), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_VALUES_EQUAL(output.Fetch(item), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_VALUES_EQUAL(output.Fetch(item), NUdf::EFetchStatus::Ok);
    UNIT_ASSERT_VALUES_EQUAL(item.Get<ui32>(), 7U);
    UNIT_ASSERT_VALUES_EQUAL(output.Fetch(item), NUdf::EFetchStatus::Ok);
    UNIT_ASSERT_VALUES_EQUAL(item.Get<ui32>(), 42U);
    UNIT_ASSERT_VALUES_EQUAL(output.Fetch(item), NUdf::EFetchStatus::Finish);
}

Y_UNIT_TEST_QUAD(TestSwitchHandlerYieldOnLastRow, LLVM, StreamInput) {
    const TVector<TStreamScript> script = {TVarValue{7U}};
    TSetup<LLVM> setup(GetSwitchTestFactory(script, 1U));
    setup.RuntimeSettings->FixedSwitchBehavior.Set(true);
    auto& pb = *setup.PgmBuilder;
    const auto variant = NTest::ConvertToMinikqlType<std::variant<ui32, TStringBuf>>(pb);
    const auto number = NTest::ConvertToMinikqlType<ui32>(pb);
    TCallableBuilder source(*setup.Env, "TestScriptedStream", pb.NewStreamType(variant));
    const TRuntimeNode stream(source.Build(), /*isImmediate=*/false);
    const auto input = StreamInput ? stream : pb.ToFlow(stream, {});
    const auto type = StreamInput ? pb.NewStreamType(number) : pb.NewFlowType(number);
    const auto handler = [&](ui32 index, TRuntimeNode items) {
        if (index) {
            return items;
        }
        TCallableBuilder yielding(*setup.Env, "TestYieldMidBufferHandler", pb.NewStreamType(number));
        yielding.Add(StreamInput ? items : pb.FromFlow(items));
        const TRuntimeNode result(yielding.Build(), /*isImmediate=*/false);
        return StreamInput ? result : pb.ToFlow(result, {});
    };
    const auto switched = pb.Switch(input, {{{0U}, type, std::nullopt}, {{0U}, type, std::nullopt}}, handler, 0ULL, type);
    const auto graph = setup.BuildGraph(StreamInput ? switched : pb.FromFlow(switched));
    const auto output = graph->GetValue();
    NUdf::TUnboxedValue item;
    UNIT_ASSERT_VALUES_EQUAL(output.Fetch(item), NUdf::EFetchStatus::Ok);
    UNIT_ASSERT_VALUES_EQUAL(item.Get<ui32>(), 7U);
    // Stream confirms buffer exhaustion on the next input fetch. Flow has already advanced its cursor.
    if constexpr (StreamInput) {
        UNIT_ASSERT_VALUES_EQUAL(output.Fetch(item), NUdf::EFetchStatus::Yield);
    }
    UNIT_ASSERT_VALUES_EQUAL(output.Fetch(item), NUdf::EFetchStatus::Ok);
    UNIT_ASSERT_VALUES_EQUAL(item.Get<ui32>(), 7U);
    UNIT_ASSERT_VALUES_EQUAL(output.Fetch(item), NUdf::EFetchStatus::Finish);
}

template <bool LLVM, bool StreamInput>
void CheckSwitchAbsentHandlers(ui32 distinctTags, ui32 rows) {
    ui32 tagReads = 0;
    TVector<TStreamScript> script;
    for (ui32 i = 0; i < rows; ++i) {
        script.emplace_back(TRejectedVariantMark{.Index = i % distinctTags, .TagReads = &tagReads});
    }
    size_t memoryBefore = 0;
    size_t memoryAfter = 0;
    std::get<TRejectedVariantMark>(script.front()).MemorySample = &memoryBefore;
    std::get<TRejectedVariantMark>(script.back()).MemorySample = &memoryAfter;
    TSetup<LLVM> setup(GetSwitchTestFactory(script, 0U));
    setup.RuntimeSettings->FixedSwitchBehavior.Set(true);
    auto& pb = *setup.PgmBuilder;
    const auto number = NTest::ConvertToMinikqlType<ui32>(pb);
    const auto variant = pb.NewVariantType(pb.NewTupleType(TVector<TType*>(distinctTags + 1, number)));
    TCallableBuilder source(*setup.Env, "TestScriptedStream", pb.NewStreamType(variant));
    const TRuntimeNode stream(source.Build(), /*isImmediate=*/false);
    const auto input = StreamInput ? stream : pb.ToFlow(stream, {});
    const auto type = StreamInput ? pb.NewStreamType(number) : pb.NewFlowType(number);
    const TVector<TSwitchInput> handlers(8, {{distinctTags}, type, std::nullopt});
    const auto constant = [&](ui32, TRuntimeNode) {
        const auto marker = NTest::ConvertValueToLiteralNode(pb, TVector<ui32>{42U});
        return StreamInput ? pb.Iterator(marker, {}) : pb.ToFlow(marker, {});
    };
    const auto switched = pb.Switch(input, handlers, constant, 0ULL, type);
    const auto graph = setup.BuildGraph(StreamInput ? switched : pb.FromFlow(switched));
    NUdf::TUnboxedValue item;
    UNIT_ASSERT_VALUES_EQUAL(graph->GetValue().Fetch(item), NUdf::EFetchStatus::Finish);
    UNIT_ASSERT_VALUES_EQUAL(tagReads, script.size());
    UNIT_ASSERT_VALUES_EQUAL(memoryAfter, memoryBefore);
}

Y_UNIT_TEST_QUAD(TestSwitchAlternatingTagsWithAbsentHandlers, LLVM, StreamInput) {
    CheckSwitchAbsentHandlers<LLVM, StreamInput>(2, 128);
}

Y_UNIT_TEST_QUAD(TestSwitchIndexSkipsUnsubscribedTags, LLVM, StreamInput) {
    CheckSwitchAbsentHandlers<LLVM, StreamInput>(4096, 4096);
}

Y_UNIT_TEST_QUAD(TestSwitchOverlappingHandlerRanges, LLVM, StreamInput) {
    using TItem = std::variant<ui32, TStringBuf>;
    TSetup<LLVM> setup;
    setup.RuntimeSettings->FixedSwitchBehavior.Set(true);
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto number = NTest::ConvertToMinikqlType<ui32>(pb);
    const auto string = NTest::ConvertToMinikqlType<TStringBuf>(pb);
    const auto variant = pb.NewVariantType(pb.NewTupleType({number, string, number}));
    const auto list = pb.NewList(variant, {
                                              pb.NewVariant(pb.NewDataLiteral<ui32>(1), 0U, variant),
                                              pb.NewVariant(pb.NewDataLiteral<ui32>(2), 2U, variant),
                                              pb.NewVariant(NTest::ConvertValueToLiteralNode(pb, TStringBuf("shared")), 1U, variant),
                                          });
    const auto input = StreamInput ? pb.Iterator(list, {}) : pb.ToFlow(list, {});
    const auto itemType = NTest::ConvertToMinikqlType<TItem>(pb);
    const auto type = StreamInput ? pb.NewStreamType(itemType) : pb.NewFlowType(itemType);
    const auto identity = [](ui32, TRuntimeNode items) { return items; };
    const auto switched = pb.Switch(input, {{{0U, 1U}, type, std::nullopt}, {{2U, 1U}, type, std::nullopt}},
                                    identity, 0ULL, type);
    const auto graph = setup.BuildGraph(StreamInput ? switched : pb.FromFlow(switched));
    AssertUnboxedValueElementEqual(graph->GetValue(), NYql::NUdf::TUnboxedValueComparatorStreamView<TItem>({
                                                          TItem{1U},
                                                          TItem{TStringBuf("shared")},
                                                          TItem{2U},
                                                          TItem{TStringBuf("shared")},
                                                      }));
}

Y_UNIT_TEST_QUAD(TestSwitchCachedSeekAcrossYield, LLVM, StreamInput) {
    // Tags above the inline variant limit force boxed payload extraction.
    const TString first = "first matching payload retained across a yield";
    const TString second = "second matching payload retained after finish";
    ui32 trailingTagReads = 0;
    const TVector<TStreamScript> script = {
        TTaggedString{.Index = 0, .Value = "a"},
        TTaggedString{.Index = 0, .Value = "b"},
        TTaggedString{.Index = 0, .Value = "c"},
        TTaggedString{.Index = 63, .Value = first},
        TRejectedVariantMark{.Index = 65, .TagReads = &trailingTagReads},
        TYieldMark{},
        TTaggedString{.Index = 0, .Value = "d"},
        TTaggedString{.Index = 64, .Value = second},
        TRejectedVariantMark{.Index = 65, .TagReads = &trailingTagReads},
    };
    TSetup<LLVM> setup(GetSwitchTestFactory(script, 0U));
    setup.RuntimeSettings->FixedSwitchBehavior.Set(true);
    auto& pb = *setup.PgmBuilder;
    const auto stringType = NTest::ConvertToMinikqlType<TStringBuf>(pb);
    const TVector<TType*> alternatives(66, stringType);
    const auto variant = pb.NewVariantType(pb.NewTupleType(alternatives));
    TCallableBuilder source(*setup.Env, "TestScriptedStream", pb.NewStreamType(variant));
    const TRuntimeNode stream(source.Build(), /*isImmediate=*/false);
    const auto input = StreamInput ? stream : pb.ToFlow(stream, {});
    const auto type = StreamInput ? pb.NewStreamType(stringType) : pb.NewFlowType(stringType);
    const auto identity = [](ui32, TRuntimeNode items) { return items; };
    const auto switched = pb.Switch(input, {{{63U}, type, std::nullopt}, {{64U}, type, std::nullopt},
                                            {{64U}, type, std::nullopt}}, identity, 0ULL, type);
    const auto graph = setup.BuildGraph(StreamInput ? switched : pb.FromFlow(switched));
    AssertUnboxedValueElementEqual(graph->GetValue(), NYql::NUdf::TUnboxedValueComparatorStreamView<TString>({first, second, second}));
    // Only the shared index reads the trailing tag in each buffer.
    UNIT_ASSERT_VALUES_EQUAL(trailingTagReads, 2U);
}

Y_UNIT_TEST_QUAD(TestSwitchConstantHandlersWithEmptyAlternatives, LLVM, StreamInput) {
    using TItem = std::variant<ui32, TStringBuf>;
    for (bool fixedSwitchBehavior : {false, true}) {
        for (ui32 populated : {0U, 1U}) {
            TSetup<LLVM> setup;
            setup.RuntimeSettings->FixedSwitchBehavior.Set(fixedSwitchBehavior);
            auto& pb = *setup.PgmBuilder;
            const auto value = populated == 0 ? TItem{17U} : TItem{TStringBuf("present")};
            const auto list = NTest::ConvertValueToLiteralNode(pb, TVector<TItem>{value});
            const auto input = StreamInput ? pb.Iterator(list, {}) : pb.ToFlow(list, {});
            const auto seqType = [&](TType* item) { return StreamInput ? pb.NewStreamType(item) : pb.NewFlowType(item); };
            const auto numbers = seqType(NTest::ConvertToMinikqlType<ui32>(pb));
            const auto strings = seqType(NTest::ConvertToMinikqlType<TStringBuf>(pb));
            const auto handler = [&](ui32 index, TRuntimeNode) {
                const auto marker = NTest::ConvertValueToLiteralNode(pb, TVector<ui32>{index});
                return StreamInput ? pb.Iterator(marker, {}) : pb.ToFlow(marker, {});
            };
            const auto switched = pb.Switch(input, {{{0U}, numbers, std::nullopt}, {{1U}, strings, std::nullopt}},
                                            handler, 0ULL, numbers);
            const auto graph = setup.BuildGraph(StreamInput ? switched : pb.FromFlow(switched));
            // A clone must use the Switch behavior selected when its pattern was built.
            const auto cloneSettings = NYql::MakeRuntimeSettingsMutable();
            cloneSettings->FixedSwitchBehavior.Set(!fixedSwitchBehavior);
            const TComputationOptsFull cloneOpts(setup.StatsRegistry.Get(), setup.Alloc.Ref(), *setup.Env,
                                                 *setup.RandomProvider, *setup.TimeProvider, NUdf::EValidatePolicy::Exception,
                                                 /*secureParamsProvider=*/nullptr, setup.CountersProvider, /*logProvider=*/nullptr, NYql::UnknownLangVersion,
                                                 cloneSettings, NUdf::EBridgeMode::None, {});
            const auto clone = setup.Pattern->Clone(cloneOpts);
            const auto output = clone->GetValue();
            NUdf::TUnboxedValue item;
            const auto expected = fixedSwitchBehavior ? TVector<ui32>{populated} : TVector<ui32>{0U, 1U};
            for (auto index : expected) {
                UNIT_ASSERT_VALUES_EQUAL(output.Fetch(item), NUdf::EFetchStatus::Ok);
                UNIT_ASSERT_VALUES_EQUAL(item.Get<ui32>(), index);
            }
            UNIT_ASSERT_VALUES_EQUAL(output.Fetch(item), NUdf::EFetchStatus::Finish);
        }
    }
}

Y_UNIT_TEST_LLVM(TestStreamOfVariantsSwap) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto intType = NTest::ConvertToMinikqlType<ui32>(pb);
    const auto strType = NTest::ConvertToMinikqlType<TStringBuf>(pb);
    const auto varOutType = NTest::ConvertToMinikqlType<std::variant<TStringBuf, ui32>>(pb);

    const auto list = NTest::ConvertValueToLiteralNode(pb, TVector<std::variant<ui32, TStringBuf>>{
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<0>, 1U},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<0>, 2U},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<0>, 3U},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<1>, TStringBuf("123")},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<1>, TStringBuf("456")},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<1>, TStringBuf("789")},
                                                           });

    const auto pgmReturn = pb.Switch(pb.Iterator(list, {}),
                                     {{{0U}, pb.NewStreamType(intType), std::nullopt}, {{1U}, pb.NewStreamType(strType), std::nullopt}},
                                     [&](ui32 index, TRuntimeNode stream) {
                                         switch (index) {
                                             case 0U:
                                                 return pb.Map(stream, [&](TRuntimeNode item) { return pb.NewVariant(pb.ToString(item), 0U, varOutType); });
                                             case 1U:
                                                 return pb.Map(stream, [&](TRuntimeNode item) { return pb.NewVariant(pb.StrictFromString(item, intType), 1U, varOutType); });
                                             default:
                                                 MKQL_ENSURE(false, "Unexpected handler index: " << index);
                                         }
                                     },
                                     0ULL,
                                     pb.NewStreamType(varOutType));

    const auto graph = setup.BuildGraph(pgmReturn);
    const auto iterator = graph->GetValue();
    AssertUnboxedValueElementEqual(iterator, NYql::NUdf::TUnboxedValueComparatorStreamView<std::variant<TStringBuf, ui32>>({
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<0>, TStringBuf("1")},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<0>, TStringBuf("2")},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<0>, TStringBuf("3")},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 123U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 456U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 789U},
                                             }));
}

Y_UNIT_TEST_LLVM(TestStreamOfVariantsTwoInOne) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto intType = NTest::ConvertToMinikqlType<ui32>(pb);
    const auto strType = NTest::ConvertToMinikqlType<TStringBuf>(pb);

    const auto varOutType = NTest::ConvertToMinikqlType<std::variant<TStringBuf, ui32>>(pb);

    const auto list = NTest::ConvertValueToLiteralNode(pb, TVector<std::variant<ui32, TStringBuf>>{
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<0>, 1U},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<0>, 2U},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<0>, 3U},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<1>, TStringBuf("123")},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<1>, TStringBuf("456")},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<1>, TStringBuf("789")},
                                                           });

    const auto pgmReturn = pb.Switch(pb.Iterator(list, {}),
                                     {{{0U}, pb.NewStreamType(intType), 1U}, {{1U}, pb.NewStreamType(strType), std::nullopt}},
                                     [&](ui32 index, TRuntimeNode stream) {
                                         switch (index) {
                                             case 0U:
                                                 return pb.Map(stream, [&](TRuntimeNode item) { return item; });
                                             case 1U:
                                                 return pb.Map(stream, [&](TRuntimeNode item) { return pb.NewVariant(pb.StrictFromString(item, intType), 1U, varOutType); });
                                             default:
                                                 MKQL_ENSURE(false, "Unexpected handler index: " << index);
                                         }
                                     },
                                     0ULL,
                                     pb.NewStreamType(varOutType));

    const auto graph = setup.BuildGraph(pgmReturn);
    const auto iterator = graph->GetValue();
    AssertUnboxedValueElementEqual(iterator, NYql::NUdf::TUnboxedValueComparatorStreamView<std::variant<TStringBuf, ui32>>({
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 1U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 2U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 3U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 123U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 456U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 789U},
                                             }));
}

Y_UNIT_TEST_LLVM(TestFlowOfVariantsSwap) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto intType = NTest::ConvertToMinikqlType<ui32>(pb);
    const auto strType = NTest::ConvertToMinikqlType<TStringBuf>(pb);

    const auto varOutType = NTest::ConvertToMinikqlType<std::variant<TStringBuf, ui32>>(pb);

    const auto list = NTest::ConvertValueToLiteralNode(pb, TVector<std::variant<ui32, TStringBuf>>{
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<0>, 1U},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<0>, 2U},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<0>, 3U},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<1>, TStringBuf("123")},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<1>, TStringBuf("456")},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<1>, TStringBuf("789")},
                                                           });

    const auto pgmReturn = pb.FromFlow(pb.Switch(pb.ToFlow(list, {}),
                                                 {{{0U}, pb.NewFlowType(intType), std::nullopt}, {{1U}, pb.NewFlowType(strType), std::nullopt}},
                                                 [&](ui32 index, TRuntimeNode stream) {
                                                     switch (index) {
                                                         case 0U:
                                                             return pb.Map(stream, [&](TRuntimeNode item) { return pb.NewVariant(pb.ToString(item), 0U, varOutType); });
                                                         case 1U:
                                                             return pb.Map(stream, [&](TRuntimeNode item) { return pb.NewVariant(pb.StrictFromString(item, intType), 1U, varOutType); });
                                                         default:
                                                             MKQL_ENSURE(false, "Unexpected handler index: " << index);
                                                     }
                                                 },
                                                 0ULL,
                                                 pb.NewFlowType(varOutType)));

    const auto graph = setup.BuildGraph(pgmReturn);
    const auto iterator = graph->GetValue();
    AssertUnboxedValueElementEqual(iterator, NYql::NUdf::TUnboxedValueComparatorStreamView<std::variant<TStringBuf, ui32>>({
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<0>, TStringBuf("1")},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<0>, TStringBuf("2")},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<0>, TStringBuf("3")},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 123U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 456U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 789U},
                                             }));
}

Y_UNIT_TEST_LLVM(TestFlowOfVariantsTwoInOne) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto intType = NTest::ConvertToMinikqlType<ui32>(pb);
    const auto strType = NTest::ConvertToMinikqlType<TStringBuf>(pb);

    const auto varOutType = NTest::ConvertToMinikqlType<std::variant<TStringBuf, ui32>>(pb);

    const auto list = NTest::ConvertValueToLiteralNode(pb, TVector<std::variant<ui32, TStringBuf>>{
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<0>, 1U},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<0>, 2U},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<0>, 3U},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<1>, TStringBuf("123")},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<1>, TStringBuf("456")},
                                                               std::variant<ui32, TStringBuf>{std::in_place_index<1>, TStringBuf("789")},
                                                           });

    const auto pgmReturn = pb.FromFlow(pb.Switch(pb.ToFlow(list, {}),
                                                 {{{0U}, pb.NewFlowType(intType), 1U}, {{1U}, pb.NewFlowType(strType), std::nullopt}},
                                                 [&](ui32 index, TRuntimeNode stream) {
                                                     switch (index) {
                                                         case 0U:
                                                             return pb.Map(stream, [&](TRuntimeNode item) { return item; });
                                                         case 1U:
                                                             return pb.Map(stream, [&](TRuntimeNode item) { return pb.NewVariant(pb.StrictFromString(item, intType), 1U, varOutType); });
                                                         default:
                                                             MKQL_ENSURE(false, "Unexpected handler index: " << index);
                                                     }
                                                 },
                                                 0ULL,
                                                 pb.NewFlowType(varOutType)));

    const auto graph = setup.BuildGraph(pgmReturn);
    const auto iterator = graph->GetValue();
    AssertUnboxedValueElementEqual(iterator, NYql::NUdf::TUnboxedValueComparatorStreamView<std::variant<TStringBuf, ui32>>({
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 1U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 2U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 3U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 123U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 456U},
                                                 std::variant<TStringBuf, ui32>{std::in_place_index<1>, 789U},
                                             }));
}

Y_UNIT_TEST_QUAD(TestSwitchDoesNotPropagateStaleYield, LLVM, StreamInput) {
    const TVector<TStreamScript> script = {
        TVarValue{std::in_place_type<ui32>, 1},
        TVarValue{std::in_place_type<ui32>, 2},
        TYieldMark{},
        TVarValue{std::in_place_type<ui32>, 3},
        TVarValue{std::in_place_type<TString>, "hello"},
        TYieldMark{},
        TVarValue{std::in_place_type<ui32>, 4},
    };
    TSetup<LLVM> setup(GetSwitchTestFactory(script, 0U));
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto intType = NTest::ConvertToMinikqlType<ui32>(pb);
    const auto strType = NTest::ConvertToMinikqlType<TStringBuf>(pb);

    const auto varInType = NTest::ConvertToMinikqlType<std::variant<ui32, TStringBuf>>(pb);
    const auto streamType = pb.NewStreamType(varInType);

    TCallableBuilder callableBuilder(*setup.Env, "TestScriptedStream", streamType);
    auto stream = TRuntimeNode(callableBuilder.Build(), /*isImmediate=*/false);

    const auto varOutType = NTest::ConvertToMinikqlType<std::variant<ui32, TStringBuf>>(pb);
    const auto handler = [&](ui32 index, TRuntimeNode handlerStream) {
        switch (index) {
            case 0U:
                return pb.Map(handlerStream, [&](TRuntimeNode item) { return item; });
            case 1U:
                return pb.Map(handlerStream, [&](TRuntimeNode item) { return item; });
            default:
                MKQL_ENSURE(false, "Unexpected handler index: " << index);
        }
    };

    TRuntimeNode pgmReturn;
    if constexpr (StreamInput) {
        pgmReturn = pb.Switch(stream,
                              {{{0U}, pb.NewStreamType(intType), 0U}, {{1U}, pb.NewStreamType(strType), 1U}},
                              handler,
                              0ULL,
                              pb.NewStreamType(varOutType));
    } else {
        pgmReturn = pb.FromFlow(pb.Switch(pb.ToFlow(stream, {}),
                                          {{{0U}, pb.NewFlowType(intType), 0U}, {{1U}, pb.NewFlowType(strType), 1U}},
                                          handler,
                                          0ULL,
                                          pb.NewFlowType(varOutType)));
    }

    const auto graph = setup.BuildGraph(pgmReturn);
    const auto iterator = graph->GetValue();

    NUdf::TUnboxedValue result;
    ui32 yieldCount = 0;
    ui32 okCount = 0;
    auto status = NUdf::EFetchStatus::Ok;
    while (status != NUdf::EFetchStatus::Finish) {
        status = iterator.Fetch(result);
        if (status == NUdf::EFetchStatus::Yield) {
            ++yieldCount;
        } else if (status == NUdf::EFetchStatus::Ok) {
            ++okCount;
        }
    }

    UNIT_ASSERT_VALUES_EQUAL(okCount, 5U);
    UNIT_ASSERT_VALUES_EQUAL(yieldCount, 0U);
}

template <bool LLVM, bool StreamInput>
void CheckSwitchFinishesWhenHandlerStops(bool fixed) {
    const TVector<TStreamScript> script = {
        TVarValue{std::in_place_type<ui32>, 1U},
        TVarValue{std::in_place_type<ui32>, 2U},
        TYieldMark{},
        TVarValue{std::in_place_type<ui32>, 3U},
        TVarValue{std::in_place_type<ui32>, 4U},
        TYieldMark{},
    };
    TSetup<LLVM> setup(GetSwitchTestFactory(script, 0U));
    setup.RuntimeSettings->FixedSwitchBehavior.Set(fixed);
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto intType = NTest::ConvertToMinikqlType<ui32>(pb);
    const auto varInType = NTest::ConvertToMinikqlType<std::variant<ui32, TStringBuf>>(pb);
    const auto streamType = pb.NewStreamType(varInType);

    TCallableBuilder inputBuilder(*setup.Env, "TestScriptedStream", streamType);
    const auto input = TRuntimeNode(inputBuilder.Build(), /*isImmediate=*/false);

    const auto handler = [&](ui32, TRuntimeNode handlerStream) {
        return pb.Take(handlerStream, pb.NewDataLiteral<ui64>(2ULL));
    };

    TRuntimeNode pgmReturn;
    if constexpr (StreamInput) {
        pgmReturn = pb.Switch(input,
                              {{{0U}, pb.NewStreamType(intType), std::nullopt}},
                              handler, 0ULL, pb.NewStreamType(intType));
    } else {
        pgmReturn = pb.FromFlow(pb.Switch(pb.ToFlow(input, {}),
                                          {{{0U}, pb.NewFlowType(intType), std::nullopt}},
                                          handler, 0ULL, pb.NewFlowType(intType)));
    }

    const auto graph = setup.BuildGraph(pgmReturn);
    const auto iterator = graph->GetValue();

    TVector<ui32> got;
    ui32 yieldCount = 0;
    NUdf::TUnboxedValue result;
    auto status = NUdf::EFetchStatus::Ok;
    while (status != NUdf::EFetchStatus::Finish) {
        status = iterator.Fetch(result);
        if (status == NUdf::EFetchStatus::Ok) {
            got.push_back(result.Get<ui32>());
        } else if (status == NUdf::EFetchStatus::Yield) {
            ++yieldCount;
        }
    }

    UNIT_ASSERT_VALUES_EQUAL(got.size(), 2U);
    UNIT_ASSERT_VALUES_EQUAL(got[0], 1U);
    UNIT_ASSERT_VALUES_EQUAL(got[1], 2U);
    UNIT_ASSERT_VALUES_EQUAL(yieldCount, 0U);
}

Y_UNIT_TEST_QUAD(TestSwitchFinishesWhenHandlerStops, LLVM, StreamInput) {
    CheckSwitchFinishesWhenHandlerStops<LLVM, StreamInput>(false);
    CheckSwitchFinishesWhenHandlerStops<LLVM, StreamInput>(true);
}

template <bool LLVM, bool StreamInput>
void CheckSwitchWaitsForHandlerDataAfterInputFinish(bool fixed) {
    const TVector<TStreamScript> script = {
        TVarValue{std::in_place_type<ui32>, 1U},
        TVarValue{std::in_place_type<ui32>, 2U},
        TVarValue{std::in_place_type<ui32>, 3U},
    };
    TSetup<LLVM> setup(GetSwitchTestFactory(script, 0U));
    setup.RuntimeSettings->FixedSwitchBehavior.Set(fixed);
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto intType = NTest::ConvertToMinikqlType<ui32>(pb);
    const auto varInType = NTest::ConvertToMinikqlType<std::variant<ui32, TStringBuf>>(pb);
    const auto streamType = pb.NewStreamType(varInType);

    TCallableBuilder inputBuilder(*setup.Env, "TestScriptedStream", streamType);
    const auto input = TRuntimeNode(inputBuilder.Build(), /*isImmediate=*/false);

    const auto buildHandler = [&](TRuntimeNode handlerStream) {
        TCallableBuilder cb(*setup.Env, "TestYieldOnFinishHandler", pb.NewStreamType(intType));
        cb.Add(handlerStream);
        return TRuntimeNode(cb.Build(), /*isImmediate=*/false);
    };
    const auto handler = [&](ui32, TRuntimeNode handlerStream) -> TRuntimeNode {
        if constexpr (StreamInput) {
            return buildHandler(handlerStream);
        } else {
            return pb.ToFlow(buildHandler(pb.FromFlow(handlerStream)), {});
        }
    };

    TRuntimeNode pgmReturn;
    if constexpr (StreamInput) {
        pgmReturn = pb.Switch(input,
                              {{{0U}, pb.NewStreamType(intType), std::nullopt}},
                              handler, 0ULL, pb.NewStreamType(intType));
    } else {
        pgmReturn = pb.FromFlow(pb.Switch(pb.ToFlow(input, {}),
                                          {{{0U}, pb.NewFlowType(intType), std::nullopt}},
                                          handler, 0ULL, pb.NewFlowType(intType)));
    }

    const auto graph = setup.BuildGraph(pgmReturn);
    AssertUnboxedValueElementEqual(graph->GetValue(), NYql::NUdf::TUnboxedValueComparatorStreamView<ui32>({1U, 2U, 3U}));
}

Y_UNIT_TEST_QUAD(TestSwitchWaitsForHandlerDataAfterInputFinish, LLVM, StreamInput) {
    CheckSwitchWaitsForHandlerDataAfterInputFinish<LLVM, StreamInput>(false);
    CheckSwitchWaitsForHandlerDataAfterInputFinish<LLVM, StreamInput>(true);
}

template <bool LLVM, bool StreamInput>
void CheckSwitchKeepsBufferOnHandlerYield(bool fixed) {
    const TVector<TStreamScript> script = {
        TVarValue{std::in_place_type<ui32>, 1U},
        TVarValue{std::in_place_type<ui32>, 2U},
        TVarValue{std::in_place_type<ui32>, 3U},
    };
    TSetup<LLVM> setup(GetSwitchTestFactory(script, 1U));
    setup.RuntimeSettings->FixedSwitchBehavior.Set(fixed);
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto intType = NTest::ConvertToMinikqlType<ui32>(pb);
    const auto varInType = NTest::ConvertToMinikqlType<std::variant<ui32, TStringBuf>>(pb);
    const auto streamType = pb.NewStreamType(varInType);

    TCallableBuilder inputBuilder(*setup.Env, "TestScriptedStream", streamType);
    const auto input = TRuntimeNode(inputBuilder.Build(), /*isImmediate=*/false);

    const auto buildHandler = [&](TRuntimeNode handlerStream) {
        TCallableBuilder cb(*setup.Env, "TestYieldMidBufferHandler", pb.NewStreamType(intType));
        cb.Add(handlerStream);
        return TRuntimeNode(cb.Build(), /*isImmediate=*/false);
    };
    const auto handler = [&](ui32, TRuntimeNode handlerStream) -> TRuntimeNode {
        if constexpr (StreamInput) {
            return buildHandler(handlerStream);
        } else {
            return pb.ToFlow(buildHandler(pb.FromFlow(handlerStream)), {});
        }
    };

    TRuntimeNode pgmReturn;
    if constexpr (StreamInput) {
        pgmReturn = pb.Switch(input,
                              {{{0U}, pb.NewStreamType(intType), std::nullopt}},
                              handler, 0ULL, pb.NewStreamType(intType));
    } else {
        pgmReturn = pb.FromFlow(pb.Switch(pb.ToFlow(input, {}),
                                          {{{0U}, pb.NewFlowType(intType), std::nullopt}},
                                          handler, 0ULL, pb.NewFlowType(intType)));
    }

    const auto graph = setup.BuildGraph(pgmReturn);
    AssertUnboxedValueElementEqual(graph->GetValue(), NYql::NUdf::TUnboxedValueComparatorStreamView<ui32>({1U, 2U, 3U}));
}

Y_UNIT_TEST_QUAD(TestSwitchKeepsBufferOnHandlerYield, LLVM, StreamInput) {
    CheckSwitchKeepsBufferOnHandlerYield<LLVM, StreamInput>(false);
    CheckSwitchKeepsBufferOnHandlerYield<LLVM, StreamInput>(true);
}

template <bool LLVM, bool StreamInput>
void CheckSwitchDoesNotRereadBufferOnYield(bool fixed) {
    const TVector<TStreamScript> script = {
        TVarValue{std::in_place_type<ui32>, 1U},
        TVarValue{std::in_place_type<TString>, "a"},
        TYieldMark{},
        TVarValue{std::in_place_type<ui32>, 2U},
        TVarValue{std::in_place_type<TString>, "b"},
    };
    TSetup<LLVM> setup(GetSwitchTestFactory(script, 0U));
    setup.RuntimeSettings->FixedSwitchBehavior.Set(fixed);
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto intType = NTest::ConvertToMinikqlType<ui32>(pb);
    const auto strType = NTest::ConvertToMinikqlType<TStringBuf>(pb);
    const auto varType = NTest::ConvertToMinikqlType<std::variant<ui32, TStringBuf>>(pb);
    const auto streamType = pb.NewStreamType(varType);

    TCallableBuilder inputBuilder(*setup.Env, "TestScriptedStream", streamType);
    const auto input = TRuntimeNode(inputBuilder.Build(), /*isImmediate=*/false);

    const auto buildHandler = [&](ui32 index, TRuntimeNode handlerStream) {
        TType* type = nullptr;
        switch (index) {
            case 0U:
                type = intType;
                break;
            case 1U:
                type = strType;
                break;
            default:
                MKQL_ENSURE(false, "Unexpected handler index: " << index);
        }

        TCallableBuilder cb(*setup.Env, "TestYieldSkipHandler", pb.NewStreamType(type));
        cb.Add(handlerStream);
        return TRuntimeNode(cb.Build(), /*isImmediate=*/false);
    };
    const auto handler = [&](ui32 index, TRuntimeNode handlerStream) -> TRuntimeNode {
        if constexpr (StreamInput) {
            return buildHandler(index, handlerStream);
        } else {
            return pb.ToFlow(buildHandler(index, pb.FromFlow(handlerStream)), {});
        }
    };

    TRuntimeNode pgmReturn;
    if constexpr (StreamInput) {
        pgmReturn = pb.Switch(input,
                              {{{0U}, pb.NewStreamType(intType), 0U}, {{1U}, pb.NewStreamType(strType), 1U}},
                              handler, 0ULL, pb.NewStreamType(varType));
    } else {
        pgmReturn = pb.FromFlow(pb.Switch(pb.ToFlow(input, {}),
                                          {{{0U}, pb.NewFlowType(intType), 0U}, {{1U}, pb.NewFlowType(strType), 1U}},
                                          handler, 0ULL, pb.NewFlowType(varType)));
    }

    const auto graph = setup.BuildGraph(pgmReturn);
    AssertUnboxedValueElementEqual(graph->GetValue(), NYql::NUdf::TUnboxedValueComparatorStreamView<TVarValue>({TVarValue{std::in_place_type<ui32>, 1U},
                                                                                                                TVarValue{std::in_place_type<TString>, "a"},
                                                                                                                TVarValue{std::in_place_type<ui32>, 2U},
                                                                                                                TVarValue{std::in_place_type<TString>, "b"}}));
}

Y_UNIT_TEST_QUAD(TestSwitchDoesNotRereadBufferOnYield, LLVM, StreamInput) {
    CheckSwitchDoesNotRereadBufferOnYield<LLVM, StreamInput>(false);
    CheckSwitchDoesNotRereadBufferOnYield<LLVM, StreamInput>(true);
}

Y_UNIT_TEST_QUAD(TestNestedSwitch, LLVM, StreamInput) {
    TVector<TStreamScript> script;
    TVector<TString> expected;
    for (ui32 i = 0; i < 64U; ++i) {
        const TString value = "long_boxed_string_value_payload_#" + ToString(i);
        script.push_back(TVarValue{std::in_place_type<TString>, value});
        expected.push_back(value);
    }

    TSetup<LLVM> setup(GetSwitchTestFactory(script, 0U));
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto strType = NTest::ConvertToMinikqlType<TStringBuf>(pb);
    const auto varType = NTest::ConvertToMinikqlType<std::variant<ui32, TStringBuf>>(pb);

    TCallableBuilder inputBuilder(*setup.Env, "TestScriptedStream", pb.NewStreamType(varType));
    const auto input = TRuntimeNode(inputBuilder.Build(), /* isImmediate */ false);

    const auto identity = [&](ui32, TRuntimeNode s) { return pb.Map(s, [&](TRuntimeNode item) { return item; }); };

    constexpr ui64 smallMemLimit = 1ULL;
    constexpr ui64 noMemLimit = 0ULL;

    TRuntimeNode pgmReturn;
    if constexpr (StreamInput) {
        const auto inner = pb.Switch(input,
                                     {{{1U}, pb.NewStreamType(strType), std::nullopt}},
                                     identity, smallMemLimit, pb.NewStreamType(strType));
        pgmReturn = pb.Switch(inner,
                              {{{0U}, pb.NewStreamType(strType), std::nullopt}},
                              identity, noMemLimit, pb.NewStreamType(strType));
    } else {
        const auto inner = pb.Switch(pb.ToFlow(input, {}),
                                     {{{1U}, pb.NewFlowType(strType), std::nullopt}},
                                     identity, smallMemLimit, pb.NewFlowType(strType));
        pgmReturn = pb.FromFlow(pb.Switch(inner,
                                          {{{0U}, pb.NewFlowType(strType), std::nullopt}},
                                          identity, noMemLimit, pb.NewFlowType(strType)));
    }

    const auto graph = setup.BuildGraph(pgmReturn);
    AssertUnboxedValueElementEqual(graph->GetValue(), NYql::NUdf::TUnboxedValueComparatorStreamView<TString>(expected));
}

Y_UNIT_TEST_QUAD(TestSwitchOverDiscard, LLVM, StreamInput) {
    constexpr ui64 rowCount = 1'000'000ULL;
    constexpr ui64 memLimit = 1ULL << 20;

    TSetup<LLVM> setup(GetCountingStreamFactory(rowCount));
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto intType = NTest::ConvertToMinikqlType<ui32>(pb);
    const auto varInType = NTest::ConvertToMinikqlType<std::variant<ui32, TStringBuf>>(pb);
    const auto streamType = pb.NewStreamType(varInType);

    TCallableBuilder inputBuilder(*setup.Env, "TestCountingStream", streamType);
    const auto input = TRuntimeNode(inputBuilder.Build(), /* isImmediate */ false);

    const auto handler = [&](ui32, TRuntimeNode handlerStream) { return handlerStream; };

    TRuntimeNode pgmReturn;
    if constexpr (StreamInput) {
        pgmReturn = pb.Discard(pb.Switch(input,
                                         {{{0U}, pb.NewStreamType(intType), std::nullopt}},
                                         handler, memLimit, pb.NewStreamType(intType)));
    } else {
        pgmReturn = pb.FromFlow(pb.Discard(pb.Switch(pb.ToFlow(input, {}),
                                                     {{{0U}, pb.NewFlowType(intType), std::nullopt}},
                                                     handler, memLimit, pb.NewFlowType(intType))));
    }

    const auto graph = setup.BuildGraph(pgmReturn);

    const auto iterator = graph->GetValue();
    NUdf::TUnboxedValue result;
    auto status = NUdf::EFetchStatus::Yield;
    while (status == NUdf::EFetchStatus::Yield) {
        status = iterator.Fetch(result);
    }

    UNIT_ASSERT_VALUES_EQUAL(status, NUdf::EFetchStatus::Finish);
}

} // Y_UNIT_TEST_SUITE(TMiniKQLSwitchTest)

} // namespace NKikimr::NMiniKQL
