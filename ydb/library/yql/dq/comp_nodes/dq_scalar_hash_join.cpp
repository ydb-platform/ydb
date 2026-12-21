#include "dq_scalar_hash_join.h"

#include <yql/essentials/minikql/comp_nodes/mkql_blocks.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders_codegen.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_codegen.h> // Y_IGNORE
#include <yql/essentials/minikql/computation/mkql_llvm_base.h> // Y_IGNORE
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_program_builder.h>

#include <ydb/library/yql/dq/comp_nodes/dq_join_common.h>
#include <ydb/library/yql/dq/comp_nodes/dq_join_filters.h>

#include <algorithm>

namespace NKikimr::NMiniKQL {

namespace {

using TDqJoinImplRenames = TDqRenames<ESide>;

constexpr ui32 InputsWithoutSettings = 7;
constexpr ui32 InputsWithSettings = 8;

struct TDqScalarJoinMetadata {
    TSides<TVector<TType*>> InputTypes;
    TSides<TVector<ui32>> KeyColumns;
    TVector<TType*> ResultItemTypes;
    TDqJoinImplRenames Renames;
    EJoinKind Kind;
    TBlockHashJoinSettings Settings;
    TSides<TVector<TType*>> UserTypes;
    TSides<TVector<int>> ColumnPermutation;
    TType* MarkType = nullptr;
};

class TScalarPackedTupleSource : public NNonCopyable::TMoveOnly {
public:
    TScalarPackedTupleSource(TComputationContext& ctx, IComputationWideFlowNode* flow, IScalarLayoutConverter* converter,
                             int columns, const TVector<int>& columnPermutation)
        : Ctx_(&ctx)
        , Flow_(flow)
        , Buff_(columns)
        , Pointers_(columns)
        , Converter_(converter)
        , Columns_(columns)
        , ColumnPermutation_(columnPermutation)
    {
        for (int index = 0; index < columns; ++index) {
            Pointers_[index] = &Buff_[index];
        }
        BatchValues_.reserve(static_cast<size_t>(Columns_) * BatchSize_);
    }

    bool Finished() const {
        return Finished_;
    }

    FetchResult<TPackResult> FetchRow() {
        while (true) {
            if (Finished_ && BatchCount_ == 0) {
                return Finish{};
            }
            if (BatchCount_ >= BatchSize_) {
                return FlushBatch();
            }
            auto res = Flow_->FetchValues(*Ctx_, Pointers_.data());
            switch (res) {
            case EFetchResult::Finish:
                Finished_ = true;
                if (BatchCount_ > 0) {
                    return FlushBatch();
                }
                return Finish{};
            case EFetchResult::Yield:
                if (BatchCount_ > 0) {
                    return FlushBatch();
                }
                return Yield{};
            case EFetchResult::One: {
                if (ColumnPermutation_.empty()) {
                    for (int i = 0; i < Columns_; ++i) {
                        BatchValues_.push_back(Buff_[i]);
                    }
                } else {
                    for (int i = 0; i < Columns_; ++i) {
                        BatchValues_.push_back(Buff_[ColumnPermutation_[i]]);
                    }
                }
                ++BatchCount_;
                // loop to accumulate more until batch full or finish
                break;
            }
            }
        }
        MKQL_ENSURE(false, "unreachable");
    }

private:
    FetchResult<TPackResult> FlushBatch() {
        MKQL_ENSURE(BatchCount_ > 0, "INTERNAL LOGIC ERROR");
        TPackResult packed;
        if (Columns_ == 0) {
            packed.PackedTuples.resize(Converter_->GetTupleLayout()->TotalRowSize * BatchCount_, 0);
            packed.NTuples = BatchCount_;
        } else {
            Converter_->PackBatch(BatchValues_.data(), BatchCount_, packed);
            BatchValues_.clear();
        }
        BatchCount_ = 0;
        return One<TPackResult>{std::move(packed)};
    }

    bool Finished_ = false;
    TComputationContext* Ctx_;
    IComputationWideFlowNode* Flow_;
    TMKQLVector<NYql::NUdf::TUnboxedValue> Buff_;
    TMKQLVector<NYql::NUdf::TUnboxedValue*> Pointers_;
    IScalarLayoutConverter* Converter_;
    int Columns_;
    TVector<int> ColumnPermutation_;
    static constexpr int BatchSize_ = 1024;
    TMKQLVector<NYql::NUdf::TUnboxedValue> BatchValues_;
    int BatchCount_ = 0;
};

template <TPhysicalJoin Join>
struct TRenamesScalarOutput : TPackedTupleOutputBase<Join, IScalarLayoutConverter> {
    using TBase = TPackedTupleOutputBase<Join, IScalarLayoutConverter>;

    struct TFlushResult {
        TVector<NUdf::TUnboxedValue> Buffer;
        TSides<TPackResult> Packs;
    };

    TRenamesScalarOutput(const TDqScalarJoinMetadata* meta, TSides<IScalarLayoutConverter*> converters)
        : TBase(&meta->Renames, converters)
        , Widths_({.Build = Join.Mark ? 1 : static_cast<int>(std::ssize(meta->InputTypes.Build)),
                   .Probe = static_cast<int>(std::ssize(meta->InputTypes.Probe))})
    {
        if constexpr (Join.Mark) {
            const TMKQLVector<NUdf::TUnboxedValue> marks = {NUdf::TUnboxedValuePod(true),
                                                            NUdf::TUnboxedValuePod(false), NUdf::TUnboxedValuePod()};
            this->Converters_.Build->PackBatch(marks.data(), MarkValuesCount, this->Marks_);
        }

        if constexpr (Join.OutputsPreservedSideOnly()) {
            for (auto rename : *this->Renames_) {
                MKQL_ENSURE(rename.Side == Join.Preserved,
                            "renames in Semi or Only Left Join shouldn't contain columns from the non-preserved side");
            }
        }

        if constexpr (!std::is_same_v<typename TBase::BuildNullIfNeeded, typename TBase::Empty>) {
            const auto& nullTypes = meta->UserTypes.SelectSide(Join.NullSupplying());
            for (int i = 0; i < std::ssize(nullTypes); ++i) {
                auto* type = nullTypes[i];
                MKQL_ENSURE(type->IsOptional() || type->IsNull(),
                            Sprintf("expected every type of the null-supplying side to be optional or null when join type is Left, got type #%i: %s",
                                    i + 1, type->GetKindAsStr().data()));
            }
            TMKQLVector<NUdf::TUnboxedValue> nulls(std::ssize(nullTypes));
            this->Converters_.SelectSide(Join.NullSupplying())->Pack(nulls.data(), this->Nulls_);
        }
    }

    TFlushResult Flush() {
        TFlushResult res;
        const i64 nItems = this->SizeTuples();
        res.Packs.Build = std::move(this->Output_.Build);
        res.Packs.Probe = std::move(this->Output_.Probe);

        res.Buffer.reserve(nItems * this->Columns());

        if constexpr (Join.OutputsPreservedSideOnly()) {
            const int preservedWidth = Widths_.SelectSide(Join.Preserved);
            auto& preservedValues = Values_.SelectSide(Join.Preserved);
            preservedValues.resize(nItems * preservedWidth);
            this->Converters_.SelectSide(Join.Preserved)
                ->UnpackBatch(res.Packs.SelectSide(Join.Preserved), preservedValues.data());
            for (i64 tupleIndex = 0; tupleIndex < nItems; ++tupleIndex) {
                for (auto rename : *this->Renames_) {
                    res.Buffer.push_back(preservedValues[tupleIndex * preservedWidth + rename.Index]);
                }
            }
        } else {
            for (ESide side : EachSide) {
                auto& values = Values_.SelectSide(side);
                values.resize(nItems * Widths_.SelectSide(side));
                this->Converters_.SelectSide(side)->UnpackBatch(res.Packs.SelectSide(side), values.data());
            }
            for (i64 tupleIndex = 0; tupleIndex < nItems; ++tupleIndex) {
                for (auto rename : *this->Renames_) {
                    const auto& values = Values_.SelectSide(rename.Side);
                    res.Buffer.push_back(values[tupleIndex * Widths_.SelectSide(rename.Side) + rename.Index]);
                }
            }
        }

        return res;
    }

private:
    const TSides<int> Widths_;
    TSides<TMKQLVector<NUdf::TUnboxedValue>> Values_;
};

template <TPhysicalJoin Join>
class TScalarHashJoinWrapper : public TStatefulWideFlowCodegeneratorNode<TScalarHashJoinWrapper<Join>> {
private:
    using TBaseComputation = TStatefulWideFlowCodegeneratorNode<TScalarHashJoinWrapper>;

public:
    TScalarHashJoinWrapper(TComputationMutables& mutables, TDqScalarJoinMetadata meta,
                           TSides<IComputationWideFlowNode*> flows, TJoinFilters filters)
        : TBaseComputation(mutables, nullptr, EValueRepresentation::Boxed)
        , Meta_(std::make_unique<TDqScalarJoinMetadata>(std::move(meta)))
        , Flows_(flows)
        , Filters_(std::move(filters))
    {
        OutputRepresentations_.reserve(Meta_->ResultItemTypes.size());
        for (const auto* type : Meta_->ResultItemTypes) {
            OutputRepresentations_.push_back(GetValueRepresentation(type));
        }
    }

    EFetchResult DoCalculate(NUdf::TUnboxedValue& state, TComputationContext& ctx,
                             NUdf::TUnboxedValue* const* output) const {
        if (state.IsInvalid()) {
            MakeState(ctx, state);
        }
        return static_cast<TStreamState*>(state.AsBoxed().Get())->FetchValues(output);
    }

private:
    class TStreamState : public TComputationValue<TStreamState> {
        using TBase = TComputationValue<TStreamState>;
        using JoinType = NJoinPackedTuples::THybridHashJoin<TScalarPackedTupleSource, TestStorageSettings, Join>;

    public:
        TStreamState(TMemoryUsageInfo* memInfo, TComputationContext& ctx, TSides<IComputationWideFlowNode*> flows,
                     TSides<std::unique_ptr<IScalarLayoutConverter>> converters,
                     std::unique_ptr<IScalarLayoutConverter> markConverter, std::optional<TMarkJoinKeys> markKeys,
                     const TDqScalarJoinMetadata* meta, std::optional<TPackedTuplePairFilter> pairFilter)
            : TBase(memInfo)
            , Meta_(meta)
            , Converters_(std::move(converters))
            , MarkConverter_(std::move(markConverter))
            , JoinCtx_(&ctx)
            , Join_(TSides<TScalarPackedTupleSource>{
                        .Build = {ctx, flows.Build, Converters_.Build.get(),
                                  static_cast<int>(std::ssize(Meta_->InputTypes.Build)),
                                  Meta_->ColumnPermutation.Build},
                        .Probe = {ctx, flows.Probe, Converters_.Probe.get(),
                                  static_cast<int>(std::ssize(Meta_->InputTypes.Probe)),
                                  Meta_->ColumnPermutation.Probe}},
                    ctx, "ScalarHashJoinPacked",
                    TSides<const NPackedTuple::TTupleLayout*>{.Build = Converters_.Build->GetTupleLayout(),
                                                              .Probe = Converters_.Probe->GetTupleLayout()},
                    SidesForLeftBuild(meta->Settings.LeftIsBuild(), IsAnyJoinLeft(meta->Settings.Any),
                                      IsAnyJoinRight(meta->Settings.Any)),
                    std::move(markKeys))
            , Output_(meta, {.Build = MarkConverter_ ? MarkConverter_.get() : Converters_.Build.get(),
                             .Probe = Converters_.Probe.get()})
            , PairFilter_(std::move(pairFilter))
            , OutputRows_(MakeJoinOutputRowsCounter(ctx))
        {}

        EFetchResult FetchValues(NUdf::TUnboxedValue* const* output) {
            const int width = Output_.Columns();
            if (!HasRow()) {
                auto res = FillBuffer();
                if (res != EFetchResult::One) {
                    return res;
                }
            }
            for (int index = 0; index < width; ++index) {
                if (auto* out = output[index]) {
                    *out = Buffer_->Buffer[BufferPos_ + index];
                }
            }
            BufferPos_ += width ? width : 1;
            if (!HasRow()) {
                Buffer_.reset();
                BufferPos_ = 0;
            }
            OutputRows_.Inc();
            return EFetchResult::One;
        }

    private:
        bool HasRow() const {
            if (!Buffer_.has_value()) {
                return false;
            }
            const int width = Output_.Columns();
            return width ? BufferPos_ + width <= Buffer_->Buffer.size()
                         : BufferPos_ < static_cast<size_t>(Buffer_->Packs.SelectSide(Join.Preserved).NTuples);
        }

        EFetchResult FillBuffer() {
            const auto flushSink = [&](auto flush) {
                Buffer_ = std::move(flush);
                BufferPos_ = 0;
            };
            return RunPackedHashJoinBatch(*JoinCtx_, Join_, Output_, flushSink,
                                          PairFilter_ ? &*PairFilter_ : nullptr);
        }

    private:
        const TDqScalarJoinMetadata* Meta_;
        TSides<std::unique_ptr<IScalarLayoutConverter>> Converters_;
        std::unique_ptr<IScalarLayoutConverter> MarkConverter_;
        TComputationContext* JoinCtx_;
        JoinType Join_;
        TRenamesScalarOutput<Join> Output_;
        std::optional<TPackedTuplePairFilter> PairFilter_;
        std::optional<typename TRenamesScalarOutput<Join>::TFlushResult> Buffer_;
        size_t BufferPos_ = 0;
        NYql::NUdf::TCounter OutputRows_;
    };

#ifndef MKQL_DISABLE_CODEGEN
    // Interpreter call, same shape as grace join. Parents can be compiled;
    // this node itself stays in C++.
    ICodegeneratorInlineWideNode::TGenerateResult DoGenGetValues(const TCodegenContext& ctx, Value* statePtr, BasicBlock*& block) const override {
        auto& context = ctx.Codegen.GetContext();

        const auto valueType = Type::getInt128Ty(context);
        const auto indexType = Type::getInt32Ty(context);
        const ui32 outWidth = OutputRepresentations_.size();
        // LLVM rejects a zero-length array. A join with no output columns still needs a pointer.
        const ui32 allocWidth = std::max(outWidth, 1u);

        const auto arrayType = ArrayType::get(valueType, allocWidth);
        const auto fieldsType = ArrayType::get(PointerType::getUnqual(valueType), allocWidth);

        const auto atTop = &ctx.Func->getEntryBlock().back();

        const auto values = new AllocaInst(arrayType, 0U, "values", atTop);
        const auto fields = new AllocaInst(fieldsType, 0U, "fields", atTop);

        ICodegeneratorInlineWideNode::TGettersList getters(outWidth);

        Value* initV = UndefValue::get(arrayType);
        Value* initF = UndefValue::get(fieldsType);
        std::vector<Value*> pointers;
        pointers.reserve(allocWidth);
        for (auto i = 0U; i < allocWidth; ++i) {
            pointers.emplace_back(GetElementPtrInst::CreateInBounds(arrayType, values, {ConstantInt::get(indexType, 0), ConstantInt::get(indexType, i)}, (TString("ptr_") += ToString(i)).c_str(), atTop));
            initV = InsertValueInst::Create(initV, ConstantInt::get(valueType, 0), {i}, (TString("zero_") += ToString(i)).c_str(), atTop);
            initF = InsertValueInst::Create(initF, pointers.back(), {i}, (TString("insert_") += ToString(i)).c_str(), atTop);

            if (i < outWidth) {
                getters[i] = [i, values, indexType, arrayType, valueType](const TCodegenContext& ctx, BasicBlock*& block) {
                    Y_UNUSED(ctx);
                    const auto pointer = GetElementPtrInst::CreateInBounds(arrayType, values, {ConstantInt::get(indexType, 0), ConstantInt::get(indexType, i)}, (TString("ptr_") += ToString(i)).c_str(), block);
                    return new LoadInst(valueType, pointer, (TString("load_") += ToString(i)).c_str(), block);
                };
            }
        }

        new StoreInst(initV, values, atTop);
        new StoreInst(initF, fields, atTop);

        TLLVMFieldsStructure<TComputationValue<TNull>> fieldsStruct(context);
        const auto stateType = StructType::get(context, fieldsStruct.GetFieldsArray());
        const auto statePtrType = PointerType::getUnqual(stateType);

        const auto make = BasicBlock::Create(context, "make", ctx.Func);
        const auto main = BasicBlock::Create(context, "main", ctx.Func);

        BranchInst::Create(make, main, IsInvalid(statePtr, block, context), block);
        block = make;

        const auto ptrType = PointerType::getUnqual(StructType::get(context));
        const auto self = CastInst::Create(Instruction::IntToPtr, ConstantInt::get(Type::getInt64Ty(context), uintptr_t(this)), ptrType, "self", block);
        EmitFunctionCall<&TScalarHashJoinWrapper::MakeState>(Type::getVoidTy(context), {self, ctx.Ctx, statePtr}, ctx, block);
        BranchInst::Create(main, block);

        block = main;

        for (ui32 i = 0U; i < outWidth; ++i) {
            ValueCleanup(OutputRepresentations_[i], pointers[i], ctx, block);
        }

        new StoreInst(initV, values, block);

        const auto state = new LoadInst(valueType, statePtr, "state", block);
        const auto half = CastInst::Create(Instruction::Trunc, state, Type::getInt64Ty(context), "half", block);
        const auto stateArg = CastInst::Create(Instruction::IntToPtr, half, statePtrType, "state_arg", block);

        const auto result = EmitFunctionCall<&TStreamState::FetchValues>(Type::getInt32Ty(context), {stateArg, fields}, ctx, block);

        for (ui32 i = 0U; i < outWidth; ++i) {
            ValueRelease(OutputRepresentations_[i], pointers[i], ctx, block);
        }

        return {result, std::move(getters)};
    }
#endif

    void MakeState(TComputationContext& ctx, NUdf::TUnboxedValue& state) const {
        TSides<std::unique_ptr<IScalarLayoutConverter>> converters;
        TTypeInfoHelper helper;
        for(ESide side: EachSide) {
            const auto& keyColumns = Meta_->KeyColumns.SelectSide(side);
            const auto roles = MakeColumnRoles(Meta_->UserTypes.SelectSide(side).size(), keyColumns);
            converters.SelectSide(side) =
                MakeScalarLayoutConverter(helper, Meta_->UserTypes.SelectSide(side), roles, ctx.HolderFactory);
            converters.SelectSide(side)->ApplyEqualNulls(
                EqualNullsInputColumns(HashJoinEqualNullsKeys(Meta_->Settings), keyColumns));
        }

        std::unique_ptr<IScalarLayoutConverter> markConverter;
        std::optional<TMarkJoinKeys> markKeys;
        if constexpr (Join.Mark) {
            markConverter = MakeScalarLayoutConverter(helper, {Meta_->MarkType}, {NPackedTuple::EColumnRole::Payload},
                                                      ctx.HolderFactory);
            markKeys = MakeMarkJoinKeys(
                Meta_->Settings,
                TSides<IScalarLayoutConverter*>{.Build = converters.Build.get(), .Probe = converters.Probe.get()},
                Meta_->UserTypes);
        }

        state = ctx.HolderFactory.Create<TStreamState>(
            ctx, Flows_, std::move(converters), std::move(markConverter), std::move(markKeys), Meta_.get(),
            TPackedTuplePairFilter::TryCreate(ctx, Filters_, Meta_->UserTypes, Meta_->KeyColumns,
                                              Meta_->ColumnPermutation));
    }

    void RegisterDependencies() const final {
        const auto flow = this->FlowDependsOnBoth(Flows_.Build, Flows_.Probe);
        Filters_.RegisterDependencies([this, flow](IComputationNode* node) { this->DependsOn(flow, node); },
                                      [this, flow](IComputationExternalNode* node) { this->Own(flow, node); });
    }

private:
    std::unique_ptr<const TDqScalarJoinMetadata> Meta_;
    TSides<IComputationWideFlowNode*> Flows_;
    TJoinFilters Filters_;
    std::vector<EValueRepresentation> OutputRepresentations_;
};

} // namespace

IComputationWideFlowNode* WrapDqScalarHashJoin(TCallable& callable, const TComputationNodeFactoryContext& ctx) {
    const ui32 inputCount = callable.GetInputsCount();
    const bool hasSettings = inputCount == InputsWithSettings || inputCount == InputsWithSettings + JoinFilterInputs;
    const ui32 filterStart = hasSettings ? InputsWithSettings : InputsWithoutSettings;
    MKQL_ENSURE(inputCount == filterStart || inputCount == filterStart + JoinFilterInputs,
                "Expected 7, 8, 12 or 13 args, got " << inputCount);

    const auto joinType = callable.GetType()->GetReturnType();
    MKQL_ENSURE(joinType->IsFlow(), "Expected WideFlow as a resulting flow");
    const auto joinComponents = GetWideComponents(joinType);

    TDqScalarJoinMetadata meta;
    for (auto* type : joinComponents) {
        meta.ResultItemTypes.push_back(type);
    }

    const auto leftType = callable.GetInput(0).GetStaticType();
    MKQL_ENSURE(leftType->IsFlow(), "Expected WideFlow as a left flow");
    EnsureNoPgTypes(leftType);
    const auto leftFlowType = AS_TYPE(TFlowType, leftType);
    MKQL_ENSURE(leftFlowType->GetItemType()->IsMulti(), "Expected Multi as a left flow item type");
    const auto leftFlowComponents = GetWideComponents(leftFlowType);
    for (auto* type : leftFlowComponents) {
        meta.InputTypes.Probe.push_back(type);
    }

    const auto rightType = callable.GetInput(1).GetStaticType();
    MKQL_ENSURE(rightType->IsFlow(), "Expected WideFlow as a right flow");
    EnsureNoPgTypes(rightType);
    const auto rightFlowType = AS_TYPE(TFlowType, rightType);
    MKQL_ENSURE(rightFlowType->GetItemType()->IsMulti(), "Expected Multi as a right flow item type");
    const auto rightFlowComponents = GetWideComponents(rightFlowType);
    for (auto* type : rightFlowComponents) {
        meta.InputTypes.Build.push_back(type);
    }

    const auto parsed = ParseCommonHashJoinArgs(callable);
    const auto joinKind = parsed.Kind;
    const bool isGrid = parsed.KeyColumns.Build.empty();
    meta.Kind = joinKind;
    meta.KeyColumns = parsed.KeyColumns;

    if (!isGrid) {
        MKQL_ENSURE(!joinComponents.empty(), "Expected at least one column");
        MKQL_ENSURE(!leftFlowComponents.empty(), "Expected at least one column");
        MKQL_ENSURE(!rightFlowComponents.empty(), "Expected at least one column");
    }

    const auto leftFlow = dynamic_cast<IComputationWideFlowNode*>(LocateNode(ctx.NodeLocator, callable, 0));
    const auto rightFlow = dynamic_cast<IComputationWideFlowNode*>(LocateNode(ctx.NodeLocator, callable, 1));
    MKQL_ENSURE(leftFlow, "Expected WideFlow as a left input");
    MKQL_ENSURE(rightFlow, "Expected WideFlow as a right input");

    if (hasSettings) {
        meta.Settings = ParseHashJoinSettingsTuple(callable.GetInput(InputsWithoutSettings));
    }
    ValidateRenames(parsed.UserRenames, joinKind, std::ssize(meta.InputTypes.Probe), std::ssize(meta.InputTypes.Build),
                    meta.Settings.Mark);
    meta.Renames = BuildImplRenames(parsed.UserRenames);

    const bool leftIsBuild = meta.Settings.LeftIsBuild();
    ApplyLeftBuildSwap(leftIsBuild, meta.InputTypes, meta.KeyColumns, meta.Renames);

    ApplyKeyColumnPermutation(meta.KeyColumns, meta.InputTypes, /* trailingColumns */ 0, meta.Renames,
                              meta.ColumnPermutation);
    if (meta.Settings.Mark) {
        ResetMarkRenames(meta.Renames);
        meta.MarkType = TOptionalType::Create(TDataType::Create(NUdf::TDataType<bool>::Id, ctx.Env), ctx.Env);
    }
    const ESide preservedSide = PreservedSideForLeftBuild(leftIsBuild);
    meta.UserTypes = ForceOptionalOnNullableSide(meta.InputTypes, joinKind, OtherSide(preservedSide), ctx.Env);
    for (ESide side : EachSide) {
        EnsureNoResourceKeys(meta.UserTypes.SelectSide(side), meta.KeyColumns.SelectSide(side));
    }

    const auto flows = SidesForLeftBuild(leftIsBuild, leftFlow, rightFlow);
    TJoinFilters filters = ParseJoinFiltersForBuildSide(ctx, callable, filterStart, leftIsBuild);
    MKQL_ENSURE(meta.Settings.Any == EAnyJoinSettings::None || !filters, "ANY join does not support join filters");

    if (meta.Settings.Mark) {
        ValidateMarkJoin(meta.Settings, joinKind, meta.KeyColumns.Build.size(), filters);
        return DispatchMarkHashJoin<TScalarHashJoinWrapper, IComputationWideFlowNode>(ctx.Mutables, std::move(meta),
                                                                                     flows, std::move(filters));
    }

    return DispatchHashJoinByKind<TScalarHashJoinWrapper, IComputationWideFlowNode>(
        joinKind, preservedSide, isGrid,
        "unsupported join type in scalar hash join, see gh#26780 for details.", ctx.Mutables, std::move(meta), flows,
        std::move(filters));
}

} // namespace NKikimr::NMiniKQL
