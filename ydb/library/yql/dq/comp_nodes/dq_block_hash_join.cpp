#include "dq_block_hash_join.h"

#include <yql/essentials/minikql/comp_nodes/mkql_blocks.h>
#include <yql/essentials/minikql/computation/mkql_block_builder.h>
#include <yql/essentials/minikql/computation/mkql_block_impl.h>
#include <yql/essentials/minikql/computation/mkql_block_reader.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders_codegen.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_program_builder.h>

#include <arrow/scalar.h>

#include "dq_join_common.h"
#include "dq_join_filters.h"
#include "dq_singleton_cross.h"

namespace NKikimr::NMiniKQL {

namespace {

using TDqJoinImplRenames = TDqRenames<ESide>;

constexpr ui32 BaseInputs = 8;

struct TDqBlockJoinContext {
    TSides<TVector<TBlockType*>> InputTypes;
    TSides<TVector<ui32>> KeyColumns;
    TVector<TBlockType*> ResultItemTypes;
    TDqJoinImplRenames Renames;
    EJoinKind Kind;
    TSides<i32> TempStateIndes;
    TBlockHashJoinSettings Settings;
    std::optional<NSingletonCross::TComparison> Comparison;
    bool NeedsBuildKeyNullCheck = false;
    // Pre-computed during graph construction in WrapDqBlockHashJoin using the
    // program's TTypeEnvironment.  This avoids creating TOptionalType objects
    // at runtime (inside DoCalculate) whose lifetime depends on the
    // TComputationContext – which may differ between iterations/retries.
    TSides<TVector<TType*>> UserTypes;
    TSides<TVector<int>> ColumnPermutation;
    TType* MarkType = nullptr;
};

class TBlockPackedTupleSource : public NNonCopyable::TMoveOnly {
  public:
    TBlockPackedTupleSource(TComputationContext& ctx, NSingletonCross::TInput& input,
                            const TDqBlockJoinContext* meta,
                            TSides<std::unique_ptr<IBlockLayoutConverter>>& converters, ESide side)
        : Side_(side)
        , Meta_(meta)
        , ArrowPool_(&ctx.ArrowMemoryPool)
        , Input_(&input)
        , Buff_(input.Values)
        , ArrowBlockToInternalConverter_(converters.SelectSide(side).get())
        , ColumnPermutation_(meta->ColumnPermutation.SelectSide(side))
    {}

    bool Finished() const {
        return Finished_;
    }

    size_t UserDataCols() const {
        return Buff_.size() - 1;
    }

    FetchResult<IBlockLayoutConverter::TPackResult> FetchRow() {
        if (Finished()) {
            return Finish{};
        }
        auto res = Input_->Fetch();
        if (res != NYql::NUdf::EFetchStatus::Ok) {
            if (res == NYql::NUdf::EFetchStatus::Finish) {
                Finished_ = true;
                return Finish{};
            }
            return Yield{};
        }

        IBlockLayoutConverter::TPackResult result;
        const size_t cols = UserDataCols();
        if (cols == 0) {
            MKQL_ENSURE(Meta_->KeyColumns.Build.empty(), "empty payload side is only allowed for a keyless join");
            const auto* layout = ArrowBlockToInternalConverter_->GetTupleLayout();
            const ui64 n = GetBlockCount(Buff_[0]);
            result.PackedTuples.resize(layout->TotalRowSize * n, 0);
            result.NTuples = n;
            return One{std::move(result)};
        }

        TVector<arrow::Datum> columns = ArrowFromUV({Buff_.data(), cols});
        if (!ColumnPermutation_.empty()) {
            TVector<arrow::Datum> permuted(cols);
            for (size_t j = 0; j < cols; ++j) {
                permuted[j] = std::move(columns[ColumnPermutation_[j]]);
            }
            columns = std::move(permuted);
        }
        NormalizeScalarColumns(columns);
        ArrowBlockToInternalConverter_->Pack(columns, result);
        return One{std::move(result)};
    }

  private:
    TVector<arrow::Datum> ArrowFromUV(std::span<const NYql::NUdf::TUnboxedValue> UVs) {
        TVector<arrow::Datum> arrow;
        for (const auto& uv : UVs) {
            arrow.push_back(TArrowBlock::From(uv).GetDatum());
        }
        return arrow;
    }

    void NormalizeScalarColumns(TVector<arrow::Datum>& columns) {
        bool hasScalar = false;
        for (const auto& column : columns) {
            if (column.is_scalar()) {
                hasScalar = true;
                break;
            }
        }
        if (!hasScalar) {
            return;
        }

        const ui64 blockLen = GetBlockCount(Buff_[UserDataCols()]);
        MKQL_ENSURE(blockLen > 0, "Got a scalar column in a zero-length block");

        const auto& inputTypes = Meta_->InputTypes.SelectSide(Side_);
        for (size_t j = 0; j < columns.size(); ++j) {
            if (columns[j].is_scalar()) {
                TType* itemType = inputTypes[j]->GetItemType();
                columns[j] = MakeArrayFromScalar(*columns[j].scalar(), blockLen, itemType, *ArrowPool_);
            }
        }
    }

    bool Finished_ = false;
    ESide Side_;
    const TDqBlockJoinContext* Meta_;
    arrow::MemoryPool* ArrowPool_;
    NSingletonCross::TInput* Input_;
    std::span<NYql::NUdf::TUnboxedValue> Buff_;
    IBlockLayoutConverter* ArrowBlockToInternalConverter_;
    TVector<int> ColumnPermutation_;
};

template<TPhysicalJoin Join>
struct TRenamesPackedTupleOutput : TPackedTupleOutputBase<Join, IBlockLayoutConverter> {
    using TBase = TPackedTupleOutputBase<Join, IBlockLayoutConverter>;

    TRenamesPackedTupleOutput(const TDqBlockJoinContext* meta, TSides<IBlockLayoutConverter*> converters,
                              arrow::MemoryPool& arrowPool)
        : TBase(&meta->Renames, converters)
    {
        this->InitNullRows(meta->UserTypes, [&](IBlockLayoutConverter* converter, const TVector<TType*>& types,
                                                TPackResult& row) {
            TVector<arrow::Datum> nulls;
            for (auto* type : types) {
                const int blockSize = NMiniKQL::CalcBlockLen(NMiniKQL::CalcMaxBlockItemSize(type));
                auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), type, arrowPool, blockSize, nullptr);
                builder->Add(NYql::NUdf::TBlockItem{});
                nulls.push_back(builder->Build(true));
            }
            converter->Pack(nulls, row);
        });
        if constexpr (Join.Mark) {
            auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), meta->MarkType, arrowPool, MarkValuesCount, nullptr);
            builder->Add(NYql::NUdf::TBlockItem(true));
            builder->Add(NYql::NUdf::TBlockItem(false));
            builder->Add(NYql::NUdf::TBlockItem{});
            this->Converters_.Build->Pack({builder->Build(true)}, this->Marks_);
        }
    }

    struct TFlushResult {
        TVector<arrow::Datum> Columns;
        i64 Rows;
    };

    TFlushResult Flush() {
        TFlushResult res;
        res.Rows = this->SizeTuples();
        res.Columns = FlushAndApplyRenames();
        return res;
    }

    TVector<arrow::Datum> FlushAndApplyRenames() {
        if constexpr(Join.OutputsPreservedSideOnly()) {
            TVector<arrow::Datum> out;
            this->Converters_.SelectSide(Join.Preserved)->Unpack(this->Output_.SelectSide(Join.Preserved), out);
            this->Output_.SelectSide(Join.Preserved).Clear();
            TVector<arrow::Datum> renamed;
            for(auto rename: *this->Renames_){
                MKQL_ENSURE(rename.Side == Join.Preserved,
                            "renames in Semi or Only Left Join shouldn't contain columns from the non-preserved side");
                renamed.push_back(out[rename.Index]);
            }
            return renamed;
        } else {
            TSides<TVector<arrow::Datum>> sides;
            for(ESide side: EachSide) {
                this->Converters_.SelectSide(side)->Unpack(this->Output_.SelectSide(side), sides.SelectSide(side));
                this->Output_.SelectSide(side).Clear();
            }
            TVector<arrow::Datum> renamed;
            for (auto rename : *this->Renames_) {
                renamed.push_back(sides.SelectSide(rename.Side)[rename.Index]);
            }
            return renamed;
        }
    }
};

template <TPhysicalJoin Join> class TBlockHashJoinWrapper : public TMutableComputationNode<TBlockHashJoinWrapper<Join>> {
  private:
    using TBaseComputation = TMutableComputationNode<TBlockHashJoinWrapper>;

  public:
    TBlockHashJoinWrapper(TComputationMutables& mutables, TDqBlockJoinContext meta, TSides<IComputationNode*> streams,
                          TJoinFilters filters)
        : TBaseComputation(mutables, EValueRepresentation::Boxed)
        , Meta_(std::make_unique<TDqBlockJoinContext>(meta))
        , Streams_(streams)
        , Filters_(std::move(filters))
    {}

    NUdf::TUnboxedValuePod DoCalculate(TComputationContext& ctx) const {
        TTypeInfoHelper helper;
        TSides<std::unique_ptr<IBlockLayoutConverter>> layouts;
        const auto& userTypes = Meta_->UserTypes;
        for(ESide side: EachSide) {
            const auto& keyColumns = Meta_->KeyColumns.SelectSide(side);
            const auto roles = MakeColumnRoles(userTypes.SelectSide(side).size(), keyColumns);
            layouts.SelectSide(side) = MakeBlockLayoutConverter(helper, userTypes.SelectSide(side), roles, &ctx.ArrowMemoryPool);
            layouts.SelectSide(side)->ApplyEqualNulls(
                EqualNullsInputColumns(HashJoinEqualNullsKeys(Meta_->Settings), keyColumns));
        }

        std::unique_ptr<IBlockLayoutConverter> markConverter;
        std::optional<TMarkJoinKeys> markKeys;
        if constexpr (Join.Mark) {
            markConverter = MakeBlockLayoutConverter(helper, {Meta_->MarkType}, {NPackedTuple::EColumnRole::Payload},
                                                     &ctx.ArrowMemoryPool);
            markKeys = MakeMarkJoinKeys(Meta_->Settings,
                                        TSides<IBlockLayoutConverter*>{.Build = layouts.Build.get(), .Probe = layouts.Probe.get()},
                                        userTypes);
        }

        const TSides<const NPackedTuple::TTupleLayout*> tupleLayouts{
            .Build = layouts.Build->GetTupleLayout(),
            .Probe = layouts.Probe->GetTupleLayout(),
        };
        return ctx.HolderFactory.Create<TStreamValue>(
            ctx, Streams_, std::move(layouts), std::move(markConverter), std::move(markKeys), Meta_.get(),
            TPackedTuplePairFilter::TryCreate(ctx, Filters_, userTypes, Meta_->KeyColumns, Meta_->ColumnPermutation,
                                              tupleLayouts));
    }

  private:
    class TStreamValue : public TComputationValue<TStreamValue> {
        using TBase = TComputationValue<TStreamValue>;
        using JoinType = NJoinPackedTuples::THybridHashJoin<TBlockPackedTupleSource, TestStorageSettings, Join>;

      public:
        TStreamValue(TMemoryUsageInfo* memInfo, TComputationContext& ctx, TSides<IComputationNode*> streams,
                     TSides<std::unique_ptr<IBlockLayoutConverter>> converters,
                     std::unique_ptr<IBlockLayoutConverter> markConverter, std::optional<TMarkJoinKeys> markKeys,
                     const TDqBlockJoinContext* meta,
                     std::optional<TPackedTuplePairFilter> pairFilter)
            : TBase(memInfo)
            , Meta_(meta)
            , Converters_(std::move(converters))
            , MarkConverter_(std::move(markConverter))
            , Inputs_{.Build = {streams.Build->GetValue(ctx), {ctx.MutableValues.get() + meta->TempStateIndes.Build, meta->InputTypes.Build.size()}, {}},
                      .Probe = {streams.Probe->GetValue(ctx), {ctx.MutableValues.get() + meta->TempStateIndes.Probe, meta->InputTypes.Probe.size()}, {}}}
            , Join_(TSides<TBlockPackedTupleSource>{.Build = {ctx, Inputs_.Build, meta, Converters_, ESide::Build},
                                                    .Probe = {ctx, Inputs_.Probe, meta, Converters_, ESide::Probe}},
                    ctx, "BlockHashJoin",
                    TSides<const NPackedTuple::TTupleLayout*>{.Build = Converters_.Build->GetTupleLayout(),
                                                              .Probe = Converters_.Probe->GetTupleLayout()},
                    SidesForLeftBuild(meta->Settings.LeftIsBuild(), IsAnyJoinLeft(meta->Settings.Any),
                                      IsAnyJoinRight(meta->Settings.Any)),
                    meta->NeedsBuildKeyNullCheck, std::move(markKeys))
            , Ctx_(&ctx)
            , Output_(meta,
                      {.Build = MarkConverter_ ? MarkConverter_.get() : Converters_.Build.get(),
                       .Probe = Converters_.Probe.get()},
                      ctx.ArrowMemoryPool)
            , PairFilter_(std::move(pairFilter))
            , OutputRows_(MakeJoinOutputRowsCounter(ctx))
        {}

        void WriteFlushToOutput(NUdf::TUnboxedValue* output, typename TRenamesPackedTupleOutput<Join>::TFlushResult flush) {
            const int cols = Output_.Columns();
            for (int colIndex = 0; colIndex < cols; ++colIndex) {
                output[colIndex] = Ctx_->HolderFactory.CreateArrowBlock(std::move(flush.Columns[colIndex]), Ctx_->RuntimeSettings.DatumValidation.Get());
            }
            output[cols] = Ctx_->HolderFactory.CreateArrowBlock(arrow::Datum(static_cast<uint64_t>(flush.Rows)), Ctx_->RuntimeSettings.DatumValidation.Get());
            OutputRows_.Add(flush.Rows);
        }

      private:
        // Return nullopt only when the build side contains multiple rows.
        std::optional<NUdf::EFetchStatus> FetchSingleton(NUdf::TUnboxedValue* output) {
            using NSingletonCross::Scalar;
            using TStatus = NUdf::EFetchStatus;
            auto& build = Inputs_.Build;
            auto& probe = Inputs_.Probe;
            const auto& cmp = *Meta_->Comparison;
            while (!Threshold_ && !Empty_) {
                const auto status = build.Fetch();
                if (status == TStatus::Yield) {
                    return status;
                }
                if (status == TStatus::Finish) {
                    if (build.First.empty()) {
                        // Drain the other stream even if this join produces no rows.
                        Empty_ = true;
                        break;
                    }
                    Threshold_ = Scalar(build.First[cmp.Build]);
                    if (cmp.Scale && Threshold_->scalar()->is_valid) {
                        const double value = Threshold_->scalar_as<arrow::DoubleScalar>().value;
                        Threshold_ = arrow::Datum(*cmp.Scale * value);
                    }
                    break;
                }
                const auto rows = GetBlockCount(build.Values.back());
                if (rows == 0) {
                    continue;
                }
                if (rows > 1 || !build.First.empty()) {
                    build.Replay = build.First.empty() ? 1 : 2;
                    return std::nullopt;
                }
                build.First.assign(build.Values.begin(), build.Values.end());
            }

            arrow::compute::ExecContext exec(&Ctx_->ArrowMemoryPool);
            for (;;) {
                const auto status = probe.Fetch();
                if (status != TStatus::Ok) {
                    return status;
                }
                const auto rows = GetBlockCount(probe.Values.back());
                if (Empty_ || !rows || !Threshold_->scalar()->is_valid) {
                    continue;
                }
                auto values = TArrowBlock::From(probe.Values[cmp.Probe]).GetDatum();
                if (values.is_scalar()) {
                    values = MakeArrayFromScalar(*values.scalar(), rows, Meta_->UserTypes.Probe[cmp.Probe], Ctx_->ArrowMemoryPool);
                }
                arrow::Datum mask = ARROW_RESULT(arrow::compute::CallFunction(cmp.Greater ? "greater" : "less",
                                                                      {values, *Threshold_}, &exec));
                const auto kept = static_cast<ui64>(mask.array_as<arrow::BooleanArray>()->true_count());
                if (!kept) {
                    continue;
                }
                ui32 col = 0;
                for (auto rename : Meta_->Renames) {
                    const auto i = rename.Index;
                    if (rename.Side == ESide::Build) {
                        auto scalar = Scalar(build.First[i]);
                        auto array = MakeArrayFromScalar(*scalar.scalar(), kept, Meta_->UserTypes.Build[i], Ctx_->ArrowMemoryPool);
                        output[col++] = Ctx_->HolderFactory.CreateArrowBlock(std::move(array), Ctx_->RuntimeSettings.DatumValidation.Get());
                        continue;
                    }
                    auto data = TArrowBlock::From(probe.Values[i]).GetDatum();
                    if (data.is_scalar()) {
                        data = MakeArrayFromScalar(*data.scalar(), kept, Meta_->UserTypes.Probe[i], Ctx_->ArrowMemoryPool);
                    } else if (kept != rows) {
                        data = ARROW_RESULT(arrow::compute::Filter(data, mask, arrow::compute::FilterOptions::Defaults(), &exec));
                    }
                    output[col++] = Ctx_->HolderFactory.CreateArrowBlock(std::move(data), Ctx_->RuntimeSettings.DatumValidation.Get());
                }
                output[col] = Ctx_->HolderFactory.CreateArrowBlock(arrow::Datum(kept), Ctx_->RuntimeSettings.DatumValidation.Get());
                OutputRows_.Add(kept);
                return TStatus::Ok;
            }
        }

        NUdf::EFetchStatus WideFetch(NUdf::TUnboxedValue* output, ui32 width) override {
            size_t expectedSize = Meta_->Renames.size() + 1;
            MKQL_ENSURE(width == expectedSize,
                        Sprintf("runtime(%i) vs compile-time(%i) tuple width mismatch", width, expectedSize));
            if constexpr (Join.Kind == EJoinKind::Cross) {
                if (Meta_->Comparison && !Fallback_) {
                    if (auto status = FetchSingleton(output)) {
                        return *status;
                    }
                    Fallback_ = true;
                }
            }
            const auto flushSink = [&](auto flush) { WriteFlushToOutput(output, std::move(flush)); };
            switch (RunPackedHashJoinBatch(*Ctx_, Join_, Output_, flushSink,
                                           PairFilter_ ? &*PairFilter_ : nullptr)) {
            case EFetchResult::One:
                return NYql::NUdf::EFetchStatus::Ok;
            case EFetchResult::Yield:
                return NYql::NUdf::EFetchStatus::Yield;
            case EFetchResult::Finish:
                return NYql::NUdf::EFetchStatus::Finish;
            default:
                MKQL_ENSURE(false, "unexpected fetch result");
            }
            Y_UNREACHABLE();
        }

      private:
        const TDqBlockJoinContext* Meta_;
        TSides<std::unique_ptr<IBlockLayoutConverter>> Converters_;
        std::unique_ptr<IBlockLayoutConverter> MarkConverter_;
        TSides<NSingletonCross::TInput> Inputs_;
        std::optional<arrow::Datum> Threshold_;
        bool Empty_ = false;
        bool Fallback_ = false;
        JoinType Join_;
        TComputationContext* Ctx_;
        TRenamesPackedTupleOutput<Join> Output_;
        std::optional<TPackedTuplePairFilter> PairFilter_;
        NYql::NUdf::TCounter OutputRows_;
    };

    void RegisterDependencies() const final {
        this->DependsOn(Streams_.Build);
        this->DependsOn(Streams_.Probe);
        Filters_.RegisterDependencies([this](IComputationNode* node) { this->DependsOn(node); },
                                      [this](IComputationExternalNode* node) { this->Own(node); });
    }

    std::unique_ptr<TDqBlockJoinContext> Meta_;
    TSides<IComputationNode*> Streams_;
    TJoinFilters Filters_;
};

} // namespace

IComputationNode* WrapDqBlockHashJoin(TCallable& callable, const TComputationNodeFactoryContext& ctx) {
    MKQL_ENSURE(callable.GetInputsCount() >= BaseInputs, "Expected at least " << BaseInputs << " args");
    TDqBlockJoinContext meta;

    const auto joinType = callable.GetType()->GetReturnType();
    MKQL_ENSURE(joinType->IsStream(), "Expected WideStream as a resulting stream");
    const auto joinStreamType = AS_TYPE(TStreamType, joinType);
    MKQL_ENSURE(joinStreamType->GetItemType()->IsMulti(), "Expected Multi as a resulting item type");
    const auto joinComponents = GetWideComponents(joinStreamType);
    for (auto* blockType : joinComponents) {
        MKQL_ENSURE(blockType->IsBlock(), "Expected block types as wide components of result stream");
        meta.ResultItemTypes.push_back(AS_TYPE(TBlockType, blockType));
    }

    const auto leftType = callable.GetInput(0).GetStaticType();
    MKQL_ENSURE(leftType->IsStream(), "Expected WideStream as a left stream");
    EnsureNoPgTypes(leftType);
    const auto leftStreamType = AS_TYPE(TStreamType, leftType);
    MKQL_ENSURE(leftStreamType->GetItemType()->IsMulti(), "Expected Multi as a left stream item type");
    const auto leftStreamComponents = GetWideComponents(leftStreamType);
    for (auto* blockType : leftStreamComponents) {
        MKQL_ENSURE(blockType->IsBlock(), "Expected block types as wide components of left stream");
        meta.InputTypes.Probe.push_back(AS_TYPE(TBlockType, blockType));
    }

    const auto rightType = callable.GetInput(1).GetStaticType();
    MKQL_ENSURE(rightType->IsStream(), "Expected WideStream as a right stream");
    EnsureNoPgTypes(rightType);
    const auto rightStreamType = AS_TYPE(TStreamType, rightType);
    MKQL_ENSURE(rightStreamType->GetItemType()->IsMulti(), "Expected Multi as a right stream item type");
    const auto rightStreamComponents = GetWideComponents(rightStreamType);
    for (auto* blockType : rightStreamComponents) {
        MKQL_ENSURE(blockType->IsBlock(), "Expected block types as wide components of right stream");
        meta.InputTypes.Build.push_back(AS_TYPE(TBlockType, blockType));
    }
    const auto parsed = ParseCommonHashJoinArgs(callable);
    const auto joinKind = parsed.Kind;
    meta.Kind = joinKind;
    meta.KeyColumns = parsed.KeyColumns;
    const bool isGrid = meta.KeyColumns.Build.empty();

    MKQL_ENSURE(!joinComponents.empty(), "Expected at least block length column");
    MKQL_ENSURE(!leftStreamComponents.empty(), "Expected at least block length column");
    MKQL_ENSURE(!rightStreamComponents.empty(), "Expected at least block length column");
    if (!isGrid) {
        MKQL_ENSURE(joinComponents.size() > 1, "Expected at least one data column");
        MKQL_ENSURE(leftStreamComponents.size() > 1, "Expected at least one data column");
        MKQL_ENSURE(rightStreamComponents.size() > 1, "Expected at least one data column");
    }

    const auto leftStream = LocateNode(ctx.NodeLocator, callable, 0);
    const auto rightStream = LocateNode(ctx.NodeLocator, callable, 1);
    meta.Settings = ParseHashJoinSettingsTuple(callable.GetInput(7));
    ValidateRenames(parsed.UserRenames, joinKind, std::ssize(meta.InputTypes.Probe) - 1,
                    std::ssize(meta.InputTypes.Build) - 1, meta.Settings.Mark);
    for(ESide side: EachSide) {
        int size = std::ssize(meta.InputTypes.SelectSide(side));
        for(int index = 0; index < size; ++index) {
            TBlockType* thisType = meta.InputTypes.SelectSide(side)[index];
            if (index == size - 1) {
                MKQL_ENSURE(thisType->GetShape() == TBlockType::EShape::Scalar, Sprintf("expected last(%i) column in %s side to be scalar size",index, AsString(side)));
            } else {
                MKQL_ENSURE(thisType->GetShape() == TBlockType::EShape::Many, Sprintf("expected %i column in %s side to be block data",index, AsString(side)));
            }
        }
    }

    meta.Renames = BuildImplRenames(parsed.UserRenames);

    const bool leftIsBuild = meta.Settings.LeftIsBuild();
    ApplyLeftBuildSwap(leftIsBuild, meta.InputTypes, meta.KeyColumns, meta.Renames);

    ApplyKeyColumnPermutation(meta.KeyColumns, meta.InputTypes, /* trailingColumns */ 1, meta.Renames,
                              meta.ColumnPermutation);
    if (meta.Settings.Mark) {
        ResetMarkRenames(meta.Renames);
        meta.MarkType = TOptionalType::Create(TDataType::Create(NUdf::TDataType<bool>::Id, ctx.Env), ctx.Env);
    }

    for(ESide side: EachSide) {
        meta.TempStateIndes.SelectSide(side) = std::exchange(ctx.Mutables.CurValueIndex, meta.InputTypes.SelectSide(side).size() + ctx.Mutables.CurValueIndex);
    }

    TSides<TVector<TType*>> itemTypes;
    for (ESide side : EachSide) {
        for (int index = 0; index < std::ssize(meta.InputTypes.SelectSide(side)) - 1; ++index) {
            itemTypes.SelectSide(side).push_back(meta.InputTypes.SelectSide(side)[index]->GetItemType());
        }
    }
    const ESide preservedSide = PreservedSideForLeftBuild(leftIsBuild);
    meta.UserTypes = MakeHashJoinUserTypes(itemTypes, joinKind, preservedSide, ctx.Env);
    for (ESide side : EachSide) {
        EnsureNoResourceKeys(meta.UserTypes.SelectSide(side), meta.KeyColumns.SelectSide(side));
    }
    meta.NeedsBuildKeyNullCheck =
        NeedsBuildKeyNullCheck(itemTypes.Build, meta.KeyColumns.Build, meta.Settings.EqualNullsKeys);

    const auto streams = SidesForLeftBuild(leftIsBuild, leftStream, rightStream);
    TJoinFilters filters = ParseJoinFiltersForBuildSide(ctx, callable, BaseInputs, leftIsBuild);
    MKQL_ENSURE(meta.Settings.Any == EAnyJoinSettings::None || !filters, "ANY join does not support join filters");

    const auto simplePayload = [](const TVector<TType*>& types) {
        return std::all_of(types.begin(), types.end(), [](TType* type) {
            if (type->IsOptional()) {
                type = AS_TYPE(TOptionalType, type)->GetItemType();
            }
            if (!type->IsData()) {
                return false;
            }
            switch (AS_TYPE(TDataType, type)->GetSchemeType()) {
                case NUdf::TDataType<double>::Id:
                case NUdf::TDataType<ui64>::Id:
                case NUdf::TDataType<i64>::Id:
                case NUdf::TDataType<ui32>::Id:
                case NUdf::TDataType<i32>::Id:
                case NUdf::TDataType<char*>::Id:
                case NUdf::TDataType<NUdf::TUtf8>::Id:
                    return true;
                default:
                    return false;
            }
        });
    };
    if (joinKind == EJoinKind::Cross && filters.BothSides &&
        simplePayload(meta.UserTypes.Probe) && simplePayload(meta.UserTypes.Build)) {
        meta.Comparison = NSingletonCross::Match(callable, BaseInputs, leftIsBuild);
    }

    if (meta.Settings.Mark) {
        ValidateMarkJoin(meta.Settings, joinKind, meta.KeyColumns.Build.size(), filters);
        return DispatchMarkHashJoin<TBlockHashJoinWrapper, IComputationNode>(ctx.Mutables, std::move(meta), streams,
                                                                            std::move(filters));
    }

    return DispatchHashJoinByKind<TBlockHashJoinWrapper, IComputationNode>(
        joinKind, preservedSide, isGrid, "unsupported join type in block hash join", ctx.Mutables,
        std::move(meta), streams, std::move(filters));
}

} // namespace NKikimr::NMiniKQL
