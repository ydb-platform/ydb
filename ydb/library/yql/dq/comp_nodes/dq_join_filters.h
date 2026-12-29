#pragma once

#include <ydb/library/yql/dq/comp_nodes/hash_join_utils/block_layout_converter.h>
#include <ydb/library/yql/dq/comp_nodes/hash_join_utils/join_defs.h>
#include <ydb/library/yql/dq/comp_nodes/hash_join_utils/scalar_layout_converter.h>

#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>
#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_type_builder.h>

#include <arrow/scalar.h>

#include <optional>
#include <span>
#include <utility>

namespace NKikimr::NMiniKQL {

struct TJoinFilters {
    TSides<TComputationExternalNodePtrVector> Args;
    TSides<IComputationNode*> OneSide{};
    IComputationNode* BothSides = nullptr;
    IComputationExternalNode* BlockLenArg = nullptr;

    explicit operator bool() const {
        return OneSide.Probe || OneSide.Build || BothSides;
    }

    bool IsBlock() const {
        return BlockLenArg != nullptr;
    }

    void SwapSides() {
        std::swap(Args.Build, Args.Probe);
        std::swap(OneSide.Build, OneSide.Probe);
    }

    void RegisterDependencies(const std::function<void(IComputationNode*)>& dependsOn,
                              const std::function<void(IComputationExternalNode*)>& own) const {
        for (ESide side : EachSide) {
            for (IComputationExternalNode* arg : Args.SelectSide(side)) {
                own(arg);
            }
            if (IComputationNode* body = OneSide.SelectSide(side)) {
                dependsOn(body);
            }
        }
        if (BothSides) {
            dependsOn(BothSides);
        }
        if (BlockLenArg) {
            own(BlockLenArg);
        }
    }
};

inline constexpr ui32 JoinFilterInputs = 5;
inline constexpr ui32 BlockJoinFilterInputs = 6;
inline constexpr ui32 BlockFilterBatchSize = 1024;

inline TJoinFilters ParseJoinFilters(const TComputationNodeFactoryContext& ctx, TCallable& callable, ui32 firstInput) {
    const ui32 inputs = callable.GetInputsCount();
    if (inputs == firstInput) {
        return {};
    }
    const bool isBlock = inputs == firstInput + BlockJoinFilterInputs;
    MKQL_ENSURE(inputs == firstInput + JoinFilterInputs || isBlock,
                "Expected " << firstInput << ", " << firstInput + JoinFilterInputs << " or "
                            << firstInput + BlockJoinFilterInputs << " args, got " << inputs);

    const auto locateArgs = [&](ui32 input, TComputationExternalNodePtrVector& args) {
        const auto* tuple = AS_VALUE(TTupleLiteral, callable.GetInput(input));
        args.reserve(tuple->GetValuesCount());
        for (ui32 i = 0; i < tuple->GetValuesCount(); ++i) {
            auto* arg = dynamic_cast<IComputationExternalNode*>(
                LocateNode(ctx.NodeLocator, *tuple->GetValue(i).GetNode()));
            MKQL_ENSURE(arg, "Expected an external node as a join filter argument");
            args.push_back(arg);
        }
    };
    const auto locateBody = [&](ui32 input) -> IComputationNode* {
        const auto* tuple = AS_VALUE(TTupleLiteral, callable.GetInput(input));
        MKQL_ENSURE(tuple->GetValuesCount() <= 1, "Expected at most one join filter body per predicate");
        if (tuple->GetValuesCount() == 0) {
            return nullptr;
        }
        return LocateNode(ctx.NodeLocator, *tuple->GetValue(0).GetNode());
    };

    TJoinFilters filters;
    locateArgs(firstInput + 0, filters.Args.Probe);
    locateArgs(firstInput + 1, filters.Args.Build);
    filters.OneSide.Probe = locateBody(firstInput + 2);
    filters.OneSide.Build = locateBody(firstInput + 3);
    filters.BothSides = locateBody(firstInput + 4);
    if (isBlock) {
        auto* lenArg = dynamic_cast<IComputationExternalNode*>(
            LocateNode(ctx.NodeLocator, *callable.GetInput(firstInput + 5).GetNode()));
        MKQL_ENSURE(lenArg, "Expected an external node as a block join filter length argument");
        filters.BlockLenArg = lenArg;
    }
    return filters;
}

class TPackedTuplePairFilter {
  public:
    static std::optional<TPackedTuplePairFilter> TryCreate(TComputationContext& ctx, const TJoinFilters& filters,
                                                           const TSides<TVector<TType*>>& columnTypes,
                                                           const TSides<TVector<ui32>>& keyColumns,
                                                           const TSides<TVector<int>>& columnPermutation) {
        if (!filters || filters.IsBlock()) {
            return std::nullopt;
        }
        return TPackedTuplePairFilter(ctx, filters, columnTypes, keyColumns, columnPermutation);
    }

    TPackedTuplePairFilter(TComputationContext& ctx, const TJoinFilters& filters,
                           const TSides<TVector<TType*>>& columnTypes, const TSides<TVector<ui32>>& keyColumns,
                           const TSides<TVector<int>>& columnPermutation)
        : Ctx_(&ctx)
        , Filters_(filters)
    {
        TTypeInfoHelper helper;
        for (ESide side : EachSide) {
            const auto& types = columnTypes.SelectSide(side);
            const size_t args = Filters_.Args.SelectSide(side).size();
            if (args == 0) {
                continue;
            }
            MKQL_ENSURE(args == types.size(), "Join filter takes " << args << " arguments but the "
                                                                  << AsString(side) << " side has " << types.size()
                                                                  << " columns");
            Decoders_.SelectSide(side).emplace(helper, types, keyColumns.SelectSide(side),
                                               columnPermutation.SelectSide(side), ctx.HolderFactory);
        }
    }

    void StartProbeRow(TSingleTuple probeRow) {
        ProbeRow_ = probeRow;
        ProbeChecked_ = false;
    }

    bool PairPasses(TSingleTuple buildRow) {
        if (!ProbeChecked_) {
            ProbeChecked_ = true;
            ProbePasses_ = BindAndCheck(ESide::Probe, ProbeRow_);
        }
        if (!ProbePasses_) {
            return false;
        }
        if (!BindAndCheck(ESide::Build, buildRow)) {
            return false;
        }
        return !Filters_.BothSides || Eval(Filters_.BothSides);
    }

  private:
    // Turns a single packed tuple back into unboxed values in the user's original column order.
    class TRowDecoder {
      public:
        TRowDecoder(const NUdf::ITypeInfoHelper& helper, const TVector<TType*>& columnTypes,
                    const TVector<ui32>& keyColumns, const TVector<int>& columnPermutation,
                    const THolderFactory& holderFactory)
            : Converter_(MakeScalarLayoutConverter(helper, columnTypes,
                                                   MakeColumnRoles(columnTypes.size(), keyColumns), holderFactory))
            , Permutation_(columnPermutation)
            , Packed_(columnTypes.size())
            , Row_(Permutation_.empty() ? 0 : columnTypes.size())
        {}

        const NUdf::TUnboxedValue* Decode(TSingleTuple tuple) {
            OneTuple_.Reset();
            OneTuple_.AppendTuple(tuple, Converter_->GetTupleLayout());
            Converter_->Unpack(OneTuple_, 0, Packed_.data());
            if (Permutation_.empty()) {
                return Packed_.data();
            }
            for (size_t i = 0; i < Packed_.size(); ++i) {
                Row_[Permutation_[i]] = Packed_[i];
            }
            return Row_.data();
        }

      private:
        IScalarLayoutConverter::TPtr Converter_;
        const TVector<int> Permutation_;
        TPackResult OneTuple_;
        TVector<NUdf::TUnboxedValue> Packed_; // packed ("keys first") column order
        TVector<NUdf::TUnboxedValue> Row_;    // user column order, unused when Permutation_ is empty
    };

    bool BindAndCheck(ESide side, TSingleTuple row) {
        if (auto& decoder = Decoders_.SelectSide(side)) {
            const NUdf::TUnboxedValue* values = decoder->Decode(row);
            const auto& args = Filters_.Args.SelectSide(side);
            for (size_t i = 0; i < args.size(); ++i) {
                args[i]->SetValue(*Ctx_, NUdf::TUnboxedValue(values[i]));
            }
        }
        IComputationNode* body = Filters_.OneSide.SelectSide(side);
        return !body || Eval(body);
    }

    bool Eval(IComputationNode* body) const {
        const NUdf::TUnboxedValue result = body->GetValue(*Ctx_);
        return result && result.Get<bool>();
    }

    TComputationContext* Ctx_;
    TJoinFilters Filters_;
    TSides<std::optional<TRowDecoder>> Decoders_;
    TSingleTuple ProbeRow_{};
    bool ProbeChecked_ = false;
    bool ProbePasses_ = false;
};

struct TBlockFilterPair {
    TSingleTuple Probe;
    TSingleTuple Build;
};

class TBlockPairFilter {
  public:
    static std::optional<TBlockPairFilter> TryCreate(TComputationContext& ctx, const TJoinFilters& filters,
                                                     TSides<IBlockLayoutConverter*> converters,
                                                     const TSides<TVector<int>>& columnPermutation) {
        if (!filters || !filters.IsBlock()) {
            return std::nullopt;
        }
        return TBlockPairFilter(ctx, filters, converters, columnPermutation);
    }

    TBlockPairFilter(TComputationContext& ctx, const TJoinFilters& filters,
                     TSides<IBlockLayoutConverter*> converters,
                     const TSides<TVector<int>>& columnPermutation)
        : Ctx_(&ctx)
        , Filters_(filters)
        , Converters_(converters)
        , Permutations_(columnPermutation)
    {}

    const TVector<ui8>& EvalBatch(std::span<const TBlockFilterPair> pairs) {
        const ui32 count = static_cast<ui32>(pairs.size());
        Mask_.assign(count, 1);
        if (count == 0) {
            return Mask_;
        }

        const auto validationMode = Ctx_->RuntimeSettings.DatumValidation.Get();
        TSides<bool> bound{.Build = false, .Probe = false};
        bool lenBound = false;

        const auto ensureBlockLen = [&]() {
            if (!lenBound) {
                Filters_.BlockLenArg->SetValue(
                    *Ctx_, Ctx_->HolderFactory.CreateArrowBlock(arrow::Datum(static_cast<uint64_t>(count)), validationMode));
                lenBound = true;
            }
        };

        const auto ensureSide = [&](ESide side) {
            if (bound.SelectSide(side)) {
                return;
            }
            bound.SelectSide(side) = true;
            const auto& args = Filters_.Args.SelectSide(side);
            if (args.empty()) {
                return;
            }
            IBlockLayoutConverter* converter = Converters_.SelectSide(side);
            const auto* layout = converter->GetTupleLayout();
            auto& pack = PackedBatch_.SelectSide(side);
            pack.Reset();
            for (const auto& pair : pairs) {
                pack.AppendTuple(side == ESide::Probe ? pair.Probe : pair.Build, layout);
            }
            TVector<arrow::Datum> columns;
            converter->Unpack(pack, columns);
            MKQL_ENSURE(args.size() == columns.size(),
                        "Block join filter takes " << args.size() << " arguments but the "
                                                   << AsString(side) << " side has " << columns.size() << " columns");
            const auto& perm = Permutations_.SelectSide(side);
            if (perm.empty()) {
                for (size_t i = 0; i < columns.size(); ++i) {
                    args[i]->SetValue(*Ctx_, Ctx_->HolderFactory.CreateArrowBlock(std::move(columns[i]), validationMode));
                }
            } else {
                for (size_t i = 0; i < columns.size(); ++i) {
                    args[perm[i]]->SetValue(*Ctx_, Ctx_->HolderFactory.CreateArrowBlock(std::move(columns[i]), validationMode));
                }
            }
        };

        const auto applyBody = [&](IComputationNode* body) -> bool {
            ensureBlockLen();
            const NUdf::TUnboxedValue result = body->GetValue(*Ctx_);
            const arrow::Datum datum = TArrowBlock::From(result).GetDatum();
            if (datum.is_scalar()) {
                const auto& scalar = *datum.scalar();
                const bool pass = scalar.is_valid && static_cast<const arrow::UInt8Scalar&>(scalar).value != 0;
                if (!pass) {
                    std::fill(Mask_.begin(), Mask_.end(), 0);
                    return false;
                }
                return true;
            }
            const auto& arr = *datum.array();
            MKQL_ENSURE(static_cast<ui64>(arr.length) == count, "Block join filter result length mismatch");
            if (arr.GetNullCount() == arr.length) {
                std::fill(Mask_.begin(), Mask_.end(), 0);
                return false;
            }
            const ui8* values = arr.GetValues<ui8>(1);
            const ui8* validity = arr.GetNullCount() > 0 && arr.buffers[0] ? arr.buffers[0]->data() : nullptr;
            bool any = false;
            if (!validity) {
                for (ui32 i = 0; i < count; ++i) {
                    Mask_[i] &= (values[i] != 0);
                    any |= (Mask_[i] != 0);
                }
            } else {
                const int64_t offset = arr.offset;
                for (ui32 i = 0; i < count; ++i) {
                    const int64_t bit = offset + i;
                    const bool valid = (validity[bit >> 3] >> (bit & 7)) & 1;
                    Mask_[i] &= (valid && values[i] != 0);
                    any |= (Mask_[i] != 0);
                }
            }
            return any;
        };

        if (Filters_.OneSide.Probe) {
            ensureSide(ESide::Probe);
            if (!applyBody(Filters_.OneSide.Probe)) {
                return Mask_;
            }
        }
        if (Filters_.OneSide.Build) {
            ensureSide(ESide::Build);
            if (!applyBody(Filters_.OneSide.Build)) {
                return Mask_;
            }
        }
        if (Filters_.BothSides) {
            ensureSide(ESide::Probe);
            ensureSide(ESide::Build);
            applyBody(Filters_.BothSides);
        }
        return Mask_;
    }

  private:
    TComputationContext* Ctx_;
    TJoinFilters Filters_;
    TSides<IBlockLayoutConverter*> Converters_;
    TSides<TVector<int>> Permutations_;
    TSides<TPackResult> PackedBatch_;
    TVector<ui8> Mask_;
};

} // namespace NKikimr::NMiniKQL
