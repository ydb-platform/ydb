#include "aggr_keys.h"
#include "collection.h"
#include "execution.h"

#include <ydb/core/formats/arrow/accessor/plain/accessor.h>

#include <ydb/library/conclusion/verify/verify.h>
#include <ydb/library/formats/arrow/replace_key.h>
#include <ydb/library/formats/arrow/switch/switch_type.h>

#include <util/string/builder.h>
#include <util/string/join.h>
#include <yql/essentials/minikql/comp_nodes/mkql_rh_hash.h>

#ifndef WIN32
#ifdef NO_SANITIZE_THREAD
#undef NO_SANITIZE_THREAD
#endif
#include <AggregateFunctions/IAggregateFunction.h>
#else
#include <contrib/libs/apache/arrow/cpp/src/arrow/compute/api_aggregate.h>
namespace CH {
enum class AggFunctionId {
    AGG_UNSPECIFIED = 0,
    AGG_ANY = 1,
    AGG_COUNT = 2,
    AGG_MIN = 3,
    AGG_MAX = 4,
    AGG_SUM = 5,
    AGG_AVG = 6,
    //AGG_VAR = 7,
    //AGG_COVAR = 8,
    //AGG_STDDEV = 9,
    //AGG_CORR = 10,
    //AGG_ARG_MIN = 11,
    //AGG_ARG_MAX = 12,
    //AGG_COUNT_DISTINCT = 13,
    //AGG_QUANTILES = 14,
    //AGG_TOP_COUNT = 15,
    //AGG_TOP_SUM = 16,
    AGG_NUM_ROWS = 17,
};
struct GroupByOptions: public arrow::compute::ScalarAggregateOptions {
    struct Assign {
        AggFunctionId function = AggFunctionId::AGG_UNSPECIFIED;
        std::string result_column;
        std::vector<std::string> arguments;
    };

    std::shared_ptr<arrow::Schema> schema;
    std::vector<Assign> assigns;
    bool has_nullable_key = true;
};
}   // namespace CH
#endif

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_SCAN

namespace NKikimr::NArrow::NSSA::NAggregation {

CH::AggFunctionId TWithKeysAggregationOption::GetHouseFunction(const EAggregate op) {
    switch (op) {
        case EAggregate::Some:
            return CH::AggFunctionId::AGG_ANY;
        case EAggregate::Count:
            return CH::AggFunctionId::AGG_COUNT;
        case EAggregate::Min:
            return CH::AggFunctionId::AGG_MIN;
        case EAggregate::Max:
            return CH::AggFunctionId::AGG_MAX;
        case EAggregate::Sum:
            return CH::AggFunctionId::AGG_SUM;
        case EAggregate::NumRows:
            return CH::AggFunctionId::AGG_NUM_ROWS;
        default:
            break;
    }
    return CH::AggFunctionId::AGG_UNSPECIFIED;
}

TString TWithKeysAggregationOption::DebugString() const {
    TStringBuilder sb;
    std::vector<ui32> ids;
    for (auto&& i : Inputs) {
        ids.emplace_back(i.GetColumnId());
    }
    sb << "{" << Output.GetColumnId() << "(" << AggregationId << ")" << ":[" << JoinSeq(",", ids) << "]}";
    return sb;
}

TConclusion<TExecutionResult> TWithKeysAggregationProcessor::DoExecute(
    const TProcessorContext& context, const TExecutionNodeContext& /*nodeContext*/) const {
    CH::GroupByOptions funcOpts;
    funcOpts.assigns.reserve(AggregationKeys.size() + Aggregations.size());
    funcOpts.has_nullable_key = false;

    std::vector<arrow::Datum> batch;
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::set<ui32> fieldsUsage;
    for (auto& key : AggregationKeys) {
<<<<<<< HEAD
        AFL_VERIFY(fieldsUsage.emplace(key.GetColumnId()).second);
=======
        YDB_LOG_VERIFY_OR_THROW(fieldsUsage.emplace(key.GetColumnId()).second);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        batch.emplace_back(context.GetResources().GetArrayVerified(key.GetColumnId()));
        fields.emplace_back(context.GetResources().GetFieldVerified(key.GetColumnId()));
        funcOpts.assigns.emplace_back(CH::GroupByOptions::Assign{ .result_column = ::ToString(key.GetColumnId()) });

        if (!funcOpts.has_nullable_key) {
            arrow::Datum res = batch.back();
            if (res.is_array()) {
                funcOpts.has_nullable_key = res.array()->MayHaveNulls();
            } else {
                return TConclusionStatus::Fail("GROUP BY may be for record batch only.");
            }
        }
    }
    for (auto& aggr : Aggregations) {
        const CH::GroupByOptions::Assign gbAssign = [&aggr]() {
            CH::GroupByOptions::Assign descr;
            descr.function = TWithKeysAggregationOption::GetHouseFunction(aggr.GetAggregationId());
            descr.result_column = ::ToString(aggr.GetOutput().GetColumnId());
            descr.arguments.reserve(aggr.GetInputs().size());

            for (auto& colName : aggr.GetInputs()) {
                descr.arguments.push_back(::ToString(colName.GetColumnId()));
            }
            return descr;
        }();

        funcOpts.assigns.emplace_back(gbAssign);
        for (auto&& i : aggr.GetInputs()) {
            if (fieldsUsage.emplace(i.GetColumnId()).second) {
                batch.emplace_back(context.GetResources().GetArrayVerified(i.GetColumnId()));
                fields.emplace_back(context.GetResources().GetFieldVerified(i.GetColumnId()));
            }
        }
    }

    funcOpts.schema = std::make_shared<arrow::Schema>(fields);

    auto gbRes = arrow::compute::CallFunction(GetHouseGroupByName(), batch, &funcOpts, GetCustomExecContext());
    if (!gbRes.ok()) {
        return TConclusionStatus::Fail(gbRes.status().ToString());
    }
    auto gbBatch = (*gbRes).record_batch();
    context.MutableResources().Remove(AggregationKeys);

    for (auto& assign : funcOpts.assigns) {
        auto column = gbBatch->GetColumnByName(assign.result_column);
        if (!column) {
            return TConclusionStatus::Fail("No expected column in GROUP BY result.");
        }
        if (auto columnId = TryFromString<ui32>(assign.result_column)) {
            context.MutableResources().AddCalculated(*columnId, column);
        } else {
            return TConclusionStatus::Fail("Incorrect column id from name: " + assign.result_column);
        }
    }
    return TExecutionResult::Done();
}

TConclusion<std::shared_ptr<TWithKeysAggregationProcessor>> TWithKeysAggregationProcessor::TBuilder::Finish() {
<<<<<<< HEAD
    AFL_VERIFY(!Finished);
=======
    YDB_LOG_VERIFY_OR_THROW(!Finished);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    Finished = true;
    if (Keys.empty()) {
        return TConclusionStatus::Fail("no keys for aggregation");
    }
    if (Aggregations.empty()) {
        return TConclusionStatus::Fail("no aggregations");
    }
    std::set<ui32> input;
    std::set<ui32> output;
    for (auto&& i : Keys) {
        input.emplace(i.GetColumnId());
    }
    for (auto&& i : Aggregations) {
        for (auto&& inp : i.GetInputs()) {
            input.emplace(inp.GetColumnId());
        }
        output.emplace(i.GetOutput().GetColumnId());
    }
    std::vector<TColumnChainInfo> inputChainColumns;
    for (auto&& i : input) {
        inputChainColumns.emplace_back(i);
    }
    std::vector<TColumnChainInfo> outputChainColumns;
    for (auto&& i : output) {
        outputChainColumns.emplace_back(i);
    }
    return std::shared_ptr<TWithKeysAggregationProcessor>(new TWithKeysAggregationProcessor(
        std::move(inputChainColumns), std::move(outputChainColumns), std::move(Keys), std::move(Aggregations)));
}

TConclusionStatus TWithKeysAggregationProcessor::TBuilder::AddGroupBy(
    const std::vector<TColumnChainInfo>& input, const TColumnChainInfo& output, const EAggregate aggrType) {
    if (input.size() > 1) {
        return TConclusionStatus::Fail("a lot of columns for aggregation: " + JoinSeq(", ", input));
    }
<<<<<<< HEAD
    AFL_VERIFY(!Finished);
=======
    YDB_LOG_VERIFY_OR_THROW(!Finished);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    Aggregations.emplace_back(input, output, aggrType);
    return TConclusionStatus::Success();
}

TConclusion<TFunctionResult> TAggregateFunction::Call(const TExecFunctionContext& context, const TAccessorsCollection& resources) const {
    if (context.GetColumns().size() == 0 && AggregationType == NAggregation::EAggregate::NumRows) {
        auto rc = resources.GetRecordsCountActualOptional();
        if (!rc) {
            return TConclusionStatus::Fail("resources hasn't info about records count actual");
        } else {
            return TFunctionResult(std::make_shared<arrow::UInt64Scalar>(*rc));
        }
    } else {
        return TBase::Call(context, resources);
    }
}

namespace {
class TResultsAggregator: public IResourcesAggregator {
private:
    const TColumnChainInfo ColumnInfo;
    const EAggregate AggregationType;
    virtual TConclusionStatus DoExecute(
        const std::vector<std::unique_ptr<TAccessorsCollection>>& sources, TAccessorsCollection& collectionResult) const override {
        std::vector<const arrow::Scalar*> scalars;
        std::optional<arrow::Type::type> type;
        for (auto&& i : sources) {
<<<<<<< HEAD
            AFL_VERIFY(i);
            const auto& scalar = i->GetConstantScalarVerified(ColumnInfo.GetColumnId());
            if (!type) {
                type = scalar->type->id();
            } else {
                AFL_VERIFY(*type == scalar->type->id());
=======
            YDB_LOG_VERIFY_OR_FAIL(i,
                {"event", "aggregation_source_is_null"},
                {"column_id", ColumnInfo.GetColumnId()});
            const auto& scalar = i->GetConstantScalarOptional(ColumnInfo.GetColumnId());
            YDB_LOG_VERIFY_OR_FAIL(scalar,
                {"event", "aggregation_partial_result_not_found"},
                {"column_id", ColumnInfo.GetColumnId()});
            if (!type) {
                type = scalar->type->id();
            } else {
                // Partial results of the same aggregate from different sources have to agree on the type.
                YDB_LOG_VERIFY_OR_FAIL(*type == scalar->type->id(),
                    {"event", "aggregation_partial_result_type_mismatch"},
                    {"column_id", ColumnInfo.GetColumnId()},
                    {"type", (int)*type},
                    {"other_type", (int)scalar->type->id()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            }
            scalars.emplace_back(scalar.get());
        }
        TString errorMessage;
        if (!NArrow::SwitchType(*type, [&](const auto& type) {
                using TWrap = std::decay_t<decltype(type)>;
                using TScalarType = typename TWrap::TScalar;
                std::optional<typename TWrap::ValueType> result;
                for (auto&& i : scalars) {
                    const typename TWrap::ValueType value = type.GetValue(*static_cast<const TScalarType*>(i));
                    if (!i->is_valid) {
                        continue;
                    }
                    if (!result) {
                        result = value;
                    } else {
                        switch (AggregationType) {
                            case EAggregate::Some:
                                break;
                            case EAggregate::Unspecified:
                            case EAggregate::Count:
                            case EAggregate::NumRows:
<<<<<<< HEAD
                                AFL_VERIFY(false);
=======
                                YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                            case EAggregate::Sum:
                                if constexpr (TWrap::IsCType) {
                                    *result += value;
                                }
                                if constexpr (TWrap::IsStringView) {
                                    errorMessage = "cannot sum string views";
                                    return false;
                                }
                                break;
                            case EAggregate::Max:
                                if (*result < value) {
                                    result = value;
                                }
                                break;
                            case EAggregate::Min:
                                if (value < *result) {
                                    result = value;
                                }
                                break;
                        }
                    }
                }
                if (result) {
                    collectionResult.AddCalculated(ColumnInfo.GetColumnId(),
                        NAccessor::TTrivialArray::BuildArrayFromScalar(type.BuildScalar(*result, scalars.front()->type)));
                } else {
                    collectionResult.AddCalculated(ColumnInfo.GetColumnId(),
                        NAccessor::TTrivialArray::BuildArrayFromScalar(std::make_shared<TScalarType>(scalars.front()->type)));
                }
                return true;
            })) {
            return TConclusionStatus::Fail(errorMessage);
        }
        collectionResult.TakeSequenceFrom(*sources.front());
        return TConclusionStatus::Success();
    }

public:
    TResultsAggregator(const TColumnChainInfo& column, const EAggregate aggrType)
        : ColumnInfo(column)
        , AggregationType(aggrType) {
    }
};

}   // namespace

std::shared_ptr<IResourcesAggregator> TAggregateFunction::BuildResultsAggregator(const TColumnChainInfo& output) const {
<<<<<<< HEAD
    AFL_VERIFY(!GetFunctionOptions());
=======
    YDB_LOG_VERIFY_OR_THROW(!GetFunctionOptions());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return std::make_shared<TResultsAggregator>(output, TAggregationsHelper::GetSecondaryAggregationId(AggregationType));
}

namespace {
class TResultsAggregatorWithKeys: public IResourcesAggregator {
public:
    class TColumnAggregationInfo {
    private:
        const TColumnChainInfo ColumnInfo;
        const EAggregate AggregationType;

    public:
        const TColumnChainInfo& GetColumnInfo() const {
            return ColumnInfo;
        }
        EAggregate GetAggregationType() const {
            return AggregationType;
        }

        TColumnAggregationInfo(const TColumnChainInfo columnInfo, const EAggregate aggregationType)
            : ColumnInfo(columnInfo)
            , AggregationType(aggregationType) {
        }
    };

private:
    const std::vector<TColumnChainInfo> KeyColumns;
    const std::vector<TColumnAggregationInfo> Aggregations;

    TConclusion<std::shared_ptr<arrow::Array>> BuildColumn(const ui32 keysCount, const TColumnAggregationInfo& aggr,
        const std::vector<std::unique_ptr<TAccessorsCollection>>& sources, const std::vector<std::vector<ui32>>& decoder) const {
        std::vector<const IChunkedArray*> arrays;
        std::optional<arrow::Type::type> type;
        for (ui32 sourceIdx = 0; sourceIdx < sources.size(); ++sourceIdx) {
            auto& source = sources[sourceIdx];
<<<<<<< HEAD
            const auto& acc = source->GetAccessorVerified(aggr.GetColumnInfo().GetColumnId());
            AFL_VERIFY(acc->GetRecordsCount() == decoder[sourceIdx].size())("count", acc->GetRecordsCount());
=======
            const auto& acc = source->GetAccessorOptional(aggr.GetColumnInfo().GetColumnId());
            YDB_LOG_VERIFY_OR_FAIL(acc,
                {"event", "aggregation_partial_result_not_found"},
                {"column_id", aggr.GetColumnInfo().GetColumnId()},
                {"source_idx", sourceIdx});
            YDB_LOG_VERIFY_OR_FAIL(acc->GetRecordsCount() == decoder[sourceIdx].size(),
                {"event", "aggregation_partial_result_count_mismatch"},
                {"column_id", aggr.GetColumnInfo().GetColumnId()},
                {"count", acc->GetRecordsCount()},
                {"keys", decoder[sourceIdx].size()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            arrays.emplace_back(acc.get());
            if (!type) {
                type = acc->GetDataType()->id();
            } else {
<<<<<<< HEAD
                AFL_VERIFY(*type == acc->GetDataType()->id());
=======
                YDB_LOG_VERIFY_OR_FAIL(*type == acc->GetDataType()->id(),
                    {"event", "aggregation_partial_result_type_mismatch"},
                    {"column_id", aggr.GetColumnInfo().GetColumnId()},
                    {"type", (int)*type},
                    {"other_type", (int)acc->GetDataType()->id()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            }
        }
        std::shared_ptr<arrow::Array> arrResult;
        TString errorMessage;
        if (!NArrow::SwitchType(*type, [&](const auto& type) {
                using TWrap = std::decay_t<decltype(type)>;
                using TArrayType = typename TWrap::TArray;
                std::vector<std::optional<typename TWrap::ValueType>> result;
                result.resize(keysCount);
                for (ui32 sourceIdx = 0; sourceIdx < arrays.size(); ++sourceIdx) {
                    auto& source = arrays[sourceIdx];
                    auto addr = source->GetChunkSlow(0);
<<<<<<< HEAD
                    AFL_VERIFY((ui32)addr.GetArray()->length() == decoder[sourceIdx].size());
=======
                    if ((ui32)addr.GetArray()->length() != decoder[sourceIdx].size()) {
                        errorMessage = TStringBuilder() << "aggregation partial result is chunked: " << addr.GetArray()->length()
                                                        << " of " << decoder[sourceIdx].size() << " records in the first chunk";
                        return false;
                    }
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                    const auto& sourceDecoder = decoder[sourceIdx];
                    const auto& arrWithType = *static_cast<const TArrayType*>(addr.GetArray().get());
                    for (ui32 decoderIdx = 0; decoderIdx < sourceDecoder.size(); ++decoderIdx) {
                        const typename TWrap::ValueType value = type.GetValue(arrWithType, decoderIdx);
                        if (!result[sourceDecoder[decoderIdx]]) {
                            if (!arrWithType.IsNull(decoderIdx)) {
                                result[sourceDecoder[decoderIdx]] = value;
                            }
                        } else {
                            switch (aggr.GetAggregationType()) {
                                case EAggregate::Some:
                                    break;
                                case EAggregate::Unspecified:
                                case EAggregate::Count:
                                case EAggregate::NumRows:
<<<<<<< HEAD
                                    AFL_VERIFY(false);
=======
                                    YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                                case EAggregate::Sum:
                                    if constexpr (TWrap::IsCType) {
                                        *result[sourceDecoder[decoderIdx]] += value;
                                    }
                                    if constexpr (TWrap::IsStringView) {
                                        errorMessage = "cannot sum string views";
                                        return false;
                                    }
                                    break;
                                case EAggregate::Max:
                                    if (*result[sourceDecoder[decoderIdx]] < value) {
                                        result[sourceDecoder[decoderIdx]] = value;
                                    }
                                    break;
                                case EAggregate::Min:
                                    if (value < *result[sourceDecoder[decoderIdx]]) {
                                        result[sourceDecoder[decoderIdx]] = value;
                                    }
                                    break;
                            }
                        }
                    }
                }
                auto builder = NArrow::MakeBuilder(arrays.front()->GetDataType());
                for (auto&& i : result) {
                    if (!i) {
                        TStatusValidator::ValidateOrThrow(builder->AppendNull());
                    } else {
                        type.AppendValue(*builder, *i);
                    }
                }
                arrResult = NArrow::FinishBuilder(std::move(builder));
                return true;
            })) {
            return TConclusionStatus::Fail(errorMessage);
        }
        return arrResult;
    }

    virtual TConclusionStatus DoExecute(
        const std::vector<std::unique_ptr<TAccessorsCollection>>& sources, TAccessorsCollection& collectionResult) const override {
        ui32 reserveCount = 0;
        for (auto&& i : sources) {
            reserveCount += i->GetRecordsCountActualVerified();
        }
        ui64 countCapacity = 4096;
        while (countCapacity < 3 * reserveCount) {
            countCapacity *= 2;
<<<<<<< HEAD
            AFL_VERIFY(countCapacity < (1llu << 30));
=======
            YDB_LOG_VERIFY_OR_FAIL(countCapacity < (1llu << 30),
                {"event", "aggregation_keys_capacity_overflow"},
                {"records", reserveCount});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
        std::deque<std::vector<std::shared_ptr<arrow::Array>>> arraysStorage;
        std::vector<std::vector<ui32>> decoder;
        decoder.resize(sources.size());
        std::vector<std::unique_ptr<arrow::ArrayBuilder>> keyBuilders;
        std::vector<arrow::Type::type> types;
        types.resize(KeyColumns.size());
        keyBuilders.resize(KeyColumns.size());
        ui32 keysCount = 0;
        {
            NMiniKQL::TRobinHoodHashFixedMap<TReplaceKeyHashable, ui32> keyToIndex(countCapacity);
            for (ui32 sourceIdx = 0; sourceIdx < sources.size(); ++sourceIdx) {
                auto& source = sources[sourceIdx];
<<<<<<< HEAD
                AFL_VERIFY(source);
=======
                YDB_LOG_VERIFY_OR_FAIL(source,
                    {"event", "aggregation_source_is_null"},
                    {"source_idx", sourceIdx});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                arraysStorage.emplace_back(std::vector<std::shared_ptr<arrow::Array>>());
                auto& keyArrays = arraysStorage.back();
                ui32 cIdx = 0;
                std::optional<ui32> count;
                for (auto&& c : KeyColumns) {
                    YDB_LOG_VERIFY_OR_FAIL(source->GetAccessorOptional(c.GetColumnId()),
                        {"event", "aggregation_key_not_found"},
                        {"column_id", c.GetColumnId()},
                        {"source_idx", sourceIdx});
                    auto arr = source->GetArrayVerified(c.GetColumnId());
                    if (!types[cIdx]) {
                        types[cIdx] = arr->type()->id();
                        keyBuilders[cIdx] = NArrow::MakeBuilder(arr->type());
                    } else {
<<<<<<< HEAD
                        AFL_VERIFY(types[cIdx] == arr->type()->id());
=======
                        YDB_LOG_VERIFY_OR_FAIL(types[cIdx] == arr->type()->id(),
                            {"event", "aggregation_key_type_mismatch"},
                            {"column_id", c.GetColumnId()},
                            {"type", (int)types[cIdx]},
                            {"other_type", (int)arr->type()->id()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                    }
                    keyArrays.emplace_back(arr);
                    if (!count) {
                        count = arr->length();
                    } else {
<<<<<<< HEAD
                        AFL_VERIFY(*count == arr->length());
                    }
                    ++cIdx;
                }
                AFL_VERIFY(count);
=======
                        YDB_LOG_VERIFY_OR_FAIL(*count == arr->length(),
                            {"event", "aggregation_key_count_mismatch"},
                            {"column_id", c.GetColumnId()},
                            {"count", *count},
                            {"other_count", arr->length()});
                    }
                    ++cIdx;
                }
                YDB_LOG_VERIFY_OR_FAIL(count,
                    {"event", "aggregation_without_keys"},
                    {"source_idx", sourceIdx});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                decoder[sourceIdx].resize(*count);
                TReplaceKeyHashable pos(keyArrays, 0, types);
                while (!pos.IsFinished()) {
                    bool isNew;
                    auto* it = keyToIndex.Insert(pos, isNew);
                    if (isNew) {
                        keyToIndex.RestorePayload(it, keysCount);
                        ++keysCount;
                        ui32 idx = 0;
                        for (auto&& k : keyArrays) {
<<<<<<< HEAD
                            AFL_VERIFY(NArrow::Append(*keyBuilders[idx], types[idx], *k, pos.GetPosition()));
=======
                            YDB_LOG_VERIFY_OR_FAIL(NArrow::Append(*keyBuilders[idx], types[idx], *k, pos.GetPosition()),
                                {"event", "aggregation_key_append_failed"},
                                {"column_id", KeyColumns[idx].GetColumnId()},
                                {"type", (int)types[idx]});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                            ++idx;
                        }
                    }
                    ui32 keyIndex;
                    keyToIndex.SavePayload(it, keyIndex);
                    decoder[sourceIdx][pos.GetPosition()] = keyIndex;
                    pos.Next();
                    if (isNew) {
                        keyToIndex.CheckGrow();
                    }
                }
            }
        }
        for (auto&& a : Aggregations) {
            auto conclusion = BuildColumn(keysCount, a, sources, decoder);
            if (conclusion.IsFail()) {
                return conclusion;
            }
            collectionResult.AddCalculated(a.GetColumnInfo().GetColumnId(), conclusion.DetachResult());
        }
        {
            ui32 idx = 0;
            for (auto&& k : KeyColumns) {
                collectionResult.AddCalculated(k.GetColumnId(), NArrow::FinishBuilder(std::move(keyBuilders[idx])));
                ++idx;
            }
        }
        collectionResult.TakeSequenceFrom(*sources.front());
        return TConclusionStatus::Success();
    }

public:
    TResultsAggregatorWithKeys(std::vector<TColumnChainInfo>&& keyColumns, std::vector<TColumnAggregationInfo>&& aggregations)
        : KeyColumns(std::move(keyColumns))
        , Aggregations(std::move(aggregations)) {
<<<<<<< HEAD
        AFL_VERIFY(KeyColumns.size());
=======
        YDB_LOG_VERIFY_OR_THROW(KeyColumns.size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
};
}   // namespace

std::shared_ptr<IResourcesAggregator> TWithKeysAggregationProcessor::BuildResultsAggregator() const {
    std::vector<TColumnChainInfo> input = AggregationKeys;
    std::vector<TResultsAggregatorWithKeys::TColumnAggregationInfo> aggrOptions;
    for (auto&& i : Aggregations) {
        aggrOptions.emplace_back(i.GetOutput(), i.GetSecondaryAggregationId());
    }
    return std::make_shared<TResultsAggregatorWithKeys>(std::move(input), std::move(aggrOptions));
}

}   // namespace NKikimr::NArrow::NSSA::NAggregation
