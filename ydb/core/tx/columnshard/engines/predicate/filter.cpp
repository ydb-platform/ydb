#include "filter.h"

#include <ydb/core/formats/arrow/arrow_batch_builder.h>
#include <ydb/core/formats/arrow/serializer/native.h>
#include <ydb/core/tx/sharding/sharding.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/formats/arrow/switch/switch_type.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_SCAN

namespace NKikimr::NOlap {

bool TPKRangesFilter::MayMatchSharding(const std::shared_ptr<arrow::Schema>& pkSchema, const NSharding::IGranuleShardingLogic& sharding) const {
    if (IsEmpty()) {
        return true;
    }

    ui32 requiredPrefix = 0;
    for (const auto& name : sharding.GetColumnNames()) {
        const int index = pkSchema->GetFieldIndex(name);
        if (index < 0) {
            return true;
        }
        requiredPrefix = std::max(requiredPrefix, static_cast<ui32>(index + 1));
    }
    if (!requiredPrefix) {
        return true;
    }

    for (const auto& range : SortedRanges) {
        const auto& from = range.GetPredicateFrom();
        const auto& to = range.GetPredicateTo();
        if (from.NumColumns() < requiredPrefix || to.NumColumns() < requiredPrefix) {
            return true;
        }
        const auto& left = from.GetSortableBatchPosition();
        const auto& right = to.GetSortableBatchPosition();
        for (ui32 i = 0; i < requiredPrefix; ++i) {
            const auto& field = pkSchema->field(i);
            const auto& leftField = left.GetSortFields()[i];
            const auto& rightField = right.GetSortFields()[i];
            if (leftField->name() != field->name() || rightField->name() != field->name() || !leftField->type()->Equals(field->type()) ||
                !rightField->type()->Equals(field->type())) {
                return true;
            }
        }

        // All preceding PK columns must also be fixed: equal sharding columns alone do not
        // constrain the interior of a lexicographic range. Open suffix bounds are fine.
        if (left.ComparePrefix(right, requiredPrefix) != std::partial_ordering::equivalent) {
            return true;
        }
        auto filter = sharding.GetFilter(left.SliceKeys(left.GetPosition(), 1));
        if (!filter || !filter->IsTotalDenyFilter()) {
            return true;
        }
    }
    return false;
}

NKikimr::NArrow::TColumnFilter TPKRangesFilter::BuildFilter(const std::shared_ptr<NArrow::TGeneralContainer>& data) const {
    if (IsEmpty()) {
        return NArrow::TColumnFilter::BuildAllowFilter();
    }

    auto result = NArrow::TColumnFilter::BuildDenyFilter();
    ui64 pos = 0;
    const ui64 recordsCount = data->num_rows();

    auto iteratorAt = [&](const TPredicateContainer& pred, const ui64 atPos) {
        std::vector<std::string> cols = pred.GetColumnNames();
        auto it = cols.empty() ? NArrow::NMerger::TRWSortableBatchPosition(data, 0, false)
                               : NArrow::NMerger::TRWSortableBatchPosition(data, 0, cols, {}, false);
        YDB_LOG_VERIFY(it.InitPosition(static_cast<i64>(atPos)),
            {"atPos", atPos},
            {"recordsCount", recordsCount});
        return it;
    };

    for (const auto& range : SortedRanges) {
        const ui64 initialIdx = pos;

        const ui64 beginIdx = [&]() -> ui64 {
            const auto& predFrom = range.GetPredicateFrom();
            if (predFrom.IsAll()) {
                return pos;
            }
            auto itFrom = iteratorAt(predFrom, pos);
            const auto findBegin = predFrom.FindFirstIncluded(itFrom);
            return findBegin ? findBegin->GetPosition() : recordsCount;
        }();
        YDB_LOG_VERIFY(beginIdx >= initialIdx);
        result.Add(false, beginIdx - initialIdx);
        pos = beginIdx;
        if (pos >= recordsCount) {
            break;
        }

        const ui64 endIdx = [&]() -> ui64 {
            const auto& predTo = range.GetPredicateTo();
            if (predTo.IsAll()) {
                return recordsCount;
            }
            auto itTo = iteratorAt(predTo, pos);
            const auto findEnd = predTo.FindFirstExcluded(itTo);
            return findEnd ? findEnd->GetPosition() : recordsCount;
        }();
        YDB_LOG_VERIFY(endIdx >= pos);
        result.Add(true, endIdx - pos);
        pos = endIdx;
        if (pos >= recordsCount) {
            break;
        }
    }
    if (pos < recordsCount) {
        result.Add(false, recordsCount - pos);
    }
    return result;
}

TConclusionStatus TPKRangesFilter::Add(std::optional<NOlap::TPredicate> f, std::optional<NOlap::TPredicate> t) {
    if ((!f) && (!t)) {
        return TConclusionStatus::Success();
    }
    auto fromContainerConclusion = TPredicateContainer::BuildPredicateFrom(std::move(f));
    if (fromContainerConclusion.IsFail()) {
        YDB_LOG_ERROR("",
            {"event", "add_range_filter"},
            {"problem", "incorrect from container"},
            {"from", fromContainerConclusion.GetErrorMessage()});
        return fromContainerConclusion;
    }
    auto toContainerConclusion = TPredicateContainer::BuildPredicateTo(std::move(t));
    if (toContainerConclusion.IsFail()) {
        YDB_LOG_ERROR("",
            {"event", "add_range_filter"},
            {"problem", "incorrect to container"},
            {"from", toContainerConclusion.GetErrorMessage()});
        return toContainerConclusion;
    }
    if (SortedRanges.size() && !FakeRanges) {
        if (fromContainerConclusion->CrossRanges(SortedRanges.back().GetPredicateTo())) {
            YDB_LOG_ERROR("",
                {"event", "add_range_filter"},
                {"problem", "not sorted sequence"});
            return TConclusionStatus::Fail("not sorted sequence");
        }
    }
    auto pkRangeFilterConclusion = TPKRangeFilter::Build(fromContainerConclusion.DetachResult(), toContainerConclusion.DetachResult());
    if (pkRangeFilterConclusion.IsFail()) {
        return pkRangeFilterConclusion;
    }
    if (FakeRanges) {
        FakeRanges = false;
        SortedRanges.clear();
    }
    SortedRanges.emplace_back(pkRangeFilterConclusion.DetachResult());
    return TConclusionStatus::Success();
}

TString TPKRangesFilter::DebugString() const {
    if (SortedRanges.empty()) {
        return "no_ranges";
    } else {
        TStringBuilder sb;
        for (auto&& i : SortedRanges) {
            sb << " range{" << i.DebugString() << "}";
        }
        return sb;
    }
}

std::set<ui32> TPKRangesFilter::GetColumnIds(const TIndexInfo& indexInfo) const {
    std::set<ui32> result;
    for (auto&& i : SortedRanges) {
        for (auto&& c : i.GetColumnIds(indexInfo)) {
            result.emplace(c);
        }
    }
    return result;
}

bool TPKRangesFilter::CheckPoint(const NArrow::NMerger::TSortableBatchPosition& point) const {
    for (auto&& i : SortedRanges) {
        if (i.CheckPoint(point)) {
            return true;
        }
    }
    return SortedRanges.empty();
}

TPKRangeFilter::EUsageClass TPKRangesFilter::GetUsageClass(
    const NArrow::NMerger::TSortableBatchPosition& start, const NArrow::NMerger::TSortableBatchPosition& end) const {
    if (SortedRanges.empty()) {
        return TPKRangeFilter::EUsageClass::FullUsage;
    }

    const TPredicateContainer startPredicate =
        TPredicateContainer::BuildPredicateFrom(TPredicate(NKernels::EOperation::GreaterEqual, start)).DetachResult();
    const auto rangesBegin = std::lower_bound(
        SortedRanges.begin(), SortedRanges.end(), startPredicate, [](const TPKRangeFilter& range, const TPredicateContainer& predicate) {
            return !range.GetPredicateTo().CrossRanges(predicate);
        });

    if (rangesBegin == SortedRanges.end()) {
        return TPKRangeFilter::EUsageClass::NoUsage;
    }
    return rangesBegin->GetUsageClass(start, end);
}

TPKRangesFilter::TPKRangesFilter(const std::shared_ptr<arrow::RecordBatch>& data)
    : Data(data)
    , MemoryGuard(GetMemorySize())
{
    auto range = TPKRangeFilter::Build(TPredicateContainer::BuildNullPredicateFrom(), TPredicateContainer::BuildNullPredicateTo());
    Y_ABORT_UNLESS(range.IsSuccess());
    SortedRanges.emplace_back(range.DetachResult());
}

std::shared_ptr<arrow::RecordBatch> TPKRangesFilter::SerializeToRecordBatch(const std::shared_ptr<arrow::Schema>& pkSchema) const {
    auto fullSchema = NArrow::TStatusValidator::GetValid(
        pkSchema->AddField(pkSchema->num_fields(), std::make_shared<arrow::Field>(".ydb_operation_type", arrow::uint32())));
    auto builders = NArrow::MakeBuilders(fullSchema, SortedRanges.size() * 2);
    for (auto&& i : SortedRanges) {
        i.GetPredicateFrom().AppendPointTo(builders);
        for (ui32 idx = i.GetPredicateFrom().NumColumns(); idx < (ui32)pkSchema->num_fields(); ++idx) {
            NArrow::TStatusValidator::Validate(builders[idx]->AppendNull());
        }
        NArrow::Append<arrow::UInt32Type>(*builders[pkSchema->num_fields()], (ui32)i.GetPredicateFrom().GetCompareType());

        i.GetPredicateTo().AppendPointTo(builders);
        for (ui32 idx = i.GetPredicateTo().NumColumns(); idx < (ui32)pkSchema->num_fields(); ++idx) {
            NArrow::TStatusValidator::Validate(builders[idx]->AppendNull());
        }
        NArrow::Append<arrow::UInt32Type>(*builders[pkSchema->num_fields()], (ui32)i.GetPredicateTo().GetCompareType());
    }
    return arrow::RecordBatch::Make(fullSchema, SortedRanges.size() * 2, NArrow::Finish(std::move(builders)));
}

std::shared_ptr<NKikimr::NOlap::TPKRangesFilter> TPKRangesFilter::BuildFromRecordBatchLines(const std::shared_ptr<arrow::RecordBatch>& batch) {
    std::shared_ptr<TPKRangesFilter> result = std::make_shared<TPKRangesFilter>(TPKRangesFilter(batch));
    for (ui32 i = 0; i < batch->num_rows(); ++i) {
        NArrow::NMerger::TSortableBatchPosition batchRow(batch, i, false);
        result->Add(TPredicate(NKernels::EOperation::GreaterEqual, batchRow), TPredicate(NKernels::EOperation::LessEqual, batchRow)).Validate();
    }
    return result;
}

std::shared_ptr<NKikimr::NOlap::TPKRangesFilter> TPKRangesFilter::BuildFromRecordBatchFull(
    const std::shared_ptr<arrow::RecordBatch>& batch, const std::shared_ptr<arrow::Schema>& pkSchema) {
    std::shared_ptr<TPKRangesFilter> result = std::make_shared<TPKRangesFilter>(TPKRangesFilter(batch));
    auto pkBatch = NArrow::TColumnOperator().Adapt(batch, pkSchema).DetachResult();
    auto c = batch->GetColumnByName(".ydb_operation_type");
    YDB_LOG_VERIFY(c);
    YDB_LOG_VERIFY(c->type_id() == arrow::Type::UINT32);
    auto cUi32 = static_pointer_cast<arrow::UInt32Array>(c);
    for (ui32 i = 0; i < batch->num_rows();) {
        NOlap::TPredicate pFrom = [&]() {
            auto batchRow = TPredicate::CutNulls(batch, i, pkSchema);
            NKernels::EOperation op = (NKernels::EOperation)cUi32->Value(i);
            if (op != NKernels::EOperation::Equal) {
                ++i;
            }
            if (op == NKernels::EOperation::GreaterEqual || op == NKernels::EOperation::Greater) {
                return TPredicate(op, batchRow);
            } else if (op == NKernels::EOperation::Equal) {
                return TPredicate(NKernels::EOperation::GreaterEqual, batchRow);
            } else {
                YDB_LOG_VERIFY(false);
            }
        }();
        NOlap::TPredicate pTo = [&]() {
            auto batchRow = TPredicate::CutNulls(batch, i, pkSchema);
            NKernels::EOperation op = (NKernels::EOperation)cUi32->Value(i);
            if (op == NKernels::EOperation::LessEqual || op == NKernels::EOperation::Less) {
                return TPredicate(op, batchRow);
            } else if (op == NKernels::EOperation::Equal) {
                return TPredicate(NKernels::EOperation::LessEqual, batchRow);
            } else {
                YDB_LOG_VERIFY(false);
            }
        }();
        result->Add(std::move(pFrom), std::move(pTo)).Validate();
    }
    return result;
}

std::shared_ptr<NKikimr::NOlap::TPKRangesFilter> TPKRangesFilter::BuildFromString(
    const TString& data, const std::shared_ptr<arrow::Schema>& pkSchema) {
    auto batch = NArrow::TStatusValidator::GetValid(NArrow::NSerialization::TNativeSerializer().Deserialize(data));
    return BuildFromRecordBatchFull(batch, pkSchema);
}

TString TPKRangesFilter::SerializeToString(const std::shared_ptr<arrow::Schema>& pkSchema) const {
    return NArrow::NSerialization::TNativeSerializer().SerializeFull(SerializeToRecordBatch(pkSchema));
}

TConclusion<TPKRangesFilter> TPKRangesFilter::BuildFromProto(
    const NKikimrTxDataShard::TEvKqpScan& proto, const std::vector<TNameTypeInfo>& ydbPk, const std::shared_ptr<arrow::Schema>& arrPk) {
    TRangesBuilder builder(ydbPk, arrPk);
    for (const auto& range : proto.GetRanges()) {
        builder.AddRange(TSerializedTableRange(range));
    }
    return builder.Finish();
}

void TRangesBuilder::AddRange(TSerializedTableRange&& range) {
    auto addRow = [this](TConstArrayRef<TCell> cells) -> ui32 {
        std::vector<TCell> cellsWithDefaults;
        ui32 explicitPrefixLen = 0;
        const size_t size = YdbPK.size();
        Y_ASSERT(size <= (size_t)ArrPK->num_fields());
        cellsWithDefaults.reserve(size);
        for (size_t i = 0; i < size; ++i) {
            if (i < cells.size() && !cells[i].IsNull()) {
                cellsWithDefaults.push_back(cells[i]);
                YDB_LOG_VERIFY(explicitPrefixLen == i,
                    {"serializedPrefixLen", explicitPrefixLen},
                    {"i", i});
                ++explicitPrefixLen;
            } else if (i < cells.size() && cells[i].IsNull()) {
                cellsWithDefaults.emplace_back();
                YDB_LOG_VERIFY(explicitPrefixLen == i,
                    {"serializedPrefixLen", explicitPrefixLen},
                    {"i", i});
                ++explicitPrefixLen;
            } else {
                TConclusion<TCell> defaultCell = MakeDefaultCell(YdbPK[i]);
                YDB_LOG_VERIFY(!!defaultCell);
                cellsWithDefaults.push_back(defaultCell.DetachResult());
            }
        }
        YDB_LOG_VERIFY(cellsWithDefaults.size() == YdbPK.size());
        BatchBuilder.AddRow(NKikimr::TDbTupleRef(), NKikimr::TDbTupleRef(YdbPK.data(), cellsWithDefaults.data(), cellsWithDefaults.size()));

        return explicitPrefixLen;
    };

    const ui32 leftPrefix = addRow(range.From.GetCells());
    const ui32 rightPrefix = addRow(range.To.GetCells());
    YDB_LOG_VERIFY(BatchBuilder.Rows());
    YDB_LOG_VERIFY(leftPrefix <= YdbPK.size());
    YDB_LOG_VERIFY(rightPrefix <= YdbPK.size());

    RangesInfo.emplace_back(TPredicateInfo(range.FromInclusive ? NKernels::EOperation::GreaterEqual : NKernels::EOperation::Greater, leftPrefix,
                                BatchBuilder.Rows() - 2),
        TPredicateInfo(range.ToInclusive ? NKernels::EOperation::LessEqual : NKernels::EOperation::Less, rightPrefix, BatchBuilder.Rows() - 1));
}

TConclusion<TPKRangesFilter> TRangesBuilder::Finish() {
    if (RangesInfo.empty()) {
        return TPKRangesFilter::BuildEmpty();
    }

    auto batch = BatchBuilder.FlushBatch(false, false);
    TPKRangesFilter result(batch);
    auto fieldNames = ArrPK->field_names();
    for (const auto& range : RangesInfo) {
        auto status = result.Add(range.first.BuildPredicate(ArrPK, batch), range.second.BuildPredicate(ArrPK, batch));
        if (status.IsFail()) {
            return status;
        }
    }
    return result;
}

namespace {
template <typename T>
TCell MakeDefaultCellByPrimitiveType() {
    if constexpr (sizeof(T) <= TCell::MaxInlineSize()) {
        return TCell::Make<T>(T());
    } else {
        alignas(T) static const T kDefault{};
        return TCell(reinterpret_cast<const char*>(&kDefault), sizeof(T));
    }
}

}   // namespace

TConclusion<TCell> TRangesBuilder::MakeDefaultCell(const NScheme::TTypeInfo typeInfo) {
    switch (typeInfo.GetTypeId()) {
        case NScheme::NTypeIds::Bool:
            return MakeDefaultCellByPrimitiveType<bool>();
        case NScheme::NTypeIds::Int8:
            return MakeDefaultCellByPrimitiveType<i8>();
        case NScheme::NTypeIds::Uint8:
            return MakeDefaultCellByPrimitiveType<ui8>();
        case NScheme::NTypeIds::Int16:
            return MakeDefaultCellByPrimitiveType<i16>();
        case NScheme::NTypeIds::Date:
        case NScheme::NTypeIds::Uint16:
            return MakeDefaultCellByPrimitiveType<ui16>();
        case NScheme::NTypeIds::Int32:
        case NScheme::NTypeIds::Date32:
            return MakeDefaultCellByPrimitiveType<i32>();
        case NScheme::NTypeIds::Datetime:
        case NScheme::NTypeIds::Uint32:
            return MakeDefaultCellByPrimitiveType<ui32>();
        case NScheme::NTypeIds::Int64:
            return MakeDefaultCellByPrimitiveType<i64>();
        case NScheme::NTypeIds::Uint64:
            return MakeDefaultCellByPrimitiveType<ui64>();
        case NScheme::NTypeIds::Float:
            return MakeDefaultCellByPrimitiveType<float>();
        case NScheme::NTypeIds::Double:
            return MakeDefaultCellByPrimitiveType<double>();
        case NScheme::NTypeIds::Utf8:
        case NScheme::NTypeIds::Json:
            return TCell(Default<TString>().data(), Default<TString>().size());
        case NScheme::NTypeIds::String:
        case NScheme::NTypeIds::String4k:
        case NScheme::NTypeIds::String2m:
        case NScheme::NTypeIds::Yson:
        case NScheme::NTypeIds::DyNumber:
        case NScheme::NTypeIds::JsonDocument:
            return TCell(Default<TString>().data(), Default<TString>().size());
        case NScheme::NTypeIds::Timestamp:
            return MakeDefaultCellByPrimitiveType<ui64>();
        case NScheme::NTypeIds::Interval:
            return MakeDefaultCellByPrimitiveType<i64>();
        case NScheme::NTypeIds::Decimal:
            return MakeDefaultCellByPrimitiveType<std::pair<ui64, i64>>();
        case NScheme::NTypeIds::Uuid:
            return MakeDefaultCellByPrimitiveType<ui16>();

        case NScheme::NTypeIds::Datetime64:
        case NScheme::NTypeIds::Timestamp64:
        case NScheme::NTypeIds::Interval64:
            return MakeDefaultCellByPrimitiveType<i64>();

        case NScheme::NTypeIds::PairUi64Ui64:
        case NScheme::NTypeIds::ActorId:
        case NScheme::NTypeIds::StepOrderId:
            break;   // Deprecated types

        case NScheme::NTypeIds::Pg:
            switch (NPg::PgTypeIdFromTypeDesc(typeInfo.GetPgTypeDesc())) {
                case INT2OID:
                    return MakeDefaultCellByPrimitiveType<i16>();
                case INT4OID:
                    return MakeDefaultCellByPrimitiveType<i32>();
                case INT8OID:
                    return MakeDefaultCellByPrimitiveType<i64>();
                case FLOAT4OID:
                    return MakeDefaultCellByPrimitiveType<float>();
                case FLOAT8OID:
                    return MakeDefaultCellByPrimitiveType<double>();
                case BYTEAOID:
                    return TCell(Default<TString>().data(), Default<TString>().size());
                case TEXTOID:
                    return TCell(Default<TString>().data(), Default<TString>().size());
                default:
                    break;
            }
            break;
    }
    return TConclusionStatus::Fail(TStringBuilder() << "Unsupported type: " << NScheme::TypeName(typeInfo.GetTypeId()));
}

}   // namespace NKikimr::NOlap
