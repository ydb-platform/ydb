#include "minmax_utils.h"

#include <ydb/core/formats/arrow/program/functions.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/arrow_kernels/operations.h>
#include <ydb/library/formats/arrow/scalar/serialization.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_base.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/c/bridge.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/chunked_array.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/compute/api_aggregate.h>
#include <contrib/libs/apache/arrow_next/cpp/src/arrow/array/util.h>
#include <contrib/libs/apache/arrow_next/cpp/src/arrow/c/bridge.h>
#include <contrib/libs/apache/arrow_next/cpp/src/arrow/compute/api_aggregate.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor {

TMinMax TMinMax::Compute(std::shared_ptr<arrow::Array> arr) {
    if (arr->type_id() == arrow::Type::DURATION) {
        // Arrow min_max has no duration kernel. Counts in the same unit preserve ordering.
        const auto bounds = Compute(arr->View(arrow::int64()).ValueOrDie());
        const auto& type = arr->type();
        return *arrow::StructScalar::Make({ bounds.Min()->CastTo(type).ValueOrDie(), bounds.Max()->CastTo(type).ValueOrDie() }, { "min", "max" })
                    .ValueOrDie();
    }

    struct ArrowArray c_array;
    struct ArrowSchema c_schema;
    namespace arrow5 = arrow;

    arrow5::Status export_status = arrow5::ExportArray(*arr, &c_array, &c_schema);
<<<<<<< HEAD
    AFL_VERIFY(export_status.ok())("error", export_status.ToString());
=======
    YDB_LOG_VERIFY_OR_THROW(export_status.ok(),
        {"error", export_status});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))

    auto import_result = arrow20::ImportArray(&c_array, &c_schema).ValueOrDie();

    auto scalar20 = arrow20::compute::MinMax(import_result).ValueOrDie().scalar();

    auto new_array = arrow20::MakeArrayFromScalar(*scalar20, 1).ValueOrDie();

    arrow20::Status export_status20 = arrow20::ExportArray(*new_array, &c_array, &c_schema);
<<<<<<< HEAD
    AFL_VERIFY(export_status20.ok())("error", export_status20.ToString());

    auto import_result5 = arrow5::ImportArray(&c_array, &c_schema).ValueOrDie();
    auto res= *dynamic_cast<arrow5::StructScalar*>(import_result5->GetScalar(0).ValueOrDie().get());
    AFL_VERIFY(res.type->field(0)->name() == "min");
    AFL_VERIFY(res.type->field(1)->name() == "max");
=======
    YDB_LOG_VERIFY_OR_THROW(export_status20.ok(),
        {"error", export_status20});

    auto import_result5 = arrow5::ImportArray(&c_array, &c_schema).ValueOrDie();
    auto res= *dynamic_cast<arrow5::StructScalar*>(import_result5->GetScalar(0).ValueOrDie().get());
    YDB_LOG_VERIFY_OR_THROW(res.type->field(0)->name() == "min");
    YDB_LOG_VERIFY_OR_THROW(res.type->field(1)->name() == "max");
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return res;
}

std::shared_ptr<arrow::DataType> TMinMax::ElementType() const {
<<<<<<< HEAD
    AFL_VERIFY(Min()->type->Equals(Max()->type))("details", "inconsistent TMinMax state");
=======
    YDB_LOG_VERIFY_OR_THROW(Min()->type->Equals(Max()->type),
        {"details", "inconsistent TMinMax state"});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return Min()->type;
}

TMinMax TMinMax::Compute(std::shared_ptr<arrow::ChunkedArray> arr) {
    auto res = TMinMax::MakeNull(arr->type());
    for (const auto& chunk : arr->chunks()) {
        res.UniteWith(Compute(chunk));
    }
    return res;
}

using TSizeType = ui32;
constexpr char NullTMinMaxFlag = '0';
// Older binaries stored this single byte as the index payload when the indexed column was absent from the data
// being indexed (TIndexByColumns::DoBuildIndexOptional). Such a column holds no values, i.e. the min/max is null.
constexpr char LegacyAbsentColumnFlag = '\0';

TMinMax TMinMax::FromBinaryString(std::string_view data, const std::shared_ptr<arrow::DataType>& fieldType) {
<<<<<<< HEAD
    AFL_VERIFY(!data.empty())("details", "empty binary minmax payload");
    if (data[0] == NullTMinMaxFlag) {
        AFL_VERIFY(data.size() == 1);
=======
    YDB_LOG_VERIFY_OR_THROW(!data.empty(),
        {"details", "empty binary minmax payload"});
    if (data[0] == NullTMinMaxFlag) {
        YDB_LOG_VERIFY_OR_THROW(data.size() == 1);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return MakeNull(fieldType);
    }
    if (data.size() == 1 && data[0] == LegacyAbsentColumnFlag) {
        return MakeNull(fieldType);
    }
    std::vector<std::shared_ptr<arrow::Scalar>> fields;
    ui64 offset = 1;
    auto readNext = [&] {
        TSizeType size = 0;
<<<<<<< HEAD
        AFL_VERIFY(offset <= data.size() && sizeof(TSizeType) <= data.size() - offset )("details",
                                                               Sprintf("out of bounds read, data.size(): %i, current_offset: %i, read size: %i",
                                                                   data.size(), offset, sizeof(TSizeType)));
        memcpy(&size, data.data() + offset, sizeof(size));
        offset += sizeof(TSizeType);
        AFL_VERIFY(offset <= data.size() && size <= data.size() - offset)(
                                                  "details", Sprintf("out of bounds read, data.size(): %i, current_offset: %i, read size: %i",
                                                                 data.size(), offset, size));
=======
        YDB_LOG_VERIFY_OR_THROW(offset <= data.size() && sizeof(TSizeType) <= data.size() - offset,
            {"details", Sprintf("out of bounds read, data.size(): %i, current_offset: %i, read size: %i",
                                                                   data.size(), offset, sizeof(TSizeType))});
        memcpy(&size, data.data() + offset, sizeof(size));
        offset += sizeof(TSizeType);
        YDB_LOG_VERIFY_OR_THROW(offset <= data.size() && size <= data.size() - offset,
            {"details", Sprintf("out of bounds read, data.size(): %i, current_offset: %i, read size: %i",
                                                                 data.size(), offset, size)});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        auto res = NArrow::NScalar::TSerializer::DeserializeFromStringWithPayload(
            TStringBuf{ data.data() + offset, data.data() + offset + size }, fieldType)
                       .DetachResult();
        offset += size;
        return res;
    };
    fields.push_back(readNext());
    fields.push_back(readNext());
    return *arrow::StructScalar::Make(fields, { "min", "max" }).ValueOrDie();
}

TString TMinMax::ToBinaryString() const {
    if (IsNull()) {
        return std::string{ NullTMinMaxFlag };
    }
    TString res;
    res.push_back(NullTMinMaxFlag + 1);
    TString minSerialized = NArrow::NScalar::TSerializer::SerializePayloadToString(Min()).DetachResult();
    TString maxSerialized = NArrow::NScalar::TSerializer::SerializePayloadToString(Max()).DetachResult();
    auto writeNext = [&](TStringBuf data) {
        TSizeType dataSize = data.size();
        ui64 resSize = res.size();
        res.resize(resSize + sizeof(TSizeType));
        memcpy(res.MutRef().data() + resSize, &dataSize, sizeof(TSizeType));
        res.append(data);
    };
    writeNext(minSerialized);
    writeNext(maxSerialized);
    return res;
}

bool TMinMax::IsNull() const {
<<<<<<< HEAD
    AFL_VERIFY(Min()->is_valid == Max()->is_valid)("details", "inconsistent state");
=======
    YDB_LOG_VERIFY_OR_THROW(Min()->is_valid == Max()->is_valid,
        {"details", "inconsistent state"});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return !Min()->is_valid;
}

void TMinMax::UniteWith(TMinMax other) {
<<<<<<< HEAD
    AFL_VERIFY(other.MinMax.type->Equals(MinMax.type));
    AFL_VERIFY(other.ElementType()->Equals(ElementType()));
=======
    YDB_LOG_VERIFY_OR_THROW(other.MinMax.type->Equals(MinMax.type));
    YDB_LOG_VERIFY_OR_THROW(other.ElementType()->Equals(ElementType()));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    
    if (other.IsNull()) {
        return;
    }

    if (IsNull()) {
        *this = other;
        return;
    }

    if (NArrowCompare::Less(Max(), other.Max())) {
        Max() = other.Max();
    }
    if (NArrowCompare::Greater(Min(), other.Min())) {
        Min() = other.Min();
    }
}

namespace NArrowCompare {

bool cmp(NKikimr::NKernels::EOperation op, const std::shared_ptr<arrow::Scalar>& left, const std::shared_ptr<arrow::Scalar>& right) {
    arrow::Datum res = NKikimr::NArrow::TStatusValidator::GetValidOrThrow(
        arrow::compute::CallFunction(NKikimr::NArrow::NSSA::TSimpleFunction::GetFunctionName(op), { left, right }));
    return res.scalar_as<arrow::BooleanScalar>().value;
}

bool Less(const std::shared_ptr<arrow::Scalar>& left, const std::shared_ptr<arrow::Scalar>& right) {
    return cmp(NKernels::EOperation::Less, left, right);
}

bool Greater(const std::shared_ptr<arrow::Scalar>& left, const std::shared_ptr<arrow::Scalar>& right) {
    return cmp(NKernels::EOperation::Greater, left, right);
}

bool LessOrEqual(const std::shared_ptr<arrow::Scalar>& left, const std::shared_ptr<arrow::Scalar>& right) {
    return cmp(NKernels::EOperation::LessEqual, left, right);
}

bool GreaterOrEqual(const std::shared_ptr<arrow::Scalar>& left, const std::shared_ptr<arrow::Scalar>& right) {
    return cmp(NKernels::EOperation::GreaterEqual, left, right);
}

}   // namespace NArrowCompare

}   // namespace NKikimr::NArrow::NAccessor
