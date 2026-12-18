#pragma once
#include <ydb/core/formats/arrow/serializer/abstract.h>

#include <ydb/library/accessor/accessor.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_base.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor {

class TColumnSaver {
private:
    YDB_READONLY_DEF(NArrow::NSerialization::TSerializerContainer, Serializer);
    std::map<ui32, NArrow::NSerialization::TSerializerContainer> SerializerBySizeUpperBorder;

public:
    TColumnSaver() = default;
    TColumnSaver(const NArrow::NSerialization::TSerializerContainer serializer);

    void AddSerializerWithBorder(const ui32 upperBorder, const NArrow::NSerialization::TSerializerContainer& serializer) {
        if (Serializer.IsCompatibleForExchange(serializer)) {
<<<<<<< HEAD
            AFL_VERIFY(SerializerBySizeUpperBorder.emplace(upperBorder, serializer).second);
=======
            YDB_LOG_VERIFY_OR_THROW(SerializerBySizeUpperBorder.emplace(upperBorder, serializer).second);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        } else {
            YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"event", "cannot_add_serializer"},
                {"reason", "incompatible_serializers"},
                {"border", upperBorder});
        }
    }

    bool IsHardPacker() const;

    TString Apply(std::shared_ptr<arrow::Array> data, std::shared_ptr<arrow::Field> field) const;

    TString Apply(const std::shared_ptr<arrow::RecordBatch>& data) const;
};

}   // namespace NKikimr::NArrow::NAccessor
