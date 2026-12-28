#include "saver.h"
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor {

TColumnSaver::TColumnSaver(const NArrow::NSerialization::TSerializerContainer serializer)
    : Serializer(serializer)
{
    YDB_ABORT_UNLESS_OR_THROW(Serializer);
}

bool TColumnSaver::IsHardPacker() const {
    return Serializer->IsHardPacker();
}

TString TColumnSaver::Apply(std::shared_ptr<arrow::Array> data, std::shared_ptr<arrow::Field> field) const {
    auto schema = std::make_shared<arrow::Schema>(arrow::FieldVector{field});
    auto batch = arrow::RecordBatch::Make(schema, data->length(), {data});
    return Apply(batch);
}

TString TColumnSaver::Apply(const std::shared_ptr<arrow::RecordBatch>& data) const {
    YDB_ABORT_UNLESS_OR_THROW(Serializer);
    NArrow::NSerialization::TSerializerContainer serializer = Serializer;
    if (SerializerBySizeUpperBorder.size()) {
        auto it = SerializerBySizeUpperBorder.lower_bound(data->num_rows());
        if (it != SerializerBySizeUpperBorder.end()) {
            serializer = it->second;
        }
    }
    return serializer->SerializePayload(data);
}

}