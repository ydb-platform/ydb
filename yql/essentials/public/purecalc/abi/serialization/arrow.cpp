#include "arrow.h"

#include <yql/essentials/public/udf/arrow/util.h>
#include <arrow/api.h>
#include <arrow/c/bridge.h>

namespace NYql::NPureCalc::NAbi {

TArrowDatum::TArrowDatum(const arrow::Datum& datum) {
    try {
        Export(datum);
    } catch (...) {
        Release();
        throw;
    }
}

void TArrowDatum::Export(const arrow::Datum& datum) {
    Y_ENSURE(datum.is_value(), "Expected an Arrow scalar, array, or chunked array");
    ARROW_OK(arrow::ExportType(*datum.type(), &Schema_));
    Abi_.Scalar = datum.is_scalar();
    Abi_.Chunked = datum.kind() == arrow::Datum::CHUNKED_ARRAY;
    if (Abi_.Chunked) {
        const auto& chunks = datum.chunked_array()->chunks();
        Chunks_.resize(chunks.size());
        for (size_t index = 0; index < Chunks_.size(); ++index) {
            ARROW_OK(arrow::ExportArray(*chunks[index], &Chunks_[index]));
        }
    } else {
        Chunks_.resize(1);
        const auto array = datum.is_scalar() ? ARROW_RESULT(arrow::MakeArrayFromScalar(*datum.scalar(), 1)) : datum.make_array();
        ARROW_OK(arrow::ExportArray(*array, Chunks_.data()));
    }
    Abi_.Schema = &Schema_;
    Abi_.Chunks = Chunks_.data();
    Abi_.ChunkCount = Chunks_.size();
}

void TArrowDatum::Release() noexcept {
    for (auto& chunk : Chunks_) {
        if (chunk.release) {
            chunk.release(&chunk);
        }
    }
    if (Schema_.release) {
        Schema_.release(&Schema_);
    }
}

TArrowDatum::~TArrowDatum() {
    Release();
}
TYqlPureCalcArrowDatumV1* TArrowDatum::Get() {
    return &Abi_;
}

arrow::Datum ImportArrowDatum(TYqlPureCalcArrowDatumV1& datum) {
    auto type = ARROW_RESULT(arrow::ImportType(datum.Schema));
    std::vector<std::shared_ptr<arrow::Array>> chunks;
    chunks.reserve(datum.ChunkCount);
    for (uint32_t index = 0; index < datum.ChunkCount; ++index) {
        chunks.push_back(ARROW_RESULT(arrow::ImportArray(&datum.Chunks[index], type)));
    }
    if (datum.Scalar) {
        Y_ENSURE(chunks.size() == 1 && chunks.front()->length() == 1, "Invalid scalar Arrow datum");
        return ARROW_RESULT(chunks.front()->GetScalar(0));
    }
    if (!datum.Chunked) {
        Y_ENSURE(chunks.size() == 1, "Invalid Arrow array datum");
        return chunks.front();
    }
    return ARROW_RESULT(arrow::ChunkedArray::Make(std::move(chunks), type));
}

} // namespace NYql::NPureCalc::NAbi
