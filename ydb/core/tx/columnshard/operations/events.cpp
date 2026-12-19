#include "events.h"

#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/portions/constructor_portion.h>

#include <ydb/library/formats/arrow/validation/validation.h>

#include <algorithm>

namespace NKikimr::NColumnShard {

NOlap::TInsertWriteId TInsertedPortion::Finalize(TColumnShard* shard, NTabletFlatExecutor::TTransactionContext& txc) {
    YDB_LOG_VERIFY(PortionInfoConstructor);
    auto& constructor = PortionInfoConstructor->MutablePortionConstructor();
    YDB_LOG_VERIFY(constructor.GetType() == NOlap::EPortionType::Written);
    auto& written = static_cast<NOlap::TWrittenPortionInfoConstructor&>(constructor);

    auto& index = shard->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    NOlap::TDbWrapper db(txc.DB, nullptr);
    const auto insertWriteId = index.BuildNextInsertWriteId(db);
    written.SetInsertWriteId(insertWriteId);
    written.SetPortionId(index.BuildNextPortionId(db));

    PortionInfo = PortionInfoConstructor->Build(true);
    PortionInfoConstructor.reset();
    return insertWriteId;
}

TWriteResult::TWriteResult(const std::shared_ptr<NEvWrite::TWriteMeta>& writeMeta, const ui64 dataSize,
    const std::shared_ptr<arrow::RecordBatch>& pkBatch, const bool noDataToWrite, const ui32 recordsCount)
    : WriteMeta(writeMeta)
    , DataSize(dataSize)
    , NoDataToWrite(noDataToWrite)
    , PKBatch(pkBatch)
    , RecordsCount(recordsCount)
{
    YDB_LOG_VERIFY(WriteMeta);
}

void TWriteResult::DetachPrimaryKeysFromPayload() {
    if (NoDataToWrite) {
        return;
    }

    // Sharing memory with the parent buffer can keep the entire uncompressed write payload alive.
    const auto sharesParentMemory = [](const auto& buffer) {
        return buffer && buffer->parent();
    };
    const auto hasSharedBuffers = [&](const auto& column) {
        return std::any_of(column->buffers.begin(), column->buffers.end(), sharesParentMemory);
    };

    const auto& pkBatch = GetPKBatchVerified();
    const auto& columns = pkBatch->column_data();
    if (std::none_of(columns.begin(), columns.end(), hasSharedBuffers)) {
        return;
    }

    auto detachedColumns = columns;
    for (auto& column : detachedColumns) {
        if (!hasSharedBuffers(column)) {
            continue;
        }

        column = column->Copy();
        for (auto& buffer : column->buffers) {
            if (sharesParentMemory(buffer)) {
                buffer = NArrow::TStatusValidator::GetValid(buffer->CopySlice(0, buffer->size()));
            }
        }
    }
    PKBatch = arrow::RecordBatch::Make(pkBatch->schema(), pkBatch->num_rows(), std::move(detachedColumns));
}

}   // namespace NKikimr::NColumnShard

namespace NKikimr::NColumnShard::NPrivateEvents::NWrite {
TEvWritePortionResult::TEvWritePortionResult(const NKikimrProto::EReplyStatus writeStatus,
    const std::shared_ptr<NOlap::IBlobsWritingAction>& writeAction, TInsertedPortions&& insertedData)
    : WriteStatus(writeStatus)
    , WriteAction(writeAction)
    , InsertedData(std::move(insertedData))
{
}

}   // namespace NKikimr::NColumnShard::NPrivateEvents::NWrite
