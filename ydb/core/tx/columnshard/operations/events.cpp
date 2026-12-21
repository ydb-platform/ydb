#include "events.h"

#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/portions/constructor_portion.h>

namespace NKikimr::NColumnShard {

<<<<<<< HEAD
void TInsertedPortion::Finalize(TColumnShard* shard, NTabletFlatExecutor::TTransactionContext& txc) {
    AFL_VERIFY(PortionInfoConstructor);
    auto* lastPortionId = shard->MutableIndexAs<NOlap::TColumnEngineForLogs>().GetLastPortionPointer();
    PortionInfoConstructor->MutablePortionConstructor().SetPortionId(++*lastPortionId);
    NOlap::TDbWrapper wrapper(txc.DB, nullptr);
    wrapper.WriteCounter(NOlap::TColumnEngineForLogs::LAST_PORTION, *lastPortionId);
=======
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

>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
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
    AFL_VERIFY(WriteMeta);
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
