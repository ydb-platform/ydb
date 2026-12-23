#pragma once
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/common/snapshot.h>
#include <ydb/core/tx/columnshard/counters/columnshard.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/abstract_scheme.h>
#include <ydb/core/tx/columnshard/operations/common/context.h>
#include <ydb/core/tx/conveyor/usage/abstract.h>
#include <ydb/core/tx/data_events/write_data.h>

namespace NKikimr::NOlap {

class TBuildBatchesTask: public NConveyor::ITask, public NColumnShard::TMonitoringObjectsCounter<TBuildBatchesTask> {
private:
    NEvWrite::TWriteData WriteData;
    const TWritingContext Context;
    void ReplyError(const TString& message, const NColumnShard::TEvPrivate::TEvWriteBlobsResult::EErrorClass errorClass);

protected:
    virtual void DoExecute(const std::shared_ptr<ITask>& taskPtr) override;

public:
    virtual TString GetTaskClassIdentifier() const override {
        return "Write::ConstructBatches";
    }

    TBuildBatchesTask(NEvWrite::TWriteData&& writeData, const TWritingContext& context)
        : WriteData(std::move(writeData))
        , Context(context)
    {
        WriteData.MutableWriteMeta().OnStage(NEvWrite::EWriteStage::BuildBatch);
    }
};

// MaxRowSizeBytes of the column shard config
ui64 GetMaxRowSizeBytes();

// Fails if the values of a row take more than limit bytes: the width of a fixed size type, the length of a string. No limit if 0.
TConclusionStatus CheckRowsSize(const std::shared_ptr<arrow::RecordBatch>& batch, const ui64 limit);

}   // namespace NKikimr::NOlap
