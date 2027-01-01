#pragma once
#include "merger.h"

#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/data_reader/actor.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/abstract_scheme.h>
#include <ydb/core/tx/columnshard/operations/common/context.h>

namespace NKikimr::NOlap {

// Counts the stored rows a write has read back in the node-wide bytes of writes in flight, so that the next writes see the node as loaded.
// The current write is never rejected by it.
class TRestoredDataMemoryGuard: TNonCopyable {
private:
    ui64 Bytes = 0;

public:
    void Add(const ui64 bytes);
    void Release();

    ~TRestoredDataMemoryGuard() {
        Release();
    }
};

class TModificationRestoreTask: public NDataReader::IRestoreTask, public NColumnShard::TMonitoringObjectsCounter<TModificationRestoreTask> {
private:
    using TBase = NDataReader::IRestoreTask;
    using EReadMode = TEvColumnShard::TEvInternalScan::EReadMode;
    NEvWrite::TWriteData WriteData;
    std::shared_ptr<IMerger> Merger;
    NArrow::TContainerWithIndexes<arrow::RecordBatch> IncomingData;
    const std::shared_ptr<TWritingContext> Context;
    const EReadMode ReadMode;
    TRestoredDataMemoryGuard RestoredDataMemory;
    virtual std::unique_ptr<TEvColumnShard::TEvInternalScan> DoBuildRequestInitiator() const override;

    using EErrorClass = NColumnShard::TEvPrivate::TEvWriteBlobsResult::EErrorClass;

    virtual TConclusionStatus DoOnDataChunk(const std::shared_ptr<arrow::Table>& data) override;
    virtual TConclusionStatus DoOnFinished() override;
    virtual void DoOnError(const Ydb::StatusIds::StatusCode status, const TString& errorMessage) override;
    void OnError(const TString& errorMessage, const EErrorClass errorClass);
    void SendErrorMessage(const TString& errorMessage, const EErrorClass errorClass);

public:
    virtual bool IsActive() const override {
        return Context->IsActive();
    }

    virtual TString GetErrorMessage() const override {
        return Context->GetErrorMessage();
    }

    virtual TDuration GetTimeout() const override;

    TModificationRestoreTask(NEvWrite::TWriteData&& writeData, const std::shared_ptr<IMerger>& merger,
        const NArrow::TContainerWithIndexes<arrow::RecordBatch>& incomingData, const std::shared_ptr<TWritingContext>& context,
        const EReadMode readMode);
};

}   // namespace NKikimr::NOlap
