#include "sub_columns_fetching.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/tx/columnshard/blobs_reader/actor.h>

#include <ydb/library/actors/core/actor.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_SCAN

namespace NKikimr::NOlap::NReader::NCommon {

class TSubColumnsDataAllocation: public NGroupedMemoryManager::IAllocation {
private:
    using TBase = NGroupedMemoryManager::IAllocation;
    std::shared_ptr<TSubColumnsFetchLogic> Logic;
    TSubColumnsFetchLogic::TReadContinuation Continuation;

    void DoOnAllocationImpossible(const TString& errorMessage) override {
        Logic->OnDataAllocationImpossible(std::move(Continuation), errorMessage);
    }

    bool DoOnAllocated(std::shared_ptr<NGroupedMemoryManager::TAllocationGuard>&& guard,
        const std::shared_ptr<NGroupedMemoryManager::IAllocation>& /*allocation*/) override {
        return Logic->OnDataMemoryGranted(std::move(guard), std::move(Continuation));
    }

public:
    TSubColumnsDataAllocation(
        const std::shared_ptr<TSubColumnsFetchLogic>& logic, const ui64 bytes, TSubColumnsFetchLogic::TReadContinuation&& continuation)
        : TBase(bytes)
        , Logic(logic)
        , Continuation(std::move(continuation))
    {
    }
};

ui32 SubColumnsHeaderPrefetchBytes() {
    ui32 value = 4096;
    if (HasAppData()) {
        value = AppDataVerified().ColumnShardConfig.GetSubColumnsHeaderPrefetchBytes();
    }
    return NormalizeSubColumnsHeaderPrefetchBytes(value);
}

void TSubColumnsFetchLogic::ArmDeferredDataReads(std::unique_ptr<TDataSourceLease> sourceLease,
    THashMap<ui32, std::shared_ptr<IKernelFetchLogic>> fetchers, TFetchingScriptCursor cursor, const TString& taskCustomer,
    const TString& externalTaskId) {
    YDB_LOG_VERIFY(!DataAllocationInFlight);
    YDB_LOG_VERIFY(!!StorageId);
    DataAllocationInFlight = true;
    auto selfIt = fetchers.find(GetEntityId());
    YDB_LOG_VERIFY(selfIt != fetchers.end());
    auto self = std::static_pointer_cast<TSubColumnsFetchLogic>(selfIt->second);
    ui64 bytes = 0;
    for (const auto& chunk : ColumnChunks) {
        for (const auto& range : chunk.ListDeferredDataRanges()) {
            bytes += range.GetSize();
        }
    }
    IDataSource& source = sourceLease->GetSource();
    const ui64 groupId = source.GetMemoryGroupId();
    auto* readContext = source.GetContext().get();
    TReadContinuation continuation{ std::move(sourceLease), std::move(fetchers), std::move(cursor), taskCustomer, externalTaskId };
    auto allocation = std::make_shared<TSubColumnsDataAllocation>(self, bytes, std::move(continuation));
    readContext->SendToGroupedMemoryAllocation(
        groupId, { allocation }, static_cast<ui32>(NArrow::NSSA::IMemoryCalculationPolicy::EStage::Fetching));
}

bool TSubColumnsFetchLogic::OnDataMemoryGranted(std::shared_ptr<NGroupedMemoryManager::TAllocationGuard> guard, TReadContinuation continuation) {
    DataAllocationInFlight = false;
    auto& source = continuation.Lease->GetSource();
    if (source.GetContext()->IsAborted()) {
        guard->Release();
        return false;
    }
    ShrinkHeaderReserve();
    source.RegisterAllocationGuard(std::move(guard));
    TBlobsAction blobsAction(StoragesManager, NBlobOperations::EConsumer::SCAN);
    auto reading = blobsAction.GetReading(*StorageId);
    reading->SetIsBackgroundProcess(false);
    for (auto&& chunk : ColumnChunks) {
        chunk.ScheduleDeferredDataReads(reading);
    }
    TReadActionsCollection readActions;
    for (auto&& action : blobsAction.GetReadingActions()) {
        readActions.Add(action);
    }
    if (readActions.IsEmpty()) {
        for (auto&& fetcher : continuation.Fetchers) {
            source.MutableStageData().AddFetcher(fetcher.second);
        }
        const auto& commonContext = *source.GetContext()->GetCommonContext();
        auto task =
            std::make_shared<TStepAction>(std::move(continuation.Lease), std::move(continuation.Cursor), commonContext.GetScanActorId(), false);
        commonContext.SendTaskToExecute(task);
        return true;
    }
    auto task = std::make_shared<TColumnsFetcherTask>(std::move(readActions), continuation.Fetchers, std::move(continuation.Lease),
        continuation.Cursor, continuation.TaskCustomer, continuation.ExternalTaskId);
    NActors::TActivationContext::AsActorContext().Register(new NBlobOperations::NRead::TActor(task));
    return true;
}

void TSubColumnsFetchLogic::OnDataAllocationImpossible(TReadContinuation continuation, const TString& errorMessage) {
    DataAllocationInFlight = false;
    continuation.Lease->GetSource().GetContext()->GetCommonContext()->AbortWithError(
        TStringBuilder() << "cannot allocate memory for subcolumn data: '" << errorMessage << "'");
}

}   // namespace NKikimr::NOlap::NReader::NCommon
