#include "source.h"

#include <ydb/core/sys_view/common/registry.h>
#include <ydb/core/tx/columnshard/blobs_reader/actor.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/common/accessor_callback.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/iterator/index_fetching.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/meta.h>
#include <ydb/core/tx/conveyor_composite/usage/service.h>
#include <ydb/core/tx/tiering/tier/identifier.h>

#include <library/cpp/json/writer/json.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_SCAN

namespace NKikimr::NOlap::NReader::NTrivial::NSysView::NChunks {

namespace {

class TChunkDetailsFetchLogic: public NCommon::IKernelFetchLogic {
    using TBase = NCommon::IKernelFetchLogic;
    std::vector<std::shared_ptr<NCommon::IKernelFetchLogic>> SubFetchers;

    virtual void DoStart(TReadActionsCollection& nextRead, NCommon::TFetchingResultContext& context) override {
        for (auto& f : SubFetchers) {
            f->Start(nextRead, context);
        }
    }

    virtual void DoOnDataReceived(TReadActionsCollection& nextRead, NBlobOperations::NRead::TCompositeReadBlobs& blobs) override {
        for (auto& f : SubFetchers) {
            f->OnDataReceived(nextRead, blobs);
        }
    }

    virtual TConclusionStatus DoOnDataCollected(NCommon::TFetchingResultContext& context) override {
        for (auto& f : SubFetchers) {
            auto conclusion = f->OnDataCollected(context);
            if (conclusion.IsFail()) {
                return conclusion;
            }
        }
        return TConclusionStatus::Success();
    }

public:
    TChunkDetailsFetchLogic(const ui32 entityId, const std::shared_ptr<IStoragesManager>& storagesManager)
        : TBase(entityId, storagesManager)
    {
    }

    void Add(std::shared_ptr<NCommon::IKernelFetchLogic> fetcher) {
        SubFetchers.push_back(std::move(fetcher));
    }

    bool IsEmpty() const {
        return SubFetchers.empty();
    }
};

}   // namespace

NReader::NCommon::TExecutionResult TSourceData::DoStartFetchingAccessor(const NReader::NCommon::TFetchingScriptCursor& step) {
    YDB_LOG_VERIFY(!HasPortionAccessor());
    YDB_LOG_DEBUG("",
        {"event", step.GetName()},
        {"fetchingInfo", step.DebugString()});

    std::shared_ptr<TDataAccessorsRequest> request =
        std::make_shared<TDataAccessorsRequest>(NGeneralCache::TPortionsMetadataCachePolicy::EConsumer::SCAN);
    request->AddPortion(GetPortion());
    request->SetColumnIds(GetContext()->GetAllUsageColumns()->GetColumnIds());
    return NReader::NCommon::TExecutionResult::Pending(std::make_shared<NCommon::TPortionAccessorFetchingSubscriber::TStartJob>(
        GetContext()->GetCommonContext()->GetDataAccessorsManager(), std::move(request), step));
}

const NCommon::TPKSortPermutation& TSourceData::GetChunksPKOrder() const {
    if (ChunksPKOrder) {
        return *ChunksPKOrder;
    }
    ChunksPKOrder.emplace();
    if (!GetContext()->GetReadMetadata()->IsSortedScanWithLimit()) {
        return *ChunksPKOrder;
    }
    const auto& records = GetPortionAccessor().GetRecordsVerified();
    const auto& indexes = GetPortionAccessor().GetIndexesVerified();
    std::vector<std::pair<TChunkAddress, ui64>> positions;
    positions.reserve(records.size() + indexes.size());
    for (auto&& record : records) {
        positions.emplace_back(record.GetAddress(), positions.size());
    }
    for (auto&& index : indexes) {
        positions.emplace_back(index.GetAddress(), positions.size());
    }
    // fast path: records-then-indexes are already in PK order (no interleaved entity ids) => empty permutation, iterate as stored
    if (!std::is_sorted(positions.begin(), positions.end())) {
        std::sort(positions.begin(), positions.end());
        ChunksPKOrder->reserve(positions.size());
        for (auto&& position : positions) {
            ChunksPKOrder->emplace_back(position.second);
        }
    }
    return *ChunksPKOrder;
}

std::shared_ptr<arrow::Array> TSourceData::BuildArrayAccessor(const ui64 columnId, const ui32 recordsCount) const {
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::PathId::ColumnId) {
        return NArrow::TStatusValidator::GetValid(
            arrow::MakeArrayFromScalar(arrow::UInt64Scalar(GetUnifiedPathId().GetSchemeShardLocalPathId().GetRawValue()), recordsCount));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::Kind::ColumnId) {
        return NArrow::TStatusValidator::GetValid(
            arrow::MakeArrayFromScalar(arrow::StringScalar(::ToString(GetPortion()->GetProduced())), recordsCount));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::TabletId::ColumnId) {
        return NArrow::TStatusValidator::GetValid(arrow::MakeArrayFromScalar(arrow::UInt64Scalar(GetTabletId()), recordsCount));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::Rows::ColumnId) {
        auto builder = NArrow::MakeBuilder(arrow::uint64());
        ForEachChunkInPKOrder(
            [&](const TColumnRecord& record) {
                NArrow::Append<arrow::UInt64Type>(*builder, record.GetMeta().GetRecordsCount());
            },
            [&](const TIndexChunk& index) {
                NArrow::Append<arrow::UInt64Type>(*builder, index.GetRecordsCount());
            });
        return NArrow::FinishBuilder(std::move(builder));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::RawBytes::ColumnId) {
        auto builder = NArrow::MakeBuilder(arrow::uint64());
        ForEachChunkInPKOrder(
            [&](const TColumnRecord& record) {
                NArrow::Append<arrow::UInt64Type>(*builder, record.GetMeta().GetRawBytes());
            },
            [&](const TIndexChunk& index) {
                NArrow::Append<arrow::UInt64Type>(*builder, index.GetRawBytes());
            });
        return NArrow::FinishBuilder(std::move(builder));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::PortionId::ColumnId) {
        return NArrow::TStatusValidator::GetValid(arrow::MakeArrayFromScalar(arrow::UInt64Scalar(GetPortion()->GetPortionId()), recordsCount));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::ChunkIdx::ColumnId) {
        auto builder = NArrow::MakeBuilder(arrow::uint64());
        ForEachChunkInPKOrder(
            [&](const TColumnRecord& record) {
                NArrow::Append<arrow::UInt64Type>(*builder, record.GetChunkIdx());
            },
            [&](const TIndexChunk& index) {
                NArrow::Append<arrow::UInt64Type>(*builder, index.GetChunkIdx());
            });
        return NArrow::FinishBuilder(std::move(builder));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::EntityName::ColumnId) {
        auto builder = NArrow::MakeBuilder(arrow::utf8());
        ForEachChunkInPKOrder(
            [&](const TColumnRecord& record) {
                const auto colName = PortionSchema->GetIndexInfo().GetColumnFieldVerified(record.GetEntityId())->name();
                NArrow::Append<arrow::StringType>(*builder, arrow::util::string_view(colName.data(), colName.size()));
            },
            [&](const TIndexChunk& index) {
                const auto idxName = PortionSchema->GetIndexInfo().GetIndexVerified(index.GetEntityId())->GetIndexName();
                NArrow::Append<arrow::StringType>(*builder, arrow::util::string_view(idxName.data(), idxName.size()));
            });
        return NArrow::FinishBuilder(std::move(builder));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::InternalEntityId::ColumnId) {
        auto builder = NArrow::MakeBuilder(arrow::uint32());
        ForEachChunkInPKOrder(
            [&](const TColumnRecord& record) {
                NArrow::Append<arrow::UInt32Type>(*builder, record.GetEntityId());
            },
            [&](const TIndexChunk& index) {
                NArrow::Append<arrow::UInt32Type>(*builder, index.GetEntityId());
            });
        return NArrow::FinishBuilder(std::move(builder));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::BlobId::ColumnId) {
        auto builder = NArrow::MakeBuilder(arrow::utf8());
        ForEachChunkInPKOrder(
            [&](const TColumnRecord& record) {
                const TString blobIdStr = GetPortionAccessor().GetBlobId(record.BlobRange.GetBlobIdxVerified()).ToStringNew();
                NArrow::Append<arrow::StringType>(*builder, arrow::util::string_view(blobIdStr.data(), blobIdStr.size()));
            },
            [&](const TIndexChunk& index) {
                if (auto range = index.GetBlobRangeOptional()) {
                    const TString blobIdStr = GetPortionAccessor().GetBlobId(range->GetBlobIdxVerified()).ToStringNew();
                    NArrow::Append<arrow::StringType>(*builder, arrow::util::string_view(blobIdStr.data(), blobIdStr.size()));
                } else {
                    const TString blobIdStr = "__INPLACE";
                    NArrow::Append<arrow::StringType>(*builder, arrow::util::string_view(blobIdStr.data(), blobIdStr.size()));
                }
            });
        return NArrow::FinishBuilder(std::move(builder));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::BlobRangeOffset::ColumnId) {
        auto builder = NArrow::MakeBuilder(arrow::uint64());
        ForEachChunkInPKOrder(
            [&](const TColumnRecord& record) {
                NArrow::Append<arrow::UInt64Type>(*builder, record.GetBlobRange().GetOffset());
            },
            [&](const TIndexChunk& index) {
                if (auto range = index.GetBlobRangeOptional()) {
                    NArrow::Append<arrow::UInt64Type>(*builder, range->GetOffset());
                } else {
                    NArrow::Append<arrow::UInt64Type>(*builder, 0);
                }
            });
        return NArrow::FinishBuilder(std::move(builder));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::BlobRangeSize::ColumnId) {
        auto builder = NArrow::MakeBuilder(arrow::uint64());
        ForEachChunkInPKOrder(
            [&](const TColumnRecord& record) {
                NArrow::Append<arrow::UInt64Type>(*builder, record.GetBlobRange().GetSize());
            },
            [&](const TIndexChunk& index) {
                NArrow::Append<arrow::UInt64Type>(*builder, index.GetDataSize());
            });
        return NArrow::FinishBuilder(std::move(builder));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::Activity::ColumnId) {
        if (Portion->HasRemoveSnapshot()) {
            return NArrow::TStatusValidator::GetValid(arrow::MakeArrayFromScalar(arrow::UInt8Scalar(0), recordsCount));
        } else {
            return NArrow::TStatusValidator::GetValid(arrow::MakeArrayFromScalar(arrow::UInt8Scalar(1), recordsCount));
        }
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::TierName::ColumnId) {
        auto builder = NArrow::MakeBuilder(arrow::utf8());
        ForEachChunkInPKOrder(
            [&](const TColumnRecord& record) {
                const TString tierName = NColumnShard::NTiers::TExternalStorageId::GetDisplayName(
                    Portion->GetEntityStorageId(record.GetEntityId(), PortionSchema->GetIndexInfo()));
                NArrow::Append<arrow::StringType>(*builder, arrow::util::string_view(tierName.data(), tierName.size()));
            },
            [&](const TIndexChunk& index) {
                const TString tierName = NColumnShard::NTiers::TExternalStorageId::GetDisplayName(
                    Portion->GetEntityStorageId(index.GetEntityId(), PortionSchema->GetIndexInfo()));
                NArrow::Append<arrow::StringType>(*builder, arrow::util::string_view(tierName.data(), tierName.size()));
            });
        return NArrow::FinishBuilder(std::move(builder));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::EntityType::ColumnId) {
        auto builder = NArrow::MakeBuilder(arrow::utf8());
        ForEachChunkInPKOrder(
            [&](const TColumnRecord&) {
                const TString type = "COL";
                NArrow::Append<arrow::StringType>(*builder, arrow::util::string_view(type.data(), type.size()));
            },
            [&](const TIndexChunk&) {
                const TString type = "IDX";
                NArrow::Append<arrow::StringType>(*builder, arrow::util::string_view(type.data(), type.size()));
            });
        return NArrow::FinishBuilder(std::move(builder));
    }
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::ChunkDetails::ColumnId) {
        auto builder = NArrow::MakeBuilder(arrow::utf8());
        const auto& records = GetPortionAccessor().GetRecordsVerified();
        std::vector<std::shared_ptr<NArrow::NAccessor::IChunkedArray>> chunkByRecord(records.size());
        for (ui32 idx = 0; idx < records.size();) {
            const ui32 entityId = records[idx].GetEntityId();
            auto accessor = OriginalData ? OriginalData->ExtractAccessorOptional(entityId) : nullptr;
            for (; idx < records.size() && records[idx].GetEntityId() == entityId; ++idx) {
                if (!accessor) {
                    continue;
                }
                if (accessor->GetType() == NArrow::NAccessor::IChunkedArray::EType::CompositeChunkedArray) {
                    const auto* composite = static_cast<const NArrow::NAccessor::TCompositeChunkedArray*>(accessor.get());
                    YDB_LOG_VERIFY(records[idx].GetChunkIdx() < composite->GetChunks().size());
                    chunkByRecord[idx] = composite->GetChunks()[records[idx].GetChunkIdx()];
                } else {
                    YDB_LOG_VERIFY(records[idx].GetChunkIdx() == 0);
                    chunkByRecord[idx] = accessor;
                }
            }
        }
        const auto recordDetail = [&](const TColumnRecord& record) -> TString {
            const auto& chunk = chunkByRecord[&record - records.data()];
            if (!chunk) {
                return record.GetMeta().HasAdditionalAccessorData() ? record.GetMeta().GetAdditionalAccessorData()->DebugJson().GetStringRobust()
                                                                    : TString();
            }
            YDB_LOG_VERIFY(chunk->GetType() == NArrow::NAccessor::IChunkedArray::EType::SubColumnsPartialArray);
            const auto* partial = static_cast<const NArrow::NAccessor::TSubColumnsPartialArray*>(chunk.get());
            return partial->IsSubColumnsV2() ? record.GetMeta().GetAdditionalAccessorData()->DebugJson().GetStringRobust()
                                             : partial->GetHeader().DebugJson().GetStringRobust();
        };
        const auto indexDetail = [&](const TIndexChunk& index) -> TString {
            const auto indexMeta = PortionSchema->GetIndexInfo().GetIndexVerified(index.GetEntityId());
            if (indexMeta->GetClassName() != NIndexes::NMinMax::TIndexMeta::GetClassNameStatic()) {
                return TString();
            }
            const TString* stringData = index.GetBlobDataOptional();
            NJson::TJsonValue json;
            if (stringData) {
                json = indexMeta->SerializeDataToJson(*stringData, PortionSchema->GetIndexInfo());
            } else if (const auto* indexData = GetStageData().GetIndexes()->GetIndexDataOptional(index.GetEntityId())) {
                if (const auto* blobData = indexData->GetChunkDataOptional(index.GetChunkIdx(), std::nullopt)) {
                    json = indexMeta->SerializeDataToJson(*blobData, PortionSchema->GetIndexInfo());
                }
            }
            if (!json.Has("data")) {
                return TString();
            }
            NJsonWriter::TBuf buf;
            buf.BeginObject();
            buf.WriteKey("min").WriteString(json["data"]["min"].GetStringRobust());
            buf.WriteKey("max").WriteString(json["data"]["max"].GetStringRobust());
            buf.EndObject();
            return buf.Str();
        };
        ForEachChunkInPKOrder(
            [&](const TColumnRecord& record) {
                const TString data = recordDetail(record);
                NArrow::Append<arrow::StringType>(*builder, arrow::util::string_view(data.data(), data.size()));
            },
            [&](const TIndexChunk& index) {
                const TString data = indexDetail(index);
                NArrow::Append<arrow::StringType>(*builder, arrow::util::string_view(data.data(), data.size()));
            });
        return NArrow::FinishBuilder(std::move(builder));
    }
    YDB_LOG_VERIFY(false,
        {"columnId", columnId});
    return nullptr;
}

TConclusion<NReader::NCommon::TExecutionResult> TSourceData::DoStartFetchImpl(
    const NArrow::NSSA::TProcessorContext& context, const std::vector<std::shared_ptr<NCommon::IKernelFetchLogic>>& fetchersExt) {
    YDB_LOG_VERIFY(fetchersExt.size());
    if (!OriginalData) {
        OriginalData = std::make_shared<NArrow::NAccessor::TAccessorsCollection>();
    }

    TReadActionsCollection readActions;
    auto& source = context.GetDataSourceVerifiedAs<NCommon::IDataSource>();
    NCommon::TFetchingResultContext contextFetch(*OriginalData, *GetStageData().GetIndexes(), source, nullptr);
    for (auto&& i : fetchersExt) {
        i->Start(readActions, contextFetch);
    }
    if (readActions.IsEmpty()) {
        for (auto&& i : fetchersExt) {
            NBlobOperations::NRead::TCompositeReadBlobs blobs;
            i->OnDataReceived(readActions, blobs);
            MutableStageData().AddFetcher(i);
            YDB_LOG_VERIFY(readActions.IsEmpty());
        }
        return NReader::NCommon::TExecutionResult::Done();
    }
    THashMap<ui32, std::shared_ptr<NCommon::IKernelFetchLogic>> fetchers;
    for (auto&& i : fetchersExt) {
        YDB_LOG_VERIFY(fetchers.emplace(i->GetEntityId(), i).second);
    }
    return NReader::NCommon::TExecutionResult::Pending(std::make_shared<NCommon::TColumnsFetcherTask::TStartJob>(
        std::move(readActions), fetchers, GetExecutionContext().GetCursorStep(), "fetcher"));
}

TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> TSourceData::DoStartFetchData(
    const NArrow::NSSA::TProcessorContext& /*context*/, const NArrow::NSSA::IDataSource::TDataAddress& addr) {
    if (addr.GetColumnId() == NKikimr::NSysView::Schema::PrimaryIndexStats::ChunkDetails::ColumnId) {
        auto composite = std::make_shared<TChunkDetailsFetchLogic>(
            NKikimr::NSysView::Schema::PrimaryIndexStats::ChunkDetails::ColumnId, GetContext()->GetCommonContext()->GetStoragesManager());

        THashSet<ui32> entityIds;
        for (auto&& i : GetPortionAccessor().GetRecordsVerified()) {
            if (!entityIds.emplace(i.GetEntityId()).second) {
                continue;
            }
            if (PortionSchema->GetColumnLoaderVerified(i.GetEntityId())->GetAccessorConstructor()->GetType() ==
                NArrow::NAccessor::IChunkedArray::EType::SubColumnsArray) {
                composite->Add(std::make_shared<NCommon::TSubColumnsFetchLogic>(
                    i.GetEntityId(), *this, PortionSchema, GetPortionAccessor().GetPortionInfo().GetRecordsCount(), std::vector<TString>()));
                break;
            }
        }

        THashSet<ui32> indexIds;
        for (auto&& i : GetPortionAccessor().GetIndexesVerified()) {
            const auto* blobRangeLink = i.GetBlobRangeOptional();
            if (!blobRangeLink) {
                continue;
            }
            if (!indexIds.emplace(i.GetEntityId()).second) {
                continue;
            }
            const auto indexMeta = PortionSchema->GetIndexInfo().GetIndexVerified(i.GetEntityId());
            if (indexMeta->GetClassName() != NIndexes::NMinMax::TIndexMeta::GetClassNameStatic()) {
                continue;
            }
            THashSet<NIndexes::NRequest::TOriginalDataAddress> dummyAddr;
            dummyAddr.emplace(NIndexes::NRequest::TOriginalDataAddress(i.GetEntityId(), {}));
            composite->Add(std::make_shared<NIndexes::TIndexFetcherLogic>(
                dummyAddr, indexMeta.GetObjectPtr(), GetContext()->GetCommonContext()->GetStoragesManager()));
        }

        if (!composite->IsEmpty()) {
            return composite;
        }
    }
    return std::shared_ptr<NArrow::NSSA::IFetchLogic>();
}

TConclusionStatus TSourceData::DoApplyPendingFetcher(const NArrow::NSSA::TProcessorContext& context, const ui32 entityId) {
    if (entityId != NKikimr::NSysView::Schema::PrimaryIndexStats::ChunkDetails::ColumnId) {
        return TBase::DoApplyPendingFetcher(context, entityId);
    }
    if (!HasStageData()) {
        return TConclusionStatus::Success();
    }
    auto fetcher = MutableStageData().ExtractFetcherOptional(entityId);
    // No stored fetcher: do not publish an empty ChunkDetails column.
    if (!fetcher) {
        return TConclusionStatus::Success();
    }
    MutableStageData().AddFetcher(fetcher);
    return DoAssembleAccessor(context, entityId, TString());
}

TConclusionStatus TSourceData::DoAssembleAccessor(
    const NArrow::NSSA::TProcessorContext& context, const ui32 columnId, const TString& subColumnName) {
    if (columnId == NKikimr::NSysView::Schema::PrimaryIndexStats::ChunkDetails::ColumnId) {
        // Already published by a pending drain. Building again would read OriginalData empty and insert a second column.
        if (context.GetResources().GetAccessorOptional(columnId)) {
            if (HasStageData()) {
                MutableStageData().ExtractFetcherOptional(columnId);
            }
            return TConclusionStatus::Success();
        }
        if (HasStageData()) {
            if (auto fetcher = MutableStageData().ExtractFetcherOptional(columnId)) {
                YDB_LOG_VERIFY(OriginalData);
                auto& source = context.GetDataSourceVerifiedAs<NCommon::IDataSource>();
                NCommon::TFetchingResultContext fetchContext(*OriginalData, *GetStageData().GetIndexes(), source, nullptr);
                auto conclusion = fetcher->OnDataCollected(fetchContext);
                if (conclusion.IsFail()) {
                    return conclusion;
                }
            }
        }
        return TBase::DoAssembleAccessor(context, columnId, TString());
    }
    return TBase::DoAssembleAccessor(context, columnId, subColumnName);
}

}   // namespace NKikimr::NOlap::NReader::NTrivial::NSysView::NChunks
