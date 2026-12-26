#include "sub_columns_fetching.h"

#include <ydb/core/base/appdata.h>

#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

namespace NKikimr::NOlap::NReader::NCommon {

TColumnChunkRestoreInfo::TResolvedPaths TColumnChunkRestoreInfo::ResolvePaths(
    const std::vector<NArrow::NAccessor::NSubColumns::TParsedJsonPath>& parsedPaths) const {
    if (!IsSubColumnsV2()) {
        return {};
    }
    TResolvedPaths result(parsedPaths.size());
    if (parsedPaths.empty() || (PlanningFilter && PlanningFilter->IsTotalDenyFilter())) {
        return result;
    }
    auto planningArray = PartialArray;
    if (PlanningFilter && !PlanningFilter->IsTotalAllowFilter()) {
        planningArray = std::static_pointer_cast<NArrow::NAccessor::TSubColumnsPartialArray>(PlanningFilter->Apply(PartialArray));
    }
    for (size_t i = 0; i < parsedPaths.size(); ++i) {
        result[i] = planningArray->ResolveV2Path(parsedPaths[i]);
    }
    return result;
}

TConclusionStatus TColumnChunkRestoreInfo::InitMetadataReader() {
    YDB_LOG_VERIFY(!PartialArray);
    auto metadata = std::dynamic_pointer_cast<const NArrow::NAccessor::TSubColumnsAccessorData>(ChunkExternalInfo.GetAdditionalAccessorData());
    if (!metadata) {
        return TConclusionStatus::Success();
    }
    auto layout = NArrow::NAccessor::NSubColumns::NV2::TReadLayout::Build(std::move(metadata), FullChunkRange.GetSize());
    if (layout.IsFail()) {
        return layout;
    }
    PartialArray = std::make_shared<NArrow::NAccessor::TSubColumnsPartialArray>(
        std::make_shared<const NArrow::NAccessor::NSubColumns::NV2::TReadLayout>(layout.DetachResult()), GetRecordsCount(),
        ChunkExternalInfo.GetColumnType(), Settings);
    return TConclusionStatus::Success();
}

void TColumnChunkRestoreInfo::InitHeaderReading(const std::shared_ptr<IBlobsReadingAction>& reading, const TResolvedPaths& resolvedPaths) {
    if (!PartialArray) {
        if (!HeaderRange) {
            HeaderRange = FullChunkRange.BuildSubset(0, std::min<ui32>(FullChunkRange.GetSize(), GetHeaderPrefetchBytes()));
            reading->AddRange(*HeaderRange);
        }
        return;
    }
    if (!IsSubColumnsV2()) {
        return;
    }
    const auto& layout = PartialArray->GetReadLayout();
    for (const auto& path : resolvedPaths) {
        if (!path) {
            continue;
        }
        const auto& address = path->Address;
        if (address.IsColumn ? !!PartialArray->GetColumnPayloadHeader(address.Index) : !!PartialArray->GetOthersPayloadHeader()) {
            continue;
        }
        const auto range = address.IsColumn ? layout.GetColumnReadRange(address.Index) : *layout.GetOthersReadRange();
        const auto key = std::make_pair(address.IsColumn, address.IsColumn ? address.Index : 0);
        const auto [it, inserted] =
            PayloadHeaders.try_emplace(key, TPayloadHeaderRead{ range, FullChunkRange.BuildSubset(range.Offset, sizeof(ui32)), {} });
        if (inserted) {
            reading->AddRange(it->second.ReadRange);
        }
    }
}

TConclusion<ui64> TColumnChunkRestoreInfo::ReadPayloadHeaders(
    const std::shared_ptr<IBlobsReadingAction>& reading, const TString& storageId, NBlobOperations::NRead::TCompositeReadBlobs& blobs) {
    ui64 bytesRead = 0;
    std::optional<TString> error;
    for (auto& [_, state] : PayloadHeaders) {
        const auto data = blobs.ExtractVerified(storageId, state.ReadRange);
        bytesRead += data.size();
        if (data.size() != state.ReadRange.GetSize()) {
            error = "SubColumns V2 payload header read is truncated";
        }
        state.Prefix += data;
    }
    if (error) {
        return TConclusionStatus::Fail(*error);
    }
    for (auto it = PayloadHeaders.begin(); it != PayloadHeaders.end();) {
        auto& state = it->second;
        if (state.Prefix.size() < sizeof(ui32)) {
            return TConclusionStatus::Fail("SubColumns V2 payload size prefix is truncated");
        }
        const ui32 protoSize = LittleToHost(ReadUnaligned<ui32>(state.Prefix.data()));
        const ui64 headerSize = sizeof(ui32) + ui64(protoSize);
        if (protoSize > static_cast<ui32>(Max<int>()) || headerSize >= state.PayloadRange.Size) {
            return TConclusionStatus::Fail("SubColumns V2 payload header exceeds its range");
        }
        if (state.Prefix.size() < headerSize) {
            state.ReadRange = FullChunkRange.BuildSubset(state.PayloadRange.Offset + state.Prefix.size(), headerSize - state.Prefix.size());
            reading->AddRange(state.ReadRange);
            ++it;
        } else {
            const auto status =
                it->first.first ? PartialArray->InitColumnHeader(it->first.second, state.Prefix) : PartialArray->InitOthersHeader(state.Prefix);
            if (status.IsFail()) {
                return status;
            }
            it = PayloadHeaders.erase(it);
        }
    }
    return bytesRead;
}

void TColumnChunkRestoreInfo::InitV2Reading(
    const std::shared_ptr<IBlobsReadingAction>& reading, const TResolvedPaths& resolvedPaths, const bool dictionaryOnly) {
    ReadingInitialized = true;
    for (const auto& path : resolvedPaths) {
        if (!path) {
            continue;
        }
        if (path->Address.IsColumn) {
            const ui32 index = path->Address.Index;
            if (PartialArray->HasSubColumnData(*PartialArray->GetReadLayout().GetPathNames().KeyPaths[index]) || Chunks.contains(index)) {
                continue;
            }
            const auto* header = PartialArray->GetColumnPayloadHeader(index);
            YDB_LOG_VERIFY(header);
            const auto payload = PartialArray->GetReadLayout().GetColumnReadRange(index);
            const auto body = header->GetBodyRange();
            const ui32 size = dictionaryOnly ? GetDictionaryPrefixSize(index).value() : body.Size;
            const auto range = FullChunkRange.BuildSubset(payload.Offset + body.Offset, size);
            reading->AddRange(range);
            AddFetchData(range, index, dictionaryOnly);
        } else if (!PartialArray->HasOthers() && !OthersReadData && !OthersBlobs) {
            YDB_LOG_VERIFY(!dictionaryOnly);
            const auto* header = PartialArray->GetOthersPayloadHeader();
            YDB_LOG_VERIFY(header);
            const auto body = header->GetBodyRange();
            OthersReadData = FullChunkRange.BuildSubset(PartialArray->GetReadLayout().GetOthersReadRange()->Offset + body.Offset, body.Size);
            reading->AddRange(*OthersReadData);
        }
    }
}

TConclusionStatus TColumnChunkRestoreInfo::RestoreV2Bodies(const NColumnShard::TSubColumnCounters& counters) {
    YDB_LOG_VERIFY(IsSubColumnsV2());
    if (Chunks.size() == 1 && Chunks.begin()->second.GetDictionaryOnly()) {
        return TConclusionStatus::Success();
    }
    const bool hasBodies = OthersBlobs || !Chunks.empty();
    if (OthersBlobs) {
        counters.GetOtherCounters().OnRead(OthersBlobs->size());
        auto result = PartialArray->InitOthersBody(*OthersBlobs, ChunkExternalInfo, BodyFilter);
        if (result.IsFail()) {
            return result;
        }
        OthersBlobs.reset();
    }
    for (const auto& [index, chunk] : Chunks) {
        YDB_LOG_VERIFY(!chunk.GetDictionaryOnly());
        const auto body = chunk.GetBlobDataVerified();
        counters.GetColumnCounters().OnRead(body.size());
        auto result = PartialArray->InitColumnBody(index, body, ChunkExternalInfo, BodyFilter);
        if (result.IsFail()) {
            return result;
        }
    }
    Chunks.clear();
    if (hasBodies) {
        ReadingInitialized = false;
    }
    return TConclusionStatus::Success();
}

TString TColumnChunkRestoreInfo::GetColumnName(const ui32 index) const {
    return IsSubColumnsV2() ? *PartialArray->GetReadLayout().GetPathNames().KeyPaths[index]
                            : PartialArray->GetHeader().GetColumnStats().GetColumnNameString(index);
}

ui64 TColumnChunkRestoreInfo::GetColumnRawBytes(const ui32 index) const {
    return IsSubColumnsV2() ? PartialArray->GetColumnPayloadHeader(index)->GetProto().GetRawBytes()
                            : PartialArray->GetHeader().GetColumnStats().GetColumnSize(index);
}

ui64 TColumnChunkRestoreInfo::GetOthersRawBytes() const {
    if (!IsSubColumnsV2()) {
        return PartialArray->GetHeader().GetOthersSize();
    }
    ui64 result = 0;
    for (const auto& stats : PartialArray->GetOthersPayloadHeader()->GetProto().GetPathStats()) {
        result += stats.GetRawBytes();
    }
    return result;
}

ui32 TColumnChunkRestoreInfo::GetHeaderPrefetchBytes() {
    ui32 result = 4096;
    if (HasAppData() && AppData()->ColumnShardConfig.HasSubColumnsHeaderPrefetchBytes()) {
        result = AppData()->ColumnShardConfig.GetSubColumnsHeaderPrefetchBytes();
    }
    YDB_LOG_VERIFY(result >= sizeof(ui32), {"subColumnsHeaderPrefetchBytes", result});
    return result;
}

bool TSubColumnsReadPlanner::AllChunksSupportDictionaryOnly(const std::vector<TColumnChunkRestoreInfo>& chunks,
    const std::vector<TString>& subColumns, const std::vector<NArrow::NAccessor::NSubColumns::TParsedJsonPath>& parsedPaths,
    const std::vector<TColumnChunkRestoreInfo::TResolvedPaths>& resolvedPaths) const {
    if (!DictionaryOnly || subColumns.size() != 1) {
        return false;
    }
    bool anyRealChunk = false;
    for (size_t i = 0; i < chunks.size(); ++i) {
        const auto& chunk = chunks[i];
        if (!chunk.GetFullChunkRange().GetSize()) {
            continue;
        }
        if (!chunk.HasPartialArray()) {
            return false;
        }
        anyRealChunk = true;
        if (!chunk.CanRestoreDictionaryOnly(subColumns[0], parsedPaths[0], resolvedPaths[i])) {
            return false;
        }
    }
    return anyRealChunk;
}

void TSubColumnsReadPlanner::InitNextReading(std::vector<TColumnChunkRestoreInfo>& chunks, const std::shared_ptr<IBlobsReadingAction>& reading,
    const std::vector<TString>& subColumns, const std::vector<NArrow::NAccessor::NSubColumns::TParsedJsonPath>& parsedPaths) {
    YDB_LOG_VERIFY(subColumns.size() == parsedPaths.size());
    bool headersPending = false;
    std::vector<TColumnChunkRestoreInfo::TResolvedPaths> resolvedPaths(chunks.size());
    for (size_t i = 0; i < chunks.size(); ++i) {
        auto& chunk = chunks[i];
        if (chunk.GetFullChunkRange().GetSize()) {
            resolvedPaths[i] = chunk.ResolvePaths(parsedPaths);
            chunk.InitHeaderReading(reading, resolvedPaths[i]);
            headersPending |= chunk.HasPendingHeaders();
        }
    }
    if (headersPending) {
        return;
    }
    if (!BodyReadingStarted) {
        DictionaryOnly = AllChunksSupportDictionaryOnly(chunks, subColumns, parsedPaths, resolvedPaths);
        BodyReadingStarted = true;
    }
    for (size_t i = 0; i < chunks.size(); ++i) {
        auto& chunk = chunks[i];
        if (!chunk.GetReadingInitialized() && chunk.GetFullChunkRange().GetSize()) {
            chunk.InitReading(reading, subColumns, parsedPaths, resolvedPaths[i], DictionaryOnly);
        }
    }
}

}   // namespace NKikimr::NOlap::NReader::NCommon
