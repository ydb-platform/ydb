#include "kqp_stream_lookup_worker.h"
#include "kqp_stream_lookup_join_helpers.h"
#include "kqp_vector_index_levels_cache.h"

#include <ydb/core/kqp/common/kqp_resolve.h>
#include <ydb/core/kqp/common/kqp_types.h>
#include <ydb/core/kqp/runtime/kqp_scan_data.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/tx/datashard/range_ops.h>
#include <ydb/core/protos/query_stats.pb.h>
#include <ydb/core/scheme/protos/type_info.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <ydb/library/yql/dq/runtime/dq_transport.h>

namespace NKikimr {
namespace NKqp {

constexpr ui64 SEQNO_SPACE = 40;

// Upper bound on the DQ task id whose rowSeqNo (taskId << SEQNO_SPACE) round-trips
// losslessly through the cookie of the given format version. The cookie reserves
// some low bits for flags, so taskId + counter must fit in 64 - reservedBits bits.
//
// v0 keeps the historical (intentionally too permissive) 2^24 bound so that with
// the new-format feature flag disabled behavior is byte-identical to before; that
// path still overflows for taskId >= 16, exactly as it does on current main.
ui64 MaxTaskIdForCookieVersion(ui32 version) {
    const ui64 reservedBits = (version == StreamLookupJoinCookieVersionLegacy)
        ? 0
        : StreamLookupJoinCookieV1ReservedBits;
    return 1ULL << (64 - SEQNO_SPACE - reservedBits);
}

TStreamLookupShardReadResult::TStreamLookupShardReadResult(const ui64 shardId, THolder<TEventHandle<TEvDataShard::TEvReadResult>> readResult, NMiniKQL::TAllocState* alloc)
    : ShardId(shardId)
    , ReadResult(std::move(readResult))
{
    CalculatedSize = ReadResult->Get()->GetDataSizeEstimate();
    if (CalculatedSize) {
        alloc->OffloadAlloc(CalculatedSize);
    }
}

void TStreamLookupShardReadResult::Untrack(NMiniKQL::TAllocState* alloc) {
    if (CalculatedSize) {
        alloc->OffloadFree(CalculatedSize);
        CalculatedSize = 0;
    }
}

TStreamLookupShardReadResult::~TStreamLookupShardReadResult() {
    Y_ASSERT(CalculatedSize == 0);
}

namespace {

// Check if this is a vector index level table
bool IsVectorIndexLevelTable(const TString& tablePath) {
    return tablePath.EndsWith(NTableIndex::NKMeans::LevelTable);
}

struct TCacheData {
    ui64 PendingReads = 0;
    TOwnedCellVecBatch Batch;
};

struct TReadState {
    std::vector<TOwnedTableRange> PendingKeys;
    std::optional<TString> CacheKey;

    TMaybe<TOwnedCellVec> LastProcessedKey;
    ui32 FirstUnprocessedQuery = 0;
    ui64 LastSeqNo = 0;
};

struct TSizedUnboxedValue {
    NUdf::TUnboxedValue Data;
    ui32 StorageBytes = 0;
    ui32 ComputeSize = 0;
};


void UpdateContinuationData(const NKikimrTxDataShard::TEvReadResult& record, TReadState& state) {
    if (record.GetFinished()) {
        state.FirstUnprocessedQuery = state.PendingKeys.size();
        return;
    }

    YQL_ENSURE(record.HasContinuationToken(), "Successful TEvReadResult should contain continuation token");
    NKikimrTxDataShard::TReadContinuationToken continuationToken;
    bool parseResult = continuationToken.ParseFromString(record.GetContinuationToken());
    YQL_ENSURE(parseResult, "Failed to parse continuation token");
    state.FirstUnprocessedQuery = continuationToken.GetFirstUnprocessedQuery();

    if (continuationToken.HasLastProcessedKey()) {
        TSerializedCellVec lastKey(continuationToken.GetLastProcessedKey());
        state.LastProcessedKey = TOwnedCellVec(lastKey.GetCells());
    } else {
        state.LastProcessedKey.Clear();
    }
}

}  // !namespace

TKqpStreamLookupWorker::TKqpStreamLookupWorker(TLookupSettings&& settings,
    const NMiniKQL::TTypeEnvironment& typeEnv, const NMiniKQL::THolderFactory& holderFactory)
    : TypeEnv(typeEnv)
    , HolderFactory(holderFactory)
    , Settings(std::move(settings)) {
    KeyColumnTypes.resize(Settings.KeyColumns.size());
    for (const auto& [_, columnInfo] : Settings.KeyColumns) {
        YQL_ENSURE(columnInfo.KeyOrder < static_cast<i64>(KeyColumnTypes.size()));
        KeyColumnTypes[columnInfo.KeyOrder] = columnInfo.PType;
    }
}

TKqpStreamLookupWorker::~TKqpStreamLookupWorker() {
}

std::string TKqpStreamLookupWorker::GetTablePath() const {
    return Settings.TablePath;
}

TTableId TKqpStreamLookupWorker::GetTableId() const {
    return Settings.TableId;
}

class TKqpLookupRows : public TKqpStreamLookupWorker {
public:
    TKqpLookupRows(TLookupSettings&& settings, const NMiniKQL::TTypeEnvironment& typeEnv,
        const NMiniKQL::THolderFactory& holderFactory, TIntrusivePtr<TVectorIndexLevelsCache> vectorIndexLevelsCache)
        : TKqpStreamLookupWorker(std::move(settings), typeEnv, holderFactory)
        , VectorIndexLevelsCache(
            IsVectorIndexLevelTable(Settings.TablePath) && vectorIndexLevelsCache && vectorIndexLevelsCache->MaxBytes() > 0
                ? std::move(vectorIndexLevelsCache)
                : nullptr)
    {
        if (!VectorIndexLevelsCache) {
            return;
        }
        if (!FillLevelCacheFormat()) {
            VectorIndexLevelsCache = nullptr;
        }
    }

    bool FillLevelCacheFormat() {
        // Vector index levels cache contains rows in [id, centroid] format,
        // but the stream lookup expects and reads them in a different order,
        // so we have to convert the order.
        const size_t lookupKeySize = std::min(Settings.KeyColumns.size(), Settings.InputColumns.size());
        if (lookupKeySize != 1 ||
            Settings.InputColumns[0].KeyOrder != 0 ||
            Settings.InputColumns[0].Name != NTableIndex::NKMeans::ParentColumn) {
            // Only __ydb_parent lookups can be cached
            return false;
        }
        for (ui32 i = 0; i < Settings.Columns.size(); ++i) {
            const auto& name = Settings.Columns[i].Name;
            if (name == NTableIndex::NKMeans::IdColumn) {
                VectorCacheIdColumn = i;
            } else if (name == NTableIndex::NKMeans::CentroidColumn) {
                VectorCacheCentroidColumn = i;
            } else if (name == NTableIndex::NKMeans::ParentColumn) {
                VectorCacheParentColumn = i;
            } else {
                // Unknown column requested, can't use cache
                return false;
            }
        }
        return (VectorCacheIdColumn >= 0 && VectorCacheCentroidColumn >= 0);
    }

    virtual ~TKqpLookupRows() = default;

    void ClearResults(NMiniKQL::TAllocState& allocState) final {
        while (!ReadResults.empty()) {
            ReadResults.front().Untrack(&allocState);
            ReadResults.pop_front();
        }
    }

    void AddInputRow(NUdf::TUnboxedValue inputRow) final {
        const size_t lookupKeySize = std::min(Settings.KeyColumns.size(), Settings.InputColumns.size());
        NMiniKQL::TStringProviderBackend backend;
        std::vector<TCell> keyCells(lookupKeySize);

        for (size_t colId = 0; colId < Settings.InputColumns.size(); ++colId) {
            const auto& lookupKeyColumn = Settings.InputColumns[colId];
            if (0 <= lookupKeyColumn.KeyOrder) {
                AFL_ENSURE(lookupKeyColumn.KeyOrder < static_cast<i64>(keyCells.size()));
                // when making a cell we don't really need to make a copy of data, because
                // TOwnedCellVec will make its' own copy.
                keyCells[lookupKeyColumn.KeyOrder] = MakeCell(lookupKeyColumn.PType,
                    inputRow.GetElement(colId), backend, /* copy */ false);
            } else {
                AFL_ENSURE(Settings.LookupStrategy == NKqpProto::EStreamLookupStrategy::LOCK_AND_LOOKUP);
            }
        }

        AddInputRowImpl(std::move(keyCells));
    }

    void AddInputRow(TConstArrayRef<TCell> inputRow) final {
        const i32 lookupKeySize = std::min(Settings.KeyColumns.size(), Settings.InputColumns.size());
        NMiniKQL::TStringProviderBackend backend;
        std::vector<TCell> keyCells(lookupKeySize);

        for (size_t colId = 0; colId < Settings.InputColumns.size(); ++colId) {
            const auto& lookupKeyColumn = Settings.InputColumns[colId];
            if (0 <= lookupKeyColumn.KeyOrder) {
                AFL_ENSURE(lookupKeyColumn.KeyOrder < static_cast<i64>(keyCells.size()));
                keyCells[lookupKeyColumn.KeyOrder] = inputRow[colId];
            } else {
                AFL_ENSURE(Settings.LookupStrategy == NKqpProto::EStreamLookupStrategy::LOCK_AND_LOOKUP);
            }
        }

        AddInputRowImpl(std::move(keyCells));
    }

    virtual void AddInputRowImpl(std::vector<TCell> keyCells) {
        std::optional<TString> cacheKey;
        if (VectorIndexLevelsCache) {
            cacheKey = TSerializedCellVec::Serialize(keyCells);
            auto result = VectorIndexLevelsCache->Get(Settings.TableId.PathId, cacheKey.value());
            if (result && !result->BatchRows.empty()) {
                PendingBatches.push_back(RestoreCachedBatch(*result, keyCells));
                return;
            }
        }

        if (keyCells.size() < Settings.KeyColumns.size()) {
            // build prefix range [[key_prefix, NULL, ..., NULL], [key_prefix, +inf, ..., +inf])
            std::vector<TCell> fromCells(Settings.KeyColumns.size());
            for (size_t i = 0; i < keyCells.size(); ++i) {
                fromCells[i] = keyCells[i];
            }

            bool fromInclusive = true;
            bool toInclusive = false;

            UnprocessedKeys.emplace_back(fromCells, fromInclusive, keyCells, toInclusive);
        } else {
            // full pk, build point
            UnprocessedKeys.emplace_back(std::move(keyCells));
        }

        if (cacheKey.has_value()) {
            CacheKeys.emplace_back(std::move(cacheKey.value()));
        }
    }

    // Convert the canonical cached rows ([id, centroid]) into the column order
    // this worker produces, restoring the extra key columns from the lookup key.
    TEvKqp::TCachedLevelTableDataPtr RestoreCachedBatch(
        const TEvKqp::TCachedLevelTableData& data, TConstArrayRef<TCell> keyCells)
    {
        auto batch = MakeIntrusive<TEvKqp::TCachedLevelTableData>();
        TVector<TCell> cells(Settings.Columns.size());
        for (TConstArrayRef<TCell> row : data.BatchRows) {
            for (i32 i = 0; i < static_cast<i32>(cells.size()); ++i) {
                if (i == VectorCacheIdColumn) {
                    cells[i] = row[0];
                } else if (i == VectorCacheCentroidColumn) {
                    cells[i] = row[1];
                } else if (i == VectorCacheParentColumn) {
                    cells[i] = keyCells[0]; // __ydb_parent
                }
            }
            batch->BatchRows.Append(cells);
        }
        return batch;
    }

    void RebuildRequest(const ui64 shardId, const ui64& prevReadId, ui64& newReadId) final {
        auto it = ReadStateByReadId.find(prevReadId);
        if (it == ReadStateByReadId.end()) {
            return;
        }

        std::vector<TOwnedTableRange> unprocessedRanges;
        std::vector<TOwnedTableRange> unprocessedPoints;

        TReadState state = std::move(it->second);
        auto& ranges = state.PendingKeys;

        ReadStateByReadId.erase(it);

        // The read has to be retried, so its rows will be read again and the batch
        // cannot be completed from the rows already collected. Do not cache the key
        // in this case instead of tracking partially read keys.
        if (state.CacheKey) {
            DropCacheBatch(*state.CacheKey);
        }

        ui32 firstUnprocessedQuery = state.FirstUnprocessedQuery;
        const auto& lastProcessedKey = state.LastProcessedKey;

        if (lastProcessedKey) {
            YQL_ENSURE(firstUnprocessedQuery < ranges.size());
            auto unprocessedRange = ranges[firstUnprocessedQuery];
            YQL_ENSURE(!unprocessedRange.Point);

            unprocessedRanges.emplace_back(*lastProcessedKey, false,
                unprocessedRange.GetOwnedTo(), unprocessedRange.InclusiveTo);
            ++firstUnprocessedQuery;
        }

        for (ui32 i = firstUnprocessedQuery; i < ranges.size(); ++i) {
            if (ranges[i].Point) {
                unprocessedPoints.emplace_back(std::move(ranges[i]));
            } else {
                unprocessedRanges.emplace_back(std::move(ranges[i]));
            }
        }

        if (!unprocessedPoints.empty()) {
            THolder<TEvDataShard::TEvRead> request(new TEvDataShard::TEvRead());
            FillReadRequest(++newReadId, request, unprocessedPoints);
            ScheduledReads.emplace_back(shardId, std::move(request));
            YQL_ENSURE(ReadStateByReadId.emplace(
                newReadId,
                TReadState{
                    .PendingKeys = std::move(unprocessedPoints),
                }).second);
        }

        if (!unprocessedRanges.empty()) {
            THolder<TEvDataShard::TEvRead> request(new TEvDataShard::TEvRead());
            FillReadRequest(++newReadId, request, unprocessedRanges);
            ScheduledReads.emplace_back(shardId, std::move(request));
            YQL_ENSURE(ReadStateByReadId.emplace(
                newReadId,
                TReadState{
                    .PendingKeys = std::move(unprocessedRanges),
                }).second);
        }
    }
    size_t ScheduledRequestsCount() final {
        return ScheduledReads.size();
    }

    std::pair<ui64, THolder<TEvDataShard::TEvRead>> PopNextRequest() final {
        if (ScheduledReads.empty()) {
            return {0, nullptr};
        }

        std::pair<ui64, THolder<TEvDataShard::TEvRead>> next = std::move(ScheduledReads.front());
        ScheduledReads.pop_front();
        return std::move(next);
    }

    void BuildRequests(const TPartitionInfo& partitioning, ui64& readId) final {
        YQL_ENSURE(partitioning);

        std::unordered_map<ui64, std::vector<TOwnedTableRange>> rangesPerShard;
        std::unordered_map<ui64, std::vector<TOwnedTableRange>> pointsPerShard;

        while (!UnprocessedKeys.empty()) {
            auto range = std::move(UnprocessedKeys.front());
            UnprocessedKeys.pop_front();

            auto partitions = partitioning->GetIntersectionWithRange(GetKeyColumnTypes(), range);
            if (!CacheKeys.empty()) {
                ui64 pendingReads = 0;
                for(auto [shardId, range] : partitions) {
                    THolder<TEvDataShard::TEvRead> request(new TEvDataShard::TEvRead());
                    std::vector<TOwnedTableRange> ranges = {range};
                    ui64 nextReadId = ++readId;
                    FillReadRequest(nextReadId, request, ranges);
                    ScheduledReads.emplace_back(shardId, std::move(request));
                    ++pendingReads;
                    YQL_ENSURE(ReadStateByReadId.emplace(
                        nextReadId,
                        TReadState{
                            .PendingKeys = std::move(ranges),
                            .CacheKey = CacheKeys.front(),
                        }).second);
                }

                CacheKeysMap[CacheKeys.front()] = {.PendingReads = pendingReads};
                CacheKeys.pop_front();
                continue;
            }

            for (auto [shardId, range] : partitions) {
                if (range.Point) {
                    pointsPerShard[shardId].push_back(std::move(range));
                } else {
                    rangesPerShard[shardId].push_back(std::move(range));
                }
            }
        }

        for (auto& [shardId, points] : pointsPerShard) {
            THolder<TEvDataShard::TEvRead> request(new TEvDataShard::TEvRead());
            FillReadRequest(++readId, request, points);
            ScheduledReads.emplace_back(shardId, std::move(request));
            YQL_ENSURE(ReadStateByReadId.emplace(
                readId,
                TReadState{
                    .PendingKeys = std::move(points),
                }).second);
        }

        for (auto& [shardId, ranges] : rangesPerShard) {
            THolder<TEvDataShard::TEvRead> request(new TEvDataShard::TEvRead());
            FillReadRequest(++readId, request, ranges);
            ScheduledReads.emplace_back(shardId, std::move(request));
            YQL_ENSURE(ReadStateByReadId.emplace(
                readId,
                TReadState{
                    .PendingKeys = std::move(ranges),
                }).second);
        }
    }

    bool HasPendingResults() final {
        return !ReadResults.empty() || !PendingBatches.empty();
    }

    void AddResult(TStreamLookupShardReadResult result) final {
        const auto& record = result.ReadResult->Get()->Record;
        YQL_ENSURE(record.GetStatus().GetCode() == Ydb::StatusIds::SUCCESS);

        auto it = ReadStateByReadId.find(record.GetReadId());
        YQL_ENSURE(it != ReadStateByReadId.end());

        if (!record.GetFinished()) {
            UpdateContinuationData(record, it->second);
        }

        ReadResults.emplace_back(std::move(result));
    }

    void ProcessResultRow(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, TConstArrayRef<TCell> resultRow, TReadResultStats& resultStats, ui64 shardId, bool hasReadStats) {
        YQL_ENSURE(resultRow.size() <= Settings.Columns.size(), "Result columns mismatch");

        if (Settings.VectorTopK && Settings.VectorTopK->DistinctColumnsSize()) {
            TVector<TCell> uniqueKey;

            for (auto& colIdx: Settings.VectorTopK->GetDistinctColumns()) {
                YQL_ENSURE(colIdx < resultRow.size(), "Unique column index is too large");
                uniqueKey.push_back(resultRow.at(colIdx));
            }

            TString serializedKey = TSerializedCellVec::Serialize(uniqueKey);

            if (UniqueKeys.contains(serializedKey)) {
                return;
            }
            UniqueKeys.insert(serializedKey);
        }

        NUdf::TUnboxedValue* rowItems = nullptr;
        auto row = HolderFactory.CreateDirectArrayHolder(Settings.Columns.size(), rowItems);
        i64 storageRowSize = 0;
        for (size_t colIndex = 0, resultColIndex = 0; colIndex < Settings.Columns.size(); ++colIndex) {
            const auto& column = Settings.Columns[colIndex];
            if (IsSystemColumn(column.Name)) {
                NMiniKQL::FillSystemColumn(rowItems[colIndex], shardId, column.Id, column.PType);
            } else {
                YQL_ENSURE(resultColIndex < resultRow.size());
                storageRowSize += resultRow[resultColIndex].Size();
                rowItems[colIndex] = NMiniKQL::GetCellValue(resultRow[resultColIndex], column.PType);
                ++resultColIndex;
            }
        }

        batch.push_back(std::move(row));
        storageRowSize = std::max(storageRowSize, (i64)8);


        if (!Settings.VectorTopK || !hasReadStats) {
            resultStats.ReadRowsCount += 1;
            resultStats.ReadBytesCount += storageRowSize;
        }

        resultStats.ResultRowsCount += 1;
        resultStats.ResultBytesCount += storageRowSize;
    }

    TReadResultStats ReplyResult(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, i64 ) final {
        TReadResultStats resultStats;
        batch.clear();

        while(!PendingBatches.empty()) {
            auto& frontline = PendingBatches.front();
            for(const auto& row: frontline->BatchRows) {
                ProcessResultRow(batch, row, resultStats, 0, false);
            }

            PendingBatches.pop_front();
        }

        while (!ReadResults.empty() && !resultStats.SizeLimitExceeded) {
            auto& result = ReadResults.front();
            if (!result.UnprocessedResultRow && Settings.VectorTopK &&
                result.ReadResult->Get()->Record.HasStats()) {
                resultStats.ReadRowsCount += result.ReadResult->Get()->Record.GetStats().GetRows();
                resultStats.ReadBytesCount += result.ReadResult->Get()->Record.GetStats().GetBytes();
            }
            for (; result.UnprocessedResultRow < result.ReadResult->Get()->GetRowsCount(); ++result.UnprocessedResultRow) {
                const auto& resultRow = result.ReadResult->Get()->GetCells(result.UnprocessedResultRow);
                ProcessResultRow(batch, resultRow, resultStats, result.ShardId, result.ReadResult->Get()->Record.HasStats());
            }

            auto it = ReadStateByReadId.find(result.ReadResult->Get()->Record.GetReadId());
            if (it != ReadStateByReadId.end()) {
                if (it->second.CacheKey.has_value()) {
                    auto entryIt = CacheKeysMap.find(it->second.CacheKey.value());
                    YQL_ENSURE(entryIt != CacheKeysMap.end());
                    auto& entry = entryIt->second;
                    for (ui32 idx = 0; idx < result.ReadResult->Get()->GetRowsCount(); idx++) {
                        const auto row = result.ReadResult->Get()->GetCells(idx);
                        const TCell cacheRow[2] = {row[VectorCacheIdColumn], row[VectorCacheCentroidColumn]};
                        entry.Batch.Append(TConstArrayRef<TCell>(cacheRow, 2));
                    }
                    if (result.ReadResult->Get()->Record.GetFinished()) {
                        entry.PendingReads--;
                        if (entry.PendingReads == 0) {
                            auto ptr = MakeIntrusive<TEvKqp::TCachedLevelTableData>();
                            ptr->BatchRows = std::move(entry.Batch);
                            VectorIndexLevelsCache->Put(Settings.TableId.PathId, it->second.CacheKey.value(), ptr);
                            CacheKeysMap.erase(entryIt);
                        }
                    }
                }
                if (result.ReadResult->Get()->Record.GetFinished()) {
                    // delete finished read
                    ReadStateByReadId.erase(it);
                }
            }
            ReadResults.front().Untrack(&TypeEnv.GetAllocator().Ref());
            ReadResults.pop_front();
        }

        return resultStats;
    }

    TReadResultStats ReadAllResult(std::function<void(TConstArrayRef<TCell>)> reader) final {
        TReadResultStats resultStats;

        while (!ReadResults.empty()) {
            auto& result = ReadResults.front();
            for (; result.UnprocessedResultRow < result.ReadResult->Get()->GetRowsCount(); ++result.UnprocessedResultRow) {
                const auto& resultRow = result.ReadResult->Get()->GetCells(result.UnprocessedResultRow);
                YQL_ENSURE(resultRow.size() <= Settings.Columns.size(), "Result columns mismatch");

                const i64 storageRowSize = std::max(
                    (i64)8,
                    std::accumulate(resultRow.begin(), resultRow.end(), (i64)0, [](i64 sum, const TCell& cell) {
                        return sum + cell.Size(); // Looks like it's better to use EstimateSize?
                    }));

                reader(resultRow);

                resultStats.ReadRowsCount += 1;
                resultStats.ReadBytesCount += storageRowSize;
                resultStats.ResultRowsCount += 1;
                resultStats.ResultBytesCount += storageRowSize;
            }

            if (result.UnprocessedResultRow == result.ReadResult->Get()->GetRowsCount()) {
                if (result.ReadResult->Get()->Record.GetFinished()) {
                    // delete finished read
                    auto it = ReadStateByReadId.find(result.ReadResult->Get()->Record.GetReadId());
                    ReadStateByReadId.erase(it);
                }

                ReadResults.front().Untrack(&TypeEnv.GetAllocator().Ref());
                ReadResults.pop_front();
            }
        }

        return resultStats;
    }

    bool AllRowsProcessed() final {
        return UnprocessedKeys.empty()
            && ReadStateByReadId.empty()
            && ReadResults.empty()
            && ScheduledReads.empty()
            && PendingBatches.empty();
    }

    void ResetRowsProcessing(ui64 readId) final {
        auto it = ReadStateByReadId.find(readId);
        if (it == ReadStateByReadId.end()) {
            return;
        }
        auto& keys = it->second.PendingKeys;

        if (it->second.CacheKey) {
            TString key;
            std::swap(key, it->second.CacheKey.value());
            DropCacheBatch(key);
        }

        ui32 firstUnprocessedQuery = it->second.FirstUnprocessedQuery;
        const auto& lastProcessedKey = it->second.LastProcessedKey;

        if (lastProcessedKey) {
            YQL_ENSURE(firstUnprocessedQuery < keys.size());
            auto unprocessedRange = keys[firstUnprocessedQuery];
            YQL_ENSURE(!unprocessedRange.Point);

            UnprocessedKeys.emplace_back(*lastProcessedKey, false,
                unprocessedRange.GetOwnedTo(), unprocessedRange.InclusiveTo);
            ++firstUnprocessedQuery;
        }

        for (ui32 keyIdx = firstUnprocessedQuery; keyIdx < keys.size(); ++keyIdx) {
            UnprocessedKeys.emplace_back(std::move(keys[keyIdx]));
        }

        ReadStateByReadId.erase(it);
    }

private:
    // Drops a partially collected level table batch. Used when a read of the key is
    // going to be retried: the batch cannot be completed from the rows already
    // collected, so the key is simply not cached this time.
    void DropCacheBatch(const TString& cacheKey) {
        CacheKeysMap.erase(cacheKey);
        for (auto& [readId, readState] : ReadStateByReadId) {
            if (readState.CacheKey && readState.CacheKey.value() == cacheKey) {
                readState.CacheKey.reset();
            }
        }
    }

    void FillReadRequest(ui64 readId, THolder<TEvDataShard::TEvRead>& request, const std::vector<TOwnedTableRange>& ranges) {
        auto& record = request->Record;

        record.SetReadId(readId);

        record.MutableTableId()->SetOwnerId(Settings.TableId.PathId.OwnerId);
        record.MutableTableId()->SetTableId(Settings.TableId.PathId.LocalPathId);
        record.MutableTableId()->SetSchemaVersion(Settings.TableId.SchemaVersion);

        for (const auto& column : Settings.Columns) {
            if (!IsSystemColumn(column.Name)) {
                record.AddColumns(column.Id);
            }
        }

        if (Settings.VectorTopK && !VectorIndexLevelsCache) {
            *record.MutableVectorTopK() = *Settings.VectorTopK;
        }

        if (!Settings.PoolId.empty()) {
            record.SetDatabaseId(Settings.Database);
            record.SetPoolId(Settings.PoolId);
        }

        YQL_ENSURE(!ranges.empty());
        if (ranges.front().Point) {
            request->Keys.reserve(ranges.size());
            for (auto& range : ranges) {
                YQL_ENSURE(range.Point);
                request->Keys.emplace_back(TSerializedCellVec(range.From));
            }
        } else {
            request->Ranges.reserve(ranges.size());
            for (auto& range : ranges) {
                YQL_ENSURE(!range.Point);

                if (range.To.size() < Settings.KeyColumns.size()) {
                    // absent cells mean infinity => in prefix notation `To` should be inclusive
                    request->Ranges.emplace_back(TSerializedTableRange(range.From, range.InclusiveFrom, range.To, true));
                } else {
                    request->Ranges.emplace_back(TSerializedTableRange(range));
                }
            }
        }
    }

private:
    std::unordered_map<TString, TCacheData> CacheKeysMap;
    std::deque<TString> CacheKeys;
    std::deque<TOwnedTableRange> UnprocessedKeys;
    std::deque<std::pair<ui64, THolder<TEvDataShard::TEvRead>>> ScheduledReads;
    std::unordered_map<ui64, TReadState> ReadStateByReadId;
    std::deque<TStreamLookupShardReadResult> ReadResults;
    std::unordered_set<TString> UniqueKeys;
    TIntrusivePtr<TVectorIndexLevelsCache> VectorIndexLevelsCache;
    std::deque<TEvKqp::TCachedLevelTableDataPtr> PendingBatches;
    i32 VectorCacheIdColumn = -1;
    i32 VectorCacheCentroidColumn = -1;
    i32 VectorCacheParentColumn = -1;
};

class TKqpJoinRows : public TKqpStreamLookupWorker {
public:
    TKqpJoinRows(TLookupSettings&& settings, ui64 taskId,
        const NMiniKQL::TTypeEnvironment& typeEnv,
        const NMiniKQL::THolderFactory& holderFactory, const NYql::NDqProto::TTaskInput& inputDesc)
        : TKqpStreamLookupWorker(std::move(settings), typeEnv, holderFactory)
        , InputDesc(inputDesc)
        , InputRowSeqNo(taskId << SEQNO_SPACE)
        , InputRowSeqNoLast((taskId + 1) << SEQNO_SPACE)
    {
        YQL_ENSURE(taskId < MaxTaskIdForCookieVersion(Settings.CookieFormatVersion));
        // read columns should contain join key and result columns
        for (const auto& joinKey : Settings.InputColumns) {
            ReadColumns.emplace(joinKey.Name, joinKey);
        }

        for (auto column : Settings.Columns) {
            ReadColumns.emplace(column.Name, column);
        }
    }

    struct TUnprocessedLeftRow {
        TConstArrayRef<TCell> JoinKey;
        TOwnedTableRange LookupKey;

        explicit TUnprocessedLeftRow(TConstArrayRef<TCell> joinKey, size_t keySize)
            : JoinKey(joinKey)
        {
            if (joinKey.size() < keySize) {
                std::vector <TCell> fromCells(keySize - joinKey.size());
                fromCells.insert(fromCells.begin(), joinKey.begin(), joinKey.end());
                bool fromInclusive = true;
                bool toInclusive = false;
                LookupKey = TOwnedTableRange(fromCells, fromInclusive, joinKey, toInclusive);
            } else {
                LookupKey = TOwnedTableRange(joinKey);
            }
        }
    };

    void AddInputRow(NUdf::TUnboxedValue inputRow) final {
        auto joinKey = inputRow.GetElement(1);
        std::vector<TCell> joinKeyCells(Settings.InputColumns.size());
        NMiniKQL::TStringProviderBackend backend;

        ui64 rowSeqNo;
        bool firstRow = true;
        bool lastRow = true;
        if (IsInputTriplet()) {
            auto value = inputRow.GetElement(2).Get<ui64>();
            auto cookie = TStreamLookupJoinRowCookie::Decode(value, Settings.CookieFormatVersion);
            rowSeqNo = cookie.RowSeqNo;
            firstRow = cookie.FirstRow;
            lastRow = cookie.LastRow;
        } else {
            rowSeqNo = InputRowSeqNo++;
            YQL_ENSURE(InputRowSeqNo < InputRowSeqNoLast);
        }

        if (joinKey.HasValue()) {
            for (size_t colId = 0; colId < Settings.InputColumns.size(); ++colId) {
                const auto& joinKeyColumn = Settings.InputColumns[colId];
                YQL_ENSURE(joinKeyColumn.KeyOrder < static_cast<i64>(joinKeyCells.size()));
                // when making a cell we don't really need to make a copy of data, because
                // TOwnedCellVec will make its' own copy.
                joinKeyCells[joinKeyColumn.KeyOrder] = MakeCell(joinKeyColumn.PType,
                    joinKey.GetElement(colId), backend,  /* copy */ false);
            }
        }

        TSizedUnboxedValue row{.Data=std::move(std::move(inputRow.GetElement(0))), .StorageBytes=0};
        row.ComputeSize = NYql::NDq::TDqDataSerializer::EstimateSize(row.Data, GetLeftRowType());
        ui64 joinKeyId = JoinKeySeqNo++;
        TOwnedCellVec cellVec(std::move(joinKeyCells));
        auto [resIt, _] = ResultRowsBySeqNo.emplace(
            rowSeqNo, MakeIntrusive<TResultBatch>(KeepRowsOrder() ? nullptr : &FlushedResultRows, HolderFactory, rowSeqNo, std::move(row), Settings.CookieFormatVersion));
        auto resultBatch = resIt->second;
        resultBatch->AcceptLeftRow(firstRow, lastRow);
        if (!IsKeyAllowed(cellVec)) {
            resultBatch->AddJoinKey(joinKeyId);
            resultBatch->OnJoinKeyFinished(joinKeyId);
            if (resultBatch->Completed()) {
                ResultRowsBySeqNo.erase(resIt);
            }

        } else {
            auto [it, success] = PendingLeftRowsByKey.emplace(cellVec, TJoinKeyInfo(joinKeyId));
            if (success) {
                UnprocessedRows.emplace_back(TUnprocessedLeftRow(cellVec, Settings.KeyColumns.size()));
            }
            it->second.ResultSeqNos.push_back(resultBatch);
            resultBatch->AddJoinKey(it->second.JoinKeyId);
            if (!success) {
                for (const auto& cachedRow : it->second.CachedRows) {
                    resultBatch->TryBuildResultRow(cachedRow);
                }
            }
        }
    }

    bool IsKeyAllowed(const TOwnedCellVec& cellVec) {
        auto allowNullKeysPrefixSize = Settings.AllowNullKeysPrefixSize;
        if (allowNullKeysPrefixSize >= cellVec.size()) {
            // all lookup key components can contain null
            return true;
        }

        // otherwise we can use nulls only for first allowNullKeysPrefixSize key components
        for (size_t i = 0; i < cellVec.size(); ++i) {
            if (cellVec[i].IsNull() && i >= allowNullKeysPrefixSize) {
                return false;
            }
        }

        return true;
    };

    void AddInputRow(TConstArrayRef<TCell>) final {
        YQL_ENSURE(false);
    }

    size_t ScheduledRequestsCount() final {
        return ScheduledReads.size();
    }

    std::pair<ui64, THolder<TEvDataShard::TEvRead>> PopNextRequest() final {
        if (ScheduledReads.empty()) {
            return {0, nullptr};
        }

        std::pair<ui64, THolder<TEvDataShard::TEvRead>> next = std::move(ScheduledReads.front());
        ScheduledReads.pop_front();
        return std::move(next);
    }

    void RebuildRequest(const ui64 shardId, const ui64& prevReadId, ui64& newReadId) final {
        auto readIt = ReadStateByReadId.find(prevReadId);
        if (readIt == ReadStateByReadId.end()) {
            return;
        }

        std::vector<TOwnedTableRange> unprocessedRanges;
        std::vector<TOwnedTableRange> unprocessedPoints;

        TReadState state = std::move(readIt->second);
        auto& ranges = state.PendingKeys;

        ReadStateByReadId.erase(readIt);

        ui32 firstUnprocessedQuery = state.FirstUnprocessedQuery;
        const auto& lastProcessedKey = state.LastProcessedKey;

        if (lastProcessedKey) {
            YQL_ENSURE(firstUnprocessedQuery < ranges.size());
            auto unprocessedRange = ranges[firstUnprocessedQuery];
            YQL_ENSURE(!unprocessedRange.Point);

            auto leftRowIt = PendingLeftRowsByKey.find(ExtractKeyPrefix(unprocessedRange));
            YQL_ENSURE(leftRowIt != PendingLeftRowsByKey.end());
            leftRowIt->second.PendingReads.erase(prevReadId);

            TOwnedTableRange range(*lastProcessedKey, false,
                unprocessedRange.GetOwnedTo(), unprocessedRange.InclusiveTo);

            unprocessedRanges.emplace_back(std::move(range));
            ++firstUnprocessedQuery;
        }

        for (ui32 i = firstUnprocessedQuery; i < ranges.size(); ++i) {
            auto leftRowIt = PendingLeftRowsByKey.find(ExtractKeyPrefix(ranges[i]));
            YQL_ENSURE(leftRowIt != PendingLeftRowsByKey.end());
            leftRowIt->second.PendingReads.erase(prevReadId);

            if (ranges[i].Point) {
                unprocessedPoints.emplace_back(std::move(ranges[i]));
            } else {
                unprocessedRanges.emplace_back(std::move(ranges[i]));
            }
        }

        if (!unprocessedPoints.empty()) {
            THolder<TEvDataShard::TEvRead> request(new TEvDataShard::TEvRead());
            FillReadRequest(++newReadId, request, unprocessedPoints);
            ScheduledReads.emplace_back(shardId, std::move(request));

            for (const auto& point : unprocessedPoints) {
                auto rowIt = PendingLeftRowsByKey.find(point.From);
                YQL_ENSURE(rowIt != PendingLeftRowsByKey.end());
                rowIt->second.PendingReads.insert(newReadId);
            }

            YQL_ENSURE(ReadStateByReadId.emplace(
                newReadId,
                TReadState{
                    .PendingKeys = std::move(unprocessedPoints),
                }).second);
        }

        if (!unprocessedRanges.empty()) {
            auto scheduleRanges = [&](std::vector<TOwnedTableRange> pending, ui64 totalRowsLimit) {
                THolder<TEvDataShard::TEvRead> request(new TEvDataShard::TEvRead());
                FillReadRequest(++newReadId, request, pending, totalRowsLimit);
                ScheduledReads.emplace_back(shardId, std::move(request));

                for (const auto& range : pending) {
                    auto rowIt = PendingLeftRowsByKey.find(ExtractKeyPrefix(range));
                    YQL_ENSURE(rowIt != PendingLeftRowsByKey.end());
                    rowIt->second.PendingReads.insert(newReadId);
                }

                YQL_ENSURE(ReadStateByReadId.emplace(
                    newReadId,
                    TReadState{
                        .PendingKeys = std::move(pending),
                    }).second);
            };

            if (Settings.LookupAny) {
                for (auto& range : unprocessedRanges) {
                    std::vector<TOwnedTableRange> single;
                    single.push_back(std::move(range));
                    scheduleRanges(std::move(single), 1);
                }
            } else {
                scheduleRanges(std::move(unprocessedRanges), 0);
            }
        }
    }

    void BuildRequests(const TPartitionInfo& partitioning, ui64& readId) final {
        YQL_ENSURE(partitioning);

        std::unordered_map<ui64, std::vector<TOwnedTableRange>> rangesPerShard;
        std::unordered_map<ui64, std::vector<TOwnedTableRange>> pointsPerShard;

        while (!UnprocessedKeys.empty()) {
            auto range = std::move(UnprocessedKeys.front());
            UnprocessedKeys.pop_front();

            auto partitions = partitioning->GetIntersectionWithRange(GetKeyColumnTypes(), range);
            for (auto [shardId, range] : partitions) {
                YQL_ENSURE(PendingLeftRowsByKey.contains(ExtractKeyPrefix(range)));

                if (range.Point) {
                    pointsPerShard[shardId].push_back(std::move(range));
                } else {
                    rangesPerShard[shardId].push_back(std::move(range));
                }
            }
        }

        while (!UnprocessedRows.empty()) {
            TUnprocessedLeftRow unprocessedRow = std::move(UnprocessedRows.front());
            UnprocessedRows.pop_front();
            bool hasRanges = false;
            auto partitions = partitioning->GetIntersectionWithRange(GetKeyColumnTypes(), TTableRange(unprocessedRow.LookupKey));
            for (auto[shardId, range] : partitions) {
                hasRanges = true;
                if (range.Point) {
                    pointsPerShard[shardId].push_back(std::move(range));
                } else {
                    rangesPerShard[shardId].push_back(std::move(range));
                }
            }

            if (!hasRanges) {
                auto it = PendingLeftRowsByKey.find(unprocessedRow.JoinKey);
                YQL_ENSURE(it != PendingLeftRowsByKey.end());
                for(TIntrusivePtr<TResultBatch>& resultRows : it->second.ResultSeqNos) {
                    resultRows->OnJoinKeyFinished(it->second.JoinKeyId);
                    if (resultRows->Completed()) {
                        ResultRowsBySeqNo.erase(resultRows->RowSeqNo);
                    }
                }
                PendingLeftRowsByKey.erase(it);
            }
        }

        for (auto& [shardId, points] : pointsPerShard) {
            THolder<TEvDataShard::TEvRead> request(new TEvDataShard::TEvRead());
            FillReadRequest(++readId, request, points);
            ScheduledReads.emplace_back(shardId, std::move(request));

            for (const auto& point : points) {
                auto rowIt = PendingLeftRowsByKey.find(point.From);
                YQL_ENSURE(rowIt != PendingLeftRowsByKey.end());
                rowIt->second.PendingReads.insert(readId);
            }

            YQL_ENSURE(ReadStateByReadId.emplace(
                readId,
                TReadState{
                    .PendingKeys = std::move(points),
                }).second);
        }

        for (auto& [shardId, ranges] : rangesPerShard) {
            auto scheduleRanges = [&](std::vector<TOwnedTableRange> pending, ui64 totalRowsLimit) {
                THolder<TEvDataShard::TEvRead> request(new TEvDataShard::TEvRead());
                FillReadRequest(++readId, request, pending, totalRowsLimit);
                ScheduledReads.emplace_back(shardId, std::move(request));

                for (const auto& range : pending) {
                    auto rowIt = PendingLeftRowsByKey.find(ExtractKeyPrefix(range));
                    YQL_ENSURE(rowIt != PendingLeftRowsByKey.end());
                    rowIt->second.PendingReads.insert(readId);
                }

                YQL_ENSURE(ReadStateByReadId.emplace(
                    readId,
                    TReadState{
                        .PendingKeys = std::move(pending),
                    }).second);
            };

            // TotalRowsLimit applies to the whole request. ANY prefix reads are split so the
            // limit of one row belongs to a single join key.
            if (Settings.LookupAny) {
                for (auto& range : ranges) {
                    std::vector<TOwnedTableRange> single;
                    single.push_back(std::move(range));
                    scheduleRanges(std::move(single), 1);
                }
            } else {
                scheduleRanges(std::move(ranges), 0);
            }
        }
    }

    bool HasPendingResults() final {
        OrderedFlushRows();

        return !FlushedResultRows.empty();
    }

    void AddResult(TStreamLookupShardReadResult result) final {
        const auto& record = result.ReadResult->Get()->Record;
        Y_DEFER {
            result.Untrack(&TypeEnv.GetAllocator().Ref());
        };

        YQL_ENSURE(record.GetStatus().GetCode() == Ydb::StatusIds::SUCCESS);

        auto pendingKeysIt = ReadStateByReadId.find(record.GetReadId());
        YQL_ENSURE(pendingKeysIt != ReadStateByReadId.end());

        for (; result.UnprocessedResultRow < result.ReadResult->Get()->GetRowsCount(); ++result.UnprocessedResultRow) {
            const auto& row = result.ReadResult->Get()->GetCells(result.UnprocessedResultRow);
            // result can contain fewer columns because of system columns
            YQL_ENSURE(row.size() <= ReadColumns.size(), "Result columns mismatch");

            std::vector<TCell> joinKeyCells(Settings.InputColumns.size());
            for (size_t joinKeyColumn = 0; joinKeyColumn < Settings.InputColumns.size(); ++joinKeyColumn) {
                auto columnIt = ReadColumns.find(Settings.InputColumns[joinKeyColumn].Name);
                YQL_ENSURE(columnIt != ReadColumns.end());
                joinKeyCells[Settings.InputColumns[joinKeyColumn].KeyOrder] = row[std::distance(ReadColumns.begin(), columnIt)];
            }

            auto leftRowIt = PendingLeftRowsByKey.find(joinKeyCells);
            YQL_ENSURE(leftRowIt != PendingLeftRowsByKey.end());
            if (Settings.LookupAny && !leftRowIt->second.CachedRows.empty()) {
                continue;
            }
            auto rightRow = leftRowIt->second.AttachRightRow(HolderFactory, Settings, ReadColumns, row);
            for(TIntrusivePtr<TResultBatch>& resultRows: leftRowIt->second.ResultSeqNos) {
                resultRows->TryBuildResultRow(rightRow);
            }
        }

        ui32 startAt = pendingKeysIt->second.FirstUnprocessedQuery;
        UpdateContinuationData(record, pendingKeysIt->second);
        ui32 endAt = pendingKeysIt->second.FirstUnprocessedQuery;

        const auto& ranges = pendingKeysIt->second.PendingKeys;
        for (; startAt < endAt; ++startAt) {
            auto leftRowIt = PendingLeftRowsByKey.find(ExtractKeyPrefix(ranges[startAt]));
            YQL_ENSURE(leftRowIt != PendingLeftRowsByKey.end());
            if (leftRowIt->second.FinishReadId(record.GetReadId())) {
                for(TIntrusivePtr<TResultBatch>& resultRows : leftRowIt->second.ResultSeqNos) {
                    resultRows->OnJoinKeyFinished(leftRowIt->second.JoinKeyId);
                    if (resultRows->Completed()) {
                        ResultRowsBySeqNo.erase(resultRows->RowSeqNo);
                    }
                }

                PendingLeftRowsByKey.erase(leftRowIt);
            }
        }

        if (record.GetFinished()) {
            ReadStateByReadId.erase(pendingKeysIt);
        }


    }

    bool AllRowsProcessed() final {
        return UnprocessedRows.empty()
            && UnprocessedKeys.empty()
            && ReadStateByReadId.empty()
            && ResultRowsBySeqNo.empty()
            && PendingLeftRowsByKey.empty()
            && FlushedResultRows.empty()
            && ScheduledReads.empty();
    }

    void ResetRowsProcessing(ui64 readId) final {
        auto readIt = ReadStateByReadId.find(readId);
        if (readIt == ReadStateByReadId.end()) {
            return;
        }

        auto& ranges = readIt->second.PendingKeys;

        ui32 firstUnprocessedQuery = readIt->second.FirstUnprocessedQuery;
        const auto& lastProcessedKey = readIt->second.LastProcessedKey;
        if (lastProcessedKey) {
            YQL_ENSURE(firstUnprocessedQuery < ranges.size());
            auto unprocessedRange = ranges[firstUnprocessedQuery];
            YQL_ENSURE(!unprocessedRange.Point);

            TOwnedTableRange range(*lastProcessedKey, false,
                unprocessedRange.GetOwnedTo(), unprocessedRange.InclusiveTo);

            auto leftRowIt = PendingLeftRowsByKey.find(ExtractKeyPrefix(range));
            YQL_ENSURE(leftRowIt != PendingLeftRowsByKey.end());
            leftRowIt->second.PendingReads.erase(readId);

            UnprocessedKeys.emplace_back(std::move(range));
            ++firstUnprocessedQuery;
        }

        for (ui32 i = firstUnprocessedQuery; i < ranges.size(); ++i) {
            auto& range = ranges[i];
            auto leftRowIt = PendingLeftRowsByKey.find(ExtractKeyPrefix(range));
            YQL_ENSURE(leftRowIt != PendingLeftRowsByKey.end());
            leftRowIt->second.PendingReads.erase(readId);

            UnprocessedKeys.emplace_back(std::move(range));
        }

        ReadStateByReadId.erase(readIt);
    }

    void OrderedFlushRows() {
        if (!KeepRowsOrder()) {
            return;
        }

        while(true) {
            auto it = ResultRowsBySeqNo.find(CurrentResultSeqNo);
            if (it == ResultRowsBySeqNo.end()) {
                break;
            }

            it->second->FlushRows(FlushedResultRows);
            if (!it->second->Completed()) {
                break;
            }

            ++CurrentResultSeqNo;
            ResultRowsBySeqNo.erase(it);
        }

        return;
    }

    TReadResultStats ReplyResult(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, i64) final {
        TReadResultStats resultStats;
        batch.clear();

        OrderedFlushRows();

        while (!FlushedResultRows.empty()) {
            TResultBatch::TResultRow& row = FlushedResultRows.front();
            batch.emplace_back(std::move(row.Data));
            resultStats.Add(row.Stats);
            FlushedResultRows.pop_front();
        }

        return resultStats;
    }

    TReadResultStats ReadAllResult(std::function<void(TConstArrayRef<TCell>)>) final {
        YQL_ENSURE(false);
    }

    ~TKqpJoinRows() {
        UnprocessedRows.clear();
        PendingLeftRowsByKey.clear();
        ResultRowsBySeqNo.clear();
        FlushedResultRows.clear();
    }
private:

    struct TResultBatch : public TAtomicRefCount<TResultBatch> {
        struct TResultRow {
            NUdf::TUnboxedValue Data;
            TReadResultStats Stats;
        };

        explicit TResultBatch(std::deque<TResultRow>* result, const NMiniKQL::THolderFactory& holderFactory, ui64 seqNo, TSizedUnboxedValue&& leftRow, ui32 cookieFormatVersion)
            : Result(result)
            , HolderFactory(holderFactory)
            , RowSeqNo(seqNo)
            , CookieFormatVersion(cookieFormatVersion)
            , LeftRow(std::move(leftRow))
        {
        }

        std::deque<TResultRow>* Result;
        const NMiniKQL::THolderFactory& HolderFactory;
        std::deque<TResultRow> Rows;
        std::unordered_set<ui64> PendingJoinKeys;
        ui32 FirstUnprocessedRow = 0;
        ui64 ProcessedRows = 0;
        bool FirstRow = false;
        bool LastRow = false;
        ui64 RowSeqNo = 0;
        ui32 CookieFormatVersion = 0;

        TSizedUnboxedValue LeftRow;
        TSizedUnboxedValue RightRow;

        bool ProcessedAllJoinKeys() const {
            return LastRow && PendingJoinKeys.empty();
        }

        void OnJoinKeyFinished(ui64 joinKeyId) {
            auto it = PendingJoinKeys.find(joinKeyId);
            if (it != PendingJoinKeys.end()) {
                PendingJoinKeys.erase(joinKeyId);
                TryBuildResultRow();
            }
        }

        void AddJoinKey(ui64 joinKeyId) {
            PendingJoinKeys.emplace(joinKeyId);
        }

        void AcceptLeftRow(bool firstRow, bool lastRow) {
            if (firstRow)
                FirstRow = true;

            if (lastRow)
                LastRow = true;
        }

        bool Completed() const {
            return Rows.empty() && FirstRow && LastRow && PendingJoinKeys.empty();
        }

        void FlushRows(std::deque<TResultRow>& externalStorage) {
            externalStorage.insert(externalStorage.end(), Rows.begin(), Rows.end());
            Rows.clear();
        }

        void TryBuildResultRow(std::optional<TSizedUnboxedValue> row = {}) {
            if (RightRow.Data.HasValue() || ProcessedAllJoinKeys()) {
                TReadResultStats rowStats;
                NUdf::TUnboxedValue resultRow;

                bool hasValue = RightRow.Data.HasValue();

                NUdf::TUnboxedValue* resultRowItems = nullptr;
                resultRow = HolderFactory.CreateDirectArrayHolder(3, resultRowItems);
                resultRowItems[0] = LeftRow.Data;
                resultRowItems[1] = std::move(RightRow.Data);
                auto rowCookie = TStreamLookupJoinRowCookie{.RowSeqNo=RowSeqNo, .LastRow=ProcessedAllJoinKeys(), .FirstRow=FirstRowInBatch()};
                resultRowItems[2] = NUdf::TUnboxedValuePod(rowCookie.Encode(CookieFormatVersion));

                rowStats.ReadRowsCount += (hasValue ? 1 : 0);
                rowStats.ReadBytesCount += RightRow.StorageBytes;
                rowStats.ResultRowsCount += 1;
                rowStats.ResultBytesCount += LeftRow.ComputeSize + RightRow.ComputeSize;

                ++ProcessedRows;
                if (Result) {
                    Result->emplace_back(std::move(resultRow), std::move(rowStats));
                } else {
                    Rows.emplace_back(std::move(resultRow), std::move(rowStats));
                }
            }

            if (row.has_value()) {
                RightRow = std::move(row.value());
            }
        }

        bool FirstRowInBatch() const {
            return ProcessedRows == 0;
        }
    };

    struct TJoinKeyInfo {
        TJoinKeyInfo(ui64 joinKeyId)
            : JoinKeyId(joinKeyId)
        {}

        ui64 JoinKeyId = 0;
        std::unordered_set<ui64> PendingReads;
        std::deque<TSizedUnboxedValue> CachedRows;
        std::vector<TIntrusivePtr<TResultBatch>> ResultSeqNos;

        bool FinishReadId(ui64 readId) {
            auto it = PendingReads.find(readId);
            YQL_ENSURE(it != PendingReads.end());
            PendingReads.erase(it);
            return Completed();
        }

        TSizedUnboxedValue AttachRightRow(const NMiniKQL::THolderFactory& HolderFactory, const TLookupSettings& Settings,
            const std::map<std::string, TSysTables::TTableColumnInfo>& ReadColumns,
            TConstArrayRef<TCell> rightRow,
            TMaybe<ui64> shardId = {})
        {
            NUdf::TUnboxedValue* rightRowItems = nullptr;
            CachedRows.emplace_back();
            TSizedUnboxedValue& row = CachedRows.back();
            row.Data = std::move(HolderFactory.CreateDirectArrayHolder(Settings.Columns.size(), rightRowItems));
            row.ComputeSize = 0;
            row.StorageBytes = 0;

            for (size_t colIndex = 0; colIndex < Settings.Columns.size(); ++colIndex) {
                const auto& column = Settings.Columns[colIndex];
                auto it = ReadColumns.find(column.Name);
                YQL_ENSURE(it != ReadColumns.end());

                if (IsSystemColumn(column.Name)) {
                    YQL_ENSURE(shardId);
                    NMiniKQL::FillSystemColumn(rightRowItems[colIndex], *shardId, column.Id, column.PType);
                    row.ComputeSize += sizeof(NUdf::TUnboxedValue);
                } else {
                    row.StorageBytes += rightRow[std::distance(ReadColumns.begin(), it)].Size();
                    rightRowItems[colIndex] = NMiniKQL::GetCellValue(rightRow[std::distance(ReadColumns.begin(), it)],
                        column.PType);
                    row.ComputeSize += NMiniKQL::GetUnboxedValueSize(rightRowItems[colIndex], column.PType).AllocatedBytes;
                }
            }

            return row;
        }

        bool Completed() const {
            return PendingReads.empty();
        }
    };

    bool KeepRowsOrder() const {
        return Settings.KeepRowsOrder;
    }

    void FillReadRequest(ui64 readId, THolder<TEvDataShard::TEvRead>& request, const std::vector<TOwnedTableRange>& ranges,
            ui64 totalRowsLimit = 0) {
        auto& record = request->Record;

        record.SetReadId(readId);

        record.MutableTableId()->SetOwnerId(Settings.TableId.PathId.OwnerId);
        record.MutableTableId()->SetTableId(Settings.TableId.PathId.LocalPathId);
        record.MutableTableId()->SetSchemaVersion(Settings.TableId.SchemaVersion);

        for (const auto& [name, column] : ReadColumns) {
            if (!IsSystemColumn(name)) {
                record.AddColumns(column.Id);
            }
        }

        YQL_ENSURE(!ranges.empty());
        if (ranges.front().Point) {
            request->Keys.reserve(ranges.size());
            for (auto& range : ranges) {
                YQL_ENSURE(range.Point);
                request->Keys.emplace_back(TSerializedCellVec(range.From));
            }
        } else {
            request->Ranges.reserve(ranges.size());
            for (auto& range : ranges) {
                YQL_ENSURE(!range.Point);
                if (range.To.size() < Settings.KeyColumns.size()) {
                    // Absent cells mean infinity. So in prefix notation `To` should be inclusive.
                    request->Ranges.emplace_back(TSerializedTableRange(range.From, range.InclusiveFrom, range.To, true));
                } else {
                    request->Ranges.emplace_back(TSerializedTableRange(range));
                }
            }
        }

        if (!Settings.PoolId.empty()) {
            record.SetDatabaseId(Settings.Database);
            record.SetPoolId(Settings.PoolId);
        }

        // Prefix reads of ANY joins must not scan every duplicate. The limit is per request,
        // so callers split ANY ranges into one range per request.
        if (totalRowsLimit) {
            record.SetTotalRowsLimit(totalRowsLimit);
        }
    }

    TConstArrayRef<TCell> ExtractKeyPrefix(const TOwnedTableRange& range) {
        if (range.From.size() == Settings.InputColumns.size()) {
            return range.From;
        }

        return range.From.subspan(0, Settings.InputColumns.size());
    }

    bool IsInputTriplet() {
        if (InputTupleType) {
            return InputTupleType->GetElementsCount() == 3;
        }

        auto inputTypeNode = NMiniKQL::DeserializeNode(TStringBuf{InputDesc.GetTransform().GetInputType()}, TypeEnv);
        YQL_ENSURE(inputTypeNode, "Failed to deserialize stream lookup transform output type");

        auto inputType = static_cast<NMiniKQL::TType*>(inputTypeNode);
        YQL_ENSURE(inputType->GetKind() == NMiniKQL::TType::EKind::Tuple, "Unexpected stream lookup output type");

        InputTupleType = AS_TYPE(NMiniKQL::TTupleType, inputType);
        return InputTupleType->GetElementsCount() == 3;
    }

    NMiniKQL::TStructType* GetLeftRowType() {
        if (LeftRowType) {
            // KIKIMR-23296: avoid allocating separate type structure for each lookup
            return LeftRowType;
        }
        YQL_ENSURE(InputDesc.HasTransform());

        auto outputTypeNode = NMiniKQL::DeserializeNode(TStringBuf{InputDesc.GetTransform().GetOutputType()}, TypeEnv);
        YQL_ENSURE(outputTypeNode, "Failed to deserialize stream lookup transform output type");

        auto outputType = static_cast<NMiniKQL::TType*>(outputTypeNode);
        YQL_ENSURE(outputType->GetKind() == NMiniKQL::TType::EKind::Tuple, "Unexpected stream lookup output type");

        const auto outputTupleType = AS_TYPE(NMiniKQL::TTupleType, outputType);
        YQL_ENSURE(outputTupleType->GetElementsCount() == 3);

        const auto outputLeftRowType = outputTupleType->GetElementType(0);
        YQL_ENSURE(outputLeftRowType->GetKind() == NMiniKQL::TType::EKind::Struct);

        LeftRowType = AS_TYPE(NMiniKQL::TStructType, outputLeftRowType);
        return LeftRowType;
    }

private:
    const NYql::NDqProto::TTaskInput& InputDesc;
    std::map<std::string, TSysTables::TTableColumnInfo> ReadColumns;
    std::deque<TUnprocessedLeftRow> UnprocessedRows;
    std::deque<TOwnedTableRange> UnprocessedKeys;
    std::unordered_map<ui64, TReadState> ReadStateByReadId;
    std::deque<std::pair<ui64, THolder<TEvDataShard::TEvRead>>> ScheduledReads;
    absl::flat_hash_map<TOwnedCellVec, TJoinKeyInfo, NKikimr::TCellVectorsHash, NKikimr::TCellVectorsEquals> PendingLeftRowsByKey;
    absl::flat_hash_map<ui64, TIntrusivePtr<TResultBatch>> ResultRowsBySeqNo;
    std::deque<TResultBatch::TResultRow> FlushedResultRows;
    ui64 InputRowSeqNo = 0;
    ui64 InputRowSeqNoLast = 0;
    ui64 JoinKeySeqNo = 0;
    ui64 CurrentResultSeqNo = 0;
    NMiniKQL::TStructType* LeftRowType = nullptr;
    NKikimr::NMiniKQL::TTupleType* InputTupleType = nullptr;
};

std::unique_ptr<TKqpStreamLookupWorker> CreateStreamLookupWorker(NKikimrKqp::TKqpStreamLookupSettings&& settings,
    ui64 taskId,
    const NMiniKQL::TTypeEnvironment& typeEnv, const NMiniKQL::THolderFactory& holderFactory,
    const NYql::NDqProto::TTaskInput& inputDesc,
    TIntrusivePtr<TVectorIndexLevelsCache> vectorIndexLevelsCache) {

    TLookupSettings preparedSettings;
    preparedSettings.TablePath = std::move(settings.GetTable().GetPath());
    preparedSettings.TableId = MakeTableId(settings.GetTable());

    if (settings.HasPoolId()) {
        preparedSettings.Database = settings.GetDatabase();
        preparedSettings.PoolId = settings.GetPoolId();
    }

    preparedSettings.AllowNullKeysPrefixSize = settings.HasAllowNullKeysPrefixSize() ? settings.GetAllowNullKeysPrefixSize() : 0;
    preparedSettings.KeepRowsOrder = settings.HasKeepRowsOrder() && settings.GetKeepRowsOrder();
    preparedSettings.LookupAny = settings.GetLookupAny();
    preparedSettings.CookieFormatVersion = settings.GetCookieFormatVersion();
    preparedSettings.LookupStrategy = settings.GetLookupStrategy();

    preparedSettings.KeyColumns.reserve(settings.GetKeyColumns().size());
    i32 keyOrder = 0;
    for (const auto& keyColumn : settings.GetKeyColumns()) {
        NScheme::TTypeInfo typeInfo = NScheme::TypeInfoFromProto(keyColumn.GetTypeId(), keyColumn.GetTypeInfo());
        preparedSettings.KeyColumns.emplace(
            keyColumn.GetName(),
            TSysTables::TTableColumnInfo{
                keyColumn.GetName(),
                keyColumn.GetId(),
                typeInfo,
                keyColumn.GetTypeInfo().GetPgTypeMod(),
                keyOrder++
            }
        );
    }

    preparedSettings.InputColumns.reserve(std::max(settings.GetInputColumns().size(), settings.GetLookupKeyColumns().size()));
    for (const auto& inputColumn : settings.GetInputColumns()) {
        NScheme::TTypeInfo typeInfo = NScheme::TypeInfoFromProto(inputColumn.GetTypeId(), inputColumn.GetTypeInfo());
        auto itKey = preparedSettings.KeyColumns.find(inputColumn.GetName());
        preparedSettings.InputColumns.emplace_back(TSysTables::TTableColumnInfo{
            inputColumn.GetName(),
            inputColumn.GetId(),
            typeInfo,
            inputColumn.GetTypeInfo().GetPgTypeMod(),
            itKey == std::end(preparedSettings.KeyColumns) ? -1 : itKey->second.KeyOrder
        });

        AFL_ENSURE(preparedSettings.LookupStrategy == NKqpProto::EStreamLookupStrategy::LOCK_AND_LOOKUP
            || preparedSettings.KeyColumns.contains(inputColumn.GetName()));
    }

    if (settings.GetInputColumns().empty()) {
        // For compatibility with old versions
        AFL_ENSURE(preparedSettings.InputColumns.empty());
        for (const auto& lookupKey : settings.GetLookupKeyColumns()) {
            auto columnIt = preparedSettings.KeyColumns.find(lookupKey);
            AFL_ENSURE(columnIt != preparedSettings.KeyColumns.end());
            preparedSettings.InputColumns.push_back(columnIt->second);
            AFL_ENSURE(columnIt->second.KeyOrder >= 0);
        }
    }

    preparedSettings.Columns.reserve(settings.GetColumns().size());
    for (const auto& column : settings.GetColumns()) {
        NScheme::TTypeInfo typeInfo = NScheme::TypeInfoFromProto(column.GetTypeId(), column.GetTypeInfo());
        preparedSettings.Columns.emplace_back(TSysTables::TTableColumnInfo{
            column.GetName(),
            column.GetId(),
            typeInfo,
            column.GetTypeInfo().GetPgTypeMod()
        });
    }

    if (preparedSettings.LookupStrategy == NKqpProto::EStreamLookupStrategy::LOCK_AND_LOOKUP) {
        std::vector<TString> inputColNames;
        inputColNames.reserve(preparedSettings.InputColumns.size());
        for (const auto& col : preparedSettings.InputColumns) {
            inputColNames.push_back(col.Name);
        }
        std::vector<TString> outputColNames;
        outputColNames.reserve(preparedSettings.Columns.size());
        for (const auto& col : preparedSettings.Columns) {
            outputColNames.push_back(col.Name);
        }
        YQL_ENSURE(inputColNames == outputColNames, "InputColumns must equal Columns for LOCK_AND_LOOKUP strategy");
    } else if (preparedSettings.LookupStrategy == NKqpProto::EStreamLookupStrategy::LOOKUP ||
               preparedSettings.LookupStrategy == NKqpProto::EStreamLookupStrategy::UNIQUE) {
        for (const auto& inputCol : preparedSettings.InputColumns) {
            auto keyIt = preparedSettings.KeyColumns.find(inputCol.Name);
            YQL_ENSURE(keyIt != preparedSettings.KeyColumns.end(),
                "InputColumns must only contain key columns for LOOKUP/UNIQUE strategy, got: " << inputCol.Name);
        }
    }

    if (preparedSettings.LookupStrategy != NKqpProto::EStreamLookupStrategy::LOCK_AND_LOOKUP) {
        AFL_ENSURE(preparedSettings.InputColumns.size() <= preparedSettings.KeyColumns.size());
    }

    if (settings.HasVectorTopK()) {
        preparedSettings.VectorTopK = std::make_unique<NKikimrKqp::TReadVectorTopK>(settings.GetVectorTopK());
    }

    switch (settings.GetLookupStrategy()) {
        case NKqpProto::EStreamLookupStrategy::LOOKUP:
        case NKqpProto::EStreamLookupStrategy::UNIQUE:
        case NKqpProto::EStreamLookupStrategy::LOCK_AND_LOOKUP:
            return std::make_unique<TKqpLookupRows>(std::move(preparedSettings), typeEnv, holderFactory, vectorIndexLevelsCache);
        case NKqpProto::EStreamLookupStrategy::JOIN:
        case NKqpProto::EStreamLookupStrategy::SEMI_JOIN:
            return std::make_unique<TKqpJoinRows>(std::move(preparedSettings), taskId, typeEnv, holderFactory, inputDesc);
        default:
            return {};
    }
}

std::unique_ptr<TKqpStreamLookupWorker> CreateLookupWorker(TLookupSettings&& settings,
    const NMiniKQL::TTypeEnvironment& typeEnv, const NMiniKQL::THolderFactory& holderFactory) {
    AFL_ENSURE(settings.LookupStrategy == NKqpProto::EStreamLookupStrategy::LOOKUP
            || settings.LookupStrategy == NKqpProto::EStreamLookupStrategy::UNIQUE);
    AFL_ENSURE(!settings.KeepRowsOrder);
    AFL_ENSURE(!settings.AllowNullKeysPrefixSize);
    AFL_ENSURE(settings.InputColumns.size() <= settings.KeyColumns.size());

    return std::make_unique<TKqpLookupRows>(std::move(settings), typeEnv, holderFactory, nullptr);
}

} // namespace NKqp
} // namespace NKikimr
