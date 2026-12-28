#include "datashard_failpoints.h"
#include "read_iterator_sampling.h"
#include "datashard_impl.h"
#include "datashard_read_operation.h"
#include "hnsw_index/hnsw_index.h"
#include "hnsw_index/hnsw_index_build_actor.h"
#include "setup_sys_locks.h"
#include "datashard_locks_db.h"
#include "probes.h"

#include <ydb/core/base/kmeans_clusters.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/formats/arrow/arrow_batch_builder.h>
#include <ydb/core/protos/kqp.pb.h>
#include <ydb/core/protos/query_stats.pb.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_read.h>
#include <ydb/core/tablet_flat/flat_table_key_blocks.h>

#include <ydb/library/actors/core/monotonic_provider.h>
#include <yql/essentials/public/issue/protos/issue_id.pb.h>

#include <util/generic/is_in.h>
#include <util/system/hp_timer.h>
#include <util/generic/scope.h>

#include <cmath>
#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

LWTRACE_USING(DATASHARD_PROVIDER)

namespace NKikimr::NDataShard {

using namespace NTabletFlatExecutor;

namespace {

bool CanUseHnsw(const TDataShard& shard, const TReadIteratorState& state, TPathId indexId) {
    if (!AppData()->FeatureFlags.GetEnableHnswIndex()) {
        return false;
    }
    // ANN candidate reads cannot observe conflicts on rows they did not visit.
    if (!shard.IsUserTable(state.PathId) || state.LockId || shard.GetVolatileTxManager().HasVolatileTxsAtSnapshot(state.ReadVersion)) {
        return false;
    }
    const auto& table = shard.GetUserTables().at(state.PathId.LocalPathId);
    const auto& record = state.Request->Record;
    const auto* index = table->HnswIndexes.FindPtr(indexId);
    if (!index || !record.HasVectorTopK()
            || record.GetVectorTopK().GetColumn() >= record.ColumnsSize()
            || index->VectorColumnTag != record.GetColumns(record.GetVectorTopK().GetColumn())) {
        return false;
    }
    return !state.ReadVersion.IsMax() && (!shard.IsFollower()
        || (!state.IsHeadRead && state.ReadVersion <= shard.GetHnswBuildVersion()));
}

} // namespace


struct TReadIteratorVectorTopItem {
    TOwnedCellVec Row;
    double Distance = 0;
    float CosineSimilarity = 0;
    TString UniqueKey;

    TReadIteratorVectorTopItem(TArrayRef<const TCell> cells, double distance, float cosineSimilarity, TString&& uniqueKey):
        Row(TOwnedCellVec(cells)),
        Distance(distance),
        CosineSimilarity(cosineSimilarity),
        UniqueKey(std::move(uniqueKey)) {
    }

    bool operator<(const TReadIteratorVectorTopItem& rhs) const {
        return Distance < rhs.Distance;
    }
};

struct TReadIteratorVectorTop {
    struct THnswCandidates {
        TRowVersion Version;
        ui64 QueryIndex;
        TVector<TSerializedCellVec> Keys;
        TVector<float> Scores;
        bool FilteredByRange = false;
    };

    ui32 Column = 0;
    ui32 Limit = 0;
    TString Target;
    std::unique_ptr<NKMeans::IClusters> KMeans;
    std::vector<ui32> DistinctColumns;
    ui32 HnswEfSearch = NKMeans::DefaultHnswEfSearch;
    bool ReturnScores = false;
    bool ReturnCosineSimilarity = false;
    bool OmitVectorPayload = false;

    // Set when a ready in-memory HNSW index is available for this table/column;
    // if set, TReader::IterateRange uses it instead of the brute-force scan below.
    std::shared_ptr<NDataShard::THnswIndex> HnswIndex;
    TPathId HnswIndexId;
    std::shared_ptr<void> HnswReadPin;
    TRowVersion HnswPinnedVersion;
    std::optional<THnswCandidates> HnswCandidates;
    std::optional<std::pair<NTable::TDatabase::TChangeCounter, TRowVersion>> CoveredFollowerSnapshot;

    std::unordered_set<TString> UniqueKeys;
    std::vector<TReadIteratorVectorTopItem> Rows;
    TVector<TCell> CompactRowScratch;
    ui64 TotalReadRows = 0;
    ui64 TotalReadBytes = 0;

    void AddRow(TConstArrayRef<TCell> cells, std::optional<float> score = {}, size_t embeddingBytes = 0) {
        TotalReadRows++;
        TotalReadBytes += EstimateSize(cells) + embeddingBytes;
        TString serializedKey;
        if (DistinctColumns.size()) {
            TVector<TCell> key;
            for (auto colIdx: DistinctColumns) {
                key.push_back(cells.at(colIdx));
            }
            serializedKey = TSerializedCellVec::Serialize(key);
            if (UniqueKeys.contains(serializedKey)) {
                return;
            }
        }
        const auto embedding = cells.at(Column).AsBuf();
        if (!score && !KMeans->IsExpectedFormat(embedding)) {
            return;
        }
        const double distance = score ? *score : KMeans->CalcDistance(embedding, Target);
        if (std::isnan(distance) || (Rows.size() == Limit && !(distance < Rows.front().Distance))) {
            return;
        }
        const float cosineSimilarity = ReturnCosineSimilarity ? NKMeans::CalcCosineSimilarity(embedding, Target) : 0;
        if (OmitVectorPayload && !score) {
            // Keep the ranking score and keys, without retaining another copy
            // of each embedding. Logical read-byte accounting above is unchanged.
            CompactRowScratch.assign(cells.begin(), cells.end());
            CompactRowScratch[Column] = TCell();
            cells = TConstArrayRef<TCell>(CompactRowScratch);
        }
        if (!DistinctColumns.empty()) {
            UniqueKeys.insert(serializedKey);
        }
        Rows.emplace_back(cells, distance, cosineSimilarity, std::move(serializedKey));
        std::push_heap(Rows.begin(), Rows.end());
        if (Rows.size() > Limit) {
            std::pop_heap(Rows.begin(), Rows.end());
            if (!DistinctColumns.empty()) {
                UniqueKeys.erase(Rows.back().UniqueKey);
            }
            Rows.pop_back();
        }
    }

    // Move all rows to BlockBuilder in sorted order
    size_t ToBlockBuilder(IBlockBuilder& blockBuilder, const NScheme::TTypeInfo* columnTypes,
            NKikimrTxDataShard::TEvReadResult& record) {
        size_t n = Rows.size();
        for (auto it = Rows.end(); it != Rows.begin(); it--) {
            std::pop_heap(Rows.begin(), it);
        }
        for (auto& item: Rows) {
            if (ReturnScores) {
                record.AddVectorScores(item.Distance);
            }
            if (ReturnCosineSimilarity) {
                record.AddVectorCosineSimilarities(item.CosineSimilarity);
            }
            blockBuilder.AddRow(TDbTupleRef(), TDbTupleRef(columnTypes, item.Row.data(), item.Row.size()));
        }
        Rows.clear();
        TotalReadRows = 0;
        TotalReadBytes = 0;
        return n;
    }
};

namespace {

constexpr ui64 MinRowsPerCheck  = 1000;
// Skipped units and empty ranges produce no rows to trigger time checks.
constexpr ui64 SampledWorkPerTimeCheck = 64;
constexpr ui64 MinBytesPerCheck = 1_MB;

TMaybe<ui64> ResolveVictimQuerySpanId(TMaybe<ui64> lockVictimQuerySpanId, ui64 currentQuerySpanId) {
    if (lockVictimQuerySpanId) {
        return lockVictimQuerySpanId;
    }

    if (currentQuerySpanId) {
        return TMaybe<ui64>(currentQuerySpanId);
    }

    return Nothing();
}

template <typename TReadResultRecord>
void EmitVictimAndDeferredBreakerTli(
    const TActorContext& ctx,
    ui64 tabletId,
    TReadResultRecord& record,
    TMaybe<ui64> victimQuerySpanId,
    ui64 breakerQuerySpanId,
    ui32 breakerNodeId)
{
    NDataIntegrity::LogVictimDetected(ctx, tabletId,
        "Read transaction was a victim of broken locks",
        victimQuerySpanId);

    if (!victimQuerySpanId) {
        return;
    }

    record.SetDeferredVictimQuerySpanId(*victimQuerySpanId);

    if (!breakerQuerySpanId) {
        return;
    }

    TVector<ui64> victimIds = {*victimQuerySpanId};
    NDataIntegrity::LogLocksBroken(ctx, tabletId,
        "Write transaction broke other locks (deferred)",
        {},
        TMaybe<ui64>(breakerQuerySpanId),
        victimIds);
    record.AddDeferredBreakerQuerySpanIds(breakerQuerySpanId);
    record.AddDeferredBreakerNodeIds(breakerNodeId);
}

class TRowCountBlockBuilder : public IBlockBuilder {
public:
    bool Start(const std::vector<std::pair<TString, NScheme::TTypeInfo>>&, ui64, ui64, TString&) override
    {
        return true;
    }

    void AddRow(const TDbTupleRef&, const TDbTupleRef&) override {
        ++RowCount;
    }

    TString Finish() override {
        return TString();
    }

    size_t Bytes() const override { return 0; }

private:
    ui64 RowCount = 0;

    std::unique_ptr<IBlockBuilder> Clone() const override {
        return nullptr;
    }
};

class TCellBlockBuilder : public IBlockBuilder {
public:
    bool Start(
        const std::vector<std::pair<TString, NScheme::TTypeInfo>>& columns,
        ui64 maxRowsInBlock,
        ui64 maxBytesInBlock,
        TString& err) override
    {
        Columns = columns;
        Y_UNUSED(maxRowsInBlock);
        Y_UNUSED(maxBytesInBlock);
        Y_UNUSED(err);
        return true;
    }

    void AddRow(const TDbTupleRef& key, const TDbTupleRef& value) override {
        Y_UNUSED(key);

        size_t DataSize = Batch.Append(value.Cells());
        BytesCount += DataSize;
    }

    TString Finish() override {
        return TString();
    }

    size_t Bytes() const override { return BytesCount; }

public:
    void FlushBatch(TOwnedCellVecBatch & result) {
        result = std::move(Batch);
        Batch = TOwnedCellVecBatch(std::make_unique<TMemoryPool>(InitialPoolSize));
    }

private:
    // Reserve 256 bytes for the private pool chunk header so the first allocation rounds to 8 KiB.
    static constexpr size_t InitialPoolSize = 8 * 1024 - 256;

    std::vector<std::pair<TString, NScheme::TTypeInfo>> Columns;

    TOwnedCellVecBatch Batch{std::make_unique<TMemoryPool>(InitialPoolSize)};
    ui64 BytesCount = 0;

    std::unique_ptr<IBlockBuilder> Clone() const override {
        return nullptr;
    }
};

struct TShortColumnInfo {
    NTable::TTag Tag;
    NScheme::TTypeInfo Type;
    TString Name;

    TShortColumnInfo(NTable::TTag tag, NScheme::TTypeInfo type, const TString& name)
        : Tag(tag)
        , Type(type)
        , Name(name)
    {}
};

struct TShortTableInfo {
    TShortTableInfo() = default;

    TShortTableInfo(const TUserTable::TCPtr& tableInfo, bool vectorTopK = false) {
        LocalTid = tableInfo->LocalTid;
        SchemaVersion = tableInfo->GetTableSchemaVersion();
        KeyColumnTypes = tableInfo->KeyColumnTypes;
        KeyColumnCount = tableInfo->KeyColumnIds.size();
        if (vectorTopK && AppData()->FeatureFlags.GetEnableHnswIndex() && !tableInfo->HnswIndexes.empty()) {
            HnswTable = tableInfo;
        }

        for (const auto& it: tableInfo->Columns) {
            const auto& column = it.second;
            if (column.IsBuildInProgress) {
                // Retain names for diagnostics without exposing unreadable columns.
                BuildingColumns.emplace(it.first, column.Name);
                continue;
            }
            Columns.emplace(it.first, TShortColumnInfo(it.first, column.Type, column.Name));
        }
    }

    TShortTableInfo(ui32 localTid, const NTable::TRowScheme& schema) {
        LocalTid = localTid;
        KeyColumnCount = schema.Keys->Types.size();
        KeyColumnTypes.reserve(KeyColumnCount);
        for (auto type: schema.Keys->Types) {
            KeyColumnTypes.push_back(type.ToTypeInfo());
        }

        // note that we don't have column names here, but
        // for cellvec we will not need them at all
        for (const auto& col: schema.Cols) {
            Columns.emplace(col.Tag, TShortColumnInfo(col.Tag, col.TypeInfo, ""));
        }
    }

    TVector<NScheme::TTypeInfo> GetColumnTypes(const std::vector<NTable::TTag>& tags) const {
        TVector<NScheme::TTypeInfo> result;
        result.reserve(tags.size());
        for (auto tag : tags) {
            auto it = Columns.find(tag);
            if (it == Columns.end()) {
                result.clear();
                break;
            }
            result.emplace_back(it->second.Type);
        }
        return result;
    }

    TVector<std::pair<TString, NScheme::TTypeInfo>> GetColumnNamesAndTypes(const std::vector<NTable::TTag>& tags) const {
        TVector<std::pair<TString, NScheme::TTypeInfo>> result;
        result.reserve(tags.size());
        for (auto tag : tags) {
            auto it = Columns.find(tag);
            if (it == Columns.end()) {
                result.clear();
                break;
            }
            result.emplace_back(it->second.Name, it->second.Type);
        }
        return result;
    }

    ui32 LocalTid = 0;
    ui64 SchemaVersion = 0;
    size_t KeyColumnCount = 0;
    TVector<NScheme::TTypeInfo> KeyColumnTypes;
    TMap<NTable::TTag, TShortColumnInfo> Columns;
    TMap<NTable::TTag, TString> BuildingColumns;
    TUserTable::TCPtr HnswTable;
};

std::unique_ptr<IBlockBuilder> CreateBlockBuilder(
    const TVector<std::pair<TString, NScheme::TTypeInfo>>& columns,
    NKikimrDataEvents::EDataFormat format,
    ui64 maxBlockRows, ui64 maxBlockBytes,
    TString& error)
{
    if (columns.empty()) {
        return std::make_unique<TRowCountBlockBuilder>();
    }

    std::unique_ptr<IBlockBuilder> blockBuilder;
    switch (format) {
    case NKikimrDataEvents::FORMAT_ARROW:
        blockBuilder.reset(new NArrow::TArrowBatchBuilder());
        break;
    case NKikimrDataEvents::FORMAT_CELLVEC:
        blockBuilder.reset(new TCellBlockBuilder());
        break;
    default:
        error = TStringBuilder() << "Unknown format: " << (int)format;
        return nullptr;
    }

    if (!blockBuilder->Start(columns, maxBlockRows, maxBlockBytes, error)) {
        error = TStringBuilder() << "Failed to start block builder: " << error;
        return nullptr;
    }

    return blockBuilder;
}

std::unique_ptr<IBlockBuilder> CreateBlockBuilder(
    const TReadIteratorState& state,
    const TShortTableInfo& tableInfo,
    TString& error)
{
    auto columns = tableInfo.GetColumnNamesAndTypes(state.Columns);
    if (columns.empty() && !state.Columns.empty()) {
        error = "Wrong columns requested";
        return nullptr;
    }

    return CreateBlockBuilder(columns, state.Format, state.Quota.Rows, state.Quota.Bytes, error);
}

std::vector<TRawTypeValue> ToRawTypeValue(
    TArrayRef<const TCell> keyCells,
    const TShortTableInfo& tableInfo,
    bool addNulls)
{
    std::vector<TRawTypeValue> result;
    result.reserve(keyCells.size());

    for (ui32 i = 0; i < keyCells.size(); ++i) {
        result.push_back(TRawTypeValue(keyCells[i].AsRef(), tableInfo.KeyColumnTypes[i].GetTypeId()));
    }

    // note that currently without nulls it is [prefix, +inf, +inf],
    // and with nulls it is  [prefix, null, null]
    if (addNulls)
        result.resize(tableInfo.KeyColumnTypes.size());

    return result;
}

TSerializedCellVec ExtendWithNulls(
    const TSerializedCellVec& cells,
    size_t columnCount)
{
    TVector<TCell> extendedCells;
    extendedCells.reserve(columnCount);
    for (const auto& cell: cells.GetCells()) {
        extendedCells.emplace_back(cell);
    }

    extendedCells.resize(columnCount, TCell());
    return TSerializedCellVec(extendedCells);
}

ui64 ResetRowSkips(NTable::TIteratorStats& stats)
{
    return std::exchange(stats.DeletedRowSkips, 0UL) +
        std::exchange(stats.InvisibleRowSkips, 0UL);
}

// note that reader captures state reference and must be used only
// after checking that state is still alive, i.e. read can be aborted
// between Execute() and Complete()
class TReader {
    const TReadIteratorState& State;
    IBlockBuilder& BlockBuilder;
    const TShortTableInfo& TableInfo;
    const TMonotonic StartTs;
    TDataShard* Self;

    const TTableId TableId;

    std::vector<NScheme::TTypeInfo> ColumnTypes;

    ui64 FirstUnprocessedQuery; // must be unsigned
    TString LastProcessedKey;
    bool LastProcessedKeyErased = false;

    ui64 RowsRead = 0;
    ui64 RowsProcessed = 0;
    ui64 RowsSinceLastCheck  = 0;
    ui64 BytesSinceLastCheck = 0;

    ui64 BytesInResult = 0;

    ui64 DeletedRowSkips = 0;
    ui64 InvisibleRowSkips = 0;
    bool HadInconsistentResult_ = false;

    NHPTimer::STime StartTime;
    NHPTimer::STime EndTime;

    static const NHPTimer::STime MaxCyclesPerIteration;

    NTable::ITransactionMapPtr TxMap;
    NTable::ITransactionObserverPtr TxObserver;
    absl::flat_hash_set<ui64> VolatileReadDependencies;
    bool VolatileWaitForCommit = false;

    const bool UsePrechargeForExtBlobs;

    struct TSamplingCtx {
        TAutoPtr<NTable::TSubset> Subset;
        NTable::TKeyBlocksLayout Layout;
        std::unique_ptr<NTable::TKeyBlockIterator> Units;
        TSamplingSelector Selector;
    };

    std::unique_ptr<TSamplingCtx> SamplingCtx;
    NKikimrTxDataShard::TReadSamplingStats SamplingStats;
    std::optional<NTable::TBounds> SamplingPending;
    // Commit new sampling decisions before a page-fault retry.
    bool SamplingProgress = false;
    ui64 SampledWorkSinceCheck = 0;

    enum class EReadStatus {
        Done,
        NeedData,
        NeedContinue,
    };

public:
    TReader(TReadIteratorState& state,
            IBlockBuilder& blockBuilder,
            const TShortTableInfo& tableInfo,
            TMonotonic ts,
            TDataShard* self)
        : State(state)
        , BlockBuilder(blockBuilder)
        , TableInfo(tableInfo)
        , StartTs(ts)
        , Self(self)
        , TableId(state.PathId.OwnerId, state.PathId.LocalPathId, state.SchemaVersion)
        , FirstUnprocessedQuery(State.FirstUnprocessedQuery)
        , LastProcessedKey(State.LastProcessedKey)
        , LastProcessedKeyErased(State.LastProcessedKeyErased)
        , UsePrechargeForExtBlobs(Self->GetUsePrechargeForExtBlobs())
        , SamplingPending(state.PendingSelectedUnit)
    {
        GetTimeFast(&StartTime);
        EndTime = StartTime;
    }

    EReadStatus ReadRange(
        TTransactionContext& txc,
        const TSerializedTableRange& range)
    {
        bool fromInclusive;
        bool toInclusive;
        TSerializedCellVec keyFromCells;
        TSerializedCellVec keyToCells;
        if (LastProcessedKey) {
            if (!State.Reverse) {
                keyFromCells = TSerializedCellVec(LastProcessedKey);
                fromInclusive = LastProcessedKeyErased;

                keyToCells = range.To;
                toInclusive = range.ToInclusive;
            } else {
                // reverse
                keyFromCells = range.From;
                fromInclusive = range.FromInclusive;

                keyToCells = TSerializedCellVec(LastProcessedKey);
                toInclusive = LastProcessedKeyErased;
            }
        } else {
            keyFromCells = range.From;
            fromInclusive = range.FromInclusive;

            keyToCells = range.To;
            toInclusive = range.ToInclusive;
        }

        const auto keyFrom = ToRawTypeValue(keyFromCells.GetCells(), TableInfo, fromInclusive);
        const auto keyTo = ToRawTypeValue(keyToCells.GetCells(), TableInfo, !toInclusive);

        // TODO: split range into parts like in read_columns

        NTable::TKeyRange iterRange;
        iterRange.MinKey = keyFrom;
        iterRange.MaxKey = keyTo;
        iterRange.MinInclusive = fromInclusive;
        iterRange.MaxInclusive = toInclusive;
        const TTableRange tableRange(
            keyFromCells.GetCells(), fromInclusive,
            keyToCells.GetCells(), toInclusive);
        const bool reverse = State.Reverse;

        SampleRangeStart(reverse ? keyToCells.GetCells() : keyFromCells.GetCells(), fromInclusive);

        txc.Env.EnableReadMissingReferences();
        Y_DEFER { txc.Env.DisableReadMissingReferences(); };

        if (const auto status = TryReadHnswRange(tableRange, txc)) {
            return *status;
        }
        if (!reverse) {
            auto iter = txc.DB.IterateRange(TableInfo.LocalTid, iterRange, State.Columns, State.ReadVersion, GetReadTxMap(), GetReadTxObserver());
            return IterateRange(iter.Get(), iterRange, txc);
        }
        auto iter = txc.DB.IterateRangeReverse(TableInfo.LocalTid, iterRange, State.Columns, State.ReadVersion, GetReadTxMap(), GetReadTxObserver());
        return IterateRange(iter.Get(), iterRange, txc);
    }

    void SampleRangeStart(TConstArrayRef<TCell> cells, bool fromInclusive) {
        if (cells.empty()) {
            return;
        }
        if (!fromInclusive || cells.size() >= TableInfo.KeyColumnTypes.size()) {
            Self->GetKeyAccessSampler()->AddSample(TableId, cells);
        } else {
            TVector<TCell> extended(cells.begin(), cells.end());
            extended.resize(TableInfo.KeyColumnTypes.size());
            Self->GetKeyAccessSampler()->AddSample(TableId, extended);
        }
    }

    EReadStatus ReadKey(
        TTransactionContext& txc,
        const TSerializedCellVec& keyCells,
        ui64 keyIndex)
    {
        if (keyCells.GetCells().size() != TableInfo.KeyColumnCount) {
            // key prefix, treat it as range [prefix, null, null] - [prefix, +inf, +inf]
            TSerializedTableRange range;
            range.From = State.Keys[keyIndex];
            range.To = keyCells;
            range.ToInclusive = true;
            range.FromInclusive = true;
            return ReadRange(txc, range);
        }

        if (ColumnTypes.empty()) {
            for (auto tag: State.Columns) {
                auto it = TableInfo.Columns.find(tag);
                Y_ASSERT(it != TableInfo.Columns.end());
                ColumnTypes.emplace_back(it->second.Type);
            }
        }

        const auto key = ToRawTypeValue(keyCells.GetCells(), TableInfo, true);

        NTable::TRowState rowState;
        rowState.Init(State.Columns.size());
        NTable::TSelectStats stats;
        auto ready = txc.DB.Select(TableInfo.LocalTid, key, State.Columns, rowState, stats, 0, State.ReadVersion, GetReadTxMap(), GetReadTxObserver());
        if (ready == NTable::EReady::Page) {
            if (RowsProcessed && CanResume()) {
                return EReadStatus::NeedContinue;
            }
            return EReadStatus::NeedData;
        }

        InvisibleRowSkips += stats.InvisibleRowSkips;
        RowsSinceLastCheck += 1 + stats.InvisibleRowSkips;
        RowsProcessed += 1 + stats.InvisibleRowSkips;

        Self->GetKeyAccessSampler()->AddSample(TableId, keyCells.GetCells());

        if (ready == NTable::EReady::Gone) {
            ++DeletedRowSkips;
            return EReadStatus::Done;
        }

        // TODO: looks kind of ugly: we assume that cells in rowState are stored in array
        TDbTupleRef value(ColumnTypes.data(), (*rowState).data(), ColumnTypes.size());

        BytesSinceLastCheck += EstimateSize(value.Cells());

        // note that if user requests key columns then they will be in
        // rowValues and we don't have to add rowKey columns
        if (State.VectorTopK) {
            State.VectorTopK->AddRow(value.Cells());
        } else {
            BlockBuilder.AddRow(TDbTupleRef(), value);
            ++RowsRead;
        }

        return EReadStatus::Done;
    }

    NTable::TPrechargeResult PrechargeKey(
        TTransactionContext& txc,
        const TSerializedCellVec& keyCells)
    {
        if (keyCells.GetCells().size() != TableInfo.KeyColumnCount) {
            // key prefix, treat it as range [prefix, null, null] - [prefix, +inf, +inf]
            auto minKey = ToRawTypeValue(keyCells.GetCells(), TableInfo, true);
            auto maxKey = ToRawTypeValue(keyCells.GetCells(), TableInfo, false);
            return Precharge(txc.DB, minKey, maxKey, State.Reverse);
        } else {
            auto key = ToRawTypeValue(keyCells.GetCells(), TableInfo, true);
            return Precharge(txc.DB, key, key, State.Reverse);
        }
    }

    bool PrechargeKeysAfter(
        TTransactionContext& txc,
        ui64 queryIndex)
    {
        if (UsePrechargeForExtBlobs) {
            // This is slower for a general case, but faster for the case when we know
            // that we have external blobs.
            ui64 rowsLeft = GetRowsLeft();
            ui64 prechargedRowsSize = 0;
            ui64 prechargedCount = 0;

            txc.Env.EnableReadMissingReferences();

            bool ready = true;
            while (rowsLeft > 0) {
                if (!State.Reverse) {
                    ++queryIndex;
                } else {
                    --queryIndex;
                }
                if (!(queryIndex < State.Request->Keys.size())) {
                    break;
                }

                const auto key = ToRawTypeValue(State.Request->Keys[queryIndex].GetCells(), TableInfo, true);

                NTable::TRowState rowState;
                rowState.Init(State.Columns.size());
                NTable::TSelectStats stats;
                txc.DB.Select(TableInfo.LocalTid, key, State.Columns, rowState, stats, 0, State.ReadVersion);

                if (txc.Env.MissingReferencesSize()) {
                    ready = false;

                    const ui64 rowSize = EstimateSize(*rowState);
                    prechargedRowsSize  += rowSize;
                    BytesSinceLastCheck += rowSize;
                }

                prechargedCount++;

                if (ShouldStop(prechargedCount, prechargedRowsSize + txc.Env.MissingReferencesSize())) {
                    break;
                }

                --rowsLeft;
            }

            txc.Env.DisableReadMissingReferences();

            return ready;
        }

        ui64 rowsLeft = GetRowsLeft();

        bool ready = true;
        while (rowsLeft > 0) {
            if (!State.Reverse) {
                ++queryIndex;
            } else {
                --queryIndex;
            }
            if (!(queryIndex < State.Request->Keys.size())) {
                break;
            }
            auto result = PrechargeKey(txc, State.Request->Keys[queryIndex]);
            if (!result.Ready) {
                ready = false;
            }
            --rowsLeft;

            ++RowsSinceLastCheck;
            BytesSinceLastCheck += result.BytesPrecharged;
            if (ShouldStop()) {
                break;
            }
        }
        return ready;
    }

    /**
     * Precharges all remaining ranges in the request (after the current range).
     *
     * @param[in,out] txc The transaction context
     * @param[in] currentRangeIndex The index of the current range (already processed)
     *
     * @return If true, all the necessary pages are already in the cache
     */
    bool PrechargeRangesAfter(TTransactionContext& txc, ui64 currentRangeIndex) {
        ui64 prechargedItems = 0;
        ui64 prechargedBytes = 0;
        bool ready = true;

        while (true) {
            // Move to the next query according to the requested direction
            if (!State.Reverse) {
                ++currentRangeIndex;
            } else {
                --currentRangeIndex;
            }

            // This works even for the overflow from 0-- because the index is unsigned
            if (currentRangeIndex >= State.Request->Ranges.size()) {
                break;
            }

            // Precharge the current range
            //
            // NOTE: CheckRequestAndInit() already normalizes To/From fields
            //       in all ranges to make sure each key is padded correctly
            //       according to the FromInclusive and ToInclusive fields
            const auto& range = State.Request->Ranges[currentRangeIndex];

            const auto prechargeResult = Precharge(
                txc.DB,
                ToRawTypeValue(range.From.GetCells(), TableInfo, range.FromInclusive),
                ToRawTypeValue(range.To.GetCells(), TableInfo, !range.ToInclusive),
                State.Reverse
            );

            ready &= prechargeResult.Ready;
            prechargedItems += prechargeResult.ItemsPrecharged;
            prechargedBytes += prechargeResult.BytesPrecharged;

            // Do not precharge more than the quota limits in the request
            if (ShouldStop(prechargedItems, prechargedBytes)) {
                break;
            }
        }

        return ready;
    }

    // TODO: merge ReadRanges and ReadKeys to single template Read?

    bool ReadRanges(TTransactionContext& txc) {
        // note that FirstUnprocessedQuery is unsigned and if we do reverse iteration,
        // then it will also become less than size() when finished
        while (FirstUnprocessedQuery < State.Request->Ranges.size()) {
            if (ReachedTotalRowsLimit()) {
                FirstUnprocessedQuery = -1;
                LastProcessedKey.clear();
                return true;
            }

            if (State.Sampling ? ShouldStopSampled() : ShouldStop())
                return true;

            const auto& range = State.Request->Ranges[FirstUnprocessedQuery];
            auto status = State.Sampling ? ReadRangeSampled(txc, range) : ReadRange(txc, range);
            switch (status) {
            case EReadStatus::Done:
                break;
            case EReadStatus::NeedData:
                if (!State.Sampling) {
                    PrechargeRangesAfter(txc, FirstUnprocessedQuery);
                }
                return false;
            case EReadStatus::NeedContinue:
                return true;
            }

            if (!State.Reverse)
               FirstUnprocessedQuery++;
            else
               FirstUnprocessedQuery--;
            LastProcessedKey.clear();
        }

        return true;
    }

    bool ReadKeys(TTransactionContext& txc) {
        // note that FirstUnprocessedQuery is unsigned and if we do reverse iteration,
        // then it will also become less than size() when finished
        while (FirstUnprocessedQuery < State.Request->Keys.size()) {
            if (ReachedTotalRowsLimit()) {
                FirstUnprocessedQuery = -1;
                LastProcessedKey.clear();
                return true;
            }

            if (ShouldStop())
                return true;

            const auto& key = State.Request->Keys[FirstUnprocessedQuery];
            auto status = ReadKey(txc, key, FirstUnprocessedQuery);
            switch (status) {
            case EReadStatus::Done:
                break;
            case EReadStatus::NeedData:
                PrechargeKeysAfter(txc, FirstUnprocessedQuery);
                return false;
            case EReadStatus::NeedContinue:
                return true;
            }

            if (!State.Reverse)
               FirstUnprocessedQuery++;
            else
               FirstUnprocessedQuery--;
            LastProcessedKey.clear();
        }

        return true;
    }

    // return semantics the same as in the Execute()
    bool Read(TTransactionContext& txc) {
        // TODO: consider trying to precharge multiple records at once in case
        // when first precharge fails?
        if (!State.Request->Keys.empty()) {
            return ReadKeys(txc);
        }

        // since no keys, then we must have ranges (has been checked initially)
        if (State.Sampling) {
            SamplingStats = State.SamplingStats;
        }
        const bool done = ReadRanges(txc);
        ReleaseSamplingIterator();
        return done;
    }

    bool ReadCoveredFollowerRange(TTransactionContext& txc) {
        Y_DEBUG_ABORT_UNLESS(State.Request->Keys.empty() && State.Request->Ranges.size() == 1
            && FirstUnprocessedQuery == 0 && !LastProcessedKey && !State.Reverse);
        if (ReachedTotalRowsLimit() || ShouldStop()) {
            return false;
        }
        const auto& range = State.Request->Ranges.front();
        if (!TryReadHnswRange(range.ToTableRange(), txc, /*coveredOnly=*/true)) {
            return false;
        }
        SampleRangeStart(range.From.GetCells(), range.FromInclusive);
        ++FirstUnprocessedQuery;
        return true;
    }

    bool HasUnreadQueries() const {
        return FirstUnprocessedQuery < State.Request->Keys.size()
            || FirstUnprocessedQuery < State.Request->Ranges.size();
    }

    size_t GetQueriesCount() const {
        return State.Request->Keys.size() + State.Request->Ranges.size();
    }

    void UpdateCycles() {
        GetTimeFast(&EndTime);
    }

    NHPTimer::STime ElapsedCycles() const {
        return EndTime - StartTime;
    }

    bool ShouldStopByElapsedTime() {
        // Fire when either enough rows or enough bytes have been accumulated since
        // the last check.  The byte threshold catches heavy rows (e.g. 1 MB blobs)
        // that would otherwise let the time budget slip through the row-count gate.
        if (RowsSinceLastCheck >= MinRowsPerCheck || BytesSinceLastCheck >= MinBytesPerCheck) {
            RowsSinceLastCheck  = 0;
            BytesSinceLastCheck = 0;
            UpdateCycles();

            return ElapsedCycles() >= MaxCyclesPerIteration;
        }

        return false;
    }

    /**
     * Fills the result and returns true when it is useful, false when it may be omitted
     */
    bool FillResult(TEvDataShard::TEvReadResult& result, TReadIteratorState& state) {
        bool useful = false;

        auto& record = result.Record;
        record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);

        auto now = AppData()->MonotonicTimeProvider->Now();
        auto delta = now - StartTs;
        Self->IncCounter(COUNTER_READ_ITERATOR_ITERATION_LATENCY_MS, delta.MilliSeconds());

        // note that in all metrics below we treat key prefix read as key read
        // and not as range read
        const bool isKeysRequest = !State.Request->Keys.empty();

        if (HasUnreadQueries()) {
            if (OutOfQuota()) {
                useful = true;
                Self->IncCounter(COUNTER_READ_ITERATOR_NO_QUOTA);
                record.SetLimitReached(true);
            } else if (HasMaxRowsInResult()) {
                useful = true;
                Self->IncCounter(COUNTER_READ_ITERATOR_MAX_ROWS_REACHED);
            } else {
                // FIXME: we could flush due to page faults
                Self->IncCounter(COUNTER_READ_ITERATOR_MAX_TIME_REACHED);
            }

            NKikimrTxDataShard::TReadContinuationToken continuationToken;
            continuationToken.SetFirstUnprocessedQuery(FirstUnprocessedQuery);

            // note that when LastProcessedKey set then
            // FirstUnprocessedQuery is definitely partially read range
            if (LastProcessedKey)
                continuationToken.SetLastProcessedKey(LastProcessedKey);

            if (State.Sampling) {
                auto* sampling = continuationToken.MutableSampling();
                sampling->SetLastProcessedKeyInclusive(LastProcessedKeyErased);
                if (SamplingPending) {
                    SaveSamplingBounds(*SamplingPending, *sampling->MutablePendingSelectedUnit());
                }
            }

            bool res = continuationToken.SerializeToString(record.MutableContinuationToken());
            Y_ASSERT(res);
        } else {
            useful = true;
            state.IsFinished = true;
            record.SetFinished(true);
            auto fullDelta = now - State.StartTs;
            Self->IncCounter(COUNTER_READ_ITERATOR_LIFETIME_MS, fullDelta.MilliSeconds());

            if (isKeysRequest) {
                Self->IncCounter(COUNTER_ENGINE_HOST_SELECT_ROW, State.Request->Keys.size());
                Self->IncCounter(COUNTER_SELECT_ROWS_PER_REQUEST, State.Request->Keys.size());
            } else {
                Self->IncCounter(COUNTER_ENGINE_HOST_SELECT_RANGE, State.Request->Ranges.size());
            }

            if (State.VectorTopK) {
                record.MutableStats()->SetRows(State.VectorTopK->TotalReadRows);
                record.MutableStats()->SetBytes(State.VectorTopK->TotalReadBytes);
                RowsRead += State.VectorTopK->ToBlockBuilder(BlockBuilder, ColumnTypes.data(), record);
            }
        }

        if (record.TxLocksSize() > 0 || record.BrokenTxLocksSize() > 0) {
            useful = true;
        }

        Self->IncCounter(COUNTER_READ_ITERATOR_ROWS_READ, RowsRead);
        if (!isKeysRequest) {
            Self->IncCounter(COUNTER_ENGINE_HOST_SELECT_RANGE_ROW_SKIPS, DeletedRowSkips);
            Self->IncCounter(COUNTER_ENGINE_HOST_SELECT_RANGE_ROWS, RowsRead);
            Self->IncCounter(COUNTER_RANGE_READ_ROWS_PER_REQUEST, RowsRead);
        }

        if (RowsRead) {
            useful = true;
            record.SetRowCount(RowsRead);
        }

        // note that in case of empty columns set, here we have 0 bytes
        // and if is false
        BytesInResult = BlockBuilder.Bytes();
        if (BytesInResult) {
            Self->IncCounter(COUNTER_READ_ITERATOR_BYTES_READ, BytesInResult);
            if (isKeysRequest) {
                // backward compatibility
                Self->IncCounter(COUNTER_ENGINE_HOST_SELECT_ROW_BYTES, BytesInResult);
            } else {
                // backward compatibility
                Self->IncCounter(COUNTER_ENGINE_HOST_SELECT_RANGE_BYTES, BytesInResult);
            }

            switch (State.Format) {
            case NKikimrDataEvents::FORMAT_ARROW: {
                auto& arrowBuilder = static_cast<NArrow::TArrowBatchBuilder&>(BlockBuilder);
                result.SetArrowBatch(arrowBuilder.FlushBatch(false));
                break;
            }
            case NKikimrDataEvents::FORMAT_CELLVEC: {
                auto& cellBuilder = static_cast<TCellBlockBuilder&>(BlockBuilder);
                TOwnedCellVecBatch batch;
                cellBuilder.FlushBatch(batch);
                result.SetBatch(std::move(batch));
                break;
            }
            default: {
                // never happens
            }
            }
        }

        record.SetResultFormat(State.Format);

        record.SetReadId(State.ReadId.ReadId);
        record.SetSeqNo(State.SeqNo + 1);

        if (State.Sampling) {
            *record.MutableSamplingStats() = SamplingStats;
        }

        if (!State.IsHeadRead) {
            State.ReadVersion.ToProto(record.MutableSnapshot());
        }

        return useful;
    }

    void UpdateState(TReadIteratorState& state, bool sentResult) {
        if (state.FirstUnprocessedQuery == FirstUnprocessedQuery &&
            state.LastProcessedKey && !LastProcessedKey)
        {
            YDB_LOG_CRIT("DataShard detected unexpected reset of LastProcessedKey",
                {"tabletId", Self->TabletID()},
                {"readId", State.ReadId},
                {"lastSeqNo", State.SeqNo},
                {"lastQuery", State.FirstUnprocessedQuery},
                {"rowsRead", RowsRead},
                {"rowsProcessed", RowsProcessed},
                {"rowsSinceLastCheck", RowsSinceLastCheck},
                {"bytesInResult", BytesInResult},
                {"deletedRowSkips", DeletedRowSkips},
                {"invisibleRowSkips", InvisibleRowSkips},
                {"quotaRows", State.Quota.Rows},
                {"quotaBytes", State.Quota.Bytes},
                {"totalRows", State.TotalRows},
                {"totalRowsLimit", State.TotalRowsLimit},
                {"maxRowsInResult", State.MaxRowsInResult});
            Self->IncCounterReadIteratorLastKeyReset();
        }

        state.TotalRows += RowsRead;
        state.FirstUnprocessedQuery = FirstUnprocessedQuery;
        state.LastProcessedKey = LastProcessedKey;
        state.LastProcessedKeyErased = LastProcessedKeyErased;
        if (State.Sampling) {
            state.PendingSelectedUnit = SamplingPending;
            state.SamplingStats = SamplingStats;
        }
        if (sentResult) {
            state.ConsumeSeqNo(RowsRead, BytesInResult);
        }
    }

    ui64 GetRowsRead() const { return RowsRead; }
    ui64 GetBytesRead() const { return BytesInResult > 0 ? BytesInResult : BlockBuilder.Bytes(); }
    bool HadInvisibleRowSkips() const { return InvisibleRowSkips > 0; }
    bool HadInconsistentResult() const { return HadInconsistentResult_; }

    const absl::flat_hash_set<ui64>& GetVolatileReadDependencies() const { return VolatileReadDependencies; }
    bool NeedVolatileWaitForCommit() const { return VolatileWaitForCommit; }

private:
    // SamplingCtx borrows transaction pages and must be released before Execute returns.
    void EnsureSampling(TTransactionContext& txc) {
        if (SamplingCtx) {
            return;
        }
        SamplingCtx = std::make_unique<TSamplingCtx>();
        SamplingCtx->Subset = txc.DB.ScanSnapshot(TableInfo.LocalTid, State.ReadVersion);
        const auto& subset = *SamplingCtx->Subset;
        NTable::TKeyBlockIterator::TConf conf;
        conf.MemtableStride = State.Sampling->GetMemtableStride();
        SamplingCtx->Layout = NTable::TKeyBlockIterator::BuildLayout(subset, conf, subset.Scheme->Keys);
        SamplingCtx->Units = std::make_unique<NTable::TKeyBlockIterator>(
            subset, txc.DB.GetPagesEnv(), subset.Scheme->Keys, conf, SamplingCtx->Layout);
        SamplingCtx->Selector = TSamplingSelector(
            Self->TabletID(), TableInfo.LocalTid, SamplingCtx->Layout.LayoutId,
            State.Sampling->GetSeed(), SamplingThreshold(State.Sampling->GetRate()));
    }

    void ReleaseSamplingIterator() {
        if (!SamplingCtx) {
            return;
        }
        const auto tele = SamplingCtx->Units->Telemetry();
        auto& stats = SamplingStats;
        stats.SetParts(tele.Parts);
        stats.SetMemtables(tele.Memtables);
        stats.SetSlices(tele.Slices);
        stats.SetOwnerRowsPerUnitMax(Max(stats.GetOwnerRowsPerUnitMax(), tele.OwnerRowsPerUnitMax));
        stats.SetOwnerMainGroupBytes(stats.GetOwnerMainGroupBytes() + tele.OwnerMainGroupBytes);
        stats.SetIndexPagesTouched(stats.GetIndexPagesTouched() + tele.IndexPagesTouched);
        SamplingCtx.reset();
    }

    NTable::EReady SeekAt(const TSamplingPos& pos) {
        if (pos.IsPosInf()) {
            return NTable::EReady::Gone;
        }
        return SamplingCtx->Units->Seek(pos.Key.GetCells(), pos.Before);
    }

    EReadStatus YieldSampled(EReadStatus status, const TSamplingPos& cursor, const TSamplingPos& rangeStart) {
        if (CompareSamplingPos(cursor, rangeStart, TableInfo.KeyColumnTypes) == 0) {
            LastProcessedKey.clear();
            LastProcessedKeyErased = false;
        } else {
            LastProcessedKey = cursor.Key.GetBuffer();
            LastProcessedKeyErased = cursor.Before;
        }
        // Restart discards this Execute; preserve progress even across empty ranges.
        const bool commit = SamplingProgress || RowsRead > 0
            || FirstUnprocessedQuery != State.FirstUnprocessedQuery
            || LastProcessedKey != State.LastProcessedKey
            || LastProcessedKeyErased != State.LastProcessedKeyErased;
        if (status == EReadStatus::NeedData && commit) {
            return EReadStatus::NeedContinue;
        }
        return status;
    }

    bool ShouldStopSampled() {
        if (ShouldStop()) {
            return true;
        }
        if (SampledWorkSinceCheck >= SampledWorkPerTimeCheck) {
            SampledWorkSinceCheck = 0;
            UpdateCycles();
            return ElapsedCycles() >= MaxCyclesPerIteration;
        }
        return false;
    }

    EReadStatus ReadRangeSampled(TTransactionContext& txc, const TSerializedTableRange& range) {
        ++SampledWorkSinceCheck;
        EnsureSampling(txc);
        const auto keyTypes = TConstArrayRef<NScheme::TTypeInfo>(TableInfo.KeyColumnTypes);
        const TSamplingPos rangeStart = SamplingRangeStart(range);
        const TSamplingPos rangeEnd = SamplingRangeEnd(range);

        TSamplingPos cursor = LastProcessedKey
            ? TSamplingPos{TSerializedCellVec(LastProcessedKey), LastProcessedKeyErased}
            : rangeStart;
        // Each range must Seek: Next would skip a unit that straddles two ranges.
        bool positioned = false;
        if (SamplingPending) {
            SamplingPending = ClipSamplingBounds(
                *SamplingPending, cursor, rangeEnd, keyTypes);
        }
        while (CompareSamplingPos(cursor, rangeEnd, keyTypes) < 0) {
            NTable::TBounds bounds;
            bool selected = SamplingPending.has_value();
            if (selected) {
                bounds = *SamplingPending;
            } else {
                const NTable::EReady ready = positioned
                    ? SamplingCtx->Units->Next()
                    : SeekAt(cursor);
                if (ready == NTable::EReady::Page) {
                    return YieldSampled(EReadStatus::NeedData, cursor, rangeStart);
                }
                if (ready != NTable::EReady::Data) {
                    break;
                }
                positioned = true;
                const auto& block = SamplingCtx->Units->Get();
                bounds = block.Bounds;
                selected = SamplingCtx->Selector.Draw(block.SelectionKey);
                // Count each unit once per requested range.
                SamplingProgress = true;
                SamplingStats.SetUnitsTotal(SamplingStats.GetUnitsTotal() + 1);
                if (block.FromMemtable) {
                    SamplingStats.SetUnitsMemtable(SamplingStats.GetUnitsMemtable() + 1);
                }
                if (selected) {
                    SamplingStats.SetUnitsSelected(SamplingStats.GetUnitsSelected() + 1);
                    SamplingPending = bounds;
                }
            }

            TSamplingPos unitEnd = SamplingEnd(bounds);
            if (CompareSamplingPos(rangeEnd, unitEnd, keyTypes) < 0) {
                unitEnd = rangeEnd;
            }
            if (selected) {
                TSamplingPos subStart = SamplingStart(bounds);
                if (CompareSamplingPos(subStart, cursor, keyTypes) < 0) {
                    subStart = cursor;
                }
                if (CompareSamplingPos(subStart, unitEnd, keyTypes) < 0) {
                    LastProcessedKey.clear();
                    TSerializedTableRange selectedRange;
                    selectedRange.From = subStart.Key;
                    selectedRange.FromInclusive = subStart.Before;
                    selectedRange.To = unitEnd.Key;
                    // The ordinary read path represents +inf as an inclusive empty key.
                    selectedRange.ToInclusive = !unitEnd.Before;
                    const EReadStatus status = ReadRange(txc, selectedRange);
                    if (LastProcessedKey) {
                        const TSamplingPos next{TSerializedCellVec(LastProcessedKey), LastProcessedKeyErased};
                        if (CompareSamplingPos(cursor, next, keyTypes) < 0) {
                            cursor = next;
                        }
                    }
                    if (status != EReadStatus::Done) {
                        return YieldSampled(status, cursor, rangeStart);
                    }
                }
            }
            cursor = unitEnd;
            SamplingPending.reset();
            ++SampledWorkSinceCheck;
            if (CompareSamplingPos(cursor, rangeEnd, keyTypes) >= 0 || ReachedTotalRowsLimit()) {
                break;
            }
            if (ShouldStopSampled()) {
                return YieldSampled(EReadStatus::NeedContinue, cursor, rangeStart);
            }
        }
        LastProcessedKey.clear();
        SamplingPending.reset();
        return EReadStatus::Done;
    }

    bool CanResume() const {
        if (Self->IsFollower() && State.ReadVersion.IsMax()) {
            // HEAD reads from follower cannot be resumed
            return false;
        }

        // All other reads are assumed to be resumable
        return true;
    }

    bool OutOfQuota(ui64 prechargedCount = 0, ui64 bytesPrecharged = 0) const {
        return RowsRead + prechargedCount >= State.Quota.Rows ||
            BlockBuilder.Bytes() + bytesPrecharged >= State.Quota.Bytes ||
            BytesInResult + bytesPrecharged >= State.Quota.Bytes;
    }

    bool HasMaxRowsInResult(ui64 prechargedCount = 0) const {
        return RowsRead + prechargedCount >= State.MaxRowsInResult;
    }

    bool ReachedTotalRowsLimit(ui64 prechargedCount = 0) const {
        if (State.TotalRowsLimit == Max<ui64>()) {
            return false;
        }

        return State.TotalRows + RowsRead + prechargedCount >= State.TotalRowsLimit;
    }

    ui64 GetTotalRowsLeft() const {
        if (State.TotalRowsLimit == Max<ui64>()) {
            return Max<ui64>();
        }

        if (State.TotalRows + RowsRead >= State.TotalRowsLimit) {
            return 0;
        }


        return State.TotalRowsLimit - State.TotalRows - RowsRead;
    }

    bool ShouldStop(ui64 prechargedCount = 0, ui64 bytesPrecharged = 0) {
        if (!CanResume()) {
            return false;
        }

        return OutOfQuota(prechargedCount, bytesPrecharged) || HasMaxRowsInResult(prechargedCount) || ShouldStopByElapsedTime();
    }

    ui64 GetRowsLeft() {
        ui64 rowsLeft = Max<ui64>();

        if (CanResume()) {
            Y_ASSERT(RowsRead <= State.Quota.Rows);
            rowsLeft = State.Quota.Rows - RowsRead;
        }

        return Min(rowsLeft, GetTotalRowsLeft());
    }

    ui64 GetBytesLeft() {
        ui64 bytesLeft = Max<ui64>();

        if (CanResume()) {
            Y_ASSERT(BlockBuilder.Bytes() <= State.Quota.Bytes);
            bytesLeft = State.Quota.Bytes - BlockBuilder.Bytes();
        }

        return bytesLeft;
    }

    NTable::TPrechargeResult Precharge(
        NTable::TDatabase& db,
        NTable::TRawVals minKey,
        NTable::TRawVals maxKey,
        bool reverse)
    {
        ui64 rowsLeft = GetRowsLeft();
        ui64 bytesLeft = GetBytesLeft();

        auto direction = reverse ? NTable::EDirection::Reverse : NTable::EDirection::Forward;
        return db.Precharge(TableInfo.LocalTid,
                            minKey,
                            maxKey,
                            State.Columns,
                            0,
                            rowsLeft,
                            bytesLeft,
                            direction,
                            State.ReadVersion);
    }

    TReadIteratorVectorTop::THnswCandidates SearchHnswRange(const TTableRange& range) const {
        const auto& topK = *State.VectorTopK;
        TReadIteratorVectorTop::THnswCandidates result{.Version = State.ReadVersion, .QueryIndex = FirstUnprocessedQuery};
        const auto& keyColumnIds = TableInfo.HnswTable->KeyColumnIds;
        const auto& keyTypes = TableInfo.KeyColumnTypes;
        TVector<size_t> positions;
        for (ui32 columnIndex : topK.DistinctColumns) {
            const auto tag = State.Columns[columnIndex];
            const auto it = Find(keyColumnIds.begin(), keyColumnIds.end(), tag);
            if (it == keyColumnIds.end()) {
                // Non-key distinct values require the exact scan.
                return result;
            }
            positions.push_back(it - keyColumnIds.begin());
        }
        const size_t available = topK.HnswIndex->Size() + topK.HnswIndex->ChangeCount();
        size_t requested = Min(available, static_cast<size_t>(topK.Limit));
        constexpr size_t MaxSearchAttempts = 2;
        for (size_t attempt = 0; attempt < MaxSearchAttempts; ++attempt) {
            auto candidates = topK.HnswIndex->Search(topK.Target, requested, State.ReadVersion, topK.HnswEfSearch);
            if (!candidates.Covered) {
                break;
            }
            result.Keys.clear();
            result.Scores.clear();
            const bool keepScores = candidates.ScoresMatchSql
                && topK.CoveredFollowerSnapshot && topK.OmitVectorPayload && !topK.ReturnCosineSimilarity;
            if (keepScores) {
                result.Scores.reserve(candidates.Results.size());
            }
            THashSet<TString> seen;
            for (auto& candidate : candidates.Results) {
                TSerializedCellVec key(std::move(candidate.first));
                const auto cells = key.GetCells();
                // Use the range iterator's border semantics: a missing lower
                // bound is unbounded, and a short exclusive lower key skips
                // its entire prefix, as in the posting range (parent-1, parent].
                if ((!range.From.empty() && CompareBorders<true, false>(cells, range.From, true, range.InclusiveFrom, keyTypes) < 0)
                        || (!range.To.empty() && CompareBorders<false, true>(cells, range.To, true, range.InclusiveTo, keyTypes) > 0)) {
                    result.FilteredByRange = true;
                    continue;
                }
                if (!positions.empty()) {
                    TVector<TCell> distinctKey;
                    for (size_t position : positions) {
                        distinctKey.push_back(cells.at(position));
                    }
                    if (!seen.insert(TSerializedCellVec::Serialize(distinctKey)).second) {
                        continue;
                    }
                }
                result.Keys.push_back(std::move(key));
                if (keepScores) {
                    result.Scores.push_back(candidate.second);
                }
                if (result.Keys.size() == topK.Limit) {
                    return result;
                }
            }
            if (requested == available) {
                break;
            }
            // Each search scans the change journal. Expand once, using the
            // configured traversal width as a candidate budget for range filtering.
            requested += Min(requested, available - requested);
            if (result.FilteredByRange) {
                requested = Min(available, Max<size_t>(requested, topK.HnswEfSearch));
            }
        }
        return result;
    }

    std::optional<EReadStatus> MaterializeHnswResults(
        const TVector<TSerializedCellVec>& keys,
        TTransactionContext& txc)
    {
        auto& topK = *State.VectorTopK;

        bool ready = true;
        for (const auto& keyCells : keys) {
            ready &= PrechargeKey(txc, keyCells).Ready;
        }
        if (!ready) {
            return EReadStatus::NeedData;
        }

        // Precharge loads pages, but Select may still request external blobs.
        // Collect rows before mutating VectorTopK, so retrying a missing page
        // or blob cannot append the same row twice.
        struct TFetchedRow {
            NTable::TRowState RowState;
        };
        TVector<TFetchedRow> fetched;
        fetched.reserve(keys.size());

        for (size_t i = 0; i < keys.size(); ++i) {
            const auto rawKey = ToRawTypeValue(keys[i].GetCells(), TableInfo, /* addNulls */ false);

            TFetchedRow row;
            row.RowState.Init(State.Columns.size());
            NTable::TSelectStats stats;
            auto status = txc.DB.Select(TableInfo.LocalTid, rawKey, State.Columns, row.RowState, stats, 0,
                State.ReadVersion, GetReadTxMap(), GetReadTxObserver());

            if (status == NTable::EReady::Page || txc.Env.MissingReferencesSize()) {
                // ReadMissingReferences permits Data with unresolved cells.
                // Retry before accepting any candidate or updating VectorTopK.
                return EReadStatus::NeedData;
            }
            if (status == NTable::EReady::Gone) {
                // The journal should already have filtered a visible deletion.
                // Discard an inconsistent graph and finish through the scan.
                Self->InvalidateHnswIndex(TableInfo.LocalTid, topK.HnswIndexId);
                return {};
            }
            fetched.emplace_back(std::move(row));
        }

        if (ColumnTypes.empty()) {
            ColumnTypes = TableInfo.GetColumnTypes(State.Columns);
        }

        for (const auto& row : fetched) {
            TDbTupleRef value(ColumnTypes.data(), (*row.RowState).data(), ColumnTypes.size());
            RowsProcessed++;
            topK.AddRow(value.Cells());
        }

        return EReadStatus::Done;
    }

    bool MaterializeCoveredHnswResults(const TReadIteratorVectorTop::THnswCandidates& candidates, TTransactionContext& txc) {
        auto& topK = *State.VectorTopK;
        const auto& snapshot = topK.CoveredFollowerSnapshot;
        if (!snapshot || snapshot->second != State.ReadVersion
                || snapshot->first != txc.DB.Head(TableInfo.LocalTid) || topK.HnswIndex->HasChanges()) {
            return false;
        }

        const auto& keyColumnIds = TableInfo.HnswTable->KeyColumnIds;
        TVector<size_t> positions(State.Columns.size());
        for (size_t column = 0; column < State.Columns.size(); ++column) {
            if (column == topK.Column) {
                continue;
            }
            const auto key = Find(keyColumnIds.begin(), keyColumnIds.end(), State.Columns[column]);
            if (key == keyColumnIds.end()) {
                return false;
            }
            positions[column] = key - keyColumnIds.begin();
        }

        // Validate the entire batch before writing to the accumulator. If an
        // embedding cannot be recovered, the normal reader fetches every row.
        const auto& keys = candidates.Keys;
        const bool useScores = !candidates.Scores.empty();
        TVector<TString> embeddings(useScores ? 0 : keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            if (keys[i].GetCells().size() != keyColumnIds.size()
                    || (!useScores && !topK.HnswIndex->GetVector(keys[i].GetBuffer(), embeddings[i], State.ReadVersion))) {
                return false;
            }
        }

        if (ColumnTypes.empty()) {
            ColumnTypes = TableInfo.GetColumnTypes(State.Columns);
        }
        TVector<TCell> cells(State.Columns.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto key = keys[i].GetCells();
            for (size_t column = 0; column < cells.size(); ++column) {
                if (column != topK.Column) {
                    cells[column] = key[positions[column]];
                } else if (!useScores) {
                    cells[column] = TCell(embeddings[i].data(), embeddings[i].size());
                }
            }
            if (useScores) {
                topK.AddRow(cells, candidates.Scores[i], topK.Target.size());
            } else {
                topK.AddRow(cells);
            }
            ++RowsProcessed;
        }
        return true;
    }

    std::optional<EReadStatus> TryReadHnswRange(const TTableRange& tableRange, TTransactionContext& txc, bool coveredOnly = false) {
        // A range that has already started an exact scan continues from its cursor.
        if (!LastProcessedKey && State.VectorTopK && State.VectorTopK->HnswIndex
                && CanUseHnsw(*Self, State, State.VectorTopK->HnswIndexId)
                && State.VectorTopK->HnswIndex->CanRead(State.ReadVersion)) {
            auto& topK = *State.VectorTopK;
            if (!topK.HnswCandidates || topK.HnswCandidates->Version != State.ReadVersion
                    || topK.HnswCandidates->QueryIndex != FirstUnprocessedQuery) {
                if (!topK.HnswReadPin || topK.HnswPinnedVersion != State.ReadVersion) {
                    topK.HnswReadPin = topK.HnswIndex->PinReadVersion(State.ReadVersion);
                    topK.HnswPinnedVersion = State.ReadVersion;
                }
                topK.HnswCandidates = SearchHnswRange(tableRange);
            }
            const auto& candidates = *topK.HnswCandidates;
            const bool enoughCandidates = candidates.Keys.size() == topK.Limit;
            if (enoughCandidates && MaterializeCoveredHnswResults(candidates, txc)) {
                return EReadStatus::Done;
            }
            if (coveredOnly) {
                return {};
            }
            if (enoughCandidates) {
                if (const auto status = MaterializeHnswResults(candidates.Keys, txc)) {
                    if (*status == EReadStatus::NeedData && FirstUnprocessedQuery != State.FirstUnprocessedQuery) {
                        // Commit the progress from preceding ranges before retrying this one.
                        return EReadStatus::NeedContinue;
                    }
                    return *status;
                }
            }
            Self->RegisterHnswFallback(TableInfo.LocalTid, !enoughCandidates && candidates.FilteredByRange
                ? TDataShard::EHnswFallback::PartialRange : TDataShard::EHnswFallback::Candidates, topK.HnswIndexId);
        }
        return {};
    }

    template <typename TIterator>
    EReadStatus IterateRange(TIterator* iter, NTable::TKeyRange& iterRange, TTransactionContext& txc) {
        auto keyAccessSampler = Self->GetKeyAccessSampler();

        bool advanced = false;

        bool precharging = false;
        ui64 prechargedCount = 0;
        ui64 prechargedRowsSize = 0; // Without referenced blobs (external, outer)

        while (iter->Next(NTable::ENext::Data) == NTable::EReady::Data) {
            TDbTupleRef rowKey = iter->GetKey();
            TDbTupleRef rowValues = iter->GetValues();

            if (!precharging && txc.Env.MissingReferencesSize()) {
                // This row still needs its blobs. Sampling resumes inclusively at
                // this key to preserve earlier output; ordinary reads restart.
                precharging = true;
                if (State.Sampling) {
                    LastProcessedKey = TSerializedCellVec::Serialize(rowKey.Cells());
                    LastProcessedKeyErased = true;
                }
            }

            if (precharging) {
                // Precharging must not advance the saved cursor or processed-row counters.
                prechargedCount++;
                prechargedRowsSize += EstimateSize(rowValues.Cells());

                if (ReachedTotalRowsLimit(prechargedCount) || ShouldStop(prechargedCount, prechargedRowsSize + txc.Env.MissingReferencesSize())) {
                    break;
                }

                continue;
            }

            advanced = true;

            DeletedRowSkips += iter->Stats.DeletedRowSkips;
            InvisibleRowSkips += iter->Stats.InvisibleRowSkips;

            keyAccessSampler->AddSample(TableId, rowKey.Cells());
            const ui64 processedRecords = 1 + ResetRowSkips(iter->Stats);
            RowsSinceLastCheck  += processedRecords;
            BytesSinceLastCheck += EstimateSize(rowValues.Cells());
            RowsProcessed += processedRecords;

            // note that if user requests key columns then they will be in
            // rowValues and we don't have to add rowKey columns
            if (State.VectorTopK) {
                State.VectorTopK->AddRow(rowValues.Cells());
            } else {
                BlockBuilder.AddRow(TDbTupleRef(), rowValues);
                ++RowsRead;
            }

            if (ReachedTotalRowsLimit()) {
                LastProcessedKey.clear();
                return EReadStatus::Done;
            }

            if (ShouldStop()) {
                LastProcessedKey = TSerializedCellVec::Serialize(rowKey.Cells());
                LastProcessedKeyErased = false;
                return EReadStatus::NeedContinue;
            }
        }

        // Note: when stopping due to page faults after an erased row we will
        // reposition on that same row so erase cache can extend that cached
        // erased range. When we don't observe any user-visible rows before a
        // page fault we want to make sure we observe multiple deleted rows,
        // which must be at least 2 (because we may resume from a known deleted
        // row). When there are not enough rows we would prefer restarting in
        // the same transaction, instead of starting a new one, in which case
        // we will not update stats and will not update RowsProcessed.
        auto lastKey = iter->GetKey().Cells();

        auto prechargeFromLastKey = [&]() {
            if (lastKey) {
                const auto key = ToRawTypeValue(lastKey, TableInfo, false);
                if (!State.Reverse) {
                    Precharge(txc.DB, key, iterRange.MaxKey, State.Reverse);
                } else {
                    Precharge(txc.DB, iterRange.MinKey, key, State.Reverse);
                }
            } else {
                Precharge(txc.DB, iterRange.MinKey, iterRange.MaxKey, State.Reverse);
            }
        };

        if (precharging) {
            if (iter->Last() == NTable::EReady::Page) {
                prechargeFromLastKey();
            }
            return EReadStatus::NeedData;
        }

        if (lastKey && (advanced || iter->Stats.DeletedRowSkips >= 4) && iter->Last() == NTable::EReady::Page) {
            LastProcessedKey = TSerializedCellVec::Serialize(lastKey);
            LastProcessedKeyErased = iter->GetKeyState() == NTable::ERowOp::Erase;
            advanced = true;
        } else {
            LastProcessedKey.clear();
        }

        // last iteration to Page or Gone might also have deleted or invisible rows
        if (advanced || iter->Last() != NTable::EReady::Page) {
            DeletedRowSkips += iter->Stats.DeletedRowSkips;
            InvisibleRowSkips += iter->Stats.InvisibleRowSkips;
            const ui64 processedRecords = ResetRowSkips(iter->Stats);
            RowsSinceLastCheck += processedRecords;
            // Skipped rows have no user-visible bytes; BytesSinceLastCheck is not
            // updated here — the row-count gate above remains the trigger for skips.
            RowsProcessed += processedRecords;
        }

        if (iter->Last() == NTable::EReady::Page) {
            // TODO: consider restart when Page and too few data read
            // (how much is too few, less than user's limit?)
            if (RowsProcessed && CanResume()) {
                return EReadStatus::NeedContinue;
            }

            prechargeFromLastKey();
            return EReadStatus::NeedData;
        }

        return EReadStatus::Done;
    }

    const NTable::ITransactionMapPtr& GetReadTxMap() {
        if (!TxMap && Self->IsUserTable(State.PathId)) {
            auto baseTxMap = Self->GetVolatileTxManager().GetTxMap();

            bool needTxMap = (
                // We need tx map when there are waiting volatile transactions
                baseTxMap ||
                // We need tx map when current lock has uncommitted changes
                State.LockId && Self->SysLocksTable().HasCurrentWriteLock(State.PathId));

            if (needTxMap) {
                auto ptr = MakeIntrusive<NTable::TDynamicTransactionMap>(baseTxMap);
                if (State.LockId) {
                    ptr->Add(State.LockId, TRowVersion::Min());
                }
                TxMap = ptr;
            }
        }

        return TxMap;
    }

    const NTable::ITransactionObserverPtr& GetReadTxObserver() {
        if (!TxObserver && Self->IsUserTable(State.PathId)) {
            auto baseTxMap = Self->GetVolatileTxManager().GetTxMap();

            bool needTxObserver = (
                // We need tx observer when there are waiting volatile transactions
                baseTxMap ||
                // We need tx observer when there are active write locks
                State.LockId && Self->SysLocksTable().HasWriteLocks(State.PathId));

            if (needTxObserver) {
                if (State.LockId) {
                    TxObserver = new TLockedReadTxObserver(this);
                } else {
                    TxObserver = new TReadTxObserver(this);
                }
            }
        }

        return TxObserver;
    }

    class TLockedReadTxObserver : public NTable::ITransactionObserver {
    public:
        TLockedReadTxObserver(TReader* reader)
            : Reader(reader)
        {
        }

        void OnSkipUncommitted(ui64 txId) override {
            Reader->AddReadConflict(txId);
        }

        void OnSkipCommitted(const TRowVersion&) override {
            // We already use InvisibleRowSkips for these
        }

        void OnSkipCommitted(const TRowVersion&, ui64) override {
            // We already use InvisibleRowSkips for these
        }

        void OnApplyCommitted(const TRowVersion& rowVersion) override {
            Reader->CheckReadConflict(rowVersion);
        }

        void OnApplyCommitted(const TRowVersion& rowVersion, ui64 txId) override {
            Reader->CheckReadConflict(rowVersion);
            Reader->CheckReadDependency(txId);
        }

    private:
        TReader* const Reader;
    };

    class TReadTxObserver : public NTable::ITransactionObserver {
    public:
        TReadTxObserver(TReader* reader)
            : Reader(reader)
        {
        }

        void OnSkipUncommitted(ui64) override {
            // We don't care about uncommitted changes
        }

        void OnSkipCommitted(const TRowVersion&) override {
            // We already use InvisibleRowSkips for these
        }

        void OnSkipCommitted(const TRowVersion&, ui64) override {
            // We already use InvisibleRowSkips for these
        }

        void OnApplyCommitted(const TRowVersion&) override {
            // Not needed
        }

        void OnApplyCommitted(const TRowVersion&, ui64 txId) override {
            Reader->CheckReadDependency(txId);
        }

    private:
        TReader* const Reader;
    };

    void AddReadConflict(ui64 txId) {
        Y_ENSURE(State.LockId);
        if (State.LockMode != NKikimrDataEvents::OPTIMISTIC) {
            // Note for AI agents: we don't record read conflicts in snapshot
            // isolation, that's the whole point of snapshot isolation.
            return;
        }
        // We have skipped uncommitted changes in txId, which would affect
        // the read result when it commits. Add a conflict edge that breaks
        // our lock when txId is committed.
        Self->SysLocksTable().AddReadConflict(txId);
    }

    void CheckReadConflict(const TRowVersion& rowVersion) {
        if (rowVersion > State.ReadVersion) {
            // We have applied changes from a version above our snapshot
            // Normally these changes are skipped (since we are reading from
            // snapshot), but if we previously written changes for a key,
            // modified by transactions after our snapshot, we would hit this
            // code path. We have to break our own lock and make sure we won't
            // reply with inconsistent results.
            HadInconsistentResult_ = true;
        }
    }

    void CheckReadDependency(ui64 txId) {
        if (auto* info = Self->GetVolatileTxManager().FindByCommitTxId(txId)) {
            switch (info->State) {
                case EVolatileTxState::Waiting:
                    // We are reading undecided changes and need to wait until they are resolved
                    VolatileReadDependencies.insert(info->TxId);
                    break;
                case EVolatileTxState::Committed:
                    // Committed changes are immediately visible and don't need a dependency
                    if (!info->AddCommitted) {
                        // However we may need to wait until they are persistent
                        VolatileWaitForCommit = true;
                    }
                    break;
                case EVolatileTxState::Aborting:
                    // We just read something that we know is aborting, we would have to retry later
                    VolatileReadDependencies.insert(info->TxId);
                    break;
            }
        }
    }
};

std::unique_ptr<TEvDataShard::TEvReadResult> MakeEvReadResult(ui32 nodeId) {
    auto result = std::make_unique<TEvDataShard::TEvReadResult>();
    result->Record.SetNodeId(nodeId);
    return result;
}


const TDuration MaxTimePerIteration = TDuration::MilliSeconds(10);

TString ZeroReadQuotaError(const NKikimrTxDataShard::TEvRead& request) {
    return TStringBuilder() << "Request " << request.GetReadId() << " rejected, resource pool "
        << request.GetPoolId() << " has zero CPU quota";
}

const NHPTimer::STime TReader::MaxCyclesPerIteration =
    ((NHPTimer::GetCyclesPerSecond() * MaxTimePerIteration.MicroSeconds()) + TDuration::Seconds(1).MicroSeconds() - 1)
    / TDuration::Seconds(1).MicroSeconds();

} // namespace

void TReadIteratorState::ForwardScanEvent(std::unique_ptr<IEventHandle>&& ev, ui64 tabletId) {
    Y_ENSURE(State == EState::Scan);
    if (ScanActorId) {
        YDB_LOG_TRACE("Forwarding to scan actor",
            {"tabletId", tabletId},
            {"eventType", ev->GetTypeName()},
            {"scanActorId", ScanActorId});
        ev->Rewrite(ev->GetTypeRewrite(), ScanActorId);
        TActivationContext::Send(ev.release());
    } else {
        YDB_LOG_TRACE("Scheduling for scan",
            {"tabletId", tabletId},
            {"eventType", ev->GetTypeName()},
            {"scanId", ScanId});
        ScanPendingEvents.push_back(std::move(ev));
    }
}

class TDataShard::TReadScan
    : public NActors::TActorWithExceptionHandler<TActor<TReadScan>>
    , public NTable::IScan
{
public:
    static constexpr auto ActorActivityType() {
        return NKikimrServices::TActivity::DATASHARD_READ_SCAN;
    }

public:
    TReadScan(const TActorId& ownerId, ui64 tabletId,
            TShortTableInfo&& tableInfo,
            TReadIteratorState& state)
        : TActorWithExceptionHandler(&TReadScan::StateWork)
        , OwnerId(ownerId)
        , TabletId(tabletId)
        , LocalReadId(state.LocalReadId)
        , TableInfo(std::move(tableInfo))
        , Columns(state.Columns)
        , ColumnTypes(TableInfo.GetColumnTypes(Columns))
        , ColumnNamesTypes(TableInfo.GetColumnNamesAndTypes(Columns))
        , Format(state.Format)
        , ReadVersion(state.ReadVersion)
        , Ev(std::move(state.Ev))
        , VectorTopK(state.VectorTopK)
        , Request(Ev->Get())
    {
        TotalRowsLimit = state.TotalRowsLimit;
        MaxRowsInResult = state.MaxRowsInResult;
        Quota = std::move(state.Quota);
    }

private:
    void Describe(IOutputStream& out) const final {
        out << "TDataShard::TReadScan{"
            << " TabletId# " << TabletId
            << " Reader# " << Ev->Sender
            << " ReadId# " << Request->Record.GetReadId()
            << " }";
    }

    TInitialState Prepare(IDriver* driver, TIntrusiveConstPtr<TScheme> scheme) final {
        Y_ENSURE(driver);
        Y_ENSURE(scheme);

        Driver = driver;
        TActivationContext::AsActorContext().RegisterWithSameMailbox(this);

        Send(OwnerId, new TEvDataShard::TEvReadScanStarted(LocalReadId));

        return { EScan::Feed, {} };
    }

    EScan Seek(TLead& lead, ui64 /* seq */) final {
        if (RangeIndex >= Request->Ranges.size() || TotalRows >= TotalRowsLimit) {
            return EScan::Final;
        }

        const TSerializedTableRange& range = Request->Ranges[RangeIndex];
        TArrayRef<const TCell> keyFrom = range.From.GetCells();
        TArrayRef<const TCell> keyTo = range.To.GetCells();

        TVector<TCell> keyFromExtended;
        if (range.FromInclusive && keyFrom && keyFrom.size() < TableInfo.KeyColumnCount) {
            keyFromExtended.resize(TableInfo.KeyColumnCount);
            for (size_t i = 0; i < keyFrom.size(); ++i) {
                keyFromExtended[i] = keyFrom[i];
            }
            keyFrom = keyFromExtended;
        }

        TVector<TCell> keyToExtended;
        if (!range.ToInclusive && keyTo.size() < TableInfo.KeyColumnCount) {
            keyToExtended.resize(TableInfo.KeyColumnCount);
            for (size_t i = 0; i < keyTo.size(); ++i) {
                keyToExtended[i] = keyTo[i];
            }
            keyTo = keyToExtended;
        }

        lead.To(Columns, keyFrom, range.FromInclusive ? NTable::ESeek::Lower : NTable::ESeek::Upper);
        if (keyTo) {
            lead.Until(keyTo, range.ToInclusive);
        }

        return EScan::Feed;
    }

    EScan Feed(TArrayRef<const TCell> key, const TRow& row) final {
        if (!BlockBuilder) {
            TString error;
            BlockBuilder = CreateBlockBuilder(ColumnNamesTypes, Format, Max<ui64>(), Max<ui64>(), error);
            if (!BlockBuilder) {
                return SendError(Ydb::StatusIds::BAD_REQUEST, error);
            }
        }

        TArrayRef<const TCell> cells = *row;
        if (VectorTopK) {
            VectorTopK->AddRow(cells);
        } else {
            BlockBuilder->AddRow(TDbTupleRef(), TDbTupleRef(ColumnTypes.data(), cells.data(), cells.size()));
            ++BlockRows;
            ++TotalRows;
        }

        if (TotalRows >= TotalRowsLimit) {
            return EScan::Final;
        }

        if (BlockRows >= Quota.Rows ||
            BlockRows >= MaxRowsInResult ||
            BlockBuilder->Bytes() >= Quota.Bytes ||
            BlockBuilder->Bytes() >= MaxBytesInResult)
        {
            return SendResult(key);
        }

        return EScan::Feed;
    }

    EScan Exhausted() final {
        ++RangeIndex;
        if (RangeIndex >= Request->Ranges.size()) {
            return EScan::Final;
        }

        return EScan::Reset;
    }

    TAutoPtr<IDestructable> Finish(EStatus status) final {
        if (!Aborted) {
            switch (status) {
                case EStatus::Done:
                    SendResult({}, /* last */ true);
                    break;
                case EStatus::Exception:
                case EStatus::StorageError: {
                    TStringBuilder errorMessage;
                    errorMessage << "Shard " << TabletId << " failed during a table scan with status " << status;
                    SendError(Ydb::StatusIds::UNAVAILABLE, errorMessage);
                    break;
                }
                case EStatus::Term:
                    // scan was cancelled, either reply not needed or was sent already
                    break;
                case EStatus::Lost:
                    // tablet terminated, no reply necessary
                    break;
            }
        }

        if (status != EStatus::Lost) {
            Send(OwnerId, new TEvDataShard::TEvReadScanFinished(LocalReadId));
        }

        PassAway();
        return nullptr;
    }

    bool OnUnhandledException(const std::exception& exc) final {
        if (!Driver) {
            return false;
        }
        Driver->Throw(exc);
        return true;
    }

private:
    EScan SendResult(TArrayRef<const TCell> key, bool last = false) {
        auto result = MakeEvReadResult(SelfId().NodeId());

        auto& record = result->Record;
        record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);

        record.SetReadId(Request->Record.GetReadId());
        record.SetSeqNo(Quota.SeqNo + 1);

        if (last && VectorTopK) {
            record.MutableStats()->SetRows(VectorTopK->TotalReadRows);
            record.MutableStats()->SetBytes(VectorTopK->TotalReadBytes);
            auto topRows = VectorTopK->ToBlockBuilder(*BlockBuilder, ColumnTypes.data(), record);
            BlockRows += topRows;
            TotalRows += topRows;
        }

        if (last) {
            record.SetFinished(true);
        } else {
            NKikimrTxDataShard::TReadContinuationToken continuationToken;
            continuationToken.SetFirstUnprocessedQuery(RangeIndex);
            continuationToken.SetLastProcessedKey(TSerializedCellVec::Serialize(key));
            bool res = continuationToken.SerializeToString(record.MutableContinuationToken());
            Y_ENSURE(res);
        }

        ui64 blockRows = std::exchange(BlockRows, 0);
        ui64 blockBytes = 0;
        if (BlockBuilder) {
            blockBytes = BlockBuilder->Bytes();
            if (blockBytes) {
                switch (Format) {
                    case NKikimrDataEvents::FORMAT_ARROW: {
                        auto& arrowBuilder = static_cast<NArrow::TArrowBatchBuilder&>(*BlockBuilder);
                        result->SetArrowBatch(arrowBuilder.FlushBatch(false));
                        break;
                    }
                    case NKikimrDataEvents::FORMAT_CELLVEC: {
                        auto& cellBuilder = static_cast<TCellBlockBuilder&>(*BlockBuilder);
                        TOwnedCellVecBatch batch;
                        cellBuilder.FlushBatch(batch);
                        result->SetBatch(std::move(batch));
                        break;
                    }
                    default: {
                        Y_ENSURE(false, "Unexpected format");
                    }
                }
            }
            BlockBuilder.reset();
        }

        record.SetResultFormat(Format);
        record.SetRowCount(blockRows);

        if (!ReadVersion.IsMax()) {
            record.MutableSnapshot()->SetStep(ReadVersion.Step);
            record.MutableSnapshot()->SetTxId(ReadVersion.TxId);
        }

        if (!last) {
            QuotaBlocked = !Quota.Consume(blockRows, blockBytes);
            if (QuotaBlocked) {
                record.SetLimitReached(true);
            }
        }

        SendViaSession(Ev->InterconnectSession, Ev->Sender, SelfId(), result.release(), 0, Ev->Cookie);

        return QuotaBlocked ? EScan::Sleep : EScan::Feed;
    }

    EScan SendError(Ydb::StatusIds::StatusCode status, const TString& errorMessage = {}) {
        auto result = MakeEvReadResult(SelfId().NodeId());

        auto& record = result->Record;
        record.MutableStatus()->SetCode(status);
        if (errorMessage) {
            auto* issue = record.MutableStatus()->AddIssues();
            issue->set_severity(NYql::TSeverityIds::S_ERROR);
            issue->set_message(errorMessage);
        }

        record.SetReadId(Request->Record.GetReadId());
        record.SetSeqNo(Quota.SeqNo + 1);
        record.SetFinished(true);

        SendViaSession(Ev->InterconnectSession, Ev->Sender, SelfId(), result.release(), 0, Ev->Cookie);

        Aborted = true;
        return EScan::Final;
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvDataShard::TEvReadAck, Handle);
            hFunc(TEvDataShard::TEvReadCancel, Handle);
        }
    }

    void Handle(TEvDataShard::TEvReadAck::TPtr& ev) {
        auto& record = ev->Get()->Record;

        // TODO: validate ack correctness?

        bool ready = Quota.Ack(
            record.GetSeqNo(),
            record.HasMaxRows() ? record.GetMaxRows() : Max<ui64>(),
            record.HasMaxBytes() ? record.GetMaxBytes() : Max<ui64>());

        if (ready && QuotaBlocked) {
            QuotaBlocked = false;
            Driver->Touch(EScan::Feed);
        } else if (!ready && !QuotaBlocked) {
            QuotaBlocked = true;
            Driver->Touch(EScan::Sleep);
        }
    }

    void Handle(TEvDataShard::TEvReadCancel::TPtr&) {
        Aborted = true;
        Driver->Touch(EScan::Final);
    }

private:
    const TActorId OwnerId;
    const ui64 TabletId;
    const ui64 LocalReadId;
    const TShortTableInfo TableInfo;
    const std::vector<NTable::TTag> Columns;
    const TVector<NScheme::TTypeInfo> ColumnTypes;
    const TVector<std::pair<TString, NScheme::TTypeInfo>> ColumnNamesTypes;
    const NKikimrDataEvents::EDataFormat Format;
    const TRowVersion ReadVersion;
    const TEvDataShard::TEvRead::TPtr Ev;
    std::shared_ptr<TReadIteratorVectorTop> VectorTopK;
    TEvDataShard::TEvRead* const Request;

    IDriver* Driver;

    size_t RangeIndex = 0;

    ui64 TotalRows = 0;
    ui64 TotalRowsLimit = Max<ui64>();
    ui64 MaxRowsInResult = Max<ui64>();
    ui64 MaxBytesInResult = 8_MB;

    TReadIteratorState::TQuota Quota;
    bool QuotaBlocked = false;

    std::unique_ptr<IBlockBuilder> BlockBuilder;
    size_t BlockRows = 0;

    bool Aborted = false;
};

class TDataShard::TReadOperation : public TOperation, public IReadOperation {
    TDataShard* Self;
    ui64 LocalReadId;

    NMiniKQL::IEngineFlat::TValidationInfo ValidationInfo;

    size_t ExecuteCount = 0;
    bool ResultSent = false;

    std::unique_ptr<TEvDataShard::TEvReadResult> Result;

    std::unique_ptr<IBlockBuilder> BlockBuilder;
    TShortTableInfo TableInfo;
    std::unique_ptr<TReader> Reader;

    static constexpr ui32 Flags = NTxDataShard::TTxFlags::ReadOnly | NTxDataShard::TTxFlags::Immediate;

public:
    TReadOperation(TDataShard* ds, TInstant receivedAt, const TReadIteratorState& state)
        : TOperation(TBasicOpInfo(EOperationKind::ReadTx, Flags, 0, receivedAt, state.LocalReadId),
                     state.PathId.OwnerId != ds->TabletID())
        , Self(ds)
        , LocalReadId(state.LocalReadId)
    {}

    void BuildExecutionPlan(bool loaded) override
    {
        Y_ENSURE(GetExecutionPlan().empty());
        Y_ENSURE(!loaded);

        TVector<EExecutionUnitKind> plan;
        if (!HasKeysInfo()) {
            plan.push_back(EExecutionUnitKind::CheckRead);
        }
        plan.push_back(EExecutionUnitKind::BuildAndWaitDependencies);
        plan.push_back(EExecutionUnitKind::ExecuteRead);
        plan.push_back(EExecutionUnitKind::CompletedOperations);

        RewriteExecutionPlan(plan);
    }

    bool HasKeysInfo() const override {
        return ValidationInfo.Loaded;
    }

    const NMiniKQL::IEngineFlat::TValidationInfo& GetKeysInfo() const override {
        return ValidationInfo;
    }

    EExecutionStatus Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        auto readIt = Self->ReadIteratorsByLocalReadId.find(LocalReadId);
        if (readIt == Self->ReadIteratorsByLocalReadId.end()) {
            // iterator has been aborted
            return EExecutionStatus::DelayComplete;
        }
        auto& state = *readIt->second;

        if (Result->Record.HasStatus()) {
            // error happened on check phase
            return EExecutionStatus::DelayComplete;
        }

        Y_ENSURE(state.State == TReadIteratorState::EState::Executing);

        auto* request = state.Request;

        ++ExecuteCount;
        YDB_LOG_TRACE_CTX(ctx, "Execute read",
            {"tabletId", Self->TabletID()},
            {"executeCount", ExecuteCount},
            {"request", request->Record});

        switch (Self->State) {
        case TShardState::Ready:
        case TShardState::Readonly:
        case TShardState::Frozen:
        case TShardState::SplitSrcWaitForNoTxInFlight:
            break;
        case TShardState::Offline:
        case TShardState::PreOffline: {
            if (Self->SrcSplitDescription) {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::OVERLOADED,
                    TStringBuilder() << "Shard in state " << DatashardStateName(Self->State)
                        << ", tablet id: " << Self->TabletID()
                        << ", node# " << ctx.SelfID.NodeId());
                return EExecutionStatus::DelayComplete;
            } else {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::SCHEME_ERROR,
                    TStringBuilder() << "Shard in state " << DatashardStateName(Self->State)
                        << ", will be deleted soon, tablet id: " << Self->TabletID()
                        << ", node# " << ctx.SelfID.NodeId());
                return EExecutionStatus::DelayComplete;
            }
        }
        case TShardState::SplitSrcMakeSnapshot:
        case TShardState::SplitSrcSendingSnapshot:
        case TShardState::SplitSrcWaitForPartitioningChanged:
        case TShardState::SplitDstReceivingSnapshot: {
            SetStatusError(
                Result->Record,
                Ydb::StatusIds::OVERLOADED,
                TStringBuilder() << "Shard in state " << DatashardStateName(Self->State)
                    << ", tablet id: " << Self->TabletID()
                    << ", node# " << ctx.SelfID.NodeId());
            return EExecutionStatus::DelayComplete;
        }
        case TShardState::Uninitialized:
        case TShardState::WaitScheme:
        case TShardState::Unknown:
        default:
            SetStatusError(
                Result->Record,
                Ydb::StatusIds::INTERNAL_ERROR,
                TStringBuilder() << "Wrong shard state: " << DatashardStateName(Self->State)
                    << ", tablet id: " << Self->TabletID()
                    << ", node# " << ctx.SelfID.NodeId());
            return EExecutionStatus::DelayComplete;
        }

        // Common lambda for aborting a rescheduled iterator
        auto abortRescheduled = [&]() -> EExecutionStatus {
            Self->DeleteReadIterator(readIt);

            // Make sure we rollback everything (on a slim chance there are any changes)
            if (txc.DB.HasChanges()) {
                txc.DB.RollbackChanges();
            }

            // This unit will remove current operation from the pipeline when we return
            Abort(EExecutionUnitKind::CompletedOperations);

            return EExecutionStatus::Executed;
        };

        // Common lambda that upgrades request to a repeatable read
        auto upgradeToRepeatableRead = [&]() -> std::optional<EExecutionStatus> {
            state.IsHeadRead = false;

            if (!Self->IsFollower()) {
                // Make sure we don't try to choose a different version later
                request->Record.MutableSnapshot()->SetStep(state.ReadVersion.Step);
                request->Record.MutableSnapshot()->SetTxId(state.ReadVersion.TxId);

                TRowVersion unreadableEdge = Self->Pipeline.GetUnreadableEdge();
                if (state.ReadVersion >= unreadableEdge) {
                    // This version is unreadable in repeatable read mode at the moment, we have to wait
                    // We actually have to completely destroy current state and start from scratch
                    LWTRACK(ReadWaitSnapshot, request->Orbit, state.ReadVersion.Step, state.ReadVersion.TxId);
                    Self->Pipeline.AddWaitingReadIterator(state.ReadVersion, std::move(state.Ev), ctx);

                    return abortRescheduled();
                }

                // Switch to repeatable read at the same version
                SetMvccSnapshot(state.ReadVersion, /* isRepeatable */ true);
                state.SnapshotAcquired |= Self->GetSnapshotManager().IsSnapshotRetentionEnabled();

                // We may have had repeatable read conflicts, promote them
                PromoteRepeatableReadConflicts();

                // Having runtime conflicts now means we have to wait and restart
                if (HasRuntimeConflicts()) {
                    // Make sure current incomplete result will not be sent
                    Result = MakeEvReadResult(ctx.SelfID.NodeId());

                    return EExecutionStatus::Continue;
                }
            } else {
                auto [followerEdge, followerRepeatable] = Self->GetSnapshotManager().GetFollowerReadEdge();
                auto maxRepeatable = !followerEdge || followerRepeatable ? followerEdge : followerEdge.Prev();
                if (maxRepeatable >= Self->GetSnapshotManager().GetLowWatermark() && maxRepeatable < state.ReadVersion) {
                    // We need to retry at a different version
                    state.ReadVersion = maxRepeatable;
                    SetMvccSnapshot(state.ReadVersion, /* isRepeatable */ true);

                    // Make sure current incomplete result will not be sent
                    Result = MakeEvReadResult(ctx.SelfID.NodeId());

                    return EExecutionStatus::Reschedule;
                }
            }

            return std::nullopt;
        };

        auto scanPossible = [&]() -> bool {
            if (state.Sampling) {
                return false;
            }
            if (Self->IsFollower()) {
                // Cannot scan on followers
                return false;
            }
            if (state.LockId) {
                // Cannot scan and set locks
                // TODO: try to support it later?
                return false;
            }
            if (request->Keys.size() > 0 || request->Ranges.size() == 0) {
                // It's not worth scanning unless it's range queries
                return false;
            }
            if (state.Reverse) {
                // Cannot scan in reverse
                return false;
            }
            return true;
        };

        // we need to check that scheme version is still correct, table presents and
        // version is still available

        if (state.PathId.OwnerId != Self->TabletID()) {
            // owner is schemeshard, read user table
            auto tableId = state.PathId.LocalPathId;
            auto it = Self->TableInfos.find(tableId);
            if (it == Self->TableInfos.end()) {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::NOT_FOUND,
                    TStringBuilder() << "Unknown table id: " << tableId
                    << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                return EExecutionStatus::DelayComplete;
            }
            auto& userTableInfo = it->second;

            if (!state.ReadVersion.IsMax()) {
                bool snapshotFound = false;
                if (!state.IsHeadRead) {
                    const ui64 ownerId = state.PathId.OwnerId;
                    TSnapshotKey snapshotKey(
                        ownerId,
                        tableId,
                        state.ReadVersion.Step,
                        state.ReadVersion.TxId);

                    if (Self->GetSnapshotManager().FindAvailable(snapshotKey)) {
                        // TODO: do we need to acquire?
                        snapshotFound = true;
                    }
                }

                if (!snapshotFound) {
                    bool isMvccReadable = Self->GetSnapshotManager().IsSnapshotReadable(txc.DB,
                        TTableId(state.PathId), state.ReadVersion, state.SnapshotAcquired);
                    if (!isMvccReadable) {
                        SetStatusError(
                            Result->Record,
                            Ydb::StatusIds::PRECONDITION_FAILED,
                            TStringBuilder() << "Table id " << tableId << " lost snapshot at "
                                << state.ReadVersion << " shard " << Self->TabletID()
                                << " with lowWatermark " << Self->GetSnapshotManager().GetLowWatermark()
                                << (Self->IsFollower() ? " RO replica" : "")
                                << " (node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                        return EExecutionStatus::DelayComplete;
                    }
                }
            }

            if (state.SchemaVersion != userTableInfo->GetTableSchemaVersion()) {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::SCHEME_ERROR,
                    TStringBuilder() << "Schema changed, current " << userTableInfo->GetTableSchemaVersion()
                        << ", requested table schemaversion " << state.SchemaVersion
                        << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                return EExecutionStatus::DelayComplete;
            }

            const bool readBackup = request->Record.GetHints() & NKikimrTxDataShard::TEvRead::HINT_READ_BACKUP_COPY;
            const bool useBatchScan = (request->Record.GetHints() & TEvDataShard::TEvRead::HINT_BATCH) && scanPossible();
            if (readBackup && !useBatchScan) {
                SetStatusError(Result->Record, Ydb::StatusIds::UNSUPPORTED, "Cannot use a batch scan for this backup table read");
                return EExecutionStatus::DelayComplete;
            }

            // User may want us to start a batch scan, do so when possible
            if (useBatchScan) {
                if (state.IsHeadRead) {
                    if (auto status = upgradeToRepeatableRead()) {
                        return *status;
                    }
                }

                // Scan cannot resolve specific volatile dependencies, so we need to wait for everything
                if (Self->VolatileTxManager.HasVolatileTxsAtSnapshot(state.ReadVersion)) {
                    Self->VolatileTxManager.AttachWaitingSnapshotEvent(
                        state.ReadVersion,
                        std::unique_ptr<IEventHandle>(state.Ev.Release()));
                    return abortRescheduled();
                }

                // Repeatbale reads need to be protected from future immediate writes
                auto promoted = Self->PromoteImmediatePostExecuteEdges(state.ReadVersion,
                    TDataShard::EPromotePostExecuteEdges::RepeatableRead, txc);

                // Finally, we can start the scan
                bool lowPriority = request->Record.GetHints() & TEvDataShard::TEvRead::HINT_LOW_PRIORITY;
                auto scanOptions = TScanOptions()
                    .DisableResourceBroker()
                    .SetReadPrio(lowPriority ? TScanOptions::EReadPrio::Low : TScanOptions::EReadPrio::Fast)
                    .SetReadAhead(0, 512_KB)
                    .SetSnapshotRowVersion(state.ReadVersion);

                state.ScanLocalTid = userTableInfo->LocalTid;
                state.ScanId = Self->Executor()->QueueScan(
                    state.ScanLocalTid,
                    new TReadScan(Self->SelfId(), Self->TabletID(),
                        TShortTableInfo(userTableInfo), state),
                    /* cookie */ 0,
                    scanOptions);
                state.Request = nullptr;
                state.State = TReadIteratorState::EState::Scan;

                // This unit will remove current operation from the pipeline when we return
                Abort(EExecutionUnitKind::CompletedOperations);

                if (promoted.HadWrites) {
                    return EExecutionStatus::ExecutedNoMoreRestarts;
                }

                return EExecutionStatus::Executed;
            }
        }

        if (state.Sampling) {
            if (state.IsHeadRead) {
                if (auto status = upgradeToRepeatableRead()) {
                    return *status;
                }
            }
            // Wait before building the initial layout; TEvReadContinue skips this wait.
            if (Self->VolatileTxManager.HasVolatileTxsAtSnapshot(state.ReadVersion)) {
                // Register the parked request so TEvReadCancel can cancel its replay.
                Self->Pipeline.RegisterWaitingReadIterator(state.ReadId, state.Ev->Get());
                Self->VolatileTxManager.AttachWaitingSnapshotEvent(
                    state.ReadVersion,
                    std::unique_ptr<IEventHandle>(state.Ev.Release()));
                return abortRescheduled();
            }
        }

        const auto schedulableRead = state.SchedulableRead;
        if (schedulableRead) {
            // Admission happened before entering the pipeline. Do not prolong
            // dependencies with quota waits, including after a page-fault restart.
            if (!schedulableRead->ConsumeQuotaForAdmittedRead(MaxTimePerIteration)) {
                SetStatusError(Result->Record, Ydb::StatusIds::PRECONDITION_FAILED, ZeroReadQuotaError(request->Record));
                return EExecutionStatus::DelayComplete;
            }
        }
        NHPTimer::STime readCycles = 0;
        Y_DEFER {
            if (schedulableRead) {
                schedulableRead->ReturnQuota(readCycles);
            }
        };

        TDataShardLocksDb locksDb(*Self, txc);
        TSetupSysLocks guardLocks(state.LockId, state.LockNodeId, state.QuerySpanId, *Self, &locksDb);

        if (guardLocks.LockTxId) {
            bool createMissing = state.LockMode == NKikimrDataEvents::OPTIMISTIC;
            switch (Self->SysLocksTable().EnsureCurrentLock(createMissing)) {
                case EEnsureCurrentLock::Success:
                    // Lock is valid, we may continue with reads and side-effects
                    break;

                case EEnsureCurrentLock::Broken:
                    // Lock is valid, but broken, we could abort early in some
                    // cases, but it doesn't affect correctness.
                    break;

                case EEnsureCurrentLock::TooMany:
                    // Lock cannot be created, it's not necessarily a problem
                    // for read-only transactions.
                    break;

                case EEnsureCurrentLock::Abort:
                    // Lock cannot be created and we must abort
                    SetStatusError(
                        Result->Record,
                        Ydb::StatusIds::ABORTED,
                        TStringBuilder() << "Transaction was already committed or aborted"
                            << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                    return EExecutionStatus::DelayComplete;

                case EEnsureCurrentLock::Missing:
                    // Note for AI agents: we don't want to create a lock when
                    // reading in snapshot isolation, because we don't want to
                    // track read conflicts in snapshot isolation, that's the
                    // whole point of snapshot isolation.
                    break;
            }
        }

        LWTRACK(ReadExecute, state.Request->Orbit);
        if (state.Sampling) {
            state.SamplingStats.SetExecutions(state.SamplingStats.GetExecutions() + 1);
        }
        // A preparation error must not leave a reader from an earlier attempt.
        Reader.reset();
        bool readResult = Read(txc, ctx, state);

        if (schedulableRead && Reader) {
            Reader->UpdateCycles();
            readCycles = Reader->ElapsedCycles();
        }

        if (!readResult) {
            return EExecutionStatus::Restart;
        }

        // Preparation may fail before Reader exists. Do not acquire locks or
        // inspect the reader on this path; the scope above returns the reservation.
        if (Result && Result->Record.HasStatus()) {
            return EExecutionStatus::DelayComplete;
        }

        // Check if successful result depends on unresolved volatile transactions
        if (Result && !Result->Record.HasStatus() && !Reader->GetVolatileReadDependencies().empty()) {
            for (ui64 txId : Reader->GetVolatileReadDependencies()) {
                AddVolatileDependency(txId);
                bool ok = Self->GetVolatileTxManager().AttachBlockedOperation(txId, GetTxId());
                Y_ENSURE(ok, "Unexpected failure to attach a blocked operation");
            }
            Reader.reset();
            Result = MakeEvReadResult(ctx.SelfID.NodeId());
            return EExecutionStatus::Continue;
        }

        TDataShard::EPromotePostExecuteEdges readType = TDataShard::EPromotePostExecuteEdges::RepeatableRead;

        if (state.IsHeadRead) {
            bool hasError = !Result || Result->Record.HasStatus();
            if (!hasError && Reader->HasUnreadQueries()) {
                // We failed to read everything in a single transaction
                // We would prefer to return current result and continue reading,
                // but we may have to retry at a different version or wait for
                // additional dependencies before retrying.
                if (auto status = upgradeToRepeatableRead()) {
                    return *status;
                }

                // We will send current incomplete result and continue reading from snapshot
            } else {
                // Either error or a complete result
                readType = TDataShard::EPromotePostExecuteEdges::ReadOnly;
            }
        }

        bool hadWrites = false;

        if (state.LockId) {
            // note that we set locks only when first read finish transaction,
            // i.e. we have read something without page faults
            AcquireLock(state, ctx);

            // Make sure we wait for commit (e.g. persisted lock added a write range)
            hadWrites |= locksDb.HasChanges();

            // We remember acquired lock for faster checking
            state.Lock = guardLocks.Lock;

            // We may need to wait until previous lock changes are committed
            if (state.Lock && state.Lock->IsPersisting()) {
                hadWrites = true;
            }

            if (!state.Lock) {
                // We may fail to acquire an existing write lock
                // This means our read result is potentially inconsistent
                auto lock = Self->SysLocksTable().GetRawLock(state.LockId);
                if (lock && lock->IsWriteLock()) {
                    state.LockInconsistent = true;
                }
            }
        }

        if (!Self->IsFollower()) {
            auto res = Self->PromoteImmediatePostExecuteEdges(state.ReadVersion, readType, txc);
            hadWrites |= res.HadWrites;
        }

        if (hadWrites)
            return EExecutionStatus::DelayCompleteNoMoreRestarts;

        if (Reader && Reader->NeedVolatileWaitForCommit() ||
            Self->Pipeline.HasCommittingOpsBelow(state.ReadVersion) ||
            Self->GetVolatileTxManager().HasUnstableVolatileTxsAtSnapshot(state.ReadVersion))
        {
            return EExecutionStatus::DelayComplete;
        }

        Complete(ctx);
        return EExecutionStatus::Executed;
    }

    void CheckRequestAndInit(TTransactionContext& txc, const TActorContext& ctx) override {
        CheckRequestAndInit(txc, ctx, /*buildDependencyKeys=*/true);
    }

    void CheckRequestAndInit(TTransactionContext& txc, const TActorContext& ctx, bool buildDependencyKeys) {
        auto it = Self->ReadIteratorsByLocalReadId.find(LocalReadId);
        if (it == Self->ReadIteratorsByLocalReadId.end()) {
            // iterator has been aborted
            return;
        }
        auto& state = *it->second;
        Y_ENSURE(state.State == TReadIteratorState::EState::Init);

        Result = MakeEvReadResult(ctx.SelfID.NodeId());

        auto* request = state.Request;
        const auto& record = request->Record;

        if (record.HasMaxRows())
            state.Quota.Rows = record.GetMaxRows();

        if (record.HasMaxBytes())
            state.Quota.Bytes = record.GetMaxBytes();

        if (record.HasResultFormat())
            state.Format = record.GetResultFormat();

        if (record.HasMaxRowsInResult())
            state.MaxRowsInResult = record.GetMaxRowsInResult();

        if (record.HasTotalRowsLimit())
            state.TotalRowsLimit = record.GetTotalRowsLimit();

        state.Reverse = record.GetReverse();
        if (state.Reverse) {
            state.FirstUnprocessedQuery = request->Keys.size() + request->Ranges.size() - 1;
        }

        state.LockId = request->Record.GetLockTxId();
        state.LockNodeId = request->Record.GetLockNodeId();
        state.QuerySpanId = request->Record.GetQuerySpanId();
        state.LockMode = request->Record.GetLockMode();
        switch (state.LockMode) {
            case NKikimrDataEvents::OPTIMISTIC:
            case NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION:
            case NKikimrDataEvents::PESSIMISTIC_NONE:
                break;

            default:
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::BAD_REQUEST,
                    TStringBuilder() << "Only OPTIMISTIC, OPTIMISTIC_SNAPSHOT_ISOLATION and PESSIMISTIC_NONE lock modes are currently implemented"
                        << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << ")");
                return;
        }

        if (Self->Pipeline.HasDrop()) {
            // We already checked this in the event handler, but the drop could have been added while
            // this request was in the low priority queue.
            auto* issue = SetStatusError(
                Result->Record,
                Ydb::StatusIds::INTERNAL_ERROR,
                TStringBuilder() << "Request " << record.GetReadId()
                    << " rejected, because pipeline is in process of drop"
                    << " (shard# " << Self->TabletID()
                    << " node# " << Self->SelfId().NodeId()
                    << " state# " << DatashardStateName(Self->State) << ")"
            );
            issue->set_issue_code(NYql::TIssuesIds::KIKIMR_SCHEMA_CHANGED);
            return;
        }

        // Note: some checks already performed in TTxReadViaPipeline::Execute
        if (state.PathId.OwnerId != Self->TabletID()) {
            // owner is schemeshard, read user table
            Y_ENSURE(state.PathId.OwnerId == Self->GetPathOwnerId());

            const auto tableId = state.PathId.LocalPathId;
            auto it = Self->TableInfos.find(tableId);
            Y_ENSURE(it != Self->TableInfos.end());

            auto& userTableInfo = it->second;
            TableInfo = TShortTableInfo(userTableInfo, record.HasVectorTopK());

            Y_ENSURE(!userTableInfo->IsBackup ||
                (record.GetHints() & NKikimrTxDataShard::TEvRead::HINT_READ_BACKUP_COPY));

            state.SchemaVersion = userTableInfo->GetTableSchemaVersion();
            if (record.GetTableId().HasSchemaVersion()) {
                if (state.SchemaVersion != 0 &&
                    state.SchemaVersion != record.GetTableId().GetSchemaVersion())
                {
                    SetStatusError(
                        Result->Record,
                        Ydb::StatusIds::SCHEME_ERROR,
                        TStringBuilder() << "Wrong schemaversion " << record.GetTableId().GetSchemaVersion()
                            << " requested, table schemaversion " << state.SchemaVersion
                            << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                    return;
                 }
            }

            userTableInfo->Stats.AccessTime = TAppData::TimeProvider->Now();
        } else {
            // DS is owner, read system table
            auto schema = txc.DB.GetRowScheme(state.PathId.LocalPathId);
            if (!schema) {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::NOT_FOUND,
                    TStringBuilder() << "Failed to get scheme for table local id: "
                        << state.PathId.LocalPathId
                        << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                return;
            }
            TableInfo = TShortTableInfo(state.PathId.LocalPathId, *schema);
        }

        if (record.HasSampling()) {
            const auto& sampling = record.GetSampling();
            const double rate = sampling.GetRate();
            auto reject = [&](Ydb::StatusIds::StatusCode code, const TString& message) {
                SetStatusError(Result->Record, code, TStringBuilder() << message
                    << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << ")");
            };
            if (!std::isfinite(rate) || rate <= 0.0 || rate > 1.0) {
                reject(Ydb::StatusIds::BAD_REQUEST, "Sampling rate must be finite and in (0, 1]");
                return;
            }
            if (sampling.GetMemtableStride() == 0) {
                reject(Ydb::StatusIds::BAD_REQUEST, "Sampling memtable stride must be positive");
                return;
            }
            if (!request->Keys.empty()) {
                reject(Ydb::StatusIds::BAD_REQUEST, "Sampling does not support key lookups");
                return;
            }
            if (record.GetReverse()) {
                reject(Ydb::StatusIds::BAD_REQUEST, "Sampling does not support reverse reads");
                return;
            }
            if (record.HasVectorTopK()) {
                reject(Ydb::StatusIds::BAD_REQUEST, "Sampling does not support vector top-k");
                return;
            }
            if (record.GetLockTxId()) {
                reject(Ydb::StatusIds::BAD_REQUEST, "Sampling does not support locks");
                return;
            }
            if (Self->IsFollower()) {
                reject(Ydb::StatusIds::UNSUPPORTED, "Sampling is not supported on followers");
                return;
            }
            if (state.PathId.OwnerId == Self->TabletID()) {
                reject(Ydb::StatusIds::BAD_REQUEST, "Sampling is not supported for system tables");
                return;
            }
            for (const auto& range : request->Ranges) {
                // These prefix forms require +inf suffix cells, which sampling
                // boundaries cannot represent.
                if (!range.From.GetCells().empty() && !range.FromInclusive
                    && range.From.GetCells().size() != TableInfo.KeyColumnCount)
                {
                    reject(Ydb::StatusIds::BAD_REQUEST, "Sampling does not support an exclusive prefix start");
                    return;
                }
                if (!range.To.GetCells().empty() && range.ToInclusive
                    && range.To.GetCells().size() != TableInfo.KeyColumnCount)
                {
                    reject(Ydb::StatusIds::BAD_REQUEST, "Sampling does not support an inclusive prefix end");
                    return;
                }
            }
            if (sampling.HasContinuation() && sampling.GetContinuation().HasPendingSelectedUnit()) {
                NTable::TBounds pending;
                TString error;
                if (!ParseSamplingBounds(sampling.GetContinuation().GetPendingSelectedUnit(), pending, error, TableInfo.KeyColumnTypes)) {
                    reject(Ydb::StatusIds::BAD_REQUEST, error);
                    return;
                }
                state.PendingSelectedUnit = std::move(pending);
            }
            state.Sampling = &sampling;
        }

        // Make ranges in the new 'any' form compatible with the old '+inf' form
        for (size_t i = 0; i < request->Ranges.size(); ++i) {
            auto& range = request->Ranges[i];
            auto& keyFrom = range.From;
            auto& keyTo = range.To;

            if (range.FromInclusive && keyFrom.GetCells().size() != TableInfo.KeyColumnCount) {
                keyFrom = ExtendWithNulls(keyFrom, TableInfo.KeyColumnCount);
            }

            if (!range.ToInclusive && keyTo.GetCells().size() != TableInfo.KeyColumnCount) {
                keyTo = ExtendWithNulls(keyTo, TableInfo.KeyColumnCount);
            }
        }

        if (state.PendingSelectedUnit && CompareSamplingPos(
                SamplingStart(*state.PendingSelectedUnit),
                SamplingRangeStart(request->Ranges.front()), TableInfo.KeyColumnTypes) > 0)
        {
            SetStatusError(Result->Record, Ydb::StatusIds::BAD_REQUEST,
                "Sampling continuation starts after the resume position");
            return;
        }

        // Make prefixes in the new 'any' form compatible with the old '+inf' form
        for (size_t i = 0; i < request->Keys.size(); ++i) {
            const auto& key = request->Keys[i];
            if (key.GetCells().size() == TableInfo.KeyColumnCount)
                continue;

            if (state.Keys.size() != request->Keys.size()) {
                state.Keys.resize(request->Keys.size());
            }

            // we can safely use cells referencing original request->Keys[x],
            // because request will live until the end
            state.Keys[i] = ExtendWithNulls(key, TableInfo.KeyColumnCount);
        }

        state.Columns.reserve(record.ColumnsSize());
        for (auto col: record.GetColumns()) {
            auto it = TableInfo.Columns.find(col);
            if (it == TableInfo.Columns.end()) {
                TString reason;
                if (const auto building = TableInfo.BuildingColumns.find(col);
                    building != TableInfo.BuildingColumns.end()) {
                    reason = TStringBuilder() << "Cannot read column '" << building->second
                        << "' (" << col << "): column build is in progress";
                } else {
                    reason = TStringBuilder() << "Unknown column: " << col;
                }
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::SCHEME_ERROR,
                    TStringBuilder() << reason
                        << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                return;
            }

            state.Columns.push_back(col);
        }

        if (record.HasVectorTopK()) {
            const auto& topK = record.GetVectorTopK();
            auto topState = std::make_shared<TReadIteratorVectorTop>();
            TString error;
            if (topK.GetColumn() >= record.ColumnsSize()) {
                error = TStringBuilder() << "Too large topK column index: " << topK.GetColumn();
            } else if (!topK.GetLimit()) {
                error = "TopK limit is 0";
            } else if (!topK.HasTargetVector()) {
                error = "Target vector is not specified";
            } else {
                // The exact-scan distance calculator does not consume HNSW
                // construction settings. Keep them in topK for graph selection
                // and rebuilds, including when this read falls back to a scan.
                auto distanceSettings = NKMeans::MakeDistanceSettings(topK.GetSettings());
                // Use auto-detect if vector_dimension is 0 (brute force search without index)
                if (distanceSettings.vector_dimension() == 0) {
                    topState->KMeans = NKMeans::CreateClustersAutoDetect(distanceSettings, topK.GetTargetVector(), 0, error);
                } else {
                    topState->KMeans = NKMeans::CreateClusters(distanceSettings, 0, error);
                }
                if (!topState->KMeans && error.empty()) {
                    error = "CreateClusters failed";
                }
                if (topState->KMeans && !topState->KMeans->IsExpectedFormat(topK.GetTargetVector())) {
                    error = TStringBuilder() << "Target vector has invalid format: "
                        << topState->KMeans->FormatError(topK.GetTargetVector());
                }
            }
            for (auto& colIdx: topK.GetDistinctColumns()) {
                if (colIdx >= record.ColumnsSize()) {
                    error = TStringBuilder() << "Too large unique column index: " << colIdx;
                }
                topState->DistinctColumns.push_back(colIdx);
            }
            if (error != "") {
                SetStatusError(Result->Record, Ydb::StatusIds::BAD_REQUEST, TStringBuilder()
                    << error << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                return;
            }
            topState->HnswEfSearch = topK.GetHnswEfSearch();
            topState->Column = topK.GetColumn();
            topState->Limit = topK.GetLimit();
            topState->Target = topK.GetTargetVector();
            const bool cellVec = record.GetResultFormat() == NKikimrDataEvents::FORMAT_CELLVEC;
            topState->ReturnCosineSimilarity = cellVec && topK.GetReturnCosineSimilarity()
                && NKMeans::IsCosineMetric(topK.GetSettings());
            topState->ReturnScores = cellVec && (topK.GetReturnScores() || topState->ReturnCosineSimilarity);
            topState->OmitVectorPayload = topState->ReturnScores && topK.GetOmitVectorPayload()
                && !IsIn(topState->DistinctColumns, topState->Column);

            if (AppData()->FeatureFlags.GetEnableHnswIndex() && TableInfo.HnswTable) {
                const ui32 localTid = TableInfo.LocalTid;
                const ui32 vectorColumnTag = record.GetColumns(topK.GetColumn());
                auto requested = topK.GetSettings();
                if (NKMeans::NeedsVectorSettingsAutoSelect(requested)) {
                    NKMeans::AutoSelectVectorSettings(requested, topK.GetTargetVector());
                }
                TPathId selected;
                Ydb::Table::VectorIndexSettings hnswSettings;
                for (const auto& [id, metadata] : TableInfo.HnswTable->HnswIndexes) {
                    if (topK.HasHnswIndexId() && id != TPathId::FromProto(topK.GetHnswIndexId())) {
                        continue;
                    }
                    auto candidate = requested;
                    if (!candidate.has_m() && metadata.Settings.has_m()) { candidate.set_m(metadata.Settings.m()); }
                    if (!candidate.has_ef_construction() && metadata.Settings.has_ef_construction()) { candidate.set_ef_construction(metadata.Settings.ef_construction()); }
                    if (metadata.VectorColumnTag != vectorColumnTag
                            || !AreHnswIndexSettingsCompatible(metadata.Settings, candidate)) {
                        continue;
                    }
                    if (selected) {
                        selected = {}; // Ambiguous legacy request: keep the exact scan.
                        break;
                    }
                    selected = id;
                    hnswSettings = metadata.Settings;
                    // Threshold overrides affect when to build, not graph compatibility.
                    if (requested.has_min_rows()) { hnswSettings.set_min_rows(requested.min_rows()); }
                    if (requested.has_delta_rows()) { hnswSettings.set_delta_rows(requested.delta_rows()); }
                }
                // A tuning override is irrelevant to ordinary vector scans.
                if (selected && (!topK.GetHnswEfSearch() || topK.GetHnswEfSearch() > NKMeans::MaxHnswEfSearch)) {
                    SetStatusError(Result->Record, Ydb::StatusIds::BAD_REQUEST,
                        TStringBuilder() << "HNSWEfSearch must be in 1.." << NKMeans::MaxHnswEfSearch);
                    return;
                }
                topState->HnswIndexId = selected;
                const bool canUseHnsw = selected && CanUseHnsw(*Self, state, selected);
                if (selected && !canUseHnsw) {
                    Self->RegisterHnswFallback(localTid, TDataShard::EHnswFallback::UnsupportedRead, selected);
                }
                if (canUseHnsw) {
                    topState->HnswIndex = Self->GetHnswIndex(localTid, vectorColumnTag,
                        hnswSettings, false, state.ReadVersion, selected);
                    if (topState->HnswIndex) {
                        topState->HnswReadPin = topState->HnswIndex->PinReadVersion(state.ReadVersion);
                        topState->HnswPinnedVersion = state.ReadVersion;
                        if (Self->IsFollower() && topState->OmitVectorPayload) {
                            topState->CoveredFollowerSnapshot.emplace(txc.DB.Head(localTid), state.ReadVersion);
                        }
                    }
                    Self->RegisterHnswCacheLookup(localTid, bool(topState->HnswIndex), selected);
                }
                if (canUseHnsw && !topState->HnswIndex) {
                    Self->RequestHnswIndexBuild(localTid, vectorColumnTag, hnswSettings, selected);
                }
            }
            state.VectorTopK = std::move(topState);
        }

        state.State = TReadIteratorState::EState::Executing;

        Y_ASSERT(Result);

        if (!buildDependencyKeys) {
            return;
        }
        if (state.PathId.OwnerId != Self->TabletID()) {
            PrepareValidationInfo(ctx, state);
        } else {
            // There should be no keys when reading sysm tables
            ValidationInfo.SetLoaded();
        }
    }

    bool TryReadCoveredFollower(TTransactionContext& txc, const TActorContext& ctx, TReadIteratorState& state) {
        CheckRequestAndInit(txc, ctx, /*buildDependencyKeys=*/false);
        if (Result->Record.HasStatus()) {
            return true;
        }
        if (state.VectorTopK && state.VectorTopK->CoveredFollowerSnapshot
                && Read(txc, ctx, state, /*coveredOnly=*/true)) {
            ++ExecuteCount;
            return true;
        }

        Reader.reset();
        BlockBuilder.reset();
        PrepareValidationInfo(ctx, state);
        return false;
    }

    void SendResult(const TActorContext& ctx) {
        if (ResultSent)
            return;
        ResultSent = true;

        auto it = Self->ReadIteratorsByLocalReadId.find(LocalReadId);
        if (it == Self->ReadIteratorsByLocalReadId.end()) {
            // the one who removed the iterator should have replied to user
            YDB_LOG_TRACE_CTX(ctx, "Read iterator has been invalidated before TReadOperation::SendResult()",
                {"tabletId", Self->TabletID()},
                {"iterator", LocalReadId});
            return;
        }

        auto& state = *it->second;
        auto* request = state.Request;

        if (!Result) {
            YDB_LOG_DEBUG_CTX(ctx, "Read iterator TReadOperation::Execute() finished without Result, aborting",
                {"tabletId", Self->TabletID()},
                {"iterator", state.ReadId});
            Result = MakeEvReadResult(ctx.SelfID.NodeId());
            SetStatusError(Result->Record, Ydb::StatusIds::ABORTED, TStringBuilder()
                << "Iterator aborted"
                << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
            Result->Record.SetReadId(state.ReadId.ReadId);
            Self->SendImmediateReadResult(state.ReadId.Sender, Result.release(), 0, state.SessionId, request->ReadSpan.GetTraceId());

            request->ReadSpan.EndError("Iterator aborted");
            Self->DeleteReadIterator(it);
            return;
        }

        if (!Result->Record.HasStatus() && ((Reader && Reader->HadInconsistentResult()) || state.LockInconsistent)) {
            SetStatusError(Result->Record, Ydb::StatusIds::ABORTED, TStringBuilder()
                << "Read conflict with concurrent transaction"
                << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
        }

        // error happened and status set
        auto& record = Result->Record;
        if (record.HasStatus()) {
            record.SetReadId(state.ReadId.ReadId);
            record.SetSeqNo(state.SeqNo + 1);
            YDB_LOG_DEBUG_CTX(ctx, "Read iterator TReadOperation::Execute() finished with error, aborting",
                {"tabletId", Self->TabletID()},
                {"iterator", state.ReadId},
                {"record", record.DebugString()});
            Self->SendImmediateReadResult(state.ReadId.Sender, Result.release(), 0, state.SessionId, request->ReadSpan.GetTraceId());

            request->ReadSpan.EndError("Finished with error");
            Self->DeleteReadIterator(it);
            return;
        }

        Y_ASSERT(Reader);
        Y_ASSERT(BlockBuilder);

        YDB_LOG_TRACE_CTX(ctx, "Read iterator sends",
            {"tabletId", Self->TabletID()},
            {"iterator", state.ReadId},
            {"rowCount", Reader->GetRowsRead()},
            {"bytes", Reader->GetBytesRead()},
            {"quotaRowsLeft", (state.Quota.Rows - Reader->GetRowsRead())},
            {"quotaBytesLeft", (state.Quota.Bytes - Reader->GetBytesRead())},
            {"hasUnreadQueries", Reader->HasUnreadQueries()},
            {"totalQueries", Reader->GetQueriesCount()},
            {"firstUnprocessed", state.FirstUnprocessedQuery});

        // Note: we only send useful non-empty results
        if (!Reader->FillResult(*Result, state)) {
            ResultSent = false;
            return;
        }

        if (!gSkipReadIteratorResultFailPoint.Check(Self->TabletID())) {
            LWTRACK(ReadSendResult, state.Request->Orbit);
            Self->SendImmediateReadResult(state.ReadId.Sender, Result.release(), 0, state.SessionId, request->ReadSpan.GetTraceId());
        }
    }

    void Complete(const TActorContext& ctx) override {
        auto it = Self->ReadIteratorsByLocalReadId.find(LocalReadId);
        if (it == Self->ReadIteratorsByLocalReadId.end()) {
            // the one who removed the iterator should have reply to user
            YDB_LOG_DEBUG_CTX(ctx, "Read iterator has been invalidated before TReadOperation::Complete()",
                {"tabletId", Self->TabletID()},
                {"iterator", LocalReadId});
            return;
        }
        auto& state = *it->second;
        auto* request = state.Request;

        YDB_LOG_TRACE_CTX(ctx, "Complete read after executions",
            {"tabletId", Self->TabletID()},
            {"iterator", state.ReadId},
            {"executeCount", ExecuteCount});

        SendResult(ctx);

        it = Self->ReadIteratorsByLocalReadId.find(LocalReadId);
        if (it == Self->ReadIteratorsByLocalReadId.end()) {
            // We sent an error and deleted iterator
            return;
        }

        // Note that we save the state only when there are unread queries
        if (Reader->HasUnreadQueries()) {
            Reader->UpdateState(state, ResultSent);
            if (!state.IsExhausted()) {
                state.ReadContinuePending = true;
                ctx.Send(
                    Self->SelfId(),
                    new TEvDataShard::TEvReadContinue(LocalReadId));
            } else {
                Self->IncCounter(COUNTER_READ_ITERATORS_EXHAUSTED_COUNT);
                YDB_LOG_DEBUG_CTX(ctx, "Read iterator exhausted",
                    {"tabletId", Self->TabletID()},
                    {"iterator", state.ReadId});
            }
        } else {
            YDB_LOG_TRACE_CTX(ctx, "Read iterator finished in read",
                {"tabletId", Self->TabletID()},
                {"iterator", state.ReadId});

            request->ReadSpan.EndOk();
            Self->DeleteReadIterator(it);
        }
    }

private:
    // return semantics is like in Execute()
    bool Read(TTransactionContext& txc, const TActorContext& ctx, TReadIteratorState& state, bool coveredOnly = false) {
        const auto& tableId = state.PathId.LocalPathId;
        if (state.PathId.OwnerId == Self->GetPathOwnerId()) {
            auto it = Self->TableInfos.find(tableId);
            if (it == Self->TableInfos.end()) {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::NOT_FOUND,
                    TStringBuilder() << "Unknown table id: " << state.PathId.LocalPathId
                        << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                return true;
            }
            auto userTableInfo = it->second;
            TableInfo = TShortTableInfo(userTableInfo, state.Request->Record.HasVectorTopK());
            auto currentSchemaVersion = TableInfo.SchemaVersion;
            if (state.SchemaVersion != currentSchemaVersion) {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::SCHEME_ERROR,
                    TStringBuilder() << "Schema changed, current " << currentSchemaVersion
                        << ", requested table schemaversion " << state.SchemaVersion
                        << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                return true;
            }

            userTableInfo->Stats.AccessTime = TAppData::TimeProvider->Now();
        } else {
            auto schema = txc.DB.GetRowScheme(state.PathId.LocalPathId);
            if (!schema) {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::NOT_FOUND,
                    TStringBuilder() << "Failed to get scheme for table local id: "
                        << state.PathId.LocalPathId
                        << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                return true;
            }
            TableInfo = TShortTableInfo(state.PathId.LocalPathId, *schema);
        }

        if (!state.ReadVersion.IsMax()) {
            bool snapshotFound = false;
            if (!state.IsHeadRead) {
                ui64 ownerId = state.PathId.OwnerId;
                TSnapshotKey snapshotKey(
                    ownerId,
                    tableId,
                    state.ReadVersion.Step,
                    state.ReadVersion.TxId);

                if (Self->GetSnapshotManager().FindAvailable(snapshotKey)) {
                    snapshotFound = true;
                }
            }

            if (!snapshotFound) {
                bool isMvccReadable = Self->GetSnapshotManager().IsSnapshotReadable(txc.DB,
                    TTableId(state.PathId), state.ReadVersion, state.SnapshotAcquired);
                if (!isMvccReadable) {
                    SetStatusError(
                        Result->Record,
                        Ydb::StatusIds::PRECONDITION_FAILED,
                        TStringBuilder() << "Table id " << tableId << " lost snapshot at "
                            << state.ReadVersion << " shard " << Self->TabletID()
                            << " with lowWatermark " << Self->GetSnapshotManager().GetLowWatermark()
                            << (Self->IsFollower() ? " RO replica" : "")
                            << " (node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                    return true;
                }
            }
        }

        {
            TString error;
            BlockBuilder = CreateBlockBuilder(state, TableInfo, error);
            if (!BlockBuilder) {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::BAD_REQUEST,
                    error);
                return true;
            }
        }

        Y_ASSERT(Result);

        Reader.reset(new TReader(
            state,
            *BlockBuilder,
            TableInfo,
            AppData()->MonotonicTimeProvider->Now(),
            Self));

        return coveredOnly ? Reader->ReadCoveredFollowerRange(txc) : Reader->Read(txc);
    }

    void PrepareValidationInfo(const TActorContext&, const TReadIteratorState& state) {
        TTableId tableId(state.PathId.OwnerId, state.PathId.LocalPathId, state.SchemaVersion);

        TVector<NScheme::TTypeInfo> keyTypes;

        TVector<TKeyDesc::TColumnOp> columnOps;
        columnOps.reserve(TableInfo.Columns.size());
        for (const auto& it: TableInfo.Columns) {
            const auto& column = it.second;
            TKeyDesc::TColumnOp op;
            op.Column = it.first;
            op.Operation = TKeyDesc::EColumnOperation::Read;
            op.ExpectedType = column.Type;
            columnOps.emplace_back(std::move(op));
        }

        if (!state.Request->Keys.empty()) {
            for (size_t i = 0; i < state.Request->Keys.size(); ++i) {
                THolder<TKeyDesc> desc;
                const auto& key = state.Request->Keys[i];
                if (key.GetCells().size() != TableInfo.KeyColumnCount) {
                    // key prefix, treat it as range [prefix, 0, 0] - [prefix, +inf, +inf]
                    TTableRange range(
                        state.Keys[i].GetCells(),
                        true,
                        key.GetCells(),
                        true);

                    desc = MakeHolder<TKeyDesc>(
                        tableId,
                        range,
                        TKeyDesc::ERowOperation::Read,
                        TableInfo.KeyColumnTypes,
                        columnOps,
                        state.Quota.Rows,
                        state.Quota.Bytes,
                        state.Reverse);
                } else {
                    desc = MakeHolder<TKeyDesc>(
                        tableId,
                        TTableRange(key.GetCells()),
                        TKeyDesc::ERowOperation::Read,
                        TableInfo.KeyColumnTypes,
                        columnOps,
                        state.Quota.Rows,
                        state.Quota.Bytes,
                        state.Reverse);
                }

                ValidationInfo.Keys.emplace_back(
                    NMiniKQL::IEngineFlat::TValidatedKey(
                        std::move(desc),
                        /* isWrite */ false));
                ++ValidationInfo.ReadsCount;
            }
        } else {
            // since no keys, then we must have ranges (has been checked initially)
            for (size_t i = 0; i < state.Request->Ranges.size(); ++i) {
                TTableRange range = state.Request->Ranges[i].ToTableRange();

                auto desc = MakeHolder<TKeyDesc>(
                    tableId,
                    range,
                    TKeyDesc::ERowOperation::Read,
                    TableInfo.KeyColumnTypes,
                    columnOps,
                    state.Quota.Rows,
                    state.Quota.Bytes,
                    state.Reverse);

                ValidationInfo.Keys.emplace_back(
                    NMiniKQL::IEngineFlat::TValidatedKey(
                        std::move(desc),
                        /* isWrite */ false));
                ++ValidationInfo.ReadsCount;
            }
        }

        ValidationInfo.SetLoaded();
    }

    // Handle deferred lock break detection: determine victim, log TLI events, and
    // pass breaker info to SessionActor via the result proto.
    void HandleDeferredLockBreak(TReadIteratorState& state, TSysLocks& sysLocks, const TActorContext& ctx) {
        // Check if lock was already broken before we call BreakSetLocks
        bool lockWasAlreadyBroken = false;
        ui64 storedBreakerSpanId = 0;
        ui32 storedBreakerNodeId = 0;
        TLockInfo::TPtr rawLockPtr;

        if (state.LockId) {
            rawLockPtr = sysLocks.GetRawLock(state.LockId);
            if (rawLockPtr) {
                lockWasAlreadyBroken = rawLockPtr->IsBroken();
                storedBreakerSpanId = rawLockPtr->GetBreakerQuerySpanId();
                storedBreakerNodeId = rawLockPtr->GetBreakerNodeId();
            }
        }

        sysLocks.BreakSetLocks();

        // Determine victim query trace ID:
        // - If lock was already broken (e.g., breaker wrote to same key), use the original victim
        // - If lock wasn't broken before (deferred scenario), use current query as victim
        TMaybe<ui64> victimQuerySpanId;
        if (lockWasAlreadyBroken) {
            victimQuerySpanId = state.LockId ? sysLocks.GetVictimQuerySpanIdForLock(state.LockId) : Nothing();
        } else {
            victimQuerySpanId = state.QuerySpanId
                ? TMaybe<ui64>(state.QuerySpanId)
                : (state.LockId ? sysLocks.GetVictimQuerySpanIdForLock(state.LockId) : Nothing());

            // Update the lock's VictimQuerySpanId so SessionActor receives the correct victim info
            if (state.LockId && state.QuerySpanId) {
                if (auto rawLock = sysLocks.GetRawLock(state.LockId)) {
                    rawLock->SetVictimQuerySpanId(state.QuerySpanId);
                }
            }
        }

        NDataIntegrity::LogVictimDetected(ctx, Self->TabletID(),
            "Read transaction was a victim of broken locks",
            victimQuerySpanId);

        // In deferred lock scenarios, emit breaker logs and pass info to SessionActor
        if (victimQuerySpanId) {
            Result->Record.SetDeferredVictimQuerySpanId(*victimQuerySpanId);

            TVector<ui64> victimIds = {*victimQuerySpanId};
            bool foundBreaker = false;

            if (storedBreakerSpanId) {
                NDataIntegrity::LogLocksBroken(ctx, Self->TabletID(),
                    "Write transaction broke other locks (deferred)",
                    {},
                    TMaybe<ui64>(storedBreakerSpanId),
                    victimIds);
                Result->Record.AddDeferredBreakerQuerySpanIds(storedBreakerSpanId);
                Result->Record.AddDeferredBreakerNodeIds(storedBreakerNodeId);
                foundBreaker = true;
            }

            if (!foundBreaker) {
                auto breakerInfos = Self->FindBreakerInfoForTli(state.ReadVersion);
                for (const auto& info : breakerInfos) {
                    if (rawLockPtr) {
                        rawLockPtr->SetBreakerInfo(info.QuerySpanId, info.SenderNodeId);
                    }
                    NDataIntegrity::LogLocksBroken(ctx, Self->TabletID(),
                        "Write transaction broke other locks (deferred)",
                        {},
                        TMaybe<ui64>(info.QuerySpanId),
                        victimIds);
                    Result->Record.AddDeferredBreakerQuerySpanIds(info.QuerySpanId);
                    Result->Record.AddDeferredBreakerNodeIds(info.SenderNodeId);
                }
            }

            if (rawLockPtr) {
                rawLockPtr->ConsumeBreakerInfo();
            }
        }
    }

    // Log TLI for a broken lock found by ApplyLocks or TTxReadContinue when
    // HandleDeferredLockBreak was not called (read was consistent, but lock was
    // broken by a concurrent write on different keys).
    void HandleBrokenLockTli(TReadIteratorState& state, TSysLocks& sysLocks,
                             const TSysTables::TLocksTable::TLock& lock, const TActorContext& ctx) {
        const TMaybe<ui64> victimQuerySpanId = ResolveVictimQuerySpanId(
            sysLocks.GetVictimQuerySpanIdForLock(lock.LockId),
            state.QuerySpanId);

        ui64 breakerQuerySpanId = 0;
        ui32 breakerNodeId = 0;
        auto rawLock = sysLocks.GetRawLock(lock.LockId);
        if (rawLock && rawLock->GetBreakerQuerySpanId() && !rawLock->IsBreakerConsumed()) {
            breakerQuerySpanId = rawLock->GetBreakerQuerySpanId();
            breakerNodeId = rawLock->GetBreakerNodeId();
        }

        EmitVictimAndDeferredBreakerTli(
            ctx,
            Self->TabletID(),
            Result->Record,
            victimQuerySpanId,
            breakerQuerySpanId,
            breakerNodeId);

        if (rawLock) {
            rawLock->ConsumeBreakerInfo();
        }
    }

    void AcquireLock(TReadIteratorState& state, const TActorContext& ctx) {
        auto& sysLocks = Self->SysLocksTable();

        TTableId tableId(state.PathId.OwnerId, state.PathId.LocalPathId, state.SchemaVersion);

        bool handledDeferredBreak = false;

        switch (state.LockMode) {
        case NKikimrDataEvents::OPTIMISTIC:
            if (!state.Request->Keys.empty()) {
                for (size_t i = 0; i < state.Request->Keys.size(); ++i) {
                    const auto& key = state.Request->Keys[i];
                    if (key.GetCells().size() != TableInfo.KeyColumnCount) {
                        // key prefix, treat it as range [prefix, 0, 0] - [prefix, +inf, +inf]
                        TTableRange lockRange(
                            state.Keys[i].GetCells(),
                            true,
                            key.GetCells(),
                            true);
                        sysLocks.SetLock(tableId, lockRange);
                    } else {
                        sysLocks.SetLock(tableId, key.GetCells());
                    }
                }
            } else {
                // no keys, so we must have ranges (has been checked initially)
                for (size_t i = 0; i < state.Request->Ranges.size(); ++i) {
                    auto range = state.Request->Ranges[i].ToTableRange();
                    sysLocks.SetLock(tableId, range);
                }
            }

            if (Reader->HadInvisibleRowSkips() || Reader->HadInconsistentResult()) {
                HandleDeferredLockBreak(state, sysLocks, ctx);
                handledDeferredBreak = true;
            }

            break;

        case NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION:
        case NKikimrDataEvents::PESSIMISTIC_NONE:
            if (Reader->HadInconsistentResult()) {
                HandleDeferredLockBreak(state, sysLocks, ctx);
                handledDeferredBreak = true;
            }

            break;

        default:
            // Other cases are unsupported and rejected during initialization
            break;
        }

        auto [locks, _] = sysLocks.ApplyLocks();

        for (auto& lock : locks) {
            NKikimrDataEvents::TLock* addLock;
            if (lock.IsError()) {
                addLock = Result->Record.AddBrokenTxLocks();

                if (!handledDeferredBreak) {
                    HandleBrokenLockTli(state, sysLocks, lock, ctx);
                }
            } else {
                addLock = Result->Record.AddTxLocks();
            }

            addLock->SetLockId(lock.LockId);
            addLock->SetDataShard(lock.DataShard);
            addLock->SetCreatedOn(lock.CreatedOn);
            addLock->SetGeneration(lock.Generation);
            addLock->SetCounter(lock.Counter);
            addLock->SetSchemeShard(lock.SchemeShard);
            addLock->SetPathId(lock.PathId);
            if (lock.HasWrites) {
                addLock->SetHasWrites(true);
            }

            YDB_LOG_DEBUG_CTX(ctx, "Acquired lock",
                {"tabletId", Self->TabletID()},
                {"lock", lock.LockId},
                {"counter", lock.Counter},
                {"pathId", state.PathId});
        }
    }
};

class TDataShard::TTxReadViaPipeline : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
    ui64 LocalReadId;

    // When we need to reply with an error
    std::unique_ptr<TEvDataShard::TEvReadResult> Reply;

    TOperation::TPtr Op;
    TVector<EExecutionUnitKind> CompleteList;
    bool KeyedOperation = false;
    bool WaitComplete = false;

public:
    TTxReadViaPipeline(TDataShard* ds, ui64 localReadId, NWilson::TTraceId &&traceId)
        : TBase(ds, std::move(traceId))
        , LocalReadId(localReadId)
    {}

    TTxType GetTxType() const override { return TXTYPE_READ; }
    bool IsKeyedOperation() const override { return KeyedOperation; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_TRACE_CTX(ctx, "TTxReadViaPipeline execute",
            {"tabletId", Self->TabletID()},
            {"followerId", Self->FollowerId()});

        auto readIt = Self->ReadIteratorsByLocalReadId.find(LocalReadId);
        if (readIt == Self->ReadIteratorsByLocalReadId.end() && !Op) {
            // iterator aborted before we could start operation
            return true;
        }

        // If tablet is in follower mode then we should sync scheme
        // before we build and check operation.
        if (Self->IsFollower()) {
            NKikimrTxDataShard::TError::EKind status = NKikimrTxDataShard::TError::OK;
            TString errMessage;

            if (!Self->SyncSchemeOnFollower(txc, ctx, status, errMessage)) {
                return false;
            }

            if (status != NKikimrTxDataShard::TError::OK) {
                Y_DEBUG_ABORT_UNLESS(!Op);
                if (Y_UNLIKELY(readIt == Self->ReadIteratorsByLocalReadId.end())) {
                    // iterator already aborted
                    return true;
                }
                auto& state = *readIt->second;
                state.EnqueuedLocalTxId = 0;
                ReplyError(
                    Ydb::StatusIds::INTERNAL_ERROR,
                    TStringBuilder() << "Failed to sync follower: " << errMessage
                        << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")",
                    ctx.SelfID.NodeId(),
                    state);
                return true;
            }
        }

        if (!Op) {
            // We must perform some initialization in transaction (e.g. after a follower sync), but before the operation is built
            Y_ENSURE(readIt != Self->ReadIteratorsByLocalReadId.end());
            auto& state = *readIt->second;
            auto* request = state.Request;
            const auto& record = request->Record;

            Y_ENSURE(state.State == TReadIteratorState::EState::Init);
            state.EnqueuedLocalTxId = 0;
            state.ReadContinuePending = false;

            // Wait before building the operation or registering dependencies.
            // This is admission only: no quota/CPU slot is held while queued or
            // waiting for pages, dependencies or commit. Once admitted, the first
            // operation accounts every read attempt without further quota waits.
            if (const auto& read = state.SchedulableRead) {
                if (!read->TryConsumeQuota(MaxTimePerIteration)) {
                    const auto delay = read->EstimateQuotaDelay(MaxTimePerIteration);
                    if (!delay) {
                        ReplyError(Ydb::StatusIds::PRECONDITION_FAILED, ZeroReadQuotaError(record), ctx.SelfID.NodeId(), state);
                        Reply->Record.SetSeqNo(state.SeqNo + 1);
                        return true;
                    }
                    state.ReadContinuePending = true;
                    ctx.Schedule(*delay,
                        new TEvDataShard::TEvReadContinue(LocalReadId));
                    return true;
                }
                read->ReturnQuota();
            }

            bool setUsingSnapshotFlag = false;

            // We assume that owner is schemeshard and it's a user table
            if (state.PathId.OwnerId != Self->TabletID()) {
                if (state.PathId.OwnerId != Self->GetPathOwnerId()) {
                    ReplyError(
                        Ydb::StatusIds::BAD_REQUEST,
                        TStringBuilder() << "Requesting ownerId: " << state.PathId.OwnerId
                            << ", tableId: " << state.PathId.LocalPathId
                            << ", from shard with owner: " << Self->GetPathOwnerId()
                            << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")",
                        ctx.SelfID.NodeId(),
                        state);
                    return true;
                }

                const auto tableId = state.PathId.LocalPathId;
                auto it = Self->TableInfos.find(tableId);
                if (it == Self->TableInfos.end()) {
                    ReplyError(
                        Ydb::StatusIds::NOT_FOUND,
                        TStringBuilder() << "Unknown table id: " << tableId
                            << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")",
                        ctx.SelfID.NodeId(),
                        state);
                    return true;
                }

                auto& userTableInfo = it->second;
                const bool readBackup = record.GetHints() & NKikimrTxDataShard::TEvRead::HINT_READ_BACKUP_COPY;
                if (readBackup != userTableInfo->IsBackup) {
                    if (readBackup) {
                        ReplyError(Ydb::StatusIds::PRECONDITION_FAILED, "Export checksum requires a private backup table",
                            ctx.SelfID.NodeId(), state);
                    } else {
                        ReplyError(
                            Ydb::StatusIds::BAD_REQUEST,
                            TStringBuilder() << "Can't read from a backup table"
                                << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")",
                            ctx.SelfID.NodeId(),
                            state);
                    }
                    return true;
                }

                // An immutable backup copy doesn't need pipeline dependencies
                setUsingSnapshotFlag = readBackup;

                if (state.IsHeadRead) {
                    // We want to try and choose a more specific non-repeatable snapshot
                    if (Self->IsFollower()) {
                        auto [followerEdge, followerRepeatable] = Self->GetSnapshotManager().GetFollowerReadEdge();
                        // Note: during transition follower edge may be unitialized or lag behind
                        // We assume we can use it when it's not before low watermark
                        auto maxRepeatable = !followerEdge || followerRepeatable ? followerEdge : followerEdge.Prev();
                        if (maxRepeatable >= Self->GetSnapshotManager().GetLowWatermark()) {
                            const bool useRepeatable = AppData()->FeatureFlags.GetEnableHnswIndex()
                                && record.HasVectorTopK() && !userTableInfo->HnswIndexes.empty();
                            state.ReadVersion = useRepeatable ? maxRepeatable : followerEdge;
                            state.IsHeadRead = !useRepeatable && !followerRepeatable;
                        }
                    } else {
                        state.ReadVersion = Self->GetMvccTxVersion(EMvccTxMode::ReadOnly);
                    }
                    if (!state.ReadVersion.IsMax()) {
                        YDB_LOG_TRACE_CTX(ctx, "Changed HEAD read",
                            {"tabletId", Self->TabletID()},
                            {"readMode", (state.IsHeadRead ? "non-repeatable" : "repeatable")},
                            {"readVersion", state.ReadVersion});
                    }
                } else {
                    bool snapshotFound = false;

                    const ui64 ownerId = state.PathId.OwnerId;
                    TSnapshotKey snapshotKey(
                        ownerId,
                        tableId,
                        state.ReadVersion.Step,
                        state.ReadVersion.TxId);

                    if (Self->GetSnapshotManager().FindAvailable(snapshotKey)) {
                        // TODO: do we need to acquire?
                        setUsingSnapshotFlag = true;
                        snapshotFound = true;
                    }

                    if (!snapshotFound) {
                        bool snapshotUnavailable = false;

                        if (!Self->GetSnapshotManager().IsSnapshotReadable(txc.DB,
                                TTableId(state.PathId), state.ReadVersion)
                            || state.ReadVersion.Step == Max<ui64>())
                        {
                            snapshotUnavailable = true;
                        }

                        if (Self->IsFollower()) {
                            auto [followerEdge, followerRepeatable] = Self->GetSnapshotManager().GetFollowerReadEdge();
                            auto maxRepeatable = !followerEdge || followerRepeatable ? followerEdge : followerEdge.Prev();
                            if (state.ReadVersion > maxRepeatable) {
                                snapshotUnavailable = true;
                            }
                        } else {
                            TRowVersion unreadableEdge = Self->Pipeline.GetUnreadableEdge();
                            if (state.ReadVersion >= unreadableEdge) {
                                LWTRACK(ReadWaitSnapshot, request->Orbit, state.ReadVersion.Step, state.ReadVersion.TxId);
                                Self->Pipeline.AddWaitingReadIterator(state.ReadVersion, std::move(state.Ev), ctx);
                                Self->DeleteReadIterator(readIt);
                                return true;
                            }
                        }

                        if (snapshotUnavailable) {
                            ReplyError(
                                Ydb::StatusIds::PRECONDITION_FAILED,
                                TStringBuilder() << "Table id " << tableId << " has no snapshot at "
                                    << state.ReadVersion << " shard " << Self->TabletID()
                                    << " with lowWatermark " << Self->GetSnapshotManager().GetLowWatermark()
                                    << (Self->IsFollower() ? " RO replica" : "")
                                    << " (node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")",
                                ctx.SelfID.NodeId(),
                                state);
                            return true;
                        }
                    }
                }
            } else {
                // Handle system table reads
                if (Self->IsFollower()) {
                    ReplyError(
                        Ydb::StatusIds::UNSUPPORTED,
                        TStringBuilder() << "Followers don't support system table reads"
                            << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")",
                        ctx.SelfID.NodeId(),
                        state);
                    return true;
                }
                if (!state.IsHeadRead) {
                    ReplyError(
                        Ydb::StatusIds::BAD_REQUEST,
                        TStringBuilder() << "Cannot read system table using snapshot " << state.ReadVersion
                            << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")",
                        ctx.SelfID.NodeId(),
                        state);
                    return true;
                }
                if (record.GetTableId().GetTableId() >= TDataShard::Schema::MinLocalTid) {
                    ReplyError(
                        Ydb::StatusIds::BAD_REQUEST,
                        TStringBuilder() << "Cannot read from user tables using system tables"
                            << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")",
                        ctx.SelfID.NodeId(),
                        state);
                    return true;
                }
                if (record.GetResultFormat() != NKikimrDataEvents::FORMAT_CELLVEC) {
                    ReplyError(
                        Ydb::StatusIds::UNSUPPORTED,
                        TStringBuilder() << "Unsupported result format "
                            << (int)record.GetResultFormat() << " when reading from system tables"
                            << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")",
                        ctx.SelfID.NodeId(),
                        state);
                    return true;
                }
                if (record.GetTableId().HasSchemaVersion()) {
                    ReplyError(
                        Ydb::StatusIds::BAD_REQUEST,
                        TStringBuilder() << "Cannot request system table at shard " << record.GetTableId().GetOwnerId()
                            << ", localTid: " << record.GetTableId().GetTableId()
                            << ", with schema: " << record.GetTableId().GetSchemaVersion()
                            << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")",
                        ctx.SelfID.NodeId(),
                        state);
                    return true;
                }

                // We don't want this read to interact with other operations
                setUsingSnapshotFlag = true;
            }

            if (state.PathId.OwnerId == Self->GetPathOwnerId() && !state.IsHeadRead && !Self->IsFollower()) {
                // Admission and local protection happen in the same transaction.
                // The iterator outlives its initial pipeline operation.
                state.SnapshotAcquired = Self->GetSnapshotManager().IsSnapshotRetentionEnabled();
            }

            auto* readOp = new TReadOperation(Self, ctx.Now(), state);
            Op = readOp;

            if (Self->IsFollower() && Self->State == TShardState::Readonly && !Self->SplitStarted
                    && AppData()->FeatureFlags.GetEnableHnswIndex() && record.HasVectorTopK()
                    && record.GetVectorTopK().GetOmitVectorPayload()
                    && record.GetResultFormat() == NKikimrDataEvents::FORMAT_CELLVEC
                    && !state.IsHeadRead && !record.HasSnapshot() && !record.GetLockTxId() && !state.SchedulableRead
                    && request->Keys.empty() && request->Ranges.size() == 1 && !record.GetReverse()
                    && !Self->Pipeline.HasCommittingOpsBelow(state.ReadVersion)
                    && !Self->VolatileTxManager.HasUnstableVolatileTxsAtSnapshot(state.ReadVersion)
                    && readOp->TryReadCoveredFollower(txc, ctx, state)) {
                // This repeatable follower read produced its complete result
                // without touching the table or observing open transactions.
                YDB_LOG_TRACE_CTX(ctx, "Complete covered follower read",
                    {"tabletId", Self->TabletID()}, {"readId", state.ReadId});
                KeyedOperation = true;
                readOp->Complete(ctx);
                Op = nullptr;
                return true;
            }

            Op->BuildExecutionPlan(false);
            Self->Pipeline.GetExecutionUnit(Op->GetCurrentUnit()).AddOperation(Op);

            if (!state.ReadVersion.IsMax()) {
                Op->SetMvccSnapshot(
                    TRowVersion(state.ReadVersion.Step, state.ReadVersion.TxId),
                    /* repeatable = */ state.IsHeadRead ? false : true);
            }
            if (setUsingSnapshotFlag) {
                Op->SetUsingSnapshotFlag();
            }

            Op->IncrementInProgress();
        }

        Y_ENSURE(Op && Op->IsInProgress() && !Op->GetExecutionPlan().empty());

        auto status = Self->Pipeline.RunExecutionPlan(Op, CompleteList, txc, ctx);
        KeyedOperation = Op->HasUserTableKeys();

        YDB_LOG_TRACE_CTX(ctx, "TTxReadViaPipeline Execute",
            {"txType", GetTxType()},
            {"status", status},
            {"tabletId", Self->TabletID()});

        switch (status) {
            case EExecutionStatus::Restart:
                return false;

            case EExecutionStatus::Reschedule:
                // Reschedule transaction as soon as possible
                if (!Op->IsExecutionPlanFinished()) {
                    Op->IncrementInProgress();
                    Self->ExecuteProgressTx(Op, ctx);
                }
                Op->DecrementInProgress();
                break;

            case EExecutionStatus::Executed:
            case EExecutionStatus::Continue:
                Op->DecrementInProgress();
                break;

            case EExecutionStatus::WaitComplete:
                WaitComplete = true;
                break;

            default:
                Y_ENSURE(false, "unexpected execution status " << status << " for operation "
                        << *Op << " " << Op->GetKind() << " at " << Self->TabletID());
        }

        if (WaitComplete || !CompleteList.empty()) {
            // Keep operation active until we run the complete list
        } else {
            // Release operation as it's no longer needed
            Op = nullptr;
        }

        return true;
    }

    void ReplyError(Ydb::StatusIds::StatusCode code, const TString& message, ui32 nodeId, TReadIteratorState& state) {
        Reply = MakeEvReadResult(nodeId);
        SetStatusError(Reply->Record, code, message);
        Reply->Record.SetReadId(state.ReadId.ReadId);

        state.Request->ReadSpan.EndError(message);
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_TRACE_CTX(ctx, "TTxReadViaPipeline Complete",
            {"txType", GetTxType()},
            {"tabletId", Self->TabletID()});

        if (Reply) {
            Y_ENSURE(!Op);
            auto it = Self->ReadIteratorsByLocalReadId.find(LocalReadId);
            if (it != Self->ReadIteratorsByLocalReadId.end()) {
                auto& state = *it->second;
                SendViaSession(state.SessionId, state.ReadId.Sender, Self->SelfId(), Reply.release());
                // ReadSpan is already ended in ReplyError.
                Self->DeleteReadIterator(it);
            }
            return;
        }

        if (!Op)
            return;

        Y_ENSURE(!Op->GetExecutionPlan().empty());
        if (!CompleteList.empty()) {
            Self->Pipeline.RunCompleteList(Op, CompleteList, ctx);
        }

        if (WaitComplete) {
            Op->DecrementInProgress();

            if (!Op->IsInProgress() && !Op->IsExecutionPlanFinished()) {
                Self->Pipeline.AddCandidateOp(Op);

                if (Self->Pipeline.CanRunAnotherOp()) {
                    Self->PlanQueue.Progress(ctx);
                }
            }
        }
    }
};

class TDataShard::TTxReadContinue : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
    const ui64 LocalReadId;

    std::unique_ptr<TEvDataShard::TEvReadResult> Result;
    std::unique_ptr<IBlockBuilder> BlockBuilder;
    TShortTableInfo TableInfo;
    std::unique_ptr<TReader> Reader;
    bool DelayedResult = false;
    bool KeyedOperation = false;

public:
    TTxReadContinue(TDataShard* ds, ui64 localReadId, NWilson::TTraceId &&traceId)
        : TBase(ds, std::move(traceId))
        , LocalReadId(localReadId)
    {}

    // note that intentionally the same as TEvRead
    TTxType GetTxType() const override { return TXTYPE_READ; }

    bool IsKeyedOperation() const override { return KeyedOperation; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        // note that we don't need to check shard state here:
        // 1. Since TTxReadContinue scheduled, shard was ready.
        // 2. If shards changes the state, it must cancel iterators and we will
        // not find our readId ReadIterators.
        //
        // One exception: There is a small window between the start of the split and
        // the iterator cancellation where we are removing locks (see TTxStartSplit)
        // In this case we don't execute the read as well to avoid spurious ABORTED errors.
        auto it = Self->ReadIteratorsByLocalReadId.find(LocalReadId);
        if (it == Self->ReadIteratorsByLocalReadId.end()) {
            // read has been aborted
            YDB_LOG_TRACE_CTX(ctx, "ReadContinue for iterator didn't find state",
                {"tabletId", Self->TabletID()},
                {"iterator", LocalReadId});
            return true;
        }

        if (Self->SplitStarted) {
            LOG_TRACE_S(ctx, NKikimrServices::TX_DATASHARD,
                Self->TabletID() << " ReadContinue for iterator# " << LocalReadId
                << " is going to be cancelled soon due to split, skipping");
            return true;
        }

        auto& state = *it->second;

        // Same as in TReadOperation: reads of system tables have no keys
        KeyedOperation = state.PathId.OwnerId != Self->TabletID();

        if (state.IsExhausted()) {
            // iterator quota reduced and exhausted while ReadContinue was inflight
            YDB_LOG_TRACE_CTX(ctx, "ReadContinue for iterator, quota exhausted while rescheduling",
                {"tabletId", Self->TabletID()},
                {"iterator", state.ReadId});
            state.ReadContinuePending = false;
            Result.reset();
            return true;
        }

        Result = MakeEvReadResult(ctx.SelfID.NodeId());

        if (Self->IsFollower()) {
            NKikimrTxDataShard::TError::EKind status = NKikimrTxDataShard::TError::OK;
            TString errMessage;

            if (!Self->SyncSchemeOnFollower(txc, ctx, status, errMessage)) {
                return false;
            }

            if (status != NKikimrTxDataShard::TError::OK) {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::INTERNAL_ERROR,
                    TStringBuilder() << "Failed to sync follower: " << errMessage
                        << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                SendResult(ctx);
                return true;
            }
        }

        YDB_LOG_TRACE_CTX(ctx, "ReadContinue for iterator",
            {"tabletId", Self->TabletID()},
            {"iterator", state.ReadId},
            {"firstUnprocessedQuery", state.FirstUnprocessedQuery});

        const auto& tableId = state.PathId.LocalPathId;
        if (state.PathId.OwnerId == Self->GetPathOwnerId()) {
            auto it = Self->TableInfos.find(tableId);
            if (it == Self->TableInfos.end()) {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::NOT_FOUND,
                    TStringBuilder() << "Unknown table id: " << state.PathId.LocalPathId
                        << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                SendResult(ctx);
                return true;
            }
            auto userTableInfo = it->second;
            TableInfo = TShortTableInfo(userTableInfo, state.Request->Record.HasVectorTopK());
            auto currentSchemaVersion = TableInfo.SchemaVersion;
            if (state.SchemaVersion != currentSchemaVersion) {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::SCHEME_ERROR,
                    TStringBuilder() << "Schema changed, current " << currentSchemaVersion
                        << ", requested table schemaversion " << state.SchemaVersion
                        << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                SendResult(ctx);
                return true;
            }

            userTableInfo->Stats.AccessTime = TAppData::TimeProvider->Now();
        } else {
            auto schema = txc.DB.GetRowScheme(state.PathId.LocalPathId);
            if (!schema) {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::NOT_FOUND,
                    TStringBuilder() << "Failed to get scheme for table local id: "
                        << state.PathId.LocalPathId
                        << " (shard# " << Self->TabletID() << " node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                SendResult(ctx);
                return true;
            }
            TableInfo = TShortTableInfo(state.PathId.LocalPathId, *schema);
        }

        if (!state.ReadVersion.IsMax()) {
            bool snapshotFound = false;
            if (!state.IsHeadRead) {
                ui64 ownerId = state.PathId.OwnerId;
                TSnapshotKey snapshotKey(
                    ownerId,
                    tableId,
                    state.ReadVersion.Step,
                    state.ReadVersion.TxId);

                if (Self->GetSnapshotManager().FindAvailable(snapshotKey)) {
                    snapshotFound = true;
                }
            }

            if (!snapshotFound) {
                bool isMvccReadable = Self->GetSnapshotManager().IsSnapshotReadable(txc.DB,
                    TTableId(state.PathId), state.ReadVersion, state.SnapshotAcquired);
                if (!isMvccReadable) {
                    SetStatusError(
                        Result->Record,
                        Ydb::StatusIds::PRECONDITION_FAILED,
                        TStringBuilder() << "Table id " << tableId << " lost snapshot at "
                            << state.ReadVersion << " shard " << Self->TabletID()
                            << " with lowWatermark " << Self->GetSnapshotManager().GetLowWatermark()
                            << (Self->IsFollower() ? " RO replica" : "")
                            << " (node# " << ctx.SelfID.NodeId() << " state# " << DatashardStateName(Self->State) << ")");
                    SendResult(ctx);
                    return true;
                }
            }
        }

        {
            TString error;
            BlockBuilder = CreateBlockBuilder(state, TableInfo, error);
            if (!BlockBuilder) {
                SetStatusError(
                    Result->Record,
                    Ydb::StatusIds::BAD_REQUEST,
                    error);
                SendResult(ctx);
                return true;
            }
        }

        Y_ASSERT(Result);

        YDB_LOG_TRACE_CTX(ctx, "ReadContinue",
            {"tabletId", Self->TabletID()},
            {"iterator", state.ReadId},
            {"firstUnprocessedQuery", state.FirstUnprocessedQuery});

        TDataShardLocksDb locksDb(*Self, txc);
        TSetupSysLocks guardLocks(state.LockId, state.LockNodeId, state.QuerySpanId, *Self, &locksDb);

        Reader = std::make_unique<TReader>(
            state,
            *BlockBuilder,
            TableInfo,
            AppData()->MonotonicTimeProvider->Now(),
            Self);

        LWTRACK(ReadExecute, state.Request->Orbit);

        // Try to consume schedulable read quota before reading
        const auto& schedulableRead = state.SchedulableRead;
        if (schedulableRead) {
            if (!schedulableRead->TryConsumeQuota(MaxTimePerIteration)) {
                const auto delay = schedulableRead->EstimateQuotaDelay(MaxTimePerIteration);
                if (!delay) {
                    SetStatusError(Result->Record, Ydb::StatusIds::PRECONDITION_FAILED, ZeroReadQuotaError(state.Request->Record));
                    SendResult(ctx);
                    return true;
                }
                // KQP read quota exhausted, reschedule with delay.
                // Keep ReadContinuePending=true so that ReadAck doesn't schedule a duplicate TEvReadContinue while we wait.
                state.ReadContinuePending = true;
                Reader.reset();
                Result.reset();
                ctx.Schedule(
                    *delay,
                    new TEvDataShard::TEvReadContinue(LocalReadId));
                return true;
            }
        }

        if (state.Sampling) {
            state.SamplingStats.SetExecutions(state.SamplingStats.GetExecutions() + 1);
        }

        if (Reader->Read(txc)) {
            // Call before sending result, because `schedulableRead` gets deleted
            if (schedulableRead) {
                Reader->UpdateCycles();
                schedulableRead->ReturnQuota(Reader->ElapsedCycles());
            }

            // Retry later when dependencies are resolved
            if (!Reader->GetVolatileReadDependencies().empty()) {
                state.ReadContinuePending = true;
                Self->WaitVolatileDependenciesThenSend(
                    Reader->GetVolatileReadDependencies(),
                    Self->SelfId(),
                    std::make_unique<TEvDataShard::TEvReadContinue>(LocalReadId));
                return true;
            }

            ApplyLocks(ctx);

            if (txc.DB.HasChanges() ||
                Reader->NeedVolatileWaitForCommit() ||
                Self->Pipeline.HasCommittingOpsBelow(state.ReadVersion) ||
                Self->GetVolatileTxManager().HasUnstableVolatileTxsAtSnapshot(state.ReadVersion))
            {
                DelayedResult = true;
            } else {
                SendResult(ctx);
            }
            return true;
        }

        if (schedulableRead) {
            Reader->UpdateCycles();
            schedulableRead->ReturnQuota(Reader->ElapsedCycles());
        }
        return false;
    }

    void Complete(const TActorContext& ctx) override {
        if (DelayedResult) {
            if (!Self->ReadIteratorsByLocalReadId.contains(LocalReadId)) {
                // the one who removed the iterator should have replied to the user
                YDB_LOG_DEBUG_CTX(ctx, "Read iterator has been invalidated before TTxReadContinue::Complete()",
                    {"tabletId", Self->TabletID()},
                    {"iterator", LocalReadId});
                return;
            }
            SendResult(ctx);
        }
    }

    bool MustBreakLock(TReadIteratorState& state) const {
        switch (state.LockMode) {
        case NKikimrDataEvents::OPTIMISTIC:
            return Reader->HadInvisibleRowSkips() || Reader->HadInconsistentResult();

        case NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION:
        case NKikimrDataEvents::PESSIMISTIC_NONE:
            return Reader->HadInconsistentResult();

        default:
            return false;
        }
    }

    void ApplyLocks(const TActorContext& ctx) {
        auto it = Self->ReadIteratorsByLocalReadId.find(LocalReadId);
        Y_ENSURE(it != Self->ReadIteratorsByLocalReadId.end());
        auto& state = *it->second;

        if (!Result) {
            return;
        }

        auto& record = Result->Record;
        if (record.HasStatus()) {
            return;
        }

        Y_ASSERT(Reader);

        if (state.Lock) {
            auto& sysLocks = Self->SysLocksTable();

            bool isBroken = state.Lock->IsBroken();
            if (!isBroken && MustBreakLock(state)) {
                sysLocks.BreakLock(state.Lock->GetLockId());
                sysLocks.ApplyLocks();
                Y_ENSURE(state.Lock->IsBroken());
                isBroken = true;
            }

            if (isBroken) {
                NKikimrDataEvents::TLock *addLock = record.AddBrokenTxLocks();
                addLock->SetLockId(state.Lock->GetLockId());
                addLock->SetDataShard(Self->TabletID());
                addLock->SetGeneration(state.Lock->GetGeneration());
                addLock->SetCounter(state.Lock->GetCounter(state.ReadVersion));
                addLock->SetSchemeShard(state.PathId.OwnerId);
                addLock->SetPathId(state.PathId.LocalPathId);

                YDB_LOG_DEBUG_CTX(ctx, "Read iterator TTxReadContinue::Execute() found broken",
                    {"tabletId", Self->TabletID()},
                    {"iterator", state.ReadId},
                    {"lock", state.Lock->GetLockId()});

                // Emit TLI for victim and breaker.
                const TMaybe<ui64> victimQuerySpanId = ResolveVictimQuerySpanId(
                    state.Lock->GetVictimQuerySpanId()
                        ? TMaybe<ui64>(state.Lock->GetVictimQuerySpanId())
                        : Nothing(),
                    state.QuerySpanId);
                const ui64 breakerQuerySpanId = !state.Lock->IsBreakerConsumed()
                    ? state.Lock->GetBreakerQuerySpanId()
                    : 0;
                const ui32 breakerNodeId = breakerQuerySpanId ? state.Lock->GetBreakerNodeId() : 0;

                EmitVictimAndDeferredBreakerTli(
                    ctx,
                    Self->TabletID(),
                    Result->Record,
                    victimQuerySpanId,
                    breakerQuerySpanId,
                    breakerNodeId);
                state.Lock->ConsumeBreakerInfo();

                // A broken write lock means we are reading inconsistent results and must abort
                if (state.Lock->IsWriteLock()) {
                    SetStatusError(record, Ydb::StatusIds::ABORTED, "Read conflict with concurrent transaction");
                    return;
                }

                state.Lock = nullptr;
            } else {
                // Lock valid, apply conflict changes
                auto [locks, _] = sysLocks.ApplyLocks();
                Y_ENSURE(locks.empty(), "ApplyLocks acquired unexpected locks");
            }
        }
    }

    void SendResult(const TActorContext& ctx) {
        auto it = Self->ReadIteratorsByLocalReadId.find(LocalReadId);
        Y_ENSURE(it != Self->ReadIteratorsByLocalReadId.end());
        auto& state = *it->second;

        state.ReadContinuePending = false;

        if (!Result) {
            YDB_LOG_DEBUG_CTX(ctx, "Read iterator TTxReadContinue::Execute() finished without Result, aborting",
                {"tabletId", Self->TabletID()},
                {"iterator", state.ReadId});

            Result = MakeEvReadResult(ctx.SelfID.NodeId());
            SetStatusError(Result->Record, Ydb::StatusIds::ABORTED, "Iterator aborted");
            Result->Record.SetReadId(state.ReadId.ReadId);
            Self->SendImmediateReadResult(state.ReadId.Sender, Result.release(), 0, state.SessionId, state.Request->ReadSpan.GetTraceId());

            state.Request->ReadSpan.EndError("Iterator aborted");
            Self->DeleteReadIterator(it);
            return;
        }

        // error happened and status set
        auto& record = Result->Record;
        if (record.HasStatus()) {
            record.SetSeqNo(state.SeqNo + 1);
            record.SetReadId(state.ReadId.ReadId);
            YDB_LOG_DEBUG_CTX(ctx, "Read iterator TTxReadContinue::Execute() finished with error, aborting",
                {"tabletId", Self->TabletID()},
                {"iterator", state.ReadId},
                {"record", record.DebugString()});
            Self->SendImmediateReadResult(state.ReadId.Sender, Result.release(), 0, state.SessionId, state.Request->ReadSpan.GetTraceId());

            state.Request->ReadSpan.EndError("Finished with error");
            Self->DeleteReadIterator(it);
            return;
        }

        Y_ASSERT(Reader);
        Y_ASSERT(BlockBuilder);

        YDB_LOG_TRACE_CTX(ctx, "ReadContinue iterator",
            {"tabletId", Self->TabletID()},
            {"iterator", state.ReadId},
            {"rowCount", Reader->GetRowsRead()},
            {"bytes", Reader->GetBytesRead()},
            {"quotaRowsLeft", (state.Quota.Rows - Reader->GetRowsRead())},
            {"quotaBytesLeft", (state.Quota.Bytes - Reader->GetBytesRead())},
            {"hasUnreadQueries", Reader->HasUnreadQueries()},
            {"totalQueries", Reader->GetQueriesCount()},
            {"firstUnprocessed", state.FirstUnprocessedQuery});

        // Note: we only send useful non-empty results
        bool useful = Reader->FillResult(*Result, state);
        if (useful) {
            LWTRACK(ReadSendResult, state.Request->Orbit);
            Self->SendImmediateReadResult(state.ReadId.Sender, Result.release(), 0, state.SessionId, state.Request->ReadSpan.GetTraceId());
        }

        if (Reader->HasUnreadQueries()) {
            bool wasExhausted = state.IsExhausted();
            Reader->UpdateState(state, useful);
            if (!state.IsExhausted()) {
                state.ReadContinuePending = true;

                ctx.Send(
                    Self->SelfId(),
                    new TEvDataShard::TEvReadContinue(LocalReadId));
            } else if (!wasExhausted) {
                Self->IncCounter(COUNTER_READ_ITERATORS_EXHAUSTED_COUNT);
                YDB_LOG_DEBUG_CTX(ctx, "Read iterator exhausted",
                    {"tabletId", Self->TabletID()},
                    {"iterator", state.ReadId});
            }
        } else {
            YDB_LOG_DEBUG_CTX(ctx, "Read iterator finished in ReadContinue",
                {"tabletId", Self->TabletID()},
                {"iterator", state.ReadId});

            state.Request->ReadSpan.EndOk();
            Self->DeleteReadIterator(it);
        }
    }
};

void TDataShard::Handle(TEvDataShard::TEvRead::TPtr& ev, const TActorContext& ctx) {
    // Note that we mutate this request below
    auto* request = ev->Get();

    if (ev->TraceId && !request->ReadSpan) {
        request->ReadSpan = NWilson::TSpan(TWilsonTablet::TabletTopLevel, std::move(ev->TraceId), "Datashard.Read", NWilson::EFlags::AUTO_END);
        if (request->ReadSpan) {
            request->ReadSpan.Attribute("Shard", std::to_string(TabletID()));
        }
        // Reparent other event-based spans to the read span
        ev->TraceId = request->ReadSpan.GetTraceId();
    }

    const auto& record = request->Record;
    if (Y_UNLIKELY(!record.HasReadId())) {
        TString msg = TStringBuilder() << "Missing ReadId at shard " << TabletID();

        auto result = MakeEvReadResult(ctx.SelfID.NodeId());
        SetStatusError(result->Record, Ydb::StatusIds::BAD_REQUEST, msg);
        ctx.Send(ev->Sender, result.release());

        request->ReadSpan.EndError(msg);
        return;
    }

    LWTRACK(ReadRequest, request->Orbit, record.GetReadId());

    TReadIteratorId readId(ev->Sender, record.GetReadId());
    if (!Pipeline.HandleWaitingReadIterator(readId, request)) {
        // This request has been cancelled
        request->ReadSpan.EndError("Cancelled");
        return;
    }

    auto replyWithError = [&] (auto code, const auto& msg, ui32 issueCode = 0) {
        auto result = MakeEvReadResult(ctx.SelfID.NodeId());

        auto* issue = SetStatusError(
            result->Record,
            code,
            msg);
        if (issueCode) {
            issue->set_issue_code(issueCode);
        }
        result->Record.SetReadId(readId.ReadId);
        if (record.HasSampling() && (code == Ydb::StatusIds::OVERLOADED || code == Ydb::StatusIds::NOT_FOUND)) {
            // The request was rejected before creating a reader, so it has no
            // unpublished sampling decisions. Preserve its incoming checkpoint.
            NKikimrTxDataShard::TReadContinuationToken token;
            token.SetFirstUnprocessedQuery(0);
            *token.MutableSampling() = record.GetSampling().GetContinuation();
            Y_ENSURE(token.SerializeToString(result->Record.MutableContinuationToken()));
            result->Record.SetSeqNo(1);
        }
        ctx.Send(ev->Sender, result.release());

        request->ReadSpan.EndError(msg);
    };

    if (Y_UNLIKELY(Pipeline.HasWaitingReadIterator(readId) || ReadIterators.contains(readId))) {
        replyWithError(
            Ydb::StatusIds::ALREADY_EXISTS,
            TStringBuilder() << "Request " << readId.ReadId << " already executing at shard " << TabletID());
        return;
    }

    if (State == TShardState::PreOffline ||
        State == TShardState::Offline)
    {
        replyWithError(
            Ydb::StatusIds::NOT_FOUND,
            TStringBuilder() << "Shard " << TabletID() << " finished splitting/merging"
                << " (node# " << SelfId().NodeId() << " state# " << DatashardStateName(State) << ")");
        return;
    }

    if (!IsStateNewReadAllowed()) {
        replyWithError(
            Ydb::StatusIds::OVERLOADED,
            TStringBuilder() << "Shard " << TabletID() << " is splitting/merging"
                << " (node# " << SelfId().NodeId() << " state# " << DatashardStateName(State) << ")");
        return;
    }

    if (MediatorStateWaiting) {
        // TODO: save span
        LWTRACK(ReadWaitMediatorState, request->Orbit);
        Pipeline.RegisterWaitingReadIterator(readId, request);
        MediatorStateWaitingMsgs.emplace_back(ev.Release());
        UpdateProposeQueueSize();
        return;
    }

    if (Pipeline.HasProposeDelayers()) {
        // TODO: save span
        LWTRACK(ReadWaitProposeDelayers, request->Orbit);
        Pipeline.RegisterWaitingReadIterator(readId, request);
        DelayedProposeQueue.emplace_back().Reset(ev.Release());
        UpdateProposeQueueSize();
        return;
    }

    if (Pipeline.HasDrop()) {
        replyWithError(
            Ydb::StatusIds::INTERNAL_ERROR,
            TStringBuilder() << "Request " << readId.ReadId << " rejected, because pipeline is in process of drop"
                << " (shard# " << TabletID() << " node# " << SelfId().NodeId() << " state# " << DatashardStateName(State) << ")",
            NYql::TIssuesIds::KIKIMR_SCHEMA_CHANGED);
        return;
    }

    if (!Pipeline.CheckInflightLimit()) {
        // Advance admitted work before replying to overload/retry traffic.
        Executor()->TryExecuteReadyTransaction();
        replyWithError(
            Ydb::StatusIds::OVERLOADED,
            TStringBuilder() << "Request " << readId.ReadId << " rejected, MaxTxInFly was exceeded"
                << " (shard# " << TabletID() << " node# " << SelfId().NodeId() << " state# " << DatashardStateName(State) << ")");
        return;
    }

    if (!request->Keys.empty() && !request->Ranges.empty()) {
        replyWithError(Ydb::StatusIds::BAD_REQUEST, TStringBuilder()
            << "Both keys and ranges are forbidden"
            << " (shard# " << TabletID() << " node# " << SelfId().NodeId() << " state# " << DatashardStateName(State) << ")");
        return;
    }

    if (request->Keys.empty() && request->Ranges.empty()) {
        replyWithError(Ydb::StatusIds::BAD_REQUEST, TStringBuilder()
            << "Neither keys nor ranges specified"
            << " (shard# " << TabletID() << " node# " << SelfId().NodeId() << " state# " << DatashardStateName(State) << ")");
        return;
    }

    if (record.HasProgram()) {
        replyWithError(Ydb::StatusIds::BAD_REQUEST, TStringBuilder()
            << "PushDown is not supported"
            << " (shard# " << TabletID() << " node# " << SelfId().NodeId() << " state# " << DatashardStateName(State) << ")");
        return;
    }

    TRowVersion readVersion = TRowVersion::Max();
    bool isHeadRead = true;
    if (record.HasSnapshot()) {
        readVersion.Step = record.GetSnapshot().GetStep();
        readVersion.TxId = record.GetSnapshot().GetTxId();
        if (readVersion.Step == Max<ui64>()) {
            replyWithError(
                Ydb::StatusIds::UNSUPPORTED, TStringBuilder()
                << "invalid snapshot value specified"
                << " (shard# " << TabletID() << " node# " << SelfId().NodeId() << " state# " << DatashardStateName(State) << ")");
            return;
        }
        isHeadRead = false;
    }

    NKqp::NScheduler::TSchedulableReadPtr schedulableRead;
    if (record.HasPoolId() && !record.GetPoolId().empty() && SchedulableReadFactory) {
        schedulableRead = SchedulableReadFactory->Get(record.GetDatabaseId(), record.GetPoolId());
        if (schedulableRead && !schedulableRead->IsValid()) {
            replyWithError(Ydb::StatusIds::PRECONDITION_FAILED, TStringBuilder()
                << ZeroReadQuotaError(record)
                << " (shard# " << TabletID() << " node# " << SelfId().NodeId() << " state# " << DatashardStateName(State) << ")");
            return;
        }
    }

    TActorId sessionId;
    if (readId.Sender.NodeId() != SelfId().NodeId()) {
        Y_DEBUG_ABORT_UNLESS(ev->InterconnectSession);
        THashMap<TActorId, TReadIteratorSession>::insert_ctx sessionsInsertCtx;
        auto itSession = ReadIteratorSessions.find(ev->InterconnectSession, sessionsInsertCtx);
        if (itSession == ReadIteratorSessions.end()) {
            Send(ev->InterconnectSession, new TEvents::TEvSubscribe, IEventHandle::FlagTrackDelivery);
            itSession = ReadIteratorSessions.emplace_direct(
                sessionsInsertCtx,
                ev->InterconnectSession,
                TReadIteratorSession());
        }

        auto& session = itSession->second;
        session.Iterators.insert(readId);
        sessionId = ev->InterconnectSession;
    }

    ui64 localReadId = NextTieBreakerIndex++;
    auto pr = ReadIterators.emplace(
        std::piecewise_construct,
        std::forward_as_tuple(readId),
        std::forward_as_tuple(
            readId, localReadId, TPathId(record.GetTableId().GetOwnerId(), record.GetTableId().GetTableId()),
            sessionId, readVersion, isHeadRead, AppData()->MonotonicTimeProvider->Now(), schedulableRead));
    Y_ENSURE(pr.second);

    auto& state = pr.first->second;
    state.Ev = std::move(ev);
    state.Request = request;

    ReadIteratorsByLocalReadId[localReadId] = &state;

    SetCounter(COUNTER_READ_ITERATORS_COUNT, ReadIterators.size());

    // Note: we may have a read cancellation already in the mailbox, so we
    // enqueue a low-priority transaction.
    state.EnqueuedLocalTxId = Executor()->EnqueueLowPriority(new TTxReadViaPipeline(this, localReadId, request->ReadSpan.GetTraceId()));
}

void TDataShard::Handle(TEvDataShard::TEvReadContinue::TPtr& ev, const TActorContext& ctx) {
    ui64 localReadId = ev->Get()->LocalReadId;
    auto it = ReadIteratorsByLocalReadId.find(localReadId);
    if (Y_UNLIKELY(it == ReadIteratorsByLocalReadId.end())) {
        return;
    }

    auto& state = *it->second;

    // If the resource-pool read quota is exhausted, avoid opening a no-op read
    // transaction (which still pays tablet executor / redo-confirm overhead) and
    // just reschedule the continue after the estimated delay.
    // Explicitly set ReadContinuePending so ReadAck won't schedule a duplicate
    // continue regardless of what may have cleared the flag before this point.
    if (state.SchedulableRead && !state.SchedulableRead->HasAvailableQuota()) {
        const auto delay = state.SchedulableRead->EstimateQuotaDelay(MaxTimePerIteration);
        if (!delay) {
            auto result = MakeEvReadResult(ctx.SelfID.NodeId());
            const auto issue = ZeroReadQuotaError(state.Request->Record);
            SetStatusError(result->Record, Ydb::StatusIds::PRECONDITION_FAILED, issue);
            result->Record.SetReadId(state.ReadId.ReadId);
            result->Record.SetSeqNo(state.SeqNo + 1);
            SendImmediateReadResult(state.ReadId.Sender, result.release(), 0, state.SessionId, state.Request->ReadSpan.GetTraceId());
            state.Request->ReadSpan.EndError(issue);
            DeleteReadIterator(it);
            return;
        }
        state.ReadContinuePending = true;
        ctx.Schedule(
            *delay,
            new TEvDataShard::TEvReadContinue(localReadId));
        return;
    }

    if (state.State == TReadIteratorState::EState::Init) {
        state.EnqueuedLocalTxId = Executor()->EnqueueLowPriority(
            new TTxReadViaPipeline(this, localReadId, state.Request->ReadSpan.GetTraceId()));
        return;
    }

    Executor()->Execute(new TTxReadContinue(this, localReadId, state.Request->ReadSpan.GetTraceId()), ctx);
}

void TDataShard::Handle(TEvDataShard::TEvReadAck::TPtr& ev, const TActorContext& ctx) {
    // Possible cases:
    // 1. read exhausted and we need to start its execution (if bytes available again),
    // can start transaction right from here.
    // 2. read is in progress, we need just to update quota.
    // 3. we have become non-active and ignore.

    if (!IsStateActive()) {
        return;
    }

    const auto& record = ev->Get()->Record;
    if (Y_UNLIKELY(!record.HasReadId() || !record.HasSeqNo() ||
        !record.HasMaxRows() || !record.HasMaxBytes()))
    {
        YDB_LOG_DEBUG_CTX(ctx, "ReadAck",
            {"tabletId", TabletID()},
            {"record", record});

        auto result = MakeEvReadResult(ctx.SelfID.NodeId());
        SetStatusError(result->Record, Ydb::StatusIds::BAD_REQUEST, TStringBuilder()
            << "Missing mandatory fields in TEvReadAck"
            << " (shard# " << TabletID() << " node# " << SelfId().NodeId() << " state# " << DatashardStateName(State) << ")");
        if (record.HasReadId())
            result->Record.SetReadId(record.GetReadId());
        ctx.Send(ev->Sender, result.release());
        return;
    }

    TReadIteratorId readId(ev->Sender, record.GetReadId());

    auto it = ReadIterators.find(readId);
    if (it == ReadIterators.end()) {
        YDB_LOG_DEBUG_CTX(ctx, "ReadAck on missing iterator",
            {"tabletId", TabletID()},
            {"sender", ev->Sender},
            {"record", record});
        return;
    }

    auto& state = it->second;
    if (state.State == NDataShard::TReadIteratorState::EState::Init) {
        YDB_LOG_WARN_CTX(ctx, "ReadAck on not initialized iterator",
            {"tabletId", TabletID()},
            {"record", record});

        return;
    }

    if (state.State == TReadIteratorState::EState::Scan) {
        state.ForwardScanEvent(std::unique_ptr<IEventHandle>(ev.Release()), TabletID());
        return;
    }

    LWTRACK(ReadAck, state.Request->Orbit);

    // We received ACK on message we hadn't sent yet
    if (state.SeqNo < record.GetSeqNo()) {
        auto issueStr = TStringBuilder() << TabletID() << " ReadAck from future: " << record.GetSeqNo()
            << ", current seqNo# " << state.SeqNo
            << " (shard# " << TabletID() << " node# " << SelfId().NodeId() << " state# " << DatashardStateName(State) << ")";
        YDB_LOG_TRACE_CTX(ctx, "ReadAck from future",
            {"tabletId", TabletID()},
            {"nodeId", SelfId().NodeId()},
            {"recordSeqNo", record.GetSeqNo()},
            {"currentSeqNo", state.SeqNo},
            {"state", DatashardStateName(State)});

        auto result = MakeEvReadResult(ctx.SelfID.NodeId());
        SetStatusError(result->Record, Ydb::StatusIds::BAD_SESSION, issueStr);
        result->Record.SetReadId(readId.ReadId);
        SendViaSession(state.SessionId, readId.Sender, SelfId(), result.release());

        // We definitely have Request in the read iterator state, because it's state is not Init.
        state.Request->ReadSpan.EndError(issueStr);
        DeleteReadIterator(it);
        return;
    }

    if (state.LastAckSeqNo && state.LastAckSeqNo >= record.GetSeqNo()) {
        // out of order, ignore
        return;
    }

    bool wasExhausted = state.IsExhausted();
    state.UpQuota(
        record.GetSeqNo(),
        record.HasMaxRows() ? record.GetMaxRows() : Max<ui64>(),
        record.HasMaxBytes() ? record.GetMaxBytes() : Max<ui64>());

    if (wasExhausted && !state.IsExhausted()) {
        DecCounter(COUNTER_READ_ITERATORS_EXHAUSTED_COUNT);
        if (!state.ReadContinuePending) {
            state.ReadContinuePending = true;
            ctx.Send(
                SelfId(),
                new TEvDataShard::TEvReadContinue(state.LocalReadId));
        }
    } else if (!wasExhausted && state.IsExhausted()) {
        IncCounter(COUNTER_READ_ITERATORS_EXHAUSTED_COUNT);
    }

    YDB_LOG_TRACE_CTX(ctx, "ReadAck for read iterator",
        {"tabletId", TabletID()},
        {"iterator", readId},
        {"record", record},
        {"readStatus", (wasExhausted ? "read continued" : "quota updated")},
        {"bytesLeft", state.Quota.Bytes},
        {"rowsLeft", state.Quota.Rows});
}

void TDataShard::Handle(TEvDataShard::TEvReadCancel::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    if (!record.HasReadId())
        return;

    YDB_LOG_TRACE_CTX(ctx, "ReadCancel",
        {"tabletId", TabletID()},
        {"record", record});

    TReadIteratorId readId(ev->Sender, record.GetReadId());
    if (Pipeline.CancelWaitingReadIterator(readId)) {
        Y_ENSURE(!ReadIterators.contains(readId));
        return;
    }

    auto it = ReadIterators.find(readId);
    if (it == ReadIterators.end())
        return;

    auto& state = it->second;
    if (!state.IsFinished) {
        auto now = AppData()->MonotonicTimeProvider->Now();
        auto delta = now - state.StartTs;
        IncCounter(COUNTER_READ_ITERATOR_LIFETIME_MS, delta.MilliSeconds());
        IncCounter(COUNTER_READ_ITERATOR_CANCEL);
    }

    if (state.ScanId) {
        Executor()->CancelScan(state.ScanLocalTid, state.ScanId);
    }

    if (state.Request) {
        LWTRACK(ReadCancel, state.Request->Orbit);
        state.Request->ReadSpan.EndError("Cancelled");
    }
    DeleteReadIterator(it);

    YDB_LOG_WARN_CTX(ctx, "Cancelled",
        {"tabletId", TabletID()},
        {"iterator", readId});
}

void TDataShard::Handle(TEvDataShard::TEvReadScanStarted::TPtr& ev) {
    auto* msg = ev->Get();

    auto it = ReadIteratorsByLocalReadId.find(msg->LocalReadId);
    if (it == ReadIteratorsByLocalReadId.end()) {
        return;
    }

    auto& state = *it->second;
    Y_DEBUG_ABORT_UNLESS(state.State == TReadIteratorState::EState::Scan);
    Y_DEBUG_ABORT_UNLESS(!state.ScanActorId);

    state.ScanActorId = ev->Sender;
    auto events = std::move(state.ScanPendingEvents);
    for (auto& pending : events) {
        pending->Rewrite(pending->GetTypeRewrite(), state.ScanActorId);
        TActivationContext::Send(std::move(pending));
    }
}

void TDataShard::Handle(TEvDataShard::TEvReadScanFinished::TPtr& ev) {
    auto* msg = ev->Get();

    auto it = ReadIteratorsByLocalReadId.find(msg->LocalReadId);
    if (it == ReadIteratorsByLocalReadId.end()) {
        return;
    }

    auto& state = *it->second;
    Y_DEBUG_ABORT_UNLESS(state.State == TReadIteratorState::EState::Scan);
    Y_DEBUG_ABORT_UNLESS(state.ScanActorId == ev->Sender);

    if (!state.IsFinished) {
        auto now = AppData()->MonotonicTimeProvider->Now();
        auto delta = now - state.StartTs;
        IncCounter(COUNTER_READ_ITERATOR_LIFETIME_MS, delta.MilliSeconds());
    }

    DeleteReadIterator(it);
}

void TDataShard::CancelReadIterators(Ydb::StatusIds::StatusCode code, const TString& issue, const TActorContext& ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "CancelReadIterators",
        {"tabletId", TabletID()},
        {"iteratorsCount", ReadIterators.size()});

    auto now = AppData()->MonotonicTimeProvider->Now();
    for (auto& pr : ReadIterators) {
        const auto& readId = pr.first;

        auto& state = pr.second;
        if (!state.IsFinished) {
            auto delta = now - state.StartTs;
            IncCounter(COUNTER_READ_ITERATOR_LIFETIME_MS, delta.MilliSeconds());
        }

        auto result = MakeEvReadResult(ctx.SelfID.NodeId());
        SetStatusError(result->Record, code, issue);
        result->Record.SetReadId(readId.ReadId);
        result->Record.SetSeqNo(state.SeqNo + 1);

        if (state.Sampling && !state.IsFinished && state.SeqNo > 0
            && state.IsExhausted() && !state.ReadContinuePending)
        {
            // A quota-exhausted reader has sent all its decisions and cannot
            // execute again before an ACK. This terminal checkpoint permits a
            // split handover; an executing reader must fail instead of redrawing
            // a decision that only its current transaction knows about.
            NKikimrTxDataShard::TReadContinuationToken token;
            token.SetFirstUnprocessedQuery(state.FirstUnprocessedQuery);
            if (state.LastProcessedKey) {
                token.SetLastProcessedKey(state.LastProcessedKey);
            }
            auto* sampling = token.MutableSampling();
            sampling->SetLastProcessedKeyInclusive(state.LastProcessedKeyErased);
            if (state.PendingSelectedUnit) {
                SaveSamplingBounds(*state.PendingSelectedUnit, *sampling->MutablePendingSelectedUnit());
            }
            Y_ENSURE(token.SerializeToString(result->Record.MutableContinuationToken()));
            state.ReadVersion.ToProto(result->Record.MutableSnapshot());
        }

        SendViaSession(state.SessionId, readId.Sender, SelfId(), result.release());
        state.Request->ReadSpan.EndError("Cancelled");

        if (state.ScanId) {
            Executor()->CancelScan(state.ScanLocalTid, state.ScanId);
        }
    }

    ReadIterators.clear();
    ReadIteratorsByLocalReadId.clear();
    UnsubscribeReadIteratorSessions(ctx);

    SetCounter(COUNTER_READ_ITERATORS_COUNT, 0);
    SetCounter(COUNTER_READ_ITERATORS_EXHAUSTED_COUNT, 0);
}

void TDataShard::DeleteReadIterator(TReadIteratorsMap::iterator it) {
    auto& state = it->second;
    if (state.SessionId) {
        auto itSession = ReadIteratorSessions.find(state.SessionId);
        if (itSession != ReadIteratorSessions.end()) {
            auto& session = itSession->second;
            session.Iterators.erase(it->first);
        }
    }
    if (state.IsExhausted()) {
        DecCounter(COUNTER_READ_ITERATORS_EXHAUSTED_COUNT);
    }
    if (state.EnqueuedLocalTxId) {
        Executor()->CancelTransaction(state.EnqueuedLocalTxId);
    }

    ReadIteratorsByLocalReadId.erase(state.LocalReadId);
    ReadIterators.erase(it);
    SetCounter(COUNTER_READ_ITERATORS_COUNT, ReadIterators.size());
}

void TDataShard::DeleteReadIterator(TReadIteratorsLocalMap::iterator localIt) {
    auto readIt = ReadIterators.find(localIt->second->ReadId);
    Y_ENSURE(readIt != ReadIterators.end());
    DeleteReadIterator(readIt);
}

void TDataShard::ReadIteratorsOnNodeDisconnected(const TActorId& sessionId, const TActorContext &ctx) {
    auto itSession = ReadIteratorSessions.find(sessionId);
    if (itSession == ReadIteratorSessions.end())
        return;

    const auto& session = itSession->second;
    YDB_LOG_DEBUG_CTX(ctx, "Closed session",
        {"tabletId", TabletID()},
        {"session", sessionId},
        {"iteratorsCount", session.Iterators.size()});

    auto now = AppData()->MonotonicTimeProvider->Now();
    ui64 exhaustedCount = 0;
    for (const auto& readId : session.Iterators) {
        // we don't send anything to client, because it's up
        // to client to detect disconnect
        auto it = ReadIterators.find(readId);
        if (it == ReadIterators.end())
            continue;

        auto& state = it->second;
        if (!state.IsFinished) {
            auto delta = now - state.StartTs;
            IncCounter(COUNTER_READ_ITERATOR_LIFETIME_MS, delta.MilliSeconds());
        }

        if (state.IsExhausted()) {
            ++exhaustedCount;
        }

        if (state.Request) {
            state.Request->ReadSpan.EndError("Disconnected");
        }
        ReadIteratorsByLocalReadId.erase(state.LocalReadId);
        ReadIterators.erase(it);
    }

    ReadIteratorSessions.erase(itSession);
    SetCounter(COUNTER_READ_ITERATORS_COUNT, ReadIterators.size());
    DecCounter(COUNTER_READ_ITERATORS_EXHAUSTED_COUNT, exhaustedCount);
}

void TDataShard::UnsubscribeReadIteratorSessions(const TActorContext& ctx) {
    Y_UNUSED(ctx);
    for (const auto& pr : ReadIteratorSessions) {
        Send(pr.first, new TEvents::TEvUnsubscribe);
    }
    ReadIteratorSessions.clear();
}

void TDataShard::IncCounterReadIteratorLastKeyReset() {
    if (!CounterReadIteratorLastKeyReset) {
        CounterReadIteratorLastKeyReset = GetServiceCounters(AppData()->Counters, "tablets")
            ->GetSubgroup("type", "DataShard")
            ->GetSubgroup("category", "app")
            ->GetCounter("DataShard/ReadIteratorLastKeyReset", true);
    }
    ++*CounterReadIteratorLastKeyReset;
}

} // NKikimr::NDataShard

template<>
inline void Out<NKikimr::NDataShard::TReadIteratorId>(
    IOutputStream& o,
    const NKikimr::NDataShard::TReadIteratorId& info)
{
    o << info.ToString();
}


#undef YDB_LOG_THIS_FILE_COMPONENT
