/**
 * TFullTextSource -- async input source actor for KQP compute actors.
 *
 * This file implements the full-text search query execution pipeline within YDB's
 * KQP (KiKiMR Query Processor). TFullTextSource is registered as an
 * IDqComputeActorAsyncInput source and is driven by a parent compute actor that
 * pulls rows via GetAsyncInputData().
 *
 * === High-level pipeline ===
 *
 *  1. Bootstrap: resolve table partitioning for all involved tables via SchemeCache.
 *  2. Tokenize the user's search query using the analyzer configured on the index.
 *  3. (Relevance mode) Read aggregate statistics (doc count, total doc length) from
 *     the stats table.
 *  4. Issue range reads against the posting (index impl) table to stream sorted
 *     doc_id lists for each query token.
 *  5. Merge posting lists using one of two algorithms:
 *       - TAndOptimizedMergeAlgorithm -- leapfrog/galloping merge for AND semantics.
 *       - TDefaultMergeAlgorithm       -- min-heap merge for OR / minimum_should_match.
 *  6. For matched documents, optionally read document lengths from the docs table
 *     and compute BM25 scores.  When a LIMIT is specified, maintain a TopK buffer
 *     with amortized O(1) nth_element compaction so only the highest-scoring
 *     documents survive.
 *  7. Fetch full row data from the main table (unless "covered" -- all requested
 *     columns are already available from the index key).
 *  8. Stream result rows to the compute actor via ResultQueue / NotifyCA().
 *
 * === Tables involved (relevance index) ===
 *
 *  - Main table: the user's original table (fetches full rows for matched doc_ids).
 *  - Posting table (indexImplTable): key=(token, doc_id), value=[freq].
 *      Stores the inverted index.  Read in Arrow FORMAT_ARROW batches.
 *  - Docs table (indexImplDocsTable): key=(doc_id), value=(doc_length).
 *      Provides per-document lengths for BM25 normalization.
 *  - Stats table (indexImplStatsTable): key=(partition_id),
 *      value=(doc_count, sum_doc_length).  Global corpus statistics.
 *
 *  For a plain (non-relevance) index only the main table and posting table are used.
 *
 * === Communication model ===
 *
 *  TFullTextSource is an NActors actor (TActorBootstrapped).  It sends TEvRead
 *  requests to datashards via the PipeCache and receives TEvReadResult responses.
 *  Shard partitioning is resolved at runtime through TEvResolveKeySet to the
 *  SchemeCache.  Retries use exponential backoff with configurable limits.
 */

#include "kqp_full_text_source.h"

#include <ydb/library/actors/wilson/wilson_span.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/core/kqp/runtime/kqp_read_iterator_common.h>
#include <ydb/core/kqp/runtime/kqp_scan_data.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/engine/minikql/minikql_engine_host.h>
#include <ydb/core/base/fulltext.h>
#include <ydb/core/base/fulltext_query.h>
#include <ydb/core/base/fulltext_regex.h>
#include <ydb/core/base/table_index.h>

#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/protos/kqp_physical_types.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/datashard/range_ops.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/actorlib_impl/long_timer.h>
#include <ydb/core/scheme/scheme_tabledefs.h>

#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_impl.h>
#include <yql/essentials/public/issue/protos/issue_id.pb.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <library/cpp/threading/hot_swap/hot_swap.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/wilson_ids/wilson.h>

#include <util/generic/intrlist.h>
#include <util/string/vector.h>
#include <util/generic/queue.h>
#include <util/generic/algorithm.h>

#include <util/string/escape.h>

#include <cmath>
#include <numeric>
#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE

namespace NKikimr::NKqp {

using namespace NYql;
using namespace NYql::NDq;
using namespace NKikimr;
using namespace NKikimr::NDataShard;
using namespace NKikimr::NTableIndex::NFulltext;

static constexpr TDuration SCHEME_CACHE_REQUEST_TIMEOUT = TDuration::Seconds(10);

// BM25 tuning parameters (Okapi BM25).
// K1 controls term-frequency saturation: higher K1 means raw TF matters more.
// B controls document-length normalization: B=1 fully normalizes, B=0 ignores length.
constexpr double K1_FACTOR_DEFAULT = 1.2;
constexpr double B_FACTOR_DEFAULT = 0.75;

// Threshold below which floating-point settings are treated as "not set".
constexpr double EPSILON = 1e-6;

ui32 gFulltextPostingReadMaxBytesWithLimit = 1 << 20;
constexpr ui32 InitialRegexPostingReadBytes = 64_KB;
constexpr ui32 InitialProbePostingReadBytes = 4_KB;

// Sentinel column index used in ResultCellIndices to indicate that the column
// should be filled with the computed BM25 relevance score rather than a table cell.
constexpr i32 RELEVANCE_COLUMN_MARKER = -1;

// Traits for the doc-id integer type. Specialised for the four supported PK widths.
template <typename T> struct TDocIdTraits;
template <> struct TDocIdTraits<ui64> {
    using TArrowArray = arrow::UInt64Array;
    static constexpr NScheme::TTypeId TypeId = NScheme::NTypeIds::Uint64;
};
template <> struct TDocIdTraits<i64> {
    using TArrowArray = arrow::Int64Array;
    static constexpr NScheme::TTypeId TypeId = NScheme::NTypeIds::Int64;
};
template <> struct TDocIdTraits<ui32> {
    using TArrowArray = arrow::UInt32Array;
    static constexpr NScheme::TTypeId TypeId = NScheme::NTypeIds::Uint32;
};
template <> struct TDocIdTraits<i32> {
    using TArrowArray = arrow::Int32Array;
    static constexpr NScheme::TTypeId TypeId = NScheme::NTypeIds::Int32;
};

template <typename TDocId> class TDocIdHeapEntry;

/**
 * TTableReader<T> -- CRTP base for partition-aware table reading via TEvRead.
 *
 * Each derived reader (TIndexTableImplReader, TDocsTableReader, etc.) inherits
 * this base to get:
 *   - Schema storage: key column types, result column types/ids.
 *   - Partitioning resolution: AddResolvePartitioningRequest() requests the full
 *     key range from the SchemeCache; SetPartitionInfo() stores the result.
 *   - Request building: GetReadRequest() constructs a TEvDataShard::TEvRead with
 *     the correct table id, columns, snapshot, and quota settings.
 *   - Range splitting: GetRangePartitioning() maps a logical TTableRange to
 *     (shardId, subrange) pairs by binary-searching the partition boundaries.
 *   - Stats tracking: ReadRows / ReadBytes accumulation.
 *
 * The Arrow format flag (UseArrowFormat) is set when the result schema is a single
 * Uint64 column (doc_id), enabling columnar batch transfer from the datashard.
 */
template <typename T>
class TTableReader : public TAtomicRefCount<T> {
    TIntrusivePtr<TKqpCounters> Counters;
    TTableId TableId;
    TString TablePath;
    IKqpGateway::TKqpSnapshot Snapshot;
    ui64 LockTxId = 0;
    ui32 LockNodeId = 0;
    NKikimrDataEvents::ELockMode LockMode = NKikimrDataEvents::ELockMode::OPTIMISTIC;
    ui64 QuerySpanId = 0;
    TString LogPrefix;
    TString Database;
    TString PoolId;

    ui64 ReadRows = 0;
    ui64 ReadBytes = 0;

    bool UseArrowFormat = false;
    ui32 ReadMaxBytes = 0;
    TVector<NScheme::TTypeInfo> KeyColumnTypes;
    TVector<NScheme::TTypeInfo> ResultColumnTypes;
    TVector<i32> ResultColumnIds;
    TPartitioning::TCPtr PartitionInfo;

public:

    TTableReader(const TIntrusivePtr<TKqpCounters>& counters,
        const TTableId& tableId,
        const TString& tablePath,
        const IKqpGateway::TKqpSnapshot& snapshot,
        const TString& logPrefix,
        const TString& database,
        const TString& poolId,
        const TVector<NScheme::TTypeInfo>& keyColumnTypes,
        const TVector<NScheme::TTypeInfo>& resultColumnTypes,
        const TVector<i32>& resultColumnIds)
        : Counters(counters)
        , TableId(tableId)
        , TablePath(tablePath)
        , Snapshot(snapshot)
        , LogPrefix(logPrefix)
        , Database(database)
        , PoolId(poolId)
        , KeyColumnTypes(keyColumnTypes)
        , ResultColumnTypes(resultColumnTypes)
        , ResultColumnIds(resultColumnIds)
    {}

    void SetPartitionInfo(const THolder<TKeyDesc>& keyDesc) {
        YQL_ENSURE(keyDesc->TableId == TableId, "Table ID mismatch");
        PartitionInfo = keyDesc->Partitioning;
    }

    TString GetTablePath() const {
        return TablePath;
    }

    ui64 GetReadRows() const {
        return ReadRows;
    }

    ui64 GetReadBytes() const {
        return ReadBytes;
    }

    const TTableId GetTableId() const {
        return TableId;
    }

    bool GetUseArrowFormat() const {
        return UseArrowFormat;
    }

    void SetUseArrowFormat(bool useArrowFormat) {
        UseArrowFormat = useArrowFormat;
    }

    void SetReadMaxBytes(ui32 maxBytes) {
        ReadMaxBytes = maxBytes;
    }

    void SetLockTxId(ui64 lockTxId, ui32 lockNodeId, NKikimrDataEvents::ELockMode lockMode) {
        LockTxId = lockTxId;
        LockNodeId = lockNodeId;
        LockMode = lockMode;
    }

    void SetQuerySpanId(ui64 spanId) {
        QuerySpanId = spanId;
    }

    const TConstArrayRef<NScheme::TTypeInfo> GetKeyColumnTypes() const {
        return KeyColumnTypes;
    }

    const TConstArrayRef<NScheme::TTypeInfo> GetResultColumnTypes() const {
        return ResultColumnTypes;
    }

    void RecvStats(ui64 rowCount, ui64 rowBytes) {
        ReadRows += rowCount;
        ReadBytes += rowBytes;
    }

    template <typename TableRange>
    std::unique_ptr<TEvDataShard::TEvRead> GetReadRequest(ui64 readId, const TableRange& range) {
        return GetReadRequest(readId, std::deque<TableRange>{range});
    }

    // Build a TEvRead protobuf request addressed to the posting/docs/main table.
    // Point lookups go into request->Keys; range scans go into request->Ranges.
    // When the `To` key is a prefix (fewer cells than the full key), the range
    // endpoint is treated as inclusive to capture all rows sharing that prefix.
    template <typename TableRange>
    std::unique_ptr<TEvDataShard::TEvRead> GetReadRequest(ui64 readId, const std::deque<TableRange>& ranges) {
        auto request = std::make_unique<TEvDataShard::TEvRead>();
        auto& record = request->Record;

        record.SetReadId(readId);

        record.MutableTableId()->SetOwnerId(TableId.PathId.OwnerId);
        record.MutableTableId()->SetTableId(TableId.PathId.LocalPathId);
        record.MutableTableId()->SetSchemaVersion(TableId.SchemaVersion);

        for (size_t i = 0; i < ResultColumnIds.size(); i++) {
            record.AddColumns(ResultColumnIds[i]);
        }

        for(const auto& range: ranges) {
            if (range.Point) {
                request->Keys.emplace_back(TSerializedCellVec(range.From));
            } else {
                YQL_ENSURE(!range.Point);
                if (range.To.size() < KeyColumnTypes.size()) {
                    // absent cells mean infinity => in prefix notation `To` should be inclusive
                    request->Ranges.emplace_back(TSerializedTableRange(range.From, range.InclusiveFrom, range.To, true));
                } else {
                    request->Ranges.emplace_back(TSerializedTableRange(range));
                }
            }
        }

        Counters->CreatedIterators->Inc();

        if (Snapshot.IsValid()) {
            record.MutableSnapshot()->SetStep(Snapshot.Step);
            record.MutableSnapshot()->SetTxId(Snapshot.TxId);
        }

        if (LockTxId) {
            record.SetLockTxId(LockTxId);
        }
        if (LockNodeId) {
            record.SetLockNodeId(LockNodeId);
        }
        if (LockMode) {
            record.SetLockMode(LockMode);
        }
        if (QuerySpanId) {
            record.SetQuerySpanId(QuerySpanId);
        }

        auto defaultSettings = GetDefaultReadSettings()->Record;
        auto MaxRowsDefaultQuota = defaultSettings.GetMaxRows();
        auto MaxBytesDefaultQuota = defaultSettings.GetMaxBytes();

        record.SetMaxRows(MaxRowsDefaultQuota);
        record.SetMaxBytes(ReadMaxBytes ? Min<ui32>(MaxBytesDefaultQuota, ReadMaxBytes) : MaxBytesDefaultQuota);
        record.SetResultFormat(UseArrowFormat ? NKikimrDataEvents::FORMAT_ARROW : NKikimrDataEvents::FORMAT_CELLVEC);

        if (!PoolId.empty()) {
            record.SetDatabaseId(Database);
            record.SetPoolId(PoolId);
        }

        return request;
    }

    // Append a full-range key descriptor for this table to a SchemeCache batch
    // request.  The SchemeCache returns partition boundaries that are later stored
    // via SetPartitionInfo().
    void AddResolvePartitioningRequest(std::unique_ptr<NSchemeCache::TSchemeCacheRequest>& request) {
        auto keyColumnTypes = KeyColumnTypes;

        TVector<TCell> minusInf(keyColumnTypes.size());
        TVector<TCell> plusInf;
        TTableRange range(minusInf, true, plusInf, true, false);

        request->ResultSet.emplace_back(MakeHolder<TKeyDesc>(
            TableId, range, TKeyDesc::ERowOperation::Read,
            keyColumnTypes, TVector<TKeyDesc::TColumnOp>{}));

        Counters->IteratorsShardResolve->Inc();
    }

    // Map a logical TTableRange to a list of (shardId, intersectedRange) pairs.
    // Uses binary search on PartitionInfo boundaries to find the first partition
    // that may overlap, then walks forward collecting intersections until the
    // range is fully covered.
    std::vector<TPartitioning::TIntersection> GetRangePartitioning(const TTableRange& range) {
        return PartitionInfo->GetIntersectionWithRange(KeyColumnTypes, range);
    }
};

/**
 * TQueryCtx -- per-query BM25 scoring context.
 *
 * Holds corpus-level statistics needed by the BM25 formula:
 *   - DocCount:  total number of documents in the corpus (from stats table).
 *   - AvgDL:     average document length = SumDocLength / DocCount.
 *   - IDFValues: one IDF value per query token, computed as:
 *                  IDF(t) = ln( (N - df(t) + 0.5) / (df(t) + 0.5) + 1 )
 *                where N = DocCount, df(t) = document frequency of token t.
 *   - K1Factor / BFactor: BM25 tuning knobs (overridable per query).
 *
 * Also stores the result column mapping (ResultCellIndices) and the boolean
 * query semantics (DefaultOperator = AND/OR, MinimumShouldMatch).
 */
class TQueryCtx : public TAtomicRefCount<TQueryCtx> {
    const ui64 DocCount = 0;
    const double AvgDL = 1.0;
    std::vector<double> IDFValues;
    double K1Factor = K1_FACTOR_DEFAULT;
    double BFactor = B_FACTOR_DEFAULT;
    const TVector<std::pair<i32, NScheme::TTypeInfo>> ResultCellIndices;
    const EDefaultOperator DefaultOperator;
    ui32 MinimumShouldMatch;
    const bool UseRowIdAsDocId;

public:
    TQueryCtx(size_t wordCount, ui64 totalDocLength, ui64 docCount,
        EDefaultOperator defaultOperator,
        ui32 minimumShouldMatch,
        const TVector<std::pair<i32, NScheme::TTypeInfo>> resultCellIndices,
        bool useRowIdAsDocId = false)
        : DocCount(docCount)
        , AvgDL(docCount > 0 ? static_cast<double>(totalDocLength) / docCount : 1.0)
        , IDFValues(wordCount, 0.0)
        , ResultCellIndices(resultCellIndices)
        , DefaultOperator(defaultOperator)
        , MinimumShouldMatch(minimumShouldMatch)
        , UseRowIdAsDocId(useRowIdAsDocId)
    {
    }

    bool GetUseRowIdAsDocId() const {
        return UseRowIdAsDocId;
    }

    void SetBFactor(double bFactor) {
        BFactor = bFactor;
    }

    void SetK1Factor(double k1Factor) {
        K1Factor = k1Factor;
    }

    const TVector<std::pair<i32, NScheme::TTypeInfo>>& GetResultCellIndices() const {
        return ResultCellIndices;
    }

    void AddIDFValue(size_t wordIndex, ui64 docFreq) {
        YQL_ENSURE(wordIndex < IDFValues.size());
        IDFValues[wordIndex] = std::log((static_cast<double>(DocCount) - static_cast<double>(docFreq) + 0.5) / (static_cast<double>(docFreq) + 0.5) + 1);
    }

    double GetK1Factor() const {
        return K1Factor;
    }

    size_t GetWordCount() const {
        return IDFValues.size();
    }

    double GetIDFValue(ui64 wordIndex) const {
        YQL_ENSURE(wordIndex < IDFValues.size());
        YQL_ENSURE(IDFValues[wordIndex] != 0);
        return IDFValues[wordIndex];
    }

    double GetBFactor() const {
        return BFactor;
    }

    EDefaultOperator GetDefaultOperator() const {
        return DefaultOperator;
    }

    ui32 GetMinimumShouldMatch() const {
        return MinimumShouldMatch;
    }

    void ReduceMinimumShouldMatch(ui32 minShouldMatch) {
        if (MinimumShouldMatch > minShouldMatch) {
            MinimumShouldMatch = minShouldMatch;
        }
    }

    double GetAvgDL() const {
        return AvgDL;
    }
};

class TIndexTableImplReader;

TTableId FromProto(const ::NKqpProto::TKqpPhyTableId & proto) {
    return TTableId(
        (ui64)proto.GetOwnerId(),
        (ui64)proto.GetTableId(),
        proto.GetSysView(),
        (ui64)proto.GetVersion()
    );
}

/**
 * TDocumentInfo -- represents a single matched document throughout the pipeline.
 *
 * Lifecycle:
 *   1. Created by a merge algorithm with just DocumentNumId (the synthetic
 *      Uint64 doc_id from the posting table).
 *   2. TokenFrequencies[] are populated if relevance scoring is needed --
 *      one entry per query token giving the term frequency in this document.
 *   3. DocumentLength is set from the docs table (for BM25 normalization).
 *   4. RowCells are filled either from the main table read (AddRow) or are
 *      already available when the query is "covered" by the index key columns.
 *   5. GetRow() materializes the final NUdf::TUnboxedValue row, substituting
 *      the BM25 score for any RELEVANCE_COLUMN_MARKER column.
 *
 * KeyCells stores (doc_id) as a serialized cell vector, used to build point
 * read requests against the main/docs tables.
 */
template <typename TDocId>
class TDocumentInfo : public TSimpleRefCount<TDocumentInfo<TDocId>> {
    TOwnedCellVec KeyCells;
    TOwnedCellVec RowCells;
    ui64 DocumentLength = std::numeric_limits<ui64>::max();
    bool Covered = false;
    bool PkResolved = false;

public:
    using TPtr = TIntrusivePtr<TDocumentInfo<TDocId>>;
    const TDocId DocumentNumId = 0;
    std::vector<ui32> TokenFrequencies;

    TDocumentInfo(TDocId documentNumId)
        : DocumentNumId(documentNumId)
    {
        TVector<TCell> cells{TCell::Make<TDocId>(DocumentNumId)};
        KeyCells = TOwnedCellVec(cells);
    }

    void SetDocumentLength(ui64 documentLength) {
        DocumentLength = documentLength;
    }

    bool HasDocumentLength() const {
        return DocumentLength != std::numeric_limits<ui64>::max();
    }

    // Replace the doc-id key with the resolved primary-key cells from the
    // unique secondary index over __ydb_row_id.  After this, KeyCells targets the
    // base table directly and RowCells contains the PK cells (which is enough
    // for the "covered" path; main-table reads will overwrite RowCells with
    // the full row when non-PK columns are requested).
    void SetPkCells(TConstArrayRef<TCell> pkCells) {
        KeyCells = TOwnedCellVec(pkCells);
        RowCells = TOwnedCellVec(pkCells);
        PkResolved = true;
    }

    bool HasPkResolved() const {
        return PkResolved;
    }

    // Compute the BM25 score for this document:
    //   score = SUM_over_tokens[ IDF(t) * tf(t,d) / (tf(t,d) + K1*(1-B+B*|d|/avgdl)) ]
    // where tf(t,d) = TokenFrequencies[t], |d| = DocumentLength.
    double GetBM25Score(const TQueryCtx& queryCtx) const {
        double score = 0;
        const double avgDocLength = queryCtx.GetAvgDL();
        const double k1Factor = queryCtx.GetK1Factor();
        const double bFactor = queryCtx.GetBFactor();
        const double documentFactor = k1Factor * (1 - bFactor + bFactor * static_cast<double>(DocumentLength) / avgDocLength);
        for(size_t i = 0; i < TokenFrequencies.size(); ++i) {
            double docFreq = static_cast<double>(TokenFrequencies[i]);
            double idf = queryCtx.GetIDFValue(i);
            double tf = docFreq / (docFreq + documentFactor);
            score += idf * tf;
        }
        return score;
    }

    void AddRow(const TConstArrayRef<TCell>& row) {
        RowCells = TOwnedCellVec(row);
        Covered = true;
    }

    TCell GetResultCell(const size_t idx) const {
        return RowCells.at(idx);
    }

    // A document is "covered" when all columns the user requested are available
    // from the index key alone, so no main-table read is needed.
    bool IsCovered(bool external) const {
        return external || Covered;
    }

    // Materialize the final result row as an NUdf::TUnboxedValue array.
    // Columns are filled according to ResultCellIndices:
    //   - RELEVANCE_COLUMN_MARKER -> BM25 score (double)
    //   - index 0 -> DocumentNumId (the synthetic doc_id)
    //   - other indices -> cells from RowCells (fetched from main table)
    NUdf::TUnboxedValue GetRow(const TQueryCtx& queryCtx, const NKikimr::NMiniKQL::THolderFactory& holderFactory, i64& computeBytes) const {
        NUdf::TUnboxedValue* rowItems = nullptr;
        auto row = holderFactory.CreateDirectArrayHolder(
            queryCtx.GetResultCellIndices().size(), rowItems);

        for(size_t i = 0; i < queryCtx.GetResultCellIndices().size(); ++i) {
            const auto& [cellIndex, cellType] = queryCtx.GetResultCellIndices()[i];
            if (cellIndex == RELEVANCE_COLUMN_MARKER) {
                double score = GetBM25Score(queryCtx);
                rowItems[i] = NUdf::TUnboxedValuePod(score);
                computeBytes += 8;
                continue;
            }

            if (cellIndex == 0 && !queryCtx.GetUseRowIdAsDocId()) {
                rowItems[i] = NMiniKQL::GetCellValue(TCell::Make(DocumentNumId), cellType);
                computeBytes += NMiniKQL::GetUnboxedValueSize(rowItems[i], cellType).AllocatedBytes;
                continue;
            }

            rowItems[i] = NMiniKQL::GetCellValue(RowCells[cellIndex], cellType);
            computeBytes += NMiniKQL::GetUnboxedValueSize(rowItems[i], cellType).AllocatedBytes;
        }

        return row;
    }

    TTableRange GetPoint() const {
        return TTableRange(KeyCells);
    }
};

/**
 * TDocIdHeapEntry -- lightweight (word_index, doc_id) pair used in the merge priority queue.
 *
 * TCompare orders by doc_id descending so that std::priority_queue yields the
 * *smallest* doc_id first (min-heap).  TEquals checks doc_id equality across
 * different token streams for match detection.
 */
template <typename TDocId>
class TDocIdHeapEntry {
public:
    size_t WordIndex;
    TDocId DocId = 0;

    struct TCompare {
        TConstArrayRef<NScheme::TTypeInfo> DocumentKeyColumnTypes;

        TCompare(TConstArrayRef<NScheme::TTypeInfo> documentKeyColumnTypes)
            : DocumentKeyColumnTypes(documentKeyColumnTypes)
        {}

        bool operator()(const TDocIdHeapEntry& key1, const TDocIdHeapEntry& key2) const {
            return key1.DocId > key2.DocId;
        }
    };

    struct TEquals {
        TConstArrayRef<NScheme::TTypeInfo> DocumentKeyColumnTypes;

        TEquals(TConstArrayRef<NScheme::TTypeInfo> documentKeyColumnTypes)
            : DocumentKeyColumnTypes(documentKeyColumnTypes)
        {}

        bool operator()(const TDocIdHeapEntry& key1, const TDocIdHeapEntry& key2) const {
            return key1.DocId == key2.DocId;
        }
    };

    explicit TDocIdHeapEntry(size_t wordIndex, TDocId docId)
        : WordIndex(wordIndex)
        , DocId(docId)
    {}
};

/**
 * TIndexTableImplReader -- reader for the posting (index impl) table.
 *
 * The posting table has key = (token, doc_id) and an optional freq column
 * (present for relevance indexes).  This reader is configured from settings
 * to request only doc_id (and optionally freq) columns, skipping the token
 * column since it is already known from the query.  Arrow batch format is
 * used for efficient columnar transfer of Uint64 doc_ids.
 */
class TIndexTableImplReader : public TTableReader<TIndexTableImplReader> {
    bool IsCompact = false;

public:
    TIndexTableImplReader(const TIntrusivePtr<TKqpCounters>& counters,
        const TTableId& tableId,
        const TString& tablePath,
        const IKqpGateway::TKqpSnapshot& snapshot,
        const TString& logPrefix,
        const TString& database,
        const TString& poolId,
        const TVector<NScheme::TTypeInfo>& keyColumnTypes,
        const TVector<NScheme::TTypeInfo>& resultColumnTypes,
        const TVector<i32>& resultColumnIds,
        bool isCompact)
        : TTableReader(counters, tableId, tablePath, snapshot, logPrefix, database, poolId, keyColumnTypes, resultColumnTypes, resultColumnIds)
        , IsCompact(isCompact)
    {}

    // Prefix values are a per-query binding, not table-reader state: they are owned by the source
    // and threaded into the per-token reads. This parses them once from the settings.
    // Each value was serialized as a single-cell TSerializedCellVec.
    static TOwnedCellVec ParsePrefixCells(const NKikimrKqp::TKqpFullTextSourceSettings* settings) {
        TVector<TCell> prefixCells;
        TVector<TCell> cells;
        for (const auto& prefixColumn : settings->GetQuerySettings().GetPrefixColumns()) {
            // The parsed cell points into the proto string, which is alive here;
            // TOwnedCellVec below copies the cell data into owned storage.
            YQL_ENSURE(TSerializedCellVec::TryParseCells(prefixColumn.GetValue(), cells));
            YQL_ENSURE(cells.size() == 1);
            prefixCells.push_back(cells[0]);
        }
        return TOwnedCellVec(prefixCells);
    }

    static TIntrusivePtr<TIndexTableImplReader> FromSettings(
        const TIntrusivePtr<TKqpCounters>& counters,
        const IKqpGateway::TKqpSnapshot& snapshot,
        const TString& logPrefix,
        const NKikimrKqp::TKqpFullTextSourceSettings* settings,
        bool withRelevance)
    {
        YQL_ENSURE(settings->GetIndexTables().size() >= 1);
        auto& info = settings->GetIndexTables(settings->GetIndexTables().size() - 1);
        YQL_ENSURE(info.GetTable().GetPath().EndsWith(NTableIndex::ImplTable));
        auto& columns = info.GetColumns();
        auto& keyColumns = info.GetKeyColumns();

        bool isCompact = (settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompact ||
            settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance ||
            settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextJsonCompact);

        // Prefix columns are the leading key columns; they are known constants for this read
        // and must be excluded from the requested (doc-id) result columns, like the token column.
        THashSet<TString> prefixColumnNames;
        for (const auto& prefixColumn : settings->GetQuerySettings().GetPrefixColumns()) {
            prefixColumnNames.insert(prefixColumn.GetColumn().GetName());
        }

        TVector<NScheme::TTypeInfo> keyColumnTypes;
        TVector<NScheme::TTypeInfo> resultColumnTypes;
        TVector<i32> resultColumnIds;
        bool useArrowFormat = false;

        for (const auto& keyColumn : keyColumns) {
            keyColumnTypes.push_back(NScheme::TypeInfoFromProto(
                keyColumn.GetTypeId(), keyColumn.GetTypeInfo()));
            if (keyColumn.GetName() == TokenColumn || prefixColumnNames.contains(keyColumn.GetName())) {
                // don't request token/prefix columns because they are not a part of document id
                continue;
            }
            resultColumnTypes.push_back(keyColumnTypes.back());
            resultColumnIds.push_back(keyColumn.GetId());
        }

        if (isCompact) {
            // Compact posting key is [prefix..., __ydb_token, __ydb_max_id, __ydb_generation].
            const int numPrefix = static_cast<int>(prefixColumnNames.size());
            YQL_ENSURE(keyColumns.size() == numPrefix + 3);
            YQL_ENSURE(keyColumns[numPrefix].GetName() == TokenColumn);
            YQL_ENSURE(keyColumns[numPrefix + 1].GetName() == GenColumn);
            YQL_ENSURE(keyColumns[numPrefix + 2].GetName() == MaxIdColumn);
            auto addCol = [&](const char* str) {
                for (auto& column: columns) {
                    if (column.GetName() == str) {
                        resultColumnTypes.push_back(NScheme::TypeInfoFromProto(
                            column.GetTypeId(), column.GetTypeInfo()));
                        resultColumnIds.push_back(column.GetId());
                    }
                }
            };
            addCol(AddedColumn);
            addCol(SegmentColumn);
            YQL_ENSURE(resultColumnTypes.size() == 4);
        } else {
            // arrow format is only supported when key is a single int column.
            // doc_id (Uint64|Int64|Uint32|Int32), [freq (Uint32)]
            if (resultColumnTypes.size() == 1) {
                auto typeId = resultColumnTypes[0].GetTypeId();
                useArrowFormat =
                    typeId == NScheme::NTypeIds::Uint64 ||
                    typeId == NScheme::NTypeIds::Int64  ||
                    typeId == NScheme::NTypeIds::Uint32 ||
                    typeId == NScheme::NTypeIds::Int32;
            }

            YQL_ENSURE(useArrowFormat);

            i32 freqColumnIndex = -1;
            if (withRelevance) {
                NScheme::TTypeInfo freqColumnType;
                for (const auto& column: columns) {
                    if (column.GetName() == FreqColumn) {
                        freqColumnIndex = column.GetId();
                        freqColumnType = NScheme::TypeInfoFromProto(
                            column.GetTypeId(), column.GetTypeInfo());
                    }
                }
                YQL_ENSURE(freqColumnIndex != -1);
                resultColumnTypes.push_back(freqColumnType);
                resultColumnIds.push_back(freqColumnIndex);
                freqColumnIndex = resultColumnTypes.size()-1;
            }
        }

        TIntrusivePtr<TIndexTableImplReader> reader = MakeIntrusive<TIndexTableImplReader>(
            counters, FromProto(info.GetTable()), info.GetTable().GetPath(), snapshot, logPrefix,
            settings->GetDatabase(), settings->GetPoolId(),
            keyColumnTypes, resultColumnTypes, resultColumnIds, isCompact);
        reader->SetUseArrowFormat(useArrowFormat);
        return reader;
    }

    bool GetIsCompact() {
        return IsCompact;
    }
};

template <typename TDocId>
class TTokenStream {
protected:
    bool ReadFinished = false;
public:
    struct TProbeSample {
        bool Complete = false;
        double Priority = 0.0;
        size_t Term = 0;

        auto operator<=>(const TProbeSample&) const = default;
    };

    virtual ~TTokenStream() = default;
    virtual bool IsEof() = 0;
    void SetReadFinished() {
        ReadFinished = true;
    }
    virtual std::optional<ui64> GetCompletePostingBound() const = 0;
    virtual TProbeSample Sample(size_t term) const = 0;
    virtual TVector<TCell> GetResumeKey() const = 0;
    virtual std::pair<ui64, ui64> GetStats() const = 0;
    virtual ui32 GetUnprocessedDocumentCount() const = 0;
    virtual void AddResult(std::unique_ptr<TEvDataShard::TEvReadResult> result) = 0;
    virtual bool MoveToNext() = 0;
    virtual ui32 GetLeastDocFrequency() const = 0;
    virtual TDocId GetLeastDocId() const = 0;
    virtual ui64 GetTotalFrequency() const = 0;
};

/**
 * TArrowTokenStream -- streaming buffer for one token's posting list.
 *
 * Each token in the search query has its own TArrowTokenStream.  As
 * TEvReadResult batches arrive from the datashard (in Arrow format), they are
 * appended to the pending deques.  The merge algorithm consumes entries one at
 * a time via GetLeastDocId() / MoveToNext().
 *
 * The stream tracks:
 *   - PendingDocumentIds: deque of Arrow UInt64 arrays (doc_id batches).
 *   - PendingDocumentFrequencies: matching deque of UInt32 arrays (term freq).
 *   - UnprocessedDocumentPos/Count: cursor within the current front batch.
 *   - ResumeKey: the largest doc_id seen so far (used as a resume key for
 *     continued reads when partitions span multiple TEvRead responses).
 *   - ReadFinished: set when the last TEvReadResult for this token arrives.
 *
 * IsEof() is true only when all batches have been consumed AND no more reads
 * are pending.
 */
template <typename TDocId>
class TArrowTokenStream: public TTokenStream<TDocId> {
    using TArrowArray = typename TDocIdTraits<TDocId>::TArrowArray;

    std::deque<std::shared_ptr<TArrowArray>> PendingDocumentIds;
    std::deque<std::shared_ptr<arrow::UInt32Array>> PendingDocumentFrequencies;
    i64 UnprocessedDocumentPos = 0;
    ui64 UnprocessedDocumentCount = 0;
    ui64 Bytes = 0;
    ui64 Rows = 0;
    ui64 TotalFreq = 0;
    TDocId MaxKey = std::numeric_limits<TDocId>::min();
    bool MaxKeySet = false;

public:
    bool IsEof() override {
        return UnprocessedDocumentCount == 0 && this->ReadFinished;
    }

    TVector<TCell> GetResumeKey() const override {
        return {TCell::Make(MaxKey)};
    }

    std::pair<ui64, ui64> GetStats() const override {
        return {Rows, Bytes};
    }

    std::optional<ui64> GetCompletePostingBound() const override {
        return this->ReadFinished ? std::optional<ui64>{Rows} : std::nullopt;
    }

    typename TTokenStream<TDocId>::TProbeSample Sample(size_t term) const override {
        if (this->ReadFinished) {
            return {true, -static_cast<double>(Rows), term};
        }
        using TUnsigned = std::make_unsigned_t<TDocId>;
        TDocId first = MaxKeySet ? MaxKey : 0;
        if (UnprocessedDocumentCount > 0) {
            first = GetLeastDocId();
        }
        const ui64 span = MaxKeySet
            ? static_cast<TUnsigned>(MaxKey) - static_cast<TUnsigned>(first)
            : 0;
        return {false, (static_cast<double>(span) + 1.0) / std::max<ui64>(1, Rows), term};
    }

    ui32 GetUnprocessedDocumentCount() const override {
        return UnprocessedDocumentCount;
    }

    void AddResult(std::unique_ptr<TEvDataShard::TEvReadResult> result) override {
        if (result->GetRowsCount() == 0) {
            return;
        }
        YQL_ENSURE(result->Record.GetResultFormat() == NKikimrDataEvents::EDataFormat::FORMAT_ARROW);
        auto batch = result->GetArrowBatch();
        YQL_ENSURE(batch && batch->num_columns() >= 1);
        auto docIds = std::static_pointer_cast<TArrowArray>(batch->column(0));
        YQL_ENSURE(docIds);
        YQL_ENSURE(docIds->length() == static_cast<int64_t>(result->GetRowsCount()));
        Rows += docIds->length();
        Bytes += docIds->length() * sizeof(TDocId);
        YQL_ENSURE(!MaxKeySet || MaxKey < docIds->Value(0));
        MaxKey = docIds->Value(docIds->length() - 1);
        MaxKeySet = true;
        if (batch->num_columns() > 1) {
            auto array = batch->column(1);
            auto freq_array = std::static_pointer_cast<arrow::UInt32Array>(array);
            YQL_ENSURE(freq_array);
            YQL_ENSURE(freq_array->length() == docIds->length());
            Bytes += freq_array->length() * sizeof(ui32);
            PendingDocumentFrequencies.emplace_back(std::move(freq_array));
        }
        PendingDocumentIds.emplace_back(std::move(docIds));
        UnprocessedDocumentCount += result->GetRowsCount();
    }

    bool MoveToNext() override {
        YQL_ENSURE(!PendingDocumentIds.empty());
        TotalFreq++;
        UnprocessedDocumentPos++;
        UnprocessedDocumentCount--;

        if (UnprocessedDocumentPos == static_cast<i64>(PendingDocumentIds.front()->length())) {
            if (!PendingDocumentFrequencies.empty()) {
                PendingDocumentFrequencies.pop_front();
            }

            PendingDocumentIds.pop_front();
            UnprocessedDocumentPos = 0;
        }

        return UnprocessedDocumentCount > 0;
    }

    ui32 GetLeastDocFrequency() const override {
        YQL_ENSURE(!PendingDocumentFrequencies.empty());
        return PendingDocumentFrequencies.front()->Value(UnprocessedDocumentPos);
    }

    TDocId GetLeastDocId() const override {
        YQL_ENSURE(!PendingDocumentIds.empty());
        return PendingDocumentIds.front()->Value(UnprocessedDocumentPos);
    }

    ui64 GetTotalFrequency() const override {
        return TotalFreq;
    }
};

/**
 * TCompactTokenStream -- streaming buffer for one token's posting list
 * in compacted segment format.
 */
template <typename TDocId>
class TCompactTokenStream: public TTokenStream<TDocId> {
    bool WithFreq = false;
    std::deque<std::unique_ptr<TEvDataShard::TEvReadResult>> Results;
    std::vector<std::unique_ptr<TEvDataShard::TEvReadResult>> DeltaResults;
    size_t ResultIdx = 0;
    size_t RowIdx = 0; // position within Results[ResultIdx]
    size_t DeltaResultIdx = 0;
    size_t DeltaRowIdx = 0;
    bool HasDeltas = false;
    ui64 TotalFreq = 0;

    bool Started = false;
    NFulltext::TMultiDeltaReader Reader;

    NTableIndex::NFulltext::TGen ResumeGen = 0;
    TDocId ResumeMaxId = 0;

    ui64 CurDocId = 0;
    ui32 CurFreq = 0;
    ui64 Bytes = 0;
    ui64 Rows = 0;

    bool StartReader() {
        while (!Started) {
            if (RowIdx > 0 && RowIdx >= Results[ResultIdx]->GetRowsCount()) {
                if (DeltaRowIdx > 0) {
                    DeltaResultIdx++;
                    DeltaRowIdx = 0;
                }
                ResultIdx++;
                RowIdx = 0;
            }
            if (ResultIdx >= Results.size()) {
                if (this->ReadFinished && HasDeltas) {
                    // Deltas may contain items with larger IDs than the last batch, consume them too
                    HasDeltas = false;
                    Reader.SetMaxId((ui64)std::numeric_limits<TDocId>::max());
                    Started = true;
                    Reader.Start();
                    if (Reader.ReadPositive(CurDocId, CurFreq)) {
                        TotalFreq++;
                        break;
                    }
                    FreeReader();
                }
                return false;
            }
            // row = { gen, max_id, added, segment }
            auto row = Results[ResultIdx]->GetCells(RowIdx);
            RowIdx++;
            NTableIndex::NFulltext::TGen gen = row[0].AsValue<NTableIndex::NFulltext::TGen>();
            TDocId maxId = row[1].AsValue<TDocId>();
            bool added = row[2].AsValue<bool>();
            TConstArrayRef<ui8> seg((const ui8*)row[3].Data(), row[3].Size());
            Reader.Add(added, seg);
            if (gen == std::numeric_limits<NTableIndex::NFulltext::TGen>::max()) {
                // This is the last segment, we can start reading, but only up to its maxId
                Reader.SetMaxId((ui64)maxId);
                Started = true;
                Reader.Start();
                if (!Reader.ReadPositive(CurDocId, CurFreq)) {
                    // Segment may be logically empty, then we have to switch to the next one
                    FreeReader();
                } else {
                    TotalFreq++;
                }
            } else {
                // This is a delta segment from updates
                DeltaRowIdx++;
                HasDeltas = true;
            }
        }
        return true;
    }

    void FreeReader() {
        // Only the last segment is static and max_id-partitioned
        Reader.Pop();
        Reader.Stop();
        Started = false;
        YQL_ENSURE(DeltaResultIdx <= ResultIdx);
        while (DeltaResultIdx > 0) {
            // Save DeltaResults separately - we need them alive to handle deltas
            DeltaResults.push_back(std::move(Results.front()));
            Results.pop_front();
            DeltaResultIdx--;
            ResultIdx--;
        }
        if (ResultIdx > 0) {
            Results.erase(Results.begin(), Results.begin()+ResultIdx);
            ResultIdx = 0;
        }
        if (!HasDeltas && DeltaResults.size()) {
            DeltaResults.clear();
        }
    }
public:
    TCompactTokenStream(bool withFreq): WithFreq(withFreq) {
        Reader.Reset(WithFreq, std::is_signed<TDocId>::value);
    }

    bool IsEof() override {
        StartReader();
        return !Started && this->ReadFinished;
    }

    TVector<TCell> GetResumeKey() const override {
        return {TCell::Make(ResumeGen), TCell::Make(ResumeMaxId)};
    }

    std::pair<ui64, ui64> GetStats() const override {
        return {Rows, Bytes};
    }

    std::optional<ui64> GetCompletePostingBound() const override {
        // Each encoded ID takes at least one byte, even in a delta segment.
        return this->ReadFinished ? std::optional<ui64>{Bytes} : std::nullopt;
    }

    typename TTokenStream<TDocId>::TProbeSample Sample(size_t term) const override {
        if (this->ReadFinished) {
            return {true, -static_cast<double>(Bytes), term};
        }
        // Static segments hold comparable numbers of IDs. More key space per
        // segment suggests a sparser list. Unsigned subtraction also handles signed keys crossing zero.
        using TUnsigned = std::make_unsigned_t<TDocId>;
        const auto span = static_cast<TUnsigned>(ResumeMaxId) - static_cast<TUnsigned>(CurDocId);
        return {false, static_cast<double>(span) / std::max<ui64>(1, Rows), term};
    }

    ui32 GetUnprocessedDocumentCount() const override {
        return Started ? 1 : 0; // absolute number seems to be not required
    }

    void AddResult(std::unique_ptr<TEvDataShard::TEvReadResult> result) override {
        if (result->GetRowsCount() == 0) {
            return;
        }
        YQL_ENSURE(result->Record.GetResultFormat() == NKikimrDataEvents::EDataFormat::FORMAT_CELLVEC);
        Rows += result->GetRowsCount();
        for (size_t i = 0; i < result->GetRowsCount(); i++) {
            for (auto& cell: result->GetCells(i)) {
                Bytes += cell.Size();
            }
        }
        auto lastRow = result->GetCells(result->GetRowsCount()-1);
        // row = { gen, max_id, added, segment }
        ResumeGen = lastRow[0].AsValue<NTableIndex::NFulltext::TGen>();
        ResumeMaxId = lastRow[1].AsValue<TDocId>();
        Results.push_back(std::move(result));
        StartReader();
    }

    bool MoveToNext() override {
        if (!Started) {
            return StartReader();
        }
        if (!Reader.ReadPositive(CurDocId, CurFreq)) {
            FreeReader();
            return StartReader();
        }
        TotalFreq++;
        return true;
    }

    TDocId GetLeastDocId() const override {
        return (TDocId)CurDocId;
    }

    ui32 GetLeastDocFrequency() const override {
        return CurFreq;
    }

    ui64 GetTotalFrequency() const override {
        return TotalFreq;
    }
};

/**
 * TWordReadState -- per-query-token read state for the posting table.
 *
 * Each token extracted from the search query gets a TWordReadState that
 * manages its range reads against the posting table.  The posting table key
 * is (token, doc_id), so reading all documents for a token means scanning the
 * range [token, 0] .. [token, +inf).  Because the table is partitioned across
 * shards, BuildRangesToRead() splits this range using GetRangePartitioning()
 * into per-shard sub-ranges stored in RangesToRead.
 *
 * Key fields:
 *   - WordIndex: position of this token in the Words[] vector (also the stream
 *     index for the merge algorithm).
 *   - Word: the tokenized search term string.
 *   - StartReadKeyFrom: resume point after a completed shard read; set to
 *     maxDocId+1 so the next BuildRangesToRead() continues from where we left off.
 *   - Frequency: total frequency from the read source (used for IDF and
 *     imbalance detection).
 */
template <typename TDocId>
class TWordReadState : public TSimpleRefCount<TWordReadState<TDocId>> {
public:
    const ui64 WordIndex;
    TString Word;
    bool PendingRead = false;
    TIntrusivePtr<TIndexTableImplReader> Reader;
    std::deque<std::pair<ui64, TOwnedTableRange>> RangesToRead;
    ui32 Frequency = 0;

    TCell TokenCell;
    // Leading prefix key cells of the posting table (a per-query binding owned by the source).
    // Empty for a non-prefixed index. Prepended to every posting read key.
    TConstArrayRef<TCell> Prefix;
    TOwnedTableRange WordKeyCells;
    // Set from the `+term` query syntax: a required (Lucene MUST) term that every
    // matching document must contain.
    bool Required = false;
    TVector<TCell> StartReadKeyFrom;
    // at the start we begin with the inclusive boundary
    bool StartReadKeyFromInclusive = true;

    using TPtr = TIntrusivePtr<TWordReadState<TDocId>>;

    explicit TWordReadState(ui64 wordIndex, const TString& word, const TIntrusivePtr<TIndexTableImplReader>& reader,
        TConstArrayRef<TCell> prefix)
        : WordIndex(wordIndex)
        , Word(word)
        , Reader(reader)
        , TokenCell(Word.data(), Word.size())
        , Prefix(prefix)
    {
        BuildRangesToRead();
    }

    TOwnedTableRange GetWordKeyCells() const {
        return WordKeyCells;
    }

    TTableRange GetPoint() const {
        return TTableRange(WordKeyCells);
    }

    std::pair<ui64, std::unique_ptr<TEvDataShard::TEvRead>> BuildNextRangeToRead(ui64 readId) {
        YQL_ENSURE(!RangesToRead.empty());
        auto [shardId, range] = RangesToRead.front();
        RangesToRead.pop_front();
        return std::make_pair(shardId, Reader->GetReadRequest(readId, range));
    }

    std::pair<ui64, std::unique_ptr<TEvDataShard::TEvRead>> ScheduleNextRead(ui64 readId) {
        if (!RangesToRead.empty()) {
            return BuildNextRangeToRead(readId);
        }

        return std::make_pair(0, nullptr);
    }

    void BuildRangesToRead() {
        RangesToRead.clear();

        TVector<TCell> prefixed(Prefix.begin(), Prefix.end());
        prefixed.push_back(TCell(Word.data(), Word.size()));

        // Resume process expects a single range, maybe split across shards
        TVector<TCell> fromCells = prefixed;
        if (StartReadKeyFrom.size()) {
            fromCells.insert(fromCells.end(), StartReadKeyFrom.begin(), StartReadKeyFrom.end());
        }
        TVector<TCell> toCells = prefixed;
        auto range = TTableRange(fromCells, StartReadKeyFromInclusive, toCells, false /*toInclusive*/);

        auto rangePartition = Reader->GetRangePartitioning(range);
        for(const auto& [shardId, range] : rangePartition) {
            RangesToRead.emplace_back(shardId, std::move(range));
        }
    }
};

/**
 * IMergeAlgorithm -- base interface for merging sorted posting lists.
 *
 * Subclasses consume TTokenStream entries (one stream per query token)
 * and emit batches of TDocumentInfo for documents that satisfy the match
 * criteria (AND / OR with minimum_should_match).
 *
 * Key state:
 *   - Streams[]: one TTokenStream per token.
 *   - MinShouldMatch: minimum number of tokens a document must match.
 *   - FinishedTokens: count of streams that have been fully consumed.
 *   - WithFrequencies: whether to extract term frequencies for BM25 scoring.
 *
 * The merge is incremental: FindMatches() returns whatever matches can be
 * determined from the data currently buffered.  New data is fed via AddResult().
 * Done() returns true when no more matches can ever be produced.
 */
template <typename TDocId>
class IMergeAlgorithm {
protected:
    using THeapEntry = TDocIdHeapEntry<TDocId>;
    using TDocInfoPtr = typename TDocumentInfo<TDocId>::TPtr;

    std::vector<std::unique_ptr<TTokenStream<TDocId>>> Streams;
    ui64 TokenCount;
    ui64 MinShouldMatch;
    typename THeapEntry::TEquals DocIdEquals;
    typename THeapEntry::TCompare DocIdCompare;
    const bool WithFrequencies;
    ui64 FinishedTokens = 0;
    bool PendingCancellation = false;
    std::vector<ui32> MatchedTokens;

public:

    IMergeAlgorithm(std::vector<std::unique_ptr<TTokenStream<TDocId>>>&& streams, ui64 minShouldMatch, bool withFrequencies, const TConstArrayRef<NScheme::TTypeInfo>& keyColumnTypes)
        : Streams(std::move(streams))
        , TokenCount(Streams.size())
        , MinShouldMatch(minShouldMatch > Streams.size() ? Streams.size() : minShouldMatch)
        , DocIdEquals(typename THeapEntry::TEquals(keyColumnTypes))
        , DocIdCompare(typename THeapEntry::TCompare(keyColumnTypes))
        , WithFrequencies(withFrequencies)
    {
    }

    virtual void AddResult(ui64 tokenIndex, std::unique_ptr<TEvDataShard::TEvReadResult> msg) = 0;

    TVector<TCell> GetResumeKey(ui64 tokenIndex) {
        YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
        auto& stream = Streams[tokenIndex];
        return stream->GetResumeKey();
    }

    virtual void FinishTokenStream(ui64 tokenIndex) = 0;

    virtual bool Done() const = 0;

    virtual bool TermDone(ui64) const {
        return Done();
    }

    bool TakePendingCancellation() {
        return std::exchange(PendingCancellation, false);
    }

    virtual bool NeedsInput(ui64 tokenIndex) const {
        YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
        return Streams[tokenIndex]->GetUnprocessedDocumentCount() == 0 && !TermDone(tokenIndex);
    }

    std::pair<ui64, ui64> GetStats() const {
        std::pair<ui64, ui64> total = {0, 0};
        for(const auto& stream: Streams) {
            auto stats = stream->GetStats();
            total.first += stats.first;
            total.second += stats.second;
        }

        return total;
    }

    ui64 GetStreamTotalFrequency(ui64 tokenIndex) const {
        YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
        YQL_ENSURE(Streams[tokenIndex]->IsEof());
        return Streams[tokenIndex]->GetTotalFrequency();
    }

    ui64 GetStreamCount() const {
        return TokenCount;
    }

    virtual std::vector<TDocInfoPtr> FindMatches(size_t maxMatches) = 0;
    virtual ~IMergeAlgorithm() = default;
};


/**
 * TAndOptimizedMergeAlgorithm -- leapfrog merge for strict AND semantics.
 *
 * All tokens must match (MinShouldMatch == TokenCount).  This algorithm avoids
 * the overhead of a full priority queue by maintaining a simple ReadyStreams
 * deque.  The core loop picks a candidate doc_id and "jumps" each other stream
 * to that candidate:
 *
 *   1. Take the front stream's least doc_id as candidate.
 *   2. For each remaining ready stream, call JumpToBest():
 *      - If stream's current doc_id == candidate: match (return 0).
 *      - If stream's current doc_id > candidate: the old candidate is
 *        impossible; adopt the new (larger) doc_id as candidate and restart
 *        matching from scratch (return 1).
 *      - If stream is exhausted trying to reach candidate: this stream
 *        needs more data (return -1).
 *   3. When all streams agree on the same doc_id, emit a match.
 *
 * Unscored searches stop at the first exhausted stream. Scoring requires
 * reading all postings to compute document frequencies.
 *
 * When a query retains a residual postfilter, unscored searches may probe a
 * selective subset of posting streams first and fall back to the full
 * intersection after a bounded number of candidates.
 *
 * The "ready" concept: a stream is "ready" when it has buffered data to read.
 * Streams without data are implicitly waiting for the next TEvReadResult.
 */
template <typename TDocId>
class TAndOptimizedMergeAlgorithm : public IMergeAlgorithm<TDocId> {
    using TBase = IMergeAlgorithm<TDocId>;
    using TDocInfoPtr = typename TBase::TDocInfoPtr;
    using TBase::Streams;
    using TBase::TokenCount;
    using TBase::FinishedTokens;
    using TBase::MatchedTokens;
    using TBase::WithFrequencies;

    std::deque<ui32> ReadyStreams;
    std::deque<ui32> PausedReady;
    TVector<size_t> ProbeTerms;
    std::vector<bool> ProbeTermSet;
    const bool StopOnFirstEof;
    size_t ProbeBudget = FulltextProbeCandidateBudget;
    bool SelectProbePending = false;
    bool ProbeActive = false;

    bool IsActiveTerm(ui32 term) const {
        return !ProbeActive || ProbeTermSet[term];
    }

    size_t ActiveTermCount() const {
        return ProbeActive ? ProbeTerms.size() : static_cast<size_t>(TokenCount);
    }

    void PushReady(ui32 term) {
        if (IsActiveTerm(term)) {
            ReadyStreams.push_back(term);
        } else {
            PausedReady.push_back(term);
        }
    }

    void NoteEof() {
        if (StopOnFirstEof && TokenCount > 1) {
            this->PendingCancellation = true;
        }
        FinishedTokens++;
    }

    void OnStreamEof(TTokenStream<TDocId>& stream) {
        if (stream.IsEof()) {
            NoteEof();
        }
    }

    void StartProbe(TVector<size_t>&& terms) {
        ProbeTerms = std::move(terms);
        ProbeTermSet.assign(TokenCount, false);
        for (size_t term : ProbeTerms) {
            ProbeTermSet[term] = true;
        }
        ProbeActive = true;
        ProbeBudget = FulltextProbeCandidateBudget;
        std::deque<ui32> activeReady;
        while (!ReadyStreams.empty()) {
            ui32 term = ReadyStreams.front();
            ReadyStreams.pop_front();
            if (ProbeTermSet[term]) {
                activeReady.push_back(term);
            } else {
                PausedReady.push_back(term);
            }
        }
        ReadyStreams.swap(activeReady);
    }

    void RestoreFullTerms() {
        ProbeActive = false;
        ProbeTermSet.clear();
        ProbeTerms.clear();
        while (!PausedReady.empty()) {
            ReadyStreams.push_back(PausedReady.front());
            PausedReady.pop_front();
        }
    }

    void SelectProbeTerms() {
        constexpr ui64 ProbeSparsityFactor = 4;
        TVector<size_t> complete;
        for (size_t term = 0; term < Streams.size(); ++term) {
            if (Streams[term]->GetCompletePostingBound()) {
                complete.push_back(term);
            }
        }
        // Complete postings are already buffered, so intersecting them first
        // avoids touching the remaining unread posting lists.
        if (!complete.empty() && complete.size() < Streams.size()) {
            StartProbe(std::move(complete));
            return;
        }
        // Otherwise prefer a sparse prefix of incomplete streams when their
        // selectivity clearly differs from the densest posting.
        TVector<typename TTokenStream<TDocId>::TProbeSample> samples;
        for (size_t term = 0; term < Streams.size(); ++term) {
            if (!Streams[term]->GetCompletePostingBound()) {
                samples.push_back(Streams[term]->Sample(term));
            }
        }
        if (samples.size() < 2) {
            return;
        }
        Sort(samples, [](const auto& a, const auto& b) { return a.Priority > b.Priority; });
        const double densest = std::max(1.0, samples.back().Priority);
        TVector<size_t> selected;
        for (const auto& sample : samples) {
            if (sample.Priority <= ProbeSparsityFactor * densest) {
                break;
            }
            selected.push_back(sample.Term);
        }
        if (!selected.empty() && selected.size() < Streams.size()) {
            StartProbe(std::move(selected));
        }
    }

public:
    TAndOptimizedMergeAlgorithm(std::vector<std::unique_ptr<TTokenStream<TDocId>>>&& streams,
        bool withFrequencies, bool allowProbe, const TConstArrayRef<NScheme::TTypeInfo>& keyColumnTypes)
        : TBase(std::move(streams), std::numeric_limits<ui64>::max(), withFrequencies, keyColumnTypes)
        , StopOnFirstEof(!withFrequencies)
    {
        SelectProbePending = allowProbe && !WithFrequencies && Streams.size() > 1;
    }

    bool NeedsInput(ui64 tokenIndex) const override {
        YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
        if (ProbeActive && !ProbeTermSet[tokenIndex]) {
            return false;
        }
        return TBase::NeedsInput(tokenIndex);
    }

    void AddResult(ui64 tokenIndex, std::unique_ptr<TEvDataShard::TEvReadResult> msg) override {
        if (msg->GetRowsCount() == 0) {
            return;
        }

        YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
        auto& stream = Streams[tokenIndex];
        bool wasEmpty = stream->GetUnprocessedDocumentCount() == 0;
        stream->AddResult(std::move(msg));
        if (wasEmpty && stream->GetUnprocessedDocumentCount() > 0) {
            PushReady(tokenIndex);
        }
    }

    void FinishTokenStream(ui64 tokenIndex) override {
        YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
        auto& stream = Streams[tokenIndex];
        bool wasEmpty = stream->GetUnprocessedDocumentCount() == 0;
        stream->SetReadFinished();
        if (stream->IsEof()) {
            NoteEof();
        } else if (wasEmpty) {
            // Compact token may become non-empty after it's marked with ReadFinished
            PushReady(tokenIndex);
        }
    }

    bool Done() const override {
        return StopOnFirstEof ? FinishedTokens > 0 : FinishedTokens == TokenCount;
    }

    // Move all currently matched streams past their current entry.
    // If a stream runs out of buffered data it leaves ReadyStreams (waits for
    // more TEvReadResult); if it's fully exhausted, FinishedTokens increments.
    void AdvanceStreams() {
        for(ui32 tokenIndex : MatchedTokens) {
            YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
            auto& stream = Streams[tokenIndex];
            if (bool hasMore = stream->MoveToNext(); hasMore) {
                PushReady(tokenIndex);
            }
            OnStreamEof(*stream);
        }
        MatchedTokens.clear();
    }

    void ConsumeRest() {
        if (StopOnFirstEof) {
            return;
        }
        for(ui32 tokenIndex : ReadyStreams) {
            MatchedTokens.push_back(tokenIndex);
        }
        ReadyStreams.clear();
        for(ui32 tokenIndex : MatchedTokens) {
            YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
            auto& stream = Streams[tokenIndex];
            while (stream->MoveToNext()) {
            }
            OnStreamEof(*stream);
        }
        MatchedTokens.clear();
    }

    // Advance a single stream until its doc_id >= candidate.
    // Returns: 0 = exact match, 1 = found larger doc_id (candidate updated),
    //         -1 = stream needs more data.
    int JumpToBest(TDocId& candidate) {
        ui32 tokenIndex = ReadyStreams.front();
        ReadyStreams.pop_front();

        YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
        auto& stream = Streams[tokenIndex];
        do {
            TDocId leastDocId = stream->GetLeastDocId();
            if (leastDocId == candidate) {
                MatchedTokens.push_back(tokenIndex);
                return 0;
            } else if (leastDocId > candidate) {
                AdvanceStreams();
                MatchedTokens.push_back(tokenIndex);
                candidate = std::move(leastDocId);
                return 1;
            }

            if (bool hasMore = stream->MoveToNext(); !hasMore) {
                OnStreamEof(*stream);
                return -1;
            }

        } while (true);
    }

    std::vector<TDocInfoPtr> FindMatches(size_t maxMatches) override {
        if (FinishedTokens > 0) {
            ConsumeRest();
            return std::vector<TDocInfoPtr>();
        }

        if (SelectProbePending) {
            if (Done()) {
                ConsumeRest();
                return std::vector<TDocInfoPtr>();
            }
            bool allBuffered = true;
            for (const auto& stream : Streams) {
                if (!stream->GetUnprocessedDocumentCount()) {
                    allBuffered = false;
                    break;
                }
            }
            if (!allBuffered) {
                return {};
            }
            SelectProbeTerms();
            SelectProbePending = false;
        }

        std::vector<TDocInfoPtr> matches;
        while (matches.size() < maxMatches && MatchedTokens.size() + ReadyStreams.size() == ActiveTermCount()) {
            YQL_ENSURE(ReadyStreams.size() > 0, "ReadyStreams must be non-empty");
            if (MatchedTokens.empty()) {
                MatchedTokens.push_back(ReadyStreams.front());
                ReadyStreams.pop_front();
            }

            YQL_ENSURE(MatchedTokens.back() < Streams.size(), "Matched token index out of bounds");
            TDocId candidate = Streams[MatchedTokens.back()]->GetLeastDocId();

            while (!ReadyStreams.empty() && !Done()) {
                int compareSign = JumpToBest(candidate);
                if (compareSign < 0) {
                    break;
                } else if (compareSign >= 0) {
                    continue;
                }
            }

            if (MatchedTokens.size() < ActiveTermCount() || FinishedTokens > 0) {
                break;
            }

            auto match = MakeIntrusive<TDocumentInfo<TDocId>>(candidate);
            if (WithFrequencies) {
                match->TokenFrequencies.resize(TokenCount, 0);
                for (ui32 tokenIndex : MatchedTokens) {
                    YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
                    match->TokenFrequencies[tokenIndex] = Streams[tokenIndex]->GetLeastDocFrequency();
                }
            }

            const bool probeMatch = ProbeActive;
            AdvanceStreams();
            if (probeMatch && --ProbeBudget == 0) {
                RestoreFullTerms();
            }

            matches.push_back(std::move(match));
        }

        if (FinishedTokens > 0) {
            ConsumeRest();
        }

        return matches;
    }
};

using TRegexPostingExpr = NFulltext::TRegexCandidateExpr<size_t>;

TRegexPostingExpr BindRegexTerms(const NFulltext::TRegexCandidates& expr, const auto& wordIndex) {
    TRegexPostingExpr bound{.Op = expr.Op};
    if (expr.Op == TRegexPostingExpr::EOp::Term) {
        bound.Term = wordIndex(expr.Term);
    }
    bound.Children.reserve(expr.Children.size());
    for (const auto& child : expr.Children) {
        bound.Children.push_back(BindRegexTerms(child, wordIndex));
    }
    return bound;
}

// Each branch owns its streams. General Boolean expressions and shared terms use the heap merge.
static TVector<TVector<size_t>> DisjointRegexBranches(const TVector<TRegexPostingExpr>& patterns, size_t tokenCount) {
    using EOp = TRegexPostingExpr::EOp;
    if (patterns.size() != 1 || patterns.front().Op != EOp::Or) {
        return {};
    }
    TVector<TVector<size_t>> branches;
    std::vector<bool> seen(tokenCount);
    bool hasIntersection = false;
    for (const auto& branch : patterns.front().Children) {
        if (branch.Op != EOp::Term && (branch.Op != EOp::And || branch.Children.empty() ||
                !AllOf(branch.Children, [](const auto& child) { return child.Op == EOp::Term; }))) {
            return {};
        }
        auto& terms = branches.emplace_back();
        branch.ForEachTerm([&](size_t term) { terms.push_back(term); });
        hasIntersection |= terms.size() > 1;
        for (size_t term : terms) {
            if (seen[term]) {
                return {};
            }
            seen[term] = true;
        }
    }
    if (!hasIntersection || !AllOf(seen, [](bool present) { return present; })) {
        return {};
    }
    return branches;
}

// A disjoint OR merges the ascending heads of several intersections and emits
// an ID once when multiple branches agree.
template <typename TDocId>
class TDisjointAndOptimizedMergeAlgorithm final : public IMergeAlgorithm<TDocId> {
    using TBase = IMergeAlgorithm<TDocId>;
    using TDocInfoPtr = typename TBase::TDocInfoPtr;
    using TBase::Streams;

    struct TBranch {
        TVector<size_t> Terms;
        std::optional<TDocId> Head;
        bool Finished = false;
    };
    TVector<TBranch> Branches;
    TVector<size_t> BranchByTerm;

    void CheckEof(size_t term) {
        if (Streams[term]->IsEof()) {
            auto& branch = Branches[BranchByTerm[term]];
            branch.Finished = true;
            if (branch.Terms.size() > 1) {
                this->PendingCancellation = true;
            }
        }
    }

    bool Advance(size_t term) {
        if (Streams[term]->MoveToNext()) {
            return true;
        }
        CheckEof(term);
        return false;
    }

    std::optional<TDocId> Intersect(TBranch& branch) {
        TDocId target = std::numeric_limits<TDocId>::lowest();
        size_t equal = 0;
        // A full turn at the same ID proves a match. An empty buffer needs more input.
        while (!branch.Finished) {
            for (size_t term : branch.Terms) {
                auto& stream = *Streams[term];
                if (!stream.GetUnprocessedDocumentCount()) {
                    return {};
                }
                auto id = stream.GetLeastDocId();
                while (id < target) {
                    if (!Advance(term)) {
                        return {};
                    }
                    id = stream.GetLeastDocId();
                }
                if (id > target) {
                    target = id;
                    equal = 0;
                }
                if (++equal == branch.Terms.size()) {
                    return target;
                }
            }
        }
        return {};
    }

    void Consume(TBranch& branch) {
        branch.Head.reset();
        for (size_t term : branch.Terms) {
            if (!Advance(term) && branch.Finished) {
                break;
            }
        }
    }

    std::optional<TDocId> PopMatch() {
        if (Branches.size() == 1) {
            auto& branch = Branches.front();
            auto match = Intersect(branch);
            if (match) {
                Consume(branch);
            }
            return match;
        }

        std::optional<TDocId> next;
        bool waiting = false;
        for (auto& branch : Branches) {
            if (branch.Finished) {
                continue;
            }
            if (!branch.Head) {
                branch.Head = Intersect(branch);
                if (!branch.Head) {
                    waiting |= !branch.Finished;
                    continue;
                }
            }
            if (!next || *branch.Head < *next) {
                next = branch.Head;
            }
        }
        // Advance independent intersections together, but emit only once every live head is known.
        if (waiting) {
            return {};
        }
        if (next) {
            for (auto& branch : Branches) {
                if (branch.Head == next) {
                    Consume(branch);
                }
            }
        }
        return next;
    }

public:
    TDisjointAndOptimizedMergeAlgorithm(std::vector<std::unique_ptr<TTokenStream<TDocId>>>&& streams,
        TVector<TVector<size_t>>&& branches, const TConstArrayRef<NScheme::TTypeInfo>& keyColumnTypes)
        : TBase(std::move(streams), std::numeric_limits<ui64>::max(), false, keyColumnTypes)
        , BranchByTerm(Streams.size())
    {
        for (auto& terms : branches) {
            for (size_t term : terms) {
                BranchByTerm[term] = Branches.size();
            }
            Branches.push_back({.Terms = std::move(terms)});
        }
    }

    void AddResult(ui64 term, std::unique_ptr<TEvDataShard::TEvReadResult> msg) override {
        Streams[term]->AddResult(std::move(msg));
    }

    void FinishTokenStream(ui64 term) override {
        Streams[term]->SetReadFinished();
        CheckEof(term);
    }

    bool TermDone(ui64 term) const override {
        return Branches[BranchByTerm[term]].Finished;
    }

    bool Done() const override {
        return AllOf(Branches, [](const auto& branch) { return branch.Finished; });
    }

    std::vector<TDocInfoPtr> FindMatches(size_t maxMatches) override {
        std::vector<TDocInfoPtr> matches;
        while (matches.size() < maxMatches) {
            auto id = PopMatch();
            if (!id) {
                break;
            }
            matches.emplace_back(MakeIntrusive<TDocumentInfo<TDocId>>(*id));
        }
        return matches;
    }
};

/**
 * TDefaultMergeAlgorithm -- min-heap merge for OR / minimum_should_match.
 *
 * Maintains a priority queue (min-heap by doc_id) containing the current
 * entry from each active stream.  FindMatches() repeatedly:
 *
 *   1. Pop the smallest doc_id.
 *   2. Pop all other entries with the same doc_id (they come from different
 *      token streams matching the same document).
 *   3. If the number of matching streams >= MinShouldMatch, emit a match.
 *   4. Advance each consumed stream and re-insert into the heap.
 *
 * An unscored regex merge can finish once the remaining streams cannot satisfy
 * its posting expression. Scoring needs the full stream frequencies.
 */
template <typename TDocId>
class TDefaultMergeAlgorithm : public IMergeAlgorithm<TDocId> {
    using TBase = IMergeAlgorithm<TDocId>;
    using THeapEntry = typename TBase::THeapEntry;
    using TDocInfoPtr = typename TBase::TDocInfoPtr;
    using TBase::Streams;
    using TBase::TokenCount;
    using TBase::MinShouldMatch;
    using TBase::FinishedTokens;
    using TBase::DocIdCompare;
    using TBase::DocIdEquals;
    using TBase::WithFrequencies;

    std::priority_queue<THeapEntry, TStackVec<THeapEntry, 64>, typename THeapEntry::TCompare> MergeQueue;
    std::vector<bool> RequiredTokens;
    size_t RequiredCount = 0;
    TVector<TRegexPostingExpr> RegexPatterns;
    std::vector<bool> Present;
    const bool CanFinishRegexEarly;
    bool RegexExhausted = false;

    bool MatchesRegexPatterns(const auto& hasTerm) const {
        return AllOf(RegexPatterns, [&](const auto& pattern) { return pattern.Matches(hasTerm); });
    }

    void OnTokenEof(size_t tokenIndex) {
        ++FinishedTokens;
        // An unread or buffered posting can still match a future document.
        if (CanFinishRegexEarly && (RequiredTokens[tokenIndex] ||
                !MatchesRegexPatterns([&](size_t term) { return !Streams[term]->IsEof(); }))) {
            RegexExhausted = true;
            this->PendingCancellation = true;
        }
    }

    // The heap groups all posting streams for a document before this check.
    bool MatchesRegex(const std::vector<size_t>& matchedTokens) {
        if (RegexPatterns.empty()) {
            return true;
        }
        for (size_t index : matchedTokens) {
            Present[index] = true;
        }
        const bool matches = MatchesRegexPatterns([&](size_t index) { return Present[index]; });
        for (size_t index : matchedTokens) {
            Present[index] = false;
        }
        return matches;
    }

public:
    TDefaultMergeAlgorithm(std::vector<std::unique_ptr<TTokenStream<TDocId>>>&& streams,
        std::vector<bool>&& requiredTokens, ui64 minShouldMatch, TVector<TRegexPostingExpr>&& regexPatterns,
        bool withFrequencies, bool compactUnscored, const TConstArrayRef<NScheme::TTypeInfo>& keyColumnTypes)
        : TBase(std::move(streams), minShouldMatch, withFrequencies, keyColumnTypes)
        , MergeQueue(DocIdCompare)
        , RequiredTokens(std::move(requiredTokens))
        , RegexPatterns(std::move(regexPatterns))
        , Present(RegexPatterns.empty() ? 0 : TokenCount)
        , CanFinishRegexEarly(compactUnscored && !RegexPatterns.empty())
    {
        YQL_ENSURE(RequiredTokens.size() == Streams.size());
        for (bool& req: RequiredTokens) {
            RequiredCount += (req ? 1 : 0);
        }
    }

    void AddResult(ui64 tokenIndex, std::unique_ptr<TEvDataShard::TEvReadResult> msg) override {
        if (msg->GetRowsCount() == 0) {
            return;
        }

        YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
        auto& stream = Streams[tokenIndex];
        bool wasEmpty = stream->GetUnprocessedDocumentCount() == 0;
        stream->AddResult(std::move(msg));
        if (wasEmpty && stream->GetUnprocessedDocumentCount() > 0) {
            MergeQueue.push(THeapEntry(tokenIndex, stream->GetLeastDocId()));
        }
    }

    void FinishTokenStream(ui64 tokenIndex) override {
        YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
        auto& stream = Streams[tokenIndex];
        bool wasEmpty = stream->GetUnprocessedDocumentCount() == 0;
        stream->SetReadFinished();
        if (stream->IsEof()) {
            OnTokenEof(tokenIndex);
        } else if (wasEmpty && stream->GetUnprocessedDocumentCount() > 0) {
            MergeQueue.push(THeapEntry(tokenIndex, stream->GetLeastDocId()));
        }
    }

    virtual bool Done() const override {
        return RegexExhausted || FinishedTokens == TokenCount;
    }

    std::vector<TDocInfoPtr> FindMatches(size_t maxMatches) override {
        std::vector<TDocInfoPtr> matches;
        std::vector<size_t> matchedTokens;
        size_t matchedRequired = 0;
        while (!RegexExhausted && matches.size() < maxMatches && !MergeQueue.empty() &&
                MergeQueue.size() + FinishedTokens == TokenCount) {
            THeapEntry doc = std::move(MergeQueue.top());
            matchedTokens.clear();
            matchedTokens.push_back(doc.WordIndex);
            matchedRequired = (RequiredTokens[doc.WordIndex] ? 1 : 0);

            MergeQueue.pop();
            while(!MergeQueue.empty() && DocIdEquals(doc, MergeQueue.top())) {
                auto tokenIndex = MergeQueue.top().WordIndex;
                matchedTokens.push_back(tokenIndex);
                matchedRequired += (RequiredTokens[tokenIndex] ? 1 : 0);
                MergeQueue.pop();
            }

            if (matchedTokens.size() >= MinShouldMatch && matchedRequired >= RequiredCount && MatchesRegex(matchedTokens)) {
                auto match = MakeIntrusive<TDocumentInfo<TDocId>>(doc.DocId);
                if (WithFrequencies) {
                    match->TokenFrequencies.resize(TokenCount, 0);
                    for (ui32 tokenIndex : matchedTokens) {
                        YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
                        match->TokenFrequencies[tokenIndex] = Streams[tokenIndex]->GetLeastDocFrequency();
                    }
                }
                matches.push_back(std::move(match));
            }

            for (ui32 tokenIndex : matchedTokens) {
                YQL_ENSURE(tokenIndex < Streams.size(), "Token index out of bounds");
                auto& token = Streams[tokenIndex];
                if (bool hasMore = token->MoveToNext(); hasMore) {
                    MergeQueue.push(THeapEntry(tokenIndex, token->GetLeastDocId()));
                }

                if (token->IsEof()) {
                    OnTokenEof(tokenIndex);
                }
            }
        }

        return matches;
    }
};

/**
 * TDocsTableReader -- reader for the docs table (indexImplDocsTable).
 *
 * Schema: key = (doc_id), value = (doc_length).
 * Used in relevance mode to fetch per-document lengths needed by BM25's
 * length normalization factor: K1 * (1 - B + B * |d| / avgdl).
 *
 * Reads use Arrow format for batch efficiency (doc_id Uint64, length Uint32).
 */
class TDocsTableReader : public TTableReader<TDocsTableReader> {
    NKqpProto::EKqpFullTextIndexType IndexType;
public:
    TDocsTableReader(const NKqpProto::EKqpFullTextIndexType& indexType,
        const TIntrusivePtr<TKqpCounters>& counters,
        const TTableId& tableId,
        const TString& tablePath,
        const IKqpGateway::TKqpSnapshot& snapshot,
        const TString& logPrefix,
        const TString& database,
        const TString& poolId,
        const TVector<NScheme::TTypeInfo>& keyColumnTypes,
        const TVector<NScheme::TTypeInfo>& resultColumnTypes,
        const TVector<i32>& resultColumnIds)
        : TTableReader(counters, tableId, tablePath, snapshot, logPrefix, database, poolId, keyColumnTypes, resultColumnTypes, resultColumnIds)
        , IndexType(indexType)
    {}

    static TIntrusivePtr<TDocsTableReader> FromSettings(
        const TIntrusivePtr<TKqpCounters>& counters,
        const IKqpGateway::TKqpSnapshot& snapshot,
        const TString& logPrefix,
        const NKikimrKqp::TKqpFullTextSourceSettings* settings,
        bool withRelevance)
    {
        if (!withRelevance) {
            return nullptr;
        }

        int docsPos = settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextRelevance ? 1 : 0;
        YQL_ENSURE(settings->GetIndexTables().size() > docsPos);
        auto& info = settings->GetIndexTables(docsPos);
        YQL_ENSURE(info.GetTable().GetPath().EndsWith(DocsTable));
        auto& columns = info.GetColumns();
        auto& keyColumns = info.GetKeyColumns();

        TVector<NScheme::TTypeInfo> keyColumnTypes;
        TVector<NScheme::TTypeInfo> resultKeyColumnTypes;
        TVector<i32> resultKeyColumnIds;

        i32 docLengthColumnIndex = -1;
        NScheme::TTypeInfo docLengthColumnType;
        for (const auto& column : columns) {
            if (column.GetName() == DocLengthColumn) {
                docLengthColumnIndex = column.GetId();
                docLengthColumnType = NScheme::TypeInfoFromProto(
                    column.GetTypeId(), column.GetTypeInfo());
            }
        }

        for (const auto& column : keyColumns) {
            keyColumnTypes.push_back(NScheme::TypeInfoFromProto(
                column.GetTypeId(), column.GetTypeInfo()));
            resultKeyColumnTypes.push_back(keyColumnTypes.back());
            resultKeyColumnIds.push_back(column.GetId());
        }

        bool useArrowFormat = false;

        // arrow format is only supported when key is a single int column.
        // doc_id (Uint64|Int64|Uint32|Int32), [freq (Uint32)]
        if (resultKeyColumnTypes.size() == 1) {
            auto typeId = resultKeyColumnTypes[0].GetTypeId();
            useArrowFormat =
                typeId == NScheme::NTypeIds::Uint64 ||
                typeId == NScheme::NTypeIds::Int64  ||
                typeId == NScheme::NTypeIds::Uint32 ||
                typeId == NScheme::NTypeIds::Int32;
        }

        YQL_ENSURE(useArrowFormat);

        YQL_ENSURE(docLengthColumnIndex != -1);
        resultKeyColumnTypes.push_back(docLengthColumnType);
        resultKeyColumnIds.push_back(docLengthColumnIndex);

        auto reader = MakeIntrusive<TDocsTableReader>(
            settings->GetIndexType(), counters,
            FromProto(info.GetTable()), info.GetTable().GetPath(), snapshot, logPrefix,
                settings->GetDatabase(), settings->GetPoolId(),
                keyColumnTypes, resultKeyColumnTypes, resultKeyColumnIds);
        reader->SetUseArrowFormat(useArrowFormat);
        return reader;
    }

    ui64 GetDocumentLength(const TConstArrayRef<TCell>& row) const {
        switch (IndexType) {
            case NKqpProto::EKqpFullTextIndexType::EKqpFullTextRelevance:
            case NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance:
                return row[GetResultColumnTypes().size() - 1].AsValue<ui32>();
            default:
                return 0;
        }
    }
};

/**
 * TStatsTableReader -- reader for the stats table (indexImplStatsTable).
 *
 * Schema: key = (partition_id Uint32), value = (doc_count Uint64, sum_doc_length Uint64).
 * Stores corpus-wide aggregate statistics.  Read once at startup (via
 * GetTotalStatsRequest) to populate DocCount and SumDocLength in TQueryCtx
 * for BM25's average document length computation.
 */
class TStatsTableReader : public TTableReader<TStatsTableReader> {
    NKqpProto::EKqpFullTextIndexType IndexType;
    TConstArrayRef<TCell> PrefixCells;
public:
    TStatsTableReader(const NKqpProto::EKqpFullTextIndexType& indexType,
        const TIntrusivePtr<TKqpCounters>& counters,
        const TTableId& tableId,
        const TString& tablePath,
        const IKqpGateway::TKqpSnapshot& snapshot,
        const TString& logPrefix,
        const TString& database,
        const TString& poolId,
        const TVector<NScheme::TTypeInfo>& keyColumnTypes,
        const TVector<NScheme::TTypeInfo>& resultColumnTypes,
        const TVector<i32>& resultColumnIds,
        TConstArrayRef<TCell> prefixCells)
        : TTableReader(counters, tableId, tablePath, snapshot, logPrefix, database, poolId, keyColumnTypes, resultColumnTypes, resultColumnIds)
        , IndexType(indexType)
        , PrefixCells(prefixCells)
    {}

    static TIntrusivePtr<TStatsTableReader> FromSettings(
        const TIntrusivePtr<TKqpCounters>& counters,
        const IKqpGateway::TKqpSnapshot& snapshot,
        const TString& logPrefix,
        const NKikimrKqp::TKqpFullTextSourceSettings* settings,
        bool withRelevance,
        TConstArrayRef<TCell> prefixCells)
    {
        if (!withRelevance) {
            return nullptr;
        }

        int statsPos = settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextRelevance ? 2 : 1;
        YQL_ENSURE(settings->GetIndexTables().size() > statsPos);
        auto& info = settings->GetIndexTables(statsPos);
        YQL_ENSURE(info.GetTable().GetPath().EndsWith(StatsTable));
        auto& columns = info.GetColumns();
        auto& keyColumns = info.GetKeyColumns();

        TVector<NScheme::TTypeInfo> keyColumnTypes;
        TVector<NScheme::TTypeInfo> resultKeyColumnTypes;
        TVector<i32> resultKeyColumnIds;

        i32 statsColumnIndex = -1;
        NScheme::TTypeInfo statsColumnType;

        i32 sumDocLengthColumnIndex = -1;
        NScheme::TTypeInfo sumDocLengthColumnType;

        for (const auto& column : columns) {
            if (column.GetName() == DocCountColumn) {
                statsColumnIndex = column.GetId();
                statsColumnType = NScheme::TypeInfoFromProto(
                    column.GetTypeId(), column.GetTypeInfo());
            }

            if (column.GetName() == SumDocLengthColumn) {
                sumDocLengthColumnIndex = column.GetId();
                sumDocLengthColumnType = NScheme::TypeInfoFromProto(
                    column.GetTypeId(), column.GetTypeInfo());
            }
        }

        for (const auto& column : keyColumns) {
            NScheme::TTypeInfo typeInfo = NScheme::TypeInfoFromProto(
                column.GetTypeId(), column.GetTypeInfo());
            keyColumnTypes.push_back(typeInfo);
        }

        YQL_ENSURE(statsColumnIndex != -1);
        resultKeyColumnTypes.push_back(statsColumnType);
        resultKeyColumnIds.push_back(statsColumnIndex);

        YQL_ENSURE(sumDocLengthColumnIndex != -1);
        resultKeyColumnTypes.push_back(sumDocLengthColumnType);
        resultKeyColumnIds.push_back(sumDocLengthColumnIndex);

        return MakeIntrusive<TStatsTableReader>(
            settings->GetIndexType(), counters,
            FromProto(info.GetTable()), info.GetTable().GetPath(), snapshot, logPrefix,
                settings->GetDatabase(), settings->GetPoolId(),
                keyColumnTypes, resultKeyColumnTypes, resultKeyColumnIds, prefixCells);
    }

    ui64 GetDocCount(const TConstArrayRef<TCell>& row) const {
        switch (IndexType) {
            case NKqpProto::EKqpFullTextIndexType::EKqpFullTextRelevance:
            case NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance:
                return row[0].AsValue<ui64>();
            default:
                return 0;
        }
    }

    std::pair<ui64, std::unique_ptr<TEvDataShard::TEvRead>> GetTotalStatsRequest(ui64 readId) {
        TVector<TCell> zero = {TCell::Make<ui32>(0)};
        TTableRange rng = PrefixCells.size()
            ? TTableRange(PrefixCells, true, PrefixCells, true)
            : TTableRange(zero, true, zero, true);
        auto partitioning = GetRangePartitioning(rng);
        YQL_ENSURE(partitioning.size() == 1);
        auto [shardId, range] = partitioning[0];
        return std::make_pair(shardId, GetReadRequest(readId, range));
    }

    ui64 GetSumDocLength(const TConstArrayRef<TCell>& row) const {
        switch (IndexType) {
            case NKqpProto::EKqpFullTextIndexType::EKqpFullTextRelevance:
            case NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance:
                return row[1].AsValue<ui64>();
            default:
                return 0;
        }
    }
};

// Discriminator for in-flight TEvRead requests so HandleReadResult can
// dispatch the response to the correct processing path.
enum EReadKind : ui32 {
    EReadKind_Word = 0,           // Posting list range scan
    EReadKind_DocumentStats = 2,  // Docs table: per-document length
    EReadKind_Document = 3,       // Main table: full row data for matched docs
    EReadKind_TotalStats = 4,     // Stats table: corpus-wide aggregates
    EReadKind_RowIdResolve = 5,   // Unique index: __ydb_row_id -> PK resolution
};

// Metadata stored for each in-flight read so we can route the response.
// Cookie semantics depend on ReadKind: for EReadKind_Word it's the word index;
// for others it may be a read id.
struct TReadInfo {
    ui64 ReadKind;
    ui64 Cookie;
    ui64 ShardId;
    ui64 LastSeqNo = 0;  // Last received sequence number (for flow control)
    ui32 MaxRows = 0;    // Quota to restore on ack; 0 = use default
    ui32 MaxBytes = 0;   // Quota to restore on ack; 0 = use default
    ui32 FirstAckMaxBytes = 0; // Bound the first refill after a small probe sample
    bool PendingAck = false;
    bool RetryScheduled = false;
};

/**
 * TMainTableReader -- reader for the user's original table.
 *
 * After the merge identifies matching document IDs, this reader fetches the
 * full row data that the user's SELECT requested. FromSettings() configures:
 *
 *   - ResultCellIndices: mapping from output column position to either a table
 *     cell index or RELEVANCE_COLUMN_MARKER for the BM25 score column.
 *   - MainTableCovered: true if all requested columns are key columns of the
 *     main table (so no actual read is needed -- the data is already known
 *     from the doc_id). Set by the optimizer, or derived for older settings.
 *   - WithRelevance: true if the user requested __ydb_full_text_relevance and
 *     the index type supports it.
 */
class TMainTableReader : public TTableReader<TMainTableReader> {
    bool WithRelevance;
public:
    TVector<std::pair<i32, NScheme::TTypeInfo>> ResultCellIndices;
    bool MainTableCovered;

    TMainTableReader(
        const TIntrusivePtr<TKqpCounters>& counters,
        const TTableId& tableId,
        const TString& tablePath,
        const IKqpGateway::TKqpSnapshot& snapshot,
        const TString& logPrefix,
        const TString& database,
        const TString& poolId,
        const TVector<NScheme::TTypeInfo>& keyColumnTypes,
        const TVector<NScheme::TTypeInfo>& resultColumnTypes,
        const TVector<i32>& resultColumnIds,
        const TVector<std::pair<i32, NScheme::TTypeInfo>>& resultCellIndices,
        bool mainTableCovered,
        bool withRelevance)
        : TTableReader(counters, tableId, tablePath, snapshot, logPrefix, database, poolId, keyColumnTypes, resultColumnTypes, resultColumnIds)
        , WithRelevance(withRelevance)
        , ResultCellIndices(resultCellIndices)
        , MainTableCovered(mainTableCovered)
    {}

    static TIntrusivePtr<TMainTableReader> FromSettings(
        const TIntrusivePtr<TKqpCounters>& counters,
        const IKqpGateway::TKqpSnapshot& snapshot,
        const TString& logPrefix,
        const NKikimrKqp::TKqpFullTextSourceSettings* settings)
    {
        TVector<NScheme::TTypeInfo> keyColumnTypes;
        TVector<NScheme::TTypeInfo> resultColumnTypes;
        TVector<i32> resultColumnIds;
        bool withRelevance = false;

        YQL_ENSURE(settings->GetQuerySettings().ColumnsSize() == 1);
        const TStringBuf searchColumnName = settings->GetQuerySettings().GetColumns(0).GetName();

        THashMap<TString, std::pair<i32, NScheme::TTypeInfo>> keyColumns;
        for (const auto& column : settings->GetKeyColumns()) {
            keyColumnTypes.push_back(NScheme::TypeInfoFromProto(
                column.GetTypeId(), column.GetTypeInfo()));

            resultColumnTypes.push_back(keyColumnTypes.back());
            keyColumns.insert({column.GetName(), {resultColumnIds.size(), keyColumnTypes.back()}});
            resultColumnIds.push_back(column.GetId());
        }

        TVector<std::pair<i32, NScheme::TTypeInfo>> resultCellIndices;
        resultCellIndices.reserve(settings->GetColumns().size());
        // Older saved graphs and task settings do not carry this decision.
        bool mainTableCovered = !settings->HasMainTableCovered() || settings->GetMainTableCovered();
        for(i32 i = 0; i < settings->GetColumns().size(); i++) {
            const auto& column = settings->GetColumns(i);
            if (column.GetName() == FullTextRelevanceColumn) {
                resultCellIndices.emplace_back(RELEVANCE_COLUMN_MARKER, NScheme::TTypeInfo());
                withRelevance = true;
                continue;
            }

            if (keyColumns.contains(column.GetName())) {
                resultCellIndices.push_back(keyColumns[column.GetName()]);
                continue;
            }

            YQL_ENSURE(!settings->GetMainTableCovered(), "Covered fulltext source requests a non-key column");
            mainTableCovered = false;
            resultColumnTypes.push_back(NScheme::TypeInfoFromProto(
                column.GetTypeId(), column.GetTypeInfo()));
            resultCellIndices.emplace_back(resultColumnIds.size(), resultColumnTypes.back());
            resultColumnIds.push_back(column.GetId());
        }

        withRelevance = withRelevance && (settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextRelevance ||
            settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance);

        return MakeIntrusive<TMainTableReader>(counters, FromProto(settings->GetTable()), settings->GetTable().GetPath(),
            snapshot, logPrefix, settings->GetDatabase(), settings->GetPoolId(), keyColumnTypes, resultColumnTypes, resultColumnIds,
            resultCellIndices, mainTableCovered, withRelevance);
    }

    bool GetWithRelevance() {
        return WithRelevance;
    }
};

/**
 * TUniqueIndexReader -- reader for the unique secondary index over __ydb_row_id,
 * used to resolve __ydb_row_id -> primary-key when the fulltext index uses __ydb_row_id
 * as its synthetic doc_id (UseRowIdAsDocId path).
 *
 * Schema of the impl-table: key = (__ydb_row_id, pk_cols...), value = (...). For
 * lookups we issue a prefix range scan keyed by [__ydb_row_id] (one cell); the
 * uniqueness of __ydb_row_id guarantees exactly one matching row, which contains
 * the corresponding primary-key cells in the remaining key columns.
 */
class TUniqueIndexReader : public TTableReader<TUniqueIndexReader> {
public:
    TUniqueIndexReader(const TIntrusivePtr<TKqpCounters>& counters,
        const TTableId& tableId,
        const TString& tablePath,
        const IKqpGateway::TKqpSnapshot& snapshot,
        const TString& logPrefix,
        const TString& database,
        const TString& poolId,
        const TVector<NScheme::TTypeInfo>& keyColumnTypes,
        const TVector<NScheme::TTypeInfo>& resultColumnTypes,
        const TVector<i32>& resultColumnIds)
        : TTableReader(counters, tableId, tablePath, snapshot, logPrefix, database, poolId,
            keyColumnTypes, resultColumnTypes, resultColumnIds)
    {}

    static TIntrusivePtr<TUniqueIndexReader> FromSettings(
        const TIntrusivePtr<TKqpCounters>& counters,
        const IKqpGateway::TKqpSnapshot& snapshot,
        const TString& logPrefix,
        const NKikimrKqp::TKqpFullTextSourceSettings* settings)
    {
        if (!settings->HasUniqueIndexImplTable()) {
            return nullptr;
        }

        const auto& info = settings->GetUniqueIndexImplTable();
        TVector<NScheme::TTypeInfo> keyColumnTypes;
        TVector<NScheme::TTypeInfo> resultColumnTypes;
        TVector<i32> resultColumnIds;

        // Reader's KeyColumnTypes must match the actual impl-table key schema
        // so that SchemeCache partition boundaries (with the same number of
        // cells) can be compared against query ranges by GetRangePartitioning.
        for (const auto& column : info.GetKeyColumns()) {
            keyColumnTypes.push_back(NScheme::TypeInfoFromProto(
                column.GetTypeId(), column.GetTypeInfo()));
            resultColumnTypes.push_back(keyColumnTypes.back());
            resultColumnIds.push_back(column.GetId());
        }

        YQL_ENSURE(keyColumnTypes.size() >= 2,
            "Unique-index impl-table must have at least 2 key columns (__ydb_row_id, pk...)");

        return MakeIntrusive<TUniqueIndexReader>(
            counters, FromProto(info.GetTable()), info.GetTable().GetPath(),
            snapshot, logPrefix, settings->GetDatabase(), settings->GetPoolId(),
            keyColumnTypes, resultColumnTypes, resultColumnIds);
    }
};

/**
 * TReadsState -- centralized tracker for all in-flight TEvRead requests.
 *
 * Responsibilities:
 *   - Allocates monotonically increasing ReadIds.
 *   - Maps ReadId -> TReadInfo (kind, cookie, shard, last seqno).
 *   - Groups reads by shard (ReadsByShardId) for pipe management and retry
 *     coordination.
 *   - Tracks which shard pipes have been created (PipesCreated) to avoid
 *     redundant pipe creation through PipeCache.
 *   - Sends TEvRead and TEvReadAck through the per-node PipeCache.
 *   - Manages per-shard retry counts with exponential backoff (GetDelay /
 *     CalcDelay from kqp_read_iterator_common.h).
 *
 * The "Empty" state (no active reads, no resolve in progress) is used by the
 * main actor to detect pipeline phase transitions.
 */
class TReadsState {
    struct TShardInfo {
        absl::flat_hash_set<ui64> ReadIds;
        ui64 Retries = 0;
        bool IsScheduledRetry = false;
    };

    absl::flat_hash_map<ui64, TReadInfo> Reads;
    // Entries are never erased, so retry counters and pending shard timers survive read replacement.
    absl::flat_hash_map<ui64, TShardInfo> ReadsByShardId;
    absl::flat_hash_set<ui64> PipesCreated;
    const TIntrusivePtr<TKqpCounters> Counters;
    TActorId SelfId;
    const TString LogPrefix;
    NWilson::TTraceId TraceId;
    ui64 NextReadId = 1;


    void AddRead(ui64 readId, TReadInfo readInfo) {
        Reads[readId] = readInfo;
        ReadsByShardId[readInfo.ShardId].ReadIds.insert(readId);
    }

public:

    explicit TReadsState(const TIntrusivePtr<TKqpCounters>& counters, const TString& logPrefix, NWilson::TTraceId traceId)
        : Counters(counters)
        , LogPrefix(logPrefix)
        , TraceId(std::move(traceId))
    {}

    ui64 GetNextReadId() {
        return NextReadId++;
    }

    void SetSelfId(const TActorId& selfId) {
        SelfId = selfId;
    }

    const absl::flat_hash_map<ui64, TReadInfo>& GetReads() const {
        return Reads;
    }

    // Send a TEvReadAck to the datashard to replenish the read's row/byte quota.
    // Posting reads wait until their buffered documents have been consumed.
    // Also reduces the retry counter on successful ack (halves if > 3).
    void AckRead(ui64 readId) {
        auto readIt = FindPtr(readId);
        if (readIt == nullptr || readIt->RetryScheduled) {
            return;
        }
        auto& readInfo = *readIt;
        readInfo.PendingAck = false;
        ui64 shardId = readInfo.ShardId;
        auto request = GetDefaultReadAckSettings();
        request->Record.SetReadId(readId);
        request->Record.SetSeqNo(readInfo.LastSeqNo);
        if (readInfo.MaxRows) {
            request->Record.SetMaxRows(readInfo.MaxRows);
        }
        const ui32 ackMaxBytes = readInfo.FirstAckMaxBytes ? readInfo.FirstAckMaxBytes : readInfo.MaxBytes;
        if (ackMaxBytes) {
            request->Record.SetMaxBytes(ackMaxBytes);
        }
        readInfo.FirstAckMaxBytes = 0;
        Counters->SentIteratorAcks->Inc();
        auto shardInfoIt = ReadsByShardId.find(shardId);
        if (shardInfoIt != ReadsByShardId.end()) {
            if (shardInfoIt->second.Retries > 3) {
                shardInfoIt->second.Retries = std::max(shardInfoIt->second.Retries >> 1, (ui64)1);
            }
        }

        YDB_LOG_DEBUG("Sending read ack for sequence number",
            {"logPrefix", this->LogPrefix},
            {"readId", readId},
            {"lastSeqNo", readInfo.LastSeqNo});

        bool newPipe = PipesCreated.insert(shardId).second;
        TlsActivationContext->Send(new NActors::IEventHandle(
            NKikimr::MakePipePerNodeCacheID(false),
            SelfId,
            new TEvPipeCache::TEvForward(request.Release(), shardId, TEvPipeCache::TEvForwardOptions{
                .AutoConnect = newPipe,
                .Subscribe = newPipe}),
            IEventHandle::FlagTrackDelivery));
    }

    // Send a TEvRead request to the target shard via PipeCache, tracking
    // the read in our internal maps. Creates a pipe on first contact with a shard.
    void SendEvRead(ui64 shardId, std::unique_ptr<TEvDataShard::TEvRead>& request, TReadInfo readInfo, ui32 initialMaxBytes = 0) {
        auto& record = request->Record;
        auto readId = request->Record.GetReadId();
        const bool needToCreatePipe = PipesCreated.insert(shardId).second;

        // Remember the quota to restore it on every ack
        readInfo.MaxRows = record.GetMaxRows();
        readInfo.MaxBytes = record.GetMaxBytes();
        if (initialMaxBytes) {
            record.SetMaxBytes(std::min(initialMaxBytes, readInfo.MaxBytes));
            if (initialMaxBytes == InitialProbePostingReadBytes) {
                readInfo.FirstAckMaxBytes = std::min(readInfo.MaxBytes, InitialRegexPostingReadBytes);
            }
        }

        YDB_LOG_DEBUG("Sending EvRead request from full text source",
            {"logPrefix", this->LogPrefix},
            {"shardId", shardId},
            {"readId", record.GetReadId()},
            {"snapshotTxId", record.GetSnapshot().GetTxId()},
            {"step", record.GetSnapshot().GetStep()},
            {"lockTxId", record.GetLockTxId()},
            {"lockNodeId", record.GetLockNodeId()});

        TlsActivationContext->Send(new NActors::IEventHandle(
            NKikimr::MakePipePerNodeCacheID(false),
            SelfId,
            new TEvPipeCache::TEvForward(
                request.release(),
                shardId,
                TEvPipeCache::TEvForwardOptions{
                    .AutoConnect = needToCreatePipe,
                    .Subscribe = needToCreatePipe,
                }),
            IEventHandle::FlagTrackDelivery,
            readId, nullptr, NWilson::TTraceId(TraceId)));

        AddRead(readId, readInfo);
    }

    TDuration GetDelay(ui64 shardId, bool allowInstantRetry) {
        auto it = ReadsByShardId.find(shardId);
        if (it == ReadsByShardId.end()) {
            return TDuration::Zero();
        }

        auto& shardInfo = it->second;
        ++shardInfo.Retries;
        return CalcDelay(shardInfo.Retries, allowInstantRetry);
    }

    bool CheckShardRetriesExceeded(ui64 shardId, ui64 maxRetries) {
        auto it = ReadsByShardId.find(shardId);
        if (it == ReadsByShardId.end()) {
            return false;
        }
        return it->second.Retries > maxRetries;
    }

    bool Empty() const {
        return Reads.empty();
    }

    TReadInfo* FindPtr(ui64 readId) {
        auto it = Reads.find(readId);
        if (it == Reads.end()) {
            return nullptr;
        }
        return &it->second;
    }

    void UntrackPipe(ui64 shardId) {
        PipesCreated.erase(shardId);
    }

    TShardInfo* FindShardPtr(ui64 shardId) {
        auto it = ReadsByShardId.find(shardId);
        if (it == ReadsByShardId.end()) {
            return nullptr;
        }
        return &it->second;
    }

    void RemoveRead(ui64 readId, bool reduceRetries = false) {
        auto it = Reads.find(readId);
        if (it != Reads.end()) {
            ui64 shardId = it->second.ShardId;
            Reads.erase(it);

            auto& shardReads = ReadsByShardId[shardId];
            shardReads.ReadIds.erase(readId);
            if (reduceRetries && shardReads.Retries > 3) {
                shardReads.Retries = std::max(shardReads.Retries >> 1, (ui64)1);
            }
        }
    }
};

/**
 * TReadItemsQueue<TItem> -- manages batched point-read requests and correlates
 * responses with the items that triggered them.
 *
 * Used for three kinds of reads:
 *   - DocsReadingQueue (TItem = TDocumentInfo::TPtr): reads from docs table
 *     (document lengths) and main table (full rows).
 *
 * Key concepts:
 *   - TSentReadItems: a group of items sent in a single TEvRead to one shard.
 *     Items are consumed in order as TEvReadResult rows arrive, using
 *     GetItem()/PopItem().
 *   - Enqueue(): groups items by shard (using GetRangePartitioning on each
 *     item's point key), assigns ReadIds, and sends TEvRead requests.
 *   - Sequential(): appends items to a per-cookie pending queue and sends
 *     only the prefix that maps to a single shard.
 */
template <typename TItem>
class TReadItemsQueue {
    struct TSentReadItems {
        std::deque<TItem> Items;
        std::deque<TOwnedTableRange> Points;
        ui64 ShardId = 0;
        ui64 ReadId = 0;
        bool Finished = false;

        TItem& GetItem() {
            YQL_ENSURE(!Items.empty());
            return Items.front();
        }

        void PopItem() {
            Items.pop_front();
            Points.pop_front();
        }

        bool Empty() const {
            return Items.empty() && Points.empty();
        }
    };

    void Enqueue(ui64 readId, TSentReadItems&& items) {
        auto [it, inserted] = Queue.emplace(readId, std::move(items));
        YQL_ENSURE(inserted);
        YQL_ENSURE(it->second.ReadId == readId);
    }

    struct TPendingSequentialRead {
        std::deque<TItem> Items;
        ui64 SentItemsPrefixSize = 0;

        bool HasSentItems() {
            return SentItemsPrefixSize > 0;
        }

        bool Empty() const {
            return Items.empty();
        }

        const TItem& GetItem() const {
            return Items.front();
        }

        void PopItem() {
            YQL_ENSURE(SentItemsPrefixSize > 0);
            SentItemsPrefixSize--;
            Items.pop_front();
        }
    };

    absl::flat_hash_map<ui64, TPendingSequentialRead> PendingSequential;
    absl::flat_hash_map<ui64, TSentReadItems> Queue;
    const TActorId SelfId;
    TReadsState& ReadsState;

public:

    explicit TReadItemsQueue(const TActorId& selfId, TReadsState& readsState)
        : SelfId(selfId)
        , ReadsState(readsState)
    {}

    void ClearReadItems(TSentReadItems& items) {
        items.Items.clear();
        items.Points.clear();
    }

    TPendingSequentialRead& GetSequentialSchedule(ui64 cookie) {
        return PendingSequential[cookie];
    }

    void UpdateReadStatus(ui64 readId, TSentReadItems& items, bool finished) {
        YQL_ENSURE(items.ReadId == readId);
        if (finished) {
            YQL_ENSURE(items.Empty(), "Read items are not empty while read is finished");
        }

        if (finished) {
            Queue.erase(readId);
            ReadsState.RemoveRead(readId);
        }
    }

    template <typename TReader, typename TCollection>
    void Sequential(TReader* reader, EReadKind readKind, const TCollection& infos, ui64 cookie) {
        auto& schedule = PendingSequential[cookie];
        schedule.Items.insert(schedule.Items.end(), infos.begin(), infos.end());
        if (schedule.SentItemsPrefixSize == 0) {
            schedule.SentItemsPrefixSize = Enqueue(reader, readKind, schedule.Items, cookie, false /*allowMultipleShards*/);
        }
    }

    template <typename TReader>
    bool SendNextSequentialRead(TReader* reader, EReadKind readKind, ui64 cookie) {
        auto& schedule = PendingSequential[cookie];
        schedule.SentItemsPrefixSize = Enqueue(reader, readKind, schedule.Items, cookie, false /*allowMultipleShards*/);
        return schedule.SentItemsPrefixSize > 0;
    }

    template <typename TReader, typename TCollection>
    size_t Enqueue(TReader* reader, EReadKind readKind, const TCollection& infos, ui64 cookie, bool allowMultipleShards = true) {
        absl::flat_hash_map<ui64, TReadItemsQueue<TItem>::TSentReadItems> inflightItems;
        ui64 lastShard = 0;
        size_t prefixSize = 0;
        for (auto& info : infos) {
            auto ranges = reader->GetRangePartitioning(info->GetPoint());
            YQL_ENSURE(ranges.size() == 1);
            if (ranges[0].ShardId != lastShard && lastShard != 0 && !allowMultipleShards) {
                break;
            }

            prefixSize++;
            lastShard = ranges[0].ShardId;
            auto& shardItems = inflightItems[ranges[0].ShardId];
            if (shardItems.ShardId == 0) {
                shardItems.ShardId = ranges[0].ShardId;
            }
            YQL_ENSURE(shardItems.ShardId == ranges[0].ShardId);
            if (shardItems.ReadId == 0) {
                shardItems.ReadId = ReadsState.GetNextReadId();
            }

            shardItems.Points.emplace_back(TOwnedTableRange(ranges[0].TableRange));
            shardItems.Items.emplace_back(info);
        }

        for(auto& [shardId, inflightItem] : inflightItems) {
            auto evRead = reader->GetReadRequest(inflightItem.ReadId, inflightItem.Points);
            YQL_ENSURE(evRead);
            ReadsState.SendEvRead(shardId, evRead, TReadInfo{.ReadKind = readKind, .Cookie = cookie, .ShardId = shardId});
            auto readId = inflightItem.ReadId;
            Enqueue(readId, std::move(inflightItem));
        }

        return prefixSize;
    }

    template <typename TReader>
    void Retry(TReader* reader, EReadKind readKind, ui64 readId) {
        auto& readItems = GetReadItems(readId).Items;
        Enqueue(reader, readKind, readItems, 0);

        ReadsState.RemoveRead(readId);
        Queue.erase(readId);
    }

    template <typename TReader>
    void RetrySequential(TReader* reader, EReadKind readKind, ui64 readId, ui64 cookie) {
        auto& schedule = PendingSequential[cookie];
        schedule.SentItemsPrefixSize = 0;

        ReadsState.RemoveRead(readId);
        Queue.erase(readId);

        SendNextSequentialRead(reader, readKind, cookie);
    }

    TSentReadItems& GetReadItems(ui64 readId) {
        auto it = Queue.find(readId);
        YQL_ENSURE(it != Queue.end());
        return it->second;
    }
};

/**
 * TFullTextSource -- the main actor implementing full-text search as an
 * IDqComputeActorAsyncInput source.
 *
 * === Actor lifecycle ===
 *
 *   Bootstrap() -> StateWork (handles TEvReadResult, TEvResolveKeySetResult,
 *                              TEvDeliveryProblem, retry timers)
 *
 * === Pipeline phases (driven by event handlers, not a state enum) ===
 *
 *   Phase 1 - Resolve: PrepareTableReaders() sends a batch SchemeCache resolve
 *     for all involved tables.  HandleResolve() receives partition info.
 *
 *   Phase 2 - Tokenize & enrich: ExtractAndTokenizeExpression() splits the
 *     search query into tokens.  If relevance mode, ReadTotalStats() issues
 *     reads against the stats table.
 *
 *   Phase 3 - Merge: StartWordReads() configures the merge algorithm and
 *     kicks off posting list reads.  WordResult() feeds data into MergeAlgo;
 *     matched documents flow to either FetchDocumentDetails().
 *
 *   Phase 4 - Fetch: FetchDocumentDetails() reads document lengths (if BM25),
 *     computes scores, maintains a TopK buffer with amortized O(1) nth_element
 *     compaction (if LIMIT), and finally reads full rows from the main table
 *     (unless covered).
 *
 *   Phase 5 - Deliver: Matched rows are pushed to ResultQueue and the compute
 *     actor is notified via TEvNewAsyncInputDataArrived.  The compute actor
 *     pulls rows through GetAsyncInputData().
 *
 * === Pull interface ===
 *
 *   GetAsyncInputData() is called by the compute actor when it has free buffer
 *   space.  It drains ResultQueue up to freeSpace bytes or the LIMIT count.
 *
 * === Error handling ===
 *
 *   - TEvDeliveryProblem (pipe broken): schedule shard-level retry.
 *   - TEvReadResult with error status: per-status retry or abort.
 *   - Retries use exponential backoff with a per-shard retry counter.
 *   - Unhandled exceptions are caught by TActorWithExceptionHandler and reported
 *     as INTERNAL_ERROR to the compute actor.
 */
template <typename TDocId>
class TFullTextSource : public NActors::TActorWithExceptionHandler<TActorBootstrapped<TFullTextSource<TDocId>>>, public NYql::NDq::IDqComputeActorAsyncInput {
private:
    using TThis = TFullTextSource<TDocId>;
    using TBase = NActors::TActorWithExceptionHandler<TActorBootstrapped<TThis>>;
    using TDocInfo = TDocumentInfo<TDocId>;
    using TDocInfoPtr = typename TDocInfo::TPtr;
    using TWordState = TWordReadState<TDocId>;
    using TWordStatePtr = typename TWordState::TPtr;
    using TMergeAlgo = IMergeAlgorithm<TDocId>;

    struct TEvPrivate {
        enum EEv {
            EvSchemeCacheRequestTimeout,
            EvRetryRead,
            EvRetrySingleRead
        };

        struct TEvSchemeCacheRequestTimeout : public TEventLocal<TEvSchemeCacheRequestTimeout, EvSchemeCacheRequestTimeout> {
        };

        struct TEvRetryRead : public TEventLocal<TEvRetryRead, EvRetryRead> {
            explicit TEvRetryRead(ui64 shardId)
                : ShardId(shardId) {
            }

            const ui64 ShardId;
        };

        struct TEvRetrySingleRead : public TEventLocal<TEvRetrySingleRead, EvRetrySingleRead> {
            explicit TEvRetrySingleRead(ui64 readId)
                : ReadId(readId) {
            }

            const ui64 ReadId;
        };
    };


    const NKikimrKqp::TKqpFullTextSourceSettings* Settings;  // Protobuf settings (lives in Arena)
    TIntrusivePtr<NActors::TProtoArenaHolder> Arena;         // Protobuf arena owning Settings
    const NActors::TActorId ComputeActorId;                  // Parent compute actor to notify
    const ui64 InputIndex;                                   // Source index within the compute actor
    const NKikimr::NMiniKQL::THolderFactory& HolderFactory;  // Factory for NUdf row values
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;  // Memory allocator for MiniKQL values
    TIntrusivePtr<TKqpCounters> Counters;

    const NKikimrSchemeOp::TFulltextIndexDescription& IndexDescription;

    // True when all user-requested columns are available from the index key
    // alone, so no main table read is required for matched documents.
    bool MainTableCovered = false;

    TString Database;
    TString LogPrefix;
    TDqAsyncStats IngressStats;

    // MVCC snapshot for consistent reads across all tables.
    const IKqpGateway::TKqpSnapshot Snapshot;

    TActorId SchemeCacheRequestTimeoutTimer;
    TDuration SchemeCacheRequestTimeout;

    // Mapping from output column position to (table_cell_index, type).
    // RELEVANCE_COLUMN_MARKER indicates BM25 score column.
    TVector<std::pair<i32, NScheme::TTypeInfo>> ResultCellIndices;
    i64 Limit = -1;  // User-specified LIMIT; -1 means unlimited.

    // Element for TopK selection when LIMIT + relevance are active.
    struct TTopKDocumentInfo {
        double Score;
        TDocInfoPtr DocumentInfo;
    };

    TIntrusivePtr<TQueryCtx> QueryCtx;  // BM25 scoring context (created after stats are loaded)

    // TopK buffer for selecting the highest-scoring documents when LIMIT is set.
    // Uses an amortized O(1) approach: documents are appended to the buffer,
    // and when the buffer exceeds threshold, std::nth_element is used to compact
    // it down to the top Limit entries. This avoids O(log K) per-insert heap overhead.
    std::vector<TTopKDocumentInfo> TopKQueue;

    // Compact TopKQueue down to at most Limit entries by keeping only the
    // highest-scoring documents.  Uses std::nth_element (O(n) average).
    void CompactTopK(size_t threshold) {
        if (TopKQueue.size() >= threshold) {
            auto nth = TopKQueue.begin() + Limit;
            std::nth_element(TopKQueue.begin(), nth, TopKQueue.end(),
                [](const TTopKDocumentInfo& a, const TTopKDocumentInfo& b) {
                    return a.Score > b.Score;
                });
            TopKQueue.resize(Limit);
        }
    }

    bool ResolveInProgress = true;   // True while SchemeCache resolve is pending
    bool PendingNotify = false;      // True when a TEvNewAsyncInputDataArrived is in flight

    ui64 ProducedItemsCount = 0;                           // Rows already delivered to compute actor
    ui64 MatchedItemsCount = 0;                            // Includes pending lookups and buffered rows
    static constexpr ui64 MatchBatchSize = 256;
    std::deque<TDocInfoPtr> ResultQueue;                   // Sorted reads reserve entries before issuing lookups

    TActorId PipeCacheId;  // Per-node pipe cache for datashard communication

    // Corpus-wide statistics from the stats table.
    ui64 DocCount = 0;
    ui64 SumDocLength = 0;

    // Leading prefix key values of the posting table (a per-query binding; empty for a non-prefixed
    // index). Owned here for the source's lifetime and referenced by each per-token read.
    TOwnedCellVec PrefixCells;

    // Table readers -- one per involved table.  Null readers indicate that the
    // table is not needed (e.g., docs/stats are null for plain indexes).
    TIntrusivePtr<TMainTableReader> MainTableReader;
    TIntrusivePtr<TIndexTableImplReader> IndexTableReader;
    TIntrusivePtr<TDocsTableReader> DocsTableReader;
    TIntrusivePtr<TStatsTableReader> StatsTableReader;
    TIntrusivePtr<TUniqueIndexReader> UniqueIndexReader;  // Resolves __ydb_row_id -> PK via unique secondary index
    TReadLockInfo LockInfo;

    // True when the fulltext index uses __ydb_row_id as the synthetic doc_id, and the
    // primary key must be resolved through UniqueIndexReader before main-table reads.
    bool UseRowIdAsDocId = false;

    // For each in-flight unique-index resolve read, the docs being resolved.
    // Populated in EnqueueRowIdResolve, consumed in RowIdResolveResult.
    absl::flat_hash_map<ui64, std::vector<TDocInfoPtr>> RowIdResolveItems;

    // For non-relevance searches: documents awaiting row-id resolution, dispatched
    // in batches of RowIdResolveBatchSize to avoid issuing massive reads all at once.
    std::deque<TDocInfoPtr> RowIdResolvePendingQueue;
    static constexpr size_t RowIdResolveBatchSize = 5000;

    // Read infrastructure.
    NWilson::TSpan ReadSpan;
    TReadsState ReadsState;                                // Tracks all in-flight reads
    TReadItemsQueue<TDocInfoPtr> DocsReadingQueue;         // Docs table + main table reads
    TVector<TWordStatePtr> Words;                          // Tokenized query terms
    TVector<TRegexPostingExpr> RegexPatterns;
    ui32 InitialPostingReadBytes = 0;

    // Merge algorithm.
    std::unique_ptr<TMergeAlgo> MergeAlgo;

    // IDF computation is deferred until all token streams are fully consumed,
    // so that GetTotalFrequency() reflects accurate document frequencies.
    // Documents matched before IDF is ready are buffered here.
    bool IDFComputed = false;
    std::vector<TDocInfoPtr> PendingBM25Documents;

    // Helper to bind allocator
    TGuard<NMiniKQL::TScopedAlloc> BindAllocator() {
        return TGuard<NMiniKQL::TScopedAlloc>(*Alloc);
    }

    // Parse the search query string and tokenize it using the analyzer
    // configured on the fulltext index (same analyzer used at index build time).
    // Each resulting token becomes a TWordReadState entry in Words[].
    // Returns false if no tokens were extracted. JSON and n-gram sources finish with an
    // empty result; other full-text sources report a BAD_REQUEST error.
    bool ExtractAndTokenizeExpression() {
        YQL_ENSURE(Settings->GetQuerySettings().GetColumns().size() == 1);
        const bool isJsonIndex = Settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextJson
            || Settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextJsonCompact;
        bool isNgram = false;
        bool hasRegex = false;

        YQL_ENSURE(IndexTableReader, "Index table reader is not initialized");
        if (isJsonIndex) {
            size_t wordIndex = 0;
            for (const TString& token : Settings->GetQuerySettings().GetTokens()) {
                Words.emplace_back(MakeIntrusive<TWordState>(wordIndex++, token, IndexTableReader, PrefixCells));
            }
        } else {
            THashMap<TString, size_t> wordIndices;
            auto addWord = [&](const TString& token, bool required) {
                auto [it, inserted] = wordIndices.try_emplace(token, Words.size());
                const size_t index = it->second;
                if (inserted) {
                    Words.emplace_back(MakeIntrusive<TWordState>(index, token, IndexTableReader, PrefixCells));
                }
                Words[index]->Required |= required;
                return index;
            };

            const auto& queries = Settings->GetQuerySettings();
            const auto& expr = queries.GetQuery();
            YQL_ENSURE(expr.empty() || queries.GetPatternQueries().empty(), "String predicates must remain residual filters beside fulltext queries");
            const auto& settings = Settings->GetIndexDescription().GetSettings();
            YQL_ENSURE(settings.columns_size() == 1);
            const auto& column = settings.columns(0);
            YQL_ENSURE(column.column() == queries.GetColumns(0).GetName());
            isNgram = column.analyzers().use_filter_ngram() || column.analyzers().use_filter_edge_ngram();
            for (const auto& query : queries.GetPatternQueries()) {
                using TPatternQuery = NKqpProto::TKqpFullTextSource::TKqpQuerySettings::TPatternQuery;
                if (query.GetMode() == TPatternQuery::REGEX) {
                    hasRegex = true;
                    if (IndexTableReader->GetIsCompact() && !MainTableReader->GetWithRelevance()) {
                        // A residual regex may satisfy a downstream LIMIT from the first posting segments.
                        InitialPostingReadBytes = InitialRegexPostingReadBytes;
                    }
                    auto candidates = NFulltext::BuildRegexCandidates(query.GetPattern(), column.analyzers());
                    using EOp = NFulltext::TRegexCandidates::EOp;
                    // The extractor flattens conjunctions. Standalone terms and
                    // simple conjunctions can use the existing intersection.
                    const bool required = candidates.Op == EOp::Term || (candidates.Op == EOp::And &&
                        AllOf(candidates.Children, [](const auto& child) { return child.Op == EOp::Term; }));
                    if (required) {
                        candidates.ForEachTerm([&](const TString& term) { addWord(term, true); });
                    } else if (candidates.Op != EOp::Any) {
                        RegexPatterns.push_back(BindRegexTerms(candidates, [&](const TString& term) {
                            return addWord(term, false);
                        }));
                    }
                    continue;
                }
                YQL_ENSURE(query.GetEscape().size() <= 1, "Expected an optional single-byte LIKE escape");
                std::optional<char> escape;
                if (!query.GetEscape().empty()) {
                    escape = query.GetEscape().front();
                }
                const auto terms = NFulltext::BuildStringMatchTerms(
                    query.GetPattern(), TPatternQuery::EMatchMode_Name(query.GetMode()), escape, column.analyzers());
                for (const auto& term : terms) {
                    addWord(term, true);
                }
            }
            if (!expr.empty()) {
                for (const auto& term : NFulltext::BuildSearchTermsStructured(expr, column.analyzers())) {
                    addWord(term.Token, term.Required);
                }
            }
        }

        if (Words.empty()) {
            if (hasRegex && Settings->HasDefaultOperator()) {
                TString error;
                if (DefaultOperatorFromString(Settings->GetDefaultOperator(), error) == EDefaultOperator::Invalid) {
                    RuntimeError(error, NYql::NDqProto::StatusIds::BAD_REQUEST);
                    return false;
                }
            }
            if (isJsonIndex || isNgram) {
                NotifyCA();
            } else {
                RuntimeError("No search terms were extracted from the query", NYql::NDqProto::StatusIds::BAD_REQUEST);
            }
            return false;
        }

        return true;
    }

    void FetchNextMatches() {
        if (!MergeAlgo) {
            return;
        }
        // Relevance cannot emit rows until all streams are consumed and IDF is known.
        size_t maxMatches = std::numeric_limits<size_t>::max();
        if (!MainTableReader->GetWithRelevance()) {
            // LIMIT may sit above a wildcard postfilter. Bound lookups even when the
            // source has no pushed limit, and resume as the consumer drains rows.
            YQL_ENSURE(ProducedItemsCount <= MatchedItemsCount);
            const ui64 inFlight = MatchedItemsCount - ProducedItemsCount;
            // Start with two candidates and grow read-ahead as the consumer drains them.
            const ui64 window = Settings->GetSorted() ? std::clamp<ui64>(ProducedItemsCount, 2, MatchBatchSize) : MatchBatchSize;
            YQL_ENSURE(inFlight <= window);
            maxMatches = window - inFlight;
            if (Limit > 0) {
                YQL_ENSURE(MatchedItemsCount <= static_cast<ui64>(Limit));
                maxMatches = std::min<ui64>(maxMatches, Limit - MatchedItemsCount);
            }
        }
        auto matches = maxMatches ? MergeAlgo->FindMatches(maxMatches) : std::vector<TDocInfoPtr>{};
        if (MergeAlgo->TakePendingCancellation()) {
            // An exhausted intersection can leave sibling posting reads open even while another branch runs.
            const auto& reads = ReadsState.GetReads();
            for (auto it = reads.begin(); it != reads.end();) {
                const auto& [readId, info] = *it++;
                if (info.ReadKind == EReadKind_Word && MergeAlgo->TermDone(info.Cookie)) {
                    CancelRead(readId, info.ShardId);
                    ReadsState.RemoveRead(readId);
                }
            }
        }
        if (!maxMatches) {
            return;
        }
        const bool needsMore = matches.size() < maxMatches && !MergeAlgo->Done();
        MatchedItemsCount += matches.size();
        // An empty batch can finalize relevance scoring after the last posting read.
        FetchDocumentDetails(matches);

        if (needsMore) {
            // Replenish only exhausted token streams while the consumer has capacity.
            for (const auto& [readId, readInfo] : ReadsState.GetReads()) {
                if (readInfo.ReadKind == EReadKind_Word && readInfo.PendingAck && MergeAlgo->NeedsInput(readInfo.Cookie)) {
                    ReadsState.AckRead(readId);
                }
            }
            for (const auto& word : Words) {
                if (!word->PendingRead && !word->RangesToRead.empty() && MergeAlgo->NeedsInput(word->WordIndex)) {
                    ContinueWordRead(word);
                }
            }
        }
    }

    // Check whether all merge streams have finished and, if so, compute IDF
    // values from the accumulated total frequencies.  Returns true when IDF is ready.
    bool TryComputeIDF() {
        if (IDFComputed) {
            return true;
        }
        // Document lengths must also be ready before the global TopK is finalized.
        if (!MergeAlgo->Done() || !ReadsState.Empty()) {
            return false;
        }

        // All streams are exhausted -- their TotalFrequency now reflects
        // the true document frequency for each token.
        for (size_t i = 0; i < Words.size(); ++i) {
            ui64 docFreq = MergeAlgo->GetStreamTotalFrequency(i);
            if (docFreq == 0) {
                docFreq = 1; // avoid log(0) for tokens with no matches
            }
            QueryCtx->AddIDFValue(i, docFreq);
        }
        IDFComputed = true;
        return true;
    }

    // Flush PendingBM25Documents through the BM25 scoring / TopK pipeline
    // once IDF values are available.
    void FlushPendingBM25Documents() {
        if (PendingBM25Documents.empty()) {
            NotifyCA();
            return;
        }

        std::vector<TDocInfoPtr> docs;
        docs.swap(PendingBM25Documents);

        if (Limit > 0) {
            for (auto& doc : docs) {
                TopKQueue.emplace_back(doc->GetBM25Score(QueryCtx.GetRef()), std::move(doc));
            }
            CompactTopK(static_cast<size_t>(Limit) * 2);
            docs.clear();

            // All merges are done at this point (IDF was just computed),
            // so drain TopK into docs for downstream processing.
            CompactTopK(static_cast<size_t>(Limit) + 1);
            docs.reserve(TopKQueue.size());
            for (auto& [score, documentInfo] : TopKQueue) {
                docs.emplace_back(std::move(documentInfo));
            }
            TopKQueue.clear();
        }

        FetchDocumentDetailsImpl(docs);
    }

    // Route matched documents through the remaining pipeline stages:
    //   1. If relevance mode and documents lack doc_length -> read from docs table.
    //   2. If relevance mode and IDF not yet computed -> buffer documents.
    //   3. If LIMIT + relevance -> insert into TopK buffer; compact with nth_element
    //      when buffer is full; drain when merge is done.
    //   4. If documents are "covered" -> push directly to ResultQueue.
    //   5. Otherwise -> enqueue main table reads for full row data.
    void FetchDocumentDetails(std::vector<TDocInfoPtr>& docInfos) {
        if (Limit > 0 && ProducedItemsCount + ResultQueue.size() >= static_cast<ui64>(Limit)) {
            RowIdResolvePendingQueue.clear();
            return;
        }

        if (MainTableReader->GetWithRelevance()) {
            if (!docInfos.empty() && !docInfos[0]->HasDocumentLength()) {
                DocsReadingQueue.Enqueue(DocsTableReader.Get(), EReadKind_DocumentStats, docInfos, 0);
                return;
            }

            // Buffer documents until all streams finish and IDF is computed.
            if (!IDFComputed) {
                PendingBM25Documents.insert(PendingBM25Documents.end(),
                    std::make_move_iterator(docInfos.begin()),
                    std::make_move_iterator(docInfos.end()));
                docInfos.clear();

                if (TryComputeIDF()) {
                    FlushPendingBM25Documents();
                }
                return;
            }

            if (Limit > 0) {
                for (auto& doc : docInfos) {
                    TopKQueue.emplace_back(doc->GetBM25Score(QueryCtx.GetRef()), std::move(doc));
                }
                CompactTopK(static_cast<size_t>(Limit) * 2);
                docInfos.clear();
            }
        }

        if (Limit > 0 && !TopKQueue.empty() && MergeAlgo->Done()) {
            YQL_ENSURE(docInfos.empty());
            CompactTopK(static_cast<size_t>(Limit) + 1);
            docInfos.reserve(TopKQueue.size());
            for (auto& [score, documentInfo] : TopKQueue) {
                docInfos.emplace_back(std::move(documentInfo));
            }
            TopKQueue.clear();
        }

        FetchDocumentDetailsImpl(docInfos);
    }

    // Shared implementation for the downstream stages of FetchDocumentDetails
    // (row-id resolution, covered check, main-table reads).
    void FetchDocumentDetailsImpl(std::vector<TDocInfoPtr>& docInfos) {
        // __ydb_row_id mode: resolve doc_id (__ydb_row_id) -> primary key via the unique
        // index before doing main-table reads.  Skipped once docs are resolved
        // (HasPkResolved == true), so re-entry from RowIdResolveResult proceeds
        // straight to the covered check / main-table read.
        if (UseRowIdAsDocId && !docInfos.empty() && !docInfos.front()->HasPkResolved()) {
            if (!MainTableReader->GetWithRelevance()) {
                // Non-relevance mode: enqueue docs and resolve in batches to avoid
                // issuing a single huge read for all matched documents at once.
                for (auto& doc : docInfos) {
                    RowIdResolvePendingQueue.emplace_back(std::move(doc));
                }
                docInfos.clear();
                DrainRowIdResolveQueue();
            } else {
                EnqueueRowIdResolve(docInfos);
            }
            return;
        }

        if (!docInfos.empty() && docInfos.back()->IsCovered(MainTableCovered)) {
            for(auto& doc: docInfos) {
                ResultQueue.emplace_back(std::move(doc));
            }
            docInfos.clear();
            NotifyCA();
            return;
        }

        if (Settings->GetSorted()) {
            ResultQueue.insert(ResultQueue.end(), docInfos.begin(), docInfos.end());
        }
        DocsReadingQueue.Enqueue(MainTableReader.Get(), EReadKind_Document, docInfos, 0);
        if (ReadsState.Empty()) {
            NotifyCA();
        }
    }

    bool ContinueWordRead(TWordStatePtr word) {
        ui64 readId = ReadsState.GetNextReadId();
        auto [shardId, ev] = word->ScheduleNextRead(readId);
        if (ev) {
            word->PendingRead = true;
            ReadsState.SendEvRead(shardId, ev, TReadInfo{EReadKind_Word, word->WordIndex, shardId}, InitialPostingReadBytes);
            return true;
        }

        return false;
    }

    std::unique_ptr<TTokenStream<TDocId>> MakeStream() {
        if (Settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompact ||
            Settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance ||
            Settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextJsonCompact) {
            bool withFreq = Settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance;
            return std::make_unique<TCompactTokenStream<TDocId>>(withFreq);
        } else {
            return std::make_unique<TArrowTokenStream<TDocId>>();
        }
    }

    // Configure the merge and start one posting stream per word in index order.
    void StartWordReads() {
        TString explain;
        EDefaultOperator defaultOperator = DefaultOperatorFromString(Settings->GetDefaultOperator(), explain);
        if (!explain.empty()) {
            RuntimeError(explain, NYql::NDqProto::StatusIds::BAD_REQUEST);
            return;
        }

        // `+term` required-term mode (Lucene MUST). Under the OR operator, terms
        // marked required must appear in every match while minimum_should_match
        // applies to the remaining optional terms. Required terms drive the read as
        // a strict AND; optional terms are verified per candidate (threshold).
        // When every term is required it degenerates to a strict AND.
        const size_t requiredCount = CountIf(Words, [](const auto& word) { return word->Required; });

        // minimum_should_match counts only the optional (non-required) terms.
        const size_t optionalCount = Words.size() - requiredCount;
        const ui32 optionalMinimum = MinimumShouldMatchFromString(optionalCount, defaultOperator,
            Settings->GetMinimumShouldMatch(), explain);
        if (!explain.empty()) {
            RuntimeError(explain, NYql::NDqProto::StatusIds::BAD_REQUEST);
            return;
        }

        // Branch-local grams are checked by the regex expression. Only grams
        // required by another conjunct contribute to the global threshold.
        const ui32 minimumShouldMatch = requiredCount + (RegexPatterns.empty() ? optionalMinimum : 0);

        QueryCtx = MakeIntrusive<TQueryCtx>(
            Words.size(), SumDocLength, DocCount, defaultOperator, minimumShouldMatch, ResultCellIndices, UseRowIdAsDocId);

        std::vector<std::unique_ptr<TTokenStream<TDocId>>> streams;
        std::vector<bool> required;
        for (size_t i = 0; i < Words.size(); ++i) {
            auto& wordInfo = Words[i];
            streams.emplace_back(MakeStream());
            required.push_back(wordInfo->Required);
        }

        const bool strictAnd = requiredCount == Words.size() || (defaultOperator == EDefaultOperator::And && RegexPatterns.empty());
        const bool compactUnscored = IndexTableReader->GetIsCompact() && !MainTableReader->GetWithRelevance();
        TVector<TVector<size_t>> branches;
        if (compactUnscored && !requiredCount) {
            branches = DisjointRegexBranches(RegexPatterns, streams.size());
        }
        if (!branches.empty()) {
            MergeAlgo = std::make_unique<TDisjointAndOptimizedMergeAlgorithm<TDocId>>(
                std::move(streams), std::move(branches), MainTableReader->GetKeyColumnTypes());
        } else if (strictAnd) {
            const bool allowProbe = !MainTableReader->GetWithRelevance() && Settings->GetAllowProbe() && Words.size() > 1;
            if (allowProbe) {
                InitialPostingReadBytes = InitialProbePostingReadBytes;
            }
            MergeAlgo = std::make_unique<TAndOptimizedMergeAlgorithm<TDocId>>(
                std::move(streams),
                MainTableReader->GetWithRelevance(),
                allowProbe,
                MainTableReader->GetKeyColumnTypes()
            );
        } else {
            MergeAlgo = std::make_unique<TDefaultMergeAlgorithm<TDocId>>(
                std::move(streams),
                std::move(required),
                minimumShouldMatch,
                std::move(RegexPatterns),
                MainTableReader->GetWithRelevance(),
                compactUnscored,
                MainTableReader->GetKeyColumnTypes()
            );
        }

        if (Settings->HasBFactor() && Settings->GetBFactor() > EPSILON) {
            QueryCtx->SetBFactor(Settings->GetBFactor());
        }

        if (Settings->HasK1Factor() && Settings->GetK1Factor() > EPSILON) {
            QueryCtx->SetK1Factor(Settings->GetK1Factor());
        }

        for (auto& word : Words) {
            ContinueWordRead(word);
        }
    }

    // Initiate SchemeCache partition resolution for all tables.
    // Called once from Bootstrap().  The response is handled by HandleResolve().
    void PrepareTableReaders() {
        ResultCellIndices = MainTableReader->ResultCellIndices;
        MainTableCovered = MainTableReader->MainTableCovered;

        auto request = std::make_unique<NSchemeCache::TSchemeCacheRequest>();
        request->DatabaseName = Database;
        MainTableReader->AddResolvePartitioningRequest(request);
        IndexTableReader->AddResolvePartitioningRequest(request);
        if (Settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextRelevance ||
            Settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance) {
            if (DocsTableReader) {
                DocsTableReader->AddResolvePartitioningRequest(request);
            }
            if (StatsTableReader) {
                StatsTableReader->AddResolvePartitioningRequest(request);
            }
        }
        if (UniqueIndexReader) {
            UniqueIndexReader->AddResolvePartitioningRequest(request);
        }

        YQL_ENSURE(request->ResultSet.size() >= 1, "Expected at least one table to resolve partitioning");
        ResolveTablePartitioning(std::move(request));
    }

    void ResolveTablePartitioning(std::unique_ptr<NSchemeCache::TSchemeCacheRequest>&& request) {
        this->Send(MakeSchemeCacheID(),
            NActors::NewEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(TAutoPtr(request.release())), 0, 0, ReadSpan.GetTraceId());
    }

    void CancelRead(ui64 readId, ui64 shardId) {
        auto cancel = MakeHolder<TEvDataShard::TEvReadCancel>();
        cancel->Record.SetReadId(readId);
        this->Send(PipeCacheId, new TEvPipeCache::TEvForward(cancel.Release(), shardId, false));
    }

public:
    TFullTextSource(const NKikimrKqp::TKqpFullTextSourceSettings* settings,
        TIntrusivePtr<NActors::TProtoArenaHolder> arena,
        const NActors::TActorId& computeActorId,
        ui64 inputIndex,
        NYql::NDq::TCollectStatsLevel statsLevel,
        NYql::NDq::TTxId txId,
        ui64 taskId,
        const NKikimr::NMiniKQL::TTypeEnvironment& ,
        const NKikimr::NMiniKQL::THolderFactory& holderFactory,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc,
        const NWilson::TTraceId& traceId,
        TIntrusivePtr<TKqpCounters> counters)
        : Settings(settings)
        , Arena(arena)
        , ComputeActorId(computeActorId)
        , InputIndex(inputIndex)
        , HolderFactory(holderFactory)
        , Alloc(alloc)
        , Counters(counters)
        , IndexDescription(Settings->GetIndexDescription())
        , Database(Settings->GetDatabase())
        , LogPrefix(TStringBuilder() << "TxId: " << txId << ", task: " << taskId << ", CA Id " << computeActorId << ". ")
        , Snapshot(Settings->GetSnapshot().GetStep(), Settings->GetSnapshot().GetTxId())
        , SchemeCacheRequestTimeout(SCHEME_CACHE_REQUEST_TIMEOUT)
        , PipeCacheId(NKikimr::MakePipePerNodeCacheID(false))
        , PrefixCells(TIndexTableImplReader::ParsePrefixCells(Settings))
        , MainTableReader(TMainTableReader::FromSettings(Counters, Snapshot, LogPrefix, Settings))
        , IndexTableReader(TIndexTableImplReader::FromSettings(Counters, Snapshot, LogPrefix, Settings, MainTableReader->GetWithRelevance()))
        , DocsTableReader(TDocsTableReader::FromSettings(Counters, Snapshot, LogPrefix, Settings, MainTableReader->GetWithRelevance()))
        , StatsTableReader(TStatsTableReader::FromSettings(Counters, Snapshot, LogPrefix, Settings, MainTableReader->GetWithRelevance(), PrefixCells))
        , UniqueIndexReader(TUniqueIndexReader::FromSettings(Counters, Snapshot, LogPrefix, Settings))
        , UseRowIdAsDocId(UniqueIndexReader != nullptr)
        , ReadSpan(TWilsonKqp::ReadActor, NWilson::TTraceId(traceId), "Full-text search")
        , ReadsState(Counters, LogPrefix, ReadSpan.GetTraceId())
        , DocsReadingQueue(this->SelfId(), ReadsState)
    {
        Y_ABORT_UNLESS(Arena);
        Y_ABORT_UNLESS(Settings->GetArena() == Arena->Get());

        IngressStats.Level = statsLevel;

        if (Settings->HasLimit() && Settings->GetLimit() > 0) {
            Limit = Settings->GetLimit();
        }

        YQL_ENSURE(!Settings->GetSorted() || (!UseRowIdAsDocId && !MainTableReader->GetWithRelevance()));

        // Ordered reads can stop early even when a row filter keeps LIMIT above the source.
        if ((Limit > 0 || Settings->GetSorted()) && !MainTableReader->GetWithRelevance() && IndexTableReader->GetIsCompact()) {
            IndexTableReader->SetReadMaxBytes(gFulltextPostingReadMaxBytesWithLimit);
        }

        if (Settings->HasLockTxId()) {
            const ui64 lockTxId = Settings->GetLockTxId();
            const ui32 lockNodeId = Settings->GetLockNodeId();
            const auto lockMode = Settings->GetLockMode();
            if (MainTableReader) {
                MainTableReader->SetLockTxId(lockTxId, lockNodeId, lockMode);
            }
            if (IndexTableReader) {
                IndexTableReader->SetLockTxId(lockTxId, lockNodeId, lockMode);
            }
            if (DocsTableReader) {
                DocsTableReader->SetLockTxId(lockTxId, lockNodeId, lockMode);
            }
            if (StatsTableReader) {
                StatsTableReader->SetLockTxId(lockTxId, lockNodeId, lockMode);
            }
            if (UniqueIndexReader) {
                UniqueIndexReader->SetLockTxId(lockTxId, lockNodeId, lockMode);
            }
        }

        if (Settings->GetQuerySpanId()) {
            const ui64 spanId = Settings->GetQuerySpanId();
            if (MainTableReader) {
                MainTableReader->SetQuerySpanId(spanId);
            }
            if (IndexTableReader) {
                IndexTableReader->SetQuerySpanId(spanId);
            }
            if (DocsTableReader) {
                DocsTableReader->SetQuerySpanId(spanId);
            }
            if (StatsTableReader) {
                StatsTableReader->SetQuerySpanId(spanId);
            }
            if (UniqueIndexReader) {
                UniqueIndexReader->SetQuerySpanId(spanId);
            }
        }
    }

    void Bootstrap() {
        ReadsState.SetSelfId(this->SelfId());
        LogPrefix = TStringBuilder() << "SelfId: " << this->SelfId() << ", " << LogPrefix;
        this->Become(&TThis::StateWork);
        PrepareTableReaders();
    }

    ui64 GetInputIndex() const override {
        return InputIndex;
    }

    const TDqAsyncStats& GetIngressStats() const override {
        return IngressStats;
    }

    // Pull interface called by the compute actor.
    // Drains ResultQueue into resultBatch up to freeSpace bytes or LIMIT rows.
    // Sets finished=true when all reads are done and the queue is empty.
    i64 GetAsyncInputData(
        NKikimr::NMiniKQL::TUnboxedValueBatch& resultBatch,
        TMaybe<TInstant>&,
        bool& finished,
        i64 freeSpace) override
    {
        YQL_ENSURE(!resultBatch.IsWide(), "Wide stream is not supported");

        PendingNotify = false;
        auto guard = BindAllocator();
        i64 computeBytes = 0;

        while (HasReadyRow()) {
            TDocInfo& documentInfo = ResultQueue.front().GetRef();
            ProducedItemsCount++;

            auto row = documentInfo.GetRow(QueryCtx.GetRef(), HolderFactory, computeBytes);
            resultBatch.emplace_back(std::move(row));

            ResultQueue.pop_front();
            if (Limit > 0 && ProducedItemsCount >= static_cast<ui64>(Limit)) {
                break;
            }

            if (computeBytes > freeSpace) {
                break;
            }
        }

        FetchNextMatches();
        if (!ResultQueue.empty()) {
            NotifyCA();
        }

        finished = IsFinished();
        return computeBytes;
    }

    TMaybe<google::protobuf::Any> ExtraData() override {
        google::protobuf::Any result;
        result.PackFrom(LockInfo.GetExtraData());
        return result;
    }

    void SaveState(const NDqProto::TCheckpoint&, TSourceState&) override {}
    void CommitState(const NDqProto::TCheckpoint&) override {}
    void LoadState(const TSourceState&) override {}

    // Cancel all in-flight reads and disconnect all pipes on actor destruction.
    void PassAway() override {
        for (const auto& [id, state] : ReadsState.GetReads()) {
            CancelRead(id, state.ShardId);
        }
        this->Send(PipeCacheId, NActors::NewEvent<TEvPipeCache::TEvUnlink>(0));
        if (ReadSpan) {
            ReadSpan.Attribute("ydb.output_rows", static_cast<i64>(ProducedItemsCount));
            if (IsFinished()) {
                ReadSpan.EndOk();
            } else {
                ReadSpan.End();
            }
        }
        TBase::PassAway();
    }

    void RuntimeError(const TString& message, NYql::NDqProto::StatusIds::StatusCode statusCode,
        const NYql::TIssues& subIssues = {}, NYql::TIssueCode issueCode = 0)
    {
        if (ReadSpan) {
            ReadSpan.EndError(message);
        }
        NYql::TIssue issue(message);
        issue.SetCode(issueCode, NYql::TSeverityIds::S_ERROR);
        for (const auto& subIssue : subIssues) {
            issue.AddSubIssue(MakeIntrusive<NYql::TIssue>(subIssue));
        }
        NYql::TIssues issues;
        issues.AddIssue(std::move(issue));
        this->Send(ComputeActorId, NActors::NewEvent<TEvAsyncInputError>(InputIndex, std::move(issues), statusCode));
    }

    bool IsFinished() {
        return (ReadsState.Empty() && !ResolveInProgress && (!MergeAlgo || MergeAlgo->Done())
            && ResultQueue.empty() && TopKQueue.empty() && RowIdResolvePendingQueue.empty())
            || (Limit > 0 && ProducedItemsCount >= static_cast<ui64>(Limit));
    }

    // Shard replies can arrive out of order. Deliver the ready prefix in posting order.
    bool HasReadyRow() const {
        return !ResultQueue.empty() && ResultQueue.front()->IsCovered(MainTableCovered);
    }

    // Send TEvNewAsyncInputDataArrived to the compute actor so it calls
    // GetAsyncInputData().  Coalesced: only one notification in flight at a time.
    void NotifyCA() {
        if (!PendingNotify && (HasReadyRow() || IsFinished())) {
            this->Send(ComputeActorId, NActors::NewEvent<TEvNewAsyncInputDataArrived>(InputIndex));
            PendingNotify = true;
        }
    }

    // Main event dispatch.  All actor work happens in this state.
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvDataShard::TEvReadResult, HandleReadResult);
            hFunc(TEvTxProxySchemeCache::TEvResolveKeySetResult, HandleResolve);
            hFunc(TEvPipeCache::TEvDeliveryProblem, HandleError);
            hFunc(TEvPrivate::TEvRetryRead, HandleRetryRead);
            hFunc(TEvPrivate::TEvRetrySingleRead, HandleRetrySingleRead);
            IgnoreFunc(TEvInterconnect::TEvNodeConnected);
            IgnoreFunc(TEvTxProxySchemeCache::TEvInvalidateTableResult);
        }
    }

    bool OnUnhandledException(const std::exception_ptr& exception) override {
        try {
            if (exception) {
                std::rethrow_exception(exception);
            }
        } catch (const std::exception& ex) {
            RuntimeError(ex.what(), NYql::NDqProto::StatusIds::INTERNAL_ERROR);
            return true;
        } catch (const TMemoryLimitExceededException& ex) {
            RuntimeError("Memory limit exceeded at full text source", NYql::NDqProto::StatusIds::PRECONDITION_FAILED);
            return true;
        }

        return false;
    }

    bool OnUnhandledException(const std::exception&) override {
        return false;
    }

    void HandleRetryRead(TEvPrivate::TEvRetryRead::TPtr& ev) {
        DoRetryRead(ev->Get()->ShardId);
    }

    void HandleRetrySingleRead(TEvPrivate::TEvRetrySingleRead::TPtr& ev) {
        DoRetrySingleRead(ev->Get()->ReadId);
    }

    void RetryWordRead(ui64 wordIndex, ui64 readId) {
        YQL_ENSURE(wordIndex < Words.size(), "Word index out of bounds");
        auto& word = Words[wordIndex];
        word->BuildRangesToRead();
        ReadsState.RemoveRead(readId);
        word->PendingRead = false;
        FetchNextMatches();
    }

    void RetryTotalStatsRead(ui64 readId) {
        ReadsState.RemoveRead(readId);
        ReadTotalStats();
    }

    // Re-issue a single read by its ReadId, dispatching to the appropriate
    // retry path based on the read's EReadKind.
    void DoRetrySingleRead(ui64 readId) {
        auto readIt = ReadsState.FindPtr(readId);
        if (readIt == nullptr || !readIt->RetryScheduled || ReadsState.FindShardPtr(readIt->ShardId)->IsScheduledRetry) {
            // A pending shard retry also handles individually scheduled retries.
            return;
        }

        auto readInfo = *readIt;
        CancelRead(readId, readInfo.ShardId);

        switch (readInfo.ReadKind) {
            case EReadKind_DocumentStats:
                DocsReadingQueue.Retry(DocsTableReader.Get(), EReadKind_DocumentStats, readId);
                break;
            case EReadKind_Document:
                DocsReadingQueue.Retry(MainTableReader.Get(), EReadKind_Document, readId);
                break;
            case EReadKind_Word:
                RetryWordRead(readInfo.Cookie, readId);
                break;
            case EReadKind_TotalStats:
                RetryTotalStatsRead(readId);
                break;
            case EReadKind_RowIdResolve: {
                // Re-issue the entire batch of docs being resolved on this read.
                // Already-resolved docs (if a previous partial result was received)
                // will be re-resolved with identical data, which is safe.
                auto it = RowIdResolveItems.find(readId);
                YQL_ENSURE(it != RowIdResolveItems.end());
                std::vector<TDocInfoPtr> docs = std::move(it->second);
                RowIdResolveItems.erase(it);
                ReadsState.RemoveRead(readId);
                EnqueueRowIdResolve(docs);
                break;
            }
        }
    }

    void DoRetryRead(ui64 shardId) {
        auto shardIt = ReadsState.FindShardPtr(shardId);
        YQL_ENSURE(shardIt != nullptr);

        shardIt->IsScheduledRetry = false;

        std::vector<ui64> readsToRetry(shardIt->ReadIds.begin(), shardIt->ReadIds.end());

        for (ui64 readId : readsToRetry) {
            DoRetrySingleRead(readId);
        }
    }

    // Schedule a retry for all reads on a given shard.
    // Checks max retry limit, computes backoff delay, and either retries
    // immediately or schedules a TEvRetryRead timer event.
    bool ScheduleShardRetry(ui64 shardId, bool allowInstantRetry, NYql::NDqProto::StatusIds::StatusCode errorStatus) {
        auto shardIt = ReadsState.FindShardPtr(shardId);
        if (shardIt == nullptr || shardIt->ReadIds.empty()) {
            return false;
        }

        for (ui64 readId : shardIt->ReadIds) {
            auto* read = ReadsState.FindPtr(readId);
            YQL_ENSURE(read);
            read->RetryScheduled = true;
        }

        if (shardIt->IsScheduledRetry) {
            return true;
        }

        auto maxRetries = MaxShardRetries();
        if (ReadsState.CheckShardRetriesExceeded(shardId, maxRetries)) {
            RuntimeError(TStringBuilder() << "Max shard retries ("<< maxRetries << ") exceeded for shard " << shardId, errorStatus);
            return false;
        }

        auto delay = ReadsState.GetDelay(shardId, allowInstantRetry);
        if (delay > TDuration::Zero()) {
            shardIt->IsScheduledRetry = true;
            TlsActivationContext->Schedule(delay, IEventHandle::Create(this->SelfId(), this->SelfId(), NActors::NewEvent<typename TEvPrivate::TEvRetryRead>(shardId)));
        } else {
            DoRetryRead(shardId);
        }
        return true;
    }

    // Handle broken pipe to a datashard tablet.
    // Resets pipe tracking and schedules a retry for all reads on that shard.
    void HandleError(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        YDB_LOG_ERROR("Received TEvDeliveryProblem from datashard",
            {"logPrefix", this->LogPrefix},
            {"tablet", ev->Get()->TabletId});

        ui64 shardId = ev->Get()->TabletId;
        ReadsState.UntrackPipe(shardId);

        Counters->IteratorDeliveryProblems->Inc();
        ScheduleShardRetry(shardId, true, NYql::NDqProto::StatusIds::INTERNAL_ERROR);
    }

    // Phase 1 completion: SchemeCache returns partition boundaries for all tables.
    // Stores partition info in each reader, then kicks off Phase 2:
    //   - Tokenize the search query.
    //   - If relevance mode: read stats, then proceed to StartWordReads.
    //   - If plain mode: go directly to StartWordReads.
    void HandleResolve(TEvTxProxySchemeCache::TEvResolveKeySetResult::TPtr& ev) {
        YDB_LOG_DEBUG("Received TEvResolveKeySetResult",
            {"logPrefix", this->LogPrefix});
        ResolveInProgress = false;

        if (ev->Get()->Request->ErrorCount > 0) {
            for(const auto& entry : ev->Get()->Request->ResultSet) {
                YDB_LOG_ERROR("Table resolve error",
                    {"logPrefix", this->LogPrefix},
                    {"tableId", entry.KeyDescription->TableId},
                    {"status", entry.Status});
            }

            TString errorMsg = TStringBuilder() << "Failed to get partitioning for table. ";
            return RuntimeError(errorMsg, NYql::NDqProto::StatusIds::SCHEME_ERROR);
        }

        auto& resultSet = ev->Get()->Request->ResultSet;
        size_t expectedCount = 2;
        YQL_ENSURE(resultSet.size() >= expectedCount, "Expected at least " << expectedCount << " tables for fulltext index");
        MainTableReader->SetPartitionInfo(resultSet[0].KeyDescription);
        IndexTableReader->SetPartitionInfo(resultSet[1].KeyDescription);
        if (Settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextRelevance ||
            Settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance) {
            expectedCount += (DocsTableReader ? 1 : 0) + (StatsTableReader ? 1 : 0);
            YQL_ENSURE(resultSet.size() >= expectedCount, "Expected at least " << expectedCount << " tables for fulltext_relevance index");
            if (DocsTableReader) {
                DocsTableReader->SetPartitionInfo(resultSet[expectedCount-2].KeyDescription);
            }
            if (StatsTableReader) {
                StatsTableReader->SetPartitionInfo(resultSet[expectedCount-1].KeyDescription);
            }
        }
        if (UniqueIndexReader) {
            expectedCount++;
            YQL_ENSURE(resultSet.size() >= expectedCount, "Expected at least " << expectedCount << " tables for fulltext index with surrogate key");
            UniqueIndexReader->SetPartitionInfo(resultSet[expectedCount-1].KeyDescription);
        }
        YQL_ENSURE(resultSet.size() == expectedCount, "Expected " << expectedCount << " tables for fulltext index");

        if (ExtractAndTokenizeExpression()) {
            if (StatsTableReader) {
                ReadTotalStats();
            } else {
                StartWordReads();
            }
        }
    }

    void ReadTotalStats() {
        ui64 readId = ReadsState.GetNextReadId();
        auto [shardId, request] = StatsTableReader->GetTotalStatsRequest(readId);
        ReadsState.SendEvRead(shardId, request, TReadInfo{.ReadKind = EReadKind_TotalStats, .Cookie = readId, .ShardId = shardId});
    }

    // Process main table read results: match each returned row to the
    // corresponding TDocumentInfo (by doc_id order), store the row cells,
    // and push completed documents into ResultQueue for delivery.
    void DocumentDetailsResult(NKikimr::TEvDataShard::TEvReadResult &msg, ui64 readId, bool finished) {
        auto& readItems = DocsReadingQueue.GetReadItems(readId);

        ui64 rows = 0;
        ui64 bytes = 0;
        for(size_t i = 0; i < msg.GetRowsCount(); ++i) {
            if (!Settings->GetSorted() && Limit > 0 && ProducedItemsCount + ResultQueue.size() >= static_cast<ui64>(Limit)) {
                DocsReadingQueue.ClearReadItems(readItems);
                break;
            }

            const auto& row = msg.GetCells(i);
            for(const auto& cell: row) {
                bytes += std::max(cell.Size(), (ui32)8);
            }

            rows++;
            auto& doc = readItems.GetItem();
            // In UseRowIdAsDocId mode the main table is keyed by the user PK (not
            // the synthetic doc_id), so row[0] is a PK cell and cannot be parsed
            // as TDocId. The queue is FIFO and the datashard returns rows in key
            // order, matching the order we issued point lookups.
            if (!UseRowIdAsDocId) {
                YQL_ENSURE(doc->DocumentNumId == row.at(0).AsValue<TDocId>(), "detected out of order document reading");
            }
            doc->AddRow(row);
            if (!Settings->GetSorted()) {
                ResultQueue.push_back(std::move(doc));
            }
            readItems.PopItem();
        }

        MainTableReader->RecvStats(rows, bytes);

        DocsReadingQueue.UpdateReadStatus(readId, readItems, finished);

        // Notify about possibly empty result
        NotifyCA();
    }

    // Issue prefix range scans on the unique-index impl-table to resolve
    // __ydb_row_id -> primary key for a batch of matched documents.  The impl-table
    // key is (__ydb_row_id, pk_cols...), so a prefix scan keyed by [__ydb_row_id] is a
    // point lookup that returns the row containing all primary-key cells.
    void EnqueueRowIdResolve(std::vector<TDocInfoPtr>& docInfos) {
        YQL_ENSURE(UniqueIndexReader);
        absl::flat_hash_map<ui64, std::pair<ui64, std::deque<TOwnedTableRange>>> byShard;
        absl::flat_hash_map<ui64, std::vector<TDocInfoPtr>> docsByReadId;
        for (auto& doc : docInfos) {
            // Row-id indexes (plain, relevance and compact alike) store the full __ydb_row_id as the
            // doc id, so it is the unique-index lookup key directly.
            ui64 rowId = doc->DocumentNumId;
            TVector<TCell> rowIdCells = {TCell::Make(rowId)};
            TTableRange range(rowIdCells, true, rowIdCells, true, false /*not a point*/);
            auto partitions = UniqueIndexReader->GetRangePartitioning(range);
            YQL_ENSURE(partitions.size() == 1, "Expected single partition for __ydb_row_id resolve, got " << partitions.size());
            ui64 shardId = partitions[0].ShardId;
            auto& [readId, ranges] = byShard[shardId];
            if (readId == 0) {
                readId = ReadsState.GetNextReadId();
            }
            ranges.emplace_back(TOwnedTableRange(partitions[0].TableRange));
            docsByReadId[readId].emplace_back(doc);
        }
        docInfos.clear();

        for (auto& [shardId, pair] : byShard) {
            auto& [readId, ranges] = pair;
            auto evRead = UniqueIndexReader->GetReadRequest(readId, ranges);
            RowIdResolveItems[readId] = std::move(docsByReadId[readId]);
            ReadsState.SendEvRead(shardId, evRead, TReadInfo{.ReadKind = EReadKind_RowIdResolve, .Cookie = readId, .ShardId = shardId});
        }
    }

    // Drain RowIdResolvePendingQueue in batches of RowIdResolveBatchSize.
    void DrainRowIdResolveQueue() {
        if (RowIdResolvePendingQueue.empty() || !RowIdResolveItems.empty()) {
            return;
        }

        size_t count = std::min(RowIdResolvePendingQueue.size(), RowIdResolveBatchSize);
        std::vector<TDocInfoPtr> batch;
        batch.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            batch.emplace_back(std::move(RowIdResolvePendingQueue.front()));
            RowIdResolvePendingQueue.pop_front();
        }
        EnqueueRowIdResolve(batch);
    }

    // Process unique-index resolve results: match returned rows by __ydb_row_id
    // (the first cell of the impl-table key) to the corresponding docs and
    // assign their primary-key cells from the remaining key columns.  When the
    // read is finished, all docs in the batch must be resolved; then resume
    // the post-match pipeline via FetchDocumentDetails.
    void RowIdResolveResult(NKikimr::TEvDataShard::TEvReadResult& msg, ui64 readId, bool finished) {
        auto it = RowIdResolveItems.find(readId);
        YQL_ENSURE(it != RowIdResolveItems.end(), "RowIdResolveResult: unknown readId " << readId);
        auto& docs = it->second;

        absl::flat_hash_map<TDocId, TDocInfoPtr> docsByRowId;
        docsByRowId.reserve(docs.size());
        for (auto& doc : docs) {
            // The doc id is the full __ydb_row_id, which is exactly the unique-index row's first key cell.
            docsByRowId.emplace(doc->DocumentNumId, doc);
        }

        ui64 rows = 0;
        ui64 bytes = 0;
        for (size_t i = 0; i < msg.GetRowsCount(); ++i) {
            const auto& row = msg.GetCells(i);
            for (const auto& cell : row) {
                bytes += std::max(cell.Size(), (ui32)8);
            }
            rows++;
            YQL_ENSURE(row.size() >= 2, "Unique-index row must have at least 2 cells (__ydb_row_id, pk...)");
            TDocId rowId = row.at(0).AsValue<TDocId>();
            auto docIt = docsByRowId.find(rowId);
            YQL_ENSURE(docIt != docsByRowId.end(), "Unique-index resolve returned unexpected __ydb_row_id");
            docIt->second->SetPkCells(row.subspan(1));
        }

        UniqueIndexReader->RecvStats(rows, bytes);

        if (finished) {
            std::vector<TDocInfoPtr> resolvedDocs = std::move(it->second);
            RowIdResolveItems.erase(it);
            for (auto& doc : resolvedDocs) {
                YQL_ENSURE(doc->HasPkResolved(),
                    "Missing __ydb_row_id " << doc->DocumentNumId << " in unique index (orphan posting entry)");
            }
            FetchDocumentDetails(resolvedDocs);
            // Dispatch the next batch from the pending queue (non-relevance batching).
            DrainRowIdResolveQueue();
        }
    }

    // Process docs table read results (Arrow format): extract doc_id and
    // doc_length, set each document's length for BM25 scoring, then continue
    // to FetchDocumentDetails for the next pipeline step.
    void DocumentStatsResultArrow(NKikimr::TEvDataShard::TEvReadResult &msg, ui64 readId, bool finished) {

        auto& readItems = DocsReadingQueue.GetReadItems(readId);
        std::vector<TDocInfoPtr> documentInfos;
        auto batch = msg.GetArrowBatch();
        size_t rows = msg.GetRowsCount();
        YQL_ENSURE(batch);
        YQL_ENSURE(batch->columns().size() >= 2);
        using TArrowArray = typename TDocIdTraits<TDocId>::TArrowArray;
        auto docIds = std::static_pointer_cast<TArrowArray>(batch->column(0));
        YQL_ENSURE(docIds);
        auto freq_array = std::static_pointer_cast<arrow::UInt32Array>(batch->column(1));
        YQL_ENSURE(freq_array);
        YQL_ENSURE(freq_array->length() == docIds->length());
        YQL_ENSURE((i64)rows == freq_array->length());

        DocsTableReader->RecvStats(rows, rows * (sizeof(TDocId) + sizeof(ui32)));

        for(size_t i = 0; i < rows; ++i) {
            TDocInfoPtr doc = readItems.GetItem();
            YQL_ENSURE(doc->DocumentNumId == docIds->Value(i), "detected out of order document reading");
            doc->SetDocumentLength(freq_array->Value(i));
            readItems.PopItem();
            documentInfos.emplace_back(doc);
        }

        DocsReadingQueue.UpdateReadStatus(readId, readItems, finished);

        FetchDocumentDetails(documentInfos);
    }

    void DocumentStatsResult(NKikimr::TEvDataShard::TEvReadResult &msg, ui64 readId, bool finished) {
        DocumentStatsResultArrow(msg, readId, finished);
    }

    // Process stats table result: extract DocCount and SumDocLength.
    // When all prerequisite reads (stats) are done, proceed to StartWordReads.
    void HandleTotalStatsResult(TEvDataShard::TEvReadResult& msg) {
        size_t rows = msg.GetRowsCount();
        size_t bytes = 0;
        for (size_t i = 0; i < msg.GetRowsCount(); ++i) {
            const auto& row = msg.GetCells(i);
            for(const auto& cell: row) {
                bytes += cell.Size();
            }

            DocCount = StatsTableReader->GetDocCount(row);
            SumDocLength = StatsTableReader->GetSumDocLength(row);
        }

        StatsTableReader->RecvStats(rows, bytes);

        if (ReadsState.Empty()) {
            StartWordReads();
        }
    }

    // Process posting list read results for a token.
    // Feeds data into MergeAlgo, updates the resume key (StartReadKeyFrom),
    // and marks EOF after the last shard partition. Further reads wait until
    // FetchNextMatches consumes the buffered documents.
    void WordResult(std::unique_ptr<NKikimr::TEvDataShard::TEvReadResult> msg, ui64 wordIndex, bool finished) {
        YQL_ENSURE(wordIndex < Words.size());
        auto& incomingWordInfo = Words[wordIndex];

        const bool hasRows = msg->GetRowsCount() > 0;
        MergeAlgo->AddResult(wordIndex, std::move(msg));
        if (hasRows) {
            incomingWordInfo->StartReadKeyFrom = MergeAlgo->GetResumeKey(wordIndex);
            incomingWordInfo->StartReadKeyFromInclusive = false;
        }

        if (finished) {
            incomingWordInfo->PendingRead = false;
            if (incomingWordInfo->RangesToRead.empty()) {
                MergeAlgo->FinishTokenStream(wordIndex);
            }
        }

        FetchNextMatches();
    }

    template<typename TReader>
    void ExportTableReaderStats(NDqProto::TDqTaskStats* stats, const TIntrusivePtr<TReader>& reader) {
        NDqProto::TDqTableStats* tableStats = nullptr;
        for (size_t i = 0; i < stats->TablesSize(); ++i) {
            auto* table = stats->MutableTables(i);
            if (table->GetTablePath() == reader->GetTablePath()) {
                tableStats = table;
            }
        }

        if (!tableStats) {
            tableStats = stats->AddTables();
            tableStats->SetTablePath(reader->GetTablePath());
        }

        tableStats->SetReadRows(tableStats->GetReadRows() + reader->GetReadRows());
        tableStats->SetReadBytes(tableStats->GetReadBytes() + reader->GetReadBytes());
    }

    void FillExtraStats(NDqProto::TDqTaskStats* stats, bool last, const NYql::NDq::TDqMeteringStats*) override {
        if (last) {
            if (MergeAlgo) {
                auto [rows, bytes] = MergeAlgo->GetStats();
                IndexTableReader->RecvStats(rows, bytes);
            }

            ExportTableReaderStats(stats, MainTableReader);
            ExportTableReaderStats(stats, IndexTableReader);
            if (DocsTableReader) {
                ExportTableReaderStats(stats, DocsTableReader);
            }
            if (StatsTableReader) {
                ExportTableReaderStats(stats, StatsTableReader);
            }
            if (UniqueIndexReader) {
                ExportTableReaderStats(stats, UniqueIndexReader);
            }

            LockInfo.FillExtraStats(stats);
        }
    }

    void ScheduleReadRetry(ui64 readId, ui64 shardId, bool allowInstantRetry, NYql::NDqProto::StatusIds::StatusCode errorStatus,
        std::optional<TDuration> throttleDelay = std::nullopt)
    {
        auto* read = ReadsState.FindPtr(readId);
        YQL_ENSURE(read);
        read->RetryScheduled = true;
        auto maxRetries = MaxShardRetries();
        TDuration delay;
        if (!throttleDelay) {
            if (ReadsState.CheckShardRetriesExceeded(shardId, maxRetries)) {
                RuntimeError(TStringBuilder() << "Max retries (" << maxRetries << ") exceeded for read " << readId
                    << " on shard " << shardId, errorStatus);
                return;
            }
            delay = ReadsState.GetDelay(shardId, allowInstantRetry);
        } else {
            delay = *throttleDelay;
        }

        if (delay > TDuration::Zero()) {
            TlsActivationContext->Schedule(delay, IEventHandle::Create(this->SelfId(), this->SelfId(), NActors::NewEvent<typename TEvPrivate::TEvRetrySingleRead>(readId)));
        } else {
            DoRetrySingleRead(readId);
        }
    }

    // Human-readable name of the impl/main table a read targets, for diagnostics.
    static TStringBuf ReadKindName(EReadKind readKind) {
        switch (readKind) {
            case EReadKind_Word:          return "posting";
            case EReadKind_DocumentStats: return "docs";
            case EReadKind_Document:      return "main";
            case EReadKind_TotalStats:    return "stats";
            case EReadKind_RowIdResolve:  return "rowid_unique";
        }
    }

    // Path of the table a read targets, so an error names the exact (impl) table that failed.
    TString GetReadTablePath(EReadKind readKind) const {
        switch (readKind) {
            case EReadKind_Word:
                return IndexTableReader ? IndexTableReader->GetTablePath() : TString();
            case EReadKind_DocumentStats:
                return DocsTableReader ? DocsTableReader->GetTablePath() : TString();
            case EReadKind_Document:
                return MainTableReader ? MainTableReader->GetTablePath() : TString();
            case EReadKind_TotalStats:
                return StatsTableReader ? StatsTableReader->GetTablePath() : TString();
            case EReadKind_RowIdResolve:
                return UniqueIndexReader ? UniqueIndexReader->GetTablePath() : TString();
        }
    }

    // Handle error statuses in TEvReadResult.
    // OVERLOADED / INTERNAL_ERROR -> schedule retry with backoff.
    // NOT_FOUND (shard moved/split) -> reset pipe and retry.
    // Preserve BAD_REQUEST and abort other reads with ABORTED.
    void HandleReadResultError(ui64 readId, const TReadInfo& readInfo, const NKikimrTxDataShard::TEvReadResult& record) {
        ui64 shardId = readInfo.ShardId;
        auto statusCode = record.GetStatus().GetCode();

        NYql::TIssues shardIssues;
        NYql::IssuesFromMessage(record.GetStatus().GetIssues(), shardIssues);
        const TString tablePath = GetReadTablePath(static_cast<EReadKind>(readInfo.ReadKind));

        YDB_LOG_WARN("Read result returned an error",
            {"logPrefix", this->LogPrefix},
            {"readId", readId},
            {"shardId", shardId},
            {"readKind", ReadKindName(static_cast<EReadKind>(readInfo.ReadKind))},
            {"table", tablePath},
            {"status", Ydb::StatusIds::StatusCode_Name(statusCode)},
            {"issues", shardIssues.ToOneLineString()});

        switch (statusCode) {
            case Ydb::StatusIds::OVERLOADED: {
                const std::optional<TDuration> throttleDelay = record.HasThrottleDelayMs()
                    ? std::make_optional(TDuration::MilliSeconds(record.GetThrottleDelayMs()))
                    : std::nullopt;
                ScheduleReadRetry(readId, shardId, false, NYql::NDqProto::StatusIds::OVERLOADED, throttleDelay);
                return;
            }
            case Ydb::StatusIds::INTERNAL_ERROR: {
                ScheduleReadRetry(readId, shardId, true, NYql::NDqProto::StatusIds::INTERNAL_ERROR);
                return;
            }
            case Ydb::StatusIds::NOT_FOUND: {
                ReadsState.UntrackPipe(shardId);
                ScheduleReadRetry(readId, shardId, true, NYql::NDqProto::StatusIds::UNAVAILABLE);
                return;
            }
            case Ydb::StatusIds::BAD_REQUEST: {
                RuntimeError(TStringBuilder() << "Read request failed while reading table '" << tablePath
                    << "' (shard " << shardId << ", " << ReadKindName(static_cast<EReadKind>(readInfo.ReadKind)) << ")",
                    NYql::NDqProto::StatusIds::BAD_REQUEST, shardIssues, NYql::TIssuesIds::KIKIMR_BAD_REQUEST);
                return;
            }
            default: {
                RuntimeError(TStringBuilder() << "Read request aborted while reading table '" << tablePath
                    << "' (shard " << shardId << ", " << ReadKindName(static_cast<EReadKind>(readInfo.ReadKind))
                    << "), status: " << Ydb::StatusIds::StatusCode_Name(statusCode),
                    NYql::NDqProto::StatusIds::ABORTED, shardIssues);
                return;
            }
        }
    }

    // Central TEvReadResult dispatcher.
    // Validates the read id, logs diagnostics, handles errors, sends acks for
    // non-final results, then dispatches to the appropriate handler based on
    // the read's EReadKind.
    void HandleReadResult(TEvDataShard::TEvReadResult::TPtr& ev) {
        ui64 readId = ev->Get()->Record.GetReadId();
        auto& record = ev->Get()->Record;

        auto it = ReadsState.FindPtr(readId);
        if (it == nullptr) {
            return;
        }
        // Keep successful in-flight data while retrying; AckRead still suppresses ACKs.
        if (it->RetryScheduled && record.GetStatus().GetCode() != Ydb::StatusIds::SUCCESS) {
            return;
        }

        auto& readInfo = *it;

        LockInfo.Add(record);

        TStringBuilder txLocks;
        for (const auto& lock : record.GetTxLocks()) {
            txLocks << lock.ShortDebugString();
        }

        TStringBuilder brokenTxLocks;
        for (const auto& lock : record.GetBrokenTxLocks()) {
            brokenTxLocks << lock.ShortDebugString();
        }

        YDB_LOG_DEBUG("Received TEvReadResult from full text source",
            {"logPrefix", this->LogPrefix},
            {"cookie", readInfo.Cookie},
            {"readKind", (ui32)readInfo.ReadKind},
            {"shardId", readInfo.ShardId},
            {"readId", record.GetReadId()},
            {"seqNo", record.GetSeqNo()},
            {"status", Ydb::StatusIds::StatusCode_Name(record.GetStatus().GetCode())},
            {"finished", record.GetFinished()},
            {"rowCount", record.GetRowCount()},
            {"resultFormat", NKikimrDataEvents::EDataFormat_Name(record.GetResultFormat())},
            {"txLocks", txLocks},
            {"brokenTxLocks", brokenTxLocks});

        if (record.GetStatus().GetCode() != Ydb::StatusIds::SUCCESS) {
            readInfo.PendingAck = false;
            HandleReadResultError(readId, readInfo, record);
            return;
        }

        auto& msg = *ev->Get();
        ui64 cookie = readInfo.Cookie;
        auto readKind = readInfo.ReadKind;
        YQL_ENSURE(readInfo.LastSeqNo < record.GetSeqNo());
        readInfo.LastSeqNo = record.GetSeqNo();

        if (record.GetFinished()) {
            ReadsState.RemoveRead(readId, true);
        } else if (readKind == EReadKind_Word) {
            readInfo.PendingAck = true;
        } else {
            ReadsState.AckRead(readId);
        }

        switch (readKind) {
            case EReadKind_Document:
                DocumentDetailsResult(msg, readId, record.GetFinished());
                break;
            case EReadKind_DocumentStats:
                DocumentStatsResult(msg, readId, record.GetFinished());
                break;
            case EReadKind_Word:
                WordResult(std::unique_ptr<NKikimr::TEvDataShard::TEvReadResult>(ev->Release().Release()), cookie, record.GetFinished());
                break;
            case EReadKind_TotalStats:
                HandleTotalStatsResult(msg);
                break;
            case EReadKind_RowIdResolve:
                RowIdResolveResult(msg, readId, record.GetFinished());
                break;
        }
    }

};

// Factory function: creates a TFullTextSource actor and returns both the
// IDqComputeActorAsyncInput interface pointer and the IActor pointer (they
// are the same object, but the compute actor needs both to register the
// source and to register the actor in the actor system).
// Inspect the index impl (posting) table key columns to determine the doc_id type.
// The posting table key is (token, doc_id), so doc_id is the last key column.
static NScheme::TTypeId GetDocIdTypeId(const NKikimrKqp::TKqpFullTextSourceSettings* settings) {
    YQL_ENSURE(settings->GetIndexTables().size() >= 1);
    const auto& info = settings->GetIndexTables(settings->GetIndexTables().size() - 1);
    YQL_ENSURE(info.GetTable().GetPath().EndsWith(NTableIndex::ImplTable));
    const auto& keyColumns = info.GetKeyColumns();
    YQL_ENSURE(keyColumns.size() >= 1);
    size_t idx = keyColumns.size() - 1;
    if (settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompact ||
        settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance ||
        settings->GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextJsonCompact) {
        // Compact key is [prefix..., __ydb_token, __ydb_generation, __ydb_max_id]; the doc-id type
        // is that of __ydb_max_id, which sits right after the prefix columns and the token.
        const int numPrefix = settings->GetQuerySettings().GetPrefixColumns().size();
        YQL_ENSURE(keyColumns.size() == numPrefix + 3);
        idx = numPrefix + 2; // __ydb_max_id (after __ydb_generation)
    }
    return static_cast<NScheme::TTypeId>(keyColumns[idx].GetTypeId());
}

std::pair<NYql::NDq::IDqComputeActorAsyncInput*, IActor*> CreateKqpFullTextSource(const NKikimrKqp::TKqpFullTextSourceSettings* settings,
    TIntrusivePtr<NActors::TProtoArenaHolder> arena, // Arena for settings
    const NActors::TActorId& computeActorId,
    ui64 inputIndex,
    NYql::NDq::TCollectStatsLevel statsLevel,
    NYql::NDq::TTxId txId,
    ui64 taskId,
    const NKikimr::NMiniKQL::TTypeEnvironment& typeEnv,
    const NKikimr::NMiniKQL::THolderFactory& holderFactory,
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc,
    const NWilson::TTraceId& traceId,
    TIntrusivePtr<TKqpCounters> counters)
{
    auto makeActor = [&](auto docIdTag) -> std::pair<NYql::NDq::IDqComputeActorAsyncInput*, IActor*> {
        using TDocId = decltype(docIdTag);
        auto* actor = new TFullTextSource<TDocId>(settings, arena, computeActorId, inputIndex, statsLevel, txId, taskId, typeEnv, holderFactory, alloc, traceId, counters);
        return {actor, actor};
    };

    auto docIdType = GetDocIdTypeId(settings);
    switch (docIdType) {
        case NScheme::NTypeIds::Uint64: return makeActor(ui64{});
        case NScheme::NTypeIds::Int64:  return makeActor(i64{});
        case NScheme::NTypeIds::Uint32: return makeActor(ui32{});
        case NScheme::NTypeIds::Int32:  return makeActor(i32{});
    }
    YQL_ENSURE(false, "Unsupported fulltext doc_id type: "
        << NScheme::TypeName(NScheme::TTypeInfo(docIdType)));
}

// Register the full-text search source type with the DQ async I/O factory.
// Called once at system startup.  The factory uses the protobuf settings type
// (TKqpFullTextSourceSettings) as the discriminator to route source creation
// requests to CreateKqpFullTextSource.
void RegisterKqpFullTextSource(NYql::NDq::TDqAsyncIoFactory& factory, TIntrusivePtr<TKqpCounters> counters) {
    factory.RegisterSource<NKikimrKqp::TKqpFullTextSourceSettings>(
        TString(NYql::KqpFullTextSourceName),
        [counters] (const NKikimrKqp::TKqpFullTextSourceSettings* settings, NYql::NDq::TDqAsyncIoFactory::TSourceArguments&& args) {
            return CreateKqpFullTextSource(settings, args.Arena, args.ComputeActorId, args.InputIndex, args.StatsLevel,
        args.TxId, args.TaskId, args.TypeEnv, args.HolderFactory, args.Alloc, args.TraceId, counters);
        });
}

}
