#pragma once

#include <util/generic/ptr.h>
#include <util/generic/yexception.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/protos/kqp_tablemetadata.pb.h>
#include <ydb/core/protos/kqp.pb.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>

namespace NKikimr {
namespace NKqp {

// O(1) ShardId-to-partition index over a resolved partitioning (kqp_shard_meta.h).
// Only referenced (by reference) here to keep this header's dependency graph light.
class TShardPartitionIndex;

class TDataShardRowTooLarge : public yexception {};

using TRowsRef = TConstArrayRef<TConstArrayRef<TCell>>;

class IDataBatch : public TThrRefBase {
public:
    virtual TString SerializeToString() const = 0;
    virtual i64 GetSerializedMemory() const = 0;
    virtual i64 GetMemory() const = 0;
    virtual bool IsEmpty() const = 0;
    virtual size_t GetRowsCount() const = 0;

    virtual std::shared_ptr<void> ExtractBatch() = 0;

    virtual void AttachAlloc(std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc) = 0;
    virtual void DetachAlloc() = 0;
    virtual bool AttachedAlloc() const = 0;
};

using IDataBatchPtr = TIntrusivePtr<IDataBatch>;

class IRowsBatcher : public TThrRefBase {
public:
    virtual bool IsEmpty() const = 0;
    virtual i64 GetMemory() const = 0;

    virtual void AddCell(const TCell& cell) = 0;
    virtual void AddRow() = 0;
    virtual IDataBatchPtr Flush() = 0;
};

using IRowsBatcherPtr = TIntrusivePtr<IRowsBatcher>;

IRowsBatcherPtr CreateRowsBatcher(
    size_t columnsCount,
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc = nullptr);

class IDataBatcher : public TThrRefBase {
public:
    virtual void AddData(const NMiniKQL::TUnboxedValueBatch& data) = 0;
    virtual i64 GetMemory() const = 0;
    virtual IDataBatchPtr Build() = 0;
};

using IDataBatcherPtr = TIntrusivePtr<IDataBatcher>;

IDataBatcherPtr CreateRowDataBatcher(
    const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> inputColumns,
    std::vector<ui32> writeIndex,
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc = nullptr,
    std::vector<ui32> readIndex = {});

IDataBatcherPtr CreateColumnDataBatcher(
    const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> inputColumns,
    std::vector<ui32> writeIndex,
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc = nullptr,
    std::vector<ui32> readIndex = {});

IDataBatcherPtr CreateStructOfRowsDataBatcher(
    const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> columns,
    const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> lookupColumns,
    std::vector<ui32> writeIndex,
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc = nullptr);

class IDataBatchProjection : public TThrRefBase {
public:
    virtual void AddRow(TConstArrayRef<TCell> row) = 0;
    virtual IDataBatchPtr Flush() = 0;
};

class IFulltextTokenizeProjection : public IDataBatchProjection {
public:
    virtual IDataBatchPtr FlushDocs() = 0;
    virtual IDataBatchPtr FlushDict() = 0;
    virtual IDataBatchPtr FlushStats() = 0;
    virtual void SetGen(NTableIndex::NFulltext::TGen gen) = 0;
};

using IDataBatchProjectionPtr = TIntrusivePtr<IDataBatchProjection>;

IDataBatchProjectionPtr CreateDataBatchProjection(
    TConstArrayRef<ui32> indexes,
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc);

IDataBatchProjectionPtr CreateFulltextTokenizeProjection(
    TConstArrayRef<NScheme::TTypeInfo> columnTypes,
    ui32 dataColumnCount,
    bool withFreq,
    bool added,
    const Ydb::Table::FulltextIndexSettings& settings,
    TConstArrayRef<ui32> indexes,
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc);

// Borrows column names from the sink settings for the duration of task construction.
class TWriteColumnMapping {
public:
    using TColumns = TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto>;

    TWriteColumnMapping(TColumns input, TColumns lookup);
    ui32 CountLocalDefaults(const THashSet<TStringBuf>& defaultColumns, TColumns output) const;
    std::vector<ui32> GetIndexes(TColumns output, bool preferLookup) const;

private:
    THashMap<TStringBuf, ui32> Input;
    THashMap<TStringBuf, ui32> Lookup;
};

bool IsEqual(
    TConstArrayRef<TCell> cells,
    const std::vector<ui32>& newIndexes,
    const std::vector<ui32>& oldIndexes,
    TConstArrayRef<NScheme::TTypeInfo> types);

// The view and its cells are borrowed from the row batch.
TRowsRef GetRows(const IDataBatchPtr& batch);

// Retry a rejected row in the same batch. After a successful drain the cursor is ready for the next batch.
class TReturningRowsCursor {
public:
    template<class TConsumer>
    bool Consume(const IDataBatchPtr& batch, TConsumer&& consumer) {
        const auto rows = GetRows(batch);
        while (Row < rows.size()) {
            if (!consumer(rows[Row])) {
                return false;
            }
            ++Row;
        }
        Row = 0;
        return true;
    }

private:
    size_t Row = 0;
};

std::vector<TConstArrayRef<TCell>> CutColumns(
    const std::vector<TConstArrayRef<TCell>>& rows, const ui32 columnsCount);

std::vector<ui32> BuildDefaultMap(
    const THashSet<TStringBuf>& defaultColumns,
    const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> inputColumns,
    const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> lookupColumns);

class TUniqueSecondaryKeyCollector {
public:
    TUniqueSecondaryKeyCollector(
        const TConstArrayRef<NScheme::TTypeInfo> primaryKeyColumnTypes,
        const TConstArrayRef<NScheme::TTypeInfo> secondaryKeyColumnTypes,
        const TConstArrayRef<ui32> secondaryKeyColumns,
        const TConstArrayRef<ui32> secondaryTableKeyColumns,
        const TConstArrayRef<ui32> primaryKeyInSecondaryTableKeyColumns);

    bool AddRow(const TConstArrayRef<TCell> row);
    bool AddSecondaryTableRow(const TConstArrayRef<TCell> row);

    using TKeysSet = THashSet<TConstArrayRef<TCell>, NKikimr::TCellVectorsHash, NKikimr::TCellVectorsEquals>;

    TKeysSet BuildUniqueSecondaryKeys();

private:
    bool AddRowImpl();

    const TConstArrayRef<NScheme::TTypeInfo> PrimaryKeyColumnTypes;
    const TConstArrayRef<NScheme::TTypeInfo> SecondaryKeyColumnTypes;
    const TConstArrayRef<ui32> SecondaryKeyColumns;
    const TConstArrayRef<ui32> SecondaryTableKeyColumns;
    const TConstArrayRef<ui32> PrimaryKeyInSecondaryTableKeyColumns;

    std::vector<std::vector<TCell>> Cells;
    TKeysSet UniqueCellsSet;
    THashMap<TConstArrayRef<TCell>, size_t, NKikimr::TCellVectorsHash, NKikimr::TCellVectorsEquals> PrimaryToSecondary;
    THashMap<TConstArrayRef<TCell>, size_t, NKikimr::TCellVectorsHash, NKikimr::TCellVectorsEquals> SecondaryToPrimary;
};

class IShardedWriteController : public TThrRefBase {
public:
    virtual void OnPartitioningChanged(
        const NSchemeCache::TSchemeCacheNavigate::TEntry& schemeEntry) = 0;
    virtual void OnPartitioningChanged(
        const TPartitioning::TCPtr& partitioning) = 0;

    // The partitioning the controller currently holds (the pre-update one while a new
    // partitioning is being applied). Used by the write actor to compute the covering
    // targets of shards removed by a split/merge.
    virtual TPartitioning::TCPtr GetPartitioning() const = 0;

    // The held partitioning with its O(1) shard lookup, used for repeated per-shard
    // metadata registrations and for the covering computation of removed shards.
    virtual const TShardPartitionIndex& GetShardPartitionIndex() const = 0;

    // Shards present in ShardsInfo but absent from the current partitioning: their
    // tablet ids were removed by a split/merge, their pending batches (if any) must be
    // re-routed to the shards now covering their key ranges.
    virtual TVector<ui64> GetDeletedShards() const = 0;

    // Re-route complete queues of removed shards, preserving each source's FIFO.
    // With EnableWriteSeqNum, also preserve WSN and fragment ranges, append the
    // previous destination to Ancestors, and place ancestors before current writes.
    // Empty fragments go to every partition intersecting the fragment range.
    // Without EnableWriteSeqNum, only non-empty row fragments are re-routed.
    // Only row-table controllers with EnableWriteSeqNum or Inconsistent.
    virtual void ReRouteShards(TVector<ui64>&& deletedShards) = 0;

    // Register empty shard records for the given shards so they receive covering
    // messages (prepare) at commit time. Used for split/merge covering shards that
    // received neither re-routed rows nor transferred TxManager locks: they still hold
    // the DataShard-side transferred chain of the removed shard and must join the
    // commit, or the distributed prepare would wait for them forever.
    virtual void EnsureShards(const TVector<ui64>& shardIds) = 0;

    using TWriteToken = ui64;

    // Tokens can open before routing is resolved. The caller schedules Write calls in effect order.
    virtual void Open(
        const TWriteToken token,
        const TTableId TableId,
        const NKikimrDataEvents::TEvWrite::TOperation::EOperationType operationType,
        TVector<NKikimrKqp::TKqpColumnMetadataProto>&& keyColumns,
        TVector<NKikimrKqp::TKqpColumnMetadataProto>&& inputColumns,
        const ui32 defaultColumnsCount,
        // MvccSnapshot of the operation that opened this write token. Each write
        // token belongs to exactly one operation, so the snapshot travels with it.
        const std::optional<NKikimrDataEvents::TMvccSnapshot>& mvccSnapshot) = 0;
    virtual void Write(
        const TWriteToken token,
        IDataBatchPtr&& data) = 0;
    virtual void Close(TWriteToken token) = 0;

    virtual void CleanupClosedTokens() = 0;

    virtual void FlushBuffer(const TWriteToken token) = 0;
    virtual void FlushBuffers() = 0;

    // Set the QuerySpanId for a write token (for TLI lock-break attribution).
    virtual void SetTokenQuerySpanId(TWriteToken token, ui64 querySpanId) = 0;
    // Get the QuerySpanId of the first pending batch for a shard (0 if none).
    virtual ui64 GetFirstBatchQuerySpanId(ui64 shardId) const = 0;
    // Get the MvccSnapshot that must be attached to the next message for a shard.
    // All in-flight batches of the message must share the same snapshot.
    virtual std::optional<NKikimrDataEvents::TMvccSnapshot> GetMessageMvccSnapshot(ui64 shardId) const = 0;

    virtual void Close() = 0;

    virtual void AddCoveringMessages() = 0;

    struct TPendingShardInfo {
        ui64 ShardId;
        bool HasRead;
        // QuerySpanId of the batch that triggered this shard update (for TLI attribution).
        ui64 QuerySpanId = 0;
    };
    // Explicit and memory-pressure flushes select the current batches for size-limited delivery.
    // Commit leaves new batches unrestricted and lets any previously selected flush finish.
    virtual TVector<ui64> StartFlush(bool limitPayload) = 0;
    // With a payload limit, return ready shards with previously selected batches
    // or their rerouted fragments. With a zero limit, return all ready shards.
    virtual TVector<ui64> GetPendingFlushShards() const = 0;
    virtual std::vector<TPendingShardInfo> ExtractShardUpdates() = 0;

    virtual ui64 GetShardsCount() const = 0;
    virtual TVector<ui64> GetShardsIds() const = 0;

    virtual bool HasShard(ui64 shardId) const = 0;

    struct TMessageMetadata {
        ui64 Cookie = 0;
        ui64 OperationsCount = 0;
        bool IsFinal = false;
        ui64 SendAttempts = 0;
        ui64 NextOverloadSeqNo = 0;
        bool WaitingForResolve = false;
    };
    // Queued batches have no message metadata until selected for a write.
    virtual std::optional<TMessageMetadata> GetMessageMetadata(ui64 shardId) = 0;

    virtual TMessageMetadata PrepareMessageMetadata(ui64 shardId) = 0;

    virtual ui64 AllocateMessageCookie(ui64 shardId) = 0;

    struct TSerializationResult {
        i64 TotalDataSize = 0;
        TVector<ui64> PayloadIndexes;
    };

    virtual TSerializationResult SerializeMessageToPayload(ui64 shardId, NKikimr::NEvents::TDataEvents::TEvWrite& evWrite, const bool isFinalPrepareOrCommit) = 0;

    struct TMessageAcknowledgedResult {
        ui64 DataSize = 0;
        bool IsShardEmpty = false;
        bool AllShardQueuesEmpty = false;
        // True if this shard needs another ordinary WRITE for the current size-limited flush.
        // Always false when the payload limit is zero.
        bool HasNextData = false;
    };

    virtual TMessageAcknowledgedResult OnMessageAcknowledged(ui64 shardId, ui64 cookie) = 0;
    virtual void OnMessageSent(ui64 shardId, ui64 cookie) = 0;

    virtual void ResetRetries(ui64 shardId, ui64 cookie) = 0;
    virtual void DeferRetryUntilResolve(ui64 shardId) = 0;

    virtual i64 GetMemory() const = 0;

    virtual bool IsAllWritesClosed() const = 0;
    virtual bool IsAllWritesFinished() const = 0;
    virtual bool HasInFlightBatches() const = 0;

    virtual bool IsReady() const = 0;
    virtual bool IsEmpty() const = 0;
};

using IShardedWriteControllerPtr = TIntrusivePtr<IShardedWriteController>;


struct TShardedWriteControllerSettings {
    i64 MemoryLimitTotal = 0;
    i64 ColumnShardMaxOperationBytes = 0;
    ui64 DataShardMaxWritePayloadBytes = 0;
    bool Inconsistent = false;
    bool EnableWriteSeqNum = false;
    ui64 WriterIndex = 0;
};

bool IsSupersededWriteResult(ui64 cookie, const std::optional<IShardedWriteController::TMessageMetadata>& metadata);

bool IsIgnorableSupersededStatus(NKikimrDataEvents::TEvWriteResult::EStatus status);

IShardedWriteControllerPtr CreateShardedWriteController(
    const TShardedWriteControllerSettings& settings,
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc);

}
}
