#pragma once

#include "kqp_vector_index_levels_cache.h"

#include <ydb/core/protos/kqp.pb.h>
#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/core/tx/locks/sys_tables.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/library/yql/dq/proto/dq_tasks.pb.h>

#include <util/generic/hash.h>

#include <map>

namespace NKikimr {
namespace NKqp {

struct TLookupSettings {
    TString TablePath;
    TTableId TableId;
    TString Database;
    TString PoolId;

    ui32 AllowNullKeysPrefixSize;
    bool KeepRowsOrder;
    ui32 CookieFormatVersion = 0;
    NKqpProto::EStreamLookupStrategy LookupStrategy;
    std::unique_ptr<NKikimrKqp::TReadVectorTopK> VectorTopK;

    std::unordered_map<TString, TSysTables::TTableColumnInfo> KeyColumns;
    std::vector<TSysTables::TTableColumnInfo> InputColumns;
    std::vector<TSysTables::TTableColumnInfo> Columns;
};

class TStreamLookupShardReadResult{
public:
    ui64 ShardId;
    THolder<TEventHandle<TEvDataShard::TEvReadResult>> ReadResult;
    size_t UnprocessedResultRow = 0;
    size_t CalculatedSize = 0;

    TStreamLookupShardReadResult(const ui64 shardId, THolder<TEventHandle<TEvDataShard::TEvReadResult>> readResult, NMiniKQL::TAllocState* alloc);

    TStreamLookupShardReadResult(TStreamLookupShardReadResult&& other)
        : ShardId(other.ShardId)
        , ReadResult(std::move(other.ReadResult))
        , UnprocessedResultRow(other.UnprocessedResultRow)
        , CalculatedSize(std::exchange(other.CalculatedSize, 0))
    {}

    TStreamLookupShardReadResult& operator=(TStreamLookupShardReadResult&& other) {
        if (this != &other) {
            ShardId = other.ShardId;
            ReadResult = std::move(other.ReadResult);
            UnprocessedResultRow = other.UnprocessedResultRow;
            CalculatedSize = std::exchange(other.CalculatedSize, 0);
        }
        return *this;
    }
    void Untrack(NMiniKQL::TAllocState* alloc);
    ~TStreamLookupShardReadResult();
};

class TKqpStreamLookupWorker {
public:
    using TReadList = std::vector<std::pair<ui64, THolder<TEvDataShard::TEvRead>>>;
    using TPartitionInfo = TPartitioning::TCPtr;

    struct TReadResultStats {
        ui64 ReadRowsCount = 0;
        ui64 ReadBytesCount = 0;
        ui64 ResultRowsCount = 0;
        ui64 ResultBytesCount = 0;
        bool SizeLimitExceeded = false;

        void Add(const TReadResultStats& other) {
            ReadRowsCount += other.ReadRowsCount;
            ReadBytesCount += other.ReadBytesCount;
            ResultRowsCount += other.ResultRowsCount;
            ResultBytesCount += other.ResultBytesCount;
        }

        void Clear() {
            ReadRowsCount = 0;
            ReadBytesCount = 0;
            ResultRowsCount = 0;
            ResultBytesCount = 0;
        }
    };

public:
    TKqpStreamLookupWorker(TLookupSettings&& settings, const NMiniKQL::TTypeEnvironment& typeEnv,
        const NMiniKQL::THolderFactory& holderFactory);

    virtual ~TKqpStreamLookupWorker();

    virtual std::string GetTablePath() const;
    virtual TTableId GetTableId() const;

    const std::vector<NScheme::TTypeInfo>& GetKeyColumnTypes() const {
        return KeyColumnTypes;
    }

    virtual void AddInputRow(NUdf::TUnboxedValue inputRow) = 0;
    virtual void AddInputRow(TConstArrayRef<TCell> inputRow) = 0;
    virtual void RebuildRequest(const ui64 shardId, const ui64& prevReadId, ui64& newReadId) = 0;
    virtual void BuildRequests(const TPartitionInfo& partitioning, ui64& readId) = 0;
    virtual std::pair<ui64, THolder<TEvDataShard::TEvRead>> PopNextRequest() = 0;
    virtual size_t ScheduledRequestsCount() = 0;
    virtual void AddResult(TStreamLookupShardReadResult result) = 0;
    virtual TReadResultStats ReplyResult(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, i64 freeSpace) = 0;
    virtual TReadResultStats ReadAllResult(std::function<void(TConstArrayRef<TCell>)> reader) = 0;
    virtual bool AllRowsProcessed() = 0;
    virtual bool HasPendingResults() = 0;
    virtual void ResetRowsProcessing(ui64 readId) = 0;

    virtual void ClearResults(NMiniKQL::TAllocState& /*allocState*/) {}

protected:
    const NMiniKQL::TTypeEnvironment& TypeEnv;
    const NMiniKQL::THolderFactory& HolderFactory;
    const TLookupSettings Settings;

    std::vector<NScheme::TTypeInfo> KeyColumnTypes;
};

std::unique_ptr<TKqpStreamLookupWorker> CreateStreamLookupWorker(NKikimrKqp::TKqpStreamLookupSettings&& settings,
    ui64 taskId,
    const NMiniKQL::TTypeEnvironment& typeEnv, const NMiniKQL::THolderFactory& holderFactory,
    const NYql::NDqProto::TTaskInput& inputDesc, TIntrusivePtr<TVectorIndexLevelsCache> vectorIndexLevelsCache);

std::unique_ptr<TKqpStreamLookupWorker> CreateLookupWorker(TLookupSettings&& settings,
    const NMiniKQL::TTypeEnvironment& typeEnv, const NMiniKQL::THolderFactory& holderFactory);

// Cell index in a datashard read result. The request skips system columns, so their
// slots in ReadColumns must not shift the indexes of the columns that follow.
inline THashMap<TStringBuf, size_t> MakeStreamLookupReadColumnPositions(
    const std::map<std::string, TSysTables::TTableColumnInfo>& readColumns)
{
    THashMap<TStringBuf, size_t> positions;
    size_t position = 0;
    for (const auto& [name, column] : readColumns) {
        Y_UNUSED(column);
        if (!IsSystemColumn(name)) {
            positions.emplace(name, position++);
        }
    }
    return positions;
}

} // namespace NKqp
} // namespace NKikimr
