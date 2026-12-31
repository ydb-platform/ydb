#include "kqp_write_table.h"

#include <algorithm>
#include <unordered_set>
#include <utility>

#include <util/generic/cast.h>
#include <util/generic/size_literals.h>
#include <util/generic/yexception.h>
#include <ydb/core/base/fulltext.h>
#include <ydb/core/base/table_index.h>
#include <ydb/library/json_index/json_index.h>
#include <ydb/core/engine/mkql_keys.h>
#include <ydb/core/formats/arrow/arrow_batch_builder.h>
#include <ydb/core/kqp/arrow_memory_pool/kqp_arrow_memory_pool.h>
#include <ydb/core/kqp/common/kqp_row_builder.h>
#include <ydb/core/kqp/common/kqp_shard_meta.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/data_events/payload_helper.h>
#include <ydb/core/tx/schemeshard/olap/schema/schema.h>
#include <ydb/core/tx/sharding/sharding.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_log.h>
#include <yql/essentials/parser/pg_wrapper/interface/codec.h>
#include <yql/essentials/utils/yql_panic.h>

namespace NKikimr {
namespace NKqp {

namespace {

constexpr i64 DataShardMaxOperationBytes = 8_MB;

constexpr size_t InitialBatchPoolSize = 64_KB;

class TOffloadedPoolAllocator : public IAllocator {
public:
    TOffloadedPoolAllocator(std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> scopedAlloc)
        : Alloc(TDefaultAllocator::Instance())
        , ScopedAlloc(std::move(scopedAlloc))
        , AllocatedSize(0) {
    }

    ~TOffloadedPoolAllocator() {
        Y_DEBUG_ABORT_UNLESS(AllocatedSize == 0);
    }

    TBlock Allocate(size_t len) override {
        if (ScopedAlloc) {
            TGuard guard(*ScopedAlloc);
            ScopedAlloc->Ref().OffloadAlloc(len);
        }
        AllocatedSize += len;
        return Alloc->Allocate(len);
    }

    void Release(const TBlock& block) override {
        if (ScopedAlloc) {
            TGuard guard(*ScopedAlloc);
            ScopedAlloc->Ref().OffloadFree(block.Len);
        }
        AllocatedSize -= block.Len;
        Alloc->Release(block);
    }

    void Attach(std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> scopedAlloc) {
        YDB_LOG_ENSURE(!ScopedAlloc);
        {
            TGuard guard(*scopedAlloc);
            scopedAlloc->Ref().OffloadAlloc(AllocatedSize);
        }
        ScopedAlloc = std::move(scopedAlloc);
    }

    void Detach() {
        YDB_LOG_ENSURE(ScopedAlloc);
        {
            TGuard guard(*ScopedAlloc);
            ScopedAlloc->Ref().OffloadFree(AllocatedSize);
        }
        ScopedAlloc.reset();
    }

    bool Attached() const {
        return ScopedAlloc != nullptr;
    }

    std::unique_ptr<TMemoryPool> CreateMemoryPool() {
        return std::make_unique<TMemoryPool>(InitialBatchPoolSize, TMemoryPool::TExpGrow::Instance(), this);
    }

private:
    IAllocator* Alloc;
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> ScopedAlloc;

    size_t AllocatedSize;
};

using TOffloadedPoolAllocatorPtr = std::shared_ptr<TOffloadedPoolAllocator>;

TOffloadedPoolAllocatorPtr CreateOffloadedPoolAllocator(
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> scopedAlloc) {
    return std::make_shared<TOffloadedPoolAllocator>(std::move(scopedAlloc));
}

template <class T>
struct TNullableAllocLockOps {
    static inline void Acquire(T* t) noexcept {
        if (t) {
            t->Acquire();
        }
    }

    static inline void Release(T* t) noexcept {
        if (t) {
            t->Release();
        }
    }
};

using TNullableAllocGuard = TGuard<NKikimr::NMiniKQL::TScopedAlloc, TNullableAllocLockOps<NKikimr::NMiniKQL::TScopedAlloc>>;


class TColumnBatch : public IDataBatch {
public:
    using TRecordBatchPtr = std::shared_ptr<arrow::RecordBatch>;

    TString SerializeToString() const override {
        YDB_LOG_ENSURE(!Extracted);
        return NArrow::SerializeBatchNoCompression(Data);
    }

    i64 GetSerializedMemory() const override {
        YDB_LOG_ENSURE(!Extracted);
        return SerializedMemory;
    }

    i64 GetMemory() const override {
        YDB_LOG_ENSURE(!Extracted);
        return Memory;
    }

    bool IsEmpty() const override {
        YDB_LOG_ENSURE(!Extracted);
        return !Data || Data->num_rows() == 0;
    }

    size_t GetRowsCount() const override {
        YDB_LOG_ENSURE(!Extracted);
        return Data ? Data->num_rows() : 0;
    }

    TRecordBatchPtr Extract() {
        YDB_LOG_ENSURE(!Extracted);
        Extracted = true;
        SerializedMemory = 0;
        Memory = 0;
        return std::move(Data);
    }

    std::shared_ptr<void> ExtractBatch() override {
        return std::dynamic_pointer_cast<void>(Extract());
    }

    void DetachAlloc() override {
        Y_ABORT_UNLESS(false); // Write to CS doesn't need to move data between allocators.
    }

    void AttachAlloc(std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc) override {
        Y_ABORT_UNLESS(Alloc == alloc); // Write to CS doesn't need to move data between allocators.
    }

    bool AttachedAlloc() const override {
        return true;
    }

    explicit TColumnBatch(const TRecordBatchPtr& data, std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc = nullptr)
        : Alloc(alloc)
        , Data(data)
        , SerializedMemory(NArrow::GetBatchDataSize(Data))
        , Memory(NArrow::GetBatchMemorySize(Data)) {
    }

    ~TColumnBatch() {
        TNullableAllocGuard guard(Alloc.get());
        Data.reset();
    }

    const TRecordBatchPtr& GetData() const {
        return Data;
    }

private:
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc = nullptr;
    TRecordBatchPtr Data;
    i64 SerializedMemory = 0;
    i64 Memory = 0;

    bool Extracted = false;
};


// A CELLVEC matrix stores the cell vector body of each row under one matrix header.
ui64 SerializedRowBodySize(TConstArrayRef<TCell> row) {
    return TSerializedCellVec::SerializedSize(row) - sizeof(ui16);
}

class TRowBatch : public IDataBatch {
public:
    TString SerializeToString() const override {
        YDB_LOG_ENSURE(!Extracted);
        TVector<TCell> cells;
        if (!Rows.empty()) {
            cells.reserve(Rows.Size() * Rows.front().size());
        }
        for (const auto& row : Rows) {
            for (const auto& cell : row) {
                cells.push_back(cell);
            }
        }
        return TSerializedCellMatrix::Serialize(cells, Rows.Size(), !IsEmpty() ? Rows.front().size() : 0);
    }

    i64 GetSerializedMemory() const override {
        YDB_LOG_ENSURE(!Extracted);
        return SerializedMemory;
    }

    i64 GetMemory() const override {
        YDB_LOG_ENSURE(!Extracted);
        return Memory;
    }

    bool IsEmpty() const override {
        YDB_LOG_ENSURE(!Extracted);
        return Rows.empty();
    }

    size_t GetRowsCount() const override {
        YDB_LOG_ENSURE(!Extracted);
        return Rows.Size();
    }

    TOwnedCellVecBatch Extract() {
        YDB_LOG_ENSURE(!Extracted);
        Extracted = true;
        return std::move(Rows);
    }

    std::shared_ptr<void> ExtractBatch() override {
        auto r = std::make_shared<TOwnedCellVecBatch>(std::move(Extract()));
        return std::reinterpret_pointer_cast<void>(r);
    }

    void DetachAlloc() override {
        OffloadedAlloc->Detach();
    }

    void AttachAlloc(std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc) override {
        OffloadedAlloc->Attach(alloc);
    }

    bool AttachedAlloc() const override {
        return OffloadedAlloc->Attached();
    }

    explicit TRowBatch(const TOffloadedPoolAllocatorPtr& alloc)
        : TRowBatch(TOwnedCellVecBatch(alloc->CreateMemoryPool()), alloc, 0, GetCellMatrixHeaderSize()) {
    }

    TRowBatch(TOwnedCellVecBatch&& rows, TOffloadedPoolAllocatorPtr alloc, i64 memory, i64 serializedMemory)
        : OffloadedAlloc(std::move(alloc))
        , Rows(std::move(rows))
        , SerializedMemory(serializedMemory)
        , Memory(memory) {
    }

    const TOwnedCellVecBatch& GetRows() const {
        return Rows;
    }

private:
    TOffloadedPoolAllocatorPtr OffloadedAlloc;
    TOwnedCellVecBatch Rows;
    i64 SerializedMemory = 0;
    i64 Memory = 0;
    bool Extracted = false;
};

class IPayloadSerializer : public TThrRefBase {
public:
    virtual void AddData(IDataBatchPtr&& batch) = 0;
    virtual void AddBatch(IDataBatchPtr&& batch) = 0;

    virtual void Close() = 0;

    virtual bool IsEmpty() = 0;

    virtual NKikimrDataEvents::EDataFormat GetDataFormat() = 0;
    virtual const std::vector<ui32>& GetWriteColumnIds() const = 0;

    using TBatches = THashMap<ui64, std::deque<IDataBatchPtr>>;

    virtual TBatches FlushBatchesForce() = 0;

    virtual std::vector<std::pair<ui64, IDataBatchPtr>> SplitBatchByShards(IDataBatchPtr&&) {
        YDB_LOG_ENSURE(false); // not supported for OLAP at current time
        return {};
    }

    virtual i64 GetMemory() = 0;
};

using IPayloadSerializerPtr = TIntrusivePtr<IPayloadSerializer>;

TVector<TSysTables::TTableColumnInfo> BuildColumns(const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> inputColumns) {
    TVector<TSysTables::TTableColumnInfo> result;
    result.reserve(inputColumns.size());
    i32 number = 0;
    for (const auto& column : inputColumns) {
        NScheme::TTypeInfo typeInfo = NScheme::TypeInfoFromProto(column.GetTypeId(), column.GetTypeInfo());
        result.emplace_back(
            column.GetName(),
            column.GetId(),
            std::move(typeInfo),
            column.GetTypeInfo().GetPgTypeMod(),
            number++
        );
    }
    return result;
}

std::vector<ui32> BuildWriteColumnIds(
        const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> inputColumns) {
    std::vector<ui32> result;
    result.resize(inputColumns.size(), 0);
    for (size_t index = 0; index < inputColumns.size(); ++index) {
        result[index] = inputColumns.at(index).GetId();
    }
    return result;
}

std::set<std::string> BuildNotNullColumns(const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> inputColumns) {
    std::set<std::string> result;
    for (const auto& column : inputColumns) {
        if (column.GetNotNull()) {
            result.insert(column.GetName());
        }
    }
    return result;
}

std::vector<std::pair<TString, NScheme::TTypeInfo>> BuildBatchBuilderColumns(
    const std::vector<ui32>& writeIndex,
    const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> inputColumns) {
    std::vector<std::pair<TString, NScheme::TTypeInfo>> result(writeIndex.size());
    for (size_t index = 0; index < inputColumns.size(); ++index) {
        const auto& column = inputColumns[index];
        YDB_LOG_ENSURE(column.HasTypeId());
        auto typeInfoMod = NScheme::TypeInfoModFromProtoColumnType(column.GetTypeId(),
            column.HasTypeInfo() ? &column.GetTypeInfo() : nullptr);
        result[writeIndex[index]].first = column.GetName();
        result[writeIndex[index]].second = typeInfoMod.TypeInfo;
    }
    return result;
}

TVector<NScheme::TTypeInfo> BuildKeyColumnTypes(
    const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto>& keyColumns) {
    TVector<NScheme::TTypeInfo> keyColumnTypes;
    keyColumnTypes.reserve(keyColumns.size());
    for (const auto& column : keyColumns) {
        auto typeInfoMod = NScheme::TypeInfoModFromProtoColumnType(column.GetTypeId(),
            column.HasTypeInfo() ? &column.GetTypeInfo() : nullptr);
        keyColumnTypes.push_back(typeInfoMod.TypeInfo);
    }
    return keyColumnTypes;
}

class TColumnDataBatcher : public IDataBatcher {
public:
    using TRecordBatchPtr = std::shared_ptr<arrow::RecordBatch>;

    TColumnDataBatcher(
        const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> inputColumns,
        std::vector<ui32> writeIndex,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc,
        std::vector<ui32> readIndex)
            : Columns(BuildColumns(inputColumns))
            , WriteIndex(std::move(writeIndex))
            , ReadIndex(std::move(readIndex))
            , BatchBuilder(std::make_unique<NArrow::TArrowBatchBuilder>(
                arrow::Compression::UNCOMPRESSED,
                BuildNotNullColumns(inputColumns),
                alloc ? NKikimr::NMiniKQL::GetArrowMemoryPool() : arrow::default_memory_pool()))
            , Alloc(std::move(alloc)) {
        TString err;
        if (!BatchBuilder->Start(BuildBatchBuilderColumns(WriteIndex, inputColumns), 0, 0, err)) {
            yexception() << "Failed to start batch builder: " + err;
        }
    }

    ~TColumnDataBatcher() {
        TNullableAllocGuard guard(Alloc.get());
        BatchBuilder.reset();
    }

    void AddData(const NMiniKQL::TUnboxedValueBatch& data) override {
        TNullableAllocGuard guard(Alloc.get());
        TRowBuilder rowBuilder(Columns.size());
        data.ForEachRow([&](const auto& row) {
            for (size_t index = 0; index < Columns.size(); ++index) {
                auto readIndex = ReadIndex.empty() ? index : ReadIndex[index];
                rowBuilder.AddCell(
                    WriteIndex[index],
                    Columns[index].PType,
                    row.GetElement(readIndex),
                    Columns[index].PTypeMod);
            }
            BatchBuilder->AddRow(rowBuilder.BuildCells());
        });
    }

    i64 GetMemory() const override {
        return BatchBuilder->Bytes();
    }

    IDataBatchPtr Build() override {
        TNullableAllocGuard guard(Alloc.get());
        auto batch = BatchBuilder->FlushBatch(true);
        return MakeIntrusive<TColumnBatch>(std::move(batch), Alloc);
    }

private:
    const TVector<TSysTables::TTableColumnInfo> Columns;
    const std::vector<ui32> WriteIndex;
    const std::vector<ui32> ReadIndex;
    std::unique_ptr<NArrow::TArrowBatchBuilder> BatchBuilder;

    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;
};

std::shared_ptr<NSharding::IShardingBase> BuildColumnSharding(const NSchemeCache::TSchemeCacheNavigate::TEntry& schemeEntry) {
    YDB_LOG_ENSURE(schemeEntry.ColumnTableInfo);
    const auto& description = schemeEntry.ColumnTableInfo->Description;
    YDB_LOG_ENSURE(description.HasSchema());
    const auto& scheme = description.GetSchema();
    YDB_LOG_ENSURE(description.HasSharding());
    const auto& sharding = description.GetSharding();

    NSchemeShard::TOlapSchema olapSchema;
    olapSchema.ParseFromLocalDB(scheme);
    auto shardingConclusion = NSharding::IShardingBase::BuildFromProto(olapSchema, sharding);
    if (shardingConclusion.IsFail()) {
        ythrow yexception() << "Ydb::StatusIds::SCHEME_ERROR : " <<  shardingConclusion.GetErrorMessage();
    }
    YDB_LOG_ENSURE(shardingConclusion.GetResult() != nullptr);
    return shardingConclusion.DetachResult();
}

class TColumnShardPayloadSerializer : public IPayloadSerializer {
    using TRecordBatchPtr = std::shared_ptr<arrow::RecordBatch>;

    struct TUnpreparedBatch {
        ui64 TotalDataSize = 0;
        std::deque<TRecordBatchPtr> Batches;
    };

public:
    TColumnShardPayloadSerializer(
        std::shared_ptr<NSharding::IShardingBase> sharding,
        const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> inputColumns,
        const i64 maxOperationBytes,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc) // key columns then value columns
            : Sharding(std::move(sharding))
            , Columns(BuildColumns(inputColumns))
            , WriteColumnIds(BuildWriteColumnIds(inputColumns))
            , MaxOperationBytes(maxOperationBytes)
            , Alloc(std::move(alloc)) {
        YDB_LOG_ENSURE(MaxOperationBytes > 0);
        YDB_LOG_ENSURE(Alloc);
    }

    ~TColumnShardPayloadSerializer() {
        TGuard guard(*Alloc);
        UnpreparedBatches.clear();
        Batches.clear();
    }

    void AddData(IDataBatchPtr&& batch) override {
        YDB_LOG_ENSURE(!Closed);
        AddBatch(std::move(batch));
    }

    void AddBatch(IDataBatchPtr&& batch) override {
        TGuard guard(*Alloc);
        auto columnshardBatch = dynamic_cast<TColumnBatch*>(batch.Get());
        YDB_LOG_ENSURE(columnshardBatch);
        if (columnshardBatch->IsEmpty()) {
            return;
        }
        auto data = columnshardBatch->Extract();
        YDB_LOG_ENSURE(data);
        ShardAndFlushBatch(std::move(data), false);
    }

    void ShardAndFlushBatch(TRecordBatchPtr&& unshardedBatch, bool force) {
        auto split = Sharding->SplitByShardsToArrowBatches(unshardedBatch, NKikimr::NMiniKQL::GetArrowMemoryPool());
        Y_ENSURE(!split.empty() || !unshardedBatch->num_rows(), "No shards found for Arrow batch");
        for (auto [shardId, shardBatch] : split) {
            const i64 shardBatchMemory = NArrow::GetBatchDataSize(shardBatch);
            YDB_LOG_ENSURE(shardBatchMemory != 0);

            auto& unpreparedBatch = UnpreparedBatches[shardId];
            unpreparedBatch.TotalDataSize += shardBatchMemory;
            Memory += shardBatchMemory;
            unpreparedBatch.Batches.emplace_back(shardBatch);
            UnpreparedBatchedCount++;

            FlushUnpreparedBatch(shardId, unpreparedBatch, force);
        }
    }

    void FlushUnpreparedBatch(const ui64 shardId, TUnpreparedBatch& unpreparedBatch, bool force) {
        while (!unpreparedBatch.Batches.empty() && (unpreparedBatch.TotalDataSize >= static_cast<ui64>(MaxOperationBytes) || force)) {
            std::vector<TRecordBatchPtr> toPrepare;
            i64 toPrepareSize = 0;
            while (!unpreparedBatch.Batches.empty()) {
                auto batch = unpreparedBatch.Batches.front();
                unpreparedBatch.Batches.pop_front();
                YDB_LOG_ENSURE(UnpreparedBatchedCount > 0);
                UnpreparedBatchedCount--;
                YDB_LOG_ENSURE(batch->num_rows() > 0);
                const auto batchDataSize = NArrow::GetBatchDataSize(batch);
                unpreparedBatch.TotalDataSize -= batchDataSize;
                Memory -= batchDataSize;

                NArrow::TRowSizeCalculator rowCalculator(8);
                if (!rowCalculator.InitBatch(batch)) {
                    ythrow yexception() << "unexpected column type on batch initialization for row size calculator";
                }

                bool splitted = false;
                for (i64 index = 0; index < batch->num_rows(); ++index) {
                    i64 nextRowSize = rowCalculator.GetRowBytesSize(index);

                    if (toPrepareSize + nextRowSize >= MaxOperationBytes) {
                        toPrepare.push_back(batch->Slice(0, index));
                        unpreparedBatch.Batches.push_front(batch->Slice(index, batch->num_rows() - index));
                        UnpreparedBatchedCount++;

                        const auto newBatchDataSize = NArrow::GetBatchDataSize(unpreparedBatch.Batches.front());

                        unpreparedBatch.TotalDataSize += newBatchDataSize;
                        Memory += newBatchDataSize;

                        splitted = true;
                        break;
                    } else {
                        toPrepareSize += nextRowSize;
                    }
                }

                if (splitted) {
                    break;
                }

                toPrepare.push_back(batch);
            }

            YDB_LOG_ENSURE(!toPrepare.empty() && toPrepare.front()->num_rows() > 0);
            auto batch = MakeIntrusive<TColumnBatch>(NArrow::CombineBatches(toPrepare), Alloc);
            Batches[shardId].emplace_back(batch);
            Memory += batch->GetMemory();
            YDB_LOG_ENSURE(batch->GetMemory() != 0);
        }
    }

    void FlushUnpreparedForce() {
        for (auto& [shardId, unpreparedBatch] : UnpreparedBatches) {
            FlushUnpreparedBatch(shardId, unpreparedBatch, true);
        }
        UnpreparedBatches = {};
    }

    NKikimrDataEvents::EDataFormat GetDataFormat() override {
        return NKikimrDataEvents::FORMAT_ARROW;
    }

    virtual const std::vector<ui32>& GetWriteColumnIds() const override {
        return WriteColumnIds;
    }

    i64 GetMemory() override {
        return Memory;
    }

    void Close() override {
        TGuard guard(*Alloc);
        YDB_LOG_ENSURE(!Closed);
        Closed = true;
        FlushUnpreparedForce();
    }

    bool IsEmpty() override {
        return UnpreparedBatchedCount == 0 && Batches.empty();
    }

    TBatches FlushBatchesForce() override {
        TGuard guard(*Alloc);
        FlushUnpreparedForce();

        TBatches newBatches;
        std::swap(Batches, newBatches);
        for (const auto& [_, batches] : newBatches) {
            for (const auto& batch : batches) {
                Memory -= batch->GetMemory();
            }
        }
        return std::move(newBatches);
    }

private:
    const std::shared_ptr<NSharding::IShardingBase> Sharding;

    const TVector<TSysTables::TTableColumnInfo> Columns;
    const std::vector<ui32> WriteColumnIds;
    const i64 MaxOperationBytes;

    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;

    THashMap<ui64, TUnpreparedBatch> UnpreparedBatches;
    TBatches Batches;

    i64 Memory = 0;
    ui64 UnpreparedBatchedCount = 0;
    bool Closed = false;
};

class TRowsBatcher {
    class TBatch {
    public:
        explicit TBatch(const std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc>& alloc)
            : Alloc(CreateOffloadedPoolAllocator(alloc))
            , Rows(Alloc->CreateMemoryPool()) {
        }

        // The operation batching target includes in-memory cells. PayloadBytes tracks the wire size.
        i64 EstimateSizeWith(TConstArrayRef<TCell> row) const {
            return GetCellMatrixHeaderSize() + Memory + EstimateSize(row)
                + GetCellHeaderSize() * row.size() * (Rows.Size() + 1);
        }

        i64 AddRow(TConstArrayRef<TCell> row) {
            const ui64 rowBytes = SerializedRowBodySize(row);
            const i64 memory = Rows.Append(row);
            Memory += memory;
            PayloadBytes += rowBytes;
            return memory;
        }

        IDataBatchPtr Build() {
            return MakeIntrusive<TRowBatch>(std::move(Rows), std::move(Alloc),
                Memory, SafeIntegerCast<i64>(PayloadBytes));
        }

    private:
        TOffloadedPoolAllocatorPtr Alloc;
        TOwnedCellVecBatch Rows;
        i64 Memory = 0;
        ui64 PayloadBytes = GetCellMatrixHeaderSize();
    };

public:
    explicit TRowsBatcher(
            ui16 columnCount,
            std::optional<i64> maxBytesPerBatch,
            std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc)
        : ColumnCount(columnCount)
        , MaxBytesPerBatch(maxBytesPerBatch)
        , Alloc(std::move(alloc)) {
    }

    bool IsEmpty() const {
        return Batches.empty();
    }

    IDataBatchPtr Flush() {
        if (Batches.empty()) {
            // A lookup or projection can produce a valid batch with zero rows.
            return MakeIntrusive<TRowBatch>(CreateOffloadedPoolAllocator(Alloc));
        }
        YDB_LOG_ENSURE(MaxBytesPerBatch || Batches.size() == 1);
        auto result = Batches.front()->Build();
        Memory -= result->GetMemory();
        Batches.pop_front();
        return result;
    }

    i64 AddRow(TConstArrayRef<TCell> row) {
        YDB_LOG_ENSURE(row.size() == ColumnCount);
        if (Batches.empty() || (MaxBytesPerBatch && Batches.back()->EstimateSizeWith(row) > *MaxBytesPerBatch)) {
            Batches.emplace_back(std::make_unique<TBatch>(Alloc));
        }
        const i64 memory = Batches.back()->AddRow(row);
        Memory += memory;
        return memory;
    }

    i64 GetMemory() const {
        return Memory;
    }

private:
    std::deque<std::unique_ptr<TBatch>> Batches;
    ui16 ColumnCount;
    std::optional<i64> MaxBytesPerBatch;
    i64 Memory = 0;

    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;
};

class TRowsBatcherProxy : public IRowsBatcher {
public:
    TRowsBatcherProxy(const size_t columnsCount, std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc)
        : ColumnsCount(columnsCount)
        , RowBatcher(columnsCount, std::nullopt, alloc) {
        CurrentRow.reserve(columnsCount);
    }

    bool IsEmpty() const override {
        return RowBatcher.IsEmpty() && CurrentRow.empty();
    }

    i64 GetMemory() const override {
        return RowBatcher.GetMemory();
    }

    void AddCell(const TCell& cell) override {
        YDB_LOG_ENSURE(CurrentRow.size() < ColumnsCount);
        CurrentRow.push_back(cell);
    }

    void AddRow() override {
        YDB_LOG_ENSURE(CurrentRow.size() == ColumnsCount);
        RowBatcher.AddRow(CurrentRow);
        CurrentRow.clear();
    }

    IDataBatchPtr Flush() override {
        return RowBatcher.Flush();
    }

private:
    size_t ColumnsCount;
    TVector<TCell> CurrentRow;
    TRowsBatcher RowBatcher;
};

class TRowDataBatcher : public IDataBatcher {
public:
    TRowDataBatcher(
        const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> inputColumns,
        std::vector<ui32> writeIndex,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc,
        std::vector<ui32> readIndex)
            : Columns(BuildColumns(inputColumns))
            , WriteIndex(std::move(writeIndex))
            , ReadIndex(std::move(readIndex))
            , RowBatcher(Columns.size(), std::nullopt, alloc)
            , Alloc(alloc) {
    }

    void AddData(const NMiniKQL::TUnboxedValueBatch& data) override {
        TRowBuilder rowBuilder(Columns.size());
        data.ForEachRow([&](const auto& row) {
            for (size_t index = 0; index < Columns.size(); ++index) {
                auto readIndex = ReadIndex.empty() ? index : ReadIndex[index];
                rowBuilder.AddCell(
                    WriteIndex[index],
                    Columns[index].PType,
                    row.GetElement(readIndex),
                    Columns[index].PTypeMod);
            }
            auto cells = rowBuilder.BuildCells();
            YDB_LOG_ENSURE(cells.size() == Columns.size());
            RowBatcher.AddRow(cells);
        });
    }

    i64 GetMemory() const override {
        return RowBatcher.GetMemory();
    }

    IDataBatchPtr Build() override {
        return RowBatcher.Flush();
    }

private:
    const TVector<TSysTables::TTableColumnInfo> Columns;
    const std::vector<ui32> WriteIndex;
    const std::vector<ui32> ReadIndex;
    TRowsBatcher RowBatcher;

    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;
};

class TStructOfRowsDataBatcher : public IDataBatcher {
public:
    TStructOfRowsDataBatcher(
        const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> newColumns,
        const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> oldColumns,
        std::vector<ui32> writeIndex,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc)
        : NewColumns(BuildColumns(newColumns))
        , OldColumns(BuildColumns(oldColumns))
        , WriteIndex(std::move(writeIndex))
        , RowBatcher(NewColumns.size() + OldColumns.size(), std::nullopt, alloc)
        , Alloc(std::move(alloc)) {
    }

    void AddData(const NMiniKQL::TUnboxedValueBatch& data) override {
        TRowBuilder rowBuilder(NewColumns.size() + OldColumns.size());
        data.ForEachRow([&](const auto& row) {
            auto newStruct = row.GetElement(0);
            auto oldStruct = row.GetElement(1);
            for (size_t i = 0; i < NewColumns.size(); ++i) {
                rowBuilder.AddCell(
                    WriteIndex[i],
                    NewColumns[i].PType,
                    newStruct.GetElement(i),
                    NewColumns[i].PTypeMod);
            }
            for (size_t i = 0; i < OldColumns.size(); ++i) {
                rowBuilder.AddCell(
                    NewColumns.size() + i,
                    OldColumns[i].PType,
                    oldStruct.GetElement(i),
                    OldColumns[i].PTypeMod);
            }
            auto cells = rowBuilder.BuildCells();
            YDB_LOG_ENSURE(cells.size() == NewColumns.size() + OldColumns.size());
            RowBatcher.AddRow(cells);
        });
    }

    i64 GetMemory() const override {
        return RowBatcher.GetMemory();
    }

    IDataBatchPtr Build() override {
        return RowBatcher.Flush();
    }

private:
    const TVector<TSysTables::TTableColumnInfo> NewColumns;
    const TVector<TSysTables::TTableColumnInfo> OldColumns;
    const std::vector<ui32> WriteIndex;
    TRowsBatcher RowBatcher;
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;
};

class TDataShardPayloadSerializer : public IPayloadSerializer {
public:
    TDataShardPayloadSerializer(
        TPartitioning::TCPtr partitioning,
        const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto>& keyColumns,
        const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto>& inputColumns,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc)
        : Partitioning(std::move(partitioning))
        , Columns(BuildColumns(inputColumns))
        , WriteColumnIds(BuildWriteColumnIds(inputColumns))
        , KeyColumnTypes(BuildKeyColumnTypes(keyColumns))
        , Alloc(std::move(alloc)) {
        YDB_LOG_ENSURE(Alloc);
        YDB_LOG_ENSURE(Columns.size() <= std::numeric_limits<ui16>::max());
    }

    const TKeyDesc::TPartitionInfo& FindShard(TConstArrayRef<TCell> key, const TVector<TKeyDesc::TPartitionInfo>& partitioning) const {
        YDB_LOG_ENSURE(key.size() >= KeyColumnTypes.size());
        auto shardIter = std::lower_bound(
            std::begin(partitioning),
            std::end(partitioning),
            TArrayRef(key.data(), KeyColumnTypes.size()),
            [this](const auto &partition, const auto& key) {
                const auto& range = *partition.Range;
                return 0 > CompareBorders<true, false>(range.EndKeyPrefix.GetCells(), key,
                    range.IsInclusive || range.IsPoint, true, KeyColumnTypes);
            });

        YDB_LOG_ENSURE(shardIter != partitioning.end());
        return *shardIter;
    }

    void AddRow(TConstArrayRef<TCell> row, const TVector<TKeyDesc::TPartitionInfo>& partitioning) {
        const auto& shard = FindShard(row, partitioning);

        auto it = Batchers.try_emplace(shard.ShardId, Columns.size(), DataShardMaxOperationBytes, Alloc).first;
        YDB_LOG_ENSURE(row.size() == Columns.size());
        Memory += it->second.AddRow(row);
    }

    void AddData(IDataBatchPtr&& data) override {
        YDB_LOG_ENSURE(!Closed);
        AddBatch(std::move(data));
    }

    void AddBatch(IDataBatchPtr&& batch) override {
        auto datashardBatch = dynamic_cast<TRowBatch*>(batch.Get());
        YDB_LOG_ENSURE(datashardBatch);
        auto rows = datashardBatch->Extract();
        const auto& partitions = Partitioning->GetTablePartitioning();
        for (const auto& row : rows) {
            YDB_LOG_ENSURE(row.size() == Columns.size());
            AddRow(row, partitions);
        }
    }

    std::vector<std::pair<ui64, IDataBatchPtr>> SplitBatchByShards(IDataBatchPtr&& batch) override {
        auto datashardBatch = dynamic_cast<TRowBatch*>(batch.Get());
        YDB_LOG_ENSURE(datashardBatch);
        const i64 originalSerializedSize = datashardBatch->GetSerializedMemory();
        auto rows = datashardBatch->Extract();

        const auto& partitions = Partitioning->GetTablePartitioning();
        THashMap<ui64, TRowsBatcher> shardBatchers;
        for (const auto& row : rows) {
            YDB_LOG_ENSURE(row.size() == Columns.size());
            const auto& partition = FindShard(row, partitions);
            auto batcherIter = shardBatchers.find(partition.ShardId);
            if (batcherIter == std::end(shardBatchers)) {
                batcherIter = shardBatchers.emplace(
                    partition.ShardId,
                    // One immutable fragment per destination and chain position.
                    // Each fragment is no larger than the original operation, which
                    // may exceed the batching target for a single oversized row.
                    TRowsBatcher(Columns.size(), std::nullopt, Alloc)).first;
            }
            batcherIter->second.AddRow(row);
        }

        std::vector<std::pair<ui64, IDataBatchPtr>> result;
        result.reserve(shardBatchers.size());
        for (auto& [shardId, batcher] : shardBatchers) {
            auto fragment = batcher.Flush();
            YDB_LOG_ENSURE(!fragment->IsEmpty());
            YDB_LOG_ENSURE(batcher.IsEmpty());
            YDB_LOG_ENSURE(fragment->GetSerializedMemory() <= originalSerializedSize);
            result.emplace_back(shardId, std::move(fragment));
        }
        return result;
    }

    NKikimrDataEvents::EDataFormat GetDataFormat() override {
        return NKikimrDataEvents::FORMAT_CELLVEC;
    }

    virtual const std::vector<ui32>& GetWriteColumnIds() const override {
        return WriteColumnIds;
    }

    i64 GetMemory() override {
        return Memory;
    }

    void Close() override {
        YDB_LOG_ENSURE(!Closed);
        Closed = true;
    }

    bool IsEmpty() override {
        return Batchers.empty();
    }

    TBatches FlushBatchesForce() override {
        TBatches result;
        for (auto& [shardId, batcher] : Batchers) {
            Memory -= batcher.GetMemory();
            auto& shardBatches = result[shardId];
            while (!batcher.IsEmpty()) {
                shardBatches.emplace_back(batcher.Flush());
            }
        }
        Batchers.clear();
        YDB_LOG_ENSURE(Memory == 0);
        return result;
    }

private:
    const TPartitioning::TCPtr Partitioning;
    const TVector<TSysTables::TTableColumnInfo> Columns;
    const std::vector<ui32> WriteColumnIds;
    const TVector<NScheme::TTypeInfo> KeyColumnTypes;
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;

    THashMap<ui64, TRowsBatcher> Batchers;
    i64 Memory = 0;

    bool Closed = false;
};

class TDataBatchProjection : public IDataBatchProjection {
public:
    TDataBatchProjection(
        TConstArrayRef<ui32> indexes,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc)
            : Indexes(indexes.begin(), indexes.end())
            , Alloc(std::move(alloc))
            , RowBatcher(Indexes.size(), std::nullopt, Alloc) {
    }

    void AddRow(TConstArrayRef<TCell> row) override {
        const size_t columnsCount = Indexes.size();
        std::vector<TCell> cells(columnsCount);
        for (size_t index = 0; index < columnsCount; ++index) {
            cells[index] = row[Indexes[index]];
        }
        RowBatcher.AddRow(std::move(cells));
    }

    IDataBatchPtr Flush() override {
        auto result = RowBatcher.Flush();
        YQL_ENSURE(RowBatcher.IsEmpty());
        return result;
    }

private:
    TVector<ui32> Indexes;
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;
    TRowsBatcher RowBatcher;
};

template<class TDocId>
class TFulltextTokenizeProjection : public IFulltextTokenizeProjection {
    struct TPrefixBuffer {
        ui64 DocCount = 0;
        ui64 TotalDocLength = 0;
        THashMap<TString, THashMap<ui64, ui32>> Tokens;
    };
public:
    TFulltextTokenizeProjection(
        TConstArrayRef<NScheme::TTypeInfo> columnTypes,
        ui32 dataColumnCount,
        bool withFreq,
        bool added,
        const Ydb::Table::FulltextIndexSettings& settings,
        TConstArrayRef<ui32> indexes,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc)
        : DataColumnCount(dataColumnCount)
        , PrefixSize(columnTypes.size() - 2 - dataColumnCount)
        , TextTypeId(columnTypes.at(PrefixSize).GetTypeId())
        , WithFreq(withFreq)
        , Added(added)
        , Indexes(indexes.begin(), indexes.end())
        , Alloc(std::move(alloc))
        , RowBatcher(PrefixSize + 5, std::nullopt, Alloc)
        , DocsBatcher(Added ? 2 + DataColumnCount : 1, std::nullopt, Alloc)
        , DictBatcher(2, std::nullopt, Alloc)
        , StatsBatcher(PrefixSize ? 2 + PrefixSize : 3, std::nullopt, Alloc) {
        YDB_LOG_ENSURE(Indexes.size() == columnTypes.size());
        // Settings/Analyzers are required for fulltext indexes, but not for json
        YDB_LOG_ENSURE(settings.columns_size() == 1 ||
            TextTypeId == NScheme::NTypeIds::Json ||
            TextTypeId == NScheme::NTypeIds::JsonDocument);
        if (settings.columns_size() == 1) {
            Analyzers = settings.columns().at(0).analyzers();
        }
    }

    void AddRow(TConstArrayRef<TCell> row) override {
        TVector<TCell> prefixCells(PrefixSize);
        for (ui32 i = 0; i < PrefixSize; i++) {
            prefixCells[i] = row[Indexes[i]];
        }
        ui64 docId = (ui64)row[Indexes[PrefixSize+1]].AsValue<TDocId>();
        TVector<TString> tokens;
        const auto& textCell = row[Indexes[PrefixSize]];
        if (!textCell.IsNull()) {
            const auto text = textCell.AsBuf();
            switch (TextTypeId) {
                case NScheme::NTypeIds::String:
                case NScheme::NTypeIds::Utf8:
                    tokens = NKikimr::NFulltext::Analyze(text, Analyzers);
                    break;
                case NScheme::NTypeIds::Json: {
                    TString error;
                    tokens = NJsonIndex::TokenizeJson(text, error);
                    YQL_ENSURE(error.empty(), "TokenizeJson error: " << error);
                    break;
                }
                case NScheme::NTypeIds::JsonDocument:
                    tokens = NJsonIndex::TokenizeBinaryJson(text);
                    break;
                default:
                    YQL_ENSURE(false, "Invalid FulltextAnalyzeActor input column type: " << TextTypeId);
            }
        }
        auto& prefix = PrefixBuffers[TSerializedCellVec::Serialize(prefixCells)];
        ui32 docLength = 0;
        for (auto& token: tokens) {
            prefix.Tokens[token][docId]++;
            docLength++;
        }
        prefix.DocCount++;
        prefix.TotalDocLength += docLength;
        if (WithFreq) {
            // indexImplDocsTable columns: document ID, __ydb_length, data columns
            TVector<TCell> docsCells(Added ? 2 + DataColumnCount : 1);
            docsCells[0] = TCell::Make(docId);
            if (Added) {
                docsCells[1] = TCell::Make(docLength);
                for (ui32 i = 0; i < DataColumnCount; i++) {
                    docsCells[2 + i] = row[Indexes[PrefixSize + 2 + i]];
                }
            }
            DocsBatcher.AddRow(docsCells);
        }
    }

    IDataBatchPtr Flush() override {
        for (auto& [prefix, prefixTokens]: PrefixBuffers) {
            FlushPrefix(prefix, prefixTokens);
        }
        PrefixBuffers.clear();
        auto result = RowBatcher.Flush();
        YQL_ENSURE(RowBatcher.IsEmpty());
        return result;
    }

    void FlushPrefix(const TString& prefix, const TPrefixBuffer& prefixBuffer) {
        TVector<TStringBuf> sortedTokens;
        for (const auto& [token, docFreqs]: prefixBuffer.Tokens) {
            sortedTokens.push_back(token);
        }
        std::sort(sortedTokens.begin(), sortedTokens.end());
        // Fixed column order: <prefix columns>, __ydb_token, __ydb_generation, __ydb_max_id, __ydb_added, __ydb_segment
        auto prefixCells = TSerializedCellVec(prefix);
        TVector<TCell> cells(PrefixSize + 5);
        for (size_t i = 0; i < PrefixSize; i++) {
            cells[i] = prefixCells.GetCells().at(i);
        }
        cells[PrefixSize + 3] = TCell::Make(Added);
        // indexImplDictTable columns: __ydb_token, __ydb_freq
        TVector<TCell> dictCells(2);
        NFulltext::TDeltaWriter wr;
        for (const auto& token: sortedTokens) {
            const auto& docFreqs = prefixBuffer.Tokens.at(token);
            TVector<ui64> docIds;
            ui64 totalFreq = 0;
            for (const auto& [docId, freq]: docFreqs) {
                docIds.push_back(docId);
                totalFreq++;
            }
            std::sort(docIds.begin(), docIds.end(), [](ui64 a, ui64 b) {
                return (TDocId)a < TDocId(b);
            });
            wr.Reset(WithFreq, std::is_signed<TDocId>::value);
            if (WithFreq) {
                for (const auto& docId: docIds) {
                    wr.Add(docId, docFreqs.at(docId));
                }
            } else {
                for (const auto& docId: docIds) {
                    wr.Add(docId, 1);
                }
            }
            cells[PrefixSize + 0] = TCell(token);
            cells[PrefixSize + 1] = TCell::Make(Gen);
            cells[PrefixSize + 2] = TCell::Make((TDocId)wr.GetMaxId());
            cells[PrefixSize + 4] = TCell(TConstArrayRef<const char>((const char*)wr.GetBuf().data(), wr.GetBuf().size()));
            RowBatcher.AddRow(cells);
            if (WithFreq) {
                dictCells[0] = TCell(token);
                dictCells[1] = TCell::Make(Added ? totalFreq : -totalFreq);
                DictBatcher.AddRow(dictCells);
            }
        }
        if (WithFreq) {
            // indexImplStatsTable columns: __ydb_id (always ui32 0) or key prefix,
            // __ydb_doc_count, __ydb_total_doc_length
            TVector<TCell> statsCells(PrefixSize ? 2 + PrefixSize : 3);
            if (!PrefixSize) {
                statsCells[0] = TCell::Make((ui32)0);
            } else {
                for (size_t i = 0; i < PrefixSize; i++) {
                    statsCells[i] = prefixCells.GetCells().at(i);
                }
            }
            statsCells[PrefixSize ? 0 + PrefixSize : 1] = TCell::Make(Added ? prefixBuffer.DocCount : -prefixBuffer.DocCount);
            statsCells[PrefixSize ? 1 + PrefixSize : 2] = TCell::Make(Added ? prefixBuffer.TotalDocLength : -prefixBuffer.TotalDocLength);
            StatsBatcher.AddRow(statsCells);
        }
    }

    IDataBatchPtr FlushDocs() override {
        auto result = DocsBatcher.Flush();
        YQL_ENSURE(DocsBatcher.IsEmpty());
        return result;
    }

    IDataBatchPtr FlushDict() override {
        auto result = DictBatcher.Flush();
        YQL_ENSURE(DictBatcher.IsEmpty());
        return result;
    }

    IDataBatchPtr FlushStats() override {
        auto result = StatsBatcher.Flush();
        YQL_ENSURE(StatsBatcher.IsEmpty());
        return result;
    }

    void SetGen(NTableIndex::NFulltext::TGen gen) override {
        Gen = gen;
    }

private:
    NTableIndex::NFulltext::TGen Gen = 0;
    ui32 DataColumnCount = 0;
    ui32 PrefixSize = 0;
    NScheme::TTypeId TextTypeId = 0;
    bool WithFreq = false;
    bool Added = false;
    Ydb::Table::FulltextIndexSettings::Analyzers Analyzers;
    THashMap<TString, TPrefixBuffer> PrefixBuffers;
    TVector<ui32> Indexes;
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;
    TRowsBatcher RowBatcher;
    TRowsBatcher DocsBatcher;
    TRowsBatcher DictBatcher;
    TRowsBatcher StatsBatcher;
};

}

IRowsBatcherPtr CreateRowsBatcher(
        size_t columnsCount,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc) {
    return MakeIntrusive<TRowsBatcherProxy>(columnsCount, std::move(alloc));
}

IDataBatcherPtr CreateStructOfRowsDataBatcher(
        const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> columns,
        const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> lookupColumns,
        std::vector<ui32> writeIndex,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc) {
    return IDataBatcherPtr(MakeIntrusive<TStructOfRowsDataBatcher>(columns, lookupColumns, std::move(writeIndex), std::move(alloc)));
}

TWriteColumnMapping::TWriteColumnMapping(TColumns input, TColumns lookup) {
    for (size_t i = 0; i < input.size(); ++i) {
        Input[input[i].GetName()] = i;
    }
    for (size_t i = 0; i < lookup.size(); ++i) {
        Lookup[lookup[i].GetName()] = input.size() + i;
    }
}

std::vector<ui32> TWriteColumnMapping::GetIndexes(TColumns output, bool preferLookup) const {
    const auto& preferred = preferLookup ? Lookup : Input;
    const auto& fallback = preferLookup ? Input : Lookup;
    std::vector<ui32> indexes;
    indexes.reserve(output.size());
    for (const auto& column : output) {
        const auto* index = preferred.FindPtr(column.GetName());
        indexes.push_back(index ? *index : fallback.at(column.GetName()));
    }
    return indexes;
}

ui32 TWriteColumnMapping::CountLocalDefaults(const THashSet<TStringBuf>& defaultColumns, TColumns output) const {
    ui32 count = 0;
    for (const auto& column : output) {
        if (defaultColumns.contains(column.GetName()) && !Lookup.contains(column.GetName())) {
            ++count;
        }
    }
    return count;
}

bool IsEqual(
        TConstArrayRef<TCell> cells,
        const std::vector<ui32>& newIndexes,
        const std::vector<ui32>& oldIndexes,
        TConstArrayRef<NScheme::TTypeInfo> types) {
    YDB_LOG_ENSURE(newIndexes.size() == types.size());
    YDB_LOG_ENSURE(oldIndexes.size() == types.size());
    for (size_t index = 0; index < types.size(); ++index) {
        YDB_LOG_ENSURE(newIndexes[index] < cells.size() && oldIndexes[index] < cells.size());
        if (0 != CompareTypedCells(cells[newIndexes[index]], cells[oldIndexes[index]], types[index])) {
            return false;
        }
    }
    return true;
}

IDataBatchProjectionPtr CreateDataBatchProjection(
        TConstArrayRef<ui32> indexes,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc) {
    return MakeIntrusive<TDataBatchProjection>(
        indexes, std::move(alloc));
}

IDataBatchProjectionPtr CreateFulltextTokenizeProjection(
    TConstArrayRef<NScheme::TTypeInfo> columnTypes,
    ui32 dataColumnCount,
    bool withFreq,
    bool added,
    const Ydb::Table::FulltextIndexSettings& settings,
    TConstArrayRef<ui32> indexes,
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc) {
    // columnTypes: <prefix columns>, text, id, <optional data columns>
    YDB_LOG_ENSURE(columnTypes.size() >= 2 + dataColumnCount);
    const ui32 prefixSize = columnTypes.size() - 2 - dataColumnCount;
    switch (columnTypes[prefixSize + 1].GetTypeId()) {
    case NScheme::NTypeIds::Uint64:
        return MakeIntrusive<TFulltextTokenizeProjection<ui64>>(columnTypes, dataColumnCount, withFreq, added, settings, indexes, std::move(alloc));
    case NScheme::NTypeIds::Uint32:
        return MakeIntrusive<TFulltextTokenizeProjection<ui32>>(columnTypes, dataColumnCount, withFreq, added, settings, indexes, std::move(alloc));
    case NScheme::NTypeIds::Int64:
        return MakeIntrusive<TFulltextTokenizeProjection<i64>>(columnTypes, dataColumnCount, withFreq, added, settings, indexes, std::move(alloc));
    case NScheme::NTypeIds::Int32:
        return MakeIntrusive<TFulltextTokenizeProjection<i32>>(columnTypes, dataColumnCount, withFreq, added, settings, indexes, std::move(alloc));
    }
    YDB_LOG_ENSURE(false,
        {"primaryKeyType", columnTypes[prefixSize + 1].GetTypeId()});
}

TRowsRef GetRows(const IDataBatchPtr& batch) {
    auto* data = dynamic_cast<TRowBatch*>(batch.Get());
    YDB_LOG_ENSURE(data);
    const auto& batchRows = data->GetRows();
    return {std::to_address(batchRows.begin()), batchRows.Size()};
}

std::vector<TConstArrayRef<TCell>> CutColumns(
       const std::vector<TConstArrayRef<TCell>>& rows, const ui32 columnsCount) {
    std::vector<TConstArrayRef<TCell>> result;
    result.reserve(rows.size());
    for (const auto& row : rows) {
        result.emplace_back(row.data(), columnsCount);
    }
    return result;
}

std::vector<ui32> BuildDefaultMap(
        const THashSet<TStringBuf>& defaultColumns,
        const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> inputColumns,
        const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> lookupColumns) {
    std::vector<ui32> result(inputColumns.size(), 0);

    THashMap<TStringBuf, ui32> lookupColumnIdToIndex;
    for (size_t index = 0; index < lookupColumns.size(); ++index) {
        lookupColumnIdToIndex[lookupColumns[index].GetName()] = index;
    }

    for (size_t index = 0; index < inputColumns.size(); ++index) {
        const auto& inputColumn = inputColumns[index];
        if (defaultColumns.contains(inputColumn.GetName()) && lookupColumnIdToIndex.contains(inputColumn.GetName())) {
            result[index] = inputColumns.size() + lookupColumnIdToIndex.at(inputColumn.GetName());
        }
    }

    return result;
}

TUniqueSecondaryKeyCollector::TUniqueSecondaryKeyCollector(
    const TConstArrayRef<NScheme::TTypeInfo> primaryKeyColumnTypes,
    const TConstArrayRef<NScheme::TTypeInfo> secondaryKeyColumnTypes,
    const TConstArrayRef<ui32> secondaryKeyColumns,
    const TConstArrayRef<ui32> secondaryTableKeyColumns,
    const TConstArrayRef<ui32> primaryKeyInSecondaryTableKeyColumns)
        : PrimaryKeyColumnTypes(primaryKeyColumnTypes)
        , SecondaryKeyColumnTypes(secondaryKeyColumnTypes)
        , SecondaryKeyColumns(secondaryKeyColumns)
        , SecondaryTableKeyColumns(secondaryTableKeyColumns)
        , PrimaryKeyInSecondaryTableKeyColumns(primaryKeyInSecondaryTableKeyColumns) {
    YDB_LOG_ENSURE(PrimaryKeyInSecondaryTableKeyColumns.size() == PrimaryKeyColumnTypes.size());
    YDB_LOG_ENSURE(PrimaryKeyInSecondaryTableKeyColumns.size() <= SecondaryKeyColumnTypes.size());
    YDB_LOG_ENSURE(SecondaryTableKeyColumns.size() == SecondaryKeyColumnTypes.size());
    YDB_LOG_ENSURE(SecondaryKeyColumns.size() <= SecondaryTableKeyColumns.size());
    YDB_LOG_ENSURE(SecondaryTableKeyColumns.size() <= PrimaryKeyColumnTypes.size() + SecondaryKeyColumnTypes.size());
}

bool TUniqueSecondaryKeyCollector::AddRow(const TConstArrayRef<TCell> row) {
    Cells.emplace_back();
    Cells.back().reserve(SecondaryTableKeyColumns.size() + PrimaryKeyColumnTypes.size());
    for (const auto& index : SecondaryTableKeyColumns) {
        Cells.back().push_back(row[index]);
    }
    for (size_t index = 0; index < PrimaryKeyColumnTypes.size(); ++index) {
        Cells.back().push_back(Cells.back()[PrimaryKeyInSecondaryTableKeyColumns[index]]);
    }

    return AddRowImpl();
}

bool TUniqueSecondaryKeyCollector::AddSecondaryTableRow(const TConstArrayRef<TCell> row) {
    YDB_LOG_ENSURE(row.size() == SecondaryTableKeyColumns.size());
    Cells.emplace_back();
    Cells.back().reserve(SecondaryTableKeyColumns.size() + PrimaryKeyColumnTypes.size());
    for (const auto& cell : row) {
        Cells.back().push_back(cell);
    }
    for (size_t index = 0; index < PrimaryKeyColumnTypes.size(); ++index) {
        Cells.back().push_back(Cells.back()[PrimaryKeyInSecondaryTableKeyColumns[index]]);
    }

    return AddRowImpl();
}

bool TUniqueSecondaryKeyCollector::AddRowImpl() {
    const auto& row = TConstArrayRef<TCell>(Cells.back());

    const auto primaryKey = row.last(PrimaryKeyColumnTypes.size());
    const auto secondaryKey = row.first(SecondaryKeyColumns.size());
    const auto iterPrimary = PrimaryToSecondary.find(primaryKey);

    // In case on unique indexes NULL != NULL,
    // so we don't need to check if rows with NULLs are unique.
    const bool secondaryKeyHasNull = std::any_of(
        secondaryKey.begin(),
        secondaryKey.end(),
        [](const TCell& cell) { return cell.IsNull(); });
    if (secondaryKeyHasNull) {
        // Can't conflict with other keys
        if (iterPrimary != PrimaryToSecondary.end()) {
            const auto& oldSecondaryKey = TConstArrayRef<TCell>(Cells.at(iterPrimary->second))
                .first(SecondaryKeyColumns.size());
            SecondaryToPrimary.erase(oldSecondaryKey);
            PrimaryToSecondary.erase(primaryKey);
        }
    } else {
        const auto iterSecondary = SecondaryToPrimary.find(secondaryKey);

        if (iterSecondary != SecondaryToPrimary.end()) {
            const auto oldPrimaryKey = TConstArrayRef<TCell>(Cells.at(iterSecondary->second))
                .last(PrimaryKeyColumnTypes.size());
            if (0 != CompareTypedCellVectors(
                            oldPrimaryKey.data(),
                            primaryKey.data(),
                            PrimaryKeyColumnTypes.data(),
                            PrimaryKeyColumnTypes.size())) {
                // Error: duplicate secondary key
                return false;
            }
        }

        if (iterPrimary != PrimaryToSecondary.end()) {
            const auto& oldSecondaryKey = TConstArrayRef<TCell>(Cells.at(iterPrimary->second))
                .first(SecondaryKeyColumns.size());
            if (0 == CompareTypedCellVectors(
                    secondaryKey.data(),
                    oldSecondaryKey.data(),
                    SecondaryKeyColumnTypes.data(),
                    secondaryKey.size())) {
                // Nothing changed. Skip this row.
                return true;
            }
            SecondaryToPrimary.erase(oldSecondaryKey);
        }

        PrimaryToSecondary[primaryKey] = Cells.size() - 1;
        SecondaryToPrimary[secondaryKey] = Cells.size() - 1;

        UniqueCellsSet.insert(secondaryKey);
    }

    return true;
}

TUniqueSecondaryKeyCollector::TKeysSet TUniqueSecondaryKeyCollector::BuildUniqueSecondaryKeys() {
    return std::move(UniqueCellsSet);
}

IDataBatcherPtr CreateColumnDataBatcher(const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> inputColumns,
        std::vector<ui32> writeIndex, std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc,
        std::vector<ui32> readIndex) {
    Y_ABORT_UNLESS(writeIndex.size() == inputColumns.size());
    Y_ABORT_UNLESS(readIndex.empty() || readIndex.size() == inputColumns.size());
    return MakeIntrusive<TColumnDataBatcher>(inputColumns, std::move(writeIndex), std::move(alloc), std::move(readIndex));
}

IDataBatcherPtr CreateRowDataBatcher(const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> inputColumns,
        std::vector<ui32> writeIndex, std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc,
        std::vector<ui32> readIndex) {
    Y_ABORT_UNLESS(writeIndex.size() == inputColumns.size());
    Y_ABORT_UNLESS(readIndex.empty() || readIndex.size() == inputColumns.size());
    return MakeIntrusive<TRowDataBatcher>(inputColumns, std::move(writeIndex), std::move(alloc), std::move(readIndex));
}

bool IDataBatch::IsEmpty() const {
    return GetMemory() == 0;
}

namespace {

struct TMetadata {
    const TTableId TableId;
    const TVector<NKikimrKqp::TKqpColumnMetadataProto> KeyColumnsMetadata;
    const TVector<NKikimrKqp::TKqpColumnMetadataProto> InputColumnsMetadata;
    const ui32 DefaultColumnsCount;
    NKikimrDataEvents::TEvWrite::TOperation::EOperationType OperationType;
};

struct TBatchWithMetadata {
    IShardedWriteController::TWriteToken Token = std::numeric_limits<IShardedWriteController::TWriteToken>::max();
    NKikimrDataEvents::TEvWrite::TOperation::EOperationType OperationType;
    IDataBatchPtr Data = nullptr;
    bool HasRead = false;
    // QuerySpanId of the query that created this batch (for TLI lock-break attribution).
    ui64 QuerySpanId = 0;
    // MvccSnapshot of the operation whose data this batch carries. Covering
    // (empty) batches have no snapshot.
    std::optional<NKikimrDataEvents::TMvccSnapshot> MvccSnapshot;
    ui64 WriteSeqNum = 0;
    // Rerouted fragments belong to the active flush only if their source batch was selected.
    bool SelectedForFlush = false;
    // Previous routing destinations, including ones the batch was never sent to.
    TVector<ui64> Ancestors;
    // Responsibility range of this fragment; reroute can only narrow it.
    // TODO: Consider sharing this range per branch instead of storing it in every batch.
    std::optional<TOwnedTableRange> FragmentRange;

    bool IsCoveringBatch() const {
        return Data == nullptr;
    }

    i64 GetSerializedMemory() const {
        return IsCoveringBatch() ? 0 : Data->GetSerializedMemory();
    }

    i64 GetMemory() const {
        return IsCoveringBatch() ? 0 : Data->GetMemory();
    }
};

class TShardsInfo {
public:
    class TShardInfo {
        friend class TShardsInfo;
        TShardInfo(ui64 shardId, std::unordered_set<ui64>& pendingShards, i64& memory, ui64& pendingBatches,
                ui64& totalInflightBatches, ui64& nextCookie, bool& closed)
            : ShardId(shardId)
            , PendingShards(pendingShards)
            , Memory(memory)
            , PendingBatches(pendingBatches)
            , TotalInflightBatches(totalInflightBatches)
            , NextCookie(nextCookie)
            , Closed(closed) {
            AdvanceCookie();
        }

    public:
        size_t Size() const {
            return Batches.size();
        }

        bool IsEmpty() const {
            return Batches.empty();
        }

        bool IsClosed() const {
            return Closed;
        }

        void StartFlush(ui64 maxPayloadBytes) {
            for (; BatchesToFlush < Batches.size(); ++BatchesToFlush) {
                auto& batch = Batches[BatchesToFlush];
                YDB_LOG_ENSURE(batch.Data && !batch.SelectedForFlush);
                // Size-limited flushes send whole CELLVEC operations.
                const ui64 bytes = batch.GetSerializedMemory();
                if (bytes > maxPayloadBytes) {
                    ythrow TDataShardRowTooLarge() << "Serialized operation requires " << bytes
                        << " bytes, exceeding DataShardMaxWritePayloadBytes of " << maxPayloadBytes;
                }
                batch.SelectedForFlush = true;
            }
        }

        size_t CountMessageBatches(ui64 bytesLeft) const {
            size_t index = 0;
            for (; index < BatchesToFlush; ++index) {
                const ui64 bytes = Batches[index].GetSerializedMemory();
                if (bytes > bytesLeft) {
                    break;
                }
                bytesLeft -= bytes;
            }
            YDB_LOG_ENSURE(index > 0);
            return index;
        }

        void MakeNextBatches(bool isOlap, ui64 maxPayloadBytes) {
            YDB_LOG_ENSURE(!BatchesInFlight && !Batches.empty());
            const auto previousInflightBatches = CountInflightBatches();
            if (BatchesToFlush) {
                YDB_LOG_ENSURE(maxPayloadBytes && !isOlap);
                BatchesInFlight = CountMessageBatches(maxPayloadBytes);
            } else {
                BatchesInFlight = isOlap ? 1 : Batches.size();
            }
            UpdateInflightBatches(previousInflightBatches);
        }

        bool HasBatchesToFlush() const {
            return BatchesToFlush != 0;
        }

        TBatchWithMetadata& GetBatch(size_t index) {
            return Batches.at(index);
        }

        const TBatchWithMetadata& GetBatch(size_t index) const {
            return Batches.at(index);
        }

        struct TBatchInfo {
            ui64 DataSize = 0;
        };

        TBatchInfo PopBatches(const ui64 cookie) {
            YDB_LOG_ENSURE(Cookie == cookie);
            YDB_LOG_ENSURE(BatchesInFlight != 0);
            const auto previousInflightBatches = CountInflightBatches();

            TBatchInfo result;
            for (size_t index = 0; index < BatchesInFlight; ++index) {
                const i64 batchMemory = Batches.front().GetMemory();
                result.DataSize += batchMemory;
                Memory -= batchMemory;
                PendingBatches--;
                Batches.pop_front();
            }

            if (BatchesToFlush) {
                YDB_LOG_ENSURE(BatchesInFlight <= BatchesToFlush);
                BatchesToFlush -= BatchesInFlight;
            }
            AdvanceCookie();
            ResetSendAttempts();
            BatchesInFlight = 0;
            UpdateInflightBatches(previousInflightBatches);

            return result;
        }

        void PushBatch(TBatchWithMetadata&& batch) {
            YDB_LOG_ENSURE(!IsClosed());
            YDB_LOG_ENSURE(!batch.SelectedForFlush);
            if (Batches.empty() && !WaitingForResolve) {
                PendingShards.insert(ShardId);
            }
            Batches.emplace_back(std::move(batch));
            // A rerouted batch added to an empty queue counts as in flight before the next send.
            if (!Batches.back().Ancestors.empty() && Batches.size() == 1) {
                ++TotalInflightBatches;
            }
            Memory += Batches.back().GetMemory();
            PendingBatches++;
        }

        void PushReroutedBatches(std::vector<TBatchWithMetadata>&& batches) {
            const auto previousInflightBatches = CountInflightBatches();
            // Place incoming ancestors before current operations, preserving each source's FIFO.
            auto pos = std::find_if(Batches.begin(), Batches.end(), [](const auto& batch) {
                return batch.Ancestors.empty();
            });
            bool hasSelectedBatches = HasBatchesToFlush();
            for (const auto& batch : batches) {
                Memory += batch.GetMemory();
                ++PendingBatches;
                hasSelectedBatches |= batch.SelectedForFlush;
            }
            Batches.insert(pos, std::make_move_iterator(batches.begin()), std::make_move_iterator(batches.end()));
            if (hasSelectedBatches) {
                // The buffered writer installs the transferred queues before sending to a new destination.
                YDB_LOG_ENSURE(!BatchesInFlight);
                // Each source contributes a selected prefix followed by an unselected tail.
                // Resume the union of those prefixes before any newly buffered work.
                auto tail = std::stable_partition(Batches.begin(), Batches.end(),
                    [](const auto& batch) { return batch.SelectedForFlush; });
                BatchesToFlush = tail - Batches.begin();
            }
            // A reply to a superseded request cannot acknowledge this new queue.
            BatchesInFlight = 0;
            ResetSendAttempts();
            AdvanceCookie();
            UpdateInflightBatches(previousInflightBatches);
        }

        ui64 GetCookie() const {
            return Cookie;
        }

        ui64 AllocateMessageCookie() {
            YDB_LOG_ENSURE(!WaitingForResolve);
            AdvanceCookie();
            return Cookie;
        }

        size_t GetBatchesInFlight() const {
            return BatchesInFlight;
        }

        ui32 GetSendAttempts() const {
            return SendAttempts;
        }

        void IncSendAttempts() {
            PendingShards.erase(ShardId);
            ++SendAttempts;
        }

        void ResetSendAttempts() {
            SendAttempts = 0;
            if (!Batches.empty() && !WaitingForResolve) {
                PendingShards.insert(ShardId);
            } else {
                PendingShards.erase(ShardId);
            }
        }

        bool IsWaitingForResolve() const {
            return WaitingForResolve;
        }

        ui32 GetOverloadSeqNo() const {
            return OverloadSeqNo;
        }

        void IncOverloadSeqNo() {
            ++OverloadSeqNo;
        }

        // Next 1-based uncommitted write seq num in this shard's chain, assigned when
        // batches are formed and carried by the batch itself on resend.
        ui64 AllocateWriteSeqNum() {
            return ++WriteSeqNum;
        }

    private:
        size_t CountInflightBatches() const {
            // Count the rerouted head even before the first send to the new shard:
            // commit must wait for that write too.
            return BatchesInFlight ? BatchesInFlight : (!Batches.empty() && !Batches.front().Ancestors.empty());
        }

        void UpdateInflightBatches(size_t previousCount) {
            YDB_LOG_ENSURE(TotalInflightBatches >= previousCount);
            TotalInflightBatches = TotalInflightBatches - previousCount + CountInflightBatches();
        }

        void AdvanceCookie() {
            Cookie = NextCookie++;
        }

        std::deque<TBatchWithMetadata> Batches;
        const ui64 ShardId;
        std::unordered_set<ui64>& PendingShards;
        i64& Memory;
        ui64& PendingBatches;
        ui64& TotalInflightBatches;

        ui64 WriteSeqNum = 0;

        ui64& NextCookie;
        ui64 Cookie;

        bool& Closed;

        ui32 SendAttempts = 0;
        bool WaitingForResolve = false;
        ui64 OverloadSeqNo = 1;
        size_t BatchesInFlight = 0;
        // Includes in-flight batches. Appending more data cannot extend an existing flush.
        size_t BatchesToFlush = 0;
    };

    TShardInfo& GetShard(const ui64 shard) {
        auto it = ShardsInfo.find(shard);
        if (it != std::end(ShardsInfo)) {
            return it->second;
        }

        auto [insertIt, _] = ShardsInfo.emplace(shard,
            TShardInfo(shard, PendingShards, Memory, PendingBatches, InflightBatches, NextCookie, Closed));
        return insertIt->second;
    }

    TShardInfo* FindShard(const ui64 shard) {
        auto it = ShardsInfo.find(shard);
        return it != std::end(ShardsInfo) ? &it->second : nullptr;
    }

    ui64 AllocateMessageCookie(const ui64 shardId) {
        auto* const shardInfo = FindShard(shardId);
        YDB_LOG_ENSURE(shardInfo && !shardInfo->IsEmpty());
        return shardInfo->AllocateMessageCookie();
    }

    const std::unordered_set<ui64>& GetPendingShardIds() const {
        return PendingShards;
    }

    void DeferRetryUntilResolve(ui64 shardId) {
        auto& shard = ShardsInfo.at(shardId);
        YDB_LOG_ENSURE(!shard.IsEmpty());
        if (!shard.WaitingForResolve) {
            // Keep the cookie and in-flight batches intact: the original ACK can still arrive.
            shard.WaitingForResolve = true;
            ShardsWaitingForResolve.push_back(shardId);
            PendingShards.erase(shardId);
        }
    }

    void ResumeDeferredRetries() {
        for (ui64 shardId : ShardsWaitingForResolve) {
            auto& shard = ShardsInfo.at(shardId);
            YDB_LOG_ENSURE(shard.WaitingForResolve);
            shard.WaitingForResolve = false;
            shard.ResetSendAttempts();
        }
        ShardsWaitingForResolve.clear();
    }

    bool Has(ui64 shardId) const {
        return ShardsInfo.contains(shardId);
    }

    std::vector<TBatchWithMetadata> ExtractShard(ui64 shardId) {
        auto it = ShardsInfo.find(shardId);
        if (it == std::end(ShardsInfo)) {
            return {};
        }
        std::vector<TBatchWithMetadata> batches;
        batches.reserve(it->second.Batches.size());
        const auto inflightBatches = it->second.CountInflightBatches();
        YDB_LOG_ENSURE(InflightBatches >= inflightBatches);
        InflightBatches -= inflightBatches;
        for (auto& batch : it->second.Batches) {
            Memory -= batch.GetMemory();
            --PendingBatches;
            batches.push_back(std::move(batch));
        }
        PendingShards.erase(shardId);
        ShardsInfo.erase(it);
        return batches;
    }

    bool IsEmpty() const {
        return PendingBatches == 0;
    }

    bool HasInFlightBatches() const {
        return InflightBatches != 0;
    }

    bool IsFinished() const {
        return (Closed || ShardsInfo.empty()) && IsEmpty();
    }

    THashMap<ui64, TShardInfo>& GetShards() {
        return ShardsInfo;
    }

    const THashMap<ui64, TShardInfo>& GetShards() const {
        return ShardsInfo;
    }

    i64 GetMemory() const {
        return Memory;
    }

    void Clear() {
        PendingShards.clear();
        ShardsWaitingForResolve.clear();
        ShardsInfo = {};
        Memory = 0;
        PendingBatches = 0;
        InflightBatches = 0;
        Closed = false;
    }

    void Close() {
        Closed = true;
    }

    bool Reopen() {
        const auto wasClosed = Closed;
        Closed = false;
        return wasClosed;
    }

private:
    std::unordered_set<ui64> PendingShards; // Nonempty queues eligible for their next send.
    TVector<ui64> ShardsWaitingForResolve;
    THashMap<ui64, TShardInfo> ShardsInfo;
    i64 Memory = 0;
    ui64 NextCookie = 1;
    ui64 PendingBatches = 0;
    ui64 InflightBatches = 0;
    bool Closed = false;
};

class TShardedWriteController : public IShardedWriteController {
public:
    void OnPartitioningChanged(const NSchemeCache::TSchemeCacheNavigate::TEntry& schemeEntry) override {
        FlushBuffers();
        YDB_LOG_ENSURE(!IsOlap || *IsOlap);
        ColumnSharding = BuildColumnSharding(schemeEntry);
        IsOlap = true;
        RecreateSerializers();
        ShardsInfo.ResumeDeferredRetries();
    }

    void OnPartitioningChanged(const TPartitioning::TCPtr& partitioning) override {
        // Capture each buffered batch's source shard and range before installing the new routing.
        FlushBuffers();
        YDB_LOG_ENSURE(partitioning && (!IsOlap || !*IsOlap));
        Partitioning = TShardPartitionIndex(partitioning);
        IsOlap = false;
        RecreateSerializers();
        // Rerouting replaces deleted shards before the writer can flush these queues.
        ShardsInfo.ResumeDeferredRetries();
    }

    TPartitioning::TCPtr GetPartitioning() const override {
        return Partitioning.GetPartitioning();
    }

    const TShardPartitionIndex& GetShardPartitionIndex() const override {
        return Partitioning;
    }

    TVector<ui64> GetDeletedShards() const override {
        if (IsOlap.value_or(false)) {
            return {};
        }
        YDB_LOG_ENSURE(Partitioning);
        // A shard can still be tracked after its last batch was acknowledged.
        const auto& shards = ShardsInfo.GetShards();
        if (shards.empty()) {
            return {};
        }

        // OnPartitioningChanged already indexed all resolved shards.
        const auto partitionCount = Partitioning.GetPartitioning()->Size();
        TVector<ui64> deletedShards;
        for (const auto& [shardId, _] : shards) {
            if (Partitioning.FindPartitionIndex(shardId) == partitionCount) {
                deletedShards.push_back(shardId);
            }
        }
        return deletedShards;
    }

    void EnsureShards(const TVector<ui64>& shardIds) override {
        // Only records are created (no batch pushes), so the Reopen/Close dance of
        // ReRouteShards is not needed here.
        for (const ui64 shardId : shardIds) {
            ShardsInfo.GetShard(shardId);
        }
    }

    void ReRouteShards(TVector<ui64>&& deletedShards) override {
        // Transfer every source's complete queue before making any destination ready.
        const auto wasClosed = ShardsInfo.Reopen();
        THashMap<ui64, std::vector<TBatchWithMetadata>> reroutedBatches;
        for (const ui64 shardId : deletedShards) {
            ShardsWithNotSelectedForFlushBatches.erase(shardId);
            auto batches = ShardsInfo.ExtractShard(shardId);
            for (auto& batch : batches) {
                YDB_LOG_ENSURE(batch.Data);
                auto& writeInfo = WriteInfos.at(batch.Token);
                auto fragments = writeInfo.Serializer->SplitBatchByShards(std::move(batch.Data));
                batch.Ancestors.push_back(shardId);

                auto pushReroutedBatch = [&](const ui64 destShardId, IDataBatchPtr&& data,
                        std::optional<TOwnedTableRange> range) {
                    auto& destShardInfo = ShardsInfo.GetShard(destShardId);
                    MarkShardWithNotSelectedForFlushBatches(destShardId);
                    TBatchWithMetadata fragment{
                        .Token = batch.Token,
                        .OperationType = batch.OperationType,
                        .Data = std::move(data),
                        .HasRead = batch.HasRead,
                        .QuerySpanId = batch.QuerySpanId,
                        .MvccSnapshot = batch.MvccSnapshot,
                        // A destination's current counter is independent of rerouted chains.
                        .WriteSeqNum = Settings.EnableWriteSeqNum ? batch.WriteSeqNum : destShardInfo.AllocateWriteSeqNum(),
                        .SelectedForFlush = batch.SelectedForFlush,
                        .Ancestors = batch.Ancestors,
                        .FragmentRange = std::move(range),
                    };
                    if (Settings.EnableWriteSeqNum) {
                        reroutedBatches[destShardId].push_back(std::move(fragment));
                    } else {
                        destShardInfo.PushBatch(std::move(fragment));
                    }
                    ShardUpdates.push_back(TPendingShardInfo{
                        .ShardId = destShardId,
                        .HasRead = batch.HasRead,
                        .QuerySpanId = batch.QuerySpanId,
                    });
                };

                if (Settings.EnableWriteSeqNum) {
                    YDB_LOG_ENSURE(batch.FragmentRange);
                    const auto keyColumnTypes = BuildKeyColumnTypes(writeInfo.Metadata.KeyColumnsMetadata);
                    auto intersections = Partitioning.GetPartitioning()->GetIntersectionWithRange(
                        keyColumnTypes, *batch.FragmentRange);
                    YDB_LOG_ENSURE(!intersections.empty());
                    THashMap<ui64, IDataBatchPtr> dataByShard;
                    for (auto& [destShardId, fragment] : fragments) {
                        YDB_LOG_ENSURE(fragment && !fragment->IsEmpty());
                        YDB_LOG_ENSURE(dataByShard.emplace(destShardId, std::move(fragment)).second);
                    }
                    for (auto& intersection : intersections) {
                        IDataBatchPtr data;
                        if (auto it = dataByShard.find(intersection.ShardId); it != dataByShard.end()) {
                            // Non-empty fragment -> use it's data.
                            data = std::move(it->second);
                            dataByShard.erase(it);
                        } else {
                            // Empty fragments advance this branch on every covering shard.
                            data = MakeIntrusive<TRowBatch>(CreateOffloadedPoolAllocator(Alloc));
                        }
                        pushReroutedBatch(intersection.ShardId, std::move(data), std::move(intersection.TableRange));
                    }
                    YDB_LOG_ENSURE(dataByShard.empty());
                } else {
                    for (auto& [destShardId, fragment] : fragments) {
                        YDB_LOG_ENSURE(fragment && !fragment->IsEmpty());
                        pushReroutedBatch(destShardId, std::move(fragment), std::nullopt);
                    }
                }
            }
        }
        for (auto& [destShardId, batches] : reroutedBatches) {
            YDB_LOG_ENSURE(Settings.EnableWriteSeqNum);
            ShardsInfo.GetShard(destShardId).PushReroutedBatches(std::move(batches));
        }
        if (wasClosed) {
            ShardsInfo.Close();
        }
    }

    void Open(
        const TWriteToken token,
        const TTableId tableId,
        const NKikimrDataEvents::TEvWrite::TOperation::EOperationType operationType,
        TVector<NKikimrKqp::TKqpColumnMetadataProto>&& keyColumns,
        TVector<NKikimrKqp::TKqpColumnMetadataProto>&& inputColumns,
        const ui32 defaultColumnsCount,
        const std::optional<NKikimrDataEvents::TMvccSnapshot>& mvccSnapshot) override {
        YDB_LOG_ENSURE(operationType != NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UNSPECIFIED);
        YDB_LOG_ENSURE(defaultColumnsCount == 0 || operationType == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT);

        TWriteInfo info{
            .Metadata = TMetadata{
                .TableId = tableId,
                .KeyColumnsMetadata = std::move(keyColumns),
                .InputColumnsMetadata = std::move(inputColumns),
                .DefaultColumnsCount = defaultColumnsCount,
                .OperationType = operationType,
            },
            .MvccSnapshot = mvccSnapshot,
        };
        if (IsOlap.has_value()) {
            info.Serializer = CreateSerializer(info.Metadata);
        }
        YQL_ENSURE(WriteInfos.emplace(token, std::move(info)).second);
        ++OpenTokens;
    }

    void Write(
            const TWriteToken token,
            IDataBatchPtr&& data) override {
        auto& info = WriteInfos.at(token);
        YDB_LOG_ENSURE(!info.Closed && info.Serializer, {"token", token});
        YDB_LOG_ENSURE(info.Metadata.OperationType != NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UNSPECIFIED);

        if (!data->AttachedAlloc()) {
            YDB_LOG_ENSURE(!Settings.Inconsistent);
            data->AttachAlloc(Alloc);
        }
        // The planner serializes writes to a physical path. Preserve that order across
        // executors, which can reuse priorities and open tokens before their turn.
        if (BufferedToken != token) {
            FlushBuffers();
            BufferedToken = token;
        }
        const i64 before = info.Serializer->GetMemory();
        info.Serializer->AddData(std::move(data));
        SerializerMemory += info.Serializer->GetMemory() - before;
    }

    void Close(TWriteToken token) override {
        auto& info = WriteInfos.at(token);
        YDB_LOG_ENSURE(!info.Closed && OpenTokens > 0);
        --OpenTokens;
        info.Closed = true;
        if (info.Serializer) {
            CloseSerializer(*info.Serializer);
        }
    }

    void CleanupClosedTokens() override {
        // A statement flush completes after every task closed and its shard queues drained.
        YDB_LOG_ENSURE(IsAllWritesClosed() && IsEmpty());
        BufferedToken.reset();
        WriteInfos = {};
    }

    void FlushBuffer(const TWriteToken token) override {
        if (BufferedToken == token) {
            FlushBuffers();
        }
    }

    void SetTokenQuerySpanId(TWriteToken token, ui64 querySpanId) override {
        auto it = WriteInfos.find(token);
        if (it != WriteInfos.end()) {
            it->second.QuerySpanId = querySpanId;
        }
    }

    ui64 GetFirstBatchQuerySpanId(ui64 shardId) const override {
        const auto& shards = ShardsInfo.GetShards();
        auto it = shards.find(shardId);
        if (it != shards.end() && !it->second.IsEmpty()) {
            return it->second.GetBatch(0).QuerySpanId;
        }
        return 0;
    }

    std::optional<NKikimrDataEvents::TMvccSnapshot> GetMessageMvccSnapshot(ui64 shardId) const override {
        if (!ShardsInfo.Has(shardId)) {
            return std::nullopt;
        }
        const auto& shardInfo = ShardsInfo.GetShards().at(shardId);
        std::optional<NKikimrDataEvents::TMvccSnapshot> result;
        for (size_t index = 0; index < shardInfo.GetBatchesInFlight(); ++index) {
            const auto& batch = shardInfo.GetBatch(index);
            if (batch.MvccSnapshot) {
                if (result && (result->GetStep() != batch.MvccSnapshot->GetStep()
                        || result->GetTxId() != batch.MvccSnapshot->GetTxId())) {
                    // Batches with different snapshots must not be mixed in a single TEvWrite message.
                    YQL_ENSURE(false, "MvccSnapshot mismatch between batches of a single TEvWrite message");
                }
                result = batch.MvccSnapshot;
            }
        }
        return result;
    }

    void FlushBuffers() override {
        if (auto token = std::exchange(BufferedToken, std::nullopt)) {
            FlushSerializer(*token);
        }
    }

    void Close() override {
        ShardsInfo.Close();
    }

    void AddCoveringMessages() override {
        for (auto& [_, shardInfo] : ShardsInfo.GetShards()) {
            shardInfo.PushBatch(TBatchWithMetadata{});
        }
    }

    TVector<ui64> StartFlush(bool limitPayload) override {
        if (limitPayload && Settings.DataShardMaxWritePayloadBytes) {
            for (auto it = ShardsWithNotSelectedForFlushBatches.begin(); it != ShardsWithNotSelectedForFlushBatches.end();) {
                ShardsInfo.GetShards().at(*it).StartFlush(Settings.DataShardMaxWritePayloadBytes);
                it = ShardsWithNotSelectedForFlushBatches.erase(it);
            }
        }
        const auto& ready = ShardsInfo.GetPendingShardIds();
        return {ready.begin(), ready.end()};
    }

    TVector<ui64> GetPendingFlushShards() const override {
        const auto& ready = ShardsInfo.GetPendingShardIds();
        if (!Settings.DataShardMaxWritePayloadBytes) {
            return {ready.begin(), ready.end()};
        }
        TVector<ui64> ids;
        for (const ui64 shardId : ready) {
            if (ShardsInfo.GetShards().at(shardId).HasBatchesToFlush()) {
                ids.push_back(shardId);
            }
        }
        return ids;
    }

    std::vector<TPendingShardInfo> ExtractShardUpdates() override {
        std::vector<TPendingShardInfo> shardUpdates;
        std::swap(shardUpdates, ShardUpdates);
        return shardUpdates;
    }

    TVector<ui64> GetShardsIds() const override {
        TVector<ui64> result;
        result.reserve(ShardsInfo.GetShards().size());
        for (const auto& [id, _] : ShardsInfo.GetShards()) {
            result.push_back(id);
        }
        return result;
    }

    bool HasShard(ui64 shardId) const override {
        return ShardsInfo.Has(shardId);
    }

    std::optional<TMessageMetadata> GetMessageMetadata(ui64 shardId) override {
        auto* const shardInfo = ShardsInfo.FindShard(shardId);
        YDB_LOG_ENSURE(shardInfo);
        if (shardInfo->GetBatchesInFlight() == 0) {
            return std::nullopt;
        }
        return MakeMetadata(*shardInfo);
    }

    TMessageMetadata PrepareMessageMetadata(ui64 shardId) override {
        auto* const shardInfo = ShardsInfo.FindShard(shardId);
        YDB_LOG_ENSURE(shardInfo && !shardInfo->IsEmpty());
        if (!shardInfo->IsWaitingForResolve()) {
            BuildBatchesForShard(*shardInfo);
        }
        return MakeMetadata(*shardInfo);
    }

    ui64 AllocateMessageCookie(ui64 shardId) override {
        return ShardsInfo.AllocateMessageCookie(shardId);
    }

    TSerializationResult SerializeMessageToPayload(ui64 shardId, NKikimr::NEvents::TDataEvents::TEvWrite& evWrite, const bool isFinalPrepareOrCommit) override {
        TSerializationResult result;

        auto* const shardInfo = ShardsInfo.FindShard(shardId);
        YDB_LOG_ENSURE(shardInfo && !shardInfo->IsEmpty());

        for (size_t index = 0; index < shardInfo->GetBatchesInFlight(); ++index) {
            const auto& inFlightBatch = shardInfo->GetBatch(index);
            if (inFlightBatch.Data) {
                const auto& writeInfo = WriteInfos.at(inFlightBatch.Token);
                // A re-routed batch may carry no rows for this shard (an empty fragment
                // for a covering target that received no data): it still must produce
                // an operation carrying the write chain (WriteSeqNum + Ancestors),
                // so the datashard validates/advances the transferred ancestor chain.
                TString payload;
                if (inFlightBatch.Data->IsEmpty()) {
                    payload = TSerializedCellMatrix::Serialize({}, 0, writeInfo.Serializer->GetWriteColumnIds().size());
                } else {
                    payload = inFlightBatch.Data->SerializeToString();
                }
                YDB_LOG_ENSURE(!Settings.DataShardMaxWritePayloadBytes
                    || payload.size() == static_cast<ui64>(inFlightBatch.GetSerializedMemory()));
                result.TotalDataSize += inFlightBatch.Data->GetMemory();
                const ui64 payloadIndex = NKikimr::NEvWrite::TPayloadWriter<NKikimr::NEvents::TDataEvents::TEvWrite>(evWrite)
                        .AddDataToPayload(std::move(payload));
                auto& operation = evWrite.AddOperation(
                    inFlightBatch.OperationType,
                    writeInfo.Metadata.TableId,
                    writeInfo.Serializer->GetWriteColumnIds(),
                    payloadIndex,
                    writeInfo.Serializer->GetDataFormat(),
                    writeInfo.Metadata.DefaultColumnsCount);
                if (inFlightBatch.QuerySpanId != 0) {
                    operation.SetQuerySpanId(inFlightBatch.QuerySpanId);
                }
                if (Settings.EnableWriteSeqNum && !isFinalPrepareOrCommit) {
                    auto* writeSeqNum = operation.MutableWriteSeqNum();
                    writeSeqNum->SetWriterIndex(Settings.WriterIndex);
                    writeSeqNum->SetWriteSeqNum(inFlightBatch.WriteSeqNum);

                    for (const ui64 ancestor : inFlightBatch.Ancestors) {
                        operation.AddAncestors(ancestor);
                    }
                }
            } else {
                YDB_LOG_ENSURE(index + 1 == shardInfo->GetBatchesInFlight());
            }
        }

        return result;
    }

    TMessageAcknowledgedResult OnMessageAcknowledged(ui64 shardId, ui64 cookie) override {
        auto* const shardInfo = ShardsInfo.FindShard(shardId);
        YDB_LOG_ENSURE(shardInfo);
        YDB_LOG_ENSURE(cookie != 0);
        const auto result = shardInfo->PopBatches(cookie);
        return TMessageAcknowledgedResult {
            .DataSize = result.DataSize,
            .IsShardEmpty = shardInfo->IsEmpty(),
            .AllShardQueuesEmpty = ShardsInfo.IsEmpty(),
            .HasNextData = shardInfo->HasBatchesToFlush(),
        };
    }

    void OnMessageSent(ui64 shardId, ui64 cookie) override {
        auto* const shardInfo = ShardsInfo.FindShard(shardId);
        YDB_LOG_ENSURE(shardInfo);
        YDB_LOG_ENSURE(!shardInfo->IsEmpty() && shardInfo->GetCookie() == cookie);
        shardInfo->IncSendAttempts();
        shardInfo->IncOverloadSeqNo();
    }

    void ResetRetries(ui64 shardId, ui64 cookie) override {
        auto* const shardInfo = ShardsInfo.FindShard(shardId);
        YDB_LOG_ENSURE(shardInfo);
        if (shardInfo->IsEmpty() || shardInfo->GetCookie() != cookie || shardInfo->IsWaitingForResolve()) {
            return;
        }
        shardInfo->ResetSendAttempts();
    }

    void DeferRetryUntilResolve(ui64 shardId) override {
        ShardsInfo.DeferRetryUntilResolve(shardId);
    }

    i64 GetMemory() const override {
        return ShardsInfo.GetMemory() + SerializerMemory;
    }

    bool IsAllWritesClosed() const override {
        return OpenTokens == 0;
    }

    bool IsAllWritesFinished() const override {
        return IsAllWritesClosed() && IsEmpty() && ShardsInfo.IsFinished();
    }

    bool HasInFlightBatches() const override {
        return ShardsInfo.HasInFlightBatches();
    }

    bool IsReady() const override {
        return WriteInfos.empty() || IsOlap.has_value();
    }

    bool IsEmpty() const override {
        return ShardsInfo.IsEmpty()
            && (!BufferedToken || WriteInfos.at(*BufferedToken).Serializer->IsEmpty());
    }

    ui64 GetShardsCount() const override {
        return ShardsInfo.GetShards().size();
    }

    TShardedWriteController(
        const TShardedWriteControllerSettings settings,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc)
        : Settings(settings)
        , Alloc(std::move(alloc)) {
    }

    ~TShardedWriteController() {
        ShardsInfo.Clear();
        for (auto& [_, writeInfo] : WriteInfos) {
            writeInfo.Serializer = nullptr;
        }
    }

private:
    IPayloadSerializerPtr CreateSerializer(const TMetadata& metadata) const {
        YDB_LOG_ENSURE(IsOlap.has_value());
        if (*IsOlap) {
            return MakeIntrusive<TColumnShardPayloadSerializer>(ColumnSharding,
                metadata.InputColumnsMetadata, Settings.ColumnShardMaxOperationBytes, Alloc);
        }
        return MakeIntrusive<TDataShardPayloadSerializer>(Partitioning.GetPartitioning(),
            metadata.KeyColumnsMetadata, metadata.InputColumnsMetadata, Alloc);
    }

    void RecreateSerializers() {
        for (auto& [token, info] : WriteInfos) {
            // Tokens opened before the first resolve get their initial serializer here.
            YDB_LOG_ENSURE(!info.Serializer || info.Serializer->IsEmpty(), {"token", token});
            info.Serializer = CreateSerializer(info.Metadata);
            if (info.Closed) {
                // Queued batches of a closed token may still need rerouting after a split.
                CloseSerializer(*info.Serializer);
            }
        }
    }

    void CloseSerializer(IPayloadSerializer& serializer) {
        // Closing an Arrow serializer can change the size of its buffered batches.
        const i64 before = serializer.GetMemory();
        serializer.Close();
        SerializerMemory += serializer.GetMemory() - before;
    }

    void MarkShardWithNotSelectedForFlushBatches(ui64 shardId) {
        if (Settings.DataShardMaxWritePayloadBytes) {
            ShardsWithNotSelectedForFlushBatches.insert(shardId);
        }
    }

    void FlushSerializer(TWriteToken token) {
        const auto& writeInfo = WriteInfos.at(token);
        const i64 before = writeInfo.Serializer->GetMemory();
        auto byShard = writeInfo.Serializer->FlushBatchesForce();
        YDB_LOG_ENSURE(writeInfo.Serializer->GetMemory() == 0);
        SerializerMemory -= before;
        for (auto& [shardId, batches] : byShard) {
            MarkShardWithNotSelectedForFlushBatches(shardId);
            auto& shardInfo = ShardsInfo.GetShard(shardId);
            for (auto& batch : batches) {
                if (batch && !batch->IsEmpty()) {
                    const bool hasRead = (writeInfo.Metadata.OperationType == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT
                            || writeInfo.Metadata.OperationType == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE);
                    TBatchWithMetadata batchWithMetadata {
                        .Token = token,
                        .OperationType = writeInfo.Metadata.OperationType,
                        .Data = std::move(batch),
                        .HasRead = hasRead,
                        .QuerySpanId = writeInfo.QuerySpanId,
                        .MvccSnapshot = writeInfo.MvccSnapshot,
                        // Every non-empty batch gets a write seq num; whether it is attached
                        // to the resulting operations is decided at serialization.
                        .WriteSeqNum = shardInfo.AllocateWriteSeqNum(),
                    };
                    if (Settings.EnableWriteSeqNum) {
                        YDB_LOG_ENSURE(!*IsOlap);
                        batchWithMetadata.FragmentRange = GetShardKeyRange(
                            *Partitioning.GetPartitioning(), Partitioning.FindPartitionIndex(shardId),
                            writeInfo.Metadata.KeyColumnsMetadata.size());
                        YDB_LOG_ENSURE(!batchWithMetadata.FragmentRange->From.empty());
                    }
                    shardInfo.PushBatch(std::move(batchWithMetadata));
                    ShardUpdates.push_back(IShardedWriteController::TPendingShardInfo{
                        .ShardId = shardId,
                        .HasRead = hasRead,
                        .QuerySpanId = writeInfo.QuerySpanId,
                    });
                }
            }
        }
    }

    void BuildBatchesForShard(TShardsInfo::TShardInfo& shard) {
        if (shard.GetBatchesInFlight() == 0) {
            YDB_LOG_ENSURE(IsOlap != std::nullopt);
            shard.MakeNextBatches(*IsOlap, Settings.DataShardMaxWritePayloadBytes);
        }
    }

    static TMessageMetadata MakeMetadata(const TShardsInfo::TShardInfo& shard) {
        TMessageMetadata meta;
        meta.Cookie = shard.GetCookie();
        meta.OperationsCount = shard.GetBatchesInFlight();
        meta.IsFinal = shard.IsClosed() && shard.Size() == shard.GetBatchesInFlight();
        meta.SendAttempts = shard.GetSendAttempts();
        meta.NextOverloadSeqNo = shard.GetOverloadSeqNo();
        meta.WaitingForResolve = shard.IsWaitingForResolve();
        return meta;
    }

    TShardedWriteControllerSettings Settings;
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;

    struct TWriteInfo {
        TMetadata Metadata;
        IPayloadSerializerPtr Serializer = nullptr;
        bool Closed = false;
        // QuerySpanId of the query that opened this token (for TLI lock-break attribution).
        ui64 QuerySpanId = 0;
        // MvccSnapshot of the operation that opened this token.
        std::optional<NKikimrDataEvents::TMvccSnapshot> MvccSnapshot;
    };

    std::shared_ptr<NSharding::IShardingBase> ColumnSharding;
    TShardPartitionIndex Partitioning;
    THashMap<TWriteToken, TWriteInfo> WriteInfos;
    size_t OpenTokens = 0;
    std::optional<TWriteToken> BufferedToken;
    i64 SerializerMemory = 0;

    TShardsInfo ShardsInfo;
    // A queue can grow while its previous WRITE is in flight and absent from the ready-to-send set.
    std::unordered_set<ui64> ShardsWithNotSelectedForFlushBatches;
    std::vector<IShardedWriteController::TPendingShardInfo> ShardUpdates;

    std::optional<bool> IsOlap;
};

}


IShardedWriteControllerPtr CreateShardedWriteController(
        const TShardedWriteControllerSettings& settings,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc) {
    return MakeIntrusive<TShardedWriteController>(settings, std::move(alloc));
}

bool IsSupersededWriteResult(const ui64 cookie, const std::optional<IShardedWriteController::TMessageMetadata>& metadata) {
    YDB_LOG_ENSURE(cookie != 0);
    return !metadata || metadata->Cookie != cookie;
}

bool IsIgnorableSupersededStatus(const NKikimrDataEvents::TEvWriteResult::EStatus status) {
    switch (status) {
        case NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED:
        case NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED:
        case NKikimrDataEvents::TEvWriteResult::STATUS_WRONG_SHARD_STATE:
        case NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED:
        case NKikimrDataEvents::TEvWriteResult::STATUS_DISK_GROUP_OUT_OF_SPACE:
            return true;
        default:
            return false;
    }
}

}
}
