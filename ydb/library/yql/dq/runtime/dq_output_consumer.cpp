#include "dq_output_consumer.h"

#include "dq_arrow_helpers.h"

#include <ydb/library/yql/dq/actors/protos/dq_events.pb.h>
#include <yql/essentials/minikql/computation/mkql_block_builder.h>
#include <yql/essentials/minikql/computation/mkql_block_reader.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_pack.h>
#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_type_builder.h>

#include <yql/essentials/public/udf/arrow/args_dechunker.h>
#include <yql/essentials/public/udf/arrow/memory_pool.h>
#include <yql/essentials/public/udf/udf_value.h>

#include <yql/essentials/utils/yql_panic.h>

#include <arrow/buffer.h>
#include <arrow/type.h>
#include <arrow/type_traits.h>
#include <arrow/util/bit_util.h>

#include <cstring>
#include <type_traits>
#include <ydb/library/formats/arrow/hash/xx_hash.h>

#include <util/string/builder.h>
#include <util/string/join.h>

namespace NYql::NDq {

TString FillLevelToString(EDqFillLevel level) {
    switch(level) {
        case NoLimit : return "No";
        case SoftLimit : return "Soft";
        case HardLimit : return "Hard";
        default: return "-";
    }
}

namespace {

using namespace NKikimr;
using namespace NMiniKQL;
using namespace NUdf;

bool CanReorderBlock(const NMiniKQL::TType* type) {
    if (type->IsTagged()) {
        return CanReorderBlock(static_cast<const TTaggedType*>(type)->GetBaseType());
    }
    if (type->IsOptional()) {
        return CanReorderBlock(static_cast<const TOptionalType*>(type)->GetItemType());
    }
    if (type->IsStruct()) {
        const auto* structure = static_cast<const TStructType*>(type);
        for (ui32 i = 0; i < structure->GetMembersCount(); ++i) {
            if (!CanReorderBlock(structure->GetMemberType(i))) {
                return false;
            }
        }
        return true;
    }
    if (type->IsTuple()) {
        return AllOf(static_cast<const TTupleType*>(type)->GetElements(), CanReorderBlock);
    }
    return type->IsData() && static_cast<const NMiniKQL::TDataType*>(type)->GetDataSlot().Defined();
}

class TBlockShuffle {
    struct TPartition {
        size_t Output;
        TConstArrayRef<ui64> Indexes;
        size_t Offset;
        size_t BitmapByteOffset;
    };

    using TSlices = TVector<std::shared_ptr<arrow::ArrayData>>;

public:
    TBlockShuffle(const TVector<TVector<ui64>>& indexes, arrow::MemoryPool* pool)
        : Pool_(pool)
    {
        Partitions_.reserve(indexes.size());
        for (size_t i = 0; i < indexes.size(); ++i) {
            if (!indexes[i].empty()) {
                Partitions_.push_back({i, indexes[i], RowCount_, BitmapBytes_});
                RowCount_ += indexes[i].size();
                BitmapBytes_ += arrow::BitUtil::BytesForBits(indexes[i].size());
            }
        }
    }

    void Push(const TVector<const arrow::Datum*>& datums, const TVector<IDqOutput::TPtr>& outputs,
        const THolderFactory& holderFactory) const
    {
        TVector<TSlices> columns(datums.size());
        for (size_t i = 0; i < datums.size(); ++i) {
            if (!datums[i]->is_scalar()) {
                YQL_ENSURE(datums[i]->is_array());
                columns[i] = Reorder(*datums[i]->array());
            }
        }

        TUnboxedValueVector values;
        values.reserve(datums.size() + 1);
        for (size_t i = 0; i < Partitions_.size(); ++i) {
            values.clear();
            for (size_t j = 0; j < datums.size(); ++j) {
                auto datum = datums[j]->is_scalar() ? *datums[j] : arrow::Datum(std::move(columns[j][i]));
                values.emplace_back(holderFactory.CreateArrowBlock(std::move(datum)));
            }
            const auto& part = Partitions_[i];
            values.emplace_back(holderFactory.CreateArrowBlock(
                arrow::Datum(std::make_shared<arrow::UInt64Scalar>(part.Indexes.size()))));
            outputs[part.Output]->WidePush(values.data(), values.size());
        }
    }

private:
    std::shared_ptr<arrow::Buffer> Allocate(size_t size) const {
        auto buffer = arrow::AllocateBuffer(size, Pool_);
        if (buffer.status().IsOutOfMemory()) {
            throw TMemoryLimitExceededException();
        }
        return ARROW_RESULT(std::move(buffer));
    }

    std::shared_ptr<arrow::Buffer> ReorderValidity(const arrow::ArrayData& data, bool byteAligned) const {
        if (!data.MayHaveNulls()) {
            return {};
        }
        auto bitmap = Allocate(byteAligned ? BitmapBytes_ : arrow::BitUtil::BytesForBits(RowCount_));
        auto* dst = bitmap->mutable_data();
        std::memset(dst, 0, bitmap->size());
        const auto* src = data.buffers[0]->data();
        for (const auto& part : Partitions_) {
            size_t bit = byteAligned ? part.BitmapByteOffset * 8 : part.Offset;
            for (auto index : part.Indexes) {
                arrow::BitUtil::SetBitTo(dst, bit++, arrow::BitUtil::GetBit(src, data.offset + index));
            }
        }
        return bitmap;
    }

    template <size_t Width>
    std::shared_ptr<arrow::Buffer> ReorderFixed(const arrow::ArrayData& data) const {
        YQL_ENSURE(data.buffers.size() == 2 && data.buffers[1]);
        auto values = Allocate(RowCount_ * Width);
        auto* dst = values->mutable_data();
        const auto* src = data.buffers[1]->data() + data.offset * Width;
        for (const auto& part : Partitions_) {
            for (auto index : part.Indexes) {
                std::memcpy(dst, src + index * Width, Width);
                dst += Width;
            }
        }
        return values;
    }

    std::shared_ptr<arrow::Buffer> ReorderFixed(const arrow::ArrayData& data) const {
        YQL_ENSURE(arrow::is_fixed_width(data.type->id()));
        switch (static_cast<const arrow::FixedWidthType&>(*data.type).bit_width()) {
            case 8: return ReorderFixed<1>(data);
            case 16: return ReorderFixed<2>(data);
            case 32: return ReorderFixed<4>(data);
            case 64: return ReorderFixed<8>(data);
            case 128: return ReorderFixed<16>(data);
            default: YQL_ENSURE(false, "Unexpected block width for " << data.type->ToString());
        }
    }

    TSlices ReorderStrings(const arrow::ArrayData& data) const {
        using TOffset = arrow::BinaryType::offset_type;
        YQL_ENSURE(data.buffers.size() == 3 && data.buffers[1]);
        const auto* srcOffsets = data.GetValues<TOffset>(1);
        const auto* src = data.GetValues<ui8>(2, 0);
        YQL_ENSURE(srcOffsets[0] >= 0 && srcOffsets[RowCount_] >= srcOffsets[0]);
        YQL_ENSURE(!srcOffsets[RowCount_] || (src && srcOffsets[RowCount_] <= data.buffers[2]->size()));

        // The packer can send the entire values buffer, so each view needs zero-based offsets
        auto bitmap = ReorderValidity(data, true);
        auto offsets = Allocate((RowCount_ + Partitions_.size()) * sizeof(TOffset));
        const size_t totalBytes = srcOffsets[RowCount_] - srcOffsets[0];
        auto values = Allocate(totalBytes);
        auto* dst = values->mutable_data();
        size_t bytes = 0;
        TSlices slices;
        slices.reserve(Partitions_.size());
        for (const auto& part : Partitions_) {
            const size_t start = bytes;
            const size_t offset = part.Offset + slices.size();
            auto* dstOffsets = reinterpret_cast<TOffset*>(offsets->mutable_data()) + offset;
            *dstOffsets++ = 0;
            for (auto index : part.Indexes) {
                YQL_ENSURE(srcOffsets[index] >= srcOffsets[0] && srcOffsets[index + 1] >= srcOffsets[index] &&
                    srcOffsets[index + 1] <= srcOffsets[RowCount_]);
                const TOffset size = srcOffsets[index + 1] - srcOffsets[index];
                if (size) {
                    YQL_ENSURE(bytes + size <= totalBytes);
                    std::memcpy(dst + bytes, src + srcOffsets[index], size);
                    bytes += size;
                }
                *dstOffsets++ = bytes - start;
            }
            const size_t length = part.Indexes.size();
            slices.emplace_back(arrow::ArrayData::Make(data.type, length, {
                bitmap ? arrow::SliceBuffer(bitmap, part.BitmapByteOffset, arrow::BitUtil::BytesForBits(length)) : nullptr,
                arrow::SliceBuffer(offsets, offset * sizeof(TOffset), (length + 1) * sizeof(TOffset)),
                arrow::SliceBuffer(values, start, bytes - start),
            }));
        }
        return slices;
    }

    TSlices Reorder(const arrow::ArrayData& data) const {
        YQL_ENSURE(data.length == static_cast<i64>(RowCount_));
        if (data.type->id() == arrow::Type::BINARY || data.type->id() == arrow::Type::STRING) {
            return ReorderStrings(data);
        }

        auto bitmap = ReorderValidity(data, false);
        const bool isStruct = data.type->id() == arrow::Type::STRUCT;
        std::vector<std::shared_ptr<arrow::Buffer>> buffers{std::move(bitmap)};
        if (!isStruct) {
            buffers.emplace_back(ReorderFixed(data));
        }
        TSlices slices;
        slices.reserve(Partitions_.size());
        for (const auto& part : Partitions_) {
            auto slice = arrow::ArrayData::Make(data.type, part.Indexes.size(), buffers, arrow::kUnknownNullCount, part.Offset);
            if (isStruct) {
                slice->child_data.reserve(data.child_data.size());
            }
            slices.emplace_back(std::move(slice));
        }
        for (const auto& child : data.child_data) {
            auto children = Reorder(*child);
            for (size_t i = 0; i < slices.size(); ++i) {
                slices[i]->child_data.emplace_back(std::move(children[i]));
            }
        }
        return slices;
    }

    arrow::MemoryPool* const Pool_;
    TVector<TPartition> Partitions_;
    size_t RowCount_ = 0;
    size_t BitmapBytes_ = 0;
};

///////////////////////////////////
// Hash Function implementations //
///////////////////////////////////

// TODO: maybe use common interface without templates?

struct THashBase {
    void Start() {
        Hash = 0;
    }

    template <class TValue>
    void Update(const TValue& value, size_t keyIdx) {
        Hash = CombineHashes(Hash, value.HasValue() ? Hashers.at(keyIdx)->Hash(value) : 0);
    }
protected:
    THashBase() = default;

    TVector<NUdf::IHash::TPtr> Hashers;
    ui64 Hash;
};

struct THashV1 : public THashBase {
    explicit THashV1(const TVector<TColumnInfo>& keyColumns) {
        for (const auto& column : keyColumns) {
            Hashers.emplace_back(MakeHashImpl(column.DataType));
        }
    }

    ui64 Finish(ui64 outputsSize) {
        return Hash % outputsSize;
    }
};

struct THashV2 : public THashV1 {
    explicit THashV2(const TVector<TColumnInfo>& keyColumns)
        : THashV1(keyColumns)
    {}

    static inline ui64 SpreadHash(ui64 hash) {
        // https://probablydance.com/2018/06/16/fibonacci-hashing-the-optimization-that-the-world-forgot-or-a-better-alternative-to-integer-modulo/
        return ((unsigned __int128)hash * 11400714819323198485llu) >> 64;
    }

    ui64 Finish(ui64 outputsSize) {
        return SpreadHash(Hash) % outputsSize;
    }
};

struct TBlockHashBase {
    void Start() {
        Hash = 0;
    }

protected:
    TBlockHashBase() = default;

    TVector<NUdf::IBlockItemHasher::TPtr> Hashers;
    ui64 Hash;
};

struct TBlockHashV1 : public TBlockHashBase {
    explicit TBlockHashV1(const TVector<TColumnInfo>& keyColumns) {
        TBlockTypeHelper helper;
        for (const auto& column : keyColumns) {
            Hashers.emplace_back(helper.MakeHasher(column.OriginalType));
        }
    }

    template <class TValue>
    void Update(const TValue& item, size_t keyIdx) {
        Hash = CombineHashes(Hash, Hashers.at(keyIdx)->Hash(item));
    }

    ui64 Finish(ui64 outputsSize) {
        return Hash % outputsSize;
    }
};

struct TBlockHashV2 : public TBlockHashBase {
    explicit TBlockHashV2(const TVector<TColumnInfo>& keyColumns) {
        TBlockTypeHelper helper;
        for (const auto& column : keyColumns) {
            Hashers.emplace_back(helper.MakeHasher(column.DataType));
        }
    }

    template <class TValue>
    void Update(const TValue& item, size_t keyIdx) {
        Hash = CombineHashes(Hash, item.HasValue() ? Hashers.at(keyIdx)->Hash(item) : 0);
    }

    ui64 Finish(ui64 outputsSize) {
        return THashV2::SpreadHash(Hash) % outputsSize;
    }
};

struct TColumnShardHashV1 {
    TColumnShardHashV1(
        std::size_t shardCount,
        TVector<ui64> taskIndexByHash,
        TVector<NYql::NProto::TypeIds> keyColumnTypes
    )
        : ShardCount(shardCount)
        , TaskIndexByHash(std::move(taskIndexByHash))
        , KeyColumnTypes(std::move(keyColumnTypes))
        , HashCalcer(0)
    {}

    void Start() {
        HashCalcer.Start();
    }

    template <typename TValue>
    void Update(const TValue& uv, size_t keyIdx) {
        if (!uv.HasValue()) {
            return;
        }

        if (uv.IsBoxed()) {
            if (auto list = uv.GetElements()) {
                UpdateImpl(*list, keyIdx);
                return;
            }
        }

        UpdateImpl(uv, keyIdx);
    }

    ui64 Finish(ui64 outputsSize) {
        ui64 hash = HashCalcer.Finish();
        hash = std::min<ui32>(hash / (Max<ui64>() / ShardCount), ShardCount - 1);
        auto result = TaskIndexByHash.at(hash);
        Y_ENSURE(result < outputsSize);
        return result;
    }

private:
    template <typename TValue>
    void UpdateImpl(const TValue& uv, size_t keyIdx) {
        switch (KeyColumnTypes.at(keyIdx)) {
            case NYql::NProto::Bool: {
                auto value = uv.template Get<bool>();
                HashCalcer.Update(reinterpret_cast<const ui8*>(&value), sizeof(value));
                break;
            }
            case NYql::NProto::Int8: {
                auto value = uv.template Get<uint8_t>();
                HashCalcer.Update(reinterpret_cast<const ui8*>(&value), sizeof(value));
                break;
            }
            case NYql::NProto::Uint8: {
                auto value = uv.template Get<uint8_t>();
                HashCalcer.Update(reinterpret_cast<const ui8*>(&value), sizeof(value));
                break;
            }
            case NYql::NProto::Int16: {
                auto value = uv.template Get<int16_t>();
                HashCalcer.Update(reinterpret_cast<const ui8*>(&value), sizeof(value));
                break;
            }
            case NYql::NProto::Date:
            case NYql::NProto::TzDate:
            case NYql::NProto::Uint16: {
                auto value = uv.template Get<uint16_t>();
                HashCalcer.Update(reinterpret_cast<const ui8*>(&value), sizeof(value));
                break;
            }
            case NYql::NProto::Int32:
            case NYql::NProto::Date32:
            case NYql::NProto::TzDate32: {
                auto value = uv.template Get<int32_t>();
                HashCalcer.Update(reinterpret_cast<const ui8*>(&value), sizeof(value));
                break;
            }
            case NYql::NProto::Uint32:
            case NYql::NProto::Datetime:
            case NYql::NProto::TzDatetime: {
                auto value = uv.template Get<uint32_t>();
                HashCalcer.Update(reinterpret_cast<const ui8*>(&value), sizeof(value));
                break;
            }
            case NYql::NProto::Int64:
            case NYql::NProto::Interval:
            case NYql::NProto::Interval64:
            case NYql::NProto::Datetime64:
            case NYql::NProto::TzDatetime64:
            case NYql::NProto::Timestamp64:
            case NYql::NProto::TzTimestamp64: {
                auto value = uv.template Get<i64>();
                HashCalcer.Update(reinterpret_cast<const ui8*>(&value), sizeof(value));
                break;
            }
            case NYql::NProto::Uint64:
            case NYql::NProto::Timestamp:
            case NYql::NProto::TzTimestamp: {
                auto value = uv.template Get<ui64>();
                HashCalcer.Update(reinterpret_cast<const ui8*>(&value), sizeof(value));
                break;
            }
            case NYql::NProto::Double: {
                auto value = uv.template Get<double>();
                HashCalcer.Update(reinterpret_cast<const ui8*>(&value), sizeof(value));
                break;
            }
            case NYql::NProto::Float: {
                auto value = uv.template Get<float>();
                HashCalcer.Update(reinterpret_cast<const ui8*>(&value), sizeof(value));
                break;
            }
            case NYql::NProto::Uuid:
            case NYql::NProto::String:
            case NYql::NProto::Utf8: {
                auto value = uv.AsStringRef();
                HashCalcer.Update(reinterpret_cast<const ui8*>(value.Data()), value.Size());
                break;
            }
            case NYql::NProto::Decimal: {
                auto value = uv.GetInt128();
                HashCalcer.Update(reinterpret_cast<const ui8*>(&value), sizeof(value));
                break;
            }
            case NYql::NProto::JsonDocument:
            case NYql::NProto::DyNumber:
            case NYql::NProto::Yson:
            case NYql::NProto::Json: {
                auto typeStr = TypeIds_Name(KeyColumnTypes[keyIdx]);;
                Y_ENSURE(false, TStringBuilder{} << "HashFunc for HashShuffle isn't supported with such type: " << typeStr);
                break;
            }
            // we prefer not to use default to incentivize developers write implementations for hashfunc (otherwise code won't be compiled)
            case NYql::NProto::TypeIds_INT_MAX_SENTINEL_DO_NOT_USE_:
            case NYql::NProto::TypeIds_INT_MIN_SENTINEL_DO_NOT_USE_:
            case NYql::NProto::UNUSED: {
                Y_ENSURE(false, "Attempted to use internal sentinel/special type markers. These types are for system use only and not valid for actual values.");
            }
        }
    }

private:
    const std::size_t ShardCount;
    const TVector<ui64> TaskIndexByHash;
    const TVector<NYql::NProto::TypeIds> KeyColumnTypes;
    NArrow::NHash::NXX64::TStreamStringHashCalcer HashCalcer;
};

//////////////////////////////////

class TDqOutputMultiConsumer : public IDqOutputConsumer {
public:
    explicit TDqOutputMultiConsumer(TVector<IDqOutputConsumer::TPtr>&& consumers)
        : Consumers(std::move(consumers))
    {
        YQL_ENSURE(!Consumers.empty());
    }

    EDqFillLevel GetFillLevel() const override {
        EDqFillLevel result = SoftLimit;
        for (auto consumer : Consumers) {
            switch(consumer->GetFillLevel()) {
                case HardLimit:
                    return HardLimit;
                case SoftLimit:
                    break;
                case NoLimit:
                    result = NoLimit;
                    break;
            }
        }
        return result;
    }

    void WideConsume(TUnboxedValue* values, ui32 count) override {
        Y_UNUSED(values);
        Y_UNUSED(count);
        YQL_ENSURE(false, "WideConsume is not supported");
    }

    void Consume(TUnboxedValue&& value) override {
        if (Consumers.size() == 1) {
            Consumers[0]->Consume(std::move(value));
            return;
        }

        auto index = value.GetVariantIndex();
        YQL_ENSURE(index < Consumers.size());
        auto variantItem = value.GetVariantItem();
        Consumers[index]->Consume(std::move(variantItem));
    }

    void Consume(NDqProto::TCheckpoint&& checkpoint) override {
        for (auto& consumer : Consumers) {
            consumer->Consume(NDqProto::TCheckpoint(checkpoint));
        }
    }

    void Consume(NDqProto::TWatermark&& watermark) override {
        for (auto& consumer : Consumers) {
            consumer->Consume(NDqProto::TWatermark(watermark));
        }
    }

    void Finish() override {
        for (auto& consumer : Consumers) {
            consumer->Finish();
        }
    }

    void Flush() override {
        for (auto& consumer : Consumers) {
            consumer->Flush();
        }
    }

    bool IsFinished() const override {
        for (auto consumer : Consumers) {
            if (!consumer->IsFinished()) {
                return false;
            }
        }
        return true;
    }

    bool IsEarlyFinished() const override {
        for (auto consumer : Consumers) {
            if (!consumer->IsEarlyFinished()) {
                return false;
            }
        }
        return true;
    }

    TString DebugString() override {
        TStringBuilder builder;
        builder << "TDqOutputMultiConsumer [";
        for (auto consumer : Consumers) {
            builder << consumer->DebugString();
        }
        builder << ']';
        return builder;
    }

private:
    TVector<IDqOutputConsumer::TPtr> Consumers;
};

class TDqOutputMapConsumer : public IDqOutputConsumer {
public:
    TDqOutputMapConsumer(IDqOutput::TPtr output)
        : Output(output) {}

    EDqFillLevel GetFillLevel() const override {
        return Output->UpdateFillLevel();
    }

    void Consume(TUnboxedValue&& value) override {
        Output->Push(std::move(value));
    }

    void WideConsume(TUnboxedValue* values, ui32 count) override {
        Output->WidePush(values, count);
    }

    void Consume(NDqProto::TCheckpoint&& checkpoint) override {
        Output->Push(std::move(checkpoint));
    }

    void Consume(NDqProto::TWatermark&& watermark) override {
        Output->Push(std::move(watermark));
    }

    void Finish() override {
        Output->Finish();
    }

    void Flush() override {
        Output->Flush();
    }

    bool IsFinished() const override {
        return Output->IsFinished();
    }

    bool IsEarlyFinished() const override {
        return Output->IsEarlyFinished();
    }

    TString DebugString() override {
        return "TDqOutputMapConsumer";
    }

private:
    IDqOutput::TPtr Output;
};

template <typename THashFunc>
class TDqOutputHashPartitionConsumer : public IDqOutputConsumer {
private:
    mutable TUnboxedValue WaitingValue;
    mutable TUnboxedValueVector WideWaitingValues;
    mutable IDqOutput::TPtr OutputWaiting;
public:
    TDqOutputHashPartitionConsumer(
        TVector<IDqOutput::TPtr>&& outputs,
        TVector<TColumnInfo>&& keyColumns,
        TMaybe<ui32> outputWidth,
        THashFunc hashFunc
    )
        : Outputs(std::move(outputs))
        , KeyColumns(std::move(keyColumns))
        , OutputWidth(outputWidth)
        , HashFunc(std::move(hashFunc))
    {
        if (outputWidth.Defined()) {
            WideWaitingValues.resize(*outputWidth);
        }

        Aggregator = std::make_shared<TDqFillAggregator>();
        for (auto output : Outputs) {
            output->SetFillAggregator(Aggregator);
        }
    }

    EDqFillLevel GetFillLevel() const override {
        auto result = Aggregator->GetFillLevel();
        if (result == HardLimit) {
            for (auto output : Outputs) {
                output->UpdateFillLevel();
            }
            result = Aggregator->GetFillLevel();
        }
        return result;
    }

    TString DebugString() override {
        TStringBuilder builder;
        builder << "TDqOutputHashPartitionConsumer " << Aggregator->DebugString() << " Channels {";
        ui32 i = 0;
        for (auto output : Outputs) {
            builder << " C" << i++ << ":" << FillLevelToString(output->UpdateFillLevel());
            if (i >= 20) {
                builder << "...";
                break;
            }
        }
        builder << " }";
        return builder;
    }

    void Consume(TUnboxedValue&& value) final {
        YQL_ENSURE(!OutputWidth.Defined());
        ui32 partitionIndex = GetHashPartitionIndex(value);
        Outputs[partitionIndex]->Push(std::move(value));
    }

    void WideConsume(TUnboxedValue* values, ui32 count) final {
        YQL_ENSURE(OutputWidth.Defined() && count == OutputWidth);
        ui32 partitionIndex = GetHashPartitionIndex(values);
        Outputs[partitionIndex]->WidePush(values, count);
    }

    void Consume(NDqProto::TCheckpoint&& checkpoint) override {
        for (auto& output : Outputs) {
            output->Push(NDqProto::TCheckpoint(checkpoint));
        }
    }

    void Consume(NDqProto::TWatermark&& watermark) override {
        for (auto& output : Outputs) {
            output->Push(NDqProto::TWatermark(watermark));
        }
    }

    void Finish() final {
        for (auto& output : Outputs) {
            output->Finish();
        }
    }

    void Flush() final {
        for (auto& output : Outputs) {
            output->Flush();
        }
    }

    bool IsFinished() const override {
        return Aggregator->IsFinished();
    }

    bool IsEarlyFinished() const override {
        return Aggregator->IsEarlyFinished();
    }

private:
    size_t GetHashPartitionIndex(const TUnboxedValue& value) {
        HashFunc.Start();
        for (std::size_t keyIdx = 0; keyIdx < KeyColumns.size(); ++keyIdx) {
            const auto& keyColumn = KeyColumns[keyIdx];
            HashFunc.Update(value.GetElement(keyColumn.Index), keyIdx);
        }
        return HashFunc.Finish(Outputs.size());
    }

    size_t GetHashPartitionIndex(const TUnboxedValue* values) {
        HashFunc.Start();
        for (std::size_t keyIdx = 0; keyIdx < KeyColumns.size(); ++keyIdx) {
            const auto& keyColumn = KeyColumns[keyIdx];
            MKQL_ENSURE_S(keyColumn.Index < OutputWidth);
            HashFunc.Update(values[keyColumn.Index], keyIdx);
        }
        return HashFunc.Finish(Outputs.size());
    }

private:
    const TVector<IDqOutput::TPtr> Outputs;
    const TVector<TColumnInfo> KeyColumns;
    const TMaybe<ui32> OutputWidth;
    THashFunc HashFunc;
    std::shared_ptr<TDqFillAggregator> Aggregator;
};

template <typename THashFunc>
class TDqOutputHashPartitionConsumerScalar : public IDqOutputConsumer {
public:
    TDqOutputHashPartitionConsumerScalar(
        TVector<IDqOutput::TPtr>&& outputs,
        TVector<TColumnInfo>&& keyColumns,
        const NKikimr::NMiniKQL::TType* outputType,
        THashFunc hashFunc
    )
        : Outputs_(std::move(outputs))
        , KeyColumns_(std::move(keyColumns))
        , OutputWidth_(static_cast<const NMiniKQL::TMultiType*>(outputType)->GetElementsCount())
        , WaitingValues_(OutputWidth_)
        , HashFunc(std::move(hashFunc))
    {
        auto multiType = static_cast<const NMiniKQL::TMultiType*>(outputType);
        for (auto& column : KeyColumns_) {
            auto columnType = multiType->GetElementType(column.Index);
            YQL_ENSURE(columnType->IsBlock());
            auto blockType = static_cast<const NMiniKQL::TBlockType*>(columnType);
            YQL_ENSURE(blockType->GetShape() == NMiniKQL::TBlockType::EShape::Scalar);
            Readers_.emplace_back(MakeBlockReader(TTypeInfoHelper(), blockType->GetItemType()));
        }

        Aggregator = std::make_shared<TDqFillAggregator>();
        for (auto output : Outputs_) {
            output->SetFillAggregator(Aggregator);
        }
    }
private:
    EDqFillLevel GetFillLevel() const override {
        auto result = Aggregator->GetFillLevel();
        if (result == HardLimit) {
            for (auto output : Outputs_) {
                output->UpdateFillLevel();
            }
            result = Aggregator->GetFillLevel();
        }
        return result;
    }

    TString DebugString() override {
        TStringBuilder builder;
        builder << "TDqOutputHashPartitionConsumerScalar " << Aggregator->DebugString() << " Channels {";
        ui32 i = 0;
        for (auto output : Outputs_) {
            builder << " C" << i++ << ":" << FillLevelToString(output->UpdateFillLevel());
            if (i >= 20) {
                builder << "...";
                break;
            }
        }
        builder << " }";
        return builder;
    }

    void Consume(TUnboxedValue&& value) final {
        Y_UNUSED(value);
        YQL_ENSURE(false, "Consume() called on wide block stream");
    }

    void WideConsume(TUnboxedValue* values, ui32 count) final {
        YQL_ENSURE(count == OutputWidth_);
        const ui64 inputBlockLen = TArrowBlock::From(values[count - 1]).GetDatum().scalar_as<arrow::UInt64Scalar>().value;
        if (!inputBlockLen) {
            return;
        }
        Outputs_[GetHashPartitionIndex(values)]->WidePush(values, count);
    }

    void Consume(NDqProto::TCheckpoint&& checkpoint) override {
        for (auto& output : Outputs_) {
            output->Push(NDqProto::TCheckpoint(checkpoint));
        }
    }

    void Consume(NDqProto::TWatermark&& watermark) override {
        for (auto& output : Outputs_) {
            output->Push(NDqProto::TWatermark(watermark));
        }
    }

    void Finish() final {
        for (auto& output : Outputs_) {
            output->Finish();
        }
    }

    void Flush() final {
        for (auto& output : Outputs_) {
            output->Flush();
        }
    }

    bool IsFinished() const override {
        return Aggregator->IsFinished();
    }

    bool IsEarlyFinished() const override {
        return Aggregator->IsEarlyFinished();
    }

    size_t GetHashPartitionIndex(const TUnboxedValue* values) {
        HashFunc.Start();
        for (size_t keyId = 0; keyId < KeyColumns_.size(); keyId++) {
            YQL_ENSURE(KeyColumns_[keyId].Index < OutputWidth_);
            const TUnboxedValue& value = values[KeyColumns_[keyId].Index];
            TBlockItem item = Readers_[keyId]->GetScalarItem(*TArrowBlock::From(value).GetDatum().scalar());
            HashFunc.Update(item, keyId);
        }
        return HashFunc.Finish(Outputs_.size());
    }

private:
    const TVector<IDqOutput::TPtr> Outputs_;
    const TVector<TColumnInfo> KeyColumns_;
    const ui32 OutputWidth_;
    TVector<std::unique_ptr<IBlockReader>> Readers_;
    mutable TUnboxedValueVector WaitingValues_;
    THashFunc HashFunc;
    std::shared_ptr<TDqFillAggregator> Aggregator;
};

template <typename THashFunc>
class TDqOutputHashPartitionConsumerBlock : public IDqOutputConsumer {
public:
    TDqOutputHashPartitionConsumerBlock(TVector<IDqOutput::TPtr>&& outputs, TVector<TColumnInfo>&& keyColumns,
        const  NKikimr::NMiniKQL::TType* outputType,
        const NKikimr::NMiniKQL::THolderFactory& holderFactory,
        const TBlockHashShuffleSettings& settings,
        THashFunc hashFunc,
        NUdf::IPgBuilder* pgBuilder
    )
        : OutputType_(static_cast<const NMiniKQL::TMultiType*>(outputType))
        , HolderFactory_(holderFactory)
        , Outputs_(std::move(outputs))
        , KeyColumns_(std::move(keyColumns))
        , OutputWidth_(OutputType_->GetElementsCount())
        , MinFillPercentage_(settings.MinFillPercentage)
        , FastPathPool_(settings.PackerVersion == NMiniKQL::EValuePackerVersion::V1 ? settings.FastPathPool : nullptr)
        , PgBuilder_(pgBuilder)
        , HashFunc(std::move(hashFunc))
    {
        TTypeInfoHelper helper;

        for (auto* columnType : OutputType_->GetElements()) {
            YQL_ENSURE(columnType->IsBlock());
            const auto* blockType = static_cast<const NMiniKQL::TBlockType*>(columnType);
            if (FastPathPool_ && blockType->GetShape() == NMiniKQL::TBlockType::EShape::Many &&
                !CanReorderBlock(blockType->GetItemType())) {
                FastPathPool_ = nullptr;
            }
        }

        for (auto& column : KeyColumns_) {
            auto columnType = OutputType_->GetElementType(column.Index);
            YQL_ENSURE(columnType->IsBlock());
            auto blockType = static_cast<const NMiniKQL::TBlockType*>(columnType);
            Readers_.emplace_back(MakeBlockReader(helper, blockType->GetItemType()));
        }

        Aggregator = std::make_shared<TDqFillAggregator>();
        for (auto output : Outputs_) {
            output->SetFillAggregator(Aggregator);
        }
    }

private:
    EDqFillLevel GetFillLevel() const override {
        auto result = Aggregator->GetFillLevel();
        if (result == HardLimit) {
            for (auto output : Outputs_) {
                output->UpdateFillLevel();
            }
            result = Aggregator->GetFillLevel();
        }
        return result;
    }

    TString DebugString() override {
        TStringBuilder builder;
        builder << "TDqOutputHashPartitionConsumerBlock " << Aggregator->DebugString() << " Channels {";
        ui32 i = 0;
        for (auto output : Outputs_) {
            builder << " C" << i++ << ":" << FillLevelToString(output->UpdateFillLevel());
            if (i >= 20) {
                builder << "...";
                break;
            }
        }
        builder << " }";
        return builder;
    }

    void Consume(TUnboxedValue&& value) final {
        Y_UNUSED(value);
        YQL_ENSURE(false, "Consume() called on wide block stream");
    }

    void WideConsume(TUnboxedValue values[], ui32 count) final {
        YQL_ENSURE(count == OutputWidth_);

        const ui64 inputBlockLen = TArrowBlock::From(values[count - 1]).GetDatum().scalar_as<arrow::UInt64Scalar>().value;
        if (!inputBlockLen) {
            return;
        }

        TVector<const arrow::Datum*> datums;
        datums.reserve(count - 1);
        for (ui32 i = 0; i < count - 1; ++i) {
            datums.push_back(&TArrowBlock::From(values[i]).GetDatum());
        }

        TVector<TVector<ui64>> outputBlockIndexes(Outputs_.size());
        for (ui64 i = 0; i < inputBlockLen; ++i) {
            std::size_t idx = GetHashPartitionIndex(datums.data(), i);
            outputBlockIndexes[idx].push_back(i);
        }

        if (FastPathPool_) {
            TBlockShuffle(outputBlockIndexes, FastPathPool_).Push(datums, Outputs_, HolderFactory_);
            return;
        }

        TVector<std::unique_ptr<TArgsDechunker>> outputData;
        for (size_t i = 0; i < Outputs_.size(); ++i) {
            ui64 outputBlockLen = outputBlockIndexes[i].size();
            if (!outputBlockLen) {
                outputData.emplace_back();
                continue;
            }
            MakeBuilders(outputBlockLen);
            const ui64* indexes = outputBlockIndexes[i].data();

            std::vector<arrow::Datum> output;
            for (size_t j = 0; j < datums.size(); ++j) {
                const arrow::Datum* src = datums[j];
                if (src->is_scalar()) {
                    output.emplace_back(*src);
                } else {
                    arrow::Datum gathered;
                    if (NYql::NArrow::TryGatherArrayByRowIndices(
                            *src, indexes, outputBlockLen, NYql::NUdf::GetYqlMemoryPool(), &gathered))
                    {
                        output.emplace_back(std::move(gathered));
                    } else {
                        IArrayBuilder::TArrayDataItem dataItem {
                            .Data = src->array().get(),
                            .StartOffset = 0,
                        };
                        Builders_[j]->AddMany(&dataItem, 1, indexes, outputBlockLen);
                        output.emplace_back(Builders_[j]->Build(true));
                    }
                }
            }
            outputData.emplace_back(std::make_unique<TArgsDechunker>(std::move(output)));
        }

        DoConsume(std::move(outputData));
    }

    void DoConsume(TVector<std::unique_ptr<TArgsDechunker>>&& outputData) const {
        Y_ENSURE(outputData.size() == Outputs_.size());

        while (!outputData.empty()) {
            bool hasData = false;
            for (size_t i = 0; i < Outputs_.size(); ++i) {
                std::vector<arrow::Datum> chunk;
                ui64 blockLen = 0;
                if (outputData[i] && outputData[i]->Next(chunk, blockLen)) {
                    YQL_ENSURE(blockLen > 0);
                    hasData = true;
                    TUnboxedValueVector outputValues;
                    for (auto& datum : chunk) {
                        outputValues.emplace_back(HolderFactory_.CreateArrowBlock(std::move(datum), NYql::DefaultDatumValidationMode));
                    }
                    outputValues.emplace_back(HolderFactory_.CreateArrowBlock(arrow::Datum(std::make_shared<arrow::UInt64Scalar>(blockLen)), NYql::DefaultDatumValidationMode));
                    Outputs_[i]->WidePush(outputValues.data(), outputValues.size());
                }
            }
            if (!hasData) {
                outputData.clear();
            }
        }
    }

    void Consume(NDqProto::TCheckpoint&& checkpoint) override {
        for (auto& output : Outputs_) {
            output->Push(NDqProto::TCheckpoint(checkpoint));
        }
    }

    void Consume(NDqProto::TWatermark&& watermark) override {
        for (auto& output : Outputs_) {
            output->Push(NDqProto::TWatermark(watermark));
        }
    }

    void Finish() final {
        for (auto& output : Outputs_) {
            output->Finish();
        }
    }

    void Flush() final {
        for (auto& output : Outputs_) {
            output->Flush();
        }
    }

    bool IsFinished() const override {
        return Aggregator->IsFinished();
    }

    bool IsEarlyFinished() const override {
        return Aggregator->IsEarlyFinished();
    }

    size_t GetHashPartitionIndex(const arrow::Datum* values[], ui64 blockIndex) {
        HashFunc.Start();

        for (size_t keyId = 0; keyId < KeyColumns_.size(); keyId++) {
            const ui32 columnIndex = KeyColumns_[keyId].Index;
            Y_DEBUG_ABORT_UNLESS(columnIndex < OutputWidth_);

            if (*KeyColumns_[keyId].IsScalar) {
                TBlockItem item = Readers_[keyId]->GetScalarItem(*values[columnIndex]->scalar());
                HashFunc.Update(item, keyId);
            } else {
                TBlockItem item = Readers_[keyId]->GetItem(*values[columnIndex]->array(), blockIndex);
                HashFunc.Update(item, keyId);
            }
        }

        return HashFunc.Finish(Outputs_.size());
    }

    void MakeBuilders(ui64 maxBlockLen) {
        Builders_.clear();
        TTypeInfoHelper helper;
        for (auto& columnType : OutputType_->GetElements()) {
            YQL_ENSURE(columnType->IsBlock());
            auto blockType = static_cast<const NMiniKQL::TBlockType*>(columnType);
            if (blockType->GetShape() == NMiniKQL::TBlockType::EShape::Many) {
                auto itemType = blockType->GetItemType();
                Builders_.emplace_back(MakeArrayBuilder(helper, itemType, *NYql::NUdf::GetYqlMemoryPool(), maxBlockLen, PgBuilder_, {.MinFillPercentage=MinFillPercentage_}));
            } else {
                Builders_.emplace_back();
            }
        }
    }

private:
    const NKikimr::NMiniKQL::TMultiType* const OutputType_;
    const NKikimr::NMiniKQL::THolderFactory& HolderFactory_;

    const TVector<IDqOutput::TPtr> Outputs_;
    mutable TVector<std::unique_ptr<TArgsDechunker>> OutputData_;

    const TVector<TColumnInfo> KeyColumns_;
    const ui32 OutputWidth_;
    const TMaybe<ui8> MinFillPercentage_;
    arrow::MemoryPool* FastPathPool_;

    TVector<std::unique_ptr<IBlockReader>> Readers_;
    TVector<std::unique_ptr<IArrayBuilder>> Builders_;

    NUdf::IPgBuilder* PgBuilder_;
    THashFunc HashFunc;
    std::shared_ptr<TDqFillAggregator> Aggregator;
};

class TDqOutputBroadcastConsumer : public IDqOutputConsumer {
public:
    TDqOutputBroadcastConsumer(TVector<IDqOutput::TPtr>&& outputs, TMaybe<ui32> outputWidth)
        : Outputs(std::move(outputs))
        , OutputWidth(outputWidth)
        , Tmp(outputWidth.Defined() ? *outputWidth : 0u)
    {
        Aggregator = std::make_shared<TDqFillAggregator>();
        for (auto output : Outputs) {
            output->SetFillAggregator(Aggregator);
        }
    }

    EDqFillLevel GetFillLevel() const override {
        auto result = Aggregator->GetFillLevel();
        if (result == HardLimit) {
            for (auto output : Outputs) {
                output->UpdateFillLevel();
            }
            result = Aggregator->GetFillLevel();
        }
        return result;
    }

    TString DebugString() override {
        TStringBuilder builder;
        builder << "TDqOutputBroadcastConsumer " << Aggregator->DebugString() << " Channels {";
        ui32 i = 0;
        for (auto output : Outputs) {
            builder << " C" << i++ << ":" << FillLevelToString(output->UpdateFillLevel());
            if (i >= 20) {
                builder << "...";
                break;
            }
        }
        builder << " }";
        return builder;
    }

    void Consume(TUnboxedValue&& value) final {
        YQL_ENSURE(!OutputWidth.Defined());
        for (auto& output : Outputs) {
            TUnboxedValue copy{ value };
            output->Push(std::move(copy));
        }
    }

    void WideConsume(TUnboxedValue* values, ui32 count) final {
        YQL_ENSURE(OutputWidth.Defined() && OutputWidth == count);
        for (auto& output : Outputs) {
            std::copy(values, values + count, Tmp.begin());
            output->WidePush(Tmp.data(), count);
        }
    }

    void Consume(NDqProto::TCheckpoint&& checkpoint) override {
        for (auto& output : Outputs) {
            output->Push(NDqProto::TCheckpoint(checkpoint));
        }
    }

    void Consume(NDqProto::TWatermark&& watermark) override {
        for (auto& output : Outputs) {
            output->Push(NDqProto::TWatermark(watermark));
        }
    }

    void Finish() override {
        for (auto& output : Outputs) {
            output->Finish();
        }
    }

    void Flush() override {
        for (auto& output : Outputs) {
            output->Flush();
        }
    }

    bool IsFinished() const override {
        return Aggregator->IsFinished();
    }

    bool IsEarlyFinished() const override {
        return Aggregator->IsEarlyFinished();
    }

private:
    TVector<IDqOutput::TPtr> Outputs;
    const TMaybe<ui32> OutputWidth;
    TUnboxedValueVector Tmp;
    std::shared_ptr<TDqFillAggregator> Aggregator;
};

} // namespace

IDqOutputConsumer::TPtr CreateOutputMultiConsumer(TVector<IDqOutputConsumer::TPtr>&& consumers) {
    return MakeIntrusive<TDqOutputMultiConsumer>(std::move(consumers));
}

IDqOutputConsumer::TPtr CreateOutputMapConsumer(IDqOutput::TPtr output) {
    return MakeIntrusive<TDqOutputMapConsumer>(output);
}

IDqOutputConsumer::TPtr CreateOutputHashPartitionConsumer(
    TVector<IDqOutput::TPtr>&& outputs,
    TVector<TColumnInfo>&& keyColumns, const NKikimr::NMiniKQL::TType* outputType,
    const NKikimr::NMiniKQL::THolderFactory& holderFactory,
    const TBlockHashShuffleSettings& settings,
    const NDqProto::TTaskOutputHashPartition& hashPartition,
    NUdf::IPgBuilder* pgBuilder
)
{
    YQL_ENSURE(!outputs.empty());
    YQL_ENSURE(!keyColumns.empty());

    TMaybe<ui32> outputWidth;
    if (outputType->IsMulti()) {
        outputWidth = static_cast<const NMiniKQL::TMultiType*>(outputType)->GetElementsCount();
    }

    switch (hashPartition.GetHashKindCase()) {
        case NDqProto::TTaskOutputHashPartition::kColumnShardHashV1: {
            auto& columnShardHashV1Proto = hashPartition.GetColumnShardHashV1();

            std::size_t shardCount = columnShardHashV1Proto.GetShardCount();
            TVector<ui64> taskIndexByHash{columnShardHashV1Proto.GetTaskIndexByHash().begin(), columnShardHashV1Proto.GetTaskIndexByHash().end()};

            TVector<NYql::NProto::TypeIds> keyColumnTypes;
            keyColumnTypes.reserve(columnShardHashV1Proto.GetKeyColumnTypes().size());
            for (const auto& keyColumnType: columnShardHashV1Proto.GetKeyColumnTypes()) {
                keyColumnTypes.push_back(static_cast<NYql::NProto::TypeIds>(keyColumnType));
            }

            const auto keyColumnsToString = [](const TVector<TColumnInfo>& keyColumns) -> TString {
                TVector<TString> stringNames;
                stringNames.reserve(keyColumns.size());
                for (const auto& keyColumn: keyColumns) {
                    stringNames.push_back(keyColumn.Name);
                }
                return "[" + JoinSeq(",", stringNames) + "]";
            };

            const auto keyTypesToString = [](const TVector<NYql::NProto::TypeIds>& keyColumnTypes) -> TString {
                TVector<TString> stringNames;
                stringNames.reserve(keyColumnTypes.size());
                for (const auto& keyColumnType: keyColumnTypes) {
                    stringNames.push_back(NYql::NProto::TypeIds_Name(keyColumnType));
                }
                return "[" + JoinSeq(",", stringNames) + "]";
            };

            Y_ENSURE(
                keyColumnTypes.size() == keyColumns.size(),
                TStringBuilder{} << "Hashshuffle keycolumns and keytypes args count mismatch, types: "
                << keyTypesToString(keyColumnTypes) << " for the columns: " << keyColumnsToString(keyColumns)
            );

            TColumnShardHashV1 hashFunc(shardCount, std::move(taskIndexByHash), std::move(keyColumnTypes));

            if (AnyOf(keyColumns, [](const auto& info) { return !info.IsBlockOrScalar(); })) {
                return MakeIntrusive<TDqOutputHashPartitionConsumer<TColumnShardHashV1>>(std::move(outputs), std::move(keyColumns), outputWidth, std::move(hashFunc));
            }

            YQL_ENSURE(outputWidth.Defined(), "Expecting wide stream for block data");
            if (AllOf(keyColumns, [](const auto& info) { return *info.IsScalar; })) {
                // all key columns are scalars - all data will go to single output
                return MakeIntrusive<TDqOutputHashPartitionConsumerScalar<TColumnShardHashV1>>(std::move(outputs), std::move(keyColumns), outputType, std::move(hashFunc));
            }

            return MakeIntrusive<TDqOutputHashPartitionConsumerBlock<TColumnShardHashV1>>(
                std::move(outputs), std::move(keyColumns), outputType, holderFactory, settings,
                std::move(hashFunc), pgBuilder);
        }
        case NDqProto::TTaskOutputHashPartition::kHashV2: {
            if (AnyOf(keyColumns, [](const auto& info) { return !info.IsBlockOrScalar(); })) {
                THashV2 hashFunc(keyColumns);
                return MakeIntrusive<TDqOutputHashPartitionConsumer<THashV2>>(std::move(outputs), std::move(keyColumns), outputWidth, std::move(hashFunc));
            }

            TBlockHashV2 hashFunc(keyColumns);
            YQL_ENSURE(outputWidth.Defined(), "Expecting wide stream for block data");
            if (AllOf(keyColumns, [](const auto& info) { return *info.IsScalar; })) {
                // all key columns are scalars - all data will go to single output
                return MakeIntrusive<TDqOutputHashPartitionConsumerScalar<TBlockHashV2>>(std::move(outputs), std::move(keyColumns), outputType, std::move(hashFunc));
            }

            return MakeIntrusive<TDqOutputHashPartitionConsumerBlock<TBlockHashV2>>(
                std::move(outputs), std::move(keyColumns), outputType, holderFactory, settings,
                std::move(hashFunc), pgBuilder);
        }
        case NDqProto::TTaskOutputHashPartition::kHashV1:
        default: {
            // TODO: `NUdf::IHash` and `NUdf::IBlockItemHasher` have different interfaces, we need 2 different classes! Refactor this.
            if (AnyOf(keyColumns, [](const auto& info) { return !info.IsBlockOrScalar(); })) {
                THashV1 hashFunc(keyColumns);
                return MakeIntrusive<TDqOutputHashPartitionConsumer<THashV1>>(std::move(outputs), std::move(keyColumns), outputWidth, std::move(hashFunc));
            }

            TBlockHashV1 hashFunc(keyColumns);
            YQL_ENSURE(outputWidth.Defined(), "Expecting wide stream for block data");
            if (AllOf(keyColumns, [](const auto& info) { return *info.IsScalar; })) {
                // all key columns are scalars - all data will go to single output
                return MakeIntrusive<TDqOutputHashPartitionConsumerScalar<TBlockHashV1>>(std::move(outputs), std::move(keyColumns), outputType, std::move(hashFunc));
            }

            return MakeIntrusive<TDqOutputHashPartitionConsumerBlock<TBlockHashV1>>(
                std::move(outputs), std::move(keyColumns), outputType, holderFactory, settings,
                std::move(hashFunc), pgBuilder);
        }
    }
}

IDqOutputConsumer::TPtr CreateOutputBroadcastConsumer(TVector<IDqOutput::TPtr>&& outputs, TMaybe<ui32> outputWidth) {
    return MakeIntrusive<TDqOutputBroadcastConsumer>(std::move(outputs), outputWidth);
}

} // namespace NYql::NDq
