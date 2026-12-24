#include "block_layout_converter.h"
#include "better_mkql_ensure.h"
#include <yql/essentials/minikql/arrow/arrow_util.h>
#include <yql/essentials/minikql/mkql_type_builder.h>
#include <yql/essentials/public/decimal/yql_decimal.h>
#include <yql/essentials/public/udf/arrow/defs.h>
#include <yql/essentials/public/udf/arrow/dispatch_traits.h>
#include <yql/essentials/public/udf/arrow/util.h>
#include <yql/essentials/public/udf/udf_type_inspection.h>
#include <yql/essentials/public/udf/udf_value.h>
#include <yql/essentials/public/udf/udf_value_builder.h>
#include <yql/essentials/utils/yql_panic.h>
#include <yql/essentials/minikql/computation/mkql_datum_validate.h>
#include <yql/essentials/minikql/mkql_node_printer.h>
#include <arrow/array/data.h>
#include <arrow/datum.h>

#include <util/generic/vector.h>

namespace NKikimr::NMiniKQL {

namespace {

bool ConvertArrowType(const NYql::NUdf::TType* type, std::shared_ptr<arrow::DataType>& arrowType) {
    return NKikimr::NMiniKQL::ConvertArrowType(const_cast<TType*>(static_cast<const TType*>(type)), arrowType);
}

template<typename Buffer = NYql::NUdf::TResizeableBuffer>
std::unique_ptr<arrow::Buffer> MakeBufferWithSize(int size, arrow::MemoryPool* pool){
    auto buff = NUdf::AllocateResizableBuffer<Buffer>(size, pool);
    ARROW_OK(buff->Resize(size));
    return buff;
}

std::shared_ptr<arrow::Buffer> CopyBitmap(arrow::MemoryPool* pool, const std::shared_ptr<arrow::Buffer>& bitmap, int64_t offset, int64_t len) {
    std::shared_ptr<arrow::Buffer> result = bitmap;
    if (bitmap && offset != 0) {
        result = ARROW_RESULT(arrow::AllocateBitmap(len, pool));
        arrow::internal::CopyBitmap(bitmap->data(), offset, len, result->mutable_data(), 0);
    }
    return result;
}

struct IColumnDataExtractor {
    using TPtr = std::unique_ptr<IColumnDataExtractor>;

    virtual ~IColumnDataExtractor() = default;

    // For reading (Pack): returns const pointers to existing data
    virtual TVector<const ui8*> GetColumnsDataConst(std::shared_ptr<arrow::ArrayData> array) = 0;
    // Arrow slices (array->offset != 0) do NOT physically shift the null bitmap.
    // TupleLayout expects bitmaps aligned to logical row indices [0..length).
    // Therefore, when offset != 0, we must copy and shift the bitmap manually.
    // If offset == 0, the original bitmap can be reused.
    virtual TVector<const ui8*> GetNullBitmapConst(std::shared_ptr<arrow::ArrayData> array, TVector<std::shared_ptr<arrow::Buffer>>& nullBitmapRelocationBuffer) = 0;
    
    // For writing (Unpack): returns mutable pointers to new buffers
    virtual TVector<ui8*> GetColumnsData(std::shared_ptr<arrow::ArrayData> array) = 0;
    virtual TVector<ui8*> GetNullBitmap(std::shared_ptr<arrow::ArrayData> array) = 0;
    
    virtual ui32 GetElementSize() = 0;
    virtual NPackedTuple::EColumnSizeType GetElementSizeType() = 0;
    virtual bool IsFloatingPoint() {
        return false;
    }
    virtual std::shared_ptr<arrow::ArrayData> ReserveArray(const TVector<ui64>& bytes, ui32 len, [[maybe_unused]] bool isBitmapNull = false) = 0;
    // Ugly interface, but I dont care
    virtual void AppendInnerExtractors(std::vector<IColumnDataExtractor*>& extractors) = 0;
};

// ------------------------------------------------------------

template <typename TLayout, bool Nullable>
class TFixedSizeColumnDataExtractor : public IColumnDataExtractor {
public:
    TFixedSizeColumnDataExtractor(const NYql::NUdf::TType* type, arrow::MemoryPool* pool)
        : Pool_(pool)
    {
        Y_ENSURE(ConvertArrowType(type, ArrowType_));
    }

    TFixedSizeColumnDataExtractor(std::shared_ptr<arrow::DataType> arrowType, arrow::MemoryPool* pool)
        : Pool_(pool)
        , ArrowType_(std::move(arrowType))
    {}

    TVector<const ui8*> GetColumnsDataConst(std::shared_ptr<arrow::ArrayData> array) override {
		MKQL_ENSURE(array->buffers.size() == 2, Sprintf("Got %i buffers instead of 2", array->buffers.size()));
		return { reinterpret_cast<const ui8*>(array->GetValues<TLayout>(1)) };
	}

    TVector<const ui8*> GetNullBitmapConst(std::shared_ptr<arrow::ArrayData> array, TVector<std::shared_ptr<arrow::Buffer>>& nullBitmapRelocationBuffer) override {
        Y_ENSURE(array->buffers.size() > 0);

        const auto& bitmap = array->buffers[0];
        if (!bitmap) {
            return { nullptr };
        }

        const int64_t offset = array->offset;
        if (!offset) {
            return { bitmap->data() };
        }

        auto result = CopyBitmap(Pool_, bitmap, offset, array->length);
        nullBitmapRelocationBuffer.push_back(result);
        return { result->data() };
    }

    TVector<ui8*> GetColumnsData(std::shared_ptr<arrow::ArrayData> array) override {
        Y_ENSURE(array->buffers.size() == 2);

		return { reinterpret_cast<ui8*>(array->GetMutableValues<TLayout>(1)) };
    }

    TVector<ui8*> GetNullBitmap(std::shared_ptr<arrow::ArrayData> array) override {
        Y_ENSURE(array->buffers.size() > 0);

        return {array->GetMutableValues<ui8>(0)};
    }

    ui32 GetElementSize() override {
        return sizeof(TLayout);
    }

    NPackedTuple::EColumnSizeType GetElementSizeType() override {
        return NPackedTuple::EColumnSizeType::Fixed;
    }

    bool IsFloatingPoint() override {
        return std::is_floating_point_v<TLayout>;
    }

    std::shared_ptr<arrow::ArrayData> ReserveArray(const TVector<ui64>& bytes, ui32 len, [[maybe_unused]] bool isBitmapNull = false) override {
        Y_ENSURE(bytes.size() == 1);
        auto bytesCount = bytes.front();
        Y_ENSURE(bytesCount == len * GetElementSize());

        std::shared_ptr<arrow::Buffer> nullBitmap;
        if (!isBitmapNull) {
            nullBitmap = NUdf::AllocateBitmapWithReserve(len, Pool_);
        }
        auto dataBuffer = MakeBufferWithSize(bytesCount, Pool_);

        return arrow::ArrayData::Make(ArrowType_, len, {std::move(nullBitmap), std::move(dataBuffer)});
    }

    void AppendInnerExtractors(std::vector<IColumnDataExtractor*>& extractors) override {
        extractors.push_back(this);
    }

protected:
    arrow::MemoryPool* Pool_;
    std::shared_ptr<arrow::DataType> ArrowType_;
};

template <bool Nullable>
class TResourceColumnDataExtractor : public IColumnDataExtractor {
public:
    TResourceColumnDataExtractor(const NYql::NUdf::TType* type, arrow::MemoryPool* pool)
        : Pool_(pool)
    {
        Y_ENSURE(ConvertArrowType(type, ArrowType_));
    }

    TVector<const ui8*> GetColumnsDataConst(std::shared_ptr<arrow::ArrayData> array) override {
		Y_ENSURE(array->buffers.size() == 2);
		Y_ENSURE(array->child_data.empty());
		return { reinterpret_cast<const ui8*>(array->GetValues<NUdf::TUnboxedValue>(1)) };
	}

    TVector<const ui8*> GetNullBitmapConst(std::shared_ptr<arrow::ArrayData> array, TVector<std::shared_ptr<arrow::Buffer>>& nullBitmapRelocationBuffer) override {
        Y_ENSURE(array->buffers.size() > 0);

        const auto& bitmap = array->buffers[0];
        if (!bitmap) {
            return { nullptr };
        }

        const int64_t offset = array->offset;
        if (!offset) {
            return { bitmap->data() };
        }

        auto result = CopyBitmap(Pool_, bitmap, offset, array->length);
        nullBitmapRelocationBuffer.push_back(result);
        return { result->data() };
    }

    TVector<ui8*> GetColumnsData(std::shared_ptr<arrow::ArrayData> array) override {
        Y_ENSURE(array->buffers.size() == 2);
        Y_ENSURE(array->child_data.empty());

		return { reinterpret_cast<ui8*>(array->GetMutableValues<NUdf::TUnboxedValue>(1)) };
    }

    TVector<ui8*> GetNullBitmap(std::shared_ptr<arrow::ArrayData> array) override {
        Y_ENSURE(array->buffers.size() > 0);

        return {array->GetMutableValues<ui8>(0)};
    }

    ui32 GetElementSize() override {
        return sizeof(NUdf::TUnboxedValue);
    }

    NPackedTuple::EColumnSizeType GetElementSizeType() override {
        return NPackedTuple::EColumnSizeType::Fixed;
    }

    std::shared_ptr<arrow::ArrayData> ReserveArray(const TVector<ui64>& bytes, ui32 len, [[maybe_unused]] bool isBitmapNull = false) override {
        Y_ENSURE(bytes.size() == 1);
        auto bytesCount = bytes.front();
        Y_ENSURE(bytesCount == len * GetElementSize());

        std::shared_ptr<arrow::Buffer> nullBitmap;
        if (!isBitmapNull) {
            nullBitmap = NUdf::AllocateBitmapWithReserve(len, Pool_);
        }
        auto dataBuffer = MakeBufferWithSize<NUdf::TResizableManagedBuffer<NUdf::TUnboxedValue>>(bytesCount, Pool_);

        return arrow::ArrayData::Make(ArrowType_, len, {std::move(nullBitmap), std::move(dataBuffer)});
    }

    void AppendInnerExtractors(std::vector<IColumnDataExtractor*>& extractors) override {
        extractors.push_back(this);
    }

protected:
    arrow::MemoryPool* Pool_;
    std::shared_ptr<arrow::DataType> ArrowType_;
};

// singular types (Void, Null, EmptyList, EmptyDict) have no payload buffer
// DataSize == 0 --> tuple pack/unpack skips them
template <bool IsNull>
class TSingularColumnDataExtractor : public IColumnDataExtractor {
public:
    TSingularColumnDataExtractor(const NYql::NUdf::TType* type, arrow::MemoryPool* pool)
        : Pool_(pool)
    {
        Y_UNUSED(type);
    }

    TVector<const ui8*> GetColumnsDataConst(std::shared_ptr<arrow::ArrayData> array) override {
        Y_UNUSED(array);
        return {nullptr};
    }

    TVector<const ui8*> GetNullBitmapConst(std::shared_ptr<arrow::ArrayData> array, TVector<std::shared_ptr<arrow::Buffer>>& nullBitmapRelocationBuffer) override {
        if constexpr (IsNull) {
            auto bitmap = NYql::NUdf::MakeDenseFalseBitmap(array->length, Pool_);
            nullBitmapRelocationBuffer.push_back(bitmap);
            return {bitmap->data()};
        } else {
            Y_UNUSED(array, nullBitmapRelocationBuffer);
            return {nullptr};
        }
    }

    TVector<ui8*> GetColumnsData(std::shared_ptr<arrow::ArrayData> array) override {
        Y_UNUSED(array);
        return {nullptr};
    }

    TVector<ui8*> GetNullBitmap(std::shared_ptr<arrow::ArrayData> array) override {
        Y_UNUSED(array);
        return {nullptr};
    }

    ui32 GetElementSize() override {
        return 0;
    }

    NPackedTuple::EColumnSizeType GetElementSizeType() override {
        return NPackedTuple::EColumnSizeType::Fixed;
    }

    std::shared_ptr<arrow::ArrayData> ReserveArray(const TVector<ui64>& bytes, ui32 len, [[maybe_unused]] bool isBitmapNull = false) override {
        Y_UNUSED(bytes);
        return NYql::NUdf::MakeSingularArray(IsNull, len);
    }

    void AppendInnerExtractors(std::vector<IColumnDataExtractor*>& extractors) override {
        extractors.push_back(this);
    }

private:
    arrow::MemoryPool* Pool_;
};

template <typename TStringType, bool Nullable>
class TStringColumnDataExtractor : public IColumnDataExtractor {
    using TOffset = typename TStringType::offset_type;

public:
    TStringColumnDataExtractor(const NYql::NUdf::TType* type, arrow::MemoryPool* pool)
        : Pool_(pool)
    {
        Y_ENSURE(ConvertArrowType(type, ArrowType_));
    }

    TVector<const ui8*> GetColumnsDataConst(std::shared_ptr<arrow::ArrayData> array) override {
        MKQL_ENSURE(array->buffers.size() == 3, Sprintf("Got %i instead", array->buffers.size()));
        Y_ENSURE(array->child_data.empty());

        const auto* offsets = reinterpret_cast<const ui8*>(array->GetValues<TOffset>(1));
        const auto* values = array->buffers[2] ? array->buffers[2]->data() : nullptr;

        return {offsets, values};
    }

    TVector<const ui8*> GetNullBitmapConst(std::shared_ptr<arrow::ArrayData> array, TVector<std::shared_ptr<arrow::Buffer>>& nullBitmapRelocationBuffer) override {
        Y_ENSURE(array->buffers.size() > 0);

        const auto& bitmap = array->buffers[0];
        if (!bitmap) {
            return { nullptr, nullptr };
        }

        const int64_t offset = array->offset;
        if (!offset) {
            return { bitmap->data(), nullptr };
        }

        auto result = CopyBitmap(Pool_, bitmap, offset, array->length);
        nullBitmapRelocationBuffer.push_back(result);
        return { result->data(), nullptr };
    }

    TVector<ui8*> GetColumnsData(std::shared_ptr<arrow::ArrayData> array) override {
        Y_ENSURE(array->buffers.size() == 3);
        Y_ENSURE(array->child_data.empty());

        auto* offsets = reinterpret_cast<ui8*>(array->GetMutableValues<TOffset>(1));
        auto* values = array->buffers[2] ? array->buffers[2]->mutable_data() : nullptr;

        return {offsets, values};
    }

    TVector<ui8*> GetNullBitmap(std::shared_ptr<arrow::ArrayData> array) override {
        Y_ENSURE(array->buffers.size() > 0);

        return {array->GetMutableValues<ui8>(0), nullptr};
    }

    ui32 GetElementSize() override {
        return 16; // for now threshold for variable sized types is 16 bytes
    }

    NPackedTuple::EColumnSizeType GetElementSizeType() override {
        return NPackedTuple::EColumnSizeType::Variable;
    }

    std::shared_ptr<arrow::ArrayData> ReserveArray(const TVector<ui64>& bytes, ui32 len, [[maybe_unused]] bool isBitmapNull = false) override {
        Y_ENSURE(bytes.size() == 1);
        auto bytesCount = bytes.front();

        std::shared_ptr<arrow::Buffer> nullBitmap;
        if (!isBitmapNull) {
            nullBitmap = NUdf::AllocateBitmapWithReserve(len, Pool_);
        }
        auto offsetBuffer = MakeBufferWithSize(sizeof(TOffset) * (len + 1), Pool_);
        // zeroize offsets buffer, or your code will die
        // low-level unpack expects that first offset is set to null
        std::memset(offsetBuffer->mutable_data(), 0, sizeof(TOffset) * (len + 1));
        auto dataBuffer = MakeBufferWithSize(bytesCount, Pool_);

        return arrow::ArrayData::Make(ArrowType_, len, {std::move(nullBitmap), std::move(offsetBuffer), std::move(dataBuffer)});
    }

    void AppendInnerExtractors(std::vector<IColumnDataExtractor*>& extractors) override {
        extractors.push_back(this);
    }

protected:
    arrow::MemoryPool* Pool_;
    std::shared_ptr<arrow::DataType> ArrowType_;
};

template <bool Nullable>
class TTupleColumnDataExtractor : public IColumnDataExtractor {
public:
    TTupleColumnDataExtractor(
        std::vector<IColumnDataExtractor::TPtr> children, const NYql::NUdf::TType* type, arrow::MemoryPool* pool
    )
        : Children_(std::move(children))
        , Pool_(pool)
    {
        Y_ENSURE(ConvertArrowType(type, ArrowType_));
    }

    TVector<const ui8*> GetColumnsDataConst(std::shared_ptr<arrow::ArrayData> array) override {
        Y_ENSURE(array->buffers.size() == 1);
        Y_ENSURE(array->child_data.size() == Children_.size());

        TVector<const ui8*> childrenData{nullptr};
        for (size_t i = 0; i < Children_.size(); i++) {
            auto data = Children_[i]->GetColumnsDataConst(array->child_data[i]);
            childrenData.insert(childrenData.end(), data.begin(), data.end());
        }

        return childrenData;
    }

    TVector<const ui8*> GetNullBitmapConst(std::shared_ptr<arrow::ArrayData> array, TVector<std::shared_ptr<arrow::Buffer>>& nullBitmapRelocationBuffer) override {
        Y_ENSURE(array->buffers.size() == 1);
        Y_ENSURE(array->child_data.size() == Children_.size());

        const ui8* ownBitmap = nullptr;
        if constexpr (Nullable) {
            if (const auto& bitmap = array->buffers[0]) {
                if (!array->offset) {
                    ownBitmap = bitmap->data();
                } else {
                    auto result = CopyBitmap(Pool_, bitmap, array->offset, array->length);
                    nullBitmapRelocationBuffer.push_back(result);
                    ownBitmap = result->data();
                }
            }
        }

        TVector<const ui8*> childrenData{ownBitmap};
        for (size_t i = 0; i < Children_.size(); i++) {
            auto data = Children_[i]->GetNullBitmapConst(array->child_data[i], nullBitmapRelocationBuffer);
            childrenData.insert(childrenData.end(), data.begin(), data.end());
        }

        return childrenData;
    }

    TVector<ui8*> GetColumnsData(std::shared_ptr<arrow::ArrayData> array) override {
        Y_ENSURE(array->buffers.size() == 1);
        Y_ENSURE(array->child_data.size() == Children_.size());

        TVector<ui8*> childrenData{nullptr};
        for (size_t i = 0; i < Children_.size(); i++) {
            auto data = Children_[i]->GetColumnsData(array->child_data[i]);
            childrenData.insert(childrenData.end(), data.begin(), data.end());
        }

        return childrenData;
    }

    TVector<ui8*> GetNullBitmap(std::shared_ptr<arrow::ArrayData> array) override {
        Y_ENSURE(array->buffers.size() == 1);
        Y_ENSURE(array->child_data.size() == Children_.size());

        ui8* ownBitmap = nullptr;
        if constexpr (Nullable) {
            ownBitmap = array->GetMutableValues<ui8>(0);
        }

        TVector<ui8*> childrenData{ownBitmap};
        for (size_t i = 0; i < Children_.size(); i++) {
            auto data = Children_[i]->GetNullBitmap(array->child_data[i]);
            childrenData.insert(childrenData.end(), data.begin(), data.end());
        }

        return childrenData;
    }

    ui32 GetElementSize() override {
        return 0;
    }

    NPackedTuple::EColumnSizeType GetElementSizeType() override {
        return NPackedTuple::EColumnSizeType::Fixed;
    }

    std::shared_ptr<arrow::ArrayData> ReserveArray(const TVector<ui64>& bytes, ui32 len, [[maybe_unused]] bool isBitmapNull = false) override {
        std::shared_ptr<arrow::Buffer> nullBitmap;
        if constexpr (Nullable) {
            if (!isBitmapNull) {
                nullBitmap = NUdf::AllocateBitmapWithReserve(len, Pool_);
            }
        }
        std::vector<std::shared_ptr<arrow::ArrayData>> reservedChildren;
        size_t offset = 1;
        for (size_t i = 0; i < Children_.size(); i++) {
            std::vector<IColumnDataExtractor*> childInner;
            Children_[i]->AppendInnerExtractors(childInner);
            TVector<ui64> childBytes(bytes.begin() + offset, bytes.begin() + offset + childInner.size());
            offset += childInner.size();
            reservedChildren.push_back(Children_[i]->ReserveArray(childBytes, len));
        }

        return arrow::ArrayData::Make(ArrowType_, len, {std::move(nullBitmap)}, std::move(reservedChildren));
    }

    void AppendInnerExtractors(std::vector<IColumnDataExtractor*>& extractors) override {
        extractors.push_back(this);
        for (auto& child: Children_) {
            child->AppendInnerExtractors(extractors);
        }
    }

protected:
    TTupleColumnDataExtractor() = default;

protected:
    std::vector<IColumnDataExtractor::TPtr> Children_;
    arrow::MemoryPool* Pool_;
    std::shared_ptr<arrow::DataType> ArrowType_;
};

template<typename TDate, bool Nullable>
class TTzDateColumnDataExtractor : public TTupleColumnDataExtractor<Nullable> {
    using TDateLayout = typename NUdf::TDataType<TDate>::TLayout;

public:
    TTzDateColumnDataExtractor(const NYql::NUdf::TType* type, arrow::MemoryPool* pool) {
        this->Pool_ = pool;
        Y_ENSURE(ConvertArrowType(type, this->ArrowType_));
        const auto structType = std::dynamic_pointer_cast<arrow::StructType>(this->ArrowType_);
        Y_ENSURE(structType && structType->num_fields() == 2);
        this->Children_.push_back(std::make_unique<TFixedSizeColumnDataExtractor<TDateLayout, false>>(structType->field(0)->type(), pool));
        this->Children_.push_back(std::make_unique<TFixedSizeColumnDataExtractor<ui16, false>>(structType->field(1)->type(), pool));
    }
};

// TODO: Doesn't supported yet, use nullable parameter in type instead
class TExternalOptionalColumnDataExtractor : public IColumnDataExtractor {
public:
    TExternalOptionalColumnDataExtractor(
        IColumnDataExtractor::TPtr inner, const NYql::NUdf::TType* type, arrow::MemoryPool* pool
    )
        : Inner_(std::move(inner))
        , Pool_(pool)
    {
        Y_ENSURE(ConvertArrowType(type, ArrowType_));
    }

    TVector<const ui8*> GetColumnsDataConst(std::shared_ptr<arrow::ArrayData> array) override {
        Y_ENSURE(array->buffers.size() == 1);
        Y_ENSURE(array->child_data.size() == 1);

        TVector<const ui8*> data{nullptr};
        auto innerData = Inner_->GetColumnsDataConst(array->child_data[0]);
        data.insert(data.end(), innerData.begin(), innerData.end());
        return data;
    }

    TVector<const ui8*> GetNullBitmapConst(std::shared_ptr<arrow::ArrayData> array, TVector<std::shared_ptr<arrow::Buffer>>& nullBitmapRelocationBuffer) override {
        Y_ENSURE(array->buffers.size() > 0);
        Y_ENSURE(array->child_data.size() == 1);

        const ui8* ownBitmap = nullptr;
        if (const auto& bitmap = array->buffers[0]) {
            if (!array->offset) {
                ownBitmap = bitmap->data();
            } else {
                auto result = CopyBitmap(Pool_, bitmap, array->offset, array->length);
                nullBitmapRelocationBuffer.push_back(result);
                ownBitmap = result->data();
            }
        }

        TVector<const ui8*> data{ownBitmap};
        auto innerData = Inner_->GetNullBitmapConst(array->child_data[0], nullBitmapRelocationBuffer);
        data.insert(data.end(), innerData.begin(), innerData.end());
        return data;
    }

    TVector<ui8*> GetColumnsData(std::shared_ptr<arrow::ArrayData> array) override {
        Y_ENSURE(array->buffers.size() == 1);
        Y_ENSURE(array->child_data.size() == 1);

        TVector<ui8*> data{nullptr};
        auto innerData = Inner_->GetColumnsData(array->child_data[0]);
        data.insert(data.end(), innerData.begin(), innerData.end());
        return data;
    }

    TVector<ui8*> GetNullBitmap(std::shared_ptr<arrow::ArrayData> array) override {
        Y_ENSURE(array->buffers.size() > 0);
        Y_ENSURE(array->child_data.size() == 1);

        TVector<ui8*> data{array->GetMutableValues<ui8>(0)};
        auto innerData = Inner_->GetNullBitmap(array->child_data[0]);
        data.insert(data.end(), innerData.begin(), innerData.end());
        return data;
    }

    ui32 GetElementSize() override {
        return 0;
    }

    NPackedTuple::EColumnSizeType GetElementSizeType() override {
        return NPackedTuple::EColumnSizeType::Fixed;
    }

    std::shared_ptr<arrow::ArrayData> ReserveArray(const TVector<ui64>& bytes, ui32 len, [[maybe_unused]] bool isBitmapNull = false) override {
        std::shared_ptr<arrow::Buffer> nullBitmap;
        if (!isBitmapNull) {
            nullBitmap = NUdf::AllocateBitmapWithReserve(len, Pool_);
        }
        TVector<ui64> innerBytes(bytes.begin() + 1, bytes.end());
        auto reservedInner = Inner_->ReserveArray(innerBytes, len);

        return arrow::ArrayData::Make(ArrowType_, len, {std::move(nullBitmap)}, {std::move(reservedInner)});
    }

    void AppendInnerExtractors(std::vector<IColumnDataExtractor*>& extractors) override {
        extractors.push_back(this);
        Inner_->AppendInnerExtractors(extractors);
    }

private:
    IColumnDataExtractor::TPtr Inner_;
    arrow::MemoryPool* Pool_;
    std::shared_ptr<arrow::DataType> ArrowType_;
};

class TVariantColumnDataExtractor : public IColumnDataExtractor {
public:
    TVariantColumnDataExtractor(std::vector<IColumnDataExtractor::TPtr> children, const NYql::NUdf::TType* type, arrow::MemoryPool* pool) {
        Y_UNUSED(children, type, pool);
    }

    TVector<const ui8*> GetColumnsDataConst(std::shared_ptr<arrow::ArrayData> array) override {
        Y_UNUSED(array);
        NotImplemented();
    }

    TVector<const ui8*> GetNullBitmapConst(std::shared_ptr<arrow::ArrayData> array, TVector<std::shared_ptr<arrow::Buffer>>& nullBitmapRelocationBuffer) override {
        Y_UNUSED(array, nullBitmapRelocationBuffer);
        NotImplemented();
    }

    TVector<ui8*> GetColumnsData(std::shared_ptr<arrow::ArrayData> array) override {
        Y_UNUSED(array);
        NotImplemented();
    }

    TVector<ui8*> GetNullBitmap(std::shared_ptr<arrow::ArrayData> array) override {
        Y_UNUSED(array);
        NotImplemented();
    }

    ui32 GetElementSize() override {
        NotImplemented();
    }

    NPackedTuple::EColumnSizeType GetElementSizeType() override {
        NotImplemented();
    }

    std::shared_ptr<arrow::ArrayData> ReserveArray(const TVector<ui64>& bytes, ui32 len, [[maybe_unused]] bool isBitmapNull = false) override {
        Y_UNUSED(bytes, len);
        NotImplemented();
    }

    void AppendInnerExtractors(std::vector<IColumnDataExtractor*>& extractors) override {
        Y_UNUSED(extractors);
        NotImplemented();
    }

private:
    [[noreturn]] void NotImplemented() const {
        THROW yexception() << "TVariantColumnDataExtractor: Variant type is not supported in block layout converter";
    }
};

// ------------------------------------------------------------

struct TColumnDataExtractorTraits {
    using TResult = IColumnDataExtractor;
    using TVariant = TVariantColumnDataExtractor;
    template <bool Nullable>
    using TTuple = TTupleColumnDataExtractor<Nullable>;
    template <typename T, bool Nullable>
    using TFixedSize = TFixedSizeColumnDataExtractor<T, Nullable>;
    template <typename TStringType, bool Nullable, NKikimr::NUdf::EDataSlot>
    using TStrings = TStringColumnDataExtractor<TStringType, Nullable>;
    using TExtOptional = TExternalOptionalColumnDataExtractor;
    template<bool Nullable>
    using TResource = TResourceColumnDataExtractor<Nullable>;
    template<typename TTzDate, bool Nullable>
    using TTzDateReader = TTzDateColumnDataExtractor<TTzDate, Nullable>;
    template <bool IsNull>
    using TSingular = TSingularColumnDataExtractor<IsNull>;

    constexpr static bool PassType = true;

    static TResult::TPtr MakePg(const NUdf::TPgTypeDescription&, const NUdf::IPgBuilder*, const NYql::NUdf::TType*, arrow::MemoryPool*) {
        MKQL_ENSURE(false, "PG types are not supported in block hash join");
    }

    template <bool IsNull>
    static TResult::TPtr MakeSingular(const NYql::NUdf::TType* type, arrow::MemoryPool* pool) {
        return std::make_unique<TSingular<IsNull>>(type, pool);
    }

    static TResult::TPtr MakeResource(bool isOptional, const NYql::NUdf::TType* type, arrow::MemoryPool* pool) {
        if (isOptional) {
            return std::make_unique<TResource<true>>(type, pool);
        } else {
            return std::make_unique<TResource<false>>(type, pool);
        }
    }

    template<typename TTzDate>
    static TResult::TPtr MakeTzDate(bool isOptional, const NYql::NUdf::TType* type, arrow::MemoryPool* pool) {
        if (isOptional) {
            return std::make_unique<TTzDateReader<TTzDate, true>>(type, pool);
        } else {
            return std::make_unique<TTzDateReader<TTzDate, false>>(type, pool);
        }
    }
};

// ------------------------------------------------------------

class TBlockLayoutConverter : public IBlockLayoutConverter {
    auto GetColumns_(const TVector<arrow::Datum>& columns, TVector<std::shared_ptr<arrow::Buffer>>& nullBitmapRelocationBuffer) {
        Y_ENSURE(columns.size() == Extractors_.size());

        TVector<const ui8*> columnsData;
        TVector<const ui8*> columnsNullBitmap;

        for (size_t i = 0; i < columns.size(); ++i) {
            const auto& column = columns[i];
            MKQL_ENSURE(column.is_array(),
                        Sprintf("Column %zu is not an array "
                                "(scalar columns must be materialized)", i));

            auto data = Extractors_[i]->GetColumnsDataConst(column.array());
            columnsData.insert(columnsData.end(), data.begin(), data.end());

            auto nullBitmap = Extractors_[i]->GetNullBitmapConst(column.array(), nullBitmapRelocationBuffer);
            columnsNullBitmap.insert(columnsNullBitmap.end(), nullBitmap.begin(), nullBitmap.end());
            if (nullBitmap.front() != nullptr) {
                IsBitmapNull_[i] = false;
            }
        }

        return std::pair{std::move(columnsData), std::move(columnsNullBitmap)};
    }

public:
    TBlockLayoutConverter(
        TVector<IColumnDataExtractor::TPtr>&& extractors,
        const TVector<NPackedTuple::EColumnRole>& roles,
        bool rememberNullBitmaps = true // remember bitmaps which are equal to nullptr to not allocate memory for them in unpack
    )
        : Extractors_(std::move(extractors))
        , InnerMapping_(Extractors_.size())
        , RememberNullBitmaps_(rememberNullBitmaps)
        , IsBitmapNull_(Extractors_.size(), true)
    {
        Y_ENSURE(roles.size() == Extractors_.size());

        ui32 colCounter = 0;
        TVector<NPackedTuple::TColumnDesc> columnDescrs;
        for (size_t i = 0; i < Extractors_.size(); ++i) {
            auto& extractor = Extractors_[i];
            auto& mapping = InnerMapping_[i];
            auto prevSize = InnerExtractors_.size();
            extractor->AppendInnerExtractors(InnerExtractors_);

            for (size_t j = 0; j < InnerExtractors_.size() - prevSize; ++j) {
                NPackedTuple::TColumnDesc descr;
                descr.Role = roles[i];
                columnDescrs.push_back(descr);
                mapping.push_back(colCounter);
                colCounter++;
            }
        }

        for (size_t i = 0; i < columnDescrs.size(); ++i) {
            auto& descr = columnDescrs[i];
            descr.DataSize = InnerExtractors_[i]->GetElementSize();
            descr.SizeType = InnerExtractors_[i]->GetElementSizeType();
            descr.FloatingPoint = InnerExtractors_[i]->IsFloatingPoint();
        }

        TupleLayout_ = NPackedTuple::TTupleLayout::Create(columnDescrs);
    }

    void Pack(const TVector<arrow::Datum>& columns, TPackResult& packed) override {
        TVector<std::shared_ptr<arrow::Buffer>> nullBitmapRelocationBuffer;
        auto [columnsData, columnsNullBitmap] = GetColumns_(columns, nullBitmapRelocationBuffer);

        auto& packedTuples = packed.PackedTuples;
        auto& overflow = packed.Overflow;
        auto& nTuples = packed.NTuples;

        auto currentSize = (TupleLayout_->TotalRowSize) * nTuples;
        auto tuplesToPack = columns.front().array()->length;
        nTuples += tuplesToPack;
        auto newSize = (TupleLayout_->TotalRowSize) * nTuples;
        packedTuples.resize(newSize, 0);

        TupleLayout_->Pack(
            columnsData.data(), columnsNullBitmap.data(),
            packedTuples.data() + currentSize, overflow, 0, tuplesToPack);
    }

    void BucketPack(const TVector<arrow::Datum>& columns, TPaddedPtr<TPackResult> packs, ui32 bucketsLogNum) override {
        TVector<std::shared_ptr<arrow::Buffer>> nullBitmapRelocationBuffer;
        auto [columnsData, columnsNullBitmap] = GetColumns_(columns, nullBitmapRelocationBuffer);
        auto tuplesToPack = columns.front().array()->length;

        const auto reses = TPaddedPtr(&packs[0].PackedTuples, packs.Step());
        const auto overflows = TPaddedPtr(&packs[0].Overflow, packs.Step());

        TupleLayout_->BucketPack(
            columnsData.data(), columnsNullBitmap.data(),
            reses, overflows, 0, tuplesToPack, bucketsLogNum);

        for (ui32 bucket = 0; bucket < (1u << bucketsLogNum); ++bucket) {
            auto& pack = packs[bucket];
            pack.NTuples = pack.PackedTuples.size() / TupleLayout_->TotalRowSize;
        }
    }

    void Unpack(const TPackResult& packed, TVector<arrow::Datum>& columns) override {
        columns.resize(Extractors_.size());
        if (columns.empty()) {
            return;
        }

        std::vector<ui64, TMKQLAllocator<ui64>> bytesPerColumn;
        TupleLayout_->CalculateColumnSizes(
            packed.PackedTuples.data(), packed.NTuples, bytesPerColumn);

        TVector<ui8*> columnsData;
        TVector<ui8*> columnsNullBitmap;
        for (size_t i = 0; i < columns.size(); ++i) {
            const auto& mapping = InnerMapping_[i];
            TVector<ui64> bytesCount;
            for (auto idx: mapping) {
                bytesCount.push_back(bytesPerColumn[idx]);
            }

            bool isBitmapNull = false;
            if (RememberNullBitmaps_) {
                isBitmapNull = IsBitmapNull_[i];
            }
            columns[i] = Extractors_[i]->ReserveArray(bytesCount, packed.NTuples, isBitmapNull);

            auto data = Extractors_[i]->GetColumnsData(columns[i].array());
            columnsData.insert(columnsData.end(), data.begin(), data.end());

            auto nullBitmap = Extractors_[i]->GetNullBitmap(columns[i].array());
            columnsNullBitmap.insert(columnsNullBitmap.end(), nullBitmap.begin(), nullBitmap.end());
        }

        TupleLayout_->Unpack(
            columnsData.data(), columnsNullBitmap.data(),
            packed.PackedTuples.data(), packed.Overflow, 0, packed.NTuples);
        VALIDATE_DATUM_ARROW_BLOCK_CONSTRUCTOR(columns);
    }

    const NPackedTuple::TTupleLayout* GetTupleLayout() const override {
        return TupleLayout_.get();
    }

    void ApplyEqualNulls(const TVector<ui32>& equalNullsJoinKeys) override {
        TVector<ui32> flattened;
        for (ui32 inputColumn : equalNullsJoinKeys) {
            Y_ENSURE(inputColumn < InnerMapping_.size(), "EqualNulls column index is out of range");
            const auto& mapping = InnerMapping_[inputColumn];
            flattened.insert(flattened.end(), mapping.begin(), mapping.end());
        }
        TupleLayout_->ApplyEqualNulls(flattened);
    }

    const TVector<ui32>& GetInnerColumns(ui32 inputColumn) const override {
        Y_ENSURE(inputColumn < InnerMapping_.size(), "column index is out of range");
        return InnerMapping_[inputColumn];
    }

private:
    TVector<IColumnDataExtractor::TPtr> Extractors_;
    std::vector<IColumnDataExtractor*> InnerExtractors_;
    TVector<TVector<ui32>> InnerMapping_;
    THolder<NPackedTuple::TTupleLayout> TupleLayout_;
    bool RememberNullBitmaps_;
    TVector<bool> IsBitmapNull_;
};

} // anonymous namespace

// ------------------------------------------------------------

IBlockLayoutConverter::TPtr MakeBlockLayoutConverter(
    const NUdf::ITypeInfoHelper& typeInfoHelper, const TVector<TType*>& types,
    const TVector<NPackedTuple::EColumnRole>& roles, arrow::MemoryPool* pool,
    bool rememberNullBitmaps)
{
    TVector<IColumnDataExtractor::TPtr> extractors;

    for (auto type: types) {
        extractors.emplace_back(DispatchByArrowTraits<TColumnDataExtractorTraits>(typeInfoHelper, type, nullptr, pool));
    }

    return std::make_unique<TBlockLayoutConverter>(std::move(extractors), roles, rememberNullBitmaps);
}

} // namespace NKikimr::NMiniKQL
