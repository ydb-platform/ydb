#pragma once
#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/core/formats/arrow/accessor/common/additional_data.h>
#include <ydb/core/formats/arrow/accessor/composite/accessor.h>
#include <ydb/core/formats/arrow/save_load/loader.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor {

class TDeserializeChunkedArray: public IChunkedArray {
private:
    using TBase = IChunkedArray;
    const std::shared_ptr<TColumnLoader> Loader;
    std::shared_ptr<IChunkedArray> PredefinedArray;
    const TString Data;
    const TStringBuf DataBuffer;
    const bool ForLazyInitialization;
    mutable TAtomicCounter Counter = 0;
    std::shared_ptr<IAdditionalAccessorData> AdditionalAccessorData;

protected:
    virtual std::shared_ptr<IChunkedArray> DoISlice(const ui32 offset, const ui32 count) const override {
        return GetLocalChunkedArray(std::nullopt, 0).GetArray()->ISlice(offset, count);
    }
    virtual void DoVisitValues(const TValuesSimpleVisitor& visitor) const override {
        return GetLocalChunkedArray(std::nullopt, 0).GetArray()->VisitValues(visitor);
    }
    virtual void DoVisitDistinctValues(const TValuesSimpleVisitor& visitor) const override {
        return GetLocalChunkedArray(std::nullopt, 0).GetArray()->VisitDistinctValues(visitor);
    }
    virtual ui32 DoGetNullsCount() const override {
<<<<<<< HEAD
        AFL_VERIFY(false);
        return 0;
    }
    virtual ui32 DoGetValueRawBytes() const override {
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
        return 0;
    }
    virtual ui32 DoGetValueRawBytes() const override {
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return 0;
    }

    virtual TLocalChunkedArrayAddress DoGetLocalChunkedArray(
        const std::optional<TCommonChunkAddress>& chunkCurrent, const ui64 position) const override;
    virtual TLocalDataAddress DoGetLocalData(
        const std::optional<TCommonChunkAddress>& /*chunkCurrent*/, const ui64 /*position*/) const override {
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return TLocalDataAddress(nullptr, 0, 0);
    }

    virtual std::shared_ptr<arrow::Scalar> DoGetScalar(const ui32 /*index*/) const override {
<<<<<<< HEAD
        AFL_VERIFY(false)("problem", "cannot use method");
=======
        YDB_LOG_VERIFY_OR_THROW(false,
            {"problem", "cannot use method"});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return nullptr;
    }
    virtual std::optional<ui64> DoGetRawSize() const override {
        return {};
    }
    virtual TMinMax DoGetMinMaxScalars() const override {
        YDB_ABORT_OR_THROW("Not implemented");
    }
    virtual std::shared_ptr<arrow::ChunkedArray> GetChunkedArrayTrivial() const override {
        if (!ForLazyInitialization) {
<<<<<<< HEAD
            AFL_VERIFY(false);
=======
            YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return nullptr;
        } else {
            return TBase::GetChunkedArrayTrivial();
        }
    }

public:
    TDeserializeChunkedArray(const ui64 recordsCount, const std::shared_ptr<TColumnLoader>& loader, const TString& data,
        const bool forLazyInitialization = false,
        std::shared_ptr<IAdditionalAccessorData> additionalAccessorData = nullptr)
        : TBase(recordsCount, NArrow::NAccessor::IChunkedArray::EType::SerializedChunkedArray, loader->GetField()->type())
        , Loader(loader)
        , Data(data)
        , ForLazyInitialization(forLazyInitialization)
        , AdditionalAccessorData(std::move(additionalAccessorData))
    {
<<<<<<< HEAD
        AFL_VERIFY(Loader);
=======
        YDB_LOG_VERIFY_OR_THROW(Loader);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    TDeserializeChunkedArray(const ui64 recordsCount, const std::shared_ptr<TColumnLoader>& loader, const TStringBuf data,
        const bool forLazyInitialization = false, std::shared_ptr<IAdditionalAccessorData> additionalAccessorData = nullptr)
        : TBase(recordsCount, NArrow::NAccessor::IChunkedArray::EType::SerializedChunkedArray, loader->GetField()->type())
        , Loader(loader)
        , DataBuffer(data)
        , ForLazyInitialization(forLazyInitialization)
        , AdditionalAccessorData(std::move(additionalAccessorData))
    {
<<<<<<< HEAD
        AFL_VERIFY(Loader);
=======
        YDB_LOG_VERIFY_OR_THROW(Loader);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    TDeserializeChunkedArray(const ui64 recordsCount, const std::shared_ptr<TColumnLoader>& loader, const std::shared_ptr<IChunkedArray>& data,
        const bool forLazyInitialization = false)
        : TBase(recordsCount, NArrow::NAccessor::IChunkedArray::EType::SerializedChunkedArray, loader->GetField()->type())
        , Loader(loader)
        , PredefinedArray(data)
        , ForLazyInitialization(forLazyInitialization)
    {
<<<<<<< HEAD
        AFL_VERIFY(Loader);
=======
        YDB_LOG_VERIFY_OR_THROW(Loader);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
};

}   // namespace NKikimr::NArrow::NAccessor
