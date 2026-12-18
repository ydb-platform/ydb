#pragma once
#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>

#include <ydb/library/accessor/accessor.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor {

class ICompositeChunkedArray: public NArrow::NAccessor::IChunkedArray {
private:
    using TBase = NArrow::NAccessor::IChunkedArray;
    virtual std::shared_ptr<IChunkedArray> DoISlice(const ui32 offset, const ui32 count) const override final;
    virtual std::shared_ptr<IChunkedArray> DoApplyFilter(const TColumnFilter& filter) const override;

public:
    using TBase::TBase;
};

class TCompositeChunkedArray: public ICompositeChunkedArray {
private:
    using TBase = ICompositeChunkedArray;

private:
    YDB_READONLY_DEF(std::vector<std::shared_ptr<IChunkedArray>>, Chunks);

    virtual std::shared_ptr<arrow::ChunkedArray> DoGetChunkedArray(const TColumnConstructionContext& context) const override;

    virtual void DoVisitValues(const TValuesSimpleVisitor& visitor) const override {
        for (auto&& i : Chunks) {
            i->VisitValues(visitor);
        }
    }

    virtual void DoVisitDistinctValues(const TValuesSimpleVisitor& visitor) const override {
        for (auto&& i : Chunks) {
            i->VisitDistinctValues(visitor);
        }
    }

protected:
    virtual ui32 DoGetNullsCount() const override {
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return 0;
    }
    virtual std::optional<bool> DoHasNulls() const override;
    virtual ui32 DoGetValueRawBytes() const override {
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return 0;
    }

    virtual TLocalChunkedArrayAddress DoGetLocalChunkedArray(
        const std::optional<TCommonChunkAddress>& chunkCurrent, const ui64 position) const override;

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
    virtual TLocalDataAddress DoGetLocalData(const std::optional<TCommonChunkAddress>& chunkCurrent, const ui64 position) const override;

public:
    TCompositeChunkedArray(std::vector<std::shared_ptr<NArrow::NAccessor::IChunkedArray>>&& chunks, const ui32 recordsCount,
        const std::shared_ptr<arrow::DataType>& type)
        : TBase(recordsCount, NArrow::NAccessor::IChunkedArray::EType::CompositeChunkedArray, type)
        , Chunks(std::move(chunks))
    {
    }

    virtual std::optional<bool> DoCheckOneValueAccessor(std::shared_ptr<arrow::Scalar>& value) const override;

    virtual bool HasSubColumnData(const TString& subColumnName) const override {
        for (auto&& i : Chunks) {
            if (!i->HasSubColumnData(subColumnName)) {
                return false;
            }
        }
        return true;
    }

    virtual bool HasWholeDataVolume() const override {
        for (auto&& i : Chunks) {
            if (!i->HasWholeDataVolume()) {
                return false;
            }
        }
        return true;
    }

    class TIterator: TNonCopyable {
    private:
        const std::shared_ptr<TCompositeChunkedArray> Owner;
        ui32 RecordIndex = 0;
        std::optional<TFullChunkedArrayAddress> CurrentChunk;

    public:
        TIterator(const std::shared_ptr<TCompositeChunkedArray>& owner)
            : Owner(owner)
        {
            if (Owner->GetRecordsCount()) {
                CurrentChunk = Owner->GetArray(CurrentChunk, RecordIndex, Owner);
            }
        }

        const std::shared_ptr<IChunkedArray>& GetArray() const {
<<<<<<< HEAD
            AFL_VERIFY(CurrentChunk);
=======
            YDB_LOG_VERIFY_OR_THROW(CurrentChunk);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return CurrentChunk->GetArray();
        }

        bool IsValid() {
            return RecordIndex < Owner->GetRecordsCount();
        }

        bool Next() {
<<<<<<< HEAD
            AFL_VERIFY(IsValid());
            AFL_VERIFY(CurrentChunk);
            RecordIndex += CurrentChunk->GetArray()->GetRecordsCount();
            AFL_VERIFY(RecordIndex <= Owner->GetRecordsCount());
=======
            YDB_LOG_VERIFY_OR_THROW(IsValid());
            YDB_LOG_VERIFY_OR_THROW(CurrentChunk);
            RecordIndex += CurrentChunk->GetArray()->GetRecordsCount();
            YDB_LOG_VERIFY_OR_THROW(RecordIndex <= Owner->GetRecordsCount());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            if (IsValid()) {
                CurrentChunk = Owner->GetArray(CurrentChunk, RecordIndex, Owner);
                return true;
            } else {
                return false;
            }
        }
    };

    static TIterator BuildIterator(std::shared_ptr<TCompositeChunkedArray>& owner) {
        return TIterator(owner);
    }

    class TBuilder {
    private:
        ui32 RecordsCount = 0;
        std::vector<std::shared_ptr<NArrow::NAccessor::IChunkedArray>> Chunks;
        const std::shared_ptr<arrow::DataType> Type;
        bool Finished = false;

    public:
        TBuilder(const std::shared_ptr<arrow::DataType>& type)
            : Type(type)
        {
<<<<<<< HEAD
            AFL_VERIFY(Type);
        }

        void AddChunk(const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& arr) {
            AFL_VERIFY(!Finished);
            AFL_VERIFY(arr->GetDataType()->id() == Type->id())("incoming", arr->GetDataType()->ToString())("main", Type->ToString());
=======
            YDB_LOG_VERIFY_OR_THROW(Type);
        }

        void AddChunk(const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& arr) {
            YDB_LOG_VERIFY_OR_THROW(!Finished);
            YDB_LOG_VERIFY_OR_THROW(arr->GetDataType()->id() == Type->id(),
                {"incoming", arr->GetDataType()->ToString()},
                {"main", Type->ToString()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            Chunks.emplace_back(arr);
            RecordsCount += arr->GetRecordsCount();
        }

        std::shared_ptr<IChunkedArray> Finish() {
<<<<<<< HEAD
            AFL_VERIFY(!Finished);
=======
            YDB_LOG_VERIFY_OR_THROW(!Finished);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            Finished = true;
            if (Chunks.size() == 1) {
                return Chunks.front();
            }
            return std::shared_ptr<TCompositeChunkedArray>(new TCompositeChunkedArray(std::move(Chunks), RecordsCount, Type));
        }
    };
};

}   // namespace NKikimr::NArrow::NAccessor
