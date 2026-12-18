#pragma once

#include "stats.h"

#include <ydb/core/formats/arrow/accessor/common/json_value_view.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/json_value_path.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/container/container.h>

#include <ydb/library/accessor/accessor.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_base.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

class TOthersData {
private:
    TDictStats Stats;
    YDB_READONLY_DEF(std::shared_ptr<TGeneralContainer>, Records);

public:
    static std::shared_ptr<TJsonPathAccessor> BuildEmptyPathAccessor(ui32 recordsCount);
    std::shared_ptr<TJsonPathAccessor> GetPathAccessor(TDictStats::TResolvedPath path, ui32 recordsCount) const;

    NJson::TJsonValue DebugJson() const {
        NJson::TJsonValue result = NJson::JSON_MAP;
        result.InsertValue("stats", Stats.DebugJson());
        result.InsertValue("records", Records->DebugJson(true));
        return result;
    }

    TOthersData Slice(const ui32 offset, const ui32 count, const TSettings& settings) const;
    TOthersData ApplyFilter(const TColumnFilter& filter, const TSettings& settings) const;

    static TOthersData BuildEmpty();

    ui64 GetRawSize() const {
        return Records->GetRawSizeVerified();
    }

    class TIterator {
    private:
        const ui32 RecordsCount;
        ui32 CurrentIndex = 0;

        IChunkedArray::TReader RecordIndexReader;
        std::shared_ptr<arrow::UInt32Array> RecordIndex;

        IChunkedArray::TReader KeyIndexReader;
        std::shared_ptr<arrow::UInt32Array> KeyIndex;

        IChunkedArray::TReader ValuesReader;
        std::shared_ptr<arrow::BinaryArray> Values;

    public:
        TIterator(const std::shared_ptr<TGeneralContainer>& records)
            : RecordsCount(records->GetRecordsCount())
            , RecordIndexReader(records->GetColumnVerified(0))
            , KeyIndexReader(records->GetColumnVerified(1))
            , ValuesReader(records->GetColumnVerified(2)) {
            if (RecordsCount) {
                auto recordIndexChunk = RecordIndexReader.GetReadChunk(0);
<<<<<<< HEAD
                AFL_VERIFY(recordIndexChunk.GetArray()->length() == RecordsCount);
                RecordIndex = std::static_pointer_cast<arrow::UInt32Array>(recordIndexChunk.GetArray());

                auto keyIndexChunk = KeyIndexReader.GetReadChunk(0);
                AFL_VERIFY(keyIndexChunk.GetArray()->length() == RecordsCount);
                KeyIndex = std::static_pointer_cast<arrow::UInt32Array>(keyIndexChunk.GetArray());

                auto valuesChunk = ValuesReader.GetReadChunk(0);
                AFL_VERIFY(valuesChunk.GetArray()->length() == RecordsCount);
=======
                YDB_LOG_VERIFY_OR_THROW(recordIndexChunk.GetArray()->length() == RecordsCount);
                RecordIndex = std::static_pointer_cast<arrow::UInt32Array>(recordIndexChunk.GetArray());

                auto keyIndexChunk = KeyIndexReader.GetReadChunk(0);
                YDB_LOG_VERIFY_OR_THROW(keyIndexChunk.GetArray()->length() == RecordsCount);
                KeyIndex = std::static_pointer_cast<arrow::UInt32Array>(keyIndexChunk.GetArray());

                auto valuesChunk = ValuesReader.GetReadChunk(0);
                YDB_LOG_VERIFY_OR_THROW(valuesChunk.GetArray()->length() == RecordsCount);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                Values = std::static_pointer_cast<arrow::BinaryArray>(valuesChunk.GetArray());
            }

            CurrentIndex = 0;
        }

        bool SkipRecordTo(const ui32 recordIndex) {
<<<<<<< HEAD
            AFL_VERIFY(IsValid());
=======
            YDB_LOG_VERIFY_OR_THROW(IsValid());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            if (recordIndex <= RecordIndex->Value(CurrentIndex)) {
                return true;
            }
            auto idx = NArrow::FindUpperOrEqualPosition(*RecordIndex, recordIndex, CurrentIndex);
            if (!idx) {
                CurrentIndex = RecordIndex->length();
                return false;
            } else {
                CurrentIndex = *idx;
<<<<<<< HEAD
                AFL_VERIFY(recordIndex <= RecordIndex->Value(CurrentIndex));
=======
                YDB_LOG_VERIFY_OR_THROW(recordIndex <= RecordIndex->Value(CurrentIndex));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                return CurrentIndex < RecordsCount;
            }
        }

        std::optional<ui32> FindPosition(const ui32 findRecordIndex) const {
            return NArrow::FindUpperOrEqualPosition(*RecordIndex, findRecordIndex);
        }

        void MoveToPosition(const ui32 index) {
            CurrentIndex = index;
<<<<<<< HEAD
            AFL_VERIFY(IsValid());
        }

        ui32 GetRecordIndex() const {
            AFL_VERIFY(IsValid());
=======
            YDB_LOG_VERIFY_OR_THROW(IsValid());
        }

        ui32 GetRecordIndex() const {
            YDB_LOG_VERIFY_OR_THROW(IsValid());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return RecordIndex->Value(CurrentIndex);
        }

        ui32 GetKeyIndex() const {
<<<<<<< HEAD
            AFL_VERIFY(IsValid());
=======
            YDB_LOG_VERIFY_OR_THROW(IsValid());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return KeyIndex->Value(CurrentIndex);
        }

        std::string_view GetRawValue() const {
<<<<<<< HEAD
            AFL_VERIFY(IsValid());
=======
            YDB_LOG_VERIFY_OR_THROW(IsValid());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            auto view = Values->GetView(CurrentIndex);
            auto res = std::string_view(view.data(), view.size());
            return res;
        }

        // The Others store is always BinaryJson; exposed as (array, local index) like the column
        // iterator so the general iterator reads both uniformly.
        const arrow::Array& GetArray() const {
<<<<<<< HEAD
            AFL_VERIFY(IsValid());
            return *Values;
        }
        ui32 GetLocalIndex() const {
            AFL_VERIFY(IsValid());
=======
            YDB_LOG_VERIFY_OR_THROW(IsValid());
            return *Values;
        }
        ui32 GetLocalIndex() const {
            YDB_LOG_VERIFY_OR_THROW(IsValid());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return CurrentIndex;
        }

        NArrow::NAccessor::TJsonValueView GetValue() const;

        bool HasValue() const {
<<<<<<< HEAD
            AFL_VERIFY(IsValid());
=======
            YDB_LOG_VERIFY_OR_THROW(IsValid());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return true;
        }

        bool Next() {
<<<<<<< HEAD
            AFL_VERIFY(IsValid());
=======
            YDB_LOG_VERIFY_OR_THROW(IsValid());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return ++CurrentIndex < RecordsCount;
        }

        bool IsValid() const {
            return CurrentIndex < RecordsCount;
        }
    };

    TIterator BuildIterator() const {
        return TIterator(Records);
    }

    const TDictStats& GetStats() const {
        return Stats;
    }

    static std::shared_ptr<arrow::Schema> GetSchema() {
        static arrow::FieldVector fields = { std::make_shared<arrow::Field>("record_idx", arrow::uint32()),
            std::make_shared<arrow::Field>("key", arrow::uint32()), std::make_shared<arrow::Field>("value", arrow::binary()) };
        static std::shared_ptr<arrow::Schema> result = std::make_shared<arrow::Schema>(fields);
        return result;
    }

    TOthersData(const TDictStats& stats, const std::shared_ptr<TGeneralContainer>& records)
        : Stats(stats)
        , Records(records) {
<<<<<<< HEAD
        AFL_VERIFY(Records);
        AFL_VERIFY(Records->num_columns() == 3)("count", Records->num_columns());
        AFL_VERIFY(Records->GetColumnVerified(0)->GetDataType()->id() == arrow::uint32()->id());
        AFL_VERIFY(Records->GetColumnVerified(1)->GetDataType()->id() == arrow::uint32()->id());
        AFL_VERIFY(Records->GetColumnVerified(2)->GetDataType()->id() == arrow::binary()->id());
=======
        YDB_LOG_VERIFY_OR_THROW(Records);
        YDB_LOG_VERIFY_OR_THROW(Records->num_columns() == 3,
            {"count", Records->num_columns()});
        YDB_LOG_VERIFY_OR_THROW(Records->GetColumnVerified(0)->GetDataType()->id() == arrow::uint32()->id());
        YDB_LOG_VERIFY_OR_THROW(Records->GetColumnVerified(1)->GetDataType()->id() == arrow::uint32()->id());
        YDB_LOG_VERIFY_OR_THROW(Records->GetColumnVerified(2)->GetDataType()->id() == arrow::binary()->id());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    const std::shared_ptr<IChunkedArray>& GetValuesArray() const {
        return Records->GetColumnVerified(2);
    }

    class TFinishContext {
    private:
        const TDictStats ActualStats;
        YDB_READONLY_DEF(std::optional<std::vector<ui32>>, Remap);

    public:
        const TDictStats& GetActualStats() const {
            return ActualStats;
        }

        TFinishContext(const TDictStats& actualStats, const std::vector<ui32>& remap)
            : ActualStats(actualStats)
            , Remap(remap) {
        }

        TFinishContext(const TDictStats& actualStats)
            : ActualStats(actualStats){
        }
    };

    class TBuilderWithStats: TNonCopyable {
    private:
        std::vector<std::unique_ptr<arrow::ArrayBuilder>> Builders;
        arrow::UInt32Builder* RecordIndex;
        arrow::UInt32Builder* KeyIndex;
        std::vector<ui32> RTKeyIndexes;
        arrow::BinaryBuilder* Values;
        std::optional<ui32> LastRecordIndex;
        std::optional<ui32> LastKeyIndex;
        ui32 RecordsCount = 0;
        YDB_READONLY_DEF(std::vector<TDictStats::TRTStatsValue>, StatsByKeyIndex);
    public:
        TBuilderWithStats();

        void AddImpl(const ui32 recordIndex, const ui32 keyIndex, const std::string_view* value);
        void Add(const ui32 recordIndex, const ui32 keyIndex, const std::string_view value) {
            return AddImpl(recordIndex, keyIndex, &value);
        }
        void AddNull(const ui32 recordIndex, const ui32 keyIndex) {
            return AddImpl(recordIndex, keyIndex, nullptr);
        }

        TOthersData Finish(const TFinishContext& finishContext);
    };

    static std::shared_ptr<TBuilderWithStats> MakeMergedBuilder() {
        return std::make_shared<TBuilderWithStats>();
    }
};

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
