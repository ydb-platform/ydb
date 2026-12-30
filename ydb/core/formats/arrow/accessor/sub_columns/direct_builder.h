#pragma once
#include <ydb/core/formats/arrow/accessor/common/types.h>
#include "others_storage.h"
#include "settings.h"
#include "stats.h"

#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_base.h>
#include <contrib/libs/xxhash/xxhash.h>
#include <util/generic/hash_set.h>
#include <util/string/join.h>

#include <optional>
#include <yql/essentials/types/binary_json/format.h>
#include <yql/essentials/types/binary_json/write.h>
#include <ydb/library/conclusion/verify/verify.h>


namespace NKikimr::NArrow::NAccessor {
class TSubColumnsArray;
}

namespace NKikimr::NArrow::NAccessor::NSubColumns {

class TColumnElements {
private:
    YDB_READONLY_DEF(TStringBuf, KeyName);
    YDB_READONLY_DEF(std::deque<NBinaryJson::TBinaryJson>, Values);
    YDB_READONLY_DEF(std::vector<ui32>, RecordIndexes);
    YDB_READONLY(ui32, DataSize, 0);
    std::shared_ptr<IChunkedArray> Accessor;

public:
    const std::shared_ptr<IChunkedArray>& GetAccessorVerified() const {
<<<<<<< HEAD
        AFL_VERIFY(!!Accessor);
=======
        YDB_LOG_VERIFY_OR_THROW(!!Accessor);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return Accessor;
    }

    void BuildSparsedAccessor(const ui32 recordsCount, const EValueType valueType);
    void BuildPlainAccessor(const ui32 recordsCount, const EValueType valueType);
    void BuildDictionaryAccessor(const ui32 recordsCount, const EValueType valueType);

    TColumnElements(const TStringBuf key)
        : KeyName(key) {
    }

    void AddData(const NBinaryJson::TBinaryJson& sb, const ui32 index) {
        Values.emplace_back(sb);
<<<<<<< HEAD
        AFL_VERIFY(RecordIndexes.empty() || RecordIndexes.back() < index);
=======
        YDB_LOG_VERIFY_OR_THROW(RecordIndexes.empty() || RecordIndexes.back() < index);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        RecordIndexes.emplace_back(index);
        DataSize += sb.size();
    }
};

class TDataBuilder {
private:
    class TStorageAddress {
    private:
        const TStringBuf Prefix;
        const TStringBuf Key;
        const size_t Hash;

    public:
        TStorageAddress(const TStringBuf prefix, const TStringBuf key)
            : Prefix(prefix)
            , Key(key)
            , Hash(XXH3_64bits(Prefix.data(), Prefix.size()) ^ XXH3_64bits(Key.data(), Key.size())) {
        }

        explicit operator size_t() const {
            return Hash;
        }

        bool operator==(const TStorageAddress& item) const {
            return Hash == item.Hash && Prefix == item.Prefix && Key == item.Key;
        }
    };

    ui32 CurrentRecordIndex = 0;
    THashMap<TStringBuf, TColumnElements> Elements;
    THashMap<TStorageAddress, std::string> StorageHash;
    std::deque<std::string> Storage;
    std::deque<TString> StorageStrings;
    const std::shared_ptr<arrow::DataType> Type;
    const TSettings Settings;

public:
    TDataBuilder(const std::shared_ptr<arrow::DataType>& type, const TSettings& settings);

    void StartNextRecord() {
        ++CurrentRecordIndex;
    }

    TStringBuf AddKeyOwn(const TStringBuf currentPrefix, std::string&& key);
    TStringBuf AddKey(const TStringBuf currentPrefix, const TStringBuf key);

    void AddKVNull(const TStringBuf key) {
        auto itElements = Elements.find(key);
        if (itElements == Elements.end()) {
            itElements = Elements.emplace(key, key).first;
        }
        itElements->second.AddData(GetNullBinaryJson(), CurrentRecordIndex);
    }

    static const NBinaryJson::TBinaryJson& GetNullBinaryJson() {
        const static auto res = NBinaryJson::SerializeToBinaryJson("null", false);
        const static auto nullBinaryJson = std::get_if<NBinaryJson::TBinaryJson>(&res);
<<<<<<< HEAD
        AFL_VERIFY(nullBinaryJson);
=======
        YDB_LOG_VERIFY_OR_THROW(nullBinaryJson);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))

        return *nullBinaryJson;
    }

    static const TString& GetNullString() {
        const static TString nullString = "NULL";
        return nullString;
    }

    static std::string_view GetNullStringView() {
        return std::string_view(GetNullString().data(), GetNullString().size());
    }

    void AddKV(const TStringBuf key, const NBinaryJson::TBinaryJson& value) {
        auto itElements = Elements.find(key);
        if (itElements == Elements.end()) {
            itElements = Elements.emplace(key, key).first;
        }
        itElements->second.AddData(value, CurrentRecordIndex);
    }

    class THeapElements {
    private:
        const TColumnElements* Elements;
        ui32 Index = 0;
        ui32 KeyIndex = 0;

    public:
        THeapElements(const TColumnElements* elements, const ui32 keyIndex)
            : Elements(elements)
            , KeyIndex(keyIndex) {
<<<<<<< HEAD
            AFL_VERIFY(Elements);
=======
            YDB_LOG_VERIFY_OR_THROW(Elements);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }

        ui32 GetRecordIndex() const {
            return Elements->GetRecordIndexes()[Index];
        }

        TStringBuf GetKey() const {
            return Elements->GetKeyName();
        }

        ui32 GetKeyIndex() const {
            return KeyIndex;
        }

        const NBinaryJson::TBinaryJson* GetValuePointer() const {
            return &Elements->GetValues()[Index];
        }

        bool operator<(const THeapElements& item) const {
            if (Elements->GetRecordIndexes()[Index] == item.Elements->GetRecordIndexes()[item.Index]) {
                return item.Elements->GetKeyName() < Elements->GetKeyName();
            } else {
                return item.Elements->GetRecordIndexes()[item.Index] < Elements->GetRecordIndexes()[Index];
            }
        }

        bool IsValid() const {
            return Index < Elements->GetRecordIndexes().size();
        }

        bool Next() {
            return ++Index < Elements->GetRecordIndexes().size();
        }
    };

    TDictStats BuildStats(
        const std::vector<TColumnElements*>& keys, const TSettings& settings, const ui32 recordsCount, const bool separateColumns) const {
        auto builder = TDictStats::MakeBuilder();
        for (auto&& i : keys) {
            const ui32 presentCount = i->GetRecordIndexes().size();
            // All stored values count toward the distinct set, nulls included (a null is one value).
            const auto enumerateValues = [i](const auto& consumer) {
                for (const auto& v : i->GetValues()) {
                    if (!consumer(TStringBuf(v.data(), v.size()))) {
                        break;
                    }
                }
            };
            // Native scalar storage applies only to separated columns, the Others store is always BinaryJson.
            EValueType valueType = EValueType::BinaryJson;
            if (separateColumns && settings.GetEnableNativeColumnsResolved()) {
                valueType = DetectValueTypeForArray(i->GetValues());
            }
            auto accessorType = settings.IsSparsed(presentCount, recordsCount) ? IChunkedArray::EType::SparsedArray : IChunkedArray::EType::Array;
            if (separateColumns && CanBeDictionaryEncoded(valueType) &&
                       settings.IsDictionary(presentCount, enumerateValues)) {
                accessorType = IChunkedArray::EType::Dictionary;
            }
            builder.Add(i->GetKeyName(), presentCount, i->GetDataSize(), accessorType, valueType);
        }
        return builder.Finish();
    }

    TOthersData MergeOthers(const std::vector<TColumnElements*>& otherKeys, const ui32 recordsCount) const;

    std::shared_ptr<TSubColumnsArray> Finish();
};

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
