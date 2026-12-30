#pragma once
#include "columns_storage.h"
#include "types.h"
#include "others_storage.h"
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

class TGeneralIterator {
private:
    std::variant<TColumnsData::TIterator, TOthersData::TIterator> Iterator;
    std::optional<ui32> RemappedKey;
    std::vector<ui32> RemapKeys;
    ui32 RecordIndex = 0;
    ui32 KeyIndex = 0;
    bool IsValidFlag = false;
    bool HasValueFlag = false;
    bool IsColumnKeyFlag = false;
    EValueType ValueType = EValueType::BinaryJson;
    // Current physical position as (array, local index)
    const arrow::Array* CurrentArray = nullptr;
    ui32 LocalIndex = 0;

    void InitFromIterator(const TColumnsData::TIterator& iterator) {
        RecordIndex = iterator.GetCurrentRecordIndex();
        KeyIndex = RemappedKey.value_or(iterator.GetKeyIndex());
        IsValidFlag = true;
        HasValueFlag = iterator.HasValue();
        CurrentArray = &iterator.GetArray();
        LocalIndex = iterator.GetLocalIndex();
    }

    void InitFromIterator(const TOthersData::TIterator& iterator) {
        RecordIndex = iterator.GetRecordIndex();
        KeyIndex = RemapKeys.size() ? RemapKeys[iterator.GetKeyIndex()] : iterator.GetKeyIndex();
        IsValidFlag = true;
        HasValueFlag = iterator.HasValue();
        CurrentArray = &iterator.GetArray();
        LocalIndex = iterator.GetLocalIndex();
    }

    bool Initialize() {
        struct TVisitor {
        private:
            TGeneralIterator& Owner;
        public:
            TVisitor(TGeneralIterator& owner)
                : Owner(owner) {
            }
            bool operator()(TOthersData::TIterator& iterator) {
                Owner.IsColumnKeyFlag = false;
                if (iterator.IsValid()) {
                    Owner.InitFromIterator(iterator);
                } else {
                    Owner.IsValidFlag = false;
                }
                return Owner.IsValidFlag;
            }
            bool operator()(TColumnsData::TIterator& iterator) {
                Owner.IsColumnKeyFlag = true;
                if (iterator.IsValid()) {
                    Owner.InitFromIterator(iterator);
                } else {
                    Owner.IsValidFlag = false;
                }
                return Owner.IsValidFlag;
            }
        };
        return std::visit(TVisitor(*this), Iterator);
    }

public:
    TGeneralIterator(TColumnsData::TIterator&& iterator, const EValueType valueType, const std::optional<ui32> remappedKey = {})
        : Iterator(iterator)
        , RemappedKey(remappedKey)
        , ValueType(valueType) {
        Initialize();
    }

    TGeneralIterator(TOthersData::TIterator&& iterator, const std::vector<ui32>& remapKeys = {})
        : Iterator(iterator)
        , RemapKeys(remapKeys)
        , ValueType(EValueType::BinaryJson) {
        Initialize();
    }
    bool IsColumnKey() const {
        return IsColumnKeyFlag;
    }

    bool SkipRecordTo(const ui32 recordIndex) {
        struct TVisitor {
        private:
            TGeneralIterator& Owner;
            const ui32 RecordIndex;
        public:
            TVisitor(TGeneralIterator& owner, const ui32 recordIndex)
                : Owner(owner)
                , RecordIndex(recordIndex)
            {
            }
            bool operator()(TOthersData::TIterator& iterator) {
                if (iterator.SkipRecordTo(RecordIndex)) {
                    Owner.InitFromIterator(iterator);
                } else {
                    Owner.IsValidFlag = false;
                }
                return Owner.IsValidFlag;
            }
            bool operator()(TColumnsData::TIterator& iterator) {
                if (iterator.SkipRecordTo(RecordIndex)) {
                    Owner.InitFromIterator(iterator);
                } else {
                    Owner.IsValidFlag = false;
                }
                return Owner.IsValidFlag;
            }
        };
        return std::visit(TVisitor(*this, recordIndex), Iterator);
    }

    bool Next() {
        struct TVisitor {
        private:
            TGeneralIterator& Owner;
        public:
            TVisitor(TGeneralIterator& owner)
                : Owner(owner)
            {

            }
            bool operator()(TOthersData::TIterator& iterator) {
                if (iterator.Next()) {
                    Owner.InitFromIterator(iterator);
                } else {
                    Owner.IsValidFlag = false;
                }
                return Owner.IsValidFlag;
            }
            bool operator()(TColumnsData::TIterator& iterator) {
                if (iterator.Next()) {
                    Owner.InitFromIterator(iterator);
                } else {
                    Owner.IsValidFlag = false;
                }
                return Owner.IsValidFlag;
            }
        };
        return std::visit(TVisitor(*this), Iterator);
    }
    bool IsValid() const {
        return IsValidFlag;
    }
    ui32 GetRecordIndex() const {
<<<<<<< HEAD
        AFL_VERIFY(IsValidFlag);
        return RecordIndex;
    }
    ui32 GetKeyIndex() const {
        AFL_VERIFY(IsValidFlag);
=======
        YDB_LOG_VERIFY_OR_THROW(IsValidFlag);
        return RecordIndex;
    }
    ui32 GetKeyIndex() const {
        YDB_LOG_VERIFY_OR_THROW(IsValidFlag);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return KeyIndex;
    }

    // Re-encode the current value to BinaryJson.
    NBinaryJson::TBinaryJson GetValueAsBinaryJson() const {
<<<<<<< HEAD
        AFL_VERIFY(IsValidFlag);
        return ArrayElementToBinaryJson(*CurrentArray, LocalIndex, ValueType);
=======
        YDB_LOG_VERIFY_OR_THROW(IsValidFlag);
        YDB_LOG_VERIFY_OR_THROW(CurrentValue);
        return CurrentValue->ToBinaryJson();
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    EValueType GetValueType() const {
        return ValueType;
    }
<<<<<<< HEAD
    const arrow::Array& GetArray() const {
        AFL_VERIFY(IsValidFlag);
        return *CurrentArray;
    }
    ui32 GetLocalIndex() const {
        AFL_VERIFY(IsValidFlag);
        return LocalIndex;
    }
    ui32 GetValueSize() const {
        AFL_VERIFY(IsValidFlag);
        return ArrayElementSize(*CurrentArray, LocalIndex, ValueType);
=======
    const TJsonValueView& GetValueView() const {
        YDB_LOG_VERIFY_OR_THROW(IsValidFlag);
        YDB_LOG_VERIFY_OR_THROW(CurrentValue);
        return *CurrentValue;
    }
    ui32 GetValueSize() const {
        YDB_LOG_VERIFY_OR_THROW(IsValidFlag);
        YDB_LOG_VERIFY_OR_THROW(CurrentValue);
        return CurrentValue->GetValueSize();
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    NJson::TJsonValue GetValue() const;

    bool HasValue() const {
<<<<<<< HEAD
        AFL_VERIFY(IsValidFlag);
        return HasValueFlag;
=======
        YDB_LOG_VERIFY_OR_THROW(IsValidFlag);
        return CurrentValue.has_value();
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
    bool operator<(const TGeneralIterator& item) const {
        return std::tie(item.RecordIndex, item.KeyIndex) < std::tie(RecordIndex, KeyIndex);
    }
};

class TReadIteratorUnorderedKeys {
private:
    TColumnsData ColumnsData;
    TOthersData OthersData;
    std::vector<TGeneralIterator> Iterators;
    std::vector<TGeneralIterator*> SortedIterators;

public:
    bool IsValid() const {
        return SortedIterators.size();
    }

    TReadIteratorUnorderedKeys(const TColumnsData& columnsData, const TOthersData& othersData)
        : ColumnsData(columnsData)
        , OthersData(othersData) {
        for (ui32 i = 0; i < ColumnsData.GetStats().GetColumnsCount(); ++i) {
            Iterators.emplace_back(ColumnsData.BuildIterator(i), ColumnsData.GetStats().GetValueType(i));
        }
        Iterators.emplace_back(OthersData.BuildIterator());
        for (auto&& i : Iterators) {
            SortedIterators.emplace_back(&i);
        }
        auto checkIterator = [](const TGeneralIterator* it) {
            return !it->IsValid();
        };
        SortedIterators.erase(std::remove_if(SortedIterators.begin(), SortedIterators.end(), checkIterator), SortedIterators.end());
    }

    template <class TStartRecordActor, class TKVActor, class TFinishRecordActor>
    void ReadRecord(const ui32 recordIndex, const TStartRecordActor& startRecordActor, const TKVActor& kvActor,
        const TFinishRecordActor& finishRecordActor) {
        startRecordActor(recordIndex);
        for (ui32 iIter = 0; iIter < SortedIterators.size();) {
            auto& itColumn = *SortedIterators[iIter];
<<<<<<< HEAD
            AFL_VERIFY(recordIndex <= itColumn.GetRecordIndex());
=======
            YDB_LOG_VERIFY_OR_THROW(recordIndex <= itColumn.GetRecordIndex());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            while (itColumn.GetRecordIndex() == recordIndex) {
                if (itColumn.HasValue()) {
                    kvActor(itColumn.GetKeyIndex(), itColumn.GetValue(), itColumn.IsColumnKey());
                }
                if (!itColumn.Next()) {
                    break;
                }
            }
            if (!itColumn.IsValid()) {
                std::swap(SortedIterators[iIter], SortedIterators[SortedIterators.size() - 1]);
                SortedIterators.pop_back();
            } else {
<<<<<<< HEAD
                AFL_VERIFY(recordIndex < itColumn.GetRecordIndex());
=======
                YDB_LOG_VERIFY_OR_THROW(recordIndex < itColumn.GetRecordIndex());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                ++iIter;
            }
        }
        finishRecordActor();
    }

    void SkipRecordTo(const ui32 recordIndex) {
        for (ui32 iIter = 0; iIter < SortedIterators.size();) {
            if (!SortedIterators[iIter]->SkipRecordTo(recordIndex)) {
                std::swap(SortedIterators[iIter], SortedIterators[SortedIterators.size() - 1]);
                SortedIterators.pop_back();
            } else {
<<<<<<< HEAD
                AFL_VERIFY(recordIndex <= SortedIterators[iIter]->GetRecordIndex());
=======
                YDB_LOG_VERIFY_OR_THROW(recordIndex <= SortedIterators[iIter]->GetRecordIndex());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                ++iIter;
            }
        }
    }
};

class TReadIteratorOrderedKeys {
private:
    TColumnsData ColumnsData;
    TOthersData OthersData;
    std::vector<TGeneralIterator> Iterators;
    std::vector<TGeneralIterator*> SortedIterators;
    class TKeyAddress {
    private:
        YDB_READONLY_DEF(std::string_view, Name);
        YDB_READONLY(ui32, OriginalIndex, 0);
        YDB_READONLY(bool, IsColumn, false);

    public:
        TKeyAddress(const std::string_view& keyName, const ui32 keyIndex, const bool isColumn)
            : Name(keyName)
            , OriginalIndex(keyIndex)
            , IsColumn(isColumn) {
        }

        bool operator<(const TKeyAddress& item) const {
            return Name < item.Name;
        }
    };

    std::vector<TKeyAddress> Addresses;

public:
    bool IsValid() const {
        return SortedIterators.size();
    }

    struct TIteratorsComparator {
        bool operator()(const TGeneralIterator* l, const TGeneralIterator* r) {
            return *l < *r;
        }
    };

    TReadIteratorOrderedKeys(const TColumnsData& columnsData, const TOthersData& othersData)
        : ColumnsData(columnsData)
        , OthersData(othersData) {
        for (ui32 i = 0; i < ColumnsData.GetStats().GetColumnsCount(); ++i) {
            Addresses.emplace_back(ColumnsData.GetStats().GetColumnName(i), i, true);
        }
        for (ui32 i = 0; i < OthersData.GetStats().GetColumnsCount(); ++i) {
            Addresses.emplace_back(OthersData.GetStats().GetColumnName(i), i, false);
        }
        std::sort(Addresses.begin(), Addresses.end());
        std::vector<ui32> remapColumns;
        remapColumns.resize(ColumnsData.GetStats().GetColumnsCount());
        std::vector<ui32> remapOthers;
        remapOthers.resize(OthersData.GetStats().GetColumnsCount());
        for (ui32 i = 0; i < Addresses.size(); ++i) {
            if (i) {
<<<<<<< HEAD
                AFL_VERIFY(Addresses[i].GetName() != Addresses[i - 1].GetName());
=======
                YDB_LOG_VERIFY_OR_THROW(Addresses[i].GetName() != Addresses[i - 1].GetName());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            }
            if (Addresses[i].GetIsColumn()) {
                remapColumns[Addresses[i].GetOriginalIndex()] = i;
            } else {
                remapOthers[Addresses[i].GetOriginalIndex()] = i;
            }
        }
        for (ui32 i = 0; i < ColumnsData.GetStats().GetColumnsCount(); ++i) {
            Iterators.emplace_back(ColumnsData.BuildIterator(i), ColumnsData.GetStats().GetValueType(i), remapColumns[i]);
        }
        Iterators.emplace_back(OthersData.BuildIterator(), remapOthers);
        for (auto&& i : Iterators) {
            SortedIterators.emplace_back(&i);
        }
        auto checkIterator = [](const TGeneralIterator* it) {
            return !it->IsValid();
        };
        SortedIterators.erase(std::remove_if(SortedIterators.begin(), SortedIterators.end(), checkIterator), SortedIterators.end());
        std::make_heap(SortedIterators.begin(), SortedIterators.end(), TIteratorsComparator());
    }

    template <class TStartRecordActor, class TKVActor, class TFinishRecordActor>
    void ReadRecord(const ui32 recordIndex, const TStartRecordActor& startRecordActor, const TKVActor& kvActor,
        const TFinishRecordActor& finishRecordActor) {
        while (SortedIterators.size()) {
            while (SortedIterators.size() && SortedIterators.front()->GetRecordIndex() < recordIndex) {
                std::pop_heap(SortedIterators.begin(), SortedIterators.end(), TIteratorsComparator());
                auto& itColumn = *SortedIterators.back();
                if (!itColumn.Next()) {
                    SortedIterators.pop_back();
                } else {
                    std::push_heap(SortedIterators.begin(), SortedIterators.end(), TIteratorsComparator());
                }
                continue;
            }
            startRecordActor(recordIndex);
            while (SortedIterators.size() && SortedIterators.front()->GetRecordIndex() == recordIndex) {
                std::pop_heap(SortedIterators.begin(), SortedIterators.end(), TIteratorsComparator());
                auto& itColumn = *SortedIterators.back();
                if (itColumn.HasValue()) {
                    kvActor(Addresses[itColumn.GetKeyIndex()].GetOriginalIndex(), itColumn, itColumn.IsColumnKey());
                }
                if (!itColumn.Next()) {
                    SortedIterators.pop_back();
                } else {
                    std::push_heap(SortedIterators.begin(), SortedIterators.end(), TIteratorsComparator());
                }
            }
            finishRecordActor();
            return;
        }
        startRecordActor(recordIndex);
        finishRecordActor();
    }
};

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
