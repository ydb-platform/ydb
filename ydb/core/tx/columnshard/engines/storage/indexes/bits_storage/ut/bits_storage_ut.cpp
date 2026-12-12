#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/array_power2.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/bitset.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/fix_string.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/random/fast.h>

#include <unordered_set>

namespace NKikimr::NOlap::NIndexes {

void CheckInsertedValues(const std::unordered_set<ui64>& inserted, ui32 size, const IBitsStorageViewer& storage) {
    for (ui64 i = 0; i < size; ++i) {
        if (inserted.contains(i)) {
            UNIT_ASSERT_C(storage.Get(i), TStringBuilder() << "value " << i << " must be set but is not");
        } else {
            UNIT_ASSERT_C(!storage.Get(i), TStringBuilder() << "value " << i << " must not be set but it is");
        }
    }
}

void TestSerializeRestoreArrayStorage(IBitsStorageConstructor& constructor) {
    constexpr ui32 size = 16384;

    TFastRng64 rng(100500);
    std::unordered_set<ui64> inserted;
    TArrayPower2BitsStorage storage(size);
    for (ui32 i = 0; i < size / 2; ++i) {
        auto item = rng.Uniform(size);
        storage(item);
        inserted.insert(item);
    }
    TString serialized = constructor.SerializeToString(storage);
    auto restoredConclusion = constructor.Restore(serialized);
    UNIT_ASSERT_C(restoredConclusion.IsSuccess(), restoredConclusion.GetErrorMessage());
    auto restored = restoredConclusion.DetachResult();

    CheckInsertedValues(inserted, size, *restored);
}

void TestSerializeRestoreDynBitMap(IBitsStorageConstructor& constructor) {
    constexpr ui32 size = 16384;

    TFastRng64 rng(100500);
    std::unordered_set<ui64> inserted;
    TDynBitMap bitmap;
    bitmap.Reserve(size);
    for (ui32 i = 0; i < size / 2; ++i) {
        auto item = rng.Uniform(size);
        bitmap.Set(item);
        inserted.insert(item);
    }
    TString serialized = constructor.SerializeToString(std::move(bitmap));
    auto restoredConclusion = constructor.Restore(serialized);
    UNIT_ASSERT_C(restoredConclusion.IsSuccess(), restoredConclusion.GetErrorMessage());
    auto restored = restoredConclusion.DetachResult();

    CheckInsertedValues(inserted, size, *restored);
}

void TestFoldArrayStorageToSingleWord(IBitsStorageConstructor& constructor) {
    constexpr ui32 targetSize = 64;
    const std::unordered_set<ui64> hashes = { 0, 65, 160, 193, 255 };

    for (const ui32 size : { 64u, 256u, 1u << 23 }) {
        for (const bool fill : { false, true }) {
            TArrayPower2BitsStorage storage(size);
            std::unordered_set<ui64> expected;
            if (fill) {
                for (const ui64 hash : hashes) {
                    storage(hash);
                    expected.insert(hash % targetSize);
                }
            }

            auto folded = storage.Fold(size / targetSize);
            UNIT_ASSERT_VALUES_EQUAL(folded.BitSize(), targetSize);
            for (ui32 bit = 0; bit < targetSize; ++bit) {
                UNIT_ASSERT_VALUES_EQUAL(folded.Get(bit), expected.contains(bit));
            }

            auto restoredConclusion = constructor.Restore(constructor.SerializeToString(folded));
            UNIT_ASSERT_C(restoredConclusion.IsSuccess(), restoredConclusion.GetErrorMessage());
            auto restored = restoredConclusion.DetachResult();
            UNIT_ASSERT_VALUES_EQUAL(restored->GetBitsCount(), targetSize);
            CheckInsertedValues(expected, targetSize, *restored);
        }
    }
}

Y_UNIT_TEST_SUITE(TBitsStorageTests) {
    Y_UNIT_TEST(TestFoldArrayStorageToSingleWordToFixString) {
        TFixStringBitsStorageConstructor constructor;
        TestFoldArrayStorageToSingleWord(constructor);
    }

    Y_UNIT_TEST(TestFoldArrayStorageToSingleWordToBitset) {
        TBitSetStorageConstructor constructor;
        TestFoldArrayStorageToSingleWord(constructor);
    }

    Y_UNIT_TEST(TestSerializeRestoreArrayStorageToFixString) {
        TFixStringBitsStorageConstructor constructor;
        TestSerializeRestoreArrayStorage(constructor);
    }

    Y_UNIT_TEST(TestSerializeRestoreArrayStorageToBitset) {
        TBitSetStorageConstructor constructor;
        TestSerializeRestoreArrayStorage(constructor);
    }

    Y_UNIT_TEST(TestSerializeRestoreDynBitMapToFixString) {
        TFixStringBitsStorageConstructor constructor;
        TestSerializeRestoreDynBitMap(constructor);
    }

    Y_UNIT_TEST(TestSerializeRestoreDynBitMapToBitset) {
        TBitSetStorageConstructor constructor;
        TestSerializeRestoreDynBitMap(constructor);
    }

    Y_UNIT_TEST(FoldToSingleWord) {
        constexpr ui32 WordBits = TArrayPower2BitsStorage::MinBitSize;
        TArrayPower2BitsStorage storage(2 * WordBits);
        storage(0);
        storage(WordBits);
        storage(WordBits + 1);

        auto folded = storage.Fold(2);
        UNIT_ASSERT_VALUES_EQUAL(folded.BitSize(), WordBits);
        UNIT_ASSERT_VALUES_EQUAL(folded.SerializeToString().size(), sizeof(ui64));
        UNIT_ASSERT(folded.Get(0));
        UNIT_ASSERT(folded.Get(1));
        UNIT_ASSERT_VALUES_EQUAL(folded.CountSetBits(), 2);
    }

    Y_UNIT_TEST(FoldFourWordsToSingleWord) {
        constexpr ui32 WordBits = TArrayPower2BitsStorage::MinBitSize;
        TArrayPower2BitsStorage storage(4 * WordBits);
        storage(0);
        storage(WordBits + 1);
        storage(2 * WordBits);
        storage(3 * WordBits + 2);

        auto folded = storage.Fold(4);
        UNIT_ASSERT_VALUES_EQUAL(folded.BitSize(), WordBits);
        UNIT_ASSERT(folded.Get(0));
        UNIT_ASSERT(folded.Get(1));
        UNIT_ASSERT(folded.Get(2));
        UNIT_ASSERT_VALUES_EQUAL(folded.CountSetBits(), 3);
    }

    Y_UNIT_TEST(FoldFourWordsToTwoWords) {
        constexpr ui32 WordBits = TArrayPower2BitsStorage::MinBitSize;
        TArrayPower2BitsStorage storage(4 * WordBits);
        storage(0);
        storage(WordBits + 1);
        storage(2 * WordBits + 2);
        storage(3 * WordBits + 3);

        auto folded = storage.Fold(2);
        UNIT_ASSERT_VALUES_EQUAL(folded.BitSize(), 2 * WordBits);
        UNIT_ASSERT(folded.Get(0));
        UNIT_ASSERT(folded.Get(WordBits + 1));
        UNIT_ASSERT(folded.Get(2));
        UNIT_ASSERT(folded.Get(WordBits + 3));
        UNIT_ASSERT_VALUES_EQUAL(folded.CountSetBits(), 4);
    }
}

}   // namespace NKikimr::NOlap::NIndexes
