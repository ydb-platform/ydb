#include "array_power2.h"

#include <util/stream/output.h>
#include <util/stream/str.h>
#include <util/ysaveload.h>

#include <cmath>

namespace NKikimr::NOlap::NIndexes {

TString TArrayPower2BitsStorage::SerializeDynBitMapCompatible() const {
    // TBitSetStorage requires serialization format of TDynBitMap, so reproduce it here
    TString result;
    result.reserve(DataSize * sizeof(ui64) + 2 * sizeof(ui64));
    TStringOutput out(result);

    ::Save(&out, ui8(sizeof(ui64)));
    ::Save(&out, ui64(BitSize()));
    ::SavePodArray(&out, Data.get(), DataSize);
    return result;
}

TArrayPower2BitsStorage TArrayPower2BitsStorage::Fold(const ui32 times) const {
    Y_ABORT_UNLESS(std::has_single_bit(times));
    Y_ABORT_UNLESS(times <= DataSize);
    auto newDataSize = DataSize / times;
    std::unique_ptr<ui64[]> newData(new ui64[newDataSize]);
    std::copy_n(Data.get(), newDataSize, newData.get());
    for (ui32 i = 1; i < times; ++i) {
        const ui32 start = newDataSize * i;
        for (ui32 j = 0; j < newDataSize; ++j) {
            newData[j] |= Data[start + j];
        }
    }

    return TArrayPower2BitsStorage(newDataSize, std::move(newData));
}

double TArrayPower2BitsStorage::EstimateFalsePositiveProbability(const ui32 hashesCount) const {
    // assumes all hash functions are independent
    return std::pow(static_cast<double>(CountSetBits()) / BitSize(), hashesCount);
}

TArrayPower2BitsStorage TrimBloomBitsStorageForFalsePositiveProbability(
    TArrayPower2BitsStorage storage, const ui64 requestedBits, const ui32 hashesCount, const double falsePositiveProbability) {
    if (storage.EstimateFalsePositiveProbability(hashesCount) > falsePositiveProbability) {
        return storage;
    }

    const ui32 maxBits = storage.BitSize();
    for (ui64 targetBits = std::bit_ceil(requestedBits); targetBits < maxBits; targetBits *= 2) {
        auto candidate = storage.Fold(static_cast<ui32>(maxBits / targetBits));
        if (candidate.EstimateFalsePositiveProbability(hashesCount) <= falsePositiveProbability) {
            return candidate;
        }
    }

    return storage;
}

}   // namespace NKikimr::NOlap::NIndexes
