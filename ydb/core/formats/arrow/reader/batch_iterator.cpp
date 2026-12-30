#include "batch_iterator.h"
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NMerger {

NJson::TJsonValue TBatchIterator::DebugJson() const {
    NJson::TJsonValue result;
    result["is_cp"] = IsControlPoint();
    result["key"] = KeyColumns.DebugJson();
    return result;
}

TConclusion<TSortableBatchPosition::TFoundPosition> TBatchIterator::SkipToLower(const TSortableBatchPosition& pos) try {
    const ui32 posStart = KeyColumns.GetPosition();
    auto result = KeyColumns.SkipToLower(pos);
    if (result.IsFail()) {
        return result;
    }
    const i32 delta = IsReverse() ? (posStart - KeyColumns.GetPosition()) : (KeyColumns.GetPosition() - posStart);
<<<<<<< HEAD
    AFL_VERIFY(delta >= 0);
    AFL_VERIFY(VersionColumns.InitPosition(KeyColumns.GetPosition()))("pos", KeyColumns.GetPosition())
        ("size", VersionColumns.GetRecordsCount())("key_size", KeyColumns.GetRecordsCount());
    if (FilterIterator && delta) {
        AFL_VERIFY(FilterIterator->Next(delta));
=======
    YDB_LOG_VERIFY_OR_THROW(delta >= 0);
    YDB_LOG_VERIFY_OR_THROW(VersionColumns.InitPosition(KeyColumns.GetPosition()),
        {"pos", KeyColumns.GetPosition()},
        {"size", VersionColumns.GetRecordsCount()},
        {"keySize", KeyColumns.GetRecordsCount()});
    if (FilterIterator && delta) {
        YDB_LOG_VERIFY_OR_THROW(FilterIterator->Next(delta));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
    return result;
} catch (const NConclusion::TVerifyFailedException& e) {
    return TConclusionStatus::Fail(e.what());
}

bool TBatchIterator::Next() {
    const bool result = KeyColumns.NextPosition(ReverseSortKff) && VersionColumns.NextPosition(ReverseSortKff);
    if (FilterIterator) {
        YDB_ABORT_UNLESS_OR_THROW(result == FilterIterator->Next(1));
    }
    return result;
}

bool TBatchIterator::operator<(const TBatchIterator& item) const {
    const std::partial_ordering result = KeyColumns.Compare(item.KeyColumns);
    if (result == std::partial_ordering::equivalent) {
        if (IsControlPoint() && item.IsControlPoint()) {
            return false;
        } else if (IsControlPoint()) {
            return false;
        } else if (item.IsControlPoint()) {
            return true;
        }
        //don't need inverse through we need maximal version at first (reverse analytic not included in VersionColumns)
        return VersionColumns.Compare(item.VersionColumns) == std::partial_ordering::less;
    } else {
        //inverse logic through we use max heap, but need minimal element if not reverse (reverse analytic included in KeyColumns)
        return result == std::partial_ordering::greater;
    }
}

}
