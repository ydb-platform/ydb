#include "dq_hash_join_table.h"

namespace NKikimr::NMiniKQL::NJoinTable {

TAnyJoinKeys::TAnyJoinKeys(const NPackedTuple::TTupleLayout* layout)
    : Layout_(layout)
    , Keys_(TEqual{layout}, 64)
{}

TPackResult TAnyJoinKeys::Flatten(const NPackedTuple::TTupleLayout* layout, TArrayRef<TPackResult> pages) {
    // All pages of this build partition stay alive until the table input is complete.
    TAnyJoinKeys keys(layout);
    TPackResult result;
    for (const auto& page : pages) {
        for (TSingleTuple row : page) {
            if (keys.Insert(row, /*copyKey=*/false)) {
                result.AppendTuple(row, layout);
            }
        }
    }
    return result;
}

bool TAnyJoinKeys::InsertProbe(TSingleTuple row) {
    // Probe pages are released as we go, including during replay of a spilled partition.
    return Insert(row, /*copyKey=*/true);
}

bool TAnyJoinKeys::Insert(TSingleTuple row, bool copyKey) {
    // As in GraceJoin, rows with a non-matching NULL key are individually unmatched.
    // Do not put them in the set, where identical NULLs would form a long collision chain.
    if (!Layout_->KeysEqual(row.PackedData, row.OverflowBegin, row.PackedData, row.OverflowBegin)) {
        return true;
    }
    bool isNew;
    auto* slot = Keys_.Insert(row, NPackedTuple::Hash(row.PackedData), isNew);
    if (isNew) {
        if (copyKey) {
            WriteUnaligned<TSingleTuple>(Keys_.GetKeyPtr(slot), Layout_->CopyKey(row, Arena_));
        }
        Keys_.CheckGrow();
    }
    return isNew;
}

bool NeedToTrackUnusedRightTuples(EJoinKind kind) {
    switch (kind) {
        using enum NKikimr::NMiniKQL::EJoinKind;
        case Exclusion:
        case Full:
        case Right:
        case RightOnly:
        case RightSemi:
        return true;
        default:
        return false;
    }
}
bool NeedToTrackUnusedLeftTuples(EJoinKind kind) {
    switch (kind) {
        using enum NKikimr::NMiniKQL::EJoinKind;
        case Exclusion:
        case Full:
        case Left:
        case LeftOnly:
        return true;
        default:
        return false;
    }
}

}