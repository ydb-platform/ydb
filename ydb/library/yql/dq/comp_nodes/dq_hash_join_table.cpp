#include "dq_hash_join_table.h"

namespace NKikimr::NMiniKQL::NJoinTable {

TAnyJoinKeys::TAnyJoinKeys(const NPackedTuple::TTupleLayout* layout, bool copyKeys)
    : Layout_(layout)
    , KeyLayout_(copyKeys ? NPackedTuple::TTupleLayout::Create(layout->KeyColumns) : nullptr)
    , Keys_(TEqual{layout}, 64)
{}

TPackResult TAnyJoinKeys::Flatten(const NPackedTuple::TTupleLayout* layout, TArrayRef<TPackResult> pages) {
    // All pages of this build partition stay alive until the table input is complete.
    TAnyJoinKeys keys(layout, /*copyKeys=*/false);
    TPackResult result;
    for (const auto& page : pages) {
        for (TSingleTuple row : page) {
            if (keys.Insert(row)) {
                result.AppendTuple(row, layout);
            }
        }
    }
    return result;
}

bool TAnyJoinKeys::Insert(TSingleTuple row) {
    // As in GraceJoin, rows with a non-matching NULL key are individually unmatched.
    // Do not put them in the set, where identical NULLs would form a long collision chain.
    if (!Layout_->KeysEqual(row.PackedData, row.OverflowBegin, row.PackedData, row.OverflowBegin)) {
        return true;
    }
    bool isNew;
    auto* slot = Keys_.Insert(row, NPackedTuple::Hash(row.PackedData), isNew);
    if (isNew) {
        if (KeyLayout_) {
            // Probe pages are transient. The key columns and their validity bits form a row prefix.
            const size_t width = KeyLayout_->TotalRowSize;
            const size_t size = width + KeyLayout_->GetTupleVarSize(row.PackedData);
            auto* key = static_cast<ui8*>(Arena_.Alloc(size, EMemorySubPool::Temporary));
            ui64 overflowSize = 0;
            KeyLayout_->TupleDeepCopy(row.PackedData, row.OverflowBegin, key, key + width, overflowSize);
            WriteUnaligned<TSingleTuple>(Keys_.GetKeyPtr(slot), {key, key + width});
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