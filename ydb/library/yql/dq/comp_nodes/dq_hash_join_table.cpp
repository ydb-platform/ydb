#include "dq_hash_join_table.h"

namespace NKikimr::NMiniKQL::NJoinTable {

TPackResult FlattenAny(const NPackedTuple::TTupleLayout* layout, TMKQLVector<TPackResult> pages) {
    TPackResult rows = layout->Flatten(pages);
    pages.clear();
    // The table finds the last inserted row of a key first, so the rows go in backwards.
    const size_t width = layout->TotalRowSize;
    for (i64 front = 0, back = rows.NTuples - 1; front < back; ++front, --back) {
        std::swap_ranges(rows.PackedTuples.begin() + front * width, rows.PackedTuples.begin() + (front + 1) * width,
                         rows.PackedTuples.begin() + back * width);
    }
    TNeumannJoinTable table(layout, /*trackUsed=*/true);
    table.BuildWith(std::move(rows));
    const i64 nRows = table.BuildData().NTuples;
    i64 kept = 0;
    for (i64 index = 0; index < nRows; ++index) {
        TSingleTuple row = table.Row(index);
        const bool matched = table.LookupAny(row, [&](TSingleTuple first) {
            kept += !table.IsUsed(first);
            table.MarkUsed(first);
            return true;
        });
        // Keys that never match, such as NULL keys, are kept as is.
        if (!matched) {
            ++kept;
            table.MarkUsed(row);
        }
    }
    TPackResult result;
    result.PackedTuples.reserve(kept * width);
    size_t resumeIndex = 0;
    table.ForEachWhereUsed(/*used=*/true, resumeIndex, [&](TSingleTuple row) { result.AppendTuple(row, layout); },
                           [] { return false; });
    return result;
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