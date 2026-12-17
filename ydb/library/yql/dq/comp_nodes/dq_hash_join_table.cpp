#include "dq_hash_join_table.h"
#include "dq_rh_hash.h"

namespace NKikimr::NMiniKQL::NJoinTable {

TPackResult FlattenAny(const NPackedTuple::TTupleLayout* layout, TArrayRef<TPackResult> pages) {
    struct TEqual {
        const NPackedTuple::TTupleLayout* Layout;
        bool operator()(TSingleTuple lhs, TSingleTuple rhs) const {
            return Layout->KeysEqual(lhs.PackedData, lhs.OverflowBegin, rhs.PackedData, rhs.OverflowBegin);
        }
    };
    TDqRobinHoodHashSet<TSingleTuple, TEqual, TMKQLAllocator<char, EMemorySubPool::Temporary>> keys(TEqual{layout}, 64);
    TPackResult result;
    for (const auto& page : pages) {
        for (TSingleTuple row : page) {
            // Identical NULL keys would only make a long collision chain in the set.
            if (layout->KeysEqual(row.PackedData, row.OverflowBegin, row.PackedData, row.OverflowBegin)) {
                bool isNew;
                keys.Insert(row, NPackedTuple::Hash(row.PackedData), isNew);
                if (!isNew) {
                    continue;
                }
                keys.CheckGrow();
            }
            result.AppendTuple(row, layout);
        }
    }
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