#include "layout_converter_common.h"
#include "tuple.h"

#include <yql/essentials/minikql/mkql_type_helper.h>

namespace NKikimr::NMiniKQL {

EHashJoinColumnLayout GetHashJoinColumnLayout(TType* type) {
    using ELayout = EHashJoinColumnLayout;
    type = SkipTaggedType(type);
    if (type->IsOptional()) {
        return GetHashJoinColumnLayout(static_cast<TOptionalType*>(type)->GetItemType());
    }
    if (type->IsData() || type->IsResource() || IsSingularType(type)) {
        return ELayout::Direct;
    }
    if (type->IsTuple()) {
        for (auto* field : static_cast<TTupleType*>(type)->GetElements()) {
            if (GetHashJoinColumnLayout(field) == ELayout::Serialized) {
                return ELayout::Serialized;
            }
        }
        return ELayout::Composite;
    }
    if (type->IsStruct()) {
        auto* st = static_cast<TStructType*>(type);
        for (ui32 i = 0; i < st->GetMembersCount(); ++i) {
            if (GetHashJoinColumnLayout(st->GetMemberType(i)) == ELayout::Serialized) {
                return ELayout::Serialized;
            }
        }
        return ELayout::Composite;
    }
    return ELayout::Serialized;
}

i64 TPackResult::AllocatedBytes() const {
    return PackedTuples.size() + Overflow.size();
}

void TPackResult::AppendTuple(TSingleTuple tuple, const NPackedTuple::TTupleLayout* layout) {
    layout->TupleDeepCopy(tuple.PackedData, tuple.OverflowBegin, PackedTuples, Overflow);
    NTuples++;
}

} // namespace NKikimr::NMiniKQL
