#pragma once

#include <ydb/library/yql/dq/comp_nodes/hash_join_utils/tuple.h>

#include <util/string/printf.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>

#include <concepts>
#include <limits>
#include <memory>
#include <ranges>

namespace NKikimr::NMiniKQL {

enum class EHashJoinColumnLayout {
    Direct,
    Composite,
    Serialized,
};

EHashJoinColumnLayout GetHashJoinColumnLayout(TType* type);

// Common types used by both IBlockLayoutConverter and IScalarLayoutConverter
struct TPackResult {
    std::vector<ui8, TMKQLAllocator<ui8>> PackedTuples;
    std::vector<ui8, TMKQLAllocator<ui8>> Overflow;
    i64 NTuples{ 0 };
    i64 AllocatedBytes() const;
    TPackResult() = default;
    ~TPackResult() = default;

    TPackResult(TPackResult&& other)
        : PackedTuples(std::move(other.PackedTuples))
        , Overflow(std::move(other.Overflow))
        , NTuples(other.NTuples)
    {
        other.NTuples = 0;
    }

    TPackResult& operator=(TPackResult&& other) {
        PackedTuples = std::move(other.PackedTuples);
        Overflow = std::move(other.Overflow);
        NTuples = other.NTuples;
        other.NTuples = 0;
        return *this;
    }

    TPackResult(const TPackResult& other) = delete;
    TPackResult& operator=(const TPackResult& other) = delete;

    bool Empty() const {
        bool allFieldEmpty = NTuples == 0 && PackedTuples.empty();
        bool haveOneFieldEmpty = NTuples == 0 || PackedTuples.empty();
        MKQL_ENSURE(allFieldEmpty == haveOneFieldEmpty, "inconsistent state");
        if (allFieldEmpty) {
            MKQL_ENSURE(Overflow.empty(), "sanity check");
        }
        return allFieldEmpty;
    }
    struct Iterator{
        using difference_type = std::ptrdiff_t;
        using element_type = const TSingleTuple;
        using pointer = element_type *;
        using reference = element_type &;
    private:
        const TPackResult* base;
        i32 index;
        i32 Width() const {
            return base->PackedTuples.size() / base->NTuples;
        }
    public:
        Iterator() { MKQL_ENSURE(false,"Not implemented"); }
        Iterator(const TPackResult& pack, i32 idx) : base(&pack), index(idx) {}
        element_type operator*() const { return {.PackedData = base->PackedTuples.data() + Width()*index, .OverflowBegin = base->Overflow.data()}; }
        auto &operator++() { index++; return *this; }
        auto operator++(int) { auto tmp = *this; ++(*this); return tmp; }
        auto begin() {return Iterator(*base, 0);}
        auto end() {return Iterator(*base, base->NTuples);}
        bool operator==(const Iterator& other) const = default;
    };

    auto begin() const {return Iterator(*this, 0);}
    auto end() const {return Iterator(*this, this->NTuples);}


    void Clear() {
        *this = TPackResult{};
        MKQL_ENSURE(Empty(), "sanity check");
    }

    void Reset() {
        PackedTuples.clear();
        Overflow.clear();
        NTuples = 0;
    }

    void AppendTuple(TSingleTuple tuple, const NPackedTuple::TTupleLayout* layout);
};

using TPackedTuple = std::vector<ui8, TMKQLAllocator<ui8>>;
using TOverflow = std::vector<ui8, TMKQLAllocator<ui8>>;

template <typename TExtractor>
THolder<NPackedTuple::TTupleLayout> MakePackedTupleLayout(
    const TVector<std::unique_ptr<TExtractor>>& extractors, const TVector<NPackedTuple::EColumnRole>& roles,
    std::vector<TExtractor*>& inner, TVector<TVector<ui32>>& mapping)
{
    Y_ENSURE(roles.size() == extractors.size());
    TVector<NPackedTuple::TColumnDesc> columns;
    for (size_t i = 0; i < extractors.size(); ++i) {
        extractors[i]->AppendInnerExtractors(inner);
        while (columns.size() < inner.size()) {
            auto* field = inner[columns.size()];
            mapping[i].push_back(columns.size());
            auto& column = columns.emplace_back();
            column.Role = field->GetColumnRole(roles[i]);
            column.DataSize = field->GetElementSize();
            column.SizeType = field->GetElementSizeType();
            column.FloatingPoint = field->IsFloatingPoint();
        }
    }
    return NPackedTuple::TTupleLayout::Create(columns);
}

template <typename TKeyColumns>
TVector<NPackedTuple::EColumnRole> MakeColumnRoles(size_t width, const TKeyColumns& keyColumns) {
    TVector<NPackedTuple::EColumnRole> roles(width, NPackedTuple::EColumnRole::Payload);
    for (auto column : keyColumns) {
        roles[column] = NPackedTuple::EColumnRole::Key;
    }
    return roles;
}

// Concatenates pages in order into one page.
template <std::ranges::forward_range TPages>
    requires std::same_as<std::ranges::range_value_t<TPages>, TPackResult>
TPackResult Flatten(const NPackedTuple::TTupleLayout& layout, const TPages& pages) {
    TPackResult flattened;
    i64 totalTuplesSize = 0;
    i64 totalOverflowSize = 0;
    for (const TPackResult& page : pages) {
        flattened.NTuples += page.NTuples;
        totalTuplesSize += std::ssize(page.PackedTuples);
        totalOverflowSize += std::ssize(page.Overflow);
    }
    flattened.PackedTuples.reserve(totalTuplesSize);
    flattened.Overflow.reserve(totalOverflowSize);

    const ui32 tupleSize = layout.TotalRowSize;
    for (const TPackResult& page : pages) {
        MKQL_ENSURE(flattened.PackedTuples.size() / tupleSize <= std::numeric_limits<ui32>::max(),
                    "dstCount exceeds ui32 range");
        MKQL_ENSURE(page.PackedTuples.size() / tupleSize <= std::numeric_limits<ui32>::max(),
                    "srcCount exceeds ui32 range");
        MKQL_ENSURE(page.Overflow.size() <= std::numeric_limits<ui32>::max(),
                    "srcOverflowSize exceeds ui32 range");
        layout.Concat(flattened.PackedTuples, flattened.Overflow, flattened.PackedTuples.size() / tupleSize,
                      page.PackedTuples.data(), page.Overflow.data(), page.PackedTuples.size() / tupleSize,
                      page.Overflow.size());
    }
    return flattened;
}

}   // namespace NKikimr::NMiniKQL
