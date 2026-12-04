#pragma once

#include <ydb/core/persqueue/public/partition_key_range/partition_key_range.h>

#include <util/generic/array_ref.h>
#include <util/generic/ptr.h>
#include <util/generic/string.h>

#include <optional>

namespace NKikimr::NPQ {

class TKeyRangePartitionKey {
public:
    TKeyRangePartitionKey() = default;

    static std::optional<TKeyRangePartitionKey> Parse(const TString& key, TConstArrayRef<NScheme::TTypeInfo> keyTypes);

    TConstArrayRef<TCell> GetCells() const;
    TString GetBuffer() const;
    bool IsInside(const TPartitionKeyRange& range) const;
    bool IsStrictlyInside(const TPartitionKeyRange& range) const;

    friend bool operator<(const TKeyRangePartitionKey& lhs, const TKeyRangePartitionKey& rhs) {
        return lhs.Compare(rhs.GetCells()) < 0;
    }

    friend bool operator==(const TKeyRangePartitionKey& lhs, const TKeyRangePartitionKey& rhs) {
        return lhs.Compare(rhs.GetCells()) == 0;
    }

private:
    struct TData : public TSimpleRefCount<TData> {
        TSerializedCellVec Key;
        TConstArrayRef<NScheme::TTypeInfo> KeyTypes;
    };

    explicit TKeyRangePartitionKey(TIntrusiveConstPtr<TData> data);

    int Compare(TConstArrayRef<TCell> bound) const;

    TIntrusiveConstPtr<TData> Data;
};

}
