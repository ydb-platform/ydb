#pragma once

#include <ydb/core/persqueue/public/partition_key_range/partition_key_range.h>

#include <util/generic/array_ref.h>
#include <util/generic/string.h>

#include <optional>

namespace NKikimr::NPQ {

struct TKeyRangePartitionKey {
    TSerializedCellVec Key;
    TConstArrayRef<NScheme::TTypeInfo> KeyTypes;

    static std::optional<TKeyRangePartitionKey> Parse(const TString& key, TConstArrayRef<NScheme::TTypeInfo> keyTypes);

    int Compare(const TSerializedCellVec& bound) const;
    bool IsInside(const TPartitionKeyRange& range) const;
    bool IsStrictlyInside(const TPartitionKeyRange& range) const;

    friend bool operator<(const TKeyRangePartitionKey& lhs, const TKeyRangePartitionKey& rhs) {
        return lhs.Compare(rhs.Key) < 0;
    }

    friend bool operator==(const TKeyRangePartitionKey& lhs, const TKeyRangePartitionKey& rhs) {
        return lhs.Compare(rhs.Key) == 0;
    }
};

}
