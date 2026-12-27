#pragma once

#include "payload.h"

#include <library/cpp/containers/absl/flat_hash_map.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns::NV2 {

class TReadLayout {
private:
    std::shared_ptr<const TSubColumnsAccessorData> Metadata;
    std::vector<TPayloadRange> KeyRanges;
    std::optional<TPayloadRange> OthersRange;
    absl::flat_hash_map<std::string_view, ui32> PathIndexes;
    explicit TReadLayout(std::shared_ptr<const TSubColumnsAccessorData> metadata);

public:
    static TConclusion<TReadLayout> Build(std::shared_ptr<const TSubColumnsAccessorData> metadata, ui64 payloadSize);

    const TSubColumnsAccessorData::TPathNames& GetPathNames() const;
    const TPayloadRange& GetColumnReadRange(ui32 index) const;
    const std::optional<TPayloadRange>& GetOthersReadRange() const;
    std::optional<ui32> FindColumnIndex(TStringBuf name) const;
    std::optional<ui32> FindOtherIndex(TStringBuf name) const;
};

}
