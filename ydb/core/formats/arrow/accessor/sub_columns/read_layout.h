#pragma once

#include "payload.h"

namespace NKikimr::NArrow::NAccessor::NSubColumns::NV2 {

class TReadLayout {
private:
    std::shared_ptr<const TSubColumnsAccessorData> Metadata;
    std::vector<TPayloadRange> KeyRanges;
    std::optional<TPayloadRange> OthersRange;
    explicit TReadLayout(std::shared_ptr<const TSubColumnsAccessorData> metadata);

public:
    static TConclusion<TReadLayout> Build(std::shared_ptr<const TSubColumnsAccessorData> metadata, ui64 payloadSize);

    const TSubColumnsAccessorData::TPathNames& GetPathNames() const;
    const TPayloadRange& GetColumnReadRange(ui32 index) const;
    const std::optional<TPayloadRange>& GetOthersReadRange() const;
};

}
