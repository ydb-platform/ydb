#include "read_layout.h"

#include <util/generic/hash_set.h>

#include <limits>

namespace NKikimr::NArrow::NAccessor::NSubColumns::NV2 {

TReadLayout::TReadLayout(std::shared_ptr<const TSubColumnsAccessorData> metadata)
    : Metadata(std::move(metadata))
{
}

const TSubColumnsAccessorData::TPathNames& TReadLayout::GetPathNames() const {
    return *Metadata->GetPathNames();
}

const TPayloadRange& TReadLayout::GetColumnReadRange(const ui32 index) const {
    YDB_LOG_ENSURE(index < KeyRanges.size());
    return KeyRanges[index];
}

const std::optional<TPayloadRange>& TReadLayout::GetOthersReadRange() const {
    return OthersRange;
}

std::optional<ui32> TReadLayout::FindColumnIndex(const TStringBuf name) const {
    const auto it = PathIndexes.find(std::string_view(name.data(), name.size()));
    return it != PathIndexes.end() && it->second < KeyRanges.size() ? std::optional<ui32>(it->second) : std::nullopt;
}

std::optional<ui32> TReadLayout::FindOtherIndex(const TStringBuf name) const {
    const auto it = PathIndexes.find(std::string_view(name.data(), name.size()));
    return it != PathIndexes.end() && it->second >= KeyRanges.size() ? std::optional<ui32>(it->second - KeyRanges.size()) : std::nullopt;
}

TConclusion<TReadLayout> TReadLayout::Build(std::shared_ptr<const TSubColumnsAccessorData> metadata, const ui64 payloadSize) {
    if (!metadata || !metadata->GetPathNames()) {
        return TConclusionStatus::Fail("SubColumns V2 path names must be loaded before planning reads");
    }
    const bool pending = metadata->IsDictionaryPending();
    const auto& proto = metadata->GetProto();
    if (proto.GetFormatVersion() != 1) {
        return TConclusionStatus::Fail("Unsupported SubColumns V2 metadata format version");
    }
    if (pending && proto.GetDictionaryId()) {
        return TConclusionStatus::Fail("SubColumns V2 pending metadata already has a dictionary ID");
    }
    if (payloadSize > std::numeric_limits<ui32>::max()) {
        return TConclusionStatus::Fail("SubColumns V2 chunk exceeds maximum blob range size");
    }
    TReadLayout result(std::move(metadata));
    const auto& paths = result.GetPathNames();
    const size_t pathsCount = paths.KeyPaths.size() + paths.OtherPaths.size();
    result.KeyRanges.reserve(paths.KeyPaths.size());
    THashSet<ui64> ids;
    ids.reserve(pathsCount);
    result.PathIndexes.reserve(pathsCount);
    auto addPath = [&](const ui64 id, const TString& name) {
        return (pending ? !id : proto.GetDictionaryId() && id && ids.emplace(id).second) &&
               result.PathIndexes.emplace(std::string_view(name.data(), name.size()), result.PathIndexes.size()).second;
    };
    ui64 offset = 0;
    for (ui32 i = 0; i < paths.KeyPaths.size(); ++i) {
        if (!addPath(proto.GetKeySubColumns(i).GetGlobalPathId(), *paths.KeyPaths[i])) {
            return TConclusionStatus::Fail("SubColumns V2 key paths have missing IDs or duplicate entries");
        }
        const ui32 size = proto.GetKeySubColumns(i).GetSize();
        if (size <= sizeof(ui32) || size > payloadSize - offset) {
            return TConclusionStatus::Fail("SubColumns V2 key payload size is invalid or exceeds chunk size");
        }
        result.KeyRanges.push_back({ static_cast<ui32>(offset), size });
        offset += size;
    }
    for (ui32 i = 0; i < paths.OtherPaths.size(); ++i) {
        if (!addPath(proto.GetOtherSubColumns(i).GetGlobalPathId(), *paths.OtherPaths[i])) {
            return TConclusionStatus::Fail("SubColumns V2 others paths have missing IDs or duplicate entries");
        }
    }
    if (!paths.OtherPaths.empty() || (!pathsCount && payloadSize)) {
        const ui32 othersSize = payloadSize - offset;
        if (othersSize <= sizeof(ui32)) {
            return TConclusionStatus::Fail("SubColumns V2 others payload is missing or truncated");
        }
        result.OthersRange = TPayloadRange{ static_cast<ui32>(offset), othersSize };
    } else if (offset != payloadSize) {
        return TConclusionStatus::Fail("SubColumns V2 chunk has trailing bytes without others paths");
    }
    return result;
}

}
