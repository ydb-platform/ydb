#pragma once

#include "json_value_path.h"
#include "payload.h"

#include <library/cpp/containers/absl/flat_hash_map.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns::NV2 {

class TReadLayout {
public:
    struct TPathAddress {
        ui32 Index;
        bool IsColumn;

        bool operator==(const TPathAddress&) const = default;
    };

    struct TResolvedPath {
        TPathAddress Address;
        TString RemainingPath;
    };

private:
    std::shared_ptr<const TSubColumnsAccessorData> Metadata;
    std::vector<TPayloadRange> KeyRanges;
    std::optional<TPayloadRange> OthersRange;
    absl::flat_hash_map<std::string_view, ui32> PathIndexes;

    explicit TReadLayout(std::shared_ptr<const TSubColumnsAccessorData> metadata)
        : Metadata(std::move(metadata))
    {
    }

    TPathAddress GetAddress(const ui32 index) const {
        if (index < KeyRanges.size()) {
            return { index, true };
        }
        return { static_cast<ui32>(index - KeyRanges.size()), false };
    }

public:
    static TConclusion<TReadLayout> Build(std::shared_ptr<const TSubColumnsAccessorData> metadata, ui64 payloadSize);

    const TSubColumnsAccessorData::TPathNames& GetPathNames() const {
        return *Metadata->GetPathNames();
    }

    const TPayloadRange& GetColumnReadRange(const ui32 index) const {
        YDB_LOG_VERIFY_OR_THROW(index < KeyRanges.size());
        return KeyRanges[index];
    }

    const std::optional<TPayloadRange>& GetOthersReadRange() const {
        return OthersRange;
    }

    template <class TPathPredicate>
    std::optional<TResolvedPath> ResolvePath(const TParsedJsonPath& path, const TPathPredicate& isPathAvailable) const {
        auto match = ResolveSubColumnPath(path, [&](const std::string_view name) -> std::optional<ui32> {
            const auto it = PathIndexes.find(name);
            if (it == PathIndexes.end() || !isPathAvailable(GetAddress(it->second))) {
                return std::nullopt;
            }
            return it->second;
        });
        if (!match) {
            return std::nullopt;
        }
        return TResolvedPath{ GetAddress(match->ColumnIndex), std::move(match->RemainingPath) };
    }

    std::optional<TResolvedPath> ResolvePath(const TParsedJsonPath& path) const {
        return ResolvePath(path, [](const TPathAddress&) {
            return true;
        });
    }

    TConclusion<std::optional<TResolvedPath>> ResolvePath(TJsonPathBuf path) const;
};

}
