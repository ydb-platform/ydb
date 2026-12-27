#pragma once

#include <ydb/library/conclusion/result.h>
#include <ydb/library/formats/arrow/protos/accessor.pb.h>

#include <util/generic/string.h>
#include <util/system/types.h>

#include <memory>
#include <optional>
#include <vector>

#include <library/cpp/json/writer/json_value.h>

namespace NKikimr::NArrow::NAccessor {

struct TDictionaryRequest {
    std::vector<TString> Values;
};

struct IAdditionalAccessorData {
    virtual ~IAdditionalAccessorData() = default;
    // The proto to persist alongside the column, or nullopt when there is nothing to store.
    virtual std::optional<NKikimrArrowAccessorProto::TAdditionalAccessorData> SerializeToProto() const = 0;

    virtual std::optional<TDictionaryRequest> GetDictionaryRequest() const;
    virtual TConclusion<std::shared_ptr<IAdditionalAccessorData>> BindDictionary(ui64 dictionaryId, const std::vector<ui64>& entityIds) const;

    virtual NJson::TJsonValue DebugJson() const {
        return NJson::TJsonValue(NJson::JSON_MAP);
    }
};

// Default "no extra metadata" implementation: carries nothing and serializes nothing.
// Used by accessors whose blob is self-describing.
struct TEmptyAdditionalData : IAdditionalAccessorData {
    std::optional<NKikimrArrowAccessorProto::TAdditionalAccessorData> SerializeToProto() const override {
        return std::nullopt;
    }
};

// Extra metadata for a DICTIONARY-encoded column: the split of its blob into the dictionary blob
// and the positions blob (see NDictionary), which is not recoverable from the blob itself.
struct TDictionaryAccessorData : IAdditionalAccessorData {
    ui32 DictionaryBlobSize = 0;
    ui32 PositionsBlobSize = 0;

    TDictionaryAccessorData() = default;
    TDictionaryAccessorData(ui32 dictionaryBlobSize, ui32 positionsBlobSize)
        : DictionaryBlobSize(dictionaryBlobSize)
        , PositionsBlobSize(positionsBlobSize) {
    }

    std::optional<NKikimrArrowAccessorProto::TAdditionalAccessorData> SerializeToProto() const override;
    NJson::TJsonValue DebugJson() const override;
};

class TSubColumnsAccessorData: public IAdditionalAccessorData {
public:
    struct TPathNames {
        std::vector<std::shared_ptr<const TString>> KeyPaths;
        std::vector<std::shared_ptr<const TString>> OtherPaths;
    };

private:
    const NKikimrArrowAccessorProto::TSubColumnsAccessorData Proto;
    const std::optional<TPathNames> PathNames;
    const bool DictionaryPending;

public:
    explicit TSubColumnsAccessorData(NKikimrArrowAccessorProto::TSubColumnsAccessorData proto,
        std::optional<TPathNames> pathNames = std::nullopt, bool dictionaryPending = false);

    const NKikimrArrowAccessorProto::TSubColumnsAccessorData& GetProto() const;
    const std::optional<TPathNames>& GetPathNames() const;
    std::shared_ptr<TSubColumnsAccessorData> WithPathNames(TPathNames pathNames) const;
    std::vector<TString> GetPaths() const;

    bool IsDictionaryPending() const;

    std::optional<TDictionaryRequest> GetDictionaryRequest() const override;
    TConclusion<std::shared_ptr<IAdditionalAccessorData>> BindDictionary(ui64 dictionaryId, const std::vector<ui64>& entityIds) const override;
    std::optional<NKikimrArrowAccessorProto::TAdditionalAccessorData> SerializeToProto() const override;
    NJson::TJsonValue DebugJson() const override;
};

std::shared_ptr<IAdditionalAccessorData> BuildAdditionalAccessorData(const NKikimrArrowAccessorProto::TAdditionalAccessorData& proto);

struct TBlobWithAdditionalAccessorData {
    TString Blob;
    std::shared_ptr<IAdditionalAccessorData> Meta;
};

}
