#pragma once

#include "others_storage.h"

#include <ydb/core/formats/arrow/accessor/abstract/constructor.h>
#include <ydb/core/formats/arrow/accessor/common/chunk_data.h>

#include <ydb/library/conclusion/result.h>
#include <ydb/library/formats/arrow/protos/accessor.pb.h>

#include <library/cpp/containers/absl/flat_hash_map.h>
#include <util/generic/strbuf.h>
#include <util/system/types.h>

namespace NKikimr::NArrow::NAccessor {
class TSubColumnsArray;
}

namespace NKikimr::NArrow::NAccessor::NSubColumns {

class TSettings;

TConclusion<TBlobWithAdditionalAccessorData> Serialize(
    const TSubColumnsArray& array, const TChunkConstructionData& externalInfo, const TSettings& settings);

namespace NV2 {

struct TPayloadRange {
    ui32 Offset = 0;
    ui32 Size = 0;
};

struct TSubColumnPayloadHeader {
    NKikimrArrowAccessorProto::TSubColumnPayloadHeader Proto;
    TPayloadRange BodyRange;
    TConstructorContainer Constructor;
    std::shared_ptr<IAdditionalAccessorData> AdditionalData;

    static TConclusion<TSubColumnPayloadHeader> ReadHeader(TStringBuf prefix, ui32 payloadSize, ui32 recordsCount);
};

struct TOthersPayloadHeader {
    NKikimrArrowAccessorProto::TOthersPayloadHeader Proto;
    TPayloadRange BodyRange;

    static TConclusion<TOthersPayloadHeader> ReadHeader(TStringBuf prefix, ui32 payloadSize, ui32 recordsCount, ui32 pathsCount);
};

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

TConclusion<std::shared_ptr<IChunkedArray>> Deserialize(const TString& data, const TChunkConstructionData& externalInfo,
    std::shared_ptr<const TSubColumnsAccessorData> metadata, const TSettings& settings);

}

}
