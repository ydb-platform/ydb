#pragma once

#include "others_storage.h"

#include <ydb/core/formats/arrow/accessor/abstract/constructor.h>
#include <ydb/core/formats/arrow/accessor/common/chunk_data.h>

#include <ydb/library/conclusion/result.h>
#include <ydb/library/formats/arrow/protos/accessor.pb.h>

#include <util/generic/strbuf.h>
#include <util/system/types.h>

namespace NKikimr::NArrow::NAccessor {
class TSubColumnsArray;
}

namespace NKikimr::NArrow::NAccessor::NSubColumns {

class TSettings;

namespace NV2 {

TConclusion<TBlobWithAdditionalAccessorData> Serialize(const TSubColumnsArray& array, const TSettings& settings,
    const NKikimrArrowAccessorProto::TSubColumnsAccessor& proto, const std::vector<TString>& bodies);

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
    explicit TReadLayout(std::shared_ptr<const TSubColumnsAccessorData> metadata);

public:
    static TConclusion<TReadLayout> Build(std::shared_ptr<const TSubColumnsAccessorData> metadata, ui64 payloadSize);

    const TSubColumnsAccessorData::TPathNames& GetPathNames() const;
    const TPayloadRange& GetColumnReadRange(ui32 index) const;
    const std::optional<TPayloadRange>& GetOthersReadRange() const;
};

}

}
