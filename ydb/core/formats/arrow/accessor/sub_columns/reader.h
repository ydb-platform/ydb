#pragma once

#include "others_storage.h"
#include "payload.h"

#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/core/formats/arrow/accessor/common/chunk_data.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

class TSettings;

namespace NV2 {

TConclusion<std::shared_ptr<IChunkedArray>> DeserializeColumnBody(
    const TString& body, const TSubColumnPayloadHeader& header, const TChunkConstructionData& externalInfo);

TConclusion<TOthersData> DeserializeOthersBody(const TStringBuf body, const TOthersPayloadHeader& header,
    const std::vector<std::shared_ptr<const TString>>& paths, const TChunkConstructionData& externalInfo);

TConclusion<std::shared_ptr<IChunkedArray>> Deserialize(const TString& data, const TChunkConstructionData& externalInfo,
    std::shared_ptr<const TSubColumnsAccessorData> metadata, const TSettings& settings);

}

}
