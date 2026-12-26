#pragma once

#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/core/formats/arrow/accessor/common/chunk_data.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

class TSettings;

namespace NV2 {

TConclusion<std::shared_ptr<IChunkedArray>> Deserialize(
    const TString& data, const TChunkConstructionData& externalInfo, std::shared_ptr<const TSubColumnsAccessorData> metadata,
    const TSettings& settings);

}

}
