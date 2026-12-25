#include "find_yt_type.h"

#include "constants.h"

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/result.h>
#include <contrib/libs/apache/arrow_next/cpp/src/arrow/type.h>

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/util/key_value_metadata.h>

namespace NYT::NArrow {

////////////////////////////////////////////////////////////////////////////////

std::optional<std::string> FindYTTypeInMetadata(const std::shared_ptr<arrow20::Field>& schemaField)
{
    auto columnMetadata = schemaField->metadata();
    if (!columnMetadata) {
        return std::nullopt;
    }
    auto valueResult = columnMetadata->Get(YTTypeMetadataKey);
    if (valueResult.ok()) {
        return *valueResult;
    }
    return std::nullopt;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NArrow
