#pragma once

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/type_fwd.h>

#include <memory>
#include <optional>
#include <string>

namespace NYT::NArrow {

////////////////////////////////////////////////////////////////////////////////

std::optional<std::string> FindYTTypeInMetadata(const std::shared_ptr<arrow20::Field>& schemaField);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NArrow
