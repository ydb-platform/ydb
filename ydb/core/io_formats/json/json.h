#pragma once

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>

namespace NKikimr::NFormats {

bool ReadJsonWithFullPrecision(TStringBuf body, NJson::TJsonCallbacks& parser);

NJson::TJsonWriterConfig DefaultJsonWriterConfig();
NJson::TJsonReaderConfig DefaultJsonReaderConfig();

} // namespace NKikimr::NFormats
