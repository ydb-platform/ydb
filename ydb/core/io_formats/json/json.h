#pragma once

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>

namespace NJson {
    struct TStringBufStreamWrapper;
}

namespace NKikimr::NFormats {

inline constexpr TStringBuf InteroperableJsonFormat = "INTEROPERABLE_JSON";

bool ReadJsonWithFullPrecision(NJson::TStringBufStreamWrapper& input, NJson::TJsonCallbacks& parser);

bool ReadJsonWithFullPrecision(TStringBuf body, NJson::TJsonCallbacks& parser);

NJson::TJsonWriterConfig DefaultJsonWriterConfig();
NJson::TJsonReaderConfig DefaultJsonReaderConfig();

} // namespace NKikimr::NFormats
