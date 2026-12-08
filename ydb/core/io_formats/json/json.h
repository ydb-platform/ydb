#pragma once

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>

namespace NKikimr::NFormats {

bool ReadJsonWithFullPrecision(TStringBuf body, NJson::TJsonCallbacks& parser);

NJson::TJsonWriterConfig DefaultJsonWriterConfig();
NJson::TJsonReaderConfig DefaultJsonReaderConfig();
TString WriteChangeRecordJson(const NJson::TJsonValue& value, const NJson::TJsonWriterConfig& config);

} // namespace NKikimr::NFormats
