#pragma once

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>

#include <optional>

namespace NKikimr::NFormats {

class TJsonParserWithRawValues: public NJson::TParserCallbacks {
public:
    using NJson::TParserCallbacks::TParserCallbacks;

    // Called after OnMapKey. Selected values go to OnString as JSON text
    // (including quotes for strings), except null which still goes to OnNull.
    virtual bool ShouldHandleAsRawValue(TStringBuf key) const = 0;
};

bool ReadJsonWithFullPrecision(TStringBuf body, NJson::TJsonCallbacks& parser);

bool ReadJsonWithRawValues(TStringBuf body, TJsonParserWithRawValues& parser);

std::optional<TString> CompactRawJsonString(TStringBuf json);

NJson::TJsonWriterConfig DefaultJsonWriterConfig();
NJson::TJsonReaderConfig DefaultJsonReaderConfig();

} // namespace NKikimr::NFormats
