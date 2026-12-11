#pragma once

#include <library/cpp/json/json_value.h>
#include <library/cpp/json/json_writer.h>
#include <util/generic/vector.h>

namespace NKikimr::NFormats {

// Within a Json column, integer nodes index spans in the original input.
class TJsonNumberTokens {
public:
    static void WriteDocument(NJson::TJsonWriter& writer, TStringBuf body);

    i64 Add(size_t offset, size_t length);
    i64 AddEndingAt(TStringBuf body, size_t end);
    TString Serialize(const NJson::TJsonValue& node, TStringBuf body) const;

private:
    void Write(NJson::TJsonWriter& writer, const NJson::TJsonValue& node, TStringBuf body) const;

    struct TSpan {
        size_t Offset;
        size_t Length;
    };
    TVector<TSpan> Tokens;
};

TString CompactJsonPreservingNumbers(TStringBuf body);

} // namespace NKikimr::NFormats
