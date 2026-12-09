#pragma once

#include <library/cpp/json/json_value.h>
#include <library/cpp/json/json_writer.h>
#include <util/generic/vector.h>

namespace NKikimr::NFormats {

// The tree uses integer indices for number tokens. Only Write() may render its nodes.
class TJsonNumberTokens {
public:
    bool Parse(TStringBuf body);
    void Write(NJson::TJsonWriter& writer, const NJson::TJsonValue& node) const;
    TString Serialize(const NJson::TJsonValue& node) const;
    const NJson::TJsonValue& Root() const { return Tree; }

private:
    NJson::TJsonValue Tree;
    TVector<TString> Tokens;
};

} // namespace NKikimr::NFormats
