#pragma once

#include <library/cpp/yson/node/node.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NYql {

struct TProjectSettings {
    struct TFile {
        TString Name;
        TString Content;
    };
    struct TPragma {
        TString Name;           // e.g. "yt.StaticPool"
        TVector<TString> Value; // multi-value
    };

    TVector<TPragma> Pragmas;
    TString DefaultCluster;
    NYT::TNode Attributes = NYT::TNode::CreateMap();
    TVector<TFile> Files;

    void ValidateFiles() const;

    void AddPragma(TString name, TVector<TString> values);

    void AddPragma(TString name, TString value);

    // Returns the first pragma with the given name or nullptr when not found.
    const TPragma* FindPragma(TStringBuf name) const;
};

} // namespace NYql
