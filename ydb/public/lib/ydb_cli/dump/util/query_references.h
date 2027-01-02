#pragma once

#include "query_utils.h"

namespace NYdb::NDump::NQueryReferences {

// Indices into CteBindings keep each table's lexical scope valid after collection.
using TCteScope = std::optional<size_t>;

struct TCteBinding {
    TString Name;
    TCteScope Outer;
};

struct TTableReference {
    ui32 TokenIndex;
    TString Path;
    TCteScope VisibleCte;
};

struct TClusterReference {
    ui32 TokenIndex;
    TString Path;
};

enum class EPrefixScope {
    Global,
    Provider,
    Cluster,
};

struct TPrefixPragma {
    EPrefixScope Scope;
    ui32 ValueToken;
    TString Path;
    std::optional<ui32> RelativeNameToken;
};

struct TQueryReferences {
    TVector<TCteBinding> CteBindings;
    TVector<TTableReference> Tables;
    TVector<TClusterReference> Clusters;
    TVector<TPrefixPragma> Prefixes;
    bool HasComputedTable = false;
    bool HasComputedPrefix = false;
    bool UsesExternalCluster = false;

    bool IsVisibleCte(TCteScope scope, TStringBuf name) const;
};

struct TIdentifierReplacement {
    ui32 TokenIndex;
    // Keep the original spelling when only the qualifier changes.
    std::optional<TString> Path;
    bool QualifyWithDb = false;
};

struct TImplicitPrefix {
    EPrefixScope Scope;
    TString Path;
};

struct TReferenceReplacements {
    TVector<TIdentifierReplacement> Identifiers;
    TVector<TPrefixPragma> Prefixes;
    std::optional<TImplicitPrefix> ImplicitPrefix;
};

// Backup checks scopes and reports computed references without collecting paths for relocation.
std::optional<TQueryReferences> CollectReferences(
    const TQueryTokens& query, const google::protobuf::Message& root, bool collectPaths, TStringBuf objectDescription, NYql::TIssues& issues);

TReferenceReplacements RelocateReferences(const TQueryReferences& references, const TString& backupDatabase, TStringBuf backupRoot,
    const TString& restoreDatabase, TStringBuf restoreRoot, TStringBuf objectDescription, NYql::TIssues& issues);

// Returns the extra pragma for the caller to insert in the view or streaming query body.
TString ApplyReplacements(TQueryTokens& query, const TReferenceReplacements& replacements);

}   // namespace NYdb::NDump::NQueryReferences
