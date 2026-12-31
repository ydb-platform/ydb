#pragma once

#include <util/generic/fwd.h>
#include <util/generic/function_ref.h>

#include <optional>

namespace NKikimrScheme {
class TEvDescribeSchemeResult;
}

namespace NYql {
class TIssues;
}

namespace NKikimr::NSchemeShard::NSqlBackup {

// Returns the secret path to use when restoring a schema object that references it.
// An empty optional means the resolver reported an error.
using TSecretPathResolver = TFunctionRef<std::optional<TString>(
    TStringBuf sourcePath, const TString& defaultDestinationPath, NYql::TIssues& issues)>;

// SQL object import/export support is supplied by the application.
// Embedded SchemeShard users can omit it without linking the SQL parser.
class IProvider {
public:
    virtual ~IProvider() = default;

    virtual bool BuildScheme(
        const NKikimrScheme::TEvDescribeSchemeResult& describeResult,
        TString& scheme,
        const TString& database,
        TString& error) const = 0;

    virtual bool RewriteCreateQuery(
        TString& query,
        const TString& dbRestoreRoot,
        const TString& dbPath,
        NYql::TIssues& issues) const = 0;

    virtual bool RewriteCreateQuery(
        TString& query,
        const TString& dbRestoreRoot,
        const TString& dbPath,
        const TSecretPathResolver secretPathResolver,
        NYql::TIssues& issues) const = 0;
};

} // namespace NKikimr::NSchemeShard::NSqlBackup
