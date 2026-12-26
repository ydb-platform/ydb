#pragma once

#include <util/generic/fwd.h>

namespace NKikimrScheme {
class TEvDescribeSchemeResult;
}

namespace NYql {
class TIssues;
}

namespace NKikimr::NSchemeShard::NSqlBackup {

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
        TString& externalDataSourcePath,
        NYql::TIssues& issues) const = 0;
};

} // namespace NKikimr::NSchemeShard::NSqlBackup
