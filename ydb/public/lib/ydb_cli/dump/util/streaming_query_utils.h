#pragma once

#include <util/generic/string.h>

namespace NYql {
class TIssues;
}

namespace NYdb::NDump {

TString BuildCreateStreamingQuery(
    const TString& queryName, const TString& dbPath, const TString& createDdlQuery, const TString& database, const TString& backupRoot, NYql::TIssues& issues);

bool RewriteCreateStreamingQuery(
    TString& createDdlQuery, const TString& restoreDatabase, const TString& restoreRoot, const TString& destinationQueryPath, NYql::TIssues& issues);

}   // namespace NYdb::NDump
