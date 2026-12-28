#pragma once

#include "cluster_tracker.h"

#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <utility>

namespace NKikimr::NPQ::NClusterTracker {

TString NormalizeDiscoveryHost(TStringBuf authority);

// Last path component of an x-ydb-database value. `/Root` and an empty path have no account.
TString AccountNameFromDatabase(TStringBuf database);

TVector<TString> ParseFnxClusterCsv(TStringBuf csv);

// "cluster:weight" pairs separated by `,` or `;`. Malformed pairs are skipped.
// The second map contains explicit client write overrides: "+" allows (true), "-" denies (false).
// Numeric weights do not set an override. A later numeric weight overwrites an earlier one.
std::pair<absl::flat_hash_map<TString, ui64>, absl::flat_hash_map<TString, bool>> ParseClusterWeightsCsv(TStringBuf csv);

// `tableName` next to the Cluster table: `.../Cluster` -> `.../<tableName>`.
TString SiblingTablePath(TStringBuf clusterTablePath, TStringBuf tableName);

TString MakeListClustersQuery(TStringBuf clusterTablePath, TStringBuf versionTablePath);
TString MakeListBalancersQuery(TStringBuf balancerTablePath, TStringBuf versionTablePath);
TString MakeListAccountsQuery(TStringBuf accountTablePath);
TString MakeCreateClusterQuery(TStringBuf clusterTablePath);
TString MakeAlterAddFnxQuery(TStringBuf clusterTablePath);
TString MakeCreateBalancerQuery(TStringBuf balancerTablePath);
TString MakeCreateVersionsQuery(TStringBuf versionTablePath);
TString MakeBackfillFnxQuery(TStringBuf clusterTablePath);

bool IssuesLookLikeAlreadyExists(TStringBuf issues);
bool IssuesLookLikeMissingTable(TStringBuf issues);
bool IssuesLookLikeMissingColumn(TStringBuf issues);
bool IssuesLookLikeMissingVersionsTable(TStringBuf issues);
bool IssuesLookLikeClusterSchemaGone(TStringBuf issues);

} // namespace NKikimr::NPQ::NClusterTracker
