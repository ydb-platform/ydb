#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <util/generic/hash_set.h>

#include <variant>

namespace NKikimr::NGRpcService {

struct TAlterValidationInput {
    NKikimrSchemeOp::TTableDescription Schema;
    THashSet<TString> ColumnsToValidate;
};

struct TAlterValidationError {
    Ydb::StatusIds::StatusCode Status;
    NYql::TIssues Issues;
};

using TAlterValidationResult = std::variant<TAlterValidationInput, TAlterValidationError>;

TAlterValidationResult BuildAlterValidationInput(const NSchemeCache::TSchemeCacheNavigate::TEntry& snapshot,
    const NKikimrSchemeOp::TTableDescription& alterDelta);

} // namespace NKikimr::NGRpcService
