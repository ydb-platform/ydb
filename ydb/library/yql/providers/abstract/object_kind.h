#pragma once

#include <util/generic/maybe.h>
#include <yql/essentials/public/issue/yql_issue.h>

namespace NFq {

enum class EExternalObjectKind {
    Unknown,
    Table,
    MessageStream,
};

struct TExternalObjectKindResult {
    TMaybe<EExternalObjectKind> Kind;
    NYql::TIssues Issues;
};

}   // namespace NFq
