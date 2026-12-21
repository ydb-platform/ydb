#include "ydb_status.h"

#include <yql/essentials/public/issue/protos/issue_id.pb.h>

#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <util/generic/map.h>

namespace NYql {

TMaybe<Ydb::StatusIds::StatusCode> GetYdbStatusForIssue(TIssueCode code, ui32 severity) {
    if (severity == TSeverityIds::S_FATAL) {
        return Ydb::StatusIds::INTERNAL_ERROR;
    }

    switch (code) {
        case TIssuesIds::KIKIMR_LOCKS_INVALIDATED:
        case TIssuesIds::KIKIMR_LOCKS_ACQUIRE_FAILURE:
        case TIssuesIds::KIKIMR_OPERATION_ABORTED:
        case TIssuesIds::KIKIMR_SCHEME_MISMATCH:
            return Ydb::StatusIds::ABORTED;

        case TIssuesIds::KIKIMR_SCHEME_ERROR:
            return Ydb::StatusIds::SCHEME_ERROR;

        case TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE:
            return Ydb::StatusIds::UNAVAILABLE;

        case TIssuesIds::KIKIMR_OVERLOADED:
        case TIssuesIds::KIKIMR_MULTIPLE_SCHEME_MODIFICATIONS:
            return Ydb::StatusIds::OVERLOADED;

        case TIssuesIds::KIKIMR_CONSTRAINT_VIOLATION:
            return Ydb::StatusIds::PRECONDITION_FAILED;

        case TIssuesIds::KIKIMR_TRANSACTION_NOT_FOUND:
            return Ydb::StatusIds::NOT_FOUND;

        case TIssuesIds::KIKIMR_BAD_REQUEST:
        case TIssuesIds::KIKIMR_BAD_COLUMN_TYPE:
        case TIssuesIds::KIKIMR_NO_COLUMN_DEFAULT_VALUE:
            return Ydb::StatusIds::BAD_REQUEST;

        case TIssuesIds::CORE_GC_STRINGS_LIMIT_EXCEEDED:
        case TIssuesIds::KIKIMR_TOO_MANY_TRANSACTIONS:
            return Ydb::StatusIds::BAD_SESSION;

        case TIssuesIds::KIKIMR_ACCESS_DENIED:
            return Ydb::StatusIds::UNAUTHORIZED;

        case TIssuesIds::KIKIMR_TIMEOUT:
            return Ydb::StatusIds::TIMEOUT;

        case TIssuesIds::KIKIMR_OPERATION_CANCELLED:
            return Ydb::StatusIds::CANCELLED;

        case TIssuesIds::KIKIMR_RESULT_UNAVAILABLE:
        case TIssuesIds::KIKIMR_OPERATION_STATE_UNKNOWN:
            return Ydb::StatusIds::UNDETERMINED;

        case TIssuesIds::KIKIMR_PRECONDITION_FAILED:
            return Ydb::StatusIds::PRECONDITION_FAILED;

        case TIssuesIds::KIKIMR_UNSUPPORTED:
            return Ydb::StatusIds::UNSUPPORTED;

        default:
            break;
    }

    return Nothing();
}

namespace {

class TStatusCollector {
public:
    // Return true to descend into an issue only when it has no status of its own.
    bool Collect(TIssueCode code, ui32 severity, bool hasChildren) {
        if (severity == TSeverityIds::S_WARNING || severity == TSeverityIds::S_INFO) {
            return false;
        }

        const auto status = GetYdbStatusForIssue(code, severity);
        if (!status && hasChildren) {
            return true;
        }

        auto [it, inserted] = Codes.try_emplace(status.GetOrElse(Ydb::StatusIds::GENERIC_ERROR), code);
        if (!inserted && it->second != code) {
            it->second = DEFAULT_ERROR;
        }
        return false;
    }

    TYdbIssueStatus Result() const {
        for (const auto status : {Ydb::StatusIds::UNAUTHORIZED, Ydb::StatusIds::INTERNAL_ERROR, Ydb::StatusIds::GENERIC_ERROR}) {
            if (const auto* code = Codes.FindPtr(status)) {
                return {status, *code};
            }
        }
        if (Codes.size() == 1) {
            return {Codes.begin()->first, Codes.begin()->second};
        }
        return {};
    }

private:
    TMap<Ydb::StatusIds::StatusCode, TIssueCode> Codes;
};

void CollectYdbStatuses(const TIssue& issue, TStatusCollector& statuses) {
    const auto& children = issue.GetSubIssues();
    if (statuses.Collect(issue.GetCode(), issue.GetSeverity(), !children.empty())) {
        for (const auto& child : children) {
            CollectYdbStatuses(*child, statuses);
        }
    }
}

} // namespace

TYdbIssueStatus ResolveYdbIssues(const TIssues& issues) {
    TStatusCollector statuses;
    for (const auto& issue : issues) {
        CollectYdbStatuses(issue, statuses);
    }
    return statuses.Result();
}

TYdbIssueStatus ResolveYdbIssues(const google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage>& issues) {
    // Read codes directly from the response without copying diagnostic messages.
    struct TCursor {
        const google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage>* Issues;
        int Next = 0;
    };
    TStatusCollector statuses;
    TStackVec<TCursor, 8> stack;
    stack.push_back({&issues});
    while (!stack.empty()) {
        auto& cursor = stack.back();
        if (cursor.Next == cursor.Issues->size()) {
            stack.pop_back();
            continue;
        }
        const auto& issue = cursor.Issues->Get(cursor.Next++);
        if (statuses.Collect(issue.issue_code(), issue.severity(), !issue.issues().empty())) {
            stack.push_back({&issue.issues()});
        }
    }
    return statuses.Result();
}

} // namespace NYql
