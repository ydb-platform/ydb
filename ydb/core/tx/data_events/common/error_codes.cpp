#include "error_codes.h"

#include <util/string/builder.h>

namespace NKikimr::NEvWrite::NErrorCodes {

TString DatabaseSpaceErrorMessage(bool diskQuotaExceeded, bool storageSpaceExhausted) {
    if (diskQuotaExceeded && storageSpaceExhausted) {
        return TStringBuilder() << DatabaseDiskQuotaExceededMessage << ". " << DatabaseStorageSpaceExhaustedMessage;
    }
    return TString(diskQuotaExceeded ? DatabaseDiskQuotaExceededMessage : DatabaseStorageSpaceExhaustedMessage);
}

NYql::TIssues DatabaseSpaceIssues(bool diskQuotaExceeded, bool storageSpaceExhausted) {
    NYql::TIssues issues;
    if (diskQuotaExceeded) {
        NYql::TIssue issue{TString(DatabaseDiskQuotaExceededMessage)};
        issue.SetCode(NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED, NYql::TSeverityIds::S_ERROR);
        issues.AddIssue(std::move(issue));
    }
    if (storageSpaceExhausted) {
        NYql::TIssue issue{TString(DatabaseStorageSpaceExhaustedMessage)};
        issue.SetCode(NYql::TIssuesIds::KIKIMR_DATABASE_STORAGE_SPACE_EXHAUSTED, NYql::TSeverityIds::S_ERROR);
        issues.AddIssue(std::move(issue));
    }
    return issues;
}

TConclusion<NErrorCodes::TOperator::TYdbStatusInfo> TOperator::GetStatusInfo(
    const NKikimrDataEvents::TEvWriteResult::EStatus value) {
    switch (value) {
        case NKikimrDataEvents::TEvWriteResult::STATUS_UNSPECIFIED:
        case NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED:
        case NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED:
            return TConclusionStatus::Fail("Incorrect status for interpretation to YdbStatus");
        case NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED:
            return TYdbStatusInfo(Ydb::StatusIds::ABORTED, NYql::TIssuesIds::KIKIMR_OPERATION_ABORTED, "Request aborted");
        case NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED_NOT_FATAL:
            return TYdbStatusInfo(Ydb::StatusIds::UNAVAILABLE, NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE, "Commit attempt aborted");
        case NKikimrDataEvents::TEvWriteResult::STATUS_UNDETERMINED:
            return TYdbStatusInfo(Ydb::StatusIds::UNDETERMINED, NYql::TIssuesIds::KIKIMR_OPERATION_STATE_UNKNOWN, "Transaction state unknown");
        case NKikimrDataEvents::TEvWriteResult::STATUS_DATABASE_DISK_SPACE_QUOTA_EXCEEDED:
            // Tablets also return this status for storage exhaustion in legacy reporting mode.
            return TYdbStatusInfo(Ydb::StatusIds::UNAVAILABLE, NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED, "Disk space exhausted");
        case NKikimrDataEvents::TEvWriteResult::STATUS_DATABASE_STORAGE_SPACE_EXHAUSTED:
            return TYdbStatusInfo(Ydb::StatusIds::UNAVAILABLE, NYql::TIssuesIds::KIKIMR_DATABASE_STORAGE_SPACE_EXHAUSTED, TString(DatabaseStorageSpaceExhaustedMessage));
        case NKikimrDataEvents::TEvWriteResult::STATUS_DISK_GROUP_OUT_OF_SPACE:
            return TYdbStatusInfo(Ydb::StatusIds::OVERLOADED, NYql::TIssuesIds::KIKIMR_OVERLOADED, "Out of space");
        case NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR:
            return TYdbStatusInfo(Ydb::StatusIds::INTERNAL_ERROR, NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR, "Request aborted");
        case NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED:
            return TYdbStatusInfo(Ydb::StatusIds::OVERLOADED, NYql::TIssuesIds::KIKIMR_OVERLOADED, "System overloaded");
        case NKikimrDataEvents::TEvWriteResult::STATUS_CANCELLED:
            return TYdbStatusInfo(Ydb::StatusIds::CANCELLED, NYql::TIssuesIds::KIKIMR_OPERATION_CANCELLED, "Request cancelled");
        case NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST:
            return TYdbStatusInfo(Ydb::StatusIds::BAD_REQUEST, NYql::TIssuesIds::KIKIMR_BAD_REQUEST, "Incorrect request");
        case NKikimrDataEvents::TEvWriteResult::STATUS_SCHEME_CHANGED:
            return TYdbStatusInfo(Ydb::StatusIds::SCHEME_ERROR, NYql::TIssuesIds::KIKIMR_SCHEMA_CHANGED, "Schema changed");
        case NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN: {
            return TYdbStatusInfo(Ydb::StatusIds::ABORTED, NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED, "Transaction locks invalidated.");
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_WRONG_SHARD_STATE:
            return TYdbStatusInfo(Ydb::StatusIds::PRECONDITION_FAILED, NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED, "Wrong shard state");
        case NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION:
            return TYdbStatusInfo(Ydb::StatusIds::PRECONDITION_FAILED, NYql::TIssuesIds::KIKIMR_CONSTRAINT_VIOLATION, "Constraint violated");
    }
}

}
