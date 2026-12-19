#pragma once

#include <ydb/core/base/events.h>
#include <ydb/library/actors/core/actorid.h>
#include <ydb/library/actors/core/event_local.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <util/generic/string.h>
#include <util/string/builder.h>

namespace NKikimr::NIamDelegation {

struct TDelegationSpec {
    TString ServiceAccountId;
    TString CloudId;
    TString ReferrerId;

public:
    TString ToString() const {
        return TStringBuilder() << "{sa: " << ServiceAccountId << ", cloud: " << CloudId << ", referrer: " << ReferrerId << "}";
    }
};

enum class EDelegationOperationOutcome {
    Unknown,
    Accepted,
    Succeeded,
    Failed,
};

// Status describes the result returned to the YDB caller.
// Outcome records what YDB knows about the change in IAM.
struct TDelegationResult {
    Ydb::StatusIds::StatusCode Status = Ydb::StatusIds::STATUS_CODE_UNSPECIFIED;
    NYql::TIssues Issues;
    EDelegationOperationOutcome Outcome = EDelegationOperationOutcome::Failed;
    TString IamOperationId; // Empty until IAM returns an operation ID.

public:
    bool IsSuccess() const {
        return Status == Ydb::StatusIds::SUCCESS;
    }

    static TDelegationResult Success(TString operationId) {
        TDelegationResult result;
        result.Status = Ydb::StatusIds::SUCCESS;
        result.Outcome = EDelegationOperationOutcome::Succeeded;
        result.IamOperationId = std::move(operationId);
        return result;
    }

    static TDelegationResult Error(Ydb::StatusIds::StatusCode status, const TString& message,
        EDelegationOperationOutcome outcome, TString operationId)
    {
        TDelegationResult result;
        result.Status = status;
        result.Issues.AddIssue(message);
        result.Outcome = outcome;
        result.IamOperationId = std::move(operationId);
        return result;
    }
};

// Authorize the schema change before sending Setup or recording a revocation.
// Setup passes the authenticated user's SubjectId to IAM.
// Background revocation uses the persisted binding.
struct TEvIamDelegation {
    enum EEv {
        EvSetupDelegation = EventSpaceBegin(TKikimrEvents::ES_IAM_DELEGATION),
        EvSetupDelegationResult,
        EvRevokeDelegation,
        EvRevokeDelegationResult,

        EvEnd
    };

    static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_IAM_DELEGATION), "expect EvEnd < EventSpaceEnd(TKikimrEvents::ES_IAM_DELEGATION)");

    struct TEvSetupDelegation : NActors::TEventLocal<TEvSetupDelegation, EvSetupDelegation> {
        TDelegationSpec Spec;
        TString SubjectId;

    public:
        TEvSetupDelegation(TDelegationSpec spec, TString subjectId)
            : Spec(std::move(spec))
            , SubjectId(std::move(subjectId))
        {}
    };

    struct TEvSetupDelegationResult : NActors::TEventLocal<TEvSetupDelegationResult, EvSetupDelegationResult> {
        TDelegationResult Result;

    public:
        explicit TEvSetupDelegationResult(TDelegationResult result)
            : Result(std::move(result))
        {}
    };

    struct TEvRevokeDelegation : NActors::TEventLocal<TEvRevokeDelegation, EvRevokeDelegation> {
        TDelegationSpec Spec;

    public:
        explicit TEvRevokeDelegation(TDelegationSpec spec)
            : Spec(std::move(spec))
        {}
    };

    struct TEvRevokeDelegationResult : NActors::TEventLocal<TEvRevokeDelegationResult, EvRevokeDelegationResult> {
        TDelegationResult Result;

    public:
        explicit TEvRevokeDelegationResult(TDelegationResult result)
            : Result(std::move(result))
        {}
    };

};

inline NActors::TActorId MakeIamDelegationServiceId(ui32 nodeId = 0) {
    return NActors::TActorId(nodeId, "iam_dlg_srv");
}

}
