#include "replication_aggregate.h"
#include "replication_status.h"
#include "replication_status_legacy.h"
#include "target_table.h"

#include <ydb/core/protos/replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>
#include <util/string/builder.h>

#include <optional>

namespace NKikimr::NReplication::NController {

namespace {

using EState = TReplication::EState;

struct TStateFields {
    EState State = EState::Ready;
    EState DesiredState = EState::Ready;
    bool DeferredAlter = false;
    TString Issue;

    void SetState(EState state, const TString& issue = {}) {
        State = state;
        Issue = issue;
    }

    bool CheckAlterDone() const {
        return State == EState::Ready || State == EState::Paused;
    }
};

struct TStep {
    TString Name;
    bool (*IsPossible)(const TStateFields& fields);
    void (*ApplyToFields)(TStateFields& fields);
    void (*ApplyToStatus)(TReplicationStatus& status);
};

bool AcceptsCommands(const TStateFields& fields) {
    return fields.State != EState::Done;
}

const TVector<TStep>& GetSteps() {
    static const TVector<TStep> steps = {
        {"pause", AcceptsCommands,
            [](TStateFields& fields) { fields.DesiredState = EState::Paused; },
            [](TReplicationStatus& status) { status.Pause(); }},
        {"resume", AcceptsCommands,
            [](TStateFields& fields) { fields.DesiredState = EState::Ready; },
            [](TReplicationStatus& status) { status.Resume(); }},
        {"finish", [](const TStateFields&) { return true; },
            [](TStateFields& fields) { fields.DesiredState = EState::Done; },
            [](TReplicationStatus& status) { status.Finish(); }},
        {"remove", [](const TStateFields& fields) { return fields.State != EState::Removing; },
            [](TStateFields& fields) { fields.DeferredAlter = false; fields.SetState(EState::Removing); },
            [](TReplicationStatus& status) { status.Remove(); }},
        {"unfinished work", [](const TStateFields& fields) {
                return AcceptsCommands(fields) && fields.State != EState::Removing;
            },
            [](TStateFields& fields) { fields.DeferredAlter = true; },
            [](TReplicationStatus& status) { status.RegisterUnfinishedWork(); }},
        {"work finished", [](const TStateFields& fields) { return fields.DeferredAlter; },
            [](TStateFields& fields) { fields.DeferredAlter = false; },
            [](TReplicationStatus& status) { status.RegisterWorkFinished(); }},
        {"complete transition", [](const TStateFields& fields) {
                return !(fields.DeferredAlter && fields.DesiredState == EState::Done);
            },
            [](TStateFields& fields) {
                if (fields.CheckAlterDone()) {
                    fields.SetState(fields.DesiredState);
                }
            },
            [](TReplicationStatus& status) { status.CompleteTransition(); }},
        {"failure", [](const TStateFields&) { return true; },
            [](TStateFields& fields) { fields.SetState(EState::Error, "failure"); },
            [](TReplicationStatus& status) { status.RegisterFailure("failure"); }},
        {"recover", [](const TStateFields& fields) { return fields.State == EState::Error; },
            [](TStateFields& fields) { fields.SetState(EState::Ready); },
            [](TReplicationStatus& status) { status.RecoverFromFailure(); }},
        {"recover paused", [](const TStateFields& fields) {
                return fields.State == EState::Error && fields.DesiredState == EState::Paused;
            },
            [](TStateFields& fields) { fields.SetState(EState::Paused); },
            [](TReplicationStatus& status) { status.RecoverPausedFromFailure(); }},
    };
    return steps;
}

TLegacyReplicationState MakeLegacyState(const TStateFields& fields) {
    return {
        .State = fields.State,
        .DesiredState = fields.DesiredState,
        .DeferredAlter = fields.DeferredAlter,
    };
}

void CheckSameState(const TStateFields& fields, const TReplicationStatus& status, const TString& path) {
    UNIT_ASSERT_C(MakeLegacyState(status) == MakeLegacyState(fields), path);
    UNIT_ASSERT_VALUES_EQUAL_C(status.GetIssue(), fields.Issue, path);
    UNIT_ASSERT_C(TReplicationStatus::IsValid(status.GetRecord()), path);
    const auto restored = RestoreStatus(MakeLegacyState(status), status.GetIssue(), status.GetRecord());
    UNIT_ASSERT_VALUES_EQUAL_C(restored.GetValue(), status.GetValue(), path);
    UNIT_ASSERT_C(MakeLegacyState(restored) == MakeLegacyState(status), path);
}

void CheckAllSteps(const TStateFields& fields, const TReplicationStatus& status, const TString& path, ui32 depth) {
    CheckSameState(fields, status, path);
    if (!depth) {
        return;
    }
    for (const auto& step : GetSteps()) {
        if (!step.IsPossible(fields)) {
            continue;
        }
        auto nextFields = fields;
        auto nextStatus = status;
        step.ApplyToFields(nextFields);
        step.ApplyToStatus(nextStatus);
        CheckAllSteps(nextFields, nextStatus, TStringBuilder() << path << " -> " << step.Name, depth - 1);
    }
}

}

Y_UNIT_TEST_SUITE(ReplicationStatus) {
    Y_UNIT_TEST(ShouldMatchStateFieldsForEverySequenceOfSteps) {
        for (const auto value : {EReplicationStatus::Running, EReplicationStatus::Paused}) {
            // given
            TStateFields fields;
            fields.State = value == EReplicationStatus::Paused ? EState::Paused : EState::Ready;
            fields.DesiredState = fields.State;

            // when, then
            CheckAllSteps(fields, TReplicationStatus(value), "created", 5);
        }
    }

    Y_UNIT_TEST(ShouldRestoreEveryStateWrittenByOlderVersion) {
        for (const auto state : {EState::Ready, EState::Paused, EState::Error}) {
            for (const auto desiredState : {EState::Ready, EState::Paused, EState::Done}) {
                for (const bool deferredAlter : {false, true}) {
                    // given
                    const TLegacyReplicationState legacy{
                        .State = state,
                        .DesiredState = desiredState,
                        .DeferredAlter = deferredAlter,
                    };

                    // when
                    const auto status = RestoreStatus(legacy, "failure", std::nullopt);

                    // then
                    UNIT_ASSERT(MakeLegacyState(status) == legacy);
                    UNIT_ASSERT_VALUES_EQUAL(status.GetIssue(), state == EState::Error ? "failure" : "");
                }
            }
        }
    }

    Y_UNIT_TEST(ShouldRestoreSavedStatusWhenStateFieldsCannotExpressIt) {
        // given
        TReplicationStatus status;
        status.Pause();
        status.RegisterUnfinishedWork();
        status.Resume();

        // when
        const auto restored = RestoreStatus(MakeLegacyState(status), {}, status.GetRecord());

        // then
        UNIT_ASSERT_VALUES_EQUAL(restored.GetValue(), EReplicationStatus::PauseInitiated);
        UNIT_ASSERT(restored.GetGoal() == EReplicationGoal::Run);
    }

    Y_UNIT_TEST(ShouldTrustStateFieldsWhenOlderVersionChangedThem) {
        // given
        const TLegacyReplicationState changedByOlderVersion{
            .State = EState::Paused,
            .DesiredState = EState::Paused,
            .DeferredAlter = false,
        };

        // when
        const auto restored = RestoreStatus(changedByOlderVersion, {}, TReplicationStatus().GetRecord());

        // then
        UNIT_ASSERT_VALUES_EQUAL(restored.GetValue(), EReplicationStatus::Paused);
    }

    Y_UNIT_TEST(ShouldTrustStateFieldsWhenSavedStatusIsUnknown) {
        // given
        const TLegacyReplicationState legacy{
            .State = EState::Ready,
            .DesiredState = EState::Done,
            .DeferredAlter = true,
        };
        const TReplicationStatus::TRecord savedByNewerVersion{.Status = 200, .Origin = 200};

        // when
        const auto restored = RestoreStatus(legacy, {}, savedByNewerVersion);

        // then
        UNIT_ASSERT_VALUES_EQUAL(restored.GetValue(), EReplicationStatus::DoneInitiated);
    }

    Y_UNIT_TEST(ShouldForgetUnfinishedWorkWhenDoneCompletes) {
        // given
        TReplicationStatus status;
        status.Finish();
        status.RegisterUnfinishedWork();

        // when
        status.CompleteTransition();

        // then
        UNIT_ASSERT_VALUES_EQUAL(status.GetValue(), EReplicationStatus::Done);
        UNIT_ASSERT(!status.HasUnfinishedWork());
    }

    Y_UNIT_TEST(ShouldStayPausedWhenResumeWaitsForUnfinishedWork) {
        // given
        TReplicationStatus status(EReplicationStatus::Paused);

        // when
        status.Resume();
        status.RegisterUnfinishedWork();

        // then
        UNIT_ASSERT(!status.ExtractChange());
        status.RegisterWorkFinished();
        UNIT_ASSERT(status.ExtractChange() == EReplicationStatus::Running);
    }

    Y_UNIT_TEST(ShouldStayPauseInitiatedWhenResumeWaitsForUnfinishedWork) {
        // given
        TReplicationStatus status;
        status.Pause();
        status.RegisterUnfinishedWork();
        status.ExtractChange();

        // when
        status.Resume();

        // then
        UNIT_ASSERT(!status.ExtractChange());
        status.RegisterWorkFinished();
        UNIT_ASSERT(status.ExtractChange() == EReplicationStatus::Running);
    }

    Y_UNIT_TEST(ShouldReportOnlyLastStatusWhenItChangesTwice) {
        // given
        TReplicationStatus status;

        // when
        status.Finish();
        status.RegisterUnfinishedWork();

        // then
        UNIT_ASSERT(status.ExtractChange() == EReplicationStatus::DoneInitiated);
        UNIT_ASSERT(!status.ExtractChange());
    }

    Y_UNIT_TEST(ShouldReportNothingWhenReplicationIsRestored) {
        // given
        const TLegacyReplicationState legacy{
            .State = EState::Error,
            .DesiredState = EState::Done,
            .DeferredAlter = true,
        };

        // when
        auto status = RestoreStatus(legacy, "failure", std::nullopt);

        // then
        UNIT_ASSERT(!status.ExtractChange());
    }
}

Y_UNIT_TEST_SUITE(ReplicationAggregate) {
    TReplication::TPtr MakeReplication() {
        return MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), NKikimrReplication::TReplicationConfig(), "/Root");
    }

    Y_UNIT_TEST(ShouldWriteEveryStatusToReplication) {
        // given
        const auto replication = MakeReplication();
        TReplicationAggregate aggregate(replication);

        // when, then
        aggregate.RequestState(EState::Done);
        aggregate.RegisterUnfinishedWork();
        UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), EState::Ready);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetDesiredState(), EState::Done);
        UNIT_ASSERT(aggregate.HasUnfinishedWork());

        aggregate.RegisterFailure("failure");
        UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), EState::Error);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetIssue(), "failure");

        aggregate.RecoverFromFailure();
        aggregate.RegisterWorkFinished();
        UNIT_ASSERT(aggregate.CompleteTransition());
        UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), EState::Done);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetIssue(), "");
    }

    Y_UNIT_TEST(ShouldAbsorbFailureWhenReplicationFailsByItself) {
        // given
        const auto replication = MakeReplication();
        TReplicationAggregate aggregate(replication);

        // when
        replication->SetState(EState::Error, "no database");

        // then
        UNIT_ASSERT_VALUES_EQUAL(aggregate.GetStatus().GetValue(), EReplicationStatus::Error);
        UNIT_ASSERT(!aggregate.CompleteTransition());
        UNIT_ASSERT_VALUES_EQUAL(replication->GetIssue(), "no database");
    }

    Y_UNIT_TEST(ShouldKeepLastIssueWhenReplicationFailsTwice) {
        // given
        const auto replication = MakeReplication();
        TReplicationAggregate aggregate(replication);
        aggregate.RegisterFailure("first");

        // when
        replication->SetState(EState::Error, "second");

        // then
        UNIT_ASSERT_VALUES_EQUAL(aggregate.GetStatus().GetIssue(), "second");
    }

    Y_UNIT_TEST(ShouldNotCompleteTransitionWhileTargetIsSwitching) {
        // given
        const auto replication = MakeReplication();
        TReplicationAggregate aggregate(replication);
        auto* target = replication->FindTarget(replication->AddTarget(TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>("/Root/table", "/Root/replica")));
        aggregate.RequestState(EState::Done);

        // when
        target->SetDstState(TReplication::EDstState::Alter);

        // then
        UNIT_ASSERT(!aggregate.CompleteTransition());
        target->SetDstState(TReplication::EDstState::Done);
        UNIT_ASSERT(aggregate.CompleteTransition());
    }
}

}
