#include "replication_aggregate.h"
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
    void (*ApplyToAggregate)(TReplicationAggregate& aggregate);
};

bool AcceptsCommands(const TStateFields& fields) {
    return fields.State != EState::Done;
}

const TVector<TStep>& GetSteps() {
    static const TVector<TStep> steps = {
        {"pause", AcceptsCommands,
            [](TStateFields& fields) { fields.DesiredState = EState::Paused; },
            [](TReplicationAggregate& aggregate) { aggregate.Pause(); }},
        {"resume", AcceptsCommands,
            [](TStateFields& fields) { fields.DesiredState = EState::Ready; },
            [](TReplicationAggregate& aggregate) { aggregate.Resume(); }},
        {"finish", [](const TStateFields&) { return true; },
            [](TStateFields& fields) { fields.DesiredState = EState::Done; },
            [](TReplicationAggregate& aggregate) { aggregate.Finish(); }},
        {"remove", [](const TStateFields& fields) { return fields.State != EState::Removing; },
            [](TStateFields& fields) { fields.DeferredAlter = false; fields.SetState(EState::Removing); },
            [](TReplicationAggregate& aggregate) { aggregate.Remove(); }},
        {"unfinished work", [](const TStateFields& fields) {
                return AcceptsCommands(fields) && fields.State != EState::Removing;
            },
            [](TStateFields& fields) { fields.DeferredAlter = true; },
            [](TReplicationAggregate& aggregate) { aggregate.RegisterUnfinishedWork(); }},
        {"work finished", [](const TStateFields& fields) { return fields.DeferredAlter; },
            [](TStateFields& fields) { fields.DeferredAlter = false; },
            [](TReplicationAggregate& aggregate) { aggregate.RegisterWorkFinished(); }},
        {"complete transition", [](const TStateFields& fields) {
                return !(fields.DeferredAlter && fields.DesiredState == EState::Done);
            },
            [](TStateFields& fields) {
                if (fields.CheckAlterDone()) {
                    fields.SetState(fields.DesiredState);
                }
            },
            [](TReplicationAggregate& aggregate) { aggregate.CompleteTransition(); }},
        {"failure", [](const TStateFields&) { return true; },
            [](TStateFields& fields) { fields.SetState(EState::Error, "failure"); },
            [](TReplicationAggregate& aggregate) { aggregate.RegisterFailure("failure"); }},
        {"recover", [](const TStateFields& fields) { return fields.State == EState::Error; },
            [](TStateFields& fields) { fields.SetState(EState::Ready); },
            [](TReplicationAggregate& aggregate) { aggregate.RecoverFromFailure(); }},
        {"recover paused", [](const TStateFields& fields) {
                return fields.State == EState::Error && fields.DesiredState == EState::Paused;
            },
            [](TStateFields& fields) { fields.SetState(EState::Paused); },
            [](TReplicationAggregate& aggregate) { aggregate.RecoverPausedFromFailure(); }},
    };
    return steps;
}

struct TFixture {
    TReplication::TPtr Replication;
    TReplicationAggregate Aggregate;

    TFixture()
        : Replication(MakeIntrusive<TReplication>(
            ui64(1), TPathId(1, 2), NKikimrReplication::TReplicationConfig(), "/Root"))
        , Aggregate(Replication)
    {
    }

    explicit TFixture(const TStateFields& fields, std::optional<EReplicationStatus> savedStatus = std::nullopt)
        : TFixture()
    {
        Replication->SetState(fields.State, fields.Issue);
        Replication->SetDesiredState(fields.DesiredState);
        Aggregate.Restore(fields.DeferredAlter, savedStatus);
    }
};

void CheckSameState(const TStateFields& fields, TFixture& fixture, const TString& path) {
    UNIT_ASSERT_VALUES_EQUAL_C(fixture.Replication->GetState(), fields.State, path);
    UNIT_ASSERT_VALUES_EQUAL_C(fixture.Replication->GetDesiredState(), fields.DesiredState, path);
    UNIT_ASSERT_VALUES_EQUAL_C(fixture.Replication->GetIssue(), fields.Issue, path);
    UNIT_ASSERT_VALUES_EQUAL_C(fixture.Aggregate.HasUnfinishedWork(), fields.DeferredAlter, path);
    UNIT_ASSERT_VALUES_EQUAL_C(fixture.Aggregate.GetStatus(), TFixture(fields).Aggregate.GetStatus(), path);
}

void CheckAllSteps(
        const TStateFields& initial,
        const TStateFields& fields,
        TVector<const TStep*>& steps,
        ui32 depth)
{
    TFixture fixture(initial);
    TStringBuilder path;
    for (const auto* step : steps) {
        step->ApplyToAggregate(fixture.Aggregate);
        path << " -> " << step->Name;
    }
    CheckSameState(fields, fixture, path);
    if (!depth) {
        return;
    }
    for (const auto& step : GetSteps()) {
        if (!step.IsPossible(fields)) {
            continue;
        }
        auto nextFields = fields;
        step.ApplyToFields(nextFields);
        steps.push_back(&step);
        CheckAllSteps(initial, nextFields, steps, depth - 1);
        steps.pop_back();
    }
}

}

Y_UNIT_TEST_SUITE(ReplicationAggregate) {
    Y_UNIT_TEST(ShouldMatchStateFieldsForEverySequenceOfSteps) {
        for (const auto state : {EState::Ready, EState::Paused}) {
            // given
            const TStateFields initial{.State = state, .DesiredState = state, .Issue = {}};
            TVector<const TStep*> steps;

            // when, then
            CheckAllSteps(initial, initial, steps, 5);
        }
    }

    Y_UNIT_TEST(ShouldRestoreStatusFromStateFields) {
        struct TCase {
            EState State;
            EState DesiredState;
            bool DeferredAlter;
            EReplicationStatus Status;
        };
        for (const auto& [state, desiredState, deferredAlter, status] : TVector<TCase>{
            {EState::Ready, EState::Ready, false, EReplicationStatus::Running},
            {EState::Ready, EState::Ready, true, EReplicationStatus::Running},
            {EState::Paused, EState::Ready, false, EReplicationStatus::Running},
            {EState::Paused, EState::Ready, true, EReplicationStatus::Paused},
            {EState::Ready, EState::Paused, false, EReplicationStatus::PauseInitiated},
            {EState::Ready, EState::Paused, true, EReplicationStatus::PauseInitiated},
            {EState::Paused, EState::Paused, false, EReplicationStatus::Paused},
            {EState::Paused, EState::Paused, true, EReplicationStatus::Paused},
            {EState::Ready, EState::Done, false, EReplicationStatus::Finishing},
            {EState::Ready, EState::Done, true, EReplicationStatus::DoneInitiated},
            {EState::Paused, EState::Done, false, EReplicationStatus::Finishing},
            {EState::Paused, EState::Done, true, EReplicationStatus::DoneInitiated},
            {EState::Done, EState::Done, false, EReplicationStatus::Done},
            {EState::Removing, EState::Ready, false, EReplicationStatus::Removing},
            {EState::Error, EState::Done, true, EReplicationStatus::Error},
        }) {
            // given
            const TStateFields saved{
                .State = state,
                .DesiredState = desiredState,
                .DeferredAlter = deferredAlter,
                .Issue = {},
            };

            // when
            TFixture restored(saved);

            // then
            UNIT_ASSERT_VALUES_EQUAL(restored.Aggregate.GetStatus(), status);
            UNIT_ASSERT_VALUES_EQUAL(restored.Aggregate.HasUnfinishedWork(), deferredAlter);
        }
    }

    Y_UNIT_TEST(ShouldReportStatusWhenOlderVersionChangedStateFields) {
        // given
        const TStateFields changedByOlderVersion{
            .State = EState::Paused,
            .DesiredState = EState::Paused,
            .Issue = {},
        };

        // when
        TFixture restored(changedByOlderVersion, EReplicationStatus::Running);

        // then
        UNIT_ASSERT_VALUES_EQUAL(restored.Aggregate.GetStatus(), EReplicationStatus::Paused);
        UNIT_ASSERT(restored.Aggregate.MarkStatusSaved());
        UNIT_ASSERT(!restored.Aggregate.MarkStatusSaved());
    }

    Y_UNIT_TEST(ShouldForgetUnfinishedWorkOfCompletedReplicationWhenRestored) {
        // given
        const TStateFields savedByOlderVersion{
            .State = EState::Done,
            .DesiredState = EState::Done,
            .DeferredAlter = true,
            .Issue = {},
        };

        // when
        const TFixture restored(savedByOlderVersion);

        // then
        UNIT_ASSERT(!restored.Aggregate.HasUnfinishedWork());
    }

    Y_UNIT_TEST(ShouldForgetUnfinishedWorkWhenDoneCompletes) {
        // given
        TFixture fixture;
        fixture.Aggregate.Finish();
        fixture.Aggregate.RegisterUnfinishedWork();

        // when
        UNIT_ASSERT(fixture.Aggregate.CompleteTransition());

        // then
        UNIT_ASSERT_VALUES_EQUAL(fixture.Aggregate.GetStatus(), EReplicationStatus::Done);
        UNIT_ASSERT(!fixture.Aggregate.HasUnfinishedWork());
    }

    Y_UNIT_TEST(ShouldStayPausedWhenResumeWaitsForUnfinishedWork) {
        // given
        TFixture fixture({.State = EState::Paused, .DesiredState = EState::Paused, .Issue = {}});

        // when
        fixture.Aggregate.Resume();
        fixture.Aggregate.RegisterUnfinishedWork();

        // then
        UNIT_ASSERT_VALUES_EQUAL(fixture.Aggregate.GetStatus(), EReplicationStatus::Paused);
        UNIT_ASSERT(!fixture.Aggregate.MarkStatusSaved());
        fixture.Aggregate.RegisterWorkFinished();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Aggregate.GetStatus(), EReplicationStatus::Running);
        UNIT_ASSERT(fixture.Aggregate.MarkStatusSaved());
    }

    Y_UNIT_TEST(ShouldReportNothingWhenStatusReturnsBeforeSave) {
        // given
        TFixture fixture;

        // when
        fixture.Aggregate.Pause();
        fixture.Aggregate.Resume();

        // then
        UNIT_ASSERT(!fixture.Aggregate.MarkStatusSaved());
    }

    Y_UNIT_TEST(ShouldReportNothingWhenReplicationIsRestored) {
        // given
        const TStateFields saved{
            .State = EState::Error,
            .DesiredState = EState::Done,
            .DeferredAlter = true,
            .Issue = "failure",
        };

        // when
        TFixture restored(saved);

        // then
        UNIT_ASSERT(!restored.Aggregate.MarkStatusSaved());
    }

    Y_UNIT_TEST(ShouldIgnoreCommandsWhenDone) {
        // given
        TFixture fixture({.State = EState::Done, .DesiredState = EState::Done, .Issue = {}});

        // when
        fixture.Aggregate.Pause();
        fixture.Aggregate.RegisterUnfinishedWork();

        // then
        UNIT_ASSERT_VALUES_EQUAL(fixture.Aggregate.GetStatus(), EReplicationStatus::Done);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Replication->GetDesiredState(), EState::Done);
        UNIT_ASSERT(!fixture.Aggregate.HasUnfinishedWork());
    }

    Y_UNIT_TEST(ShouldAbsorbFailureWhenReplicationFailsByItself) {
        // given
        TFixture fixture;

        // when
        fixture.Replication->SetState(EState::Error, "no database");

        // then
        UNIT_ASSERT_VALUES_EQUAL(fixture.Aggregate.GetStatus(), EReplicationStatus::Error);
        UNIT_ASSERT(fixture.Aggregate.MarkStatusSaved());
        UNIT_ASSERT(!fixture.Aggregate.CompleteTransition());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Replication->GetIssue(), "no database");
    }

    Y_UNIT_TEST(ShouldKeepLastIssueWhenReplicationFailsTwice) {
        // given
        TFixture fixture;
        fixture.Aggregate.RegisterFailure("first");

        // when
        fixture.Replication->SetState(EState::Error, "second");

        // then
        UNIT_ASSERT_VALUES_EQUAL(fixture.Aggregate.GetStatus(), EReplicationStatus::Error);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Replication->GetIssue(), "second");
    }

    Y_UNIT_TEST(ShouldNotCompleteTransitionWhileTargetIsSwitching) {
        // given
        TFixture fixture;
        auto& replication = *fixture.Replication;
        auto* target = replication.FindTarget(replication.AddTarget(TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>("/Root/table", "/Root/replica")));
        fixture.Aggregate.Finish();

        // when
        target->SetDstState(TReplication::EDstState::Alter);

        // then
        UNIT_ASSERT(!fixture.Aggregate.CompleteTransition());
        target->SetDstState(TReplication::EDstState::Done);
        UNIT_ASSERT(fixture.Aggregate.CompleteTransition());
    }
}

}
