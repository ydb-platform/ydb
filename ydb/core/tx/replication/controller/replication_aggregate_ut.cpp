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
    TReplicationStateRow Row;
    TString Issue;

    void SetState(EState state, const TString& issue = {}) {
        Row.State = state;
        Issue = issue;
    }

    bool CheckAlterDone() const {
        return Row.State == EState::Ready || Row.State == EState::Paused;
    }
};

struct TStep {
    TString Name;
    bool (*IsPossible)(const TStateFields& fields);
    void (*ApplyToFields)(TStateFields& fields);
    void (*ApplyToAggregate)(TReplicationAggregate& aggregate);
};

bool AcceptsCommands(const TStateFields& fields) {
    return fields.Row.State != EState::Done;
}

const TVector<TStep>& GetSteps() {
    static const TVector<TStep> steps = {
        {"pause", AcceptsCommands,
            [](TStateFields& fields) { fields.Row.DesiredState = EState::Paused; },
            [](TReplicationAggregate& aggregate) { aggregate.Pause(); }},
        {"resume", AcceptsCommands,
            [](TStateFields& fields) { fields.Row.DesiredState = EState::Ready; },
            [](TReplicationAggregate& aggregate) { aggregate.Resume(); }},
        {"finish", [](const TStateFields&) { return true; },
            [](TStateFields& fields) { fields.Row.DesiredState = EState::Done; },
            [](TReplicationAggregate& aggregate) { aggregate.Finish(); }},
        {"remove", [](const TStateFields& fields) { return fields.Row.State != EState::Removing; },
            [](TStateFields& fields) { fields.Row.DeferredAlter = false; fields.SetState(EState::Removing); },
            [](TReplicationAggregate& aggregate) { aggregate.Remove(); }},
        {"unfinished work", [](const TStateFields& fields) {
                return AcceptsCommands(fields) && fields.Row.State != EState::Removing;
            },
            [](TStateFields& fields) { fields.Row.DeferredAlter = true; },
            [](TReplicationAggregate& aggregate) { aggregate.RegisterUnfinishedWork(); }},
        {"work finished", [](const TStateFields& fields) { return fields.Row.DeferredAlter; },
            [](TStateFields& fields) { fields.Row.DeferredAlter = false; },
            [](TReplicationAggregate& aggregate) { aggregate.RegisterWorkFinished(); }},
        {"complete transition", [](const TStateFields& fields) {
                return !(fields.Row.DeferredAlter && fields.Row.DesiredState == EState::Done);
            },
            [](TStateFields& fields) {
                if (fields.CheckAlterDone()) {
                    fields.SetState(fields.Row.DesiredState);
                }
            },
            [](TReplicationAggregate& aggregate) { aggregate.CompleteTransition(); }},
        {"failure", [](const TStateFields&) { return true; },
            [](TStateFields& fields) { fields.SetState(EState::Error, "failure"); },
            [](TReplicationAggregate& aggregate) { aggregate.RegisterFailure("failure"); }},
        {"recover", [](const TStateFields& fields) { return fields.Row.State == EState::Error; },
            [](TStateFields& fields) { fields.SetState(EState::Ready); },
            [](TReplicationAggregate& aggregate) { aggregate.RecoverFromFailure(); }},
        {"recover paused", [](const TStateFields& fields) {
                return fields.Row.State == EState::Error && fields.Row.DesiredState == EState::Paused;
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

    explicit TFixture(
            const TReplicationStateRow& state,
            const TString& issue = {},
            const std::optional<TReplicationStatusRow>& status = std::nullopt)
        : TFixture()
    {
        Aggregate.Restore(state, issue, status);
    }
};

void CheckSameState(const TStateFields& fields, const TFixture& fixture, const TString& path) {
    const auto& [replication, aggregate] = fixture;
    UNIT_ASSERT_C(aggregate.GetStateRow() == fields.Row, path);
    UNIT_ASSERT_VALUES_EQUAL_C(replication->GetState(), fields.Row.State, path);
    UNIT_ASSERT_VALUES_EQUAL_C(replication->GetDesiredState(), fields.Row.DesiredState, path);
    UNIT_ASSERT_VALUES_EQUAL_C(replication->GetIssue(), fields.Issue, path);

    const TFixture restored(aggregate.GetStateRow(), replication->GetIssue(), aggregate.GetStatusRow());
    UNIT_ASSERT_C(restored.Aggregate.GetStatusRow() == aggregate.GetStatusRow(), path);
    UNIT_ASSERT_C(restored.Aggregate.GetStateRow() == aggregate.GetStateRow(), path);
    UNIT_ASSERT_VALUES_EQUAL_C(restored.Replication->GetIssue(), replication->GetIssue(), path);
}

void CheckAllSteps(
        const TReplicationStateRow& initial,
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
            const TReplicationStateRow initial{.State = state, .DesiredState = state};
            TVector<const TStep*> steps;

            // when, then
            CheckAllSteps(initial, {.Row = initial}, steps, 5);
        }
    }

    Y_UNIT_TEST(ShouldRestoreEveryStateWrittenByOlderVersion) {
        for (const auto state : {EState::Ready, EState::Paused, EState::Error}) {
            for (const auto desiredState : {EState::Ready, EState::Paused, EState::Done}) {
                for (const bool deferredAlter : {false, true}) {
                    // given
                    const TReplicationStateRow saved{
                        .State = state,
                        .DesiredState = desiredState,
                        .DeferredAlter = deferredAlter,
                    };

                    // when
                    const TFixture fixture(saved, "failure");

                    // then
                    UNIT_ASSERT(fixture.Aggregate.GetStateRow() == saved);
                    UNIT_ASSERT_VALUES_EQUAL(fixture.Replication->GetIssue(), state == EState::Error ? "failure" : "");
                }
            }
        }
    }

    Y_UNIT_TEST(ShouldRestoreSavedStatusWhenStateFieldsCannotExpressIt) {
        // given
        TFixture fixture;
        fixture.Aggregate.Pause();
        fixture.Aggregate.RegisterUnfinishedWork();
        fixture.Aggregate.Resume();

        // when
        TFixture restored(fixture.Aggregate.GetStateRow(), {}, fixture.Aggregate.GetStatusRow());

        // then
        UNIT_ASSERT_VALUES_EQUAL(restored.Aggregate.GetStatus(), EReplicationStatus::PauseInitiated);
        UNIT_ASSERT(restored.Aggregate.GetStatusRow().ResumeRequested);
    }

    Y_UNIT_TEST(ShouldTrustStateFieldsWhenOlderVersionChangedThem) {
        // given
        const TReplicationStateRow changedByOlderVersion{
            .State = EState::Paused,
            .DesiredState = EState::Paused,
        };
        const auto savedBeforeRollback = TFixture().Aggregate.GetStatusRow();

        // when
        TFixture restored(changedByOlderVersion, {}, savedBeforeRollback);

        // then
        UNIT_ASSERT_VALUES_EQUAL(restored.Aggregate.GetStatus(), EReplicationStatus::Paused);
    }

    Y_UNIT_TEST(ShouldTrustStateFieldsWhenSavedStatusIsUnknown) {
        // given
        const TReplicationStateRow saved{
            .State = EState::Ready,
            .DesiredState = EState::Done,
            .DeferredAlter = true,
        };
        const TReplicationStatusRow savedByNewerVersion{.Status = 200, .OriginStatus = 200};

        // when
        TFixture restored(saved, {}, savedByNewerVersion);

        // then
        UNIT_ASSERT_VALUES_EQUAL(restored.Aggregate.GetStatus(), EReplicationStatus::DoneInitiated);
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
        TFixture fixture({.State = EState::Paused, .DesiredState = EState::Paused});

        // when
        fixture.Aggregate.Resume();
        fixture.Aggregate.RegisterUnfinishedWork();

        // then
        UNIT_ASSERT(!fixture.Aggregate.ExtractStatusChange());
        fixture.Aggregate.RegisterWorkFinished();
        UNIT_ASSERT(fixture.Aggregate.ExtractStatusChange() == EReplicationStatus::Running);
    }

    Y_UNIT_TEST(ShouldStayPauseInitiatedWhenResumeWaitsForUnfinishedWork) {
        // given
        TFixture fixture;
        fixture.Aggregate.Pause();
        fixture.Aggregate.RegisterUnfinishedWork();
        fixture.Aggregate.ExtractStatusChange();

        // when
        fixture.Aggregate.Resume();

        // then
        UNIT_ASSERT(!fixture.Aggregate.ExtractStatusChange());
        fixture.Aggregate.RegisterWorkFinished();
        UNIT_ASSERT(fixture.Aggregate.ExtractStatusChange() == EReplicationStatus::Running);
    }

    Y_UNIT_TEST(ShouldReportOnlyLastStatusWhenItChangesTwice) {
        // given
        TFixture fixture;

        // when
        fixture.Aggregate.Finish();
        fixture.Aggregate.RegisterUnfinishedWork();

        // then
        UNIT_ASSERT(fixture.Aggregate.ExtractStatusChange() == EReplicationStatus::DoneInitiated);
        UNIT_ASSERT(!fixture.Aggregate.ExtractStatusChange());
    }

    Y_UNIT_TEST(ShouldReportNothingWhenReplicationIsRestored) {
        // given
        const TReplicationStateRow saved{
            .State = EState::Error,
            .DesiredState = EState::Done,
            .DeferredAlter = true,
        };

        // when
        TFixture restored(saved, "failure");

        // then
        UNIT_ASSERT(!restored.Aggregate.ExtractStatusChange());
    }

    Y_UNIT_TEST(ShouldAbsorbFailureWhenReplicationFailsByItself) {
        // given
        TFixture fixture;

        // when
        fixture.Replication->SetState(EState::Error, "no database");

        // then
        UNIT_ASSERT_VALUES_EQUAL(fixture.Aggregate.GetStatus(), EReplicationStatus::Error);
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
