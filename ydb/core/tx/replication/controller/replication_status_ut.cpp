#include "replication.h"
#include "target_table.h"

#include <ydb/core/protos/replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>

#include <tuple>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(ReplicationStatus) {
    using EState = TReplication::EState;
    using EStatus = TReplication::EStatus;

    TReplication::TPtr MakeReplication() {
        return MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), NKikimrReplication::TReplicationConfig(), "/Root");
    }

    TReplication::ITarget* AddTable(TReplication& replication, const TString& name) {
        return replication.FindTarget(replication.AddTarget(TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>("/Root/" + name, "/Root/replica_" + name)));
    }

    Y_UNIT_TEST(ShouldRestoreFromStateFields) {
        struct TCase {
            EState State;
            EState DesiredState;
            bool DeferredAlter;
            EStatus Status;
        };
        for (const auto& [state, desiredState, deferredAlter, status] : TVector<TCase>{
            {EState::Ready, EState::Ready, false, EStatus::Running},
            {EState::Ready, EState::Ready, true, EStatus::Running},
            {EState::Paused, EState::Ready, false, EStatus::Running},
            {EState::Paused, EState::Ready, true, EStatus::Running},
            {EState::Ready, EState::Paused, false, EStatus::PauseInitiated},
            {EState::Ready, EState::Paused, true, EStatus::PauseInitiated},
            {EState::Paused, EState::Paused, false, EStatus::Paused},
            {EState::Paused, EState::Paused, true, EStatus::Paused},
            {EState::Ready, EState::Done, false, EStatus::Finishing},
            {EState::Ready, EState::Done, true, EStatus::DoneInitiated},
            {EState::Paused, EState::Done, false, EStatus::Finishing},
            {EState::Paused, EState::Done, true, EStatus::DoneInitiated},
            {EState::Done, EState::Done, false, EStatus::Done},
            {EState::Removing, EState::Ready, false, EStatus::Removing},
            {EState::Error, EState::Done, true, EStatus::Error},
        }) {
            // given
            const auto replication = MakeReplication();

            // when
            replication->Restore(state, desiredState, deferredAlter, {});

            // then
            UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), status);
            UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), state);
            UNIT_ASSERT_VALUES_EQUAL(replication->GetDesiredState(), desiredState);
            UNIT_ASSERT_VALUES_EQUAL(replication->HasDeferredAlter(), deferredAlter);
        }
    }

    Y_UNIT_TEST(ShouldBeDoneOnlyWhenEveryTargetIsAltered) {
        // given
        const auto replication = MakeReplication();
        auto* first = AddTable(*replication, "first");
        auto* second = AddTable(*replication, "second");
        first->SetDstState(TReplication::EDstState::Alter);
        second->SetDstState(TReplication::EDstState::Alter);
        replication->Finish();

        // when
        first->SetDstState(TReplication::EDstState::Done);

        // then
        UNIT_ASSERT(!replication->CompleteAlter());
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Finishing);
        second->SetDstState(TReplication::EDstState::Done);
        UNIT_ASSERT(replication->CompleteAlter());
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Done);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), EState::Done);
    }

    Y_UNIT_TEST(ShouldStartFinishingWhenDeferredDoneResumes) {
        // given
        const auto replication = MakeReplication();
        replication->Finish();
        replication->DeferAlter();
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::DoneInitiated);

        // when
        replication->ResumeDeferredAlter();

        // then
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Finishing);
    }

    Y_UNIT_TEST(ShouldPauseAndResume) {
        // given
        const auto replication = MakeReplication();

        // when, then
        replication->Pause();
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::PauseInitiated);
        UNIT_ASSERT(replication->CompleteAlter());
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Paused);
        replication->Resume();
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Running);
    }

    Y_UNIT_TEST(ShouldAcceptCommandAfterRecoveryFromFailure) {
        // given
        const auto replication = MakeReplication();
        replication->Finish();
        replication->RegisterFailure("failure");
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Error);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetIssue(), "failure");
        UNIT_ASSERT(!replication->CompleteAlter());

        // when
        replication->RecoverFromFailure();
        replication->Finish();

        // then
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Finishing);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetIssue(), "");
    }

    Y_UNIT_TEST(ShouldRecoverPausedFromFailure) {
        // given
        const auto replication = MakeReplication();
        replication->Pause();
        replication->RegisterFailure("failure");

        // when
        replication->RecoverPausedFromFailure();

        // then
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Paused);
    }

    Y_UNIT_TEST(ShouldRejectPauseAndResumeAfterDone) {
        for (const auto& [state, deferredAlter, status] : TVector<std::tuple<EState, bool, EStatus>>{
            {EState::Ready, true, EStatus::DoneInitiated},
            {EState::Ready, false, EStatus::Finishing},
            {EState::Done, false, EStatus::Done},
        }) {
            // given
            const auto replication = MakeReplication();
            replication->Restore(state, EState::Done, deferredAlter, {});

            // when, then
            UNIT_ASSERT(replication->Pause());
            UNIT_ASSERT(replication->Resume());
            UNIT_ASSERT(!replication->Finish());
            UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), status);
        }
    }

    Y_UNIT_TEST(ShouldRejectEverythingWhileRemoving) {
        // given
        const auto replication = MakeReplication();
        replication->Remove();

        // when
        const auto error = replication->RegisterFailure("failure");

        // then
        UNIT_ASSERT(error);
        UNIT_ASSERT_VALUES_EQUAL(*error, "Cannot change replication status from Removing to Error");
        UNIT_ASSERT(replication->RecoverFromFailure());
        UNIT_ASSERT(replication->Pause());
        UNIT_ASSERT(replication->Resume());
        UNIT_ASSERT(replication->Finish());
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Removing);
    }

    Y_UNIT_TEST(ShouldChangeStateFieldsEvenWhenStatusIsRejected) {
        // given
        const auto replication = MakeReplication();
        replication->Remove();

        // when
        replication->RegisterFailure("failure");

        // then
        UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), EState::Error);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetIssue(), "failure");
    }

    Y_UNIT_TEST(ShouldForgetDeferredAlterWhenRemoved) {
        // given
        const auto replication = MakeReplication();
        replication->Finish();
        replication->DeferAlter();

        // when
        replication->Remove();

        // then
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Removing);
        UNIT_ASSERT(!replication->HasDeferredAlter());
    }
}

}
