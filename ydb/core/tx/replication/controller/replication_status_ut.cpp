#include "replication.h"
#include "target_table.h"

#include <ydb/core/protos/replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(ReplicationStatus) {
    using EState = TReplication::EState;
    using EStatus = TReplication::EStatus;

    TReplication::TPtr MakeReplication(EState state = EState::Ready, EState desiredState = EState::Ready) {
        return MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), NKikimrReplication::TReplicationConfig(),
            TString("/Root"), TReplication::TSavedState{.State = state, .DesiredState = desiredState, .Issue = {}});
    }

    Y_UNIT_TEST(ShouldDetermineStatusFromSavedState) {
        struct TCase {
            EState State;
            EState DesiredState;
            EStatus Status;
        };
        for (const auto& [state, desiredState, status] : TVector<TCase>{
            {EState::Ready, EState::Ready, EStatus::Running},
            {EState::Paused, EState::Ready, EStatus::Running},
            {EState::Ready, EState::Paused, EStatus::PauseInitiated},
            {EState::Paused, EState::Paused, EStatus::Paused},
            {EState::Ready, EState::Done, EStatus::DoneInitiated},
            {EState::Paused, EState::Done, EStatus::DoneInitiated},
            {EState::Done, EState::Done, EStatus::Done},
            {EState::Removing, EState::Ready, EStatus::Removing},
            {EState::Error, EState::Done, EStatus::Error},
        }) {
            // given, when
            const auto replication = MakeReplication(state, desiredState);

            // then
            UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), status);
            UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), state);
            UNIT_ASSERT_VALUES_EQUAL(replication->GetDesiredState(), desiredState);
        }
    }

    Y_UNIT_TEST(ShouldPauseOnlyWhenTargetsAreAltered) {
        // given
        const auto replication = MakeReplication();
        auto* target = replication->FindTarget(replication->AddTarget(TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>("/Root/table", "/Root/replica")));
        target->SetDstState(TReplication::EDstState::Alter);

        // when
        UNIT_ASSERT(!replication->RegisterPauseRequest());

        // then
        UNIT_ASSERT(replication->RegisterTargetsAltered());
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::PauseInitiated);
        target->SetDstState(TReplication::EDstState::Paused);
        UNIT_ASSERT(!replication->RegisterTargetsAltered());
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Paused);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), EState::Paused);
    }

    Y_UNIT_TEST(ShouldRunLastRequestAfterPause) {
        // given
        const auto resumed = MakeReplication(EState::Ready, EState::Paused);
        const auto done = MakeReplication(EState::Ready, EState::Paused);
        const auto paused = MakeReplication(EState::Ready, EState::Paused);

        // when
        resumed->RegisterStandByRequest();
        done->RegisterStandByRequest();
        done->RegisterDoneRequest();
        paused->RegisterStandByRequest();
        paused->RegisterPauseRequest();

        // then
        for (const auto& [replication, status] : TVector<std::pair<TReplication::TPtr, EStatus>>{
            {resumed, EStatus::Running},
            {done, EStatus::Done},
            {paused, EStatus::Paused},
        }) {
            UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::PauseInitiated);
            UNIT_ASSERT(!replication->RegisterTargetsAltered());
            UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), status);
        }
    }

    Y_UNIT_TEST(ShouldForgetNextRequestWhenPauseFails) {
        // given
        const auto replication = MakeReplication(EState::Ready, EState::Paused);
        replication->RegisterStandByRequest();

        // when
        replication->RegisterError("failure");

        // then
        replication->RegisterPauseRequest();
        replication->RegisterTargetsAltered();
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Paused);
    }

    Y_UNIT_TEST(ShouldRejectPauseAndStandByAfterDone) {
        for (const auto state : {EState::Ready, EState::Done}) {
            // given
            const auto replication = MakeReplication(state, EState::Done);
            const auto status = replication->GetStatus();

            // when, then
            UNIT_ASSERT(replication->RegisterPauseRequest());
            UNIT_ASSERT(replication->RegisterStandByRequest());
            UNIT_ASSERT(!replication->RegisterDoneRequest());
            UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), status);
        }
    }

    Y_UNIT_TEST(ShouldRejectErrorWhileRemoving) {
        // given
        const auto replication = MakeReplication();
        UNIT_ASSERT(!replication->RegisterDropRequest());

        // when
        const auto error = replication->RegisterError("failure");

        // then
        UNIT_ASSERT(error);
        UNIT_ASSERT_VALUES_EQUAL(*error, "Cannot change replication status from Removing to Error");
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Removing);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), EState::Error);
        UNIT_ASSERT(!replication->RegisterDropRequest());
    }

    Y_UNIT_TEST(ShouldReturnToPausedWhenRetried) {
        // given
        const auto replication = MakeReplication(EState::Paused, EState::Paused);
        replication->RegisterError("failure");

        // when
        UNIT_ASSERT(!replication->RegisterRetryRequest());

        // then
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Paused);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), EState::Paused);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetIssue(), "");
    }

    Y_UNIT_TEST(ShouldRunRequestAfterError) {
        // given
        const auto replication = MakeReplication(EState::Error, EState::Ready);

        // when
        UNIT_ASSERT(!replication->RegisterDoneRequest());

        // then
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::DoneInitiated);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), EState::Ready);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetIssue(), "");
    }
}

}
