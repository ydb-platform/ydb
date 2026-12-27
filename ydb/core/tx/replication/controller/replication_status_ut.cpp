#include "replication.h"
#include "target_table.h"

#include <ydb/core/protos/replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(ReplicationStatus) {
    using EState = TReplication::EState;
    using EDstState = TReplication::EDstState;
    using EStatus = TReplication::EStatus;

    TReplication::TPtr CreateReplication(EState initialState = EState::Ready) {
        return MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), NKikimrReplication::TReplicationConfig(),
            TString("/Root"), initialState);
    }

    TReplication::TPtr LoadReplication(EState state, EState desiredState) {
        return MakeIntrusive<TReplication>(ui64(1), TPathId(1, 2), TString(), TString("/Root"), state, desiredState, TString());
    }

    TReplication::ITarget* AddTable(TReplication& replication) {
        return replication.FindTarget(replication.AddTarget(TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>("/Root/table", "/Root/replica")));
    }

    Y_UNIT_TEST(ShouldDetermineStatusWhenLoaded) {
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
            {EState::Paused, EState::Done, EStatus::DoneInitiated},
            {EState::Done, EState::Done, EStatus::Done},
            {EState::Removing, EState::Ready, EStatus::Removing},
            {EState::Error, EState::Done, EStatus::Error},
        }) {
            // given, when
            const auto replication = LoadReplication(state, desiredState);

            // then
            UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), status);
            UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), state);
            UNIT_ASSERT_VALUES_EQUAL(replication->GetDesiredState(), desiredState);
        }
    }

    Y_UNIT_TEST(ShouldBeCreatingUntilEveryTargetIsCreated) {
        for (const auto& [initialState, status] : TVector<std::pair<EState, EStatus>>{
            {EState::Ready, EStatus::Running},
            {EState::Paused, EStatus::Paused},
        }) {
            // given
            const auto replication = CreateReplication(initialState);
            UNIT_ASSERT(replication->RegisterCreated());
            auto* table = AddTable(*replication);
            UNIT_ASSERT(replication->RegisterCreated());
            UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Creating);

            // when
            table->SetDstState(EDstState::Ready);

            // then
            UNIT_ASSERT(!replication->RegisterCreated());
            UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), status);
        }
    }

    Y_UNIT_TEST(ShouldRunRequestAfterCreation) {
        // given
        const auto replication = CreateReplication();
        auto* table = AddTable(*replication);

        // when
        UNIT_ASSERT(!replication->RegisterDoneRequest());

        // then
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Creating);
        table->SetDstState(EDstState::Ready);
        UNIT_ASSERT(!replication->RegisterCreated());
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::DoneInitiated);
    }

    Y_UNIT_TEST(ShouldReturnToCreatingAfterError) {
        // given
        const auto replication = CreateReplication(EState::Paused);
        replication->RegisterError("failure");

        // when
        UNIT_ASSERT(!replication->RegisterRetryRequest());

        // then
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Creating);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), EState::Paused);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetIssue(), "");
    }

    Y_UNIT_TEST(ShouldPauseOnlyWhenEveryTargetIsAltered) {
        // given
        const auto replication = LoadReplication(EState::Ready, EState::Ready);
        auto* table = AddTable(*replication);
        UNIT_ASSERT(!replication->RegisterPauseRequest());
        table->SetDstState(EDstState::Alter);
        UNIT_ASSERT(replication->RegisterAltered());
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::PauseInitiated);

        // when
        table->SetDstState(EDstState::Paused);

        // then
        UNIT_ASSERT(!replication->RegisterAltered());
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Paused);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), EState::Paused);
    }

    Y_UNIT_TEST(ShouldRunLastRequestAfterPause) {
        // given
        const auto resumed = LoadReplication(EState::Ready, EState::Paused);
        const auto done = LoadReplication(EState::Ready, EState::Paused);
        const auto paused = LoadReplication(EState::Ready, EState::Paused);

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
            UNIT_ASSERT(!replication->RegisterAltered());
            UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), status);
        }
    }

    Y_UNIT_TEST(ShouldRejectPauseAndStandByAfterDone) {
        for (const auto state : {EState::Ready, EState::Done}) {
            // given
            const auto replication = LoadReplication(state, EState::Done);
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
        const auto replication = LoadReplication(EState::Ready, EState::Ready);
        UNIT_ASSERT(!replication->RegisterDropRequest());

        // when
        const auto error = replication->RegisterError("failure");

        // then
        UNIT_ASSERT(error);
        UNIT_ASSERT_VALUES_EQUAL(*error, "Cannot change replication status from Removing to Error");
        UNIT_ASSERT_VALUES_EQUAL(replication->GetStatus(), EStatus::Removing);
        UNIT_ASSERT_VALUES_EQUAL(replication->GetState(), EState::Error);
    }
}

}
