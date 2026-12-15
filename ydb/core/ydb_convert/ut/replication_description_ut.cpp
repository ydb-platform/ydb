#include <ydb/core/ydb_convert/replication_description.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr;

Y_UNIT_TEST_SUITE(ReplicationDescription) {
    Y_UNIT_TEST(AvailabilityPeriodPresence) {
        NKikimrReplication::TEvDescribeReplicationResult controller;
        NKikimrSchemeOp::TReplicationDescription scheme;
        scheme.MutableConfig()->MutableSpecific();
        const auto check = [&] {
            Ydb::Replication::DescribeReplicationResult fromController;
            FillReplicationDescription(fromController, controller);
            Ydb::Replication::DescribeReplicationResult fromScheme;
            Ydb::StatusIds_StatusCode status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(FillReplicationDescription(fromScheme, scheme, NKikimrSchemeOp::TDirEntry(), status, error), error);
            UNIT_ASSERT_VALUES_EQUAL(fromController.has_availability_period(), controller.HasAvailabilityPeriod());
            UNIT_ASSERT_VALUES_EQUAL(fromScheme.has_availability_period(), scheme.GetConfig().HasAvailabilityPeriod());
            UNIT_ASSERT_VALUES_EQUAL(fromController.availability_period().SerializeAsString(),
                fromScheme.availability_period().SerializeAsString());
            return fromController;
        };
        UNIT_ASSERT(!check().has_availability_period());
        controller.MutableAvailabilityPeriod()->MutableUnlimited();
        scheme.MutableConfig()->MutableAvailabilityPeriod()->CopyFrom(controller.GetAvailabilityPeriod());
        UNIT_ASSERT(check().availability_period().has_unlimited());
        auto& duration = *controller.MutableAvailabilityPeriod()->MutableDuration();
        duration.set_seconds(10);
        duration.set_nanos(1000000);
        scheme.MutableConfig()->MutableAvailabilityPeriod()->CopyFrom(controller.GetAvailabilityPeriod());
        UNIT_ASSERT_VALUES_EQUAL(check().availability_period().duration().SerializeAsString(), duration.SerializeAsString());
        controller.MutableAvailabilityPeriod()->Clear();
        scheme.MutableConfig()->MutableAvailabilityPeriod()->Clear();
        Ydb::Replication::DescribeReplicationResult reused;
        reused.mutable_availability_period()->mutable_unlimited();
        NKikimrReplication::TEvDescribeReplicationResult legacyController;
        FillReplicationDescription(reused, legacyController);
        UNIT_ASSERT(!reused.has_availability_period());
        reused.mutable_availability_period()->mutable_unlimited();
        NKikimrSchemeOp::TReplicationDescription legacyScheme;
        legacyScheme.MutableConfig()->MutableSpecific();
        Ydb::StatusIds_StatusCode status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT(FillReplicationDescription(reused, legacyScheme, NKikimrSchemeOp::TDirEntry(), status, error));
        UNIT_ASSERT(!reused.has_availability_period());
        const auto invalid = check();
        UNIT_ASSERT(invalid.has_availability_period());
        UNIT_ASSERT(invalid.availability_period().value_case() == Ydb::Replication::AvailabilityPeriod::VALUE_NOT_SET);
    }

    Y_UNIT_TEST(SchemaSync) {
        using TObject = Ydb::Replication::DescribeReplicationResult::SchemaSync::Object;
        NKikimrReplication::TEvDescribeReplicationResult controller;
        Ydb::Replication::DescribeReplicationResult out;
        out.mutable_schema_sync()->set_object_count(1);
        FillReplicationDescription(out, controller);
        UNIT_ASSERT(!out.has_schema_sync());

        auto& state = *controller.MutableSchemaSync();
        state.SetEnabled(true);
        FillReplicationDescription(out, controller);
        UNIT_ASSERT(out.has_schema_sync());
        UNIT_ASSERT(!out.schema_sync().has_last_round_time());
        UNIT_ASSERT_VALUES_EQUAL(out.schema_sync().round_issues_size(), 0);

        state.SetInitialRoundDone(true);
        state.MutableLastRoundTime()->set_seconds(100);
        state.MutableLastWalkTime()->set_seconds(50);
        state.SetVersion(42);
        state.SetRoundIssue("listing failed");
        state.SetObjectCount(3);
        auto& blocked = *state.AddObjects();
        blocked.SetSrcPath("/src/a");
        blocked.SetDstPath("/dst/a");
        blocked.SetState(NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED);
        blocked.SetTargetId(7);
        blocked.SetIssue("occupied");
        blocked.SetKind(NKikimrReplication::TSchemaSyncState::OBJECT_KIND_TOPIC);
        auto& dropping = *state.AddObjects();
        dropping.SetSrcPath("/src/b");
        dropping.SetDstPath("/dst/b");
        dropping.SetState(NKikimrReplication::TSchemaSyncState::OBJECT_STATE_DROPPING);
        dropping.SetKind(NKikimrReplication::TSchemaSyncState::OBJECT_KIND_TABLE);
        auto& legacy = *state.AddObjects();
        legacy.SetSrcPath("/src/c");
        legacy.SetState(NKikimrReplication::TSchemaSyncState::OBJECT_STATE_PENDING);
        auto& unknown = *state.AddObjects();
        unknown.SetSrcPath("/src/d");
        unknown.SetState(NKikimrReplication::TSchemaSyncState::OBJECT_STATE_PENDING);
        unknown.SetKind(NKikimrReplication::TSchemaSyncState::OBJECT_KIND_UNSPECIFIED);
        state.AddNotReplicated("/src/a/by_vector");
        auto& details = *state.AddNotReplicatedDetails();
        details.SetPath("/src/a/by_vector");
        details.SetReason("unsupported");

        out.Clear();
        FillReplicationDescription(out, controller);
        const auto& sync = out.schema_sync();
        UNIT_ASSERT(sync.initial_round_done());
        UNIT_ASSERT_VALUES_EQUAL(sync.last_round_time().seconds(), 100);
        UNIT_ASSERT_VALUES_EQUAL(sync.last_walk_time().seconds(), 50);
        UNIT_ASSERT_VALUES_EQUAL(sync.round_issues_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sync.round_issues(0).message(), "listing failed");
        UNIT_ASSERT_VALUES_EQUAL(sync.object_count(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sync.objects_size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sync.objects(0).source_path(), "/src/a");
        UNIT_ASSERT_VALUES_EQUAL(sync.objects(0).destination_path(), "/dst/a");
        UNIT_ASSERT_EQUAL(sync.objects(0).state(), TObject::STATE_BLOCKED);
        UNIT_ASSERT_VALUES_EQUAL(sync.objects(0).issues_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sync.objects(0).issues(0).message(), "occupied");
        UNIT_ASSERT_EQUAL(sync.objects(0).kind(), TObject::KIND_TOPIC);
        UNIT_ASSERT_EQUAL(sync.objects(1).state(), TObject::STATE_DROPPING);
        UNIT_ASSERT_VALUES_EQUAL(sync.objects(1).issues_size(), 0);
        UNIT_ASSERT_EQUAL(sync.objects(1).kind(), TObject::KIND_TABLE);
        UNIT_ASSERT_EQUAL(sync.objects(2).state(), TObject::STATE_PENDING);
        UNIT_ASSERT_EQUAL(sync.objects(2).kind(), TObject::KIND_TABLE); // no kind: an older controller, tables only
        UNIT_ASSERT_EQUAL(sync.objects(3).kind(), TObject::KIND_UNSPECIFIED);
        UNIT_ASSERT_VALUES_EQUAL(sync.not_replicated_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sync.not_replicated(0), "/src/a/by_vector");
        UNIT_ASSERT_VALUES_EQUAL(sync.not_replicated_details_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sync.not_replicated_details(0).path(), "/src/a/by_vector");
        UNIT_ASSERT_VALUES_EQUAL(sync.not_replicated_details(0).reason(), "unsupported");
    }
}
