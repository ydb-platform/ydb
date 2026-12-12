#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NYdb;

Y_UNIT_TEST_SUITE(ReplicationDescription) {
    using TDescription = NReplication::TReplicationDescription;
    using EKind = TDescription::EAvailabilityPeriodKind;

    Y_UNIT_TEST(AvailabilityPeriodUnknown) {
        const TDescription desc{Ydb::Replication::DescribeReplicationResult()};
        UNIT_ASSERT(desc.GetAvailabilityPeriodKind() == EKind::Unknown);
        UNIT_ASSERT(!desc.GetAvailabilityPeriod());
    }

    Y_UNIT_TEST(AvailabilityPeriodUnlimited) {
        Ydb::Replication::DescribeReplicationResult proto;
        proto.mutable_availability_period()->mutable_unlimited();
        const TDescription desc(proto);
        UNIT_ASSERT(desc.GetAvailabilityPeriodKind() == EKind::Unlimited);
        UNIT_ASSERT(!desc.GetAvailabilityPeriod());
    }

    Y_UNIT_TEST(AvailabilityPeriodFinite) {
        Ydb::Replication::DescribeReplicationResult proto;
        auto& duration = *proto.mutable_availability_period()->mutable_duration();
        duration.set_seconds(10);
        duration.set_nanos(1000000);
        const TDescription desc(proto);
        UNIT_ASSERT(desc.GetAvailabilityPeriodKind() == EKind::Finite);
        UNIT_ASSERT_VALUES_EQUAL(*desc.GetAvailabilityPeriod(), TDuration::MilliSeconds(10001));
    }

    Y_UNIT_TEST(AvailabilityPeriodFiniteBounds) {
        Ydb::Replication::DescribeReplicationResult proto;
        auto& duration = *proto.mutable_availability_period()->mutable_duration();
        duration.set_nanos(1);
        const TDescription submillisecond(proto);
        UNIT_ASSERT(submillisecond.GetAvailabilityPeriodKind() == EKind::Finite);
        UNIT_ASSERT_VALUES_EQUAL(*submillisecond.GetAvailabilityPeriod(), TDuration::MilliSeconds(1));
        duration.set_seconds(315576000000LL);
        duration.set_nanos(999000000);
        const TDescription maximum(proto);
        UNIT_ASSERT(maximum.GetAvailabilityPeriodKind() == EKind::Finite);
        UNIT_ASSERT_VALUES_EQUAL(*maximum.GetAvailabilityPeriod(),
            TDuration::Seconds(315576000000ULL) + TDuration::MilliSeconds(999));
    }

    Y_UNIT_TEST(AvailabilityPeriodInvalid) {
        Ydb::Replication::DescribeReplicationResult proto;
        proto.mutable_availability_period();
        const auto check = [&] {
            const TDescription desc(proto);
            UNIT_ASSERT(desc.GetAvailabilityPeriodKind() == EKind::Invalid);
            UNIT_ASSERT(!desc.GetAvailabilityPeriod());
        };
        check();
        auto& duration = *proto.mutable_availability_period()->mutable_duration();
        check();
        duration.set_seconds(-1);
        check();
        duration.set_seconds(0);
        duration.set_nanos(-1);
        check();
        duration.set_seconds(1);
        check();
        duration.set_nanos(1000000000);
        check();
        duration.set_nanos(0);
        duration.set_seconds(9223372036854775807LL);
        check();
        duration.set_seconds(315576000000LL);
        duration.set_nanos(999999999);
        check();
    }

    Y_UNIT_TEST(SchemaSyncAbsent) {
        const TDescription desc{Ydb::Replication::DescribeReplicationResult()};
        UNIT_ASSERT(!desc.GetSchemaSync());
    }

    Y_UNIT_TEST(SchemaSyncTableKind) {
        using TObject = Ydb::Replication::DescribeReplicationResult::SchemaSync::Object;
        Ydb::Replication::DescribeReplicationResult proto;
        proto.mutable_schema_sync()->add_objects()->set_kind(TObject::KIND_TABLE);
        const TDescription desc(proto);
        UNIT_ASSERT(desc.GetSchemaSync()->Objects[0].Kind == TDescription::TSchemaSyncObject::EKind::Table);
    }

    Y_UNIT_TEST(SchemaSync) {
        using TObject = Ydb::Replication::DescribeReplicationResult::SchemaSync::Object;
        Ydb::Replication::DescribeReplicationResult proto;
        auto& sync = *proto.mutable_schema_sync();
        sync.set_initial_round_done(true);
        sync.mutable_last_round_time()->set_seconds(100);
        sync.mutable_round_issues()->Add()->set_message("listing failed");
        sync.set_object_count(3);
        auto& object = *sync.add_objects();
        object.set_source_path("/src/a");
        object.set_destination_path("/dst/a");
        object.set_state(TObject::STATE_BLOCKED);
        object.add_issues()->set_message("occupied");
        object.set_kind(TObject::KIND_TOPIC);
        sync.add_objects()->set_state(TObject::STATE_DROPPING);
        sync.add_not_replicated("/src/a/by_vector");

        const TDescription desc(proto);
        const auto& schemaSync = desc.GetSchemaSync();
        UNIT_ASSERT(schemaSync);
        UNIT_ASSERT(schemaSync->InitialRoundDone);
        UNIT_ASSERT_VALUES_EQUAL(*schemaSync->LastRoundTime, TInstant::Seconds(100));
        UNIT_ASSERT(!schemaSync->LastWalkTime);
        UNIT_ASSERT_VALUES_EQUAL(schemaSync->RoundIssues.Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(schemaSync->RoundIssues.begin()->GetMessage(), "listing failed");
        UNIT_ASSERT_VALUES_EQUAL(schemaSync->ObjectCount, 3);
        UNIT_ASSERT_VALUES_EQUAL(schemaSync->Objects.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(schemaSync->Objects[0].SrcPath, "/src/a");
        UNIT_ASSERT_VALUES_EQUAL(schemaSync->Objects[0].DstPath, "/dst/a");
        UNIT_ASSERT(schemaSync->Objects[0].State == TDescription::TSchemaSyncObject::EState::Blocked);
        UNIT_ASSERT_VALUES_EQUAL(schemaSync->Objects[0].Issues.Size(), 1);
        UNIT_ASSERT(schemaSync->Objects[0].Kind == TDescription::TSchemaSyncObject::EKind::Topic);
        UNIT_ASSERT(schemaSync->Objects[1].State == TDescription::TSchemaSyncObject::EState::Dropping);
        UNIT_ASSERT(schemaSync->Objects[1].Kind == TDescription::TSchemaSyncObject::EKind::Unspecified);
        UNIT_ASSERT_VALUES_EQUAL(schemaSync->NotReplicated.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(schemaSync->NotReplicated[0], "/src/a/by_vector");
    }
} // Y_UNIT_TEST_SUITE(ReplicationDescription)
