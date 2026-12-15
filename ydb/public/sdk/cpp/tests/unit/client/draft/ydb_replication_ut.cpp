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

    Y_UNIT_TEST(ChecksumPresenceAndRetainedComparison) {
        Ydb::Replication::DescribeReplicationResult proto;
        auto* item = proto.add_items();
        UNIT_ASSERT(!TDescription(proto).GetItems().at(0).ChecksumStatus);

        auto* status = item->mutable_checksum_status();
        const auto pending = TDescription(proto).GetItems().at(0).ChecksumStatus;
        UNIT_ASSERT(pending);
        UNIT_ASSERT(pending->LastResults.empty());

        status->set_status(Ydb::StatusIds::TIMEOUT);
        status->add_issues()->set_message("Source result did not arrive");
        status->mutable_finished_at()->set_seconds(10);
        auto* result = status->add_last_results();
        result->mutable_finished_at()->set_seconds(5);
        result->mutable_source()->set_row_count(3);
        result->mutable_source()->set_hash("0000000000000001");
        result->mutable_destination()->set_row_count(2);
        result->mutable_destination()->set_hash("0000000000000002");
        result->set_matches(false);

        const auto parsed = TDescription(proto).GetItems().at(0).ChecksumStatus;
        UNIT_ASSERT(parsed);
        UNIT_ASSERT_VALUES_EQUAL(parsed->Status, EStatus::TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL(parsed->FinishedAt, TInstant::Seconds(10));
        UNIT_ASSERT_STRING_CONTAINS(parsed->Issues.ToString(), "Source result did not arrive");
        UNIT_ASSERT_VALUES_EQUAL(parsed->LastResults.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(parsed->LastResults[0].FinishedAt, TInstant::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(parsed->LastResults[0].Source.RowCount, 3);
        UNIT_ASSERT_VALUES_EQUAL(parsed->LastResults[0].Destination.RowCount, 2);
        UNIT_ASSERT_VALUES_EQUAL(parsed->LastResults[0].Source.Hash, "0000000000000001");
        UNIT_ASSERT_VALUES_EQUAL(parsed->LastResults[0].Destination.Hash, "0000000000000002");
        UNIT_ASSERT(!parsed->LastResults[0].Matches);
        UNIT_ASSERT(!parsed->LastResults[0].SourceSnapshot);
        UNIT_ASSERT(!parsed->LastResults[0].DestinationSnapshot);
        UNIT_ASSERT(!parsed->LastResults[0].Algorithm);

        result->mutable_source_snapshot()->set_plan_step(90);
        result->mutable_source_snapshot()->set_tx_id(9);
        result->mutable_destination_snapshot()->set_plan_step(190);
        result->mutable_destination_snapshot()->set_tx_id(19);
        result->set_algorithm("CityHash64");
        auto* older = status->add_last_results();
        older->mutable_source_snapshot()->set_plan_step(80);
        older->mutable_source_snapshot()->set_tx_id(8);
        older->set_matches(true);
        older->set_algorithm("CityHash128");

        const auto history = TDescription(proto).GetItems().at(0).ChecksumStatus;
        UNIT_ASSERT_VALUES_EQUAL(history->LastResults.size(), 2);
        const auto& newest = history->LastResults[0];
        UNIT_ASSERT(newest.SourceSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(newest.SourceSnapshot->PlanStep, 90);
        UNIT_ASSERT_VALUES_EQUAL(newest.SourceSnapshot->TxId, 9);
        UNIT_ASSERT(newest.DestinationSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(newest.DestinationSnapshot->PlanStep, 190);
        UNIT_ASSERT_VALUES_EQUAL(newest.DestinationSnapshot->TxId, 19);
        UNIT_ASSERT_VALUES_EQUAL(*newest.Algorithm, "CityHash64");
        UNIT_ASSERT(!newest.Matches);
        UNIT_ASSERT_VALUES_EQUAL(history->LastResults[1].SourceSnapshot->PlanStep, 80);
        UNIT_ASSERT_VALUES_EQUAL(*history->LastResults[1].Algorithm, "CityHash128");
        UNIT_ASSERT(history->LastResults[1].Matches);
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

    Y_UNIT_TEST(RunningStateIssues) {
        Ydb::Replication::DescribeReplicationResult proto;
        proto.mutable_running();
        UNIT_ASSERT(TDescription(proto).GetRunningState().GetIssues().Empty());

        auto* issue = proto.mutable_running()->add_issues();
        issue->set_message("Schema sync degraded: 1 target(s) failed");
        issue->set_severity(static_cast<uint32_t>(NIssue::ESeverity::Warning));
        const TDescription desc(proto);
        UNIT_ASSERT(desc.GetState() == TDescription::EState::Running);
        const auto& issues = desc.GetRunningState().GetIssues();
        UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(issues.begin()->GetMessage(), "Schema sync degraded: 1 target(s) failed");
        UNIT_ASSERT(issues.begin()->GetSeverity() == NIssue::ESeverity::Warning);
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
        auto& details = *sync.add_not_replicated_details();
        details.set_path("/src/a/by_vector");
        details.set_reason("unsupported");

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
        UNIT_ASSERT_VALUES_EQUAL(schemaSync->NotReplicatedDetails.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(schemaSync->NotReplicatedDetails[0].Path, "/src/a/by_vector");
        UNIT_ASSERT_VALUES_EQUAL(schemaSync->NotReplicatedDetails[0].Reason, "unsupported");
    }

    Y_UNIT_TEST(SchemaSyncNotReplicatedFromOlderServer) {
        Ydb::Replication::DescribeReplicationResult proto;
        proto.mutable_schema_sync()->add_not_replicated("/src/a/by_vector");

        const TDescription desc(proto);
        const auto& details = desc.GetSchemaSync()->NotReplicatedDetails;
        UNIT_ASSERT_VALUES_EQUAL(details.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(details[0].Path, "/src/a/by_vector");
        UNIT_ASSERT(details[0].Reason.empty());
    }
} // Y_UNIT_TEST_SUITE(ReplicationDescription)
