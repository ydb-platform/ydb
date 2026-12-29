#include <ydb/public/lib/ydb_cli/dump/util/replication_utils.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/public/udf/udf_data_type.h>

#include <util/string/builder.h>

namespace NYdb::NDump {

Y_UNIT_TEST_SUITE(ReplicationDump) {
    TString Query(const Ydb::Replication::DescribeReplicationResult& proto) {
        return BuildCreateReplicationQuery("/Root", "/backup", "replication", NReplication::TReplicationDescription(proto));
    }

    Y_UNIT_TEST(RestoreMovesLocalDestinationAndPasswordSecretButKeepsRemoteSource) {
        Ydb::Replication::DescribeReplicationResult proto;
        auto& connection = *proto.mutable_connection_params();
        connection.set_endpoint("source.example:2135");
        connection.set_enable_ssl(true);
        connection.set_database("/Source");
        connection.mutable_static_credentials()->set_user("reader");
        connection.mutable_static_credentials()->set_password_secret_name("/Root/password");
        proto.mutable_row_consistency();
        auto& item = *proto.add_items();
        item.set_source_path("/Source/orders");
        item.set_destination_path("/Root/orders");

        auto query = BuildCreateReplicationQuery("/Root", "/Root", "mirror", NReplication::TReplicationDescription(proto));
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateAsyncReplicationQuery(query, "/Recovery", "/Recovery/mirror", issues),
            issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "`/Recovery/mirror`");
        UNIT_ASSERT_STRING_CONTAINS(query, "`/Source/orders`");
        UNIT_ASSERT_STRING_CONTAINS(query, "`/Recovery/orders`");
        UNIT_ASSERT_STRING_CONTAINS(query, "PASSWORD_SECRET_PATH = '/Recovery/password'");
        UNIT_ASSERT_STRING_CONTAINS(query, "grpcs://source.example:2135/?database=/Source");
    }

    Y_UNIT_TEST(TopicMirroringOptIn) {
        Ydb::Replication::DescribeReplicationResult proto;
        proto.mutable_connection_params()->set_endpoint("source.example:2135");
        proto.mutable_connection_params()->set_database("/Source");
        proto.mutable_global_consistency()->mutable_commit_interval()->set_seconds(10);
        auto* topic = proto.add_items();
        topic->set_source_path("/Source/topic");
        topic->set_destination_path("/Root/topic");
        UNIT_ASSERT(!Query(proto).Contains("ALLOW_ROW_CONSISTENCY_FOR_TOPICS"));

        proto.set_allow_row_consistency_for_topics(true);
        auto query = BuildCreateReplicationQuery("/Root", "/Root", "mirror", NReplication::TReplicationDescription(proto));
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateAsyncReplicationQuery(query, "/Recovery", "/Recovery/mirror", issues),
            issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "`/Source/topic` AS `/Recovery/topic`");
        UNIT_ASSERT_STRING_CONTAINS(query, "ALLOW_ROW_CONSISTENCY_FOR_TOPICS = TRUE");

        proto.mutable_row_consistency();
        UNIT_ASSERT_STRING_CONTAINS(Query(proto), "ALLOW_ROW_CONSISTENCY_FOR_TOPICS = TRUE");
    }

    Y_UNIT_TEST(AvailabilityPeriodUnlimited) {
        Ydb::Replication::DescribeReplicationResult proto;
        proto.mutable_availability_period()->mutable_unlimited();
        UNIT_ASSERT_STRING_CONTAINS(Query(proto), "AVAILABILITY_PERIOD = 'UNLIMITED'");
    }

    Y_UNIT_TEST(AvailabilityPeriodFinitePrecision) {
        Ydb::Replication::DescribeReplicationResult proto;
        auto& duration = *proto.mutable_availability_period()->mutable_duration();
        duration.set_nanos(1000000);
        UNIT_ASSERT_STRING_CONTAINS(Query(proto), "AVAILABILITY_PERIOD = Interval('PT0.001S')");
        duration.set_seconds(10);
        UNIT_ASSERT_STRING_CONTAINS(Query(proto), "AVAILABILITY_PERIOD = Interval('PT10.001S')");
        duration.set_nanos(0);
        UNIT_ASSERT_STRING_CONTAINS(Query(proto), "AVAILABILITY_PERIOD = Interval('PT10S')");
    }

    Y_UNIT_TEST(AvailabilityPeriodSqlIntervalBoundary) {
        using EKind = NReplication::TReplicationDescription::EAvailabilityPeriodKind;
        const auto lastValid = TDuration::MilliSeconds((NYql::NUdf::MAX_TIMESTAMP - 1) / 1000);
        Ydb::Replication::DescribeReplicationResult proto;
        auto& duration = *proto.mutable_availability_period()->mutable_duration();
        duration.set_seconds(lastValid.Seconds());
        duration.set_nanos(lastValid.NanoSecondsOfSecond());
        UNIT_ASSERT_STRING_CONTAINS(Query(proto), TStringBuilder()
            << "AVAILABILITY_PERIOD = Interval('PT" << lastValid.Seconds() << ".999S')");

        for (const auto value : {lastValid + TDuration::MicroSeconds(1),
                TDuration::MicroSeconds(NYql::NUdf::MAX_TIMESTAMP), TDuration::Days(100000)})
        {
            duration.set_seconds(value.Seconds());
            duration.set_nanos(value.NanoSecondsOfSecond());
            const NReplication::TReplicationDescription desc(proto);
            UNIT_ASSERT(desc.GetAvailabilityPeriodKind() == EKind::Finite);
            UNIT_ASSERT(!BuildCreateReplicationQuery("/Root", "/backup", "replication", desc).Contains("AVAILABILITY_PERIOD"));
        }
    }

    Y_UNIT_TEST(AvailabilityPeriodUnknownOrInvalidUsesDefault) {
        Ydb::Replication::DescribeReplicationResult proto;
        UNIT_ASSERT(!Query(proto).Contains("AVAILABILITY_PERIOD"));
        proto.mutable_availability_period();
        UNIT_ASSERT(!Query(proto).Contains("AVAILABILITY_PERIOD"));
        auto* duration = proto.mutable_availability_period()->mutable_duration();
        duration->set_seconds(-1);
        UNIT_ASSERT(!Query(proto).Contains("AVAILABILITY_PERIOD"));
        duration->set_seconds(0);
        UNIT_ASSERT(!Query(proto).Contains("AVAILABILITY_PERIOD"));
    }
}

}
