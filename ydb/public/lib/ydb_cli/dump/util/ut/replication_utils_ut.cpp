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

    Y_UNIT_TEST(RestoreTransferWithCreateInLambda) {
        const TString preamble = R"(-- user comment
$mapper = ($msg) -> {
    /* CREATE TRANSFER `copy` */
    RETURN [<| k: $msg._offset, label: 'CREATE TRANSFER `copy`' |>];
};
)";
        TString query = "-- database: \"/Root\"\n-- backup root: \"/Root/src\"\n" + preamble +
                        "CREATE TRANSFER `copy` FROM `/Root/src/input` TO `/Root/src/output` USING $mapper;";
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateTransferQueryNoSecrets(query, "/Root", "/Root/dst", "/Root/dst/new`copy", issues), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(
            query, preamble + "CREATE TRANSFER `/Root/dst/new``copy` FROM `/Root/dst/input` TO `/Root/dst/output` USING $mapper;");
    }

    Y_UNIT_TEST(RestoreTransferKeepsArchivedDirectivesAsComments) {
        const TString headers = "-- database: \"/Root\"\n-- backup root: \"/Root/src\"\n";
        const TString preamble = "\n$mapper = ($msg) -> { RETURN [<| k: $msg._offset, label: '--!literal' |>]; };\n";
        for (const auto* comment : { "!ansi_lexer", "!syntax_v1", "! an ordinary comment" }) {
            TString query = headers + "\n  --" + comment + preamble +
                            "CREATE TRANSFER copy FROM `/Root/src/input` TO `/Root/src/output` USING $mapper;";
            NYql::TIssues issues;
            UNIT_ASSERT_C(RewriteCreateTransferQueryNoSecrets(query, "/Root", "/Root/dst", "/Root/dst/copy", issues), issues.ToString());
            UNIT_ASSERT_VALUES_EQUAL(query, TString("\n  -- ") + comment + preamble +
                "CREATE TRANSFER `/Root/dst/copy` FROM `/Root/dst/input` TO `/Root/dst/output` USING $mapper;");
        }
    }

    Y_UNIT_TEST(RestoreTransferPreservesDirectiveWithoutArchiveHeaders) {
        TString query = "--!ansi_lexer\nCREATE TRANSFER copy FROM src TO dst USING $mapper;";
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateTransferQueryNoSecrets(query, "/Root", "/Root/dst", "/Root/dst/copy", issues), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(query, "--!ansi_lexer\nCREATE TRANSFER `/Root/dst/copy` FROM src TO dst USING $mapper;");
    }

    Y_UNIT_TEST(RestoreAsyncReplicationWithCreateInComment) {
        const TString preamble = "-- CREATE ASYNC REPLICATION `copy`\n";
        TString query = "-- database: \"/Root\"\n-- backup root: \"/Root/src\"\n" + preamble +
                        "create async replication copy FOR `/Root/src/source` AS `/Root/src/target` WITH (CONSISTENCY_LEVEL = 'row');";
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateAsyncReplicationQueryNoSecrets(query, "/Root", "/Root/dst", "/Root/dst/new_copy", issues), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(query,
            preamble +
                "create async replication `/Root/dst/new_copy` FOR `/Root/dst/source` AS `/Root/dst/target` WITH (CONSISTENCY_LEVEL = 'row');");
    }

    Y_UNIT_TEST(RestoreTransferRequiresTransferDeclaration) {
        const TString original = "-- CREATE TRANSFER `copy`\nCREATE ASYNC REPLICATION `copy` FOR src AS dst WITH (CONSISTENCY_LEVEL = 'row');";
        TString query = original;
        NYql::TIssues issues;
        UNIT_ASSERT(!RewriteCreateTransferQueryNoSecrets(query, "/Root", "/Root/dst", "/Root/dst/copy", issues));
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "Expected a CREATE statement");
        UNIT_ASSERT_VALUES_EQUAL(query, original);
    }

    Y_UNIT_TEST(DatabaseRestoreRelocatesReplicationAndTransferSecrets) {
        const TString headers = "-- database: \"/old\"\n-- backup root: \"/old/archive\"\n";
        const TString options = " WITH (\n  TOKEN_SECRET_PATH = '/old/credential'\n);";
        TString replication = headers + "CREATE ASYNC REPLICATION copy FOR `/old/archive/src` AS `/old/archive/dst`" + options;
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateAsyncReplicationQuery(replication, "/new", "/new/replica", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(replication, "CREATE ASYNC REPLICATION `/new/replica` FOR `/new/src` AS `/new/dst`");
        UNIT_ASSERT_STRING_CONTAINS(replication, "TOKEN_SECRET_PATH = '/new/credential'");

        TString transfer = headers + "CREATE TRANSFER copy FROM `/old/archive/input` TO `/old/archive/out` USING $map" + options;
        UNIT_ASSERT_C(RewriteCreateTransferQuery(transfer, "/new", "/new/transfer", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(transfer, "CREATE TRANSFER `/new/transfer` FROM `/new/input` TO `/new/out` USING $map");
        UNIT_ASSERT_STRING_CONTAINS(transfer, "TOKEN_SECRET_PATH = '/new/credential'");
    }

    Y_UNIT_TEST(InvalidReplicationSourcePreservesOriginalDdl) {
        const TString original = R"(CREATE ASYNC REPLICATION copy FOR `src/\xzz` AS dst WITH (CONSISTENCY_LEVEL = 'row');)";
        auto sql = original;
        NYql::TIssues issues;
        UNIT_ASSERT(!RewriteCreateAsyncReplicationQueryNoSecrets(sql, "/db", "/db/dst", "/db/dst/copy", issues));
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "Invalid quoted identifier");
        UNIT_ASSERT_VALUES_EQUAL(sql, original);
    }
}

}
