#include <ydb/apps/ydb/experimental/ydb/commands/scheme_workload/client.h>
#include <ydb/apps/ydb/ut/run_ydb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <util/folder/tempdir.h>
#include <util/generic/guid.h>
#include <util/stream/file.h>
#include <util/string/builder.h>

namespace {

class TSchemeWorkloadFixture : public NUnitTest::TBaseFixture {
public:
    void SetUp(NUnitTest::TTestContext&) override {
        Path = "scheme_load_" + CreateGuidAsString();
        ConfigPath = Temporary.Name() + "/scheme.yaml";
    }

    void TearDown(NUnitTest::TTestContext&) override {
        RunYdb({"scheme", "rmdir"}, {"--recursive", "--force", Path}, false);
    }

    void WriteConfig(const TString& groups) {
        TOFStream out(ConfigPath);
        out << "path: " << Path << "\ncreate_concurrency: 3\nalter_concurrency: 2\n" << groups << Endl;
    }

    TString Init() {
        return RunYdb({"workload", "scheme", "init"}, {"--config-file", ConfigPath});
    }

    TString Run() {
        // Allow time for both CREATE and subsequent ALTER on slower test machines.
        return RunYdb({"workload", "scheme", "run"}, {"--config-file", ConfigPath, "--duration", "5"});
    }

    NYdb::TDriver Driver() {
        return NYdb::TDriver(NYdb::TDriverConfig().SetEndpoint(GetYdbEndpoint()).SetDatabase(std::string(Database())));
    }

    TString Database() const {
        const auto database = GetYdbDatabase();
        return database.StartsWith('/') ? database : "/" + database;
    }

    TString FullPath(const TString& name) const {
        return Database() + "/" + Path + "/" + name;
    }

    void CheckTable(NYdb::NTable::TSession session, ui32 index, bool altered) {
        const TString path = FullPath(TStringBuilder() << "table_" << index);
        const auto result = session.DescribeTable(std::string(path), NYdb::NTable::TDescribeTableSettings().WithKeyShardBoundary(true)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& description = result.GetTableDescription();
        UNIT_ASSERT_VALUES_EQUAL(description.GetPartitioningSettings().GetMinPartitionsCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(description.GetPartitioningSettings().GetMaxPartitionsCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(description.GetKeyRanges().size(), 2);
        UNIT_ASSERT(description.GetPartitioningSettings().GetPartitioningBySize() == false);
        UNIT_ASSERT(description.GetPartitioningSettings().GetPartitioningByLoad() == false);
        const auto columns = description.GetColumns();
        UNIT_ASSERT(columns.size() == 1 || (altered && columns.size() == 4));
        for (const auto& column : columns) {
            if (column.Name != "id") {
                UNIT_ASSERT(column.Name == "extra_0" || column.Name == "extra_1" || column.Name == "extra_2");
                UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatType(column.Type), "Utf8?");
            }
        }
    }

    void CheckTopic(NYdb::NTopic::TTopicClient& client, ui32 index, bool altered) {
        const TString path = FullPath(TStringBuilder() << "topic_" << index);
        const auto result = client.DescribeTopic(std::string(path)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& description = result.GetTopicDescription();
        UNIT_ASSERT_VALUES_EQUAL(description.GetPartitions().size(), 3);
        UNIT_ASSERT(description.GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy()
            == NYdb::NTopic::EAutoPartitioningStrategy::Disabled);
        const auto& consumers = description.GetConsumers();
        UNIT_ASSERT(consumers.empty() || (altered && consumers.size() == 2));
        for (const auto& consumer : consumers) {
            UNIT_ASSERT(consumer.GetConsumerName() == "reader_0" || consumer.GetConsumerName() == "reader_1");
        }
    }

    void CreateIndexedTable(NYdb::NTable::TSession session, ui32 index,
            const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns = {}) {
        auto builder = NYdb::NTable::TTableBuilder()
            .AddNonNullableColumn("id", NYdb::EPrimitiveType::Uint64)
            .SetPrimaryKeyColumn("id")
            .SetUniformPartitions(2)
            .SetPartitioningSettings(NYdb::NTable::TPartitioningSettingsBuilder()
                .SetPartitioningBySize(false).SetPartitioningByLoad(false)
                .SetMinPartitionsCount(2).SetMaxPartitionsCount(2).Build())
            .AddSecondaryIndex("by_extra", indexColumns, dataColumns);
        for (ui32 i = 0; i < 3; ++i) {
            builder.AddNullableColumn("extra_" + std::to_string(i), NYdb::EPrimitiveType::Utf8);
        }
        const auto result = session.CreateTable(std::string(FullPath(TStringBuilder() << "table_" << index)),
            builder.Build()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    void CheckIndexedColumnRejected(const std::vector<std::string>& indexColumns,
            const std::vector<std::string>& dataColumns = {}) {
        WriteConfig("tables: {count: 3, initial_count: 1, partitions: 2, alter_batch_size: 3}");
        Init();
        auto driver = Driver();
        NYdb::NTable::TTableClient tables(driver);
        auto session = tables.GetSession().GetValueSync().GetSession();
        CreateIndexedTable(session, 1, indexColumns, dataColumns);

        UNIT_ASSERT_EXCEPTION_CONTAINS(Run(), yexception, "Table indexes are not supported at " + FullPath("table_1"));
        CheckTable(session, 0, false);
        const auto existing = session.DescribeTable(std::string(FullPath("table_1"))).GetValueSync();
        UNIT_ASSERT_C(existing.IsSuccess(), existing.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(existing.GetTableDescription().GetColumns().size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(existing.GetTableDescription().GetIndexDescriptions().size(), 1);
        NYdb::NScheme::TSchemeClient scheme(driver);
        const auto listing = scheme.ListDirectory(std::string(Database() + "/" + Path)).GetValueSync();
        UNIT_ASSERT_C(listing.IsSuccess(), listing.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(listing.GetChildren().size(), 2);
    }

    TTempDir Temporary;
    TString Path;
    TString ConfigPath;
};

} // namespace

Y_UNIT_TEST_SUITE_F(YdbWorkloadScheme, TSchemeWorkloadFixture) {
    Y_UNIT_TEST(MixedCreateAlterAndRestart) {
        WriteConfig("tables: {count: 2, partitions: 2, alter_batch_size: 3}\ntopics: {count: 2, partitions: 3, alter_batch_size: 2}");
        const auto created = Init();
        UNIT_ASSERT_STRING_CONTAINS(created, "CreateTable\t2");
        UNIT_ASSERT_STRING_CONTAINS(created, "CreateTopic\t2");
        auto driver = Driver();
        NYdb::NTable::TTableClient tables(driver);
        NYdb::NTopic::TTopicClient topics(driver);
        const auto session = tables.GetSession().GetValueSync().GetSession();
        for (ui32 i = 0; i < 2; ++i) {
            CheckTable(session, i, false);
            CheckTopic(topics, i, false);
        }
        for (ui32 iteration = 0; iteration < 2; ++iteration) {
            const auto output = Run();
            UNIT_ASSERT_STRING_CONTAINS(output, "CreateTable\t0\n");
            UNIT_ASSERT_STRING_CONTAINS(output, "CreateTopic\t0\n");
            UNIT_ASSERT_STRING_CONTAINS(output, "AddColumns\t");
            UNIT_ASSERT_STRING_CONTAINS(output, "AddConsumers\t");
            UNIT_ASSERT(!output.Contains("AddColumns\t0\n"));
            UNIT_ASSERT(!output.Contains("AddConsumers\t0\n"));
            for (ui32 i = 0; i < 2; ++i) {
                CheckTable(session, i, true);
                CheckTopic(topics, i, true);
            }
        }
        UNIT_ASSERT_EXCEPTION_CONTAINS(Init(), yexception, "Object already exists");
    }

    Y_UNIT_TEST(TablesOnly) {
        WriteConfig("tables: {count: 1, partitions: 2, alter_batch_size: 3}");
        Init();
        Run();
        auto driver = Driver();
        NYdb::NTable::TTableClient client(driver);
        CheckTable(client.GetSession().GetValueSync().GetSession(), 0, true);
    }

    Y_UNIT_TEST(TopicsOnly) {
        WriteConfig("topics: {count: 1, partitions: 3, alter_batch_size: 2}");
        Init();
        Run();
        auto driver = Driver();
        NYdb::NTopic::TTopicClient client(driver);
        CheckTopic(client, 0, true);
    }

    Y_UNIT_TEST(RunWithoutInitCreatesAndAltersBothTypes) {
        WriteConfig("tables: {count: 2, initial_count: 1, partitions: 2, alter_batch_size: 3}\ntopics: {count: 2, initial_count: 1, partitions: 3, alter_batch_size: 2}");
        const auto output = RunYdb({"workload", "scheme", "run"}, {"--config-file", ConfigPath, "--duration", "5", "-t", "1"});
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTable\t2\n");
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTopic\t2\n");
        UNIT_ASSERT(!output.Contains("AddColumns\t0\n"));
        UNIT_ASSERT(!output.Contains("AddConsumers\t0\n"));
        auto driver = Driver();
        NYdb::NTable::TTableClient tables(driver);
        NYdb::NTopic::TTopicClient topics(driver);
        const auto session = tables.GetSession().GetValueSync().GetSession();
        for (ui32 i = 0; i < 2; ++i) {
            CheckTable(session, i, true);
            CheckTopic(topics, i, true);
        }
    }

    Y_UNIT_TEST(InitialCountPreparesSubsetAndRunCompletesIt) {
        WriteConfig("tables: {count: 3, initial_count: 1, partitions: 2, alter_batch_size: 3}\ntopics: {count: 2, initial_count: 1, partitions: 3, alter_batch_size: 2}");
        const auto prepared = Init();
        UNIT_ASSERT_STRING_CONTAINS(prepared, "CreateTable\t1\n");
        UNIT_ASSERT_STRING_CONTAINS(prepared, "CreateTopic\t1\n");
        auto driver = Driver();
        NYdb::NTable::TTableClient tables(driver);
        NYdb::NTopic::TTopicClient topics(driver);
        const auto session = tables.GetSession().GetValueSync().GetSession();
        CheckTable(session, 0, false);
        CheckTopic(topics, 0, false);
        const auto output = Run();
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTable\t2\n");
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTopic\t1\n");
        for (ui32 i = 0; i < 3; ++i) {
            CheckTable(session, i, true);
        }
        for (ui32 i = 0; i < 2; ++i) {
            CheckTopic(topics, i, true);
        }
        const auto restarted = Run();
        UNIT_ASSERT_STRING_CONTAINS(restarted, "CreateTable\t0\n");
        UNIT_ASSERT_STRING_CONTAINS(restarted, "CreateTopic\t0\n");
    }

    Y_UNIT_TEST(ZeroInitialCountCreatesOnlyDirectory) {
        WriteConfig("tables: {count: 1, initial_count: 0, partitions: 2, alter_batch_size: 3}\ntopics: {count: 1, initial_count: 0, partitions: 3, alter_batch_size: 2}");
        const auto prepared = Init();
        UNIT_ASSERT_STRING_CONTAINS(prepared, "CreateTable\t0\n");
        UNIT_ASSERT_STRING_CONTAINS(prepared, "CreateTopic\t0\n");
        auto driver = Driver();
        NYdb::NScheme::TSchemeClient scheme(driver);
        const auto listing = scheme.ListDirectory(std::string(Database() + "/" + Path)).GetValueSync();
        UNIT_ASSERT_C(listing.IsSuccess(), listing.GetIssues().ToString());
        UNIT_ASSERT(listing.GetChildren().empty());
        const auto output = Run();
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTable\t1\n");
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTopic\t1\n");
    }

    Y_UNIT_TEST(RunRecreatesHolesInTheActualObjectSet) {
        WriteConfig("tables: {count: 3, partitions: 2, alter_batch_size: 3}\ntopics: {count: 2, partitions: 3, alter_batch_size: 2}");
        Init();
        auto driver = Driver();
        NYdb::NTable::TTableClient tables(driver);
        NYdb::NTopic::TTopicClient topics(driver);
        auto session = tables.GetSession().GetValueSync().GetSession();
        UNIT_ASSERT(session.DropTable(std::string(FullPath("table_1"))).GetValueSync().IsSuccess());
        UNIT_ASSERT(topics.DropTopic(std::string(FullPath("topic_0"))).GetValueSync().IsSuccess());
        const auto output = Run();
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTable\t1\n");
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTopic\t1\n");
        CheckTable(session, 1, true);
        CheckTopic(topics, 0, true);
    }

    Y_UNIT_TEST(WrongObjectTypeFailsBeforeCreatingMissingObjects) {
        WriteConfig("tables: {count: 2, initial_count: 0, partitions: 2, alter_batch_size: 3}");
        Init();
        auto driver = Driver();
        NYdb::NTopic::TTopicClient topics(driver);
        UNIT_ASSERT(topics.CreateTopic(std::string(FullPath("table_0"))).GetValueSync().IsSuccess());
        UNIT_ASSERT_EXCEPTION_CONTAINS(Run(), yexception, "Unexpected object type");
        NYdb::NScheme::TSchemeClient scheme(driver);
        const auto listing = scheme.ListDirectory(std::string(Database() + "/" + Path)).GetValueSync();
        UNIT_ASSERT(listing.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(listing.GetChildren().size(), 1);
    }

    Y_UNIT_TEST(PartialAlterBatchFailsBeforeMutation) {
        WriteConfig("tables: {count: 2, initial_count: 1, partitions: 2, alter_batch_size: 3}");
        Init();
        auto driver = Driver();
        NYdb::NTable::TTableClient client(driver);
        auto session = client.GetSession().GetValueSync().GetSession();
        const auto path = std::string(FullPath("table_0"));
        const auto status = session.AlterTable(path, NYdb::NTable::TAlterTableSettings().AppendAddColumns(
            NYdb::NTable::TTableColumn("extra_0", NYdb::TTypeBuilder().BeginOptional().Primitive(NYdb::EPrimitiveType::Utf8).EndOptional().Build()))).GetValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        UNIT_ASSERT_EXCEPTION_CONTAINS(Run(), yexception, "Unexpected or partial ALTER batch");
        const auto result = session.DescribeTable(path).GetValueSync();
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(result.GetTableDescription().GetColumns().size(), 2);
        NYdb::NScheme::TSchemeClient scheme(driver);
        const auto listing = scheme.ListDirectory(std::string(Database() + "/" + Path)).GetValueSync();
        UNIT_ASSERT(listing.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(listing.GetChildren().size(), 1);
    }

    Y_UNIT_TEST(ActualPartitionCountMismatchFailsBeforeMutation) {
        WriteConfig("tables: {count: 3, initial_count: 1, partitions: 2, alter_batch_size: 3}");
        Init();
        auto driver = Driver();
        NYdb::NTable::TTableClient tables(driver);
        auto session = tables.GetSession().GetValueSync().GetSession();
        const auto path = std::string(FullPath("table_1"));
        auto description = NYdb::NTable::TTableBuilder()
            .AddNonNullableColumn("id", NYdb::EPrimitiveType::Uint64)
            .SetPrimaryKeyColumn("id")
            .SetUniformPartitions(1)
            .SetPartitioningSettings(NYdb::NTable::TPartitioningSettingsBuilder()
                .SetPartitioningBySize(false).SetPartitioningByLoad(false)
                .SetMinPartitionsCount(2).SetMaxPartitionsCount(2).Build())
            .Build();
        const auto created = session.CreateTable(path, std::move(description)).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto before = session.DescribeTable(path, NYdb::NTable::TDescribeTableSettings().WithKeyShardBoundary(true)).GetValueSync();
        UNIT_ASSERT_C(before.IsSuccess(), before.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(before.GetTableDescription().GetKeyRanges().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(before.GetTableDescription().GetPartitioningSettings().GetMinPartitionsCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(before.GetTableDescription().GetPartitioningSettings().GetMaxPartitionsCount(), 2);

        UNIT_ASSERT_EXCEPTION_CONTAINS(Run(), yexception,
            "Partition count does not match config at " + FullPath("table_1") + ": expected 2, actual 1");
        CheckTable(session, 0, false);
        const auto after = session.DescribeTable(path, NYdb::NTable::TDescribeTableSettings().WithKeyShardBoundary(true)).GetValueSync();
        UNIT_ASSERT_C(after.IsSuccess(), after.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(after.GetTableDescription().GetColumns().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(after.GetTableDescription().GetKeyRanges().size(), 1);
        NYdb::NScheme::TSchemeClient scheme(driver);
        const auto listing = scheme.ListDirectory(std::string(Database() + "/" + Path)).GetValueSync();
        UNIT_ASSERT_C(listing.IsSuccess(), listing.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(listing.GetChildren().size(), 2);
    }

    Y_UNIT_TEST(TopicAutoPartitioningMismatchFailsBeforeMutation) {
        WriteConfig("topics: {count: 2, initial_count: 0, partitions: 3}");
        Init();
        auto driver = Driver();
        NYdb::NTopic::TTopicClient topics(driver);
        const auto path = std::string(FullPath("topic_0"));
        NYdb::NTopic::TCreateTopicSettings settings;
        settings.BeginConfigurePartitioningSettings()
            .MinActivePartitions(3)
            .MaxActivePartitions(6)
            .BeginConfigureAutoPartitioningSettings()
            .Strategy(NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp);
        const auto created = topics.CreateTopic(path, settings).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto before = topics.DescribeTopic(path).GetValueSync();
        UNIT_ASSERT_C(before.IsSuccess(), before.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(before.GetTopicDescription().GetPartitions().size(), 3);
        UNIT_ASSERT(before.GetTopicDescription().GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy()
            == NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp);

        UNIT_ASSERT_EXCEPTION_CONTAINS(Run(), yexception, "Partition settings do not match config at " + FullPath("topic_0"));
        const auto after = topics.DescribeTopic(path).GetValueSync();
        UNIT_ASSERT_C(after.IsSuccess(), after.GetIssues().ToString());
        UNIT_ASSERT(after.GetTopicDescription().GetConsumers().empty());
        NYdb::NScheme::TSchemeClient scheme(driver);
        const auto listing = scheme.ListDirectory(std::string(Database() + "/" + Path)).GetValueSync();
        UNIT_ASSERT_C(listing.IsSuccess(), listing.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(listing.GetChildren().size(), 1);
    }

    Y_UNIT_TEST(IndexKeyColumnFailsBeforeMutation) {
        CheckIndexedColumnRejected({"extra_0"});
    }

    Y_UNIT_TEST(IndexDataColumnFailsBeforeMutation) {
        CheckIndexedColumnRejected({"extra_1"}, {"extra_0"});
    }

    Y_UNIT_TEST(AllOperationsWithoutConfig) {
        // Keep spare ready objects so each operation can visit both types regardless of response order.
        const auto output = RunYdb({"workload", "scheme", "run"}, {"--path", Path, "--table-count", "2", "--topic-count", "2",
            "--table-partitions", "2", "--topic-partitions", "3", "--create-max-in-flight", "2",
            "--alter-max-in-flight", "1", "--describe-max-in-flight", "1", "--list-max-in-flight", "1",
            "-t", "1", "--duration", "5s"});
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTable\t2\n");
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTopic\t2\n");
        for (const TString& operation : {"AddColumns", "AddConsumers", "DescribeTable", "DescribeTopic", "ListDirectory"}) {
            UNIT_ASSERT_STRING_CONTAINS(output, operation + "\t");
            UNIT_ASSERT_C(!output.Contains(operation + "\t0\n"), output);
        }
        auto driver = Driver();
        NYdb::NTopic::TTopicClient topics(driver);
        const auto topic = topics.DescribeTopic(std::string(FullPath("topic_0"))).GetValueSync();
        UNIT_ASSERT(topic.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(topic.GetTopicDescription().GetPartitions().size(), 3);
        NYdb::NTable::TTableClient tables(driver);
        const auto table = tables.GetSession().GetValueSync().GetSession().DescribeTable(
            std::string(FullPath("table_0")), NYdb::NTable::TDescribeTableSettings().WithKeyShardBoundary(true)).GetValueSync();
        UNIT_ASSERT(table.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(table.GetTableDescription().GetKeyRanges().size(), 2);
    }

    Y_UNIT_TEST(RunLimitsReplaceYamlAndReadOnlyPreservesSchemas) {
        WriteConfig("tables: {count: 2, partitions: 2, alter_batch_size: 3}\ntopics: {count: 2, partitions: 3, alter_batch_size: 2}");
        Init();
        const auto output = RunYdb({"workload", "scheme", "run"}, {"--config-file", ConfigPath,
            "--describe-max-in-flight", "4", "--list-max-in-flight", "2", "--duration", "1", "-t", "1"});
        for (const TString& operation : {"CreateTable", "CreateTopic", "AddColumns", "DropColumns", "AddConsumers", "DropConsumers"}) {
            UNIT_ASSERT_STRING_CONTAINS(output, operation + "\t0\n");
        }
        for (const TString& operation : {"DescribeTable", "DescribeTopic", "ListDirectory"}) {
            UNIT_ASSERT_C(!output.Contains(operation + "\t0\n"), output);
        }
        auto driver = Driver();
        NYdb::NTable::TTableClient tables(driver);
        NYdb::NTopic::TTopicClient topics(driver);
        auto session = tables.GetSession().GetValueSync().GetSession();
        for (ui32 i = 0; i < 2; ++i) {
            CheckTable(session, i, false);
            CheckTopic(topics, i, false);
        }
    }

    Y_UNIT_TEST(InitLimitPreservesListOnlyConfiguration) {
        {
            TOFStream out(ConfigPath);
            out << "path: " << Path << "\noperations: {list: 1}\n";
        }
        const auto output = RunYdb({"workload", "scheme", "init"}, {"-f", ConfigPath, "--max-in-flight", "1"});
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTable\t0\n");
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTopic\t0\n");
        auto driver = Driver();
        NYdb::NScheme::TSchemeClient scheme(driver);
        const auto listing = scheme.ListDirectory(std::string(Database() + "/" + Path)).GetValueSync();
        UNIT_ASSERT_C(listing.IsSuccess(), listing.GetIssues().ToString());
        UNIT_ASSERT(listing.GetChildren().empty());
    }

    Y_UNIT_TEST(YamlOperationsAndInitForReadOnlyWorkload) {
        {
            TOFStream out(ConfigPath);
            out << "path: " << Path << "\noperations: {describe: 2, list: 1}\n"
                << "tables: {count: 1, partitions: 2, alter_batch_size: 3}\n";
        }
        UNIT_ASSERT_STRING_CONTAINS(Init(), "CreateTable\t1\n");
        const auto output = RunYdb({"workload", "scheme", "run"}, {"--config-file", ConfigPath, "--duration", "1"});
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTable\t0\n");
        UNIT_ASSERT_STRING_CONTAINS(output, "AddColumns\t0\n");
        UNIT_ASSERT(!output.Contains("DescribeTable\t0\n"));
        UNIT_ASSERT(!output.Contains("ListDirectory\t0\n"));
    }

    Y_UNIT_TEST(OptionsOverrideGroupsAndPartitionCounts) {
        WriteConfig("tables: {count: 3, partitions: 8, alter_batch_size: 3}\ntopics: {count: 2, partitions: 3}");
        const auto output = RunYdb({"workload", "scheme", "--path", Path, "init"}, {"-f", ConfigPath,
            "--table-count", "1", "--topic-count", "1", "--table-partitions", "2", "--max-in-flight", "2"});
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTable\t1\n");
        UNIT_ASSERT_STRING_CONTAINS(output, "CreateTopic\t1\n");
        auto driver = Driver();
        NYdb::NTable::TTableClient tables(driver);
        CheckTable(tables.GetSession().GetValueSync().GetSession(), 0, false);
        NYdb::NTopic::TTopicClient topics(driver);
        const auto topic = topics.DescribeTopic(std::string(FullPath("topic_0"))).GetValueSync();
        UNIT_ASSERT(topic.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(topic.GetTopicDescription().GetPartitions().size(), 3);
    }

    Y_UNIT_TEST(ReadOnlyDoesNotCreateMissingDirectoryOrObjects) {
        TString error;
        RunYdb({"workload", "scheme", "run"}, {"--path", Path,
            "--list-max-in-flight", "1", "--duration", "1"}, true, true, {}, 1, &error);
        UNIT_ASSERT_STRING_CONTAINS(error, "DescribePath");
        UNIT_ASSERT_C(!error.Contains("may still complete"), error);
        auto driver = Driver();
        NYdb::NScheme::TSchemeClient scheme(driver);
        UNIT_ASSERT(!scheme.DescribePath(std::string(Database() + "/" + Path)).GetValueSync().IsSuccess());
        WriteConfig("tables: {count: 1, initial_count: 0, partitions: 1}");
        Init();
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunYdb({"workload", "scheme", "run"}, {"--config-file", ConfigPath,
            "--describe-max-in-flight", "1", "--duration", "1"}), yexception, "create is disabled");
        const auto output = RunYdb({"workload", "scheme", "run"}, {"--path", Path, "--list-max-in-flight", "2", "--duration", "1"});
        UNIT_ASSERT(!output.Contains("ListDirectory\t0\n"));
        const auto listing = scheme.ListDirectory(std::string(Database() + "/" + Path)).GetValueSync();
        UNIT_ASSERT(listing.IsSuccess());
        UNIT_ASSERT(listing.GetChildren().empty());
    }

    Y_UNIT_TEST(PathBeforeOrAfterActionOverridesYaml) {
        {
            TOFStream out(ConfigPath);
            out << "path: " << Path << "/unused\noperations: {alter: 2}\ntables: {count: 1, partitions: 2}\n";
        }
        const auto init = RunYdb({"workload", "scheme", "init"}, {"--path", Path, "-f", ConfigPath, "--max-in-flight", "1"});
        UNIT_ASSERT_STRING_CONTAINS(init, "CreateTable\t1\n");
        const auto run = RunYdb({"workload", "scheme", "--path", Path, "run"},
            {"--config-file", ConfigPath, "--list-max-in-flight", "1", "--duration", "500ms"});
        UNIT_ASSERT_STRING_CONTAINS(run, "AddColumns\t0\n");
        UNIT_ASSERT_C(!run.Contains("ListDirectory\t0\n"), run);
        auto driver = Driver();
        NYdb::NTable::TTableClient tables(driver);
        CheckTable(tables.GetSession().GetValueSync().GetSession(), 0, false);
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunYdb({"workload", "scheme", "--path", Path, "init"},
            {"--path", Path + "/other", "-f", ConfigPath}), yexception, "Conflicting --path");
    }

    Y_UNIT_TEST(InitAndRunUseSeparateLimitOptions) {
        const auto init = RunYdb({"workload", "scheme", "--path", Path, "init"},
            {"--topic-count", "1", "--max-in-flight", "2"});
        UNIT_ASSERT_STRING_CONTAINS(init, "CreateTopic\t1\n");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunYdb({"workload", "scheme", "init"},
            {"--path", Path, "--topic-count", "1", "--list-max-in-flight", "1"}), yexception, "unknown option");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunYdb({"workload", "scheme", "run"},
            {"--path", Path, "--topic-count", "1", "--max-in-flight", "1"}), yexception, "unknown option");
        for (const TString& value : {"0", "257"}) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunYdb({"workload", "scheme", "init"},
                {"--path", Path, "--topic-count", "1", "--max-in-flight", value}), yexception, "--max-in-flight must be in [1, 256]");
        }
    }

    Y_UNIT_TEST(CancellationBetweenSdkRequestsSkipsDdl) {
        auto driver = Driver();
        auto client = NYdb::NConsoleClient::CreateSchemeWorkloadClient(driver, Database(), 1);
        NYdb::NScheme::TSchemeClient scheme(driver);
        const auto directory = std::string(Database() + "/" + Path);
        // Allow DescribePath, then cancel before MakeDirectory.
        ui32 checks = 0;
        const auto cancelAfterDescribe = [&] { Y_ENSURE(++checks < 2, "cancelled"); };
        UNIT_ASSERT_EXCEPTION_CONTAINS(client->PrepareDirectory(Path, true, cancelAfterDescribe), yexception, "cancelled");
        UNIT_ASSERT(scheme.DescribePath(directory).GetValueSync().GetStatus() == NYdb::EStatus::SCHEME_ERROR);

        client->PrepareDirectory(Path, true, [] {});
        using namespace NYdbWorkload::NScheme;
        checks = 0;
        const TObject topic{EObjectType::Topic, Path + "/topic_0", 1, 1};
        UNIT_ASSERT_EXCEPTION_CONTAINS(client->Create(topic, cancelAfterDescribe).GetValueSync(), yexception, "cancelled");

        // For tables, also allow GetSession before cancelling CreateTable.
        checks = 0;
        const TObject table{EObjectType::Table, Path + "/table_0", 1, 1};
        const auto cancelAfterSession = [&] { Y_ENSURE(++checks < 3, "cancelled"); };
        UNIT_ASSERT_EXCEPTION_CONTAINS(client->Create(table, cancelAfterSession).GetValueSync(), yexception, "cancelled");
        const auto listing = scheme.ListDirectory(directory).GetValueSync();
        UNIT_ASSERT_C(listing.IsSuccess(), listing.GetIssues().ToString());
        UNIT_ASSERT(listing.GetChildren().empty());
    }

    Y_UNIT_TEST(MalformedYamlReportsUsageError) {
        WriteConfig("tables: [");
        for (const TString& action : {"init", "run"}) {
            TString error;
            RunYdb({"workload", "scheme", action}, {"--config-file", ConfigPath}, true, true, {}, 1, &error);
            UNIT_ASSERT_STRING_CONTAINS(error, "Invalid scheme workload configuration");
            UNIT_ASSERT_STRING_CONTAINS(error, "line ");
        }
    }

    Y_UNIT_TEST(InvalidConfigurationFails) {
        WriteConfig("tables: {count: 1, partitions: 0}");
        UNIT_ASSERT_EXCEPTION_CONTAINS(Init(), yexception, "tables.partitions");
        WriteConfig("tables: {count: 1, initial_count: 2, partitions: 1}");
        UNIT_ASSERT_EXCEPTION_CONTAINS(Init(), yexception, "tables.initial_count");
        WriteConfig("tables: {count: 1, partitions: 1}");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunYdb({"workload", "scheme", "run"}, {"--config-file", ConfigPath, "--duration", "0"}), yexception, "--duration must be positive");
    }
}
