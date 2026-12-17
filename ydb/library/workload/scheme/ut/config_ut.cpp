#include <ydb/library/workload/scheme/config.h>
#include <library/cpp/testing/unittest/registar.h>

using namespace NYdbWorkload::NScheme;

Y_UNIT_TEST_SUITE(SchemeWorkloadConfig) {
    Y_UNIT_TEST(MixedConfigurationAndPaths) {
        const auto config = ParseConfig(R"(
path: workload/nested
create_concurrency: 7
alter_concurrency: 3
tables: {count: 2, partitions: 64, alter_batch_size: 10}
topics: {count: 3, partitions: 16, alter_batch_size: 4}
)");
        UNIT_ASSERT_VALUES_EQUAL(config.CreateConcurrency, 7);
        UNIT_ASSERT_VALUES_EQUAL(config.AlterConcurrency, 3);
        UNIT_ASSERT_VALUES_EQUAL(config.ObjectCount(), 5);
        UNIT_ASSERT_VALUES_EQUAL(config.InitialObjectCount(), 5);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->InitialCount, 2);
        UNIT_ASSERT_VALUES_EQUAL(config.Topics->InitialCount, 3);
        UNIT_ASSERT_VALUES_EQUAL(config.Object(1).Path, "workload/nested/table_1");
        UNIT_ASSERT_VALUES_EQUAL(config.Object(2).Path, "workload/nested/topic_0");
        UNIT_ASSERT_VALUES_EQUAL(config.Object(4).Path, "workload/nested/topic_2");
        UNIT_ASSERT_VALUES_EQUAL(config.Object(1).AlterBatchSize, 10);
        UNIT_ASSERT_VALUES_EQUAL(config.Object(2).Partitions, 16);
        UNIT_ASSERT_EXCEPTION(config.Object(5), yexception);
    }

    Y_UNIT_TEST(InitLimitIsIndependentOfRunOperations) {
        const TString yaml = "path: load\noperations: {list: 256}";
        UNIT_ASSERT_VALUES_EQUAL(ParseConfig(yaml).InitConcurrency(), 1);
        TConfigOverrides overrides;
        overrides.InitMaxInFlight = "256";
        const auto config = ParseConfig(yaml, overrides);
        UNIT_ASSERT_VALUES_EQUAL(config.InitConcurrency(), 256);
        UNIT_ASSERT_VALUES_EQUAL(config.CreateConcurrency, 0);
        UNIT_ASSERT_VALUES_EQUAL(config.ListConcurrency, 256);
        UNIT_ASSERT_VALUES_EQUAL(config.TotalConcurrency(), 256);
    }

    Y_UNIT_TEST(SingleGroupAndDefaults) {
        const auto config = ParseConfig("path: load\ntopics: {count: 1, partitions: 2}\n");
        UNIT_ASSERT(!config.Tables);
        UNIT_ASSERT_VALUES_EQUAL(config.CreateConcurrency, 1);
        UNIT_ASSERT_VALUES_EQUAL(config.AlterConcurrency, 1);
        UNIT_ASSERT_VALUES_EQUAL(config.Object(0).AlterBatchSize, 1);
        UNIT_ASSERT_VALUES_EQUAL(config.Object(0).Path, "load/topic_0");
        UNIT_ASSERT_VALUES_EQUAL(config.InitialObject(0).Path, "load/topic_0");
    }

    Y_UNIT_TEST(InitialCountsAndObjectNames) {
        const auto config = ParseConfig("path: load\ntables: {count: 100, initial_count: 2, partitions: 1}\ntopics: {count: 50, initial_count: 1, partitions: 1}");
        UNIT_ASSERT_VALUES_EQUAL(config.InitialObjectCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(config.InitialObject(1).Path, "load/table_1");
        UNIT_ASSERT_VALUES_EQUAL(config.InitialObject(2).Path, "load/topic_0");
        UNIT_ASSERT_EXCEPTION(config.InitialObject(3), yexception);
        const auto zero = ParseConfig("path: load\ntables: {count: 100, initial_count: 0, partitions: 1}\ntopics: {count: 50, initial_count: 0, partitions: 1}");
        UNIT_ASSERT_VALUES_EQUAL(zero.InitialObjectCount(), 0);
        UNIT_ASSERT_EXCEPTION(zero.InitialObject(0), yexception);
        const auto topics = ParseConfig("path: load\ntables: {count: 100, initial_count: 0, partitions: 1}\ntopics: {count: 50, initial_count: 1, partitions: 1}");
        UNIT_ASSERT_VALUES_EQUAL(topics.InitialObject(0).Path, "load/topic_0");
    }

    Y_UNIT_TEST(RejectsInvalidInitialCounts) {
        for (const TString& value : {"-1", "3", "1.5", "true", "4294967296", "null", "[]", "{}", "1e3"}) {
            for (const TString& group : {"tables", "topics"}) {
                UNIT_ASSERT_EXCEPTION(ParseConfig("path: load\n" + group + ": {count: 2, partitions: 1, initial_count: " + value + "}"), std::exception);
            }
        }
        UNIT_ASSERT_EXCEPTION(ParseConfig("path: load\ntables: {count: 2, partitions: 1, initial_count: 0, initial_count: 1}"), std::exception);
    }

    Y_UNIT_TEST(RejectsInvalidPaths) {
        for (const TString& path : {"", "/root", "a/", "a//b", ".", "..", "a/../b", "a/./b", "a`b", "a b"}) {
            UNIT_ASSERT_EXCEPTION(ParseConfig("path: '" + path + "'\ntables: {count: 1, partitions: 1}"), std::exception);
        }
    }

    Y_UNIT_TEST(RejectsInvalidNumbers) {
        for (const TString& value : {"0", "-1", "1.5", "true", "4294967296", "null", "[]", "{}", "1e3"}) {
            UNIT_ASSERT_EXCEPTION(ParseConfig("path: load\ntables: {count: " + value + ", partitions: 1}"), std::exception);
            UNIT_ASSERT_EXCEPTION(ParseConfig("path: load\ntopics: {count: 1, partitions: " + value + "}"), std::exception);
            UNIT_ASSERT_EXCEPTION(ParseConfig("path: load\ncreate_concurrency: " + value + "\ntables: {count: 1, partitions: 1}"), std::exception);
            UNIT_ASSERT_EXCEPTION(ParseConfig("path: load\nalter_concurrency: " + value + "\ntables: {count: 1, partitions: 1}"), std::exception);
            UNIT_ASSERT_EXCEPTION(ParseConfig("path: load\ntables: {count: 1, partitions: 1, alter_batch_size: " + value + "}"), std::exception);
        }
    }

    Y_UNIT_TEST(DistinguishesInvalidIntegerFormatFromOutOfRange) {
        const TString yaml = "path: load\ntables: {count: 1, partitions: ";
        for (const TString& value : {"-1", "1.5", "1e3", "true"}) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(ParseConfig(yaml + value + "}"), yexception, "tables.partitions must be an integer");
        }
        UNIT_ASSERT_EXCEPTION_CONTAINS(ParseConfig(yaml + "0}"), yexception, "tables.partitions must be in [1, 4294967295]");
    }

    Y_UNIT_TEST(EnforcesAlterBatchSizeForTablesAndTopics) {
        for (const TString& group : {"tables", "topics"}) {
            const TString yaml = "path: load\n" + group + ": {count: 1, partitions: 1, alter_batch_size: ";
            UNIT_ASSERT_VALUES_EQUAL(ParseConfig(yaml + "4096}").Object(0).AlterBatchSize, 4096);
            for (const TString& size : {"0", "4097", "100000000"}) {
                UNIT_ASSERT_EXCEPTION_CONTAINS(ParseConfig(yaml + size + "}"), yexception,
                    group + ".alter_batch_size must be in [1, 4096]");
            }
        }
    }

    Y_UNIT_TEST(EnforcesCombinedWorkerLimit) {
        const TString yaml = "path: load\ntables: {count: 500, partitions: 1}\nalter_concurrency: 128\n";
        const auto config = ParseConfig(yaml + "create_concurrency: 128\n");
        UNIT_ASSERT_VALUES_EQUAL(config.CreateConcurrency, 128);
        UNIT_ASSERT_VALUES_EQUAL(config.AlterConcurrency, 128);
        for (const TString& concurrency : {"129", "100000", "4294967295"}) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(ParseConfig(yaml + "create_concurrency: " + concurrency),
                yexception, "create_concurrency + alter_concurrency must not exceed 256");
        }
    }

    Y_UNIT_TEST(RejectsUnknownMissingDuplicateAndMultipleDocuments) {
        for (const TString& yaml : {
            "path: load",
            "tables: {count: 1, partitions: 1}",
            "path: load\ntables: {partitions: 1}",
            "path: load\ntopics: {count: 1}",
            "path: load\ntables: {count: 1, partitions: 1, typo: 2}",
            "path: load\ntables: {count: 1, partitions: 1}\nconcurrency: 2",
            "path: load\npath: other\ntables: {count: 1, partitions: 1}",
            "path: load\ntables: {count: 1, count: 2, partitions: 1}",
            "path: load\ntables: []",
            "path: load\ntables: {count: 1, partitions: 1}\n---\n{}",
        }) {
            UNIT_ASSERT_EXCEPTION(ParseConfig(yaml), std::exception);
        }
    }

    Y_UNIT_TEST(SelectsOperationsAndRejectsInvalidMaps) {
        const auto config = ParseConfig("path: load\noperations: {describe: 32, list: 2}\ntables: {count: 5, partitions: 1}");
        UNIT_ASSERT_VALUES_EQUAL(config.CreateConcurrency, 0);
        UNIT_ASSERT_VALUES_EQUAL(config.AlterConcurrency, 0);
        UNIT_ASSERT_VALUES_EQUAL(config.DescribeConcurrency, 32);
        UNIT_ASSERT_VALUES_EQUAL(config.ListConcurrency, 2);
        UNIT_ASSERT_VALUES_EQUAL(config.TotalConcurrency(), 34);
        for (const TString& operations : {"{}", "[]", "null", "{drop: 1}", "{describe: 0}", "{list: -1}",
                "{list: 1, list: 2}", "{create: 100, alter: 100, describe: 56, list: 1}", "{list: 4294967295}"}) {
            UNIT_ASSERT_EXCEPTION(ParseConfig("path: load\ntables: {count: 1, partitions: 1}\noperations: " + operations), std::exception);
        }
        UNIT_ASSERT_EXCEPTION_CONTAINS(ParseConfig("path: load\noperations: {list: 1}\ncreate_concurrency: 1"),
            yexception, "cannot be combined");
        UNIT_ASSERT_EXCEPTION(ParseConfig("path: load\noperations: {describe: 1}"), yexception);
        UNIT_ASSERT_VALUES_EQUAL(ParseConfig("path: load\noperations: {list: 256}").TotalConcurrency(), 256);
    }

    Y_UNIT_TEST(OptionsBuildConfigurationWithoutFile) {
        TConfigOverrides options;
        options.Path = "load";
        options.TableCount = "3";
        options.TopicCount = "2";
        options.CreateMaxInFlight = "4";
        options.AlterMaxInFlight = "2";
        options.DescribeMaxInFlight = "8";
        options.ListMaxInFlight = "1";
        const auto config = ParseConfig("{}", options);
        UNIT_ASSERT_VALUES_EQUAL(config.ObjectCount(), 5);
        UNIT_ASSERT_VALUES_EQUAL(config.InitialObjectCount(), 5);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->Partitions, 1);
        UNIT_ASSERT_VALUES_EQUAL(config.Topics->Partitions, 1);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->AlterBatchSize, 1);
        UNIT_ASSERT_VALUES_EQUAL(config.TotalConcurrency(), 15);
        UNIT_ASSERT_VALUES_EQUAL(config.DescribeConcurrency, 8);
    }

    Y_UNIT_TEST(OptionsOverrideOnlyExplicitFieldsAndReplaceOperations) {
        const TString yaml = "path: load\ncreate_concurrency: 16\nalter_concurrency: 8\n"
            "tables: {count: 10, initial_count: 2, partitions: 4, alter_batch_size: 3}\n"
            "topics: {count: 5, partitions: 8}";
        TConfigOverrides options;
        options.Path = "other";
        options.TableCount = "7";
        options.DescribeMaxInFlight = "32";
        auto config = ParseConfig(yaml, options);
        UNIT_ASSERT_VALUES_EQUAL(config.Path, "other");
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->Count, 7);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->InitialCount, 2);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->Partitions, 4);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->AlterBatchSize, 3);
        UNIT_ASSERT_VALUES_EQUAL(config.Topics->Count, 5);
        UNIT_ASSERT_VALUES_EQUAL(config.Topics->Partitions, 8);
        UNIT_ASSERT_VALUES_EQUAL(config.TotalConcurrency(), 32);
        UNIT_ASSERT_VALUES_EQUAL(config.CreateConcurrency + config.AlterConcurrency + config.ListConcurrency, 0);
        options.TablePartitions = "16";
        config = ParseConfig(yaml, options);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->Partitions, 16);
        UNIT_ASSERT_VALUES_EQUAL(config.Topics->Partitions, 8);
        options.TableCount = "1";
        UNIT_ASSERT_EXCEPTION_CONTAINS(ParseConfig(yaml, options), yexception, "initial_count must not exceed count");
        options = {};
        options.ListMaxInFlight = "2";
        config = ParseConfig("path: load\noperations: {describe: 5}", options);
        UNIT_ASSERT_VALUES_EQUAL(config.TotalConcurrency(), 2);
        UNIT_ASSERT_VALUES_EQUAL(config.DescribeConcurrency, 0);
    }

    Y_UNIT_TEST(OptionsDoNotModifyAliasedGroupsOrFields) {
        const TString yaml = "path: load\ntables: &group {count: &n 5, partitions: *n, initial_count: *n}\ntopics: *group";
        TConfigOverrides options;
        options.TableCount = "7";
        auto config = ParseConfig(yaml, options);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->Count, 7);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->InitialCount, 5);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->Partitions, 5);
        UNIT_ASSERT_VALUES_EQUAL(config.Topics->Count, 5);
        options.TopicCount = "9";
        config = ParseConfig(yaml, options);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->Count, 7);
        UNIT_ASSERT_VALUES_EQUAL(config.Topics->Count, 9);
        options.TableCount.reset();
        options.TopicPartitions = "2";
        config = ParseConfig(yaml, options);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->Count, 5);
        UNIT_ASSERT_VALUES_EQUAL(config.Topics->Count, 9);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->InitialCount, 5);
        UNIT_ASSERT_VALUES_EQUAL(config.Topics->InitialCount, 5);
        UNIT_ASSERT_VALUES_EQUAL(config.Tables->Partitions, 5);
        UNIT_ASSERT_VALUES_EQUAL(config.Topics->Partitions, 2);
    }

    Y_UNIT_TEST(RejectsExcessiveTotalObjectCountAfterOverrides) {
        const TString yaml = "path: load\ntables: {count: 999999, partitions: 1}\ntopics: {count: 1, partitions: 1}";
        UNIT_ASSERT_VALUES_EQUAL(ParseConfig(yaml).ObjectCount(), MAX_WORKLOAD_OBJECTS);
        TConfigOverrides options;
        for (const TString& count : {"2", "1000001", "4294967295"}) {
            options.TopicCount = count;
            UNIT_ASSERT_EXCEPTION_CONTAINS(ParseConfig(yaml, options), yexception,
                "Total table and topic count must not exceed 1000000");
        }
        UNIT_ASSERT_EXCEPTION_CONTAINS(ParseConfig("path: load\ntables: {count: 4294967295, partitions: 1}"),
            yexception, "Total table and topic count must not exceed 1000000");
        options.TableCount = "1";
        options.TopicCount = "1";
        UNIT_ASSERT_VALUES_EQUAL(ParseConfig(yaml, options).ObjectCount(), 2);
    }

    Y_UNIT_TEST(ExplicitLimitsReplaceYamlAsAGroup) {
        const TString yaml = "path: load\noperations: {create: 3, alter: 4}\ntables: {count: 8, partitions: 2}";
        TConfigOverrides options;
        options.CreateMaxInFlight = "256";
        auto config = ParseConfig(yaml, options);
        UNIT_ASSERT_VALUES_EQUAL(config.CreateConcurrency, 256);
        UNIT_ASSERT_VALUES_EQUAL(config.TotalConcurrency(), 256);
        options.ListMaxInFlight = "1";
        UNIT_ASSERT_EXCEPTION_CONTAINS(ParseConfig(yaml, options), yexception, "Sum of operation concurrency limits");
        options.CreateMaxInFlight.reset();
        config = ParseConfig(yaml, options);
        UNIT_ASSERT_VALUES_EQUAL(config.ListConcurrency, 1);
        UNIT_ASSERT_VALUES_EQUAL(config.TotalConcurrency(), 1);
    }

    Y_UNIT_TEST(RejectsInvalidOptions) {
        for (const TString& value : {"", "0", "-1", "4294967296", "foo"}) {
            TConfigOverrides options;
            options.ListMaxInFlight = value;
            UNIT_ASSERT_EXCEPTION(ParseConfig("path: load", options), yexception);
            options = {};
            options.TableCount = value;
            UNIT_ASSERT_EXCEPTION(ParseConfig("path: load", options), yexception);
            options.TableCount = "1";
            options.TablePartitions = value;
            UNIT_ASSERT_EXCEPTION(ParseConfig("path: load", options), yexception);
        }
        TConfigOverrides options;
        options.TopicCount = "1";
        options.TablePartitions = "2";
        UNIT_ASSERT_EXCEPTION_CONTAINS(ParseConfig("path: load", options), yexception, "without a count for tables");
        options = {};
        options.TopicPartitions = "2";
        UNIT_ASSERT_EXCEPTION_CONTAINS(ParseConfig("path: load\noperations: {list: 1}", options), yexception, "without a count for topics");
    }

    Y_UNIT_TEST(ObjectCountDoesNotOverflow) {
        TConfig config;
        config.Path = "load";
        config.Tables = TGroupConfig{4294967295u, 4294967295u, 1, 1};
        config.Topics = TGroupConfig{1, 1, 1, 1};
        UNIT_ASSERT_VALUES_EQUAL(config.ObjectCount(), 4294967296ULL);
        UNIT_ASSERT_VALUES_EQUAL(config.InitialObjectCount(), 4294967296ULL);
        UNIT_ASSERT_VALUES_EQUAL(config.Object(4294967295ULL).Path, "load/topic_0");
    }
}
