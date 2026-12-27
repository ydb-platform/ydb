#include <ydb/library/workload/tpch/tpch.h>
#include <ydb/library/workload/tpch/data_generator.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/regex/pcre/regexp.h>
#include <util/folder/tempdir.h>

using namespace NYdbWorkload;

Y_UNIT_TEST_SUITE(TpchQueries) {
    Y_UNIT_TEST(ScaleFactor) {
        TTpchWorkloadParams params;
        NLastGetopt::TOpts opts;
        params.ConfigureOpts(opts, TWorkloadParams::ECommandType::Run, 0);
        const char* args[] = {"ut", "--scale", "10"};
        for (auto parser = NLastGetopt::TOptsParser(&opts, sizeof(args)/sizeof(*args), args); parser.Next();) {
        }
        auto generator = params.CreateGenerator();
        ui32 query_num = 0;
        for (const auto& query: generator->GetWorkload(0)) {
            if (query_num == 11) {
                UNIT_ASSERT_C(TRegExMatch("\\$scale_factor\\s*=\\s*10\\s*;").Match(query.Query.c_str()),
                    "Scale factor is wrong for q11:" << Endl << query.Query);
                break;
            }
            ++query_num;
        }
    }
};

Y_UNIT_TEST_SUITE(TpchImport) {
    Y_UNIT_TEST(ResumesNationFromCheckpoint) {
        TTempDir directory;
        const auto checkpoint = TFsPath(directory.Name()) / "state.json";
        TGeneratorStateProcessor(checkpoint, true).FinishPortion("nation", 0, 1);

        TTpchWorkloadParams params;
        TTpchWorkloadDataInitializerGenerator initializer(params);
        NLastGetopt::TOpts opts;
        initializer.ConfigureOpts(opts);
        const char* argv[] = {"generator", "--scale", "0.01", "--tables", "nation", "--state", checkpoint.GetPath().c_str()};
        NLastGetopt::TOptsParseResultException parsed(&opts, Y_ARRAY_SIZE(argv), argv);
        const auto generators = initializer.GetBulkInitialData();
        UNIT_ASSERT_VALUES_EQUAL(generators.size(), 1);
        auto& generator = *generators.front();
        const auto portions = generator.GenerateDataPortion();
        UNIT_ASSERT_VALUES_EQUAL(portions.size(), 2);
        UNIT_ASSERT(std::holds_alternative<IBulkDataGenerator::TDataPortion::TSkip>(portions[0]->MutableData()));
        UNIT_ASSERT_VALUES_EQUAL(portions[0]->GetSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(portions[1]->GetSize(), 24);
        UNIT_ASSERT(generator.GenerateDataPortion().empty());
    }
}
