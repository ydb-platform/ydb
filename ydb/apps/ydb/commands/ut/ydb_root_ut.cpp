#include <ydb/apps/ydb/commands/ydb_root.h>
#include <ydb/public/lib/ydb_cli/commands/ydb_service_topic.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NConsoleClient {

// Distributions linking NewYdbClient can supply their own list of topic codecs.
TVector<NTopic::ECodec> InitAllowedCodecs() {
    return {NTopic::ECodec::RAW, NTopic::ECodec::ZSTD, NTopic::ECodec::GZIP, NTopic::ECodec::LZOP};
}

namespace {

int RunYdb(TVector<TString> args) {
    TVector<char*> argv;
    for (auto& arg : args) {
        argv.push_back(arg.Detach());
    }
    argv.push_back(nullptr);
    return NewYdbClient(args.size(), argv.data());
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(YdbClientRoot) {
    Y_UNIT_TEST(StandaloneCommandsAreAvailable) {
        UNIT_ASSERT_VALUES_EQUAL(RunYdb({"ydb", "update", "--help"}), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(RunYdb({"ydb", "version", "--help"}), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(RunYdb({"ydb", "config", "completion", "--help"}), EXIT_SUCCESS);
    }

    Y_UNIT_TEST(NestedDetailedHelpNeedsNoPositionalArguments) {
        UNIT_ASSERT_VALUES_EQUAL(RunYdb({"ydb", "scheme", "-hh"}), EXIT_SUCCESS);
    }

    Y_UNIT_TEST(UsesDistributionCodecs) {
        char name[] = "write";
        char* argv[] = {name, nullptr};
        TClientCommand::TConfig config(1, argv);
        TCommandTopicWrite write;
        config.Opts = &write.Opts;
        write.Config(config);
        const auto* codec = write.Opts.GetOpts().FindLongOption("codec");
        UNIT_ASSERT(codec);
        UNIT_ASSERT_STRING_CONTAINS(codec->GetHelp(), "LZOP");
    }
}

} // namespace NYdb::NConsoleClient
