#include <ydb/public/lib/ydb_cli/commands/ydb_embedded.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>

namespace NYdb::NConsoleClient {
namespace {

TString Help(std::initializer_list<const char*> path, bool detailed = false) {
    TClientCommandRootCommon root("ydb", MakeYdbClientSettings());
    TClientCommand* command = &root;
    for (const char* name : path) {
        command = command->FindNextCommand(name);
    }

    char program[] = "ydb";
    char* argv[] = {program, nullptr};
    TClientCommand::TConfig config(1, argv);
    config.HelpCommandVerbosityLevel = detailed ? 2 : 1;
    command->PrepareOptions(config, false);
    auto& opts = command->Opts.GetOpts();
    opts.SetWrap(0);
    TStringStream out;
    opts.PrintUsage(program, out);
    return out.Str();
}

bool IsMarked(TStringBuf help, TStringBuf item) {
    const auto pos = help.find(item);
    UNIT_ASSERT_C(pos != TStringBuf::npos, "Missing " << item << " in " << help);
    return help.SubStr(pos).Before('\n').Contains("[Experimental] ");
}

} // namespace

Y_UNIT_TEST_SUITE(ExperimentalHelp) {
    Y_UNIT_TEST(GroupStatusFollowsItsVisibleCommands) {
        TClientCommandTree group("group");
        UNIT_ASSERT(!group.IsExperimental());
        group.AddHiddenCommand(std::make_unique<TClientCommand>("legacy"));
        UNIT_ASSERT(!group.IsExperimental());

        auto draft = std::make_unique<TClientCommand>("draft");
        draft->Experimental = true;
        group.AddCommand(std::move(draft));
        UNIT_ASSERT(group.IsExperimental());
        group.AddCommand(std::make_unique<TClientCommand>("stable"));
        UNIT_ASSERT(!group.IsExperimental());
    }

    Y_UNIT_TEST(OnlyMarksTheOutermostExperimentalGroup) {
        const auto admin = Help({"admin"}, true);
        UNIT_ASSERT(!IsMarked(admin, "─ cluster "));
        UNIT_ASSERT(IsMarked(admin, "─ maintenance "));
        UNIT_ASSERT(!IsMarked(admin, "─ lock "));
        UNIT_ASSERT(!IsMarked(admin, "─ pdisk "));
        UNIT_ASSERT(IsMarked(admin, "─ bridge "));
        UNIT_ASSERT(!IsMarked(admin, "─ switchover "));
        UNIT_ASSERT(IsMarked(admin, "─ tablet "));
        UNIT_ASSERT(!IsMarked(admin, "─ restart "));

        TClientCommandTree server("ydbd");
        server.AddCommand(std::make_unique<TEmbeddedYdbClientCommand>());
        TStringStream embedded;
        server.RenderCommandDescription(embedded, true);
        UNIT_ASSERT(IsMarked(embedded.Str(), "─ maintenance "));
        UNIT_ASSERT(!IsMarked(embedded.Str(), "─ pdisk "));
    }

    Y_UNIT_TEST(MixedGroupsMarkOnlyExperimentalCommands) {
        const auto node = Help({"admin", "node"});
        UNIT_ASSERT(!node.Contains("Experimental:"));
        UNIT_ASSERT(!IsMarked(node, "─ config "));
        for (const auto* item : {"─ get ", "─ list ", "─ drain ", "─ cordon "}) {
            UNIT_ASSERT(IsMarked(node, item));
        }
        UNIT_ASSERT(!Help({"admin", "node", "config", "init"}).Contains("Experimental"));

        for (const auto* scope : {"cluster", "database"}) {
            const auto config = Help({"admin", scope, "config"});
            UNIT_ASSERT(IsMarked(config, "─ generate "));
            UNIT_ASSERT(IsMarked(config, "─ version "));
            UNIT_ASSERT(!IsMarked(config, "─ fetch "));
            UNIT_ASSERT(!IsMarked(config, "─ replace "));
            UNIT_ASSERT(!IsMarked(config, "─ resolve "));

            const auto resolve = Help({"admin", scope, "config", "resolve"});
            UNIT_ASSERT_STRING_CONTAINS(resolve, "draft YDB API");
            UNIT_ASSERT(IsMarked(resolve, "--node-id"));
            UNIT_ASSERT(IsMarked(resolve, "--remote-resolve"));
            UNIT_ASSERT(IsMarked(resolve, "--from-cluster"));
            UNIT_ASSERT(!IsMarked(resolve, "--label"));
        }
    }

    Y_UNIT_TEST(DirectHelpExplainsTheRiskOnce) {
        for (const auto& help : {Help({"admin", "cluster", "maintenance"}, true),
                                 Help({"admin", "cluster", "maintenance", "lock"}),
                                 Help({"admin", "cluster", "maintenance", "lock", "host"}),
                                 Help({"admin", "tablet", "restart"})}) {
            UNIT_ASSERT_STRING_CONTAINS(help, "Experimental:");
            UNIT_ASSERT_STRING_CONTAINS(help, "draft YDB API");
            UNIT_ASSERT_VALUES_EQUAL(help.find("Experimental:"), help.rfind("Experimental:"));
            UNIT_ASSERT(!help.Contains("[Experimental]"));
        }
    }

    Y_UNIT_TEST(ScopedWarningsDoNotMarkEntireCommands) {
        UNIT_ASSERT(!IsMarked(Help({"scheme"}), "─ describe "));
        const auto tools = Help({"tools"});
        UNIT_ASSERT(!IsMarked(tools, "─ dump "));
        UNIT_ASSERT(!IsMarked(tools, "─ restore "));
        for (const auto& help : {Help({"scheme", "describe"}), Help({"tools", "dump"}),
                                 Help({"tools", "restore"}), Help({"admin", "database", "dump"})}) {
            UNIT_ASSERT_STRING_CONTAINS(help, "draft YDB API");
            UNIT_ASSERT_STRING_CONTAINS(help, "replication");
        }
    }
}

} // namespace NYdb::NConsoleClient
