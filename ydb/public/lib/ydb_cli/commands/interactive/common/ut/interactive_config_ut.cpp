#include <ydb/public/lib/ydb_cli/commands/interactive/common/interactive_config.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/tempdir.h>
#include <util/stream/file.h>

namespace NYdb::NConsoleClient {

Y_UNIT_TEST_SUITE(TInteractiveConfigTests) {
    using TConfig = TInteractiveConfigurationManager;

    Y_UNIT_TEST(InvalidAiSectionsKeepUnrelatedSettingsAndRequireToolApproval) {
        TTempDir dir;
        const auto path = (dir.Path() / "profile.yaml").GetPath();
        TFileOutput(path).Write(R"(
interactive_mode: 1
system_prompt_enabled: false
ai_profiles: [old_profile]
tool_auto_action: 1
)");

        auto config = std::make_shared<TConfig>(path, false);
        UNIT_ASSERT(config->ListAiProfiles().empty());
        UNIT_ASSERT(config->GetToolAutoAction("exec_shell") == TConfig::EToolAutoAction::Ask);

        TConfig reopened(path, true);
        UNIT_ASSERT(reopened.GetInteractiveMode() == TConfig::EMode::AI);
        UNIT_ASSERT(!reopened.IsSystemPromptEnabled());
        UNIT_ASSERT(reopened.GetToolAutoAction("exec_shell") == TConfig::EToolAutoAction::Ask);
    }

    Y_UNIT_TEST(TruncatedProfileIsOnlyReplacedOnExplicitSave) {
        TTempDir dir;
        const auto path = (dir.Path() / "profile.yaml").GetPath();
        const TString truncated = "ai_profiles: [";
        TFileOutput(path).Write(truncated);

        {
            // The SQL-only CLI selects YQL mode even when the shared AI profile cannot be parsed.
            TConfig sql(path, true);
            sql.SetInteractiveMode(TConfig::EMode::YQL);
        }
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(path).ReadAll(), truncated);

        {
            TConfig config(path, false);
            UNIT_ASSERT(config.GetInteractiveMode() == TConfig::EMode::YQL);
        }
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(path).ReadAll(), truncated);

        TConfig config(path, false);
        config.SetInteractiveMode(TConfig::EMode::AI);
        UNIT_ASSERT(TConfig(path, true).GetInteractiveMode() == TConfig::EMode::AI);
    }

    Y_UNIT_TEST(DuplicateProfileIdDoesNotRedirectTheActiveModel) {
        TTempDir dir;
        const auto path = (dir.Path() / "profile.yaml").GetPath();
        TFileOutput(path).Write(R"(
current_profile: local
ai_profiles:
  local: {name: Primary, endpoint: "http://localhost:8001", api_type: 0}
  "": {name: Unnamed, endpoint: "http://localhost:8002", api_type: 0}
  local: {name: Secondary, endpoint: "http://localhost:8003", api_type: 0}
)");

        auto config = std::make_shared<TConfig>(path, true);
        const auto profiles = config->ListAiProfiles();
        UNIT_ASSERT_VALUES_EQUAL(profiles.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(profiles.at(config->GetActiveAiProfileId())->GetEndpoint(), "http://localhost:8001");
    }
}

} // namespace NYdb::NConsoleClient
