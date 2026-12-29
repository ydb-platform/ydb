#include <ydb/apps/bridge_skipper/runtime/state_file.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>

#include <util/folder/tempdir.h>
#include <util/generic/scope.h>
#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <util/string/builder.h>

#include <limits>
#include <sys/stat.h>
#include <unistd.h>

namespace NBridgeSkipper {
namespace {

TString StatePath(const TTempDir& dir) {
    return TStringBuilder() << dir.Name() << "/state.json";
}

TString TemporaryPath(const TTempDir& dir) {
    return TStringBuilder() << dir.Name() << "/state.json.tmp";
}

TPersistentState WithPending() {
    TPersistentState state;
    state.ClusterId = "cluster";
    state.Mode = EMode::Auto;
    state.GenerationHighWater = std::numeric_limits<ui64>::max();
    state.PendingMutation = TPendingMutation{42, {{"", EPileState::Primary}, {"dc-b", EPileState::Disconnected}}};
    return state;
}

} // namespace

Y_UNIT_TEST_SUITE(TSkipperStateFile) {
    Y_UNIT_TEST(CreatesDirectoryAndInitialState) {
        TTempDir parent;
        const TString directory = TStringBuilder() << parent.Name() << "/new-state";
        const auto file = TStateFile::Open(directory, "cluster");
        UNIT_ASSERT_VALUES_EQUAL(file->GetState().ClusterId, "cluster");
        UNIT_ASSERT_VALUES_EQUAL(file->GetState().GenerationHighWater, 0);
        UNIT_ASSERT(!file->GetState().PendingMutation);
        struct stat info;
        UNIT_ASSERT_VALUES_EQUAL(stat((directory + "/state.json").c_str(), &info), 0);
    }

    Y_UNIT_TEST(InitialStateRequiresParentDirectorySync) {
        TTempDir parent;
        const TString directory = TStringBuilder() << parent.Name() << "/new-state";
        const auto failParentSync = [] { return true; };
        struct stat info;

        UNIT_ASSERT_EXCEPTION_CONTAINS(TStateFile::Open(directory, "cluster", failParentSync),
            yexception, "cannot sync parent of state directory");
        UNIT_ASSERT_VALUES_EQUAL(stat(directory.c_str(), &info), 0);
        UNIT_ASSERT_VALUES_EQUAL(stat((directory + "/state.json").c_str(), &info), -1);

        // A prior failure left the directory in place. Initialization must
        // still require its entry to be durable before writing state.json.
        UNIT_ASSERT_EXCEPTION_CONTAINS(TStateFile::Open(directory, "cluster", failParentSync),
            yexception, "cannot sync parent of state directory");

        const auto expected = WithPending();
        {
            const auto file = TStateFile::Open(directory, "cluster");
            UNIT_ASSERT_VALUES_EQUAL(file->Write(expected), "");
        }

        UNIT_ASSERT(TStateFile::Open(directory, "cluster", failParentSync)->GetState() == expected);
    }

#if defined(_linux_)
    Y_UNIT_TEST(InitializesProvisionedDirectoryUnderSearchOnlyParent) {
        TTempDir parent;
        const TString directory = TStringBuilder() << parent.Name() << "/provisioned-state";
        UNIT_ASSERT_VALUES_EQUAL(mkdir(directory.c_str(), 0700), 0);
        UNIT_ASSERT_VALUES_EQUAL(chmod(parent.Name().c_str(), 0100), 0);
        Y_DEFER {
            chmod(parent.Name().c_str(), 0700);
        };

        const auto file = TStateFile::Open(directory, "cluster");
        UNIT_ASSERT_VALUES_EQUAL(file->GetState().ClusterId, "cluster");
        struct stat info;
        UNIT_ASSERT_VALUES_EQUAL(stat((directory + "/state.json").c_str(), &info), 0);
    }
#endif

    Y_UNIT_TEST(RoundTripPreservesPendingAndFullWidthGeneration) {
        TTempDir dir;
        const auto expected = WithPending();
        {
            const auto file = TStateFile::Open(dir.Name(), "cluster");
            UNIT_ASSERT_VALUES_EQUAL(file->Write(expected), "");
            UNIT_ASSERT(file->GetState() == expected);
        }
        const auto reopened = TStateFile::Open(dir.Name(), "cluster");
        UNIT_ASSERT(reopened->GetState() == expected);
        const TString json = TFileInput(StatePath(dir)).ReadAll();
        UNIT_ASSERT(json.Contains("\"18446744073709551615\""));
        UNIT_ASSERT(json.Contains("\"expected_generation\":\"42\""));
    }

    Y_UNIT_TEST(PostRenameFailureFollowsVisibleRecordAndRequiresDurableRewrite) {
        TTempDir dir;
        auto file = TStateFile::Open(dir.Name(), "cluster");
        unsigned int syncAttempts = 0;
        file->SetDirectorySyncFailureForTests([&syncAttempts] {
            ++syncAttempts;
            return true;
        });
        const auto expected = WithPending();
        const TString syncError = "cannot fsync state directory after rename; persistence uncertain";
        UNIT_ASSERT_VALUES_EQUAL(file->Write(expected), syncError);
        UNIT_ASSERT_VALUES_EQUAL(syncAttempts, 1);
        UNIT_ASSERT(file->GetState() == expected);
        const auto bytes = TFileInput(StatePath(dir)).ReadAll();
        UNIT_ASSERT(bytes.Contains("\"mode\":\"auto\""));

        UNIT_ASSERT_VALUES_EQUAL(file->Write(expected), syncError);
        UNIT_ASSERT_VALUES_EQUAL(syncAttempts, 2);

        file->SetDirectorySyncFailureForTests({});
        UNIT_ASSERT_VALUES_EQUAL(file->Write(expected), "");
        file.reset();
        UNIT_ASSERT(TStateFile::Open(dir.Name(), "cluster")->GetState() == expected);
    }

    Y_UNIT_TEST(UnversionedStateHasExplicitStartupError) {
        TTempDir dir;
        TFileOutput(StatePath(dir)).Write(R"({"cluster_id":"cluster","generation_high_water":"1","pending_mutation":null})");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TStateFile::Open(dir.Name(), "cluster"), yexception, "unversioned state is not supported");
    }

    Y_UNIT_TEST(ClusterBindingAndExclusiveLockAreEnforced) {
        TTempDir dir;
        auto file = TStateFile::Open(dir.Name(), "cluster");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TStateFile::Open(dir.Name(), "cluster"), yexception, "locked");
        file.reset();
        UNIT_ASSERT_EXCEPTION_CONTAINS(TStateFile::Open(dir.Name(), "other"), yexception, "cluster_id");
        UNIT_ASSERT_NO_EXCEPTION(TStateFile::Open(dir.Name(), "cluster"));
    }

    Y_UNIT_TEST(ClearPendingPreservesClusterAndHighWaterAcrossRestart) {
        TTempDir dir;
        auto expected = WithPending();
        {
            const auto file = TStateFile::Open(dir.Name(), "cluster");
            UNIT_ASSERT_VALUES_EQUAL(file->Write(expected), "");
            UNIT_ASSERT_VALUES_EQUAL(file->ClearPending(), "");
            expected.PendingMutation.reset();
            expected.Mode = EMode::Observe;
            UNIT_ASSERT(file->GetState() == expected);
            UNIT_ASSERT_VALUES_EQUAL(file->ClearPending(), "");
        }
        UNIT_ASSERT(TStateFile::Open(dir.Name(), "cluster")->GetState() == expected);
    }

    Y_UNIT_TEST(CorruptStateFailsClosedWithoutReplacingIt) {
        for (const TString& corrupt : {
                TString(), TString("{bad json"), TString("{}"),
                TString(R"({"cluster_id":"cluster","generation_high_water":1,"pending_mutation":null})"),
                TString(R"({"cluster_id":"cluster","generation_high_water":"-1","pending_mutation":null})"),
                TString(R"({"cluster_id":"cluster","generation_high_water":"18446744073709551616","pending_mutation":null})"),
                TString(R"({"cluster_id":"cluster","generation_high_water":"1","pending_mutation":null,"extra":true})"),
                TString(R"({"cluster_id":"cluster","generation_high_water":"1","pending_mutation":{"expected_generation":"1","update":{}}})"),
                TString(R"({"cluster_id":"cluster","generation_high_water":"1","pending_mutation":{"expected_generation":"1","update":{"a":"DISCONNECTED"},"first_sent_at":"2026-01-01T00:00:00Z"}})"),
                TString(R"({"cluster_id":"cluster","generation_high_water":"1","pending_mutation":{"expected_generation":1,"update":{"a":"DISCONNECTED"}}})"),
                TString(R"({"cluster_id":"cluster","generation_high_water":"1","pending_mutation":[]})"),
                TString(R"({"cluster_id":"cluster","generation_high_water":"1","pending_mutation":{"expected_generation":"1","update":{"a":"FUTURE"}}})")}) {
            TString bytes = corrupt;
            NJson::TJsonValue current;
            if (NJson::ReadJsonTree(bytes, &current) && current.IsMap()) {
                // Exercise each malformed field behind the schema gate rather
                // than making every case fail only for an absent version.
                current["state_schema"] = 3;
                current["mode"] = "observe";
                if (current["pending_mutation"].IsMap()) {
                    current["pending_mutation"]["kind"] = "failover";
                    current["pending_mutation"]["origin"] = "auto";
                }
                bytes = NJson::WriteJson(current, false, true);
            }
            TTempDir dir;
            TFileOutput(StatePath(dir)).Write(bytes);
            UNIT_ASSERT_EXCEPTION(TStateFile::Open(dir.Name(), "cluster"), yexception);
            UNIT_ASSERT_VALUES_EQUAL(TFileInput(StatePath(dir)).ReadAll(), bytes);
        }
    }

    Y_UNIT_TEST(StateFileSizeLimit) {
        constexpr size_t maxStateBytes = 1024 * 1024;
        TTempDir dir;
        const auto expected = WithPending();
        {
            const auto file = TStateFile::Open(dir.Name(), "cluster");
            UNIT_ASSERT_VALUES_EQUAL(file->Write(expected), "");
        }
        const auto path = StatePath(dir);
        auto bytes = TFileInput(path).ReadAll();
        bytes.resize(maxStateBytes, ' ');
        TFileOutput(path).Write(bytes);
        UNIT_ASSERT(TStateFile::Open(dir.Name(), "cluster")->GetState() == expected);

        bytes += ' ';
        TFileOutput(path).Write(bytes);
        UNIT_ASSERT_EXCEPTION_CONTAINS(TStateFile::Open(dir.Name(), "cluster"), yexception, "state.json exceeds size limit");
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(path).ReadAll(), bytes);
    }

    Y_UNIT_TEST(PendingGenerationAboveHighWaterIsCorrupt) {
        TTempDir dir;
        const TString corrupt = R"({"state_schema":3,"mode":"observe","cluster_id":"cluster","generation_high_water":"7","pending_mutation":{"expected_generation":"8","update":{"a":"DISCONNECTED"},"kind":"failover","origin":"auto"}})";
        TFileOutput(StatePath(dir)).Write(corrupt);
        UNIT_ASSERT_EXCEPTION_CONTAINS(TStateFile::Open(dir.Name(), "cluster"), yexception, "exceeds generation_high_water");
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(StatePath(dir)).ReadAll(), corrupt);
    }

    Y_UNIT_TEST(WriteFailurePreservesOldFileAndMemory) {
        // A directory at the temporary path fails the write deterministically,
        // also for privileged runners that ignore permission bits.
        TTempDir dir;
        const auto file = TStateFile::Open(dir.Name(), "cluster");
        const auto before = file->GetState();
        const TString bytes = TFileInput(StatePath(dir)).ReadAll();
        UNIT_ASSERT_VALUES_EQUAL(mkdir(TemporaryPath(dir).c_str(), 0700), 0);
        UNIT_ASSERT(!file->Write(WithPending()).empty());
        UNIT_ASSERT(file->GetState() == before);
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(StatePath(dir)).ReadAll(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(rmdir(TemporaryPath(dir).c_str()), 0);
        UNIT_ASSERT_VALUES_EQUAL(file->Write(WithPending()), "");
        UNIT_ASSERT(file->GetState() == WithPending());
    }
}

} // namespace NBridgeSkipper
