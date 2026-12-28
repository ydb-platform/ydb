#include "config.h"

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>

#include <util/folder/tempdir.h>
#include <util/stream/file.h>

#include <stdexcept>

using namespace NYdb::NConsoleClient;

Y_UNIT_TEST_SUITE(ConfigurationManagerTests) {

    Y_UNIT_TEST(CreateEmptyConfig) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        {
            TConfigurationManager config(configPath);
            UNIT_ASSERT(!config.Root().IsDefined() || config.Root().IsNull() || config.Root().IsMap());
        }

        // File should not be created for empty config
        UNIT_ASSERT(!configPath.Exists());
    }

    Y_UNIT_TEST(RetrySaveAfterConfigDirectoryBecomesAvailable) {
        TTempDir tempDir;
        const auto directory = tempDir.Path() / "ydb";
        const auto path = directory / "config.yaml";
        // An old file occupies the path where the CLI needs a directory.
        TFileOutput(directory).Write("legacy");
        {
            TConfigurationManager config(path);
            config["interactive.enable_hints"].SetBool(true);
            UNIT_ASSERT_VALUES_EQUAL(TFileInput(directory).ReadAll(), "legacy");
            UNIT_ASSERT(config["interactive.enable_hints"].AsBool());
            directory.RenameTo(tempDir.Path() / "legacy.config");
        }

        // The pending change should be flushed on close without another edit.
        TConfigurationManager reopened(path);
        UNIT_ASSERT(reopened["interactive.enable_hints"].AsBool());
    }

    Y_UNIT_TEST(SetAndGetString) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        {
            TConfigurationManager config(configPath);
            config["key"].SetString("value");
        }

        // Reload and verify
        {
            TConfigurationManager config(configPath);
            UNIT_ASSERT_VALUES_EQUAL(config["key"].AsString(), "value");
        }
    }

    Y_UNIT_TEST(SetAndGetBool) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        {
            TConfigurationManager config(configPath);
            config["enabled"].SetBool(true);
            config["disabled"].SetBool(false);
        }

        {
            TConfigurationManager config(configPath);
            UNIT_ASSERT_VALUES_EQUAL(config["enabled"].AsBool(), true);
            UNIT_ASSERT_VALUES_EQUAL(config["disabled"].AsBool(), false);
        }
    }

    Y_UNIT_TEST(SetAndGetInt) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        {
            TConfigurationManager config(configPath);
            config["port"].SetInt(8080);
            config["negative"].SetInt(-42);
        }

        {
            TConfigurationManager config(configPath);
            UNIT_ASSERT_VALUES_EQUAL(config["port"].AsInt(), 8080);
            UNIT_ASSERT_VALUES_EQUAL(config["negative"].AsInt(), -42);
        }
    }

    Y_UNIT_TEST(NestedKeys) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        {
            TConfigurationManager config(configPath);
            config["section.key"].SetString("nested_value");
            config["section.subsection.deep"].SetInt(123);
        }

        {
            TConfigurationManager config(configPath);
            UNIT_ASSERT_VALUES_EQUAL(config["section.key"].AsString(), "nested_value");
            UNIT_ASSERT_VALUES_EQUAL(config["section.subsection.deep"].AsInt(), 123);

            // Access via chained operators
            UNIT_ASSERT_VALUES_EQUAL(config["section"]["key"].AsString(), "nested_value");
            UNIT_ASSERT_VALUES_EQUAL(config["section"]["subsection"]["deep"].AsInt(), 123);
        }
    }

    Y_UNIT_TEST(DefaultValues) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        TConfigurationManager config(configPath);

        UNIT_ASSERT_VALUES_EQUAL(config["missing"].AsString("default"), "default");
        UNIT_ASSERT_VALUES_EQUAL(config["missing"].AsBool(true), true);
        UNIT_ASSERT_VALUES_EQUAL(config["missing"].AsInt(42), 42);
        UNIT_ASSERT_VALUES_EQUAL(config["missing"].AsDouble(3.14), 3.14);
    }

    Y_UNIT_TEST(OverwriteValue) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        {
            TConfigurationManager config(configPath);
            config["key"].SetString("first");
        }

        {
            TConfigurationManager config(configPath);
            config["key"].SetString("second");
        }

        {
            TConfigurationManager config(configPath);
            UNIT_ASSERT_VALUES_EQUAL(config["key"].AsString(), "second");
        }
    }

    Y_UNIT_TEST(RemoveKey) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        {
            TConfigurationManager config(configPath);
            config["keep"].SetString("kept");
            config["remove"].SetString("removed");
        }

        {
            TConfigurationManager config(configPath);
            config["remove"].Remove();
        }

        {
            TConfigurationManager config(configPath);
            UNIT_ASSERT_VALUES_EQUAL(config["keep"].AsString(), "kept");
            UNIT_ASSERT(!config["remove"].IsDefined() || config["remove"].IsNull());
        }
    }

    Y_UNIT_TEST(RemoveNestedKey) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        {
            TConfigurationManager config(configPath);
            config["section.key1"].SetString("value1");
            config["section.key2"].SetString("value2");
        }

        {
            TConfigurationManager config(configPath);
            config["section.key1"].Remove();
        }

        {
            TConfigurationManager config(configPath);
            UNIT_ASSERT(!config["section.key1"].IsDefined() || config["section.key1"].IsNull());
            UNIT_ASSERT_VALUES_EQUAL(config["section.key2"].AsString(), "value2");
        }
    }

    Y_UNIT_TEST(PreserveOtherKeys) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        {
            TConfigurationManager config(configPath);
            config["a"].SetString("A");
            config["b"].SetString("B");
        }

        {
            TConfigurationManager config(configPath);
            config["c"].SetString("C");
        }

        {
            TConfigurationManager config(configPath);
            UNIT_ASSERT_VALUES_EQUAL(config["a"].AsString(), "A");
            UNIT_ASSERT_VALUES_EQUAL(config["b"].AsString(), "B");
            UNIT_ASSERT_VALUES_EQUAL(config["c"].AsString(), "C");
        }
    }

    Y_UNIT_TEST(NodeTypeChecks) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        {
            TConfigurationManager config(configPath);
            config["scalar"].SetString("value");
            config["nested.key"].SetString("nested");
        }

        {
            TConfigurationManager config(configPath);

            auto scalar = config["scalar"];
            UNIT_ASSERT(scalar.IsDefined());
            UNIT_ASSERT(scalar.IsScalar());
            UNIT_ASSERT(!scalar.IsMap());
            UNIT_ASSERT(!scalar.IsNull());

            auto nested = config["nested"];
            UNIT_ASSERT(nested.IsDefined());
            UNIT_ASSERT(nested.IsMap());
            UNIT_ASSERT(!nested.IsScalar());

            auto missing = config["missing"];
            UNIT_ASSERT(!missing.IsDefined() || missing.IsNull());
        }
    }

    Y_UNIT_TEST(ReloadConfig) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        TConfigurationManager config(configPath);
        config["key"].SetString("original");

        auto original = config["key"];
        auto selected = original;

        // Manually overwrite file
        {
            TFileOutput file(configPath);
            file << "key: modified\n";
        }

        // Before reload - still sees old value (cached)
        UNIT_ASSERT_VALUES_EQUAL(config["key"].AsString(), "original");

        // After reload - sees new value
        config.Reload();
        UNIT_ASSERT_VALUES_EQUAL(config["key"].AsString(), "modified");
        // A cached value remains available until the caller explicitly refreshes it.
        UNIT_ASSERT_VALUES_EQUAL(selected.AsString(), "original");
        const auto refreshed = config["key"];
        selected = refreshed;
        UNIT_ASSERT_VALUES_EQUAL(selected.AsString(), "modified");
        UNIT_ASSERT_VALUES_EQUAL(original.AsString(), "original");
    }

    Y_UNIT_TEST(RecoverAfterInterruptedConfigEdit) {
        TTempDir tempDir;
        const auto path = tempDir.Path() / "config.yaml";
        const TString truncated = "connections: [{endpoint: localhost";
        TFileOutput(path).Write(truncated);
        TConfigurationManager config(path);
        UNIT_ASSERT_VALUES_EQUAL(config["interactive.timeout"].AsDouble(2.5), 2.5);
        // Falling back to defaults should leave the user's file available for repair.
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(path).ReadAll(), truncated);

        TFileOutput(path).Write(R"(
            connections:
              - {name: staging, timeout: 1.5}
              - {name: production, timeout: auto}
            interactive:
              enable_hints: false
        )");
        config.Reload();
        auto connections = config["connections"];
        UNIT_ASSERT(connections.IsSequence());
        auto primary = connections[size_t{0}];
        UNIT_ASSERT_VALUES_EQUAL(primary["timeout"].AsDouble(), 1.5);
        auto fallback = connections[size_t{1}];
        UNIT_ASSERT_VALUES_EQUAL(fallback["timeout"].AsDouble(2.5), 2.5);
        UNIT_ASSERT_VALUES_EQUAL(fallback["name"].GetPath(), "connections[1].name");
        UNIT_ASSERT_EXCEPTION_CONTAINS(fallback["timeout"]["seconds"], std::runtime_error, "seconds");

        // A settings change must preserve the recovered list, including its non-numeric sentinel.
        config["interactive.enable_hints"].SetBool(true);
        TConfigurationManager saved(path);
        UNIT_ASSERT(saved["interactive.enable_hints"].AsBool());
        auto entries = saved["connections"];
        UNIT_ASSERT_VALUES_EQUAL(entries[size_t{0}]["name"].AsString(), "staging");
        UNIT_ASSERT_VALUES_EQUAL(entries[size_t{1}]["name"].AsString(), "production");
        UNIT_ASSERT_VALUES_EQUAL(entries[size_t{1}]["timeout"].AsString(), "auto");
    }

    Y_UNIT_TEST(DeeplyNestedPath) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        {
            TConfigurationManager config(configPath);
            config["a.b.c.d.e"].SetString("deep");
        }

        {
            TConfigurationManager config(configPath);
            UNIT_ASSERT_VALUES_EQUAL(config["a.b.c.d.e"].AsString(), "deep");
            UNIT_ASSERT_VALUES_EQUAL(config["a"]["b"]["c"]["d"]["e"].AsString(), "deep");
        }
    }

    Y_UNIT_TEST(MixedTypes) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        {
            TConfigurationManager config(configPath);
            config["string"].SetString("text");
            config["bool"].SetBool(true);
            config["int"].SetInt(42);
        }

        {
            TConfigurationManager config(configPath);
            UNIT_ASSERT_VALUES_EQUAL(config["string"].AsString(), "text");
            UNIT_ASSERT_VALUES_EQUAL(config["bool"].AsBool(), true);
            UNIT_ASSERT_VALUES_EQUAL(config["int"].AsInt(), 42);

            // Reset the whole configuration and save a single new override.
            config.Root().Remove();
            config["interactive.prompt"].SetString("custom");
        }

        {
            TConfigurationManager config(configPath);
            UNIT_ASSERT_VALUES_EQUAL(config["interactive.prompt"].AsString(), "custom");
            UNIT_ASSERT(config["string"].IsNull());
            UNIT_ASSERT(config["bool"].IsNull());
            UNIT_ASSERT(config["int"].IsNull());
        }
    }

    Y_UNIT_TEST(GetPath) {
        TTempDir tempDir;
        TFsPath configPath = tempDir.Path() / "config.yaml";

        TConfigurationManager config(configPath);
        UNIT_ASSERT_VALUES_EQUAL(config.GetPath(), configPath);

        auto node = config["section.key"];
        UNIT_ASSERT_VALUES_EQUAL(node.GetPath(), "section.key");
    }

}
