#include "yaml_config_helpers.h"

#include <ydb/library/yaml_config/ut/protos/test_config.pb.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr::NYaml;

Y_UNIT_TEST_SUITE(ConfigTextForDiagnosticsTest) {
    Y_UNIT_TEST(PreservesSafeText) {
        for (const TString& config : TVector<TString>{
                "\n---\nbridge_config: {piles: [{name: main}]}\n",
                "settings: {secret_key: '[REDACTED]'}\n",
                R"("[REDACTED]")",
                R"({"description": "# not a comment"})",
                ""}) {
            UNIT_ASSERT_VALUES_EQUAL(ConfigTextForDiagnostics(config), config);
        }
    }

    Y_UNIT_TEST(RedactsConfigBundleDocumentsIndependently) {
        const TString main = "metadata: {kind: MainConfig}\nconfig: {access_key: private-main, bucket: main-bucket}";
        const TString storage = "metadata: {kind: StorageConfig}\nconfig: {secret_key: private-storage, bucket: storage-bucket}";
        const auto sanitized = ConfigBundleTextForDiagnostics(main, storage);
        UNIT_ASSERT(!sanitized.Contains("private-"));
        auto parser = NKikimr::NFyaml::TParser::Create(sanitized);
        auto mainDoc = parser.NextDocument();
        UNIT_ASSERT(mainDoc);
        auto mainConfig = mainDoc->Root().Map().at("config").Map();
        UNIT_ASSERT_VALUES_EQUAL(mainConfig.at("bucket").Scalar(), "main-bucket");
        UNIT_ASSERT_VALUES_EQUAL(mainConfig.at("access_key").Scalar(), "[REDACTED]");
        auto storageDoc = parser.NextDocument();
        UNIT_ASSERT(storageDoc);
        auto storageConfig = storageDoc->Root().Map().at("config").Map();
        UNIT_ASSERT_VALUES_EQUAL(storageConfig.at("bucket").Scalar(), "storage-bucket");
        UNIT_ASSERT_VALUES_EQUAL(storageConfig.at("secret_key").Scalar(), "[REDACTED]");
        UNIT_ASSERT(!parser.NextDocument());

        const auto withMalformedMain = ConfigBundleTextForDiagnostics("access_key: [private-main", storage);
        auto withMalformedParser = NKikimr::NFyaml::TParser::Create(withMalformedMain);
        auto hidden = withMalformedParser.NextDocument();
        UNIT_ASSERT(hidden);
        UNIT_ASSERT_VALUES_EQUAL(hidden->Root().Scalar(), "[REDACTED]");
        auto preserved = withMalformedParser.NextDocument();
        UNIT_ASSERT(preserved);
        UNIT_ASSERT_VALUES_EQUAL(preserved->Root().Map().at("config").Map().at("bucket").Scalar(), "storage-bucket");
        UNIT_ASSERT(!withMalformedParser.NextDocument());
    }

    Y_UNIT_TEST(PreservesConfigBundleText) {
        const TString main = "metadata: {kind: MainConfig}\nconfig: {bucket: main-bucket}";
        const TString storage = "metadata: {kind: StorageConfig}\nconfig: {bucket: storage-bucket}";
        for (const auto& storageDocument : TVector<TString>{storage, "---\n" + storage, "\n---\n" + storage}) {
            const auto sanitized = ConfigBundleTextForDiagnostics(main, storageDocument);
            UNIT_ASSERT_VALUES_EQUAL(sanitized, main + "\n---\n" + storage);
            auto parser = NKikimr::NFyaml::TParser::Create(sanitized);
            UNIT_ASSERT(parser.NextDocument());
            UNIT_ASSERT(parser.NextDocument());
            UNIT_ASSERT(!parser.NextDocument());
        }
        UNIT_ASSERT_VALUES_EQUAL(ConfigBundleTextForDiagnostics(main, {}), main);
        UNIT_ASSERT_VALUES_EQUAL(ConfigBundleTextForDiagnostics({}, storage), storage);

        const TString block = "config:\n  log_config:\n    cluster_name: |-\n      prod";
        const auto joined = ConfigBundleTextForDiagnostics(block, " \n---\n" + storage);
        auto parser = NKikimr::NFyaml::TParser::Create(joined);
        auto first = parser.NextDocument();
        UNIT_ASSERT(first);
        UNIT_ASSERT_VALUES_EQUAL(first->Root().Map().at("config").Map().at("log_config").Map().at("cluster_name").Scalar(), "prod");
        UNIT_ASSERT(parser.NextDocument());
        UNIT_ASSERT(!parser.NextDocument());
    }

    Y_UNIT_TEST(RedactsYamlCredentialsAndKeepsDocuments) {
        const TString config = R"(
---
bridge_config: {piles: [{name: main}]}
---
defaults: &defaults
  bucket: !example ordinary
  AccessKey: private-access
  secret_key: !example private-secret
settings:
  <<: *defaults
  endpoint: s3.example
)";
        const auto sanitized = ConfigTextForDiagnostics(config);
        UNIT_ASSERT(!sanitized.Contains("private-"));
        UNIT_ASSERT_VALUES_EQUAL(ConfigTextForDiagnostics(sanitized), sanitized);

        auto parser = NKikimr::NFyaml::TParser::Create(sanitized);
        auto first = parser.NextDocument();
        UNIT_ASSERT(first);
        auto piles = first->Root().Map().at("bridge_config").Map().at("piles").Sequence();
        UNIT_ASSERT_VALUES_EQUAL(piles.at(0).Map().at("name").Scalar(), "main");

        auto second = parser.NextDocument();
        UNIT_ASSERT(second);
        auto root = second->Root().Map();
        auto defaults = root.at("defaults").Map();
        UNIT_ASSERT(defaults.HasAnchor());
        UNIT_ASSERT_VALUES_EQUAL(defaults.at("bucket").Scalar(), "ordinary");
        const auto tag = defaults.at("bucket").Tag();
        UNIT_ASSERT(tag);
        UNIT_ASSERT_VALUES_EQUAL(*tag, "!example");
        UNIT_ASSERT_VALUES_EQUAL(defaults.at("AccessKey").Scalar(), "[REDACTED]");
        UNIT_ASSERT_VALUES_EQUAL(defaults.at("secret_key").Scalar(), "[REDACTED]");
        UNIT_ASSERT(root.at("settings").Map().at("<<").IsAlias());
        UNIT_ASSERT_VALUES_EQUAL(root.at("settings").Map().at("endpoint").Scalar(), "s3.example");
        UNIT_ASSERT(!parser.NextDocument());
    }

    Y_UNIT_TEST(RedactsInlineSecretableValues) {
        const TString config = R"(
settings:
  SecretableAccessKey: {value: {data: private-access}}
  secretable_secret_key: {Value: {Data: private-secret}}
reference:
  secretable_access_key:
    secret_id: {id: access-key-reference, owner_id: owner}
ordinary: {value: {data: public}}
)";
        const auto sanitized = ConfigTextForDiagnostics(config);
        UNIT_ASSERT(!sanitized.Contains("private-"));
        auto doc = NKikimr::NFyaml::TDocument::Parse(sanitized);
        const auto root = doc.Root().Map();
        const auto settings = root.at("settings").Map();
        const auto accessKey = settings.at("SecretableAccessKey").Map().at("value").Map();
        UNIT_ASSERT_VALUES_EQUAL(accessKey.at("data").Scalar(), "[REDACTED]");
        const auto secretKey = settings.at("secretable_secret_key").Map().at("Value").Map();
        UNIT_ASSERT_VALUES_EQUAL(secretKey.at("Data").Scalar(), "[REDACTED]");
        const auto reference = root.at("reference").Map().at("secretable_access_key").Map().at("secret_id").Map();
        UNIT_ASSERT_VALUES_EQUAL(reference.at("id").Scalar(), "access-key-reference");
        UNIT_ASSERT_VALUES_EQUAL(reference.at("owner_id").Scalar(), "owner");
        UNIT_ASSERT_VALUES_EQUAL(root.at("ordinary").Map().at("value").Map().at("data").Scalar(), "public");
    }

    Y_UNIT_TEST(RedactsYamlComments) {
        const TString config = R"(
settings:
  endpoint: s3.example
  # access_key: private-access
  # secret_key: private-secret
name: "value with #"
)";
        const auto sanitized = ConfigTextForDiagnostics(config);
        UNIT_ASSERT(!sanitized.Contains("private-"));
        UNIT_ASSERT_VALUES_EQUAL(ConfigTextForDiagnostics(sanitized), sanitized);
        auto doc = NKikimr::NFyaml::TDocument::Parse(sanitized);
        auto root = doc.Root().Map();
        UNIT_ASSERT_VALUES_EQUAL(root.at("settings").Map().at("endpoint").Scalar(), "s3.example");
        UNIT_ASSERT_VALUES_EQUAL(root.at("name").Scalar(), "value with #");
    }

    Y_UNIT_TEST(RedactsAnchoredCredentialAndPreservesAliases) {
        const TString config = R"(
settings:
  secret_key: &credential private-value
  access_key: *credential
  endpoint: s3.example
copy: *credential
# secret_key: *credential
)";
        const auto sanitized = ConfigTextForDiagnostics(config);
        UNIT_ASSERT(!sanitized.Contains("private-value"));
        UNIT_ASSERT_VALUES_EQUAL(ConfigTextForDiagnostics(sanitized), sanitized);

        auto doc = NKikimr::NFyaml::TDocument::Parse(sanitized);
        auto root = doc.Root().Map();
        auto settings = root.at("settings").Map();
        UNIT_ASSERT_VALUES_EQUAL(settings.at("secret_key").Scalar(), "[REDACTED]");
        UNIT_ASSERT_VALUES_EQUAL(settings.at("endpoint").Scalar(), "s3.example");
        UNIT_ASSERT(settings.at("secret_key").HasAnchor());
        UNIT_ASSERT(settings.at("access_key").IsAlias());
        UNIT_ASSERT(root.at("copy").IsAlias());
        UNIT_ASSERT_VALUES_EQUAL(settings.at("access_key").ResolveAlias().Scalar(), "[REDACTED]");
        UNIT_ASSERT_VALUES_EQUAL(root.at("copy").ResolveAlias().Scalar(), "[REDACTED]");
    }

    Y_UNIT_TEST(CommentAliasMustMatchAnchorInSameDocument) {
        const TString config = R"(
---
default: &local visible
text: "# secret_key: *local"
block: |
  # secret_key: *local
# wildcard: *
# unrelated alias: *local-extra
---
# secret_key: *local
port: 10
)";
        const auto sanitized = ConfigTextForDiagnostics(config);
        auto parser = NKikimr::NFyaml::TParser::Create(sanitized);
        auto first = parser.NextDocument();
        UNIT_ASSERT(first);
        auto root = first->Root().Map();
        UNIT_ASSERT_VALUES_EQUAL(root.at("default").Scalar(), "visible");
        UNIT_ASSERT_VALUES_EQUAL(root.at("text").Scalar(), "# secret_key: *local");
        UNIT_ASSERT_VALUES_EQUAL(root.at("block").Scalar(), "# secret_key: *local\n");
        UNIT_ASSERT_VALUES_EQUAL(sanitized.find("# wildcard:"), TString::npos);
        UNIT_ASSERT_VALUES_EQUAL(sanitized.find("# unrelated alias:"), TString::npos);
        auto second = parser.NextDocument();
        UNIT_ASSERT(second);
        UNIT_ASSERT_VALUES_EQUAL(second->Root().Map().at("port").Scalar(), "10");
    }

    Y_UNIT_TEST(PreservesJsonTypes) {
        const TString config = R"({"settings": {"secret\u005fkey": "private", "accessKey": "private",
            "secretableAccessKey": {"value": {"data": "private"}},
            "retries": 3, "enabled": true, "backup": null, "strings": ["3", "false", "null", "# literal"]}})";
        const auto sanitized = ConfigTextForDiagnostics(config);
        UNIT_ASSERT(!sanitized.Contains("private"));
        UNIT_ASSERT_VALUES_EQUAL(ConfigTextForDiagnostics(sanitized), sanitized);
        const auto json = NJson::ReadJsonFastTree(sanitized, true);
        const auto& settings = json["settings"];
        UNIT_ASSERT(settings.IsMap());
        UNIT_ASSERT_VALUES_EQUAL(settings["secret_key"].GetStringSafe(), "[REDACTED]");
        UNIT_ASSERT_VALUES_EQUAL(settings["accessKey"].GetStringSafe(), "[REDACTED]");
        UNIT_ASSERT_VALUES_EQUAL(settings["secretableAccessKey"]["value"]["data"].GetStringSafe(), "[REDACTED]");
        UNIT_ASSERT_VALUES_EQUAL(settings["retries"].GetIntegerSafe(), 3);
        UNIT_ASSERT(settings["enabled"].GetBooleanSafe());
        UNIT_ASSERT(settings["backup"].IsNull());
        const auto& strings = settings["strings"].GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL(strings.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(strings[0].GetStringSafe(), "3");
        UNIT_ASSERT_VALUES_EQUAL(strings[1].GetStringSafe(), "false");
        UNIT_ASSERT_VALUES_EQUAL(strings[2].GetStringSafe(), "null");
        UNIT_ASSERT_VALUES_EQUAL(strings[3].GetStringSafe(), "# literal");
    }

    Y_UNIT_TEST(SuppressesAmbiguousOrInvalidInput) {
        for (const TString& config : TVector<TString>{
                "defaults: &value private\nbridge_config: {piles: [{backup: {s3: {settings: {secret_key: *value}}}}]}",
                "defaults: &value private\n# secret_key: *value\n",
                "defaults: &value private\n# s3_client: {\"secret_key\":*value}\n",
                "defaults: &value private\ntext: \"# quoted\" # secret_key: *value\n",
                "settings: {secret_key: &value private}\ncopy: *value\nother: &value public",
                "settings: {secret_key: &value {copy: *value}}",
                "settings: {secret_key: &private private}\ncopy: *private",
                "data: &value {data: private}\nsettings: {secretable_access_key: {value: *value}}",
                "data: &value {data: private}\nsettings: {secretable_access_key: {value: {<<: *value}}}",
                "key: &name secret_key\n? *name\n: private",
                "---\npiles: []\n---\nsettings: {secret_key: private",
                "settings: {secret_key: private"}) {
            UNIT_ASSERT_VALUES_EQUAL(ConfigTextForDiagnostics(config), R"("[REDACTED]")");
        }
        TString deep = "item: ";
        deep.append(250, '[').append("private").append(250, ']');
        UNIT_ASSERT_VALUES_EQUAL(ConfigTextForDiagnostics(deep), R"("[REDACTED]")");
    }
}

Y_UNIT_TEST_SUITE(DefaultOpaqueConfigParser) {

    Y_UNIT_TEST(ParsesFieldsCorrectly) {
        const TString yamlTemplate = R"(
service_name: my-service
max_connections: 128
tls_enabled: true
endpoints:
- host: node1.example.com
  port: 8080
- host: node2.example.com
  port: 9090
)";
        TString yaml = "---\n" + yamlTemplate;
        // Checks for YAML doc and YAML subfield
        for ( int i = 0; i < 2; i++ ) {
            auto msg = DefaultOpaqueConfigParser<NYamlConfigTest::TTestServiceConfig>(yaml, true);
            UNIT_ASSERT(msg);
            // dynamic_cast is to verify that DefaultOpaqueConfigParser<TTestServiceConfig>
            // actually returns a TTestServiceConfig inside the shared_ptr<Message>.
            // CopyFrom() would silently succeed even if the function returned a wrong proto type
            // (as long as fields happened to match), masking a real bug.
            // CopyFrom() is correct choise for production code where you already trust the source type
            // and just need to extract the data.
            auto* cfg = dynamic_cast<const NYamlConfigTest::TTestServiceConfig*>(msg.get());
            UNIT_ASSERT(cfg != nullptr);

            UNIT_ASSERT(cfg->HasServiceName());
            UNIT_ASSERT_VALUES_EQUAL(cfg->GetServiceName(), "my-service");

            UNIT_ASSERT(cfg->HasMaxConnections());
            UNIT_ASSERT_VALUES_EQUAL(cfg->GetMaxConnections(), 128u);

            UNIT_ASSERT(cfg->HasTlsEnabled());
            UNIT_ASSERT_VALUES_EQUAL(cfg->GetTlsEnabled(), true);

            UNIT_ASSERT_VALUES_EQUAL(cfg->EndpointsSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(cfg->GetEndpoints(0).GetHost(), "node1.example.com");
            UNIT_ASSERT_VALUES_EQUAL(cfg->GetEndpoints(0).GetPort(), 8080u);
            UNIT_ASSERT_VALUES_EQUAL(cfg->GetEndpoints(1).GetHost(), "node2.example.com");
            UNIT_ASSERT_VALUES_EQUAL(cfg->GetEndpoints(1).GetPort(), 9090u);

            yaml = yamlTemplate;
        }
    }

    Y_UNIT_TEST(AbsentFieldsAreAbsent) {
        const TString yaml = R"(---
service_name: minimal
)";
        auto msg = DefaultOpaqueConfigParser<NYamlConfigTest::TTestServiceConfig>(yaml, true);
        UNIT_ASSERT(msg);
        NYamlConfigTest::TTestServiceConfig cfg;
        cfg.CopyFrom(*msg);

        UNIT_ASSERT(cfg.HasServiceName());
        UNIT_ASSERT_VALUES_EQUAL(cfg.GetServiceName(), "minimal");

        UNIT_ASSERT(!cfg.HasMaxConnections());
        UNIT_ASSERT(!cfg.HasTlsEnabled());
        UNIT_ASSERT_VALUES_EQUAL(cfg.EndpointsSize(), 0);
    }

    Y_UNIT_TEST(AllowsUnknownFieldsWhenEnabled) {
        const TString yaml = R"(
service_name: my-service
unknown_field_xyz: some_value
)";
        auto msg = DefaultOpaqueConfigParser<NYamlConfigTest::TTestServiceConfig>(yaml, true);
        UNIT_ASSERT(msg);
        NYamlConfigTest::TTestServiceConfig cfg;
        cfg.CopyFrom(*msg);

        UNIT_ASSERT(cfg.HasServiceName());
        UNIT_ASSERT_VALUES_EQUAL(cfg.GetServiceName(), "my-service");
    }

    Y_UNIT_TEST(ThrowsOnUnknownFieldsWhenDisabled) {
        const TString yaml = R"(
service_name: my-service
unknown_field_xyz: some_value
)";
        UNIT_CHECK_GENERATED_EXCEPTION(
            DefaultOpaqueConfigParser<NYamlConfigTest::TTestServiceConfig>(yaml, false),
            std::exception
        );
    }

    Y_UNIT_TEST(EmptyInputProducesEmptyProto) {
        const TString blanks[] = {"", " ", "\t", "\n", "\r\n", "  \t\n  \r\n  "};

        TString prefix = "---";
        // Checks for YAML doc and YAML subfield
        for ( int i = 0; i < 2; i++ ) {
            for (const auto& input : blanks) {
                auto msg = DefaultOpaqueConfigParser<NYamlConfigTest::TTestServiceConfig>(prefix + input, true);
                UNIT_ASSERT(!msg);
            }

            prefix = "";
        }
    }

    Y_UNIT_TEST(ThrowsOnMalformedYaml) {
        TString prefix = "---\n";
        // Checks for YAML doc and YAML subfield
        for ( int i = 0; i < 2; i++ ) {
            // Completely invalid YAML: bad indentation
            UNIT_CHECK_GENERATED_EXCEPTION(
                DefaultOpaqueConfigParser<NYamlConfigTest::TTestServiceConfig>(
                    prefix + "some random text", true),
                std::exception
            );

            // Unclosed quote
            UNIT_CHECK_GENERATED_EXCEPTION(
                DefaultOpaqueConfigParser<NYamlConfigTest::TTestServiceConfig>(
                    prefix + "service_name: \"unclosed\n", true),
                std::exception
            );

            // Duplicate key (strict YAML parsers reject this)
            UNIT_CHECK_GENERATED_EXCEPTION(
                DefaultOpaqueConfigParser<NYamlConfigTest::TTestServiceConfig>(
                    prefix + "service_name: first\nservice_name: second\n", true),
                std::exception
            );

            // Tabs in indentation (forbidden by YAML spec)
            UNIT_CHECK_GENERATED_EXCEPTION(
                DefaultOpaqueConfigParser<NYamlConfigTest::TTestServiceConfig>(
                    prefix + "endpoints:\n\t- host: bad\n", true),
                std::exception
            );

            prefix = "";
        }
    }
    Y_UNIT_TEST(CheckParserCreation) {
        const TString yaml = R"(
service_name: my-service
unknown_field_xyz: some_value
)";
        auto parser = std::bind(NKikimr::NYaml::DefaultOpaqueConfigParser<NYamlConfigTest::TTestServiceConfig>, std::placeholders::_1, true);

        auto msg = parser(yaml);
        UNIT_ASSERT(msg);
        NYamlConfigTest::TTestServiceConfig cfg;
        cfg.CopyFrom(*msg);

        UNIT_ASSERT(cfg.HasServiceName());
        UNIT_ASSERT_VALUES_EQUAL(cfg.GetServiceName(), "my-service");
    }
}
