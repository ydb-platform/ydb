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

    Y_UNIT_TEST(RedactsFieldsAndPreservesOrdinaryValues) {
        const TString yaml = R"(
# access_key: commented-credential
settings: {AccessKey: access-credential, secret_key: !example secret-credential, bucket: public}
secretable_secret_key: {Value: {Data: inline-credential}}
secretable_access_key: {secret_id: {id: public-reference}}
ordinary: {value: {data: public}}
)";
        const auto text = ConfigTextForDiagnostics(yaml);
        UNIT_ASSERT(!text.Contains("credential"));
        UNIT_ASSERT_VALUES_EQUAL(ConfigTextForDiagnostics(text), text);
        auto doc = NKikimr::NFyaml::TDocument::Parse(text);
        auto root = doc.Root().Map();
        UNIT_ASSERT_VALUES_EQUAL(root.at("settings").Map().at("bucket").Scalar(), "public");
        UNIT_ASSERT_VALUES_EQUAL(root.at("settings").Map().at("secret_key").Scalar(), "[REDACTED]");
        UNIT_ASSERT_VALUES_EQUAL(root.at("secretable_secret_key").Map().at("Value").Map().at("Data").Scalar(), "[REDACTED]");
        UNIT_ASSERT_VALUES_EQUAL(root.at("secretable_access_key").Map().at("secret_id").Map().at("id").Scalar(), "public-reference");
        UNIT_ASSERT_VALUES_EQUAL(root.at("ordinary").Map().at("value").Map().at("data").Scalar(), "public");
    }

    Y_UNIT_TEST(PreservesDocumentsAndJsonTypes) {
        const TString main = "config: {access_key: private, retries: 3}";
        const TString storage = "config: {secret_key: private, bucket: storage}";
        for (const TString& first : {main, TString("config: [private")}) {
            const auto text = ConfigBundleTextForDiagnostics(first, storage);
            UNIT_ASSERT(!text.Contains("private"));
            auto parser = NKikimr::NFyaml::TParser::Create(text);
            auto firstDoc = parser.NextDocument();
            UNIT_ASSERT(firstDoc);
            if (first == main) {
                UNIT_ASSERT_VALUES_EQUAL(firstDoc->Root().Map().at("config").Map().at("retries").Scalar(), "3");
            } else {
                UNIT_ASSERT_VALUES_EQUAL(firstDoc->Root().Scalar(), "[REDACTED]");
            }
            auto second = parser.NextDocument();
            UNIT_ASSERT(second);
            UNIT_ASSERT_VALUES_EQUAL(second->Root().Map().at("config").Map().at("bucket").Scalar(), "storage");
            UNIT_ASSERT(!parser.NextDocument());
        }
        const auto json = NJson::ReadJsonFastTree(ConfigTextForDiagnostics(
            R"({"secret\u005fkey":"private","retries":3,"enabled":true,"none":null,"string":"3"})"), true);
        UNIT_ASSERT_VALUES_EQUAL(json["secret_key"].GetStringSafe(), "[REDACTED]");
        UNIT_ASSERT_VALUES_EQUAL(json["retries"].GetIntegerSafe(), 3);
        UNIT_ASSERT(json["enabled"].GetBooleanSafe());
        UNIT_ASSERT(json["none"].IsNull());
        UNIT_ASSERT_VALUES_EQUAL(json["string"].GetStringSafe(), "3");
    }

    Y_UNIT_TEST(PreservesOrdinaryAnchorsMentionedInComments) {
        const TString yaml = R"(
---
level: &level 4 # reused from *level
# secret_key: removed-literal
copy: *level
text: "# secret_key: *level"
block: |
  # secret_key: *level
---
# secret_key: *level
port: 10
)";
        const auto text = ConfigTextForDiagnostics(yaml);
        UNIT_ASSERT(!text.Contains("reused from"));
        auto parser = NKikimr::NFyaml::TParser::Create(text);
        auto first = parser.NextDocument();
        UNIT_ASSERT(first);
        UNIT_ASSERT_VALUES_EQUAL(first->Root().Map().at("copy").ResolveAlias().Scalar(), "4");
        UNIT_ASSERT_VALUES_EQUAL(first->Root().Map().at("text").Scalar(), "# secret_key: *level");
        auto second = parser.NextDocument();
        UNIT_ASSERT(second);
        UNIT_ASSERT_VALUES_EQUAL(second->Root().Map().at("port").Scalar(), "10");
    }

    Y_UNIT_TEST(OmitsAmbiguousAndInvalidInputs) {
        for (const TString& yaml : TVector<TString>{
                "metadata: {cluster: private}\nconfig: {secret_key: private}",
                "secret_key: &cred private\nbucket: *cred",
                "bucket: &cred private\nsecret_key: *cred",
                "default: &cred private\n# secret_key: *cred",
                "default: &cred private\nsecret_key: # *cred",
                "default: &cred private\ntext: \"# quoted\" # settings: {\"secret_key\":*cred}",
                "data: &value {data: private}\ns3: {secretable_access_key: {value: {<<: *value}}}",
                "key: &name secret_key\n? *name\n: private",
                "secret_key: &cred {copy: *cred}",
                "---\nsafe: true\n---\nsecret_key: [private",
                "item: " + TString(250, '[') + "private" + TString(250, ']')}) {
            UNIT_ASSERT_VALUES_EQUAL(ConfigTextForDiagnostics(yaml), RedactedConfig);
        }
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
