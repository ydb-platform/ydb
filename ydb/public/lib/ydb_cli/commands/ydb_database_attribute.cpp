#include "ydb_database_attribute.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/cms/cms.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status/status.h>

#include <util/string/strip.h>

#include <memory>

namespace NYdb {
namespace NConsoleClient {

TCommandDatabaseAttribute::TCommandDatabaseAttribute()
    : TClientCommandTree("attribute", {"attr"}, "Database attributes operations")
{
    AddCommand(std::make_unique<TCommandDatabaseAttributeGet>());
    AddCommand(std::make_unique<TCommandDatabaseAttributeSet>());
    AddCommand(std::make_unique<TCommandDatabaseAttributeDel>());
}

TCommandDatabaseAttributeGet::TCommandDatabaseAttributeGet()
    : TDatabaseCommand("get", {"list"}, "Get attributes")
{}

int TCommandDatabaseAttributeGet::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    NCms::TCmsClient client(driver);
    auto result = client.GetDatabaseStatus(TargetDatabase(config), FillSettings(NCms::TGetDatabaseStatusSettings())).GetValueSync();
    NStatusHelpers::ThrowOnErrorOrPrintIssues(result);

    const auto& attrs = result.GetAttributes();
    for (const auto& attr : attrs) {
        Cout << attr.first << ": " << attr.second << Endl;
    }

    return EXIT_SUCCESS;
}

TCommandDatabaseAttributeSet::TCommandDatabaseAttributeSet()
    : TDatabaseCommand("set", {}, "Set attribute(s)")
{}

void TCommandDatabaseAttributeSet::Config(TConfig& config) {
    TDatabaseCommand::Config(config);
    config.SetFreeArgsNum(1, NLastGetopt::TOpts::UNLIMITED_ARGS);
    SetFreeArgTitle(0, "<ATTRIBUTE>", "NAME=VALUE (non-empty value)");
}

void TCommandDatabaseAttributeSet::Parse(TConfig& config) {
    TDatabaseCommand::Parse(config);

    for (size_t i = 0; i < config.ParseResult->GetFreeArgCount(); ++i) {
        TString attr = config.ParseResult->GetFreeArgs()[i];
        TVector<TString> items = StringSplitter(attr).Split('=').ToList<TString>();

        if (items.size() != 2) {
            throw TMisuseException()
                << "Bad format in attribute '" + attr + "'. NAME=VALUE expected";
        }

        const auto value = StripString(items.at(1));

        if (value.empty()) {
            throw TMisuseException()
                << "Bad attribute '" + attr + "'. Attribute value cannot be empty";
        }

        Attributes[items.at(0)] = value;
    }
}

int TCommandDatabaseAttributeSet::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    NCms::TCmsClient client(driver);

    NYdb::NCms::TAttributes attributes;
    for (const auto& kv : Attributes) {
        attributes.emplace(kv.first, kv.second);
    }

    auto settings = NCms::TAlterDatabaseSettings().AlterAttributes(attributes);
    auto status = client.AlterDatabase(TargetDatabase(config), FillSettings(settings)).GetValueSync();
    NStatusHelpers::ThrowOnErrorOrPrintIssues(status);
    return EXIT_SUCCESS;
}

TCommandDatabaseAttributeDel::TCommandDatabaseAttributeDel()
    : TDatabaseCommand("delete", {"del", "remove", "rm"}, "Delete attribute(s)")
{}

void TCommandDatabaseAttributeDel::Config(TConfig& config) {
    TDatabaseCommand::Config(config);
    config.SetFreeArgsNum(1, NLastGetopt::TOpts::UNLIMITED_ARGS);
    SetFreeArgTitle(0, "<ATTRIBUTE>", "NAME");
}

void TCommandDatabaseAttributeDel::Parse(TConfig& config) {
    TDatabaseCommand::Parse(config);

    for (size_t i = 0; i < config.ParseResult->GetFreeArgCount(); ++i) {
        TString key = config.ParseResult->GetFreeArgs()[i];

        Attributes.insert(key);
    }
}

int TCommandDatabaseAttributeDel::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    NCms::TCmsClient client(driver);

    NYdb::NCms::TAttributes attributes;
    for (const auto& kv : Attributes) {
        attributes.emplace(kv, "");
    }

    auto settings = NCms::TAlterDatabaseSettings().AlterAttributes(attributes);
    auto status = client.AlterDatabase(TargetDatabase(config), FillSettings(settings)).GetValueSync();
    NStatusHelpers::ThrowOnErrorOrPrintIssues(status);
    return EXIT_SUCCESS;
}

}
}
