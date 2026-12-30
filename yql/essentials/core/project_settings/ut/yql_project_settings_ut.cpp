#include <yql/essentials/core/project_settings/convert/convert.h>
#include <yql/essentials/core/project_settings/proto/project_settings.pb.h>

#include <yql/essentials/core/facade/yql_facade.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/providers/common/provider/yql_data_provider_impl.h>
#include <yql/essentials/providers/config/yql_config_provider.h>
#include <yql/essentials/parser/pg_wrapper/interface/parser.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/yson/node/node_io.h>

#include <utility>

namespace NYql {
namespace {

class TAcceptingProjectSettingsProvider: public TDataProviderBase {
public:
    explicit TAcceptingProjectSettingsProvider(TString accepted)
        : Accepted_(std::move(accepted))
    {
    }

    TStringBuf GetName() const override {
        return "test";
    }
    bool AcceptsProjectSetting(const TProjectSettings::TPragma& pragma) const override {
        return pragma.Name == Accepted_;
    }

private:
    const TString Accepted_;
};

} // namespace

Y_UNIT_TEST_SUITE(TProjectSettingsTest) {

Y_UNIT_TEST(ConversionsPreserveSettings) {
    auto settings = ProjectSettingsFromYson(NYT::NodeFromYsonString(R"({
        "DefaultCluster"="cluster";
        "Parameters"={"$string"={"Type"=["DataType";"String"];"Data"="true"};
                      "$bool"={"Type"=["DataType";"Bool"];"Data"=%true}};
        "Attributes"={"text"="\"\\\n"; "nested"={"key"=42}; "list"=[%true;#]}
    })"));
    settings.AddPragma("Repeated", TVector<TString>{});
    settings.AddPragma("Repeated", TVector<TString>{"", "value"});
    settings.AddPragma("", TVector<TString>{""});
    const auto expected = ProjectSettingsToYson(settings);
    NProto::TProjectSettings proto;
    proto.SetDefaultCluster("cluster");
    proto.SetParameters(NYT::NodeToYsonString(settings.Parameters, NYT::NYson::EYsonFormat::Binary));
    UNIT_ASSERT(expected["Parameters"] == settings.Parameters);
    proto.SetAttributes(NYT::NodeToYsonString(settings.Attributes));
    proto.AddPragmas()->SetName("Repeated");
    auto* repeated = proto.AddPragmas();
    repeated->SetName("Repeated");
    repeated->AddValue("");
    repeated->AddValue("value");
    auto* emptyName = proto.AddPragmas();
    emptyName->SetName("");
    emptyName->AddValue("");
    UNIT_ASSERT(ProjectSettingsToYson(ProjectSettingsFromProto(proto)) == expected);
    UNIT_ASSERT(ProjectSettingsToYson(ProjectSettingsFromYson(expected)) == expected);
}

Y_UNIT_TEST(MalformedParametersYsonReportsParserError) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, {}, "test");
    auto program = factory.Create("test", "SELECT 1", "parameters");
    program->SetParametersYson("{");
    UNIT_ASSERT(!program->ParseSql());
    UNIT_ASSERT_STRING_CONTAINS(program->Issues().ToString(), "Invalid parameters: ");
}

Y_UNIT_TEST(InvalidProjectParametersThrowErrorException) {
    TProjectSettings settings;
    const TVector<std::pair<TStringBuf, TStringBuf>> cases = {
        {"[]", "Project parameters must be a map"},
        {R"({" "={Data=#;Type=[DataType;Yson]}})", "Project parameter name must not be blank"},
        {R"({"$"={Data=#;Type=[DataType;Yson]}})", "Project parameter name must include a name after $"},
        {R"({"$1"={Data=#;Type=[DataType;Yson]}})", "project parameter name must start with an ASCII letter after $: $1"},
        {R"({"$_name"={Data=#;Type=[DataType;Yson]}})", "project parameter name must start with an ASCII letter after $: $_name"},
        {R"({"$é"={Data=#;Type=[DataType;Yson]}})", "project parameter name must start with an ASCII letter after $: $é"},
        {R"({"$a-"={Data=#;Type=[DataType;Yson]}})", "project parameter name must contain only ASCII alphanumeric characters or underscore"},
        {R"({"$aé"={Data=#;Type=[DataType;Yson]}})", "project parameter name must contain only ASCII alphanumeric characters or underscore"},
        {R"({"$_"={Data=#;Type=[DataType;Yson]}})", "Project parameter name must not be anonymous: $_"},
        {R"({x={Data=#;Type=[DataType;Yson]}})", "Project parameter name must start with $: x"},
        {R"({"$x"=#})", "expected map for project parameter $x"},
        {R"({"$x"={Type=[DataType;Yson]}})", "expected Data key for parameter $x"},
        {R"({"$x"={Data=#}})", "missing Type for project parameter $x"},
        {R"({"$x"={Data=#;Type=String}})", "Type must be a YSON type list for project parameter $x"},
        {R"({"$x"={Data=#;Type=1}})", "Type must be a YSON type list for project parameter $x"},
        {R"({"$x"={Data=#;Type=[DataType;Yson];extra=1}})", "unexpected fields besides Data and Type for project parameter $x"},
    };
    for (const auto& [parameters, error] : cases) {
        settings.Parameters = NYT::NodeFromYsonString(parameters);
        UNIT_ASSERT_EXCEPTION_CONTAINS(settings.ValidateParameters(), TErrorException, error);
    }
}

Y_UNIT_TEST(StrictValidationChecksProjectParameterTypeDescriptors) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, {}, "test");
    for (const auto* descriptor : {"[]", "[UnknownType]", "[ListType;[DataType]]"}) {
        TProjectSettings settings;
        settings.Parameters["$x"] = NYT::TNode()("Data", "value")("Type", NYT::NodeFromYsonString(descriptor));
        factory.SetProjectSettings(settings);
        auto program = factory.Create("test", "SELECT 1", "parameters");
        program->SetStrictConfigValidation(true);
        UNIT_ASSERT(!program->ParseSql());
        UNIT_ASSERT_STRING_CONTAINS(program->Issues().ToString(), "Invalid type for project parameter: $x");
    }
}

Y_UNIT_TEST(StrictValidationDecodesUnusedProjectParameterDefaults) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, {}, "test");
    auto settings = ProjectSettingsFromYson(NYT::NodeFromYsonString(R"({"Parameters"={"$n"={"Type"=["DataType";"Int32"];"Data"="abc"}}})"));
    for (bool valid : {false, true}) {
        if (valid) {
            settings.Parameters["$n"]["Data"] = "42";
        }
        factory.SetProjectSettings(settings);
        auto program = factory.Create("test", "SELECT 1", "parameters");
        program->SetStrictConfigValidation(true);
        program->SetParametersYson(R"({"$n"={Data="123"}})");
        UNIT_ASSERT_VALUES_EQUAL_C(valid, program->ParseSql(), program->Issues().ToString());
        if (!valid) {
            UNIT_ASSERT_STRING_CONTAINS(program->Issues().ToString(), "Failed to parse data for parameter: $n");
        }
    }
}

Y_UNIT_TEST(StrictValidationChecksDataValues) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, {}, "test");
    for (const TStringBuf typeName : {"DyNumber", "JsonDocument", "Json", "Uuid", "Date"}) {
        const auto scalar = NYT::TNode::CreateList().Add("DataType").Add(typeName);
        for (bool valid : {false, true}) {
            const auto validData = typeName == "Uuid" ? "0123456789abcdef" : "0";
            const auto invalidData = typeName == "Date" ? "65535" : "abc";
            TProjectSettings settings;
            settings.Parameters["$x"]["Type"] = scalar;
            settings.Parameters["$x"]["Data"] = valid ? validData : invalidData;
            factory.SetProjectSettings(settings);
            auto program = factory.Create("test", "SELECT 1", "parameters");
            program->SetStrictConfigValidation(true);
            UNIT_ASSERT_VALUES_EQUAL_C(valid, program->ParseSql(), program->Issues().ToString());
            if (!valid) {
                UNIT_ASSERT_STRING_CONTAINS(program->Issues().ToString(), "Failed to parse data for parameter: $x");
            }
        }
    }
}

Y_UNIT_TEST(ProjectParametersReachProvidersWithQueryOverrides) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    NYT::TNode actual;
    TVector<TDataProviderInitializer> providers = {[&](const auto&, const auto&, const auto*, const auto*, auto, auto,
                                                       const auto&, const TYqlOperationOptions& options, auto, const auto&) {
        UNIT_ASSERT(options.ParametersYson);
        actual = *options.ParametersYson;
        return TDataProviderInfo{};
    }};
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, providers, "test");
    const auto settings = ProjectSettingsFromYson(NYT::NodeFromYsonString(R"({"Parameters"={"$x"={"Type"=["DataType";"String"];"Data"="default"};"$K__eep9_"={"Type"=["OptionalType";["DataType";"String"]];"Data"=#}}})"));
    factory.SetProjectSettings(settings);
    for (bool overrideParameter : {false, true}) {
        auto program = factory.Create("test", "SELECT $x, $K__eep9_", "parameters");
        auto expected = NYT::NodeFromYsonString(R"({"$x"={Data="default"};"$K__eep9_"={Data=#}})");
        if (overrideParameter) {
            program->SetParametersYson(R"({"$x"={Data="query"};"$new"={Data=[]}})");
            expected["$x"]["Data"] = "query";
            expected["$new"] = NYT::TNode()("Data", NYT::TNode::CreateList());
        }
        UNIT_ASSERT_C(program->ParseSql(), program->Issues().ToString());
        UNIT_ASSERT_C(program->Compile("test"), program->Issues().ToString());
        UNIT_ASSERT(actual == expected);
        UNIT_ASSERT_C(program->ExtractQueryParametersMetadata(), program->Issues().ToString());
        const auto metadata = NYT::NodeFromYsonString(program->GetExtractedQueryParametersMetadataYson());
        for (const auto& [name, parameter] : settings.Parameters.AsMap()) {
            UNIT_ASSERT(metadata[name] == parameter["Type"]);
        }
    }
}

Y_UNIT_TEST(FileAttachmentsRoundTrip) {
    NProto::TProjectSettings proto;
    auto* empty = proto.AddFiles();
    empty->SetName("empty");
    empty->SetContent("");
    auto* binary = proto.AddFiles();
    binary->SetName("/home/binary");
    binary->SetContent(TString("a\0b", 3));
    const auto settings = ProjectSettingsFromProto(proto);
    const auto restored = ProjectSettingsFromYson(ProjectSettingsToYson(settings));
    UNIT_ASSERT_VALUES_EQUAL(restored.Files.size(), 2);
    for (size_t i = 0; i < restored.Files.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(restored.Files[i].Name, proto.GetFiles(i).GetName());
        UNIT_ASSERT_VALUES_EQUAL(restored.Files[i].Content, proto.GetFiles(i).GetContent());
    }
}

Y_UNIT_TEST(FileAttachmentsRequireNameAndContent) {
    NProto::TProjectSettings proto;
    auto* file = proto.AddFiles();
    file->SetName("empty");
    UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectSettingsFromProto(proto), yexception, "Content");
    file->ClearName();
    file->SetContent("");
    UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectSettingsFromProto(proto), yexception, "name");
    UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectSettingsFromYson(NYT::NodeFromYsonString(R"({"Files"=[{"Name"="empty"}]})")), yexception, "Files.Content");
    UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectSettingsFromYson(NYT::NodeFromYsonString(R"({"Files"=[{"Content"=""}]})")), yexception, "Files.Name");

    for (const auto* name : {"", " \t"}) {
        file->SetName(name);
        UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectSettingsFromProto(proto), yexception, "name");
        TProjectSettings settings;
        settings.Files = {{.Name = name, .Content = ""}};
        UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectSettingsFromYson(ProjectSettingsToYson(settings)), yexception, "name");
        UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectFilesToUserDataTable(settings), yexception, "name");
    }
}

Y_UNIT_TEST(FileAttachmentsRequireHomePrefix) {
    for (const auto* name : {"/", "/home", "/home2/file", "/other/file"}) {
        TProjectSettings settings;
        settings.Files = {{.Name = name, .Content = ""}};
        UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectFilesToUserDataTable(settings), yexception, TString("Only /home/ prefix is allowed for project files: ") + name);
    }
}

Y_UNIT_TEST(FileAttachmentsRejectDuplicateCanonicalNames) {
    for (const auto* secondName : {"file", "/home/file"}) {
        NProto::TProjectSettings proto;
        TProjectSettings settings;
        for (const auto* name : {"file", secondName}) {
            auto* file = proto.AddFiles();
            file->SetName(name);
            file->SetContent("");
            settings.Files.push_back({.Name = name, .Content = ""});
        }
        UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectSettingsFromProto(proto), yexception, "Duplicate project file name");
        UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectSettingsFromYson(ProjectSettingsToYson(settings)), yexception, "Duplicate project file name");
        UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectFilesToUserDataTable(settings), yexception, "Duplicate project file name");
    }
}

Y_UNIT_TEST(UserFilesOverrideProjectFiles) {
    const auto key = TUserDataStorage::ComposeUserDataKey("attachment");
    TUserDataBlock project;
    project.Type = EUserDataType::RAW_INLINE_DATA;
    project.Data = "project";
    auto storage = MakeIntrusive<TUserDataStorage>(nullptr, TUserDataTable{}, nullptr, nullptr, TUserDataTable{{key, project}});
    UNIT_ASSERT(storage->ContainsUserDataBlock(key));
    UNIT_ASSERT(!storage->ContainsUserDataBlock(key, /*includeProjectData=*/false));
    UNIT_ASSERT_VALUES_EQUAL(storage->GetUserDataBlock(key).Data, "project");
    auto main = project;
    main.Data = "";
    storage->AddUserDataBlock(key, main);
    UNIT_ASSERT(storage->ContainsUserDataBlock(key, /*includeProjectData=*/false));
    UNIT_ASSERT_VALUES_EQUAL(storage->GetUserDataBlock(key).Data, "");
    UNIT_ASSERT_EXCEPTION(storage->AddUserDataBlock(key, main), yexception);
    storage->SetUserDataTable({{key, main}});
    UNIT_ASSERT_VALUES_EQUAL(storage->GetUserDataBlock(key).Data, "");
    storage->SetUserDataTable({});
    UNIT_ASSERT_VALUES_EQUAL(storage->GetUserDataBlock(key).Data, "project");
}

Y_UNIT_TEST(ProjectFilesInFolders) {
    const auto shared = TUserDataStorage::ComposeUserDataKey("dir/shared");
    const auto userOnly = TUserDataStorage::ComposeUserDataKey("dir/user");
    const auto nested = TUserDataStorage::ComposeUserDataKey("dir/nested/project");
    const auto sibling = TUserDataStorage::ComposeUserDataKey("dir-other/project");
    const TUserDataBlock user{.Type = EUserDataType::RAW_INLINE_DATA, .Data = "user"};
    const TUserDataBlock project{.Type = EUserDataType::RAW_INLINE_DATA, .Data = "project"};
    auto storage = MakeIntrusive<TUserDataStorage>(nullptr, TUserDataTable{{shared, user}, {userOnly, user}}, nullptr, nullptr,
                                                   TUserDataTable{{shared, project}, {nested, project}, {sibling, project}});

    UNIT_ASSERT(storage->ContainsUserDataFolder("dir/nested"));
    UNIT_ASSERT(!storage->ContainsUserDataFolder("missing"));
    const auto folder = storage->FindUserDataFolder("/home/dir/");
    UNIT_ASSERT(folder);
    UNIT_ASSERT_VALUES_EQUAL(folder->size(), 3);
    UNIT_ASSERT_VALUES_EQUAL(folder->at(shared)->Data, "user");
    UNIT_ASSERT_VALUES_EQUAL(folder->at(userOnly)->Data, "user");
    UNIT_ASSERT_VALUES_EQUAL(folder->at(nested)->Data, "project");

    const auto directory = storage->GetDirectoryContent("dir");
    UNIT_ASSERT_VALUES_EQUAL(directory.size(), 3);
    UNIT_ASSERT_VALUES_EQUAL(directory.at("shared")->Data, "user");
    UNIT_ASSERT_VALUES_EQUAL(directory.at("user")->Data, "user");
    UNIT_ASSERT(!directory.at("nested"));
    const auto nestedDirectory = storage->GetDirectoryContent("dir/nested");
    UNIT_ASSERT_VALUES_EQUAL(nestedDirectory.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(nestedDirectory.at("project")->Data, "project");

    storage->SetUserDataTable({});
    const auto fallback = storage->GetDirectoryContent("dir");
    UNIT_ASSERT_VALUES_EQUAL(fallback.size(), 2);
    UNIT_ASSERT_VALUES_EQUAL(fallback.at("shared")->Data, "project");
}

Y_UNIT_TEST(InvalidProtoSettings) {
    NProto::TProjectSettings proto;
    proto.SetAttributes("[]");
    UNIT_ASSERT_EXCEPTION(ProjectSettingsFromProto(proto), yexception);
    proto.SetAttributes("{broken");
    UNIT_ASSERT_EXCEPTION(ProjectSettingsFromProto(proto), yexception);
}

Y_UNIT_TEST(ProgramProvidesProjectAttachments) {
    TUserDataStorage::TPtr storage;
    TVector<TDataProviderInitializer> providers = {[&](const auto&, const auto&, const auto*, const auto*, auto, auto types, const auto&...) {
        storage = types->UserDataStorage;
        TDataProviderInfo info;
        info.Names.insert("custom");
        info.Source = MakeIntrusive<TAcceptingProjectSettingsProvider>("custom.Option");
        return info;
    }};
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, providers, "test");
    factory.SetLanguageVersion(GetMaxLangVersion());
    factory.EnableAutoUseYqlLibs();
    factory.SetProjectSettings(ProjectSettingsFromYson(NYT::NodeFromYsonString(R"({"Files"=[
        {"Name"="inline";"Content"="project"};
        {"Name"="/home/shadowed";"Content"="project fallback"};
        {"Name"="yql_libs/example.sql";"Content"="SELECT 1"}
    ]})")));
    factory.AddUserDataTable({{TUserDataStorage::ComposeUserDataKey("shadowed"),
                               {.Type = EUserDataType::RAW_INLINE_DATA, .Data = "user"}}});
    auto program = factory.Create("test", "SELECT 1", "attachments");
    UNIT_ASSERT(program->ParseSql());
    UNIT_ASSERT_C(program->Compile("test"), program->Issues().ToString());
    UNIT_ASSERT(storage);
    UNIT_ASSERT_VALUES_EQUAL(storage->GetUserDataBlock(TUserDataStorage::ComposeUserDataKey("inline")).Data, "project");
    UNIT_ASSERT_VALUES_EQUAL(storage->GetLibraries(), TVector<TString>{"yql_libs/example.sql"});
    const auto shadowedKey = TUserDataStorage::ComposeUserDataKey("/home/shadowed");
    UNIT_ASSERT_VALUES_EQUAL(storage->GetUserDataBlock(shadowedKey).Data, "user");

    storage->SetUserDataTable({});
    const auto& literal = storage->GetUserDataBlock(shadowedKey);
    UNIT_ASSERT(literal.Type == EUserDataType::RAW_INLINE_DATA);
    UNIT_ASSERT_VALUES_EQUAL(literal.Data, "project fallback");
}

Y_UNIT_TEST(ExtendedSettingsRoundTrip) {
    const auto settings = ProjectSettingsFromYson(NYT::NodeFromYsonString(R"({
        "DefaultCluster"="project_cluster";
        "Attributes"={"label"="project"; "nested"={"key"=42}; "list"=[%true; #]}
    })"));
    UNIT_ASSERT_VALUES_EQUAL(settings.DefaultCluster, "project_cluster");
    const auto restored = ProjectSettingsFromYson(ProjectSettingsToYson(settings));
    UNIT_ASSERT_VALUES_EQUAL(restored.DefaultCluster, settings.DefaultCluster);
    UNIT_ASSERT(restored.Attributes == settings.Attributes);
    const auto empty = ProjectSettingsFromYson(ProjectSettingsToYson({}));
    UNIT_ASSERT(empty.DefaultCluster.empty());
    UNIT_ASSERT(empty.Attributes.AsMap().empty());
}

Y_UNIT_TEST(InvalidExtendedSettings) {
    for (const TStringBuf yson : {
             R"({"DefaultCluster"=[]})", R"({"Attributes"=[]})"}) {
        UNIT_ASSERT_EXCEPTION(ProjectSettingsFromYson(NYT::NodeFromYsonString(yson)), yexception);
    }
}

Y_UNIT_TEST(ConversionErrorsIncludeContext) {
    const TVector<std::pair<TStringBuf, TStringBuf>> cases = {
        {"[]", "root"},
        {R"({"DefaultCluster"=[]})", "DefaultCluster"},
        {R"({"Attributes"=[]})", "Attributes"},
        {R"({"Parameters"=[]})", "Parameters"},
        {R"({"Parameters"={" "={"Data"=#}}})", "Parameters"},
        {R"({"Parameters"={"$x"=#}})", "Parameters"},
        {R"({"Parameters"={"$x"={}}})", "Parameters"},
        {R"({"Parameters"={"$x"={"Data"=#;"extra"=%false}}})", "Parameters"},
        {R"({"Pragmas"={}})", "Pragmas"},
        {R"({"Pragmas"=[{}]})", "Pragmas.Value"},
        {R"({"Pragmas"=[{"Value"=42}]})", "Pragmas.Value"},
        {R"({"Pragmas"=[{"Value"=[42]}]})", "Pragmas.Value"},
        {R"({"Pragmas"=[{"Value"=[]}]})", "Pragmas.Name"},
        {R"({"Pragmas"=[{"Value"=[];"Name"=42}]})", "Pragmas.Name"},
    };
    for (const auto& [yson, field] : cases) {
        UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectSettingsFromYson(NYT::NodeFromYsonString(yson)), yexception,
                                       TString("Failed to parse project settings field ") + field);
    }
    NProto::TProjectSettings proto;
    proto.SetAttributes("{broken");
    UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectSettingsFromProto(proto), yexception, "Failed to parse project settings protobuf Attributes:");
    proto.ClearAttributes();
    proto.SetParameters("{broken");
    UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectSettingsFromProto(proto), yexception, "Failed to parse project settings protobuf Parameters:");
    proto.SetParameters(R"({"$x"={Other=#}})");
    UNIT_ASSERT_EXCEPTION_CONTAINS(ProjectSettingsFromProto(proto), yexception, "expected Data key for parameter $x");
}

Y_UNIT_TEST(DefaultClusterAndUsePrecedence) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, {}, "test");
    TProjectSettings settings;
    settings.DefaultCluster = "project_cluster";
    factory.SetProjectSettings(settings);
    NSQLTranslation::TTranslationSettings translation;
    translation.ClusterMapping = {{"project_cluster", "yt"}, {"query_cluster", "yt"}, {"config_cluster", "yt"}};
    translation.DefaultCluster = "config_cluster";
    auto program = factory.Create("test", "SELECT * FROM Input", "project");
    program->SetStrictConfigValidation(true);
    UNIT_ASSERT_C(program->ParseSql(translation), program->Issues().ToString());
    UNIT_ASSERT_STRING_CONTAINS(program->AstRoot()->ToString(), "project_cluster");
    program = factory.Create("test", "USE query_cluster; SELECT * FROM Input", "query");
    program->SetStrictConfigValidation(true);
    UNIT_ASSERT_C(program->ParseSql(translation), program->Issues().ToString());
    UNIT_ASSERT_STRING_CONTAINS(program->AstRoot()->ToString(), "query_cluster");
}

Y_UNIT_TEST(UnknownDefaultClusterReportsIssue) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, {}, "test");
    TProjectSettings settings;
    settings.DefaultCluster = "unknown_project_cluster";
    factory.SetProjectSettings(settings);
    NSQLTranslation::TTranslationSettings translation;
    translation.ClusterMapping = {{"query_cluster", "yt"}};
    for (const TStringBuf query : {"SELECT 1", "SELECT * FROM Input", "USE query_cluster; SELECT * FROM Input"}) {
        for (bool strict : {false, true}) {
            auto program = factory.Create("test", TString(query), "unknown-cluster");
            program->SetStrictConfigValidation(strict);
            UNIT_ASSERT(!program->ParseSql(translation));
            UNIT_ASSERT_STRING_CONTAINS(program->Issues().ToString(), "Unknown default cluster: unknown_project_cluster");
        }
    }
}

Y_UNIT_TEST(OperationAttributesOverrideProjectAttributes) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    NYT::TNode actualAttrs;
    TVector<TDataProviderInitializer> providers = {[&](const auto&, const auto&, const auto&, const auto&, const auto&, const auto&,
                                                       const auto&, const auto& options, const auto&...) {
        UNIT_ASSERT(options.AttrsYson);
        actualAttrs = NYT::NodeFromYsonString(*options.AttrsYson);
        return TDataProviderInfo{};
    }};
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, providers, "test");
    TProjectSettings settings;
    settings.Attributes = NYT::TNode()("shared", "project")("project_only", 1)("nested", NYT::TNode()("project", 1));
    factory.SetProjectSettings(settings);
    auto program = factory.Create("test", "SELECT 1", "project");
    UNIT_ASSERT(program->ParseSql());
    UNIT_ASSERT(program->Compile("test"));
    UNIT_ASSERT(actualAttrs == settings.Attributes);
    program = factory.Create("test", "SELECT 1", "operation");
    program->SetOperationAttrsYson("{shared=operation;operation_only=2;nested={operation=2;};}");
    UNIT_ASSERT(program->ParseSql());
    UNIT_ASSERT(program->Compile("test"));
    UNIT_ASSERT_VALUES_EQUAL(actualAttrs["shared"].AsString(), "operation");
    UNIT_ASSERT_VALUES_EQUAL(actualAttrs["project_only"].AsInt64(), 1);
    UNIT_ASSERT_VALUES_EQUAL(actualAttrs["operation_only"].AsInt64(), 2);
    UNIT_ASSERT(!actualAttrs["nested"].HasKey("project"));
    UNIT_ASSERT_VALUES_EQUAL(actualAttrs["nested"]["operation"].AsInt64(), 2);
}

Y_UNIT_TEST(CorrectingOperationAttributesClearsDiagnostic) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, {}, "test");
    for (bool sql : {false, true}) {
        auto program = factory.Create("test", sql ? "SELECT 1" : "(return world)", "attributes");
        program->SetOperationAttrsYson("{");
        const bool parsed = sql ? program->ParseSql() : program->ParseYql();
        UNIT_ASSERT(!parsed);
        UNIT_ASSERT_VALUES_EQUAL(program->Issues().Size(), 1U);
        UNIT_ASSERT_STRING_CONTAINS(program->CompletedIssues().ToString(), "Invalid operation attributes");

        program->SetOperationAttrsYson("{}");
        UNIT_ASSERT_C(program->Issues().Empty(), program->Issues().ToString());
        UNIT_ASSERT(program->CompletedIssues().Empty());
    }
}

Y_UNIT_TEST(ValidateOperationAttributesBeforeProviderInitialization) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    NYT::TNode actualAttrs;
    TVector<TDataProviderInitializer> providers = {[&](const auto&, const auto&, const auto&, const auto&, const auto&, const auto&,
                                                       const auto&, const auto& options, const auto&...) {
        UNIT_ASSERT(options.AttrsYson);
        actualAttrs = NYT::NodeFromYsonString(*options.AttrsYson);
        return TDataProviderInfo{};
    }};
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, providers, "test");
    TProjectSettings settings;
    settings.Attributes = NYT::TNode()("project_only", 1);
    factory.SetProjectSettings(settings);
    auto program = factory.Create("test", "SELECT 1", "retry");
    UNIT_ASSERT(program->ParseSql());
    program->SetOperationAttrsYson("{");
    UNIT_ASSERT(!program->Compile("test"));
    UNIT_ASSERT(actualAttrs.IsUndefined());
    UNIT_ASSERT_STRING_CONTAINS(program->Issues().ToString(), "Invalid operation attributes");

    program->SetOperationAttrsYson("{operation_only=2;}");
    UNIT_ASSERT(program->Compile("test"));
    UNIT_ASSERT(program->Issues().Empty());
    UNIT_ASSERT_VALUES_EQUAL(actualAttrs["project_only"].AsInt64(), 1);
    UNIT_ASSERT_VALUES_EQUAL(actualAttrs["operation_only"].AsInt64(), 2);
}

Y_UNIT_TEST(EmptyProjectLeavesOperationAttributesUnset) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    bool initialized = false;
    TVector<TDataProviderInitializer> providers = {[&](const auto&, const auto&, const auto&, const auto&, const auto&, const auto&,
                                                       const auto&, const auto& options, const auto&...) {
        initialized = true;
        UNIT_ASSERT(!options.AttrsYson);
        UNIT_ASSERT(!options.ParametersYson);
        return TDataProviderInfo{};
    }};
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, providers, "test");
    auto program = factory.Create("test", "SELECT 1", "empty");
    UNIT_ASSERT(program->ParseSql());
    UNIT_ASSERT(program->Compile("test"));
    UNIT_ASSERT(initialized);
}

Y_UNIT_TEST(FromYsonPreservesPragmas) {
    const auto settings = ProjectSettingsFromYson(NYT::NodeFromYsonString(R"({"Pragmas"=[
        {"Name"="UnicodeLiterals";"Value"=[]};
        {"Name"="config.flags";"Value"=["LLVM"; "OFF"]};
        {"Name"="UnicodeLiterals";"Value"=[""]}
    ]})"));
    UNIT_ASSERT_VALUES_EQUAL(settings.Pragmas.size(), 3);
    UNIT_ASSERT_VALUES_EQUAL(settings.Pragmas[0].Name, "UnicodeLiterals");
    UNIT_ASSERT(settings.Pragmas[0].Value.empty());
    UNIT_ASSERT_VALUES_EQUAL(settings.Pragmas[1].Name, "config.flags");
    UNIT_ASSERT_VALUES_EQUAL(settings.Pragmas[1].Value, (TVector<TString>{"LLVM", "OFF"}));
    UNIT_ASSERT_VALUES_EQUAL(settings.Pragmas[2].Name, "UnicodeLiterals");
    UNIT_ASSERT_VALUES_EQUAL(settings.Pragmas[2].Value, TVector<TString>{""});
}

Y_UNIT_TEST(FromYsonEmptySettings) {
    UNIT_ASSERT(ProjectSettingsFromYson(NYT::NodeFromYsonString("{}")).Pragmas.empty());
    UNIT_ASSERT(ProjectSettingsFromYson(NYT::NodeFromYsonString(R"({"Pragmas"=[]})")).Pragmas.empty());
}

Y_UNIT_TEST(FromYsonRejectsInvalidSettings) {
    for (const TStringBuf yson : {
             "", "{invalid}", "[]", "#",
             R"({"Pragmas"={}})",
             R"({"Pragmas"=[{}]})",
             R"({"Pragmas"=[{"Name"=1;"Value"=[]}]})",
             R"({"Pragmas"=[{"Name"="UnicodeLiterals";"Value"=[%true]}]})",
             R"({"Pragmas"=[{"Name"="UnicodeLiterals";"Value"="true"}]})"}) {
        UNIT_ASSERT_EXCEPTION(ProjectSettingsFromYson(NYT::NodeFromYsonString(yson)), yexception);
    }
}

Y_UNIT_TEST(AddSingleValuePragma) {
    TProjectSettings settings;
    settings.AddPragma("yt.StaticPool", "my-pool");

    const auto* pragma = settings.FindPragma("yt.StaticPool");
    UNIT_ASSERT(pragma);
    UNIT_ASSERT_VALUES_EQUAL(pragma->Name, "yt.StaticPool");
    UNIT_ASSERT_VALUES_EQUAL(pragma->Value.size(), 1U);
    UNIT_ASSERT_VALUES_EQUAL(pragma->Value[0], "my-pool");
}

Y_UNIT_TEST(AddMultiValuePragma) {
    TProjectSettings settings;
    settings.AddPragma("yt.StaticPool", TVector<TString>{"pool-1", "pool-2"});

    const auto* pragma = settings.FindPragma("yt.StaticPool");
    UNIT_ASSERT(pragma);
    UNIT_ASSERT_VALUES_EQUAL(pragma->Value.size(), 2U);
    UNIT_ASSERT_VALUES_EQUAL(pragma->Value[0], "pool-1");
    UNIT_ASSERT_VALUES_EQUAL(pragma->Value[1], "pool-2");
}

Y_UNIT_TEST(AddEmptyValuePragma) {
    TProjectSettings settings;
    settings.AddPragma("yt.StaticPool", TVector<TString>{});

    const auto* pragma = settings.FindPragma("yt.StaticPool");
    UNIT_ASSERT(pragma);
    UNIT_ASSERT(pragma->Value.empty());
}

} // Y_UNIT_TEST_SUITE(TProjectSettingsTest)

Y_UNIT_TEST_SUITE(TProjectSettingsValidation) {
Y_UNIT_TEST(ProgramValidatesTranslatorAndProviderSettingsTogether) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    TVector<TDataProviderInitializer> providers = {[](const auto&...) {
        TDataProviderInfo info;
        info.Names.insert("custom");
        info.Source = MakeIntrusive<TAcceptingProjectSettingsProvider>("custom.Option");
        return info;
    }};
    TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, providers, "test");
    factory.SetLanguageVersion(GetMaxLangVersion());
    TProjectSettings settings;
    settings.AddPragma("TablePathPrefix", "prefix/");
    settings.AddPragma("ClassicDivision", "false");
    settings.AddPragma("custom.Option", "value");
    settings.AddPragma("config.flags", TVector<TString>{"LLVM_OFF"});
    factory.SetProjectSettings(settings);
    NSQLTranslation::TTranslationSettings translation;
    translation.PgParser = true;
    auto program = factory.Create("test", "SELECT 1", "accepted");
    program->SetStrictConfigValidation(true);
    UNIT_ASSERT(program->ParseSql(translation));
    UNIT_ASSERT(program->Compile("test"));
    settings.AddPragma("typo.Option", "value");
    factory.SetProjectSettings(settings);
    program = factory.Create("test", "SELECT 1", "rejected");
    program->SetStrictConfigValidation(true);
    UNIT_ASSERT(program->ParseSql(translation));
    UNIT_ASSERT(!program->Compile("test"));
    UNIT_ASSERT_STRING_CONTAINS(program->Issues().ToString(), "typo.Option");
}

Y_UNIT_TEST(EachSettingNeedsOneAcceptingComponent) {
    TTypeAnnotationContext types;
    types.StrictConfigValidation = true;
    types.ProjectSettings.AddPragma("ClassicDivision", "false");
    types.AcceptedSqlProjectSettings.insert("ClassicDivision");
    types.ProjectSettings.AddPragma("cluster.Option", "value");
    types.ProjectSettings.AddPragma("sink.Option", "value");
    types.DataSourceMap["unrelated"] = MakeIntrusive<TAcceptingProjectSettingsProvider>("unrelated.Option");
    types.DataSourceMap["accepting"] = MakeIntrusive<TAcceptingProjectSettingsProvider>("cluster.Option");
    types.DataSinks.push_back(MakeIntrusive<TAcceptingProjectSettingsProvider>("sink.Option"));
    TExprContext ctx;
    UNIT_ASSERT(types.ValidateProjectSettings(ctx));
    UNIT_ASSERT(ctx.IssueManager.GetIssues().Empty());
    types.ProjectSettings.AddPragma("unknown.Option", "value");
    types.ProjectSettings.AddPragma("other.Unknown", "other-value");
    UNIT_ASSERT(!types.ValidateProjectSettings(ctx));
    const auto& issues = ctx.IssueManager.GetIssues();
    UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 2);
    UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "unknown.Option");
    UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "other.Unknown");
    UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "values: other-value");
    for (const auto& issue : issues) {
        UNIT_ASSERT_VALUES_EQUAL(issue.GetCode(), static_cast<ui32>(TIssuesIds::DEFAULT_ERROR));
        UNIT_ASSERT(issue.GetSeverity() == TSeverityIds::S_ERROR);
    }
}

Y_UNIT_TEST(TranslatorProjectSettingsRespectAllowlist) {
    auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    for (bool pg : {false, true}) {
        TProgramFactory factory(/*useRepeatableRandomAndTimeProviders=*/true, registry.Get(), 0, {}, "test");
        factory.SetLanguageVersion(GetMaxLangVersion());
        TProjectSettings settings;
        settings.AddPragma(pg ? "ClassicDivision" : "ApplicationName", pg ? TVector<TString>{"invalid"} : TVector<TString>{"one", "two"});
        factory.SetProjectSettings(settings);
        auto program = factory.Create("test", "SELECT 1", "invalid");
        program->SetStrictConfigValidation(true);
        NSQLTranslation::TTranslationSettings translation;
        translation.PgParser = pg;
        UNIT_ASSERT(program->ParseSql(translation));
        UNIT_ASSERT_VALUES_EQUAL_C(program->Compile("test"), pg, program->Issues().ToString());
        if (!pg) {
            UNIT_ASSERT_STRING_CONTAINS(program->Issues().ToString(), "ApplicationName");
        }
    }
}

Y_UNIT_TEST(NonStrictValidationIgnoresUnknownSettings) {
    TTypeAnnotationContext types;
    types.ProjectSettings.AddPragma("unknown.Option", "value");
    TExprContext ctx;
    UNIT_ASSERT(types.ValidateProjectSettings(ctx));
    UNIT_ASSERT(ctx.IssueManager.GetIssues().Empty());
}

Y_UNIT_TEST(SettingCanBelongToAnotherProviderUsingConfigCluster) {
    TTypeAnnotationContext types;
    types.StrictConfigValidation = true;
    types.ProjectSettings.AddPragma("config.StaticPool", "LLVM_OFF");
    const auto provider = CreateConfigProvider(types, /*config=*/nullptr, "test", {});
    TExprContext ctx;
    UNIT_ASSERT(provider->Initialize(ctx));
    UNIT_ASSERT(ctx.IssueManager.GetIssues().Empty());
    types.DataSourceMap["config"] = provider;
    types.DataSourceMap["yt"] = MakeIntrusive<TAcceptingProjectSettingsProvider>("config.StaticPool");
    UNIT_ASSERT(types.ValidateProjectSettings(ctx));
}

Y_UNIT_TEST(ConfigProviderReportsAllowedFlags) {
    TTypeAnnotationContext types;
    const auto provider = CreateConfigProvider(types, /*config=*/nullptr, "test", {});
    UNIT_ASSERT(provider->AcceptsProjectSetting({.Name = "config.flags", .Value = {"LLVM_OFF"}}));
    UNIT_ASSERT(!provider->AcceptsProjectSetting({.Name = "config.flags", .Value = {"NodesAllocationLimit", "1"}}));
    UNIT_ASSERT(!provider->AcceptsProjectSetting({.Name = "config.flags", .Value = {}}));
    UNIT_ASSERT(!provider->AcceptsProjectSetting({.Name = "other.flags", .Value = {"LLVM_OFF"}}));
}

Y_UNIT_TEST(PgTranslatorReportsRecognizedSettings) {
    const auto translator = NSQLTranslationPG::MakeTranslator();
    UNIT_ASSERT(translator->AcceptsProjectSetting({.Name = "TablePathPrefix", .Value = {"prefix/"}}));
    UNIT_ASSERT(!translator->AcceptsProjectSetting({.Name = "Unknown", .Value = {"value"}}));
}
} // Y_UNIT_TEST_SUITE(TProjectSettingsValidation)

} // namespace NYql
