#include <yql/essentials/providers/config/yql_config_provider.h>
#include <yql/essentials/providers/config/yql_config_flags.h>
#include <yql/essentials/providers/common/proto/gateways_config.pb.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/ast/yql_expr.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYql {
namespace {

void AddCoreFlag(TGatewaysConfig& config, TStringBuf name, const TVector<TString>& args = {}) {
    auto* flag = config.MutableYqlCore()->AddFlags();
    flag->SetName(TString(name));
    for (const auto& arg : args) {
        flag->AddArgs(arg);
    }
}

IGraphTransformer::TStatus ApplyPragma(IDataProvider& provider, TExprContext& ctx,
                                       TStringBuf name, const TVector<TString>& args = {}) {
    const auto pos = ctx.AppendPosition(TPosition(1, 1));
    TExprNode::TListType children = {
        ctx.NewWorld(pos),
        ctx.NewCallable(pos, "DataSource", {ctx.NewAtom(pos, "config")}),
        ctx.NewAtom(pos, name),
    };
    for (const auto& arg : args) {
        children.push_back(ctx.NewAtom(pos, arg));
    }

    auto input = ctx.NewCallable(pos, "Configure!", std::move(children));
    TExprNode::TPtr output;
    return provider.GetConfigurationTransformer().Transform(input, output, ctx);
}

} // namespace

Y_UNIT_TEST_SUITE(TConfigProviderFlagsTest) {
Y_UNIT_TEST(DedicatedPragmasAreNotEnumeratedAsFlags) {
    TTypeAnnotationContext types;
    TConfigFlags flags(types, {}, /*forPartialTypeCheck=*/false);
    THashSet<TString> names;
    flags.Enumerate([&](TStringBuf name, TConfigFlags::TPragmaMeta) {
        UNIT_ASSERT(!name.StartsWith("Impl_"));
        names.emplace(name);
    });
    UNIT_ASSERT(!names.contains("EmptyStructDistinctFix"));
    UNIT_ASSERT(!names.contains("StructMergeFix"));
    UNIT_ASSERT(names.contains("DisableMatchRecognize"));
    UNIT_ASSERT(names.contains("DisableStreamLookupJoin"));
}

Y_UNIT_TEST(ValidatesRegisteredArgumentBounds) {
    TTypeAnnotationContext types;
    TExprContext ctx;
    auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {});
    UNIT_ASSERT(provider->Initialize(ctx));
    const auto apply = [&](TStringBuf name, const TVector<TString>& args) {
        return ApplyPragma(*provider, ctx, name, args);
    };
    UNIT_ASSERT(apply("DisableStreamLookupJoin", {}) == IGraphTransformer::TStatus::Ok);
    UNIT_ASSERT(apply("UdfSupportsYield", {}) == IGraphTransformer::TStatus::Ok);
    UNIT_ASSERT(apply("UdfSupportsYield", {"false"}) == IGraphTransformer::TStatus::Ok);
    UNIT_ASSERT(apply("OptimizerFlags", {}) == IGraphTransformer::TStatus::Ok);
    UNIT_ASSERT(apply("DisableConstraintCheck", {"a", "b", "c"}) == IGraphTransformer::TStatus::Ok);
    UNIT_ASSERT(apply("DisableConstraintCheck", {}) == IGraphTransformer::TStatus::Error);
    UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "Expected at least 1 argument");
    UNIT_ASSERT(apply("DisableStreamLookupJoin", {"extra"}) == IGraphTransformer::TStatus::Error);
    UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "Expected 0 arguments");
    UNIT_ASSERT(apply("UdfSupportsYield", {"false", "extra"}) == IGraphTransformer::TStatus::Error);
    UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "Expected at most 1 argument");
}

Y_UNIT_TEST(DeferredPragmaStopsFollowingConfiguration) {
    TTypeAnnotationContext types;
    TExprContext ctx;
    auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {});
    UNIT_ASSERT(provider->Initialize(ctx));
    const auto pos = ctx.AppendPosition(TPosition(1, 1));
    const auto source = ctx.NewCallable(pos, "DataSource", {ctx.NewAtom(pos, "config")});
    const auto deferred = ctx.NewCallable(pos, "EvaluateAtom", {ctx.NewCallable(pos, "String", {ctx.NewAtom(pos, "true")})});
    const auto first = ctx.NewCallable(pos, "Configure!", {ctx.NewWorld(pos), source, ctx.NewAtom(pos, "UdfSupportsYield"), deferred});
    const auto last = ctx.NewCallable(pos, "Configure!", {first, source, ctx.NewAtom(pos, "Diagnostics")});
    TExprNode::TPtr output;
    UNIT_ASSERT(provider->GetConfigurationTransformer().Transform(last, output, ctx) == IGraphTransformer::TStatus::Ok);
    UNIT_ASSERT(output == last);
    UNIT_ASSERT(!types.UdfSupportsYield && !types.Diagnostics);
    UNIT_ASSERT_C(ApplyPragma(*provider, ctx, "UdfSupportsYield", {"false"}) == IGraphTransformer::TStatus::Ok, ctx.IssueManager.GetIssues().ToString());
    auto evaluated = ctx.ChangeChild(*first, 3, ctx.NewAtom(pos, "true"));
    auto resumed = ctx.ChangeChild(*last, 0, TExprNode::TPtr(evaluated));
    UNIT_ASSERT(provider->GetConfigurationTransformer().Transform(resumed, output, ctx) == IGraphTransformer::TStatus::Ok);
    UNIT_ASSERT(output->Child(0) == evaluated.Get());
    UNIT_ASSERT(types.UdfSupportsYield && types.Diagnostics);
}

Y_UNIT_TEST(PartialTypeCheckKeepsDeferredConfigurationInGraph) {
    TTypeAnnotationContext types;
    TExprContext ctx;
    auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {}, /*forPartialTypeCheck=*/true);
    UNIT_ASSERT(provider->Initialize(ctx));
    const auto pos = ctx.AppendPosition(TPosition(1, 1));
    const auto deferred = ctx.NewCallable(pos, "EvaluateAtom", {ctx.NewCallable(pos, "String", {ctx.NewAtom(pos, "true")})});
    const auto input = ctx.NewCallable(pos, "Configure!", {ctx.NewWorld(pos), ctx.NewCallable(pos, "DataSource", {ctx.NewAtom(pos, "config")}),
                                                           ctx.NewAtom(pos, "UdfSupportsYield"), deferred});
    const auto root = ctx.NewList(pos, {input});
    TExprNode::TPtr output;
    UNIT_ASSERT(provider->GetConfigurationTransformer().Transform(root, output, ctx) == IGraphTransformer::TStatus::Ok);
    UNIT_ASSERT(output == root);
}

Y_UNIT_TEST(DynamicLibraryPartialTypeCheckDoesNotCompileContent) {
    TTypeAnnotationContext types;
    TExprContext ctx;
    auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {}, /*forPartialTypeCheck=*/true);
    UNIT_ASSERT(provider->Initialize(ctx));
    const auto status = ApplyPragma(*provider, ctx, "DynamicLibrary", {"module", "not a library"});
    UNIT_ASSERT_C(status == IGraphTransformer::TStatus::Ok, ctx.IssueManager.GetIssues().ToString());
    UNIT_ASSERT(!types.Modules);
}

Y_UNIT_TEST(DynamicLibraryRegistersModule) {
    TTypeAnnotationContext types;
    types.Modules = std::make_shared<TModuleResolver>(NSQLTranslation::TTranslators(nullptr, nullptr, nullptr),
                                                      TModulesTable{}, 0, THashMap<TString, TString>{}, NSQLTranslation::TExtendedSqlFlags{});
    TExprContext ctx;
    auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {});
    UNIT_ASSERT(provider->Initialize(ctx));
    const auto status = ApplyPragma(*provider, ctx, "DynamicLibrary", {"module", "((let value (Int32 '42)) (export value))", "yqls"});
    UNIT_ASSERT_C(status == IGraphTransformer::TStatus::Ok, ctx.IssueManager.GetIssues().ToString());
    const auto* module = types.Modules->GetModule("/dynlib/module");
    UNIT_ASSERT(module);
    UNIT_ASSERT_VALUES_EQUAL(module->Symbols().at("value")->Head().Content(), "42");
}

Y_UNIT_TEST(PartialTypeCheckToleratesMissingFullResultDataSink) {
    TTypeAnnotationContext types;
    TExprContext ctx;
    auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {}, /*forPartialTypeCheck=*/true);
    UNIT_ASSERT(provider->Initialize(ctx));

    const auto status = ApplyPragma(*provider, ctx, "FullResultDataSink", {"yt"});
    UNIT_ASSERT_C(status == IGraphTransformer::TStatus::Ok, ctx.IssueManager.GetIssues().ToString());
    UNIT_ASSERT(ctx.IssueManager.GetIssues().Empty());
    UNIT_ASSERT(types.FullResultDataSink.empty());
}

Y_UNIT_TEST(FullResultDataSinkRejectsMissingProvider) {
    TTypeAnnotationContext types;
    TExprContext ctx;
    auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {});
    UNIT_ASSERT(provider->Initialize(ctx));

    UNIT_ASSERT(ApplyPragma(*provider, ctx, "FullResultDataSink", {"yt"}) == IGraphTransformer::TStatus::Error);
    UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "Unknown datasink for full result provider: yt");
    UNIT_ASSERT(types.FullResultDataSink.empty());
}

Y_UNIT_TEST(FullResultDataSinkValidatesArgumentCount) {
    for (bool partial : {false, true}) {
        for (const auto& args : {TVector<TString>{}, TVector<TString>{"yt", "extra"}}) {
            TTypeAnnotationContext types;
            TExprContext ctx;
            auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {}, partial);
            UNIT_ASSERT(provider->Initialize(ctx));

            UNIT_ASSERT(ApplyPragma(*provider, ctx, "FullResultDataSink", args) == IGraphTransformer::TStatus::Error);
            UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "Expected 1 argument");
            UNIT_ASSERT(types.FullResultDataSink.empty());
        }
    }
}

Y_UNIT_TEST(ProjectSettingsOverrideConfigAndQueryOverridesProject) {
    TTypeAnnotationContext types;
    types.ProjectSettings.AddPragma("config.flags", TVector<TString>{"UdfSupportsYield", "true"});
    types.ProjectSettings.AddPragma("yt.UnknownSetting", "ignored");
    types.ProjectSettings.AddPragma("UnknownSqlPragma", "ignored");
    TExprContext ctx;
    TGatewaysConfig config;
    AddCoreFlag(config, "UdfSupportsYield", {"false"});
    auto provider = CreateConfigProvider(types, &config, "testuser", {});

    UNIT_ASSERT_C(provider->Initialize(ctx), ctx.IssueManager.GetIssues().ToString());
    UNIT_ASSERT(types.UdfSupportsYield);
    UNIT_ASSERT(ApplyPragma(*provider, ctx, "UdfSupportsYield", {"false"}) == IGraphTransformer::TStatus::Ok);
    UNIT_ASSERT(!types.UdfSupportsYield);
}

Y_UNIT_TEST(InvalidProjectSettingsAreIgnoredWithoutStrictValidation) {
    TTypeAnnotationContext types;
    types.ProjectSettings.AddPragma("config.flags", TVector<TString>{"UnknownSetting", "value"});
    types.ProjectSettings.AddPragma("config.flags", TVector<TString>{"UseTableMetaFromGraph", "true"});
    types.ProjectSettings.AddPragma("config.flags", TVector<TString>{"Diagnostics", "true"});
    TExprContext ctx;
    auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {});

    UNIT_ASSERT(provider->Initialize(ctx));
    UNIT_ASSERT(!types.UseTableMetaFromGraph);
    UNIT_ASSERT(!types.Diagnostics);
    UNIT_ASSERT(ctx.IssueManager.GetIssues().Empty());
}

Y_UNIT_TEST(ProjectSettingsAllowOnlyWhitelistedFlags) {
    const TVector<TVector<TString>> settings = {
        {"ValidateUdf", "None"},
        {"LLVM_OFF"},
        {"LLVM"},
        {"LLVM", "OFF"},
        {"UdfSupportsYield", "false"},
        {"GeobaseDownloadUrl", ""},
    };
    for (const auto& values : settings) {
        TTypeAnnotationContext types;
        types.StrictConfigValidation = true;
        types.ProjectSettings.AddPragma("config.flags", values);
        TExprContext ctx;
        auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {});
        UNIT_ASSERT_C(provider->Initialize(ctx), ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT(ctx.IssueManager.GetIssues().Empty());
    }
}

Y_UNIT_TEST(StrictValidationRejectsUnknownAndSystemProjectSettings) {
    for (const auto& name : {"UnknownSetting", "UseTableMetaFromGraph", "NodesAllocationLimit", "DisableStrictTableProps", "Diagnostics"}) {
        TTypeAnnotationContext types;
        types.StrictConfigValidation = true;
        types.ProjectSettings.AddPragma("config.flags", TVector<TString>{name, "true"});
        TExprContext ctx;
        auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {});

        types.DataSourceMap["config"] = provider;
        UNIT_ASSERT(!(provider->Initialize(ctx) && types.ValidateProjectSettings(ctx)));
        const auto issues = ctx.IssueManager.GetIssues();
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), name);
        UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 1);
        const auto& issue = *issues.begin();
        UNIT_ASSERT_VALUES_EQUAL(issue.GetCode(), static_cast<ui32>(TIssuesIds::DEFAULT_ERROR));
        UNIT_ASSERT(issue.GetSeverity() == TSeverityIds::S_ERROR);
    }
}

Y_UNIT_TEST(ProjectSettingsRespectSettingPolicy) {
    for (bool strict : {false, true}) {
        TTypeAnnotationContext types;
        types.StrictConfigValidation = strict;
        types.ProjectSettings.AddPragma("config.flags", TVector<TString>{"UdfSupportsYield", "true"});
        TExprContext ctx;
        const auto originalLimit = types.UdfSupportsYield;
        auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", [](TStringBuf) { return false; });
        if (strict) {
            UNIT_ASSERT(!provider->Initialize(ctx));
            UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "UdfSupportsYield");
        } else {
            UNIT_ASSERT(provider->Initialize(ctx));
            UNIT_ASSERT(ctx.IssueManager.GetIssues().Empty());
        }
        UNIT_ASSERT_VALUES_EQUAL(types.UdfSupportsYield, originalLimit);
    }
}

Y_UNIT_TEST(ProjectFlagsRequireFlagName) {
    for (bool strict : {false, true}) {
        for (const TVector<TString>& values : {TVector<TString>{}, TVector<TString>{""}}) {
            TTypeAnnotationContext types;
            types.StrictConfigValidation = strict;
            types.ProjectSettings.AddPragma("config.flags", values);
            TExprContext ctx;
            auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {});
            if (strict) {
                types.DataSourceMap["config"] = provider;
                UNIT_ASSERT(provider->Initialize(ctx));
                UNIT_ASSERT(!types.ValidateProjectSettings(ctx));
                UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "config.flags");
            } else {
                UNIT_ASSERT(provider->Initialize(ctx));
                UNIT_ASSERT(ctx.IssueManager.GetIssues().Empty());
            }
        }
    }
}

Y_UNIT_TEST(ProjectFlagsPassAllArgumentsToHandler) {
    TTypeAnnotationContext types;
    types.ProjectSettings.AddPragma("config.flags", TVector<TString>{"ValidateUdf", "None", "extra"});
    TExprContext ctx;
    auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {});

    UNIT_ASSERT(!provider->Initialize(ctx));
    UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "Expected 1 argument");
}

Y_UNIT_TEST(ProjectSettingsRejectOtherConfigPragmas) {
    for (bool strict : {false, true}) {
        for (const auto& name : {"config.NodesAllocationLimit", "config.Flags", "config.flags.extra", "config."}) {
            TTypeAnnotationContext types;
            types.StrictConfigValidation = strict;
            types.ProjectSettings.AddPragma(name, TVector<TString>{"NodesAllocationLimit", "12345"});
            TExprContext ctx;
            const auto originalLimit = ctx.NodesAllocationLimit;
            auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {});
            if (strict) {
                types.DataSourceMap["config"] = provider;
                UNIT_ASSERT(provider->Initialize(ctx));
                UNIT_ASSERT(!types.ValidateProjectSettings(ctx));
                UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), name);
            } else {
                UNIT_ASSERT(provider->Initialize(ctx));
                UNIT_ASSERT(ctx.IssueManager.GetIssues().Empty());
            }
            UNIT_ASSERT_VALUES_EQUAL(ctx.NodesAllocationLimit, originalLimit);
        }
    }
}

Y_UNIT_TEST(LineageFlagsFromConfigAreNormalizedAndSeparate) {
    TTypeAnnotationContext types;
    TExprContext ctx;
    TGatewaysConfig config;
    AddCoreFlag(config, "LineageFlags", {"FixSomething", "fixsomething", "DisableFixOther"});
    auto provider = CreateConfigProvider(types, &config, "testuser", {});

    UNIT_ASSERT_C(provider->Initialize(ctx), ctx.IssueManager.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(types.LineageSettings.Flags.size(), 2);
    UNIT_ASSERT(types.LineageSettings.Flags.contains("fixsomething"));
    UNIT_ASSERT(types.LineageSettings.Flags.contains("disablefixother"));
    UNIT_ASSERT(types.OptimizerFlags.empty());
}

Y_UNIT_TEST(LineageFlagsPragmaAccumulatesAndAcceptsNoArguments) {
    TTypeAnnotationContext types;
    TExprContext ctx;
    auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {});
    UNIT_ASSERT(provider->Initialize(ctx));

    UNIT_ASSERT(ApplyPragma(*provider, ctx, "LineageFlags") == IGraphTransformer::TStatus::Ok);
    UNIT_ASSERT(types.LineageSettings.Flags.empty());
    UNIT_ASSERT(ApplyPragma(*provider, ctx, "LineageFlags", {"FixOne"}) == IGraphTransformer::TStatus::Ok);
    UNIT_ASSERT(ApplyPragma(*provider, ctx, "LineageFlags", {"FixTwo", "FIXONE"}) == IGraphTransformer::TStatus::Ok);
    UNIT_ASSERT_VALUES_EQUAL(types.LineageSettings.Flags.size(), 2);
    UNIT_ASSERT(types.LineageSettings.Flags.contains("fixone"));
    UNIT_ASSERT(types.LineageSettings.Flags.contains("fixtwo"));
    UNIT_ASSERT(types.OptimizerFlags.empty());
}

Y_UNIT_TEST(LineageFlagsRejectEmptyFlag) {
    TTypeAnnotationContext types;
    TExprContext ctx;
    auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {});
    UNIT_ASSERT(provider->Initialize(ctx));

    UNIT_ASSERT(ApplyPragma(*provider, ctx, "LineageFlags", {""}) == IGraphTransformer::TStatus::Error);
    UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "Empty flags are not supported");
    UNIT_ASSERT(types.LineageSettings.Flags.empty());
}

Y_UNIT_TEST(UnknownConfigFlagsAreIgnored) {
    TTypeAnnotationContext types;
    TExprContext ctx;
    TGatewaysConfig config;
    AddCoreFlag(config, "UnknownCoreFlag");
    AddCoreFlag(config, "UnknownCoreFlagWithArgs", {"value", "extra"});
    AddCoreFlag(config, "NodesAllocationLimit", {"12345"});
    auto provider = CreateConfigProvider(types, &config, "testuser", {});

    UNIT_ASSERT_C(provider->Initialize(ctx), ctx.IssueManager.GetIssues().ToString());
    UNIT_ASSERT(ctx.IssueManager.GetIssues().Empty());
    UNIT_ASSERT_VALUES_EQUAL(ctx.NodesAllocationLimit, 12345);
}

Y_UNIT_TEST(UnknownPragmaIsRejected) {
    TTypeAnnotationContext types;
    TExprContext ctx;
    auto provider = CreateConfigProvider(types, /*config=*/nullptr, "testuser", {});
    UNIT_ASSERT(provider->Initialize(ctx));

    UNIT_ASSERT(ApplyPragma(*provider, ctx, "UnknownCoreFlag") == IGraphTransformer::TStatus::Error);
    UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "Unsupported command: UnknownCoreFlag");
}

Y_UNIT_TEST(StrictConfigValidationRejectsUnknownFlagOnInit) {
    TTypeAnnotationContext types;
    types.StrictConfigValidation = true;
    TExprContext ctx;
    TGatewaysConfig config;
    AddCoreFlag(config, "UnknownCoreFlag");
    auto provider = CreateConfigProvider(types, &config, "testuser", {});

    UNIT_ASSERT(!provider->Initialize(ctx));
    UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "Unsupported command: UnknownCoreFlag");
}

Y_UNIT_TEST(StrictConfigValidationAcceptsKnownFlagOnInit) {
    TTypeAnnotationContext types;
    types.StrictConfigValidation = true;
    TExprContext ctx;
    TGatewaysConfig config;
    AddCoreFlag(config, "NodesAllocationLimit", {"12345"});
    auto provider = CreateConfigProvider(types, &config, "testuser", {});

    UNIT_ASSERT_C(provider->Initialize(ctx), ctx.IssueManager.GetIssues().ToString());
    UNIT_ASSERT(ctx.IssueManager.GetIssues().Empty());
    UNIT_ASSERT_VALUES_EQUAL(ctx.NodesAllocationLimit, 12345);
}
} // Y_UNIT_TEST_SUITE(TConfigProviderFlagsTest)

} // namespace NYql
