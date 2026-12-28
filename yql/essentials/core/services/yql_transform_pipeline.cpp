#include "yql_transform_pipeline.h"
#include "yql_eval_expr.h"
#include "yql_eval_params.h"
#include "yql_lineage.h"

#include <yql/essentials/core/type_ann/type_ann_core.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_execution.h>
#include <yql/essentials/core/yql_expr_csee.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_expr_constraint.h>
#include <yql/essentials/core/yql_gc_transformer.h>
#include <yql/essentials/core/common_opt/yql_co_transformer.h>
#include <yql/essentials/core/yql_opt_normalize_depends_on.h>
#include <yql/essentials/core/yql_opt_proposed_by_data.h>
#include <yql/essentials/core/yql_opt_rewrite_io.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>
#include <yql/essentials/utils/log/log.h>

#include <library/cpp/yson/node/node_io.h>
#include <library/cpp/yson_pull/read_ops.h>
#include <util/generic/algorithm.h>
#include <util/generic/cast.h>
#include <util/system/env.h>

namespace NYql {

const TString LineageComponent = "Lineage";
const TString LineageResultLabel = "LineageResult";
const TString StandaloneLineageLabel = "StandaloneLineage";

namespace {

const TString LineageFlagsLabel = "LineageFlags";
const TString LineageSettingsLabel = "LineageSettings";

bool CanCompareLineageReplay(const TTypeAnnotationContext& typeCtx) {
    if (typeCtx.IsDqFallback) {
        YQL_LOG(INFO) << "Skip lineage replay comparison after DQ fallback";
        return false;
    }
    return true;
}

void RestoreLineageReplayFlags(TTypeAnnotationContext& typeCtx) {
    const auto loaded = typeCtx.QContext.GetReader()->Get({.Component = LineageComponent, .Label = LineageFlagsLabel}).GetValueSync();
    // Older captures have no LineageFlags record; treat their flags as empty.
    const auto captured = loaded ? NYT::NodeFromYsonString(loaded->Value) : NYT::TNode::CreateList();
    THashSet<TString> replayFlags;
    for (const auto& flag : captured.AsList()) {
        replayFlags.insert(flag.AsString());
    }
    typeCtx.LineageSettings.Flags = std::move(replayFlags);
}

void SaveLineageReplaySettings(const TTypeAnnotationContext& typeCtx, const TLineageRunOptions& options) {
    TVector<TString> flags(typeCtx.LineageSettings.Flags.begin(), typeCtx.LineageSettings.Flags.end());
    Sort(flags);
    const auto captured = NYT::TNode::CreateList(NYT::TNode::TListType(flags.begin(), flags.end()));
    typeCtx.QContext.GetWriter()->Put({.Component = LineageComponent, .Label = LineageFlagsLabel}, NYT::NodeToYsonString(captured)).GetValueSync();
    auto settings = NYT::TNode::CreateMap();
    settings["Version"] = static_cast<i64>(options.Version);
    settings["YsonTypeFormat"] = options.YsonTypeFormat;
    settings["MayChangeLineage"] = typeCtx.MayChangeLineage;
    typeCtx.QContext.GetWriter()->Put({.Component = LineageComponent, .Label = LineageSettingsLabel}, NYT::NodeToYsonString(settings)).GetValueSync();
}

ui32 ReadLineageReplayVersion(TStringBuf loadedLineage) {
    NYsonPull::TReader reader(NYsonPull::NInput::FromMemory(loadedLineage), NYsonPull::EStreamType::Node);
    NYsonPull::NReadOps::SkipBeginStream(reader);
    NYsonPull::NReadOps::SkipBeginMap(reader);
    while (const auto key = NYsonPull::NReadOps::ReadKey(reader)) {
        if (*key == "Version") {
            return SafeIntegerCast<ui32>(NYsonPull::NReadOps::ReadScalar<i64>(reader));
        }
        NYsonPull::NReadOps::SkipValue(reader);
    }
    return 1;
}

void RestoreLegacyLineageReplayOptions(TLineageRunOptions& options, const TString& loadedLineage) {
    const auto lineage = NYT::NodeFromYsonString(loadedLineage);
    options.Version = lineage.HasKey("Version") ? SafeIntegerCast<ui32>(lineage["Version"].AsInt64()) : 1;
    for (const TStringBuf section : {"SchemaSets", "Reads", "Writes"}) {
        if (!lineage.HasKey(section)) {
            continue;
        }
        for (const auto& entry : lineage[section].AsList()) {
            if (entry.HasKey("Schema") && !entry["Schema"].AsMap().empty()) {
                const auto& type = entry["Schema"].AsMap().begin()->second;
                YQL_ENSURE(type.IsString() || type.IsList(), "Unexpected lineage schema type format");
                options.YsonTypeFormat = type.IsList();
                return;
            }
        }
    }
    // The type format has no effect when all schemas are empty.
    options.YsonTypeFormat = false;
}

void RestoreLineageReplaySettings(TTypeAnnotationContext& typeCtx, TLineageRunOptions& options, const TString& loadedLineage) {
    const auto loaded = typeCtx.QContext.GetReader()->Get({.Component = LineageComponent, .Label = LineageSettingsLabel}).GetValueSync();
    if (loaded) {
        const auto settings = NYT::NodeFromYsonString(loaded->Value);
        options.Version = SafeIntegerCast<ui32>(settings["Version"].AsInt64());
        options.YsonTypeFormat = settings["YsonTypeFormat"].AsBool();
        if (settings.HasKey("MayChangeLineage")) {
            typeCtx.MayChangeLineage |= settings["MayChangeLineage"].AsBool();
        }
    } else if (options.Standalone) {
        // Older captures encode settings in the lineage payload.
        RestoreLegacyLineageReplayOptions(options, loadedLineage);
    } else {
        options.Version = ReadLineageReplayVersion(loadedLineage);
    }
    YQL_LOG(INFO) << "Lineage replay version restored from capture: " << options.Version;
    RestoreLineageReplayFlags(typeCtx);
}

bool IsLineageResourceLimitError(const std::exception& error) {
    const TStringBuf message = error.what();
    return message == "Out of memory" || message == "Lineage is too large";
}

void EnsureLineageCalculated(const std::exception_ptr& lineageError, bool resourceLimitExceeded) {
    if (lineageError && !resourceLimitExceeded && GetEnv("YQL_LINEAGE_CHECK")) {
        std::rethrow_exception(lineageError);
    }
}

TString MakeLineageErrorYson(TStringBuf message) {
    TStringStream s;
    NYson::TYsonWriter writer(&s, NYson::EYsonFormat::Binary);
    writer.OnBeginMap();
    writer.OnKeyedItem("Error");
    writer.OnStringScalar(message);
    writer.OnEndMap();
    return s.Str();
}

} // namespace

TTransformationPipeline::TTransformationPipeline(
    TIntrusivePtr<TTypeAnnotationContext> ctx,
    TTypeAnnCallableFactory typeAnnCallableFactory)
    : TypeAnnotationContext_(ctx)
    , TypeAnnCallableFactory_(typeAnnCallableFactory ? typeAnnCallableFactory : [ctx = ctx.Get()]() {
        return CreateExtCallableTypeAnnotationTransformer(*ctx);
    })
{
}

TTransformationPipeline& TTransformationPipeline::Add(TAutoPtr<IGraphTransformer> transformer, const TString& stageName,
                                                      EYqlIssueCode issueCode, const TString& issueMessage)
{
    if (transformer) {
        Transformers_.push_back(TTransformStage(transformer, stageName, issueCode, issueMessage));
    }
    return *this;
}

TTransformationPipeline& TTransformationPipeline::Add(IGraphTransformer& transformer, const TString& stageName,
                                                      EYqlIssueCode issueCode, const TString& issueMessage)
{
    Transformers_.push_back(TTransformStage(transformer, stageName, issueCode, issueMessage));
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddServiceTransformers(EYqlIssueCode issueCode) {
    Transformers_.push_back(TTransformStage(CreateGcNodeTransformer(), "GC", issueCode));
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddParametersEvaluation(const NKikimr::NMiniKQL::IFunctionRegistry& functionRegistry, EYqlIssueCode issueCode) {
    auto& typeCtx = *TypeAnnotationContext_;
    Transformers_.push_back(TTransformStage(CreateFunctorTransformer(
                                                [&](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
                                                    return EvaluateParameters(input, output, typeCtx, ctx, functionRegistry);
                                                }), "EvaluateParameters", issueCode));

    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddExpressionEvaluation(const NKikimr::NMiniKQL::IFunctionRegistry& functionRegistry,
                                                                          IGraphTransformer* calcTransformer, EYqlIssueCode issueCode) {
    Transformers_.push_back(TTransformStage(
        CreateEvaluateExpressionTransformer(*TypeAnnotationContext_, functionRegistry, calcTransformer, TypeAnnCallableFactory_),
        "EvaluateExpression",
        issueCode));

    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddPreTypeAnnotation(bool expandCons, EYqlIssueCode issueCode) {
    auto& typeCtx = *TypeAnnotationContext_;
    Transformers_.push_back(TTransformStage(CreateFunctorTransformer(
                                                [&typeCtx, expandCons](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
                                                    return expandCons ? ExpandApply(input, output, ctx, typeCtx)
                                                                      : ExpandApplyWithoutCons(input, output, ctx, typeCtx);
                                                }), "ExpandApply", issueCode));
    Transformers_.push_back(TTransformStage(CreateFunctorTransformer(
                                                [&](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
                                                    return ValidateProviders(input, output, ctx, typeCtx);
                                                }), "ValidateProviders", issueCode));

    Transformers_.push_back(TTransformStage(
        CreateConfigureTransformer(*TypeAnnotationContext_), "Configure", issueCode));
    Transformers_.push_back(TTransformStage(CreateFunctorTransformer(
                                                [&](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
                                                    return ExpandSeq(input, output, ctx, typeCtx);
                                                }), "ExpandSeq", issueCode));

    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddPreIOAnnotation(bool withEpochsTransformer, EYqlIssueCode issueCode) {
    Transformers_.push_back(TTransformStage(
        CreateIODiscoveryTransformer(*TypeAnnotationContext_), "IODiscovery", issueCode));
    if (withEpochsTransformer) {
        Transformers_.push_back(TTransformStage(
            CreateEpochsTransformer(*TypeAnnotationContext_), "Epochs", issueCode));
    }
    AddIntentDeterminationTransformer();

    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddIOAnnotation(bool withEpochsTransformer, EYqlIssueCode issueCode) {
    AddPreIOAnnotation(withEpochsTransformer, issueCode);
    AddTableMetadataLoaderTransformer();

    auto& typeCtx = *TypeAnnotationContext_;
    Transformers_.push_back(TTransformStage(CreateFunctorTransformer(
                                                [&](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
                                                    return RewriteIO(input, output, typeCtx, ctx);
                                                }), "RewriteIO", issueCode));

    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddTypeAnnotation(EYqlIssueCode issueCode, bool twoStages) {
    AddTypeAnnotationTransformer(issueCode, twoStages);
    Transformers_.push_back(TTransformStage(
        CreateFunctorTransformer(&CheckWholeProgramType),
        "CheckWholeProgramType", issueCode));
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddPostTypeAnnotation(bool forSubGraph, bool disableConstraintCheck, EYqlIssueCode issueCode) {
    Transformers_.push_back(TTransformStage(
        CreateConstraintTransformer(*TypeAnnotationContext_, /*instantOnly=*/false, forSubGraph, disableConstraintCheck), "Constraints", issueCode));
    Transformers_.push_back(TTransformStage(
        CreateFunctorTransformer(
            [](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
                return UpdateCompletness(input, output, ctx);
            }),
        "UpdateCompletness",
        issueCode));
    Transformers_.push_back(TTransformStage(
        CreateFunctorTransformer(
            [forSubGraph, coStore = TypeAnnotationContext_->ColumnOrderStorage](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
                return EliminateCommonSubExpressions(input, output, ctx, forSubGraph, *coStore);
            }),
        "CSEE",
        issueCode));

    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddCommonOptimization(bool forPeephole, EYqlIssueCode issueCode) {
    Transformers_.push_back(TTransformStage(
        CreateNormalizeDependsOnTransformer(*TypeAnnotationContext_),
        "NormalizeDependsOn",
        issueCode));
    Transformers_.push_back(TTransformStage(
        CreateCommonOptTransformer(forPeephole, TypeAnnotationContext_.Get()),
        "CommonOptimization",
        issueCode));
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddFinalCommonOptimization(EYqlIssueCode issueCode) {
    Transformers_.push_back(TTransformStage(
        CreateCommonOptFinalTransformer(TypeAnnotationContext_.Get()),
        "FinalCommonOptimization",
        issueCode));
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddOptimizationWithLineage(bool enableLineage, bool checkWorld, bool withFinalOptimization, EYqlIssueCode issueCode) {
    AddCommonOptimization(/*forPeephole=*/false, issueCode);
    if (enableLineage) {
        Transformers_.push_back(TTransformStage(
            CreateChoiceGraphTransformer(
                [&typesCtx = std::as_const(*TypeAnnotationContext_)](const TExprNode::TPtr&, TExprContext&) {
                    return typesCtx.LineageSettings.EnableLineage;
                },
                TTransformStage(
                    CreateSinglePassFunctorTransformer(
                        [typeCtx = TypeAnnotationContext_](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
                            output = input;
                            TString calculatedLineage;
                            TString loadedLineage;
                            THashSet<TString> ambiguousReadSchemas;
                            if (typeCtx->QContext && typeCtx->QContext.CanRead()) {
                                auto loaded = typeCtx->QContext.GetReader()->Get({.Component = LineageComponent, .Label = LineageResultLabel}).GetValueSync();
                                if (loaded.Defined()) {
                                    loadedLineage = loaded->Value;
                                } else {
                                    YQL_LOG(INFO) << "There is no lineage in QStorage, lineage calculation is skipped in replay mode";
                                    return IGraphTransformer::TStatus::Ok;
                                }
                            }
                            std::exception_ptr lineageError;
                            bool lineageResourceLimitExceeded = false;
                            typeCtx->LineageStats.Correct = true;
                            TLineageRunOptions lineageOptions;
                            try {
                                lineageOptions.Version = typeCtx->LineageSettings.LineageVersion;
                                lineageOptions.AmbiguousReadSchemas = &ambiguousReadSchemas;
                                if (typeCtx->QContext.CanRead()) {
                                    RestoreLineageReplaySettings(*typeCtx, lineageOptions, loadedLineage);
                                }
                                calculatedLineage = CalculateLineage(*input, *typeCtx, ctx, lineageOptions);
                                typeCtx->LineageStats.Size = calculatedLineage.size();
                                typeCtx->LineageStats.Version = lineageOptions.Version;
                            } catch (const std::exception& e) {
                                YQL_LOG(ERROR) << "Lineage calculation error: " << e.what();
                                typeCtx->LineageStats.Correct = false;
                                lineageError = std::current_exception();
                                lineageResourceLimitExceeded = IsLineageResourceLimitError(e);
                            }
                            if (lineageError && !loadedLineage.empty()) {
                                std::rethrow_exception(lineageError);
                            }
                            if (!loadedLineage.empty() && CanCompareLineageReplay(*typeCtx)) {
                                try {
                                    CheckEquvalentLineages(calculatedLineage, loadedLineage, ambiguousReadSchemas, typeCtx->LineageSettings.LineageMemoryLimit);
                                    YQL_LOG(INFO) << "Lineage replay is the same";
                                } catch (const std::exception& e) {
                                    YQL_LOG(INFO) << "Defer lineage replay mismatch until DQ fallback handling completes:\n"
                                                  << e.what();
                                    typeCtx->HasLineageReplayMismatch = true;
                                }
                            }
                            EnsureLineageCalculated(lineageError, lineageResourceLimitExceeded);
                            if (typeCtx->QContext && typeCtx->QContext.CanWrite() && *typeCtx->LineageStats.Correct) {
                                typeCtx->QContext.GetWriter()->Put({.Component = LineageComponent, .Label = LineageResultLabel}, calculatedLineage).GetValueSync();
                                SaveLineageReplaySettings(*typeCtx, lineageOptions);
                                YQL_LOG(INFO) << "Lineage is saved to QStorage";
                            }
                            return IGraphTransformer::TStatus::Ok;
                        }),
                    "Lineage",
                    issueCode),
                TTransformStage(
                    new TNullTransformer(),
                    "SkipLineage",
                    issueCode)),
            "LineageCalculation",
            issueCode));
    }
    AddProviderOptimization(issueCode);
    if (withFinalOptimization) {
        AddFinalCommonOptimization(issueCode);
    }
    AddCheckExecution(checkWorld, issueCode);
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddProviderOptimization(EYqlIssueCode issueCode) {
    Transformers_.push_back(TTransformStage(
        CreateChoiceGraphTransformer(
            [&typesCtx = std::as_const(*TypeAnnotationContext_)](const TExprNode::TPtr&, TExprContext&) {
                return typesCtx.EngineType == EEngineType::Ytflow;
            },
            TTransformStage(
                CreateRecaptureDataProposalsInspector(*TypeAnnotationContext_, TString{YtflowProviderName}),
                "RecaptureDataProposalsYtflow",
                issueCode),
            TTransformStage(
                CreateRecaptureDataProposalsInspector(*TypeAnnotationContext_, TString{DqProviderName}),
                "RecaptureDataProposalsDq",
                issueCode)),
        "RecaptureDataProposals",
        issueCode));
    Transformers_.push_back(TTransformStage(
        CreateChoiceGraphTransformer(
            [&typesCtx = std::as_const(*TypeAnnotationContext_)](const TExprNode::TPtr&, TExprContext&) {
                return typesCtx.CostBasedOptimizer != ECostBasedOptimizerType::Disable;
            },
            TTransformStage(
                CreateStatisticsProposalsInspector(*TypeAnnotationContext_, TString{DqProviderName}),
                "StatisticsProposalsDq",
                issueCode),
            TTransformStage(
                new TNullTransformer(),
                "SkipStatisticsProposals",
                issueCode)),
        "StatisticsProposals",
        issueCode));
    Transformers_.push_back(TTransformStage(
        CreateLogicalDataProposalsInspector(*TypeAnnotationContext_),
        "LogicalDataProposals",
        issueCode));
    Transformers_.push_back(TTransformStage(
        CreatePhysicalDataProposalsInspector(*TypeAnnotationContext_),
        "PhysicalDataProposals",
        issueCode));
    Transformers_.push_back(TTransformStage(
        CreatePhysicalFinalizers(*TypeAnnotationContext_),
        "PhysicalFinalizers",
        issueCode));
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddOptimization(bool checkWorld, bool withFinalOptimization, EYqlIssueCode issueCode) {
    AddCommonOptimization(/*forPeephole=*/false, issueCode);
    AddProviderOptimization(issueCode);
    if (withFinalOptimization) {
        AddFinalCommonOptimization(issueCode);
    }
    AddCheckExecution(checkWorld, issueCode);
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddLineageOptimization(TMaybe<TString>& lineageOut, EYqlIssueCode issueCode) {
    AddCommonOptimization(/*forPeephole=*/false, issueCode);
    Transformers_.push_back(TTransformStage(
        CreateSinglePassFunctorTransformer(
            [typeCtx = TypeAnnotationContext_, &lineageOut](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
                output = input;
                TMaybe<TQItem> loaded;
                THashSet<TString> ambiguousReadSchemas;
                if (typeCtx->QContext && typeCtx->QContext.CanRead()) {
                    loaded = typeCtx->QContext.GetReader()->Get({.Component = LineageComponent, .Label = StandaloneLineageLabel}).GetValueSync();
                }
                TLineageRunOptions lineageOptions;
                try {
                    lineageOptions.Standalone = true;
                    lineageOptions.AmbiguousReadSchemas = &ambiguousReadSchemas;
                    lineageOptions.Version = typeCtx->LineageSettings.LineageStandaloneVersion;
                    if (loaded) {
                        RestoreLineageReplaySettings(*typeCtx, lineageOptions, loaded->Value);
                    } else if (const auto attrs = typeCtx->OperationOptions.AttrsYson) {
                        const auto paramData = NYT::NodeFromYsonString(*attrs);
                        if (const auto param = paramData.AsMap().FindPtr("lineage_version")) {
                            if (TryFromString(param->AsString(), lineageOptions.Version)) {
                                YQL_LOG(INFO) << "LineageVersion is provided in attributes: " << lineageOptions.Version;
                            } else {
                                YQL_LOG(ERROR) << "LineageVersion from attributes is incorrect: " << param->AsString();
                            }
                        }
                        if (const auto param = paramData.AsMap().FindPtr("lineage_yson_type")) {
                            if (TryFromString(param->AsString(), lineageOptions.YsonTypeFormat)) {
                                YQL_LOG(INFO) << "LineageYsonType is provided in attributes: " << lineageOptions.YsonTypeFormat;
                            } else {
                                YQL_LOG(ERROR) << "LineageYsonType from attributes is incorrect: " << param->AsString();
                            }
                        }
                    }
                    lineageOut = CalculateLineage(*input, *typeCtx, ctx, lineageOptions);
                    typeCtx->LineageStats.Size = lineageOut->size();
                    typeCtx->LineageStats.CorrectStandalone = true;
                    typeCtx->LineageStats.Version = lineageOptions.Version;
                } catch (const std::exception& e) {
                    YQL_LOG(ERROR) << "Lineage calculation error: " << e.what();
                    typeCtx->LineageStats.CorrectStandalone = false;
                    if (loaded) {
                        throw;
                    }
                    EnsureLineageCalculated(std::current_exception(), IsLineageResourceLimitError(e));
                    lineageOut = MakeLineageErrorYson(e.what());
                }
                if (loaded && CanCompareLineageReplay(*typeCtx)) {
                    try {
                        CheckEquvalentLineages(*lineageOut, loaded->Value, ambiguousReadSchemas, typeCtx->LineageSettings.LineageMemoryLimit);
                        YQL_LOG(INFO) << "Lineage replay is the same";
                    } catch (const std::exception& e) {
                        YQL_LOG(INFO) << "Defer standalone lineage replay mismatch until DQ fallback handling completes:\n"
                                      << e.what();
                        typeCtx->HasLineageReplayMismatch = true;
                    }
                }
                if (typeCtx->LineageSettings.EnableStandaloneLineage) {
                    if (typeCtx->QContext && typeCtx->QContext.CanWrite()) {
                        try {
                            // need to check correctness of lineage output before saving, e.g. if column-wise lineage section is empty
                            ValidateLineage(*lineageOut);
                            typeCtx->QContext.GetWriter()->Put({.Component = LineageComponent, .Label = StandaloneLineageLabel}, *lineageOut).GetValueSync();
                            SaveLineageReplaySettings(*typeCtx, lineageOptions);
                            YQL_LOG(INFO) << "Standalone Lineage is saved to QStorage";
                        } catch (const std::exception& e) {
                            typeCtx->LineageStats.CorrectStandalone = false;
                            YQL_LOG(INFO) << "Skip saving to QStorageLineage as lineage is incorrect: "
                                          << e.what()
                                          << ", calculated lineage: "
                                          << NYT::NodeToYsonString(*lineageOut);
                            return IGraphTransformer::TStatus::Ok;
                        }
                    }
                }
                return IGraphTransformer::TStatus::Ok;
            }),
        "LineageScanner",
        issueCode));
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddCheckExecution(bool checkWorld, EYqlIssueCode issueCode) {
    Transformers_.push_back(TTransformStage(
        CreateCheckExecutionTransformer(*TypeAnnotationContext_, checkWorld),
        "CheckExecution",
        issueCode));
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddRun(TOperationProgressWriter writer, EYqlIssueCode issueCode) {
    Transformers_.push_back(TTransformStage(
        CreateExecutionTransformer(*TypeAnnotationContext_, writer),
        "Execution",
        issueCode));
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddIntentDeterminationTransformer(EYqlIssueCode issueCode) {
    Transformers_.push_back(TTransformStage(
        CreateIntentDeterminationTransformer(*TypeAnnotationContext_),
        "IntentDetermination",
        issueCode));
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddTableMetadataLoaderTransformer(EYqlIssueCode issueCode) {
    Transformers_.push_back(TTransformStage(
        CreateTableMetadataLoader(*TypeAnnotationContext_),
        "TableMetadataLoader",
        issueCode));
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddTypeAnnotationTransformer(
    TAutoPtr<IGraphTransformer> callableTransformer, EYqlIssueCode issueCode, ETypeCheckMode mode)
{
    TString stageName;
    TString issue;
    switch (mode) {
        case ETypeCheckMode::Single:
            stageName = "TypeAnnotation";
            issue = "Type annotation";
            break;
        case ETypeCheckMode::Initial:
            stageName = "InitialTypeAnnotation";
            issue = "Type annotation";
            break;
        case ETypeCheckMode::Repeat:
            stageName = "RepeatTypeAnnotation";
            issue = "Type annotation (repeat)";
            break;
    }

    Transformers_.push_back(TTransformStage(
        CreateTypeAnnotationTransformer(callableTransformer, *TypeAnnotationContext_, mode), stageName, issueCode, issue));
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddTypeAnnotationTransformerWithMode(EYqlIssueCode issueCode, ETypeCheckMode mode) {
    auto callableTransformer = TypeAnnCallableFactory_();
    AddTypeAnnotationTransformer(callableTransformer, issueCode, mode);
    return *this;
}

TTransformationPipeline& TTransformationPipeline::AddTypeAnnotationTransformer(EYqlIssueCode issueCode, bool twoStages)
{
    if (twoStages) {
        std::shared_ptr<IGraphTransformer> callableTransformer(TypeAnnCallableFactory_().Release());
        AddTypeAnnotationTransformer(MakeSharedTransformerProxy(callableTransformer), issueCode, ETypeCheckMode::Initial);
        AddTypeAnnotationTransformer(MakeSharedTransformerProxy(callableTransformer), issueCode, ETypeCheckMode::Repeat);
    } else {
        auto callableTransformer = TypeAnnCallableFactory_();
        AddTypeAnnotationTransformer(callableTransformer, issueCode, ETypeCheckMode::Single);
    }

    return *this;
}

TAutoPtr<IGraphTransformer> TTransformationPipeline::Build(bool useIssueScopes) {
    return CreateCompositeGraphTransformer(Transformers_, useIssueScopes);
}

TAutoPtr<IGraphTransformer> TTransformationPipeline::BuildWithNoArgChecks(bool useIssueScopes) {
    return CreateCompositeGraphTransformerWithNoArgChecks(Transformers_, useIssueScopes);
}

TIntrusivePtr<TTypeAnnotationContext> TTransformationPipeline::GetTypeAnnotationContext() const {
    return TypeAnnotationContext_;
}

} // namespace NYql
