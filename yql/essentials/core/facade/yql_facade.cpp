#include "yql_facade.h"

#include <yql/essentials/core/project_settings/convert/convert.h>

#include <yql/essentials/core/layers/impl/layers.h>
#include <yql/essentials/core/yql_execution.h>
#include <yql/essentials/core/yql_expr_csee.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_rewrite_io.h>
#include <yql/essentials/core/yql_opt_proposed_by_data.h>
#include <yql/essentials/core/yql_gc_transformer.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/type_ann/type_ann_partial.h>
#include <yql/essentials/core/services/yql_plan.h>
#include <yql/essentials/core/services/yql_eval_params.h>
#include <yql/essentials/core/langver/yql_core_langver.h>
#include <yql/essentials/sql/sql.h>
#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>
#include <yql/essentials/sql/v1/lexer/antlr4_ansi/lexer.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4/proto_parser.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4_ansi/proto_parser.h>
#include <yql/essentials/sql/v1/translation/sql.h>
#include <yql/essentials/parser/pg_wrapper/interface/parser.h>
#include <yql/essentials/utils/log/context.h>
#include <yql/essentials/utils/log/profile.h>
#include <yql/essentials/utils/limiting_allocator.h>
#include <yql/essentials/core/services/yql_out_transformers.h>
#include <yql/essentials/core/extract_predicate/extract_predicate_dbg.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>
#include <yql/essentials/providers/common/gateways_utils/gateways_utils.h>
#include <yql/essentials/providers/common/udf_resolve/yql_simple_udf_resolver.h>
#include <yql/essentials/providers/common/udf_resolve/yql_outproc_udf_resolver.h>
#include <yql/essentials/providers/common/udf_resolve/yql_udf_resolver_with_index.h>
#include <yql/essentials/providers/common/udf_resolve/yql_udf_resolver_logger.h>
#include <yql/essentials/providers/common/arrow_resolve/yql_simple_arrow_resolver.h>
#include <yql/essentials/providers/common/config/yql_activation_groups.h>
#include <yql/essentials/providers/common/config/yql_setting.h>
#include <yql/essentials/core/qplayer/udf_resolver/yql_qplayer_udf_resolver.h>
#include <yql/essentials/core/qplayer/url_lister/qplayer_url_lister_manager.h>

#include <library/cpp/yson/node/node_io.h>
#include <library/cpp/deprecated/split/split_iterator.h>
#include <library/cpp/yson/writer.h>
#include <library/cpp/string_utils/base64/base64.h>

#include <util/stream/file.h>
#include <util/stream/null.h>
#include <util/string/cast.h>
#include <util/string/split.h>
#include <util/generic/guid.h>
#include <util/system/rusage.h>
#include <util/generic/yexception.h>

#include <utility>

using namespace NThreading;

namespace NYql {

namespace {

const size_t DEFAULT_AST_BUF_SIZE = 1024;
const size_t DEFAULT_PLAN_BUF_SIZE = 1024;
const TString FacadeComponent = "Facade";
const TString SourceCodeLabel = "SourceCode";
const TString LangVerLabel = "LangVer";
const TString GatewaysLabel = "Gateways";
const TString ParametersLabel = "Parameters";
const TString TranslationLabel = "Translation";
const TString ProjectSettingsLabel = "ProjectSettings";
const TString StaticUserFilesLabel = "UserFiles";
const TString DynamicUserFilesLabel = "DynamicUserFiles";
const TString StaticCredentialsLabel = "Credentials";
const TString DynamicCredentialsLabel = "DynamicCredentials";
const TString FullCaptureLabel = "FullCapture";
const TString FlexibleStatsLabel = "FlexibleStats";
const TString IsDqFallbackLabel = "IsDqFallback";

const TString GeneralInfoComponent = "GeneralInfo";
const TString StartTimeLabel = "StartTime";

TProjectSettings HandleProjectSettings(TProjectSettings settings, const TQContext& qContext) {
    if (qContext.CanWrite()) {
        qContext.GetWriter()->Put({.Component = FacadeComponent, .Label = ProjectSettingsLabel},
                                  NYT::NodeToYsonString(ProjectSettingsToYson(settings), NYT::NYson::EYsonFormat::Binary))
            .GetValueSync();
    } else if (qContext.CanRead()) {
        settings = ProjectSettingsFromQContext(qContext);
    }
    return settings;
}

class TUrlLoader: public IUrlLoader {
public:
    explicit TUrlLoader(TFileStoragePtr storage)
        : Storage_(std::move(storage))
    {
    }

    TString Load(const TString& url, const TString& token) override {
        auto file = Storage_->PutUrl(url, token);
        return TFileInput(file->GetPath()).ReadAll();
    }

private:
    TFileStoragePtr Storage_;
};

template <typename... Params1, typename... Params2>
TProgram::TStatus SyncExecution(
    TProgram* program,
    TProgram::TFutureStatus (TProgram::*method)(Params1...),
    Params2&&... params) {
    TProgram::TFutureStatus future =
        (program->*method)(std::forward<Params2>(params)...);

    return WaitExecution(TIntrusivePtr<TProgram>(program), future);
}

std::function<TString(const TString&, const TString&)> BuildDefaultTokenResolver(TCredentials::TPtr credentials) {
    return [credentials](const TString& /*url*/, const TString& alias) -> TString {
        if (alias) {
            if (auto cred = credentials->FindCredential(TString("default_").append(alias))) {
                return cred->Content;
            }
        }
        return {};
    };
}

std::function<TString(const TString&, const TString&)> BuildCompositeTokenResolver(TVector<std::function<TString(const TString&, const TString&)>>&& children) {
    if (children.empty()) {
        return {};
    }

    if (children.size() == 1) {
        return std::move(children[0]);
    }

    return [children = std::move(children)](const TString& url, const TString& alias) -> TString {
        for (auto& c : children) {
            if (auto r = c(url, alias)) {
                return r;
            }
        }

        return {};
    };
}

TGatewaySQLFlags SQLFlagsFromYson(const NYT::TNode& node) {
    TGatewaySQLFlags flags;

    for (const auto& f : node["SqlFlags"].AsList()) {
        if (f.IsString()) {
            flags.Set(f.AsString());
            continue;
        }

        const auto& name = f["name"].AsString();

        const auto& argList = f["args"].AsList();
        TVector<TString> args(Reserve(argList.size()));
        for (const auto& arg : argList) {
            args.emplace_back(arg.AsString());
        }

        flags.Set(name, std::move(args));
    }

    return flags;
}

void WriteEvaluationStatistics(NYson::TYsonWriter& writer, const TEvaluationStats& stats) {
    writer.OnKeyedItem("Evaluation");
    writer.OnBeginMap();

    writer.OnKeyedItem("Count");
    writer.OnBeginMap();
    writer.OnKeyedItem("count");
    writer.OnInt64Scalar(stats.Count);
    writer.OnEndMap();

    writer.OnKeyedItem("CacheHits");
    writer.OnBeginMap();
    writer.OnKeyedItem("count");
    writer.OnInt64Scalar(stats.CacheHits);
    writer.OnEndMap();

    writer.OnKeyedItem("CalcProviderCalls");
    writer.OnBeginMap();
    writer.OnKeyedItem("count");
    writer.OnInt64Scalar(stats.CalcProviderCalls);
    writer.OnEndMap();

    writer.OnKeyedItem("CalcProviderDurationUs");
    writer.OnBeginMap();
    writer.OnKeyedItem("sum");
    writer.OnInt64Scalar(stats.CalcProviderDurationSum.MicroSeconds());
    writer.OnEndMap();

    writer.OnEndMap();
}

} // namespace

TProjectSettings ProjectSettingsFromQContext(const TQContext& context) {
    YQL_ENSURE(context.CanRead());
    auto item = context.GetReader()->Get({.Component = FacadeComponent, .Label = ProjectSettingsLabel}).GetValueSync();
    if (item) {
        return ProjectSettingsFromYson(NYT::NodeFromYsonString(item->Value));
    }
    return {};
}

TGatewaySQLFlags SQLFlagsFromQContext(const TQContext& context) {
    YQL_ENSURE(context.CanRead());

    TMaybe<NYql::TQItem> loaded =
        context
            .GetReader()
            ->Get({.Component = FacadeComponent, .Label = TranslationLabel})
            .GetValueSync();
    YQL_ENSURE(loaded);

    return SQLFlagsFromYson(NYT::NodeFromYsonString(loaded->Value));
}

THolder<TGatewaysConfig> GatewaysConfigFromQContext(const TQContext& context) {
    YQL_ENSURE(context.CanRead());

    TMaybe<NYql::TQItem> loaded =
        context
            .GetReader()
            ->Get({.Component = FacadeComponent, .Label = GatewaysLabel})
            .GetValueSync();
    YQL_ENSURE(loaded);

    auto config = MakeHolder<TGatewaysConfig>();
    YQL_ENSURE(config->ParseFromString(loaded->Value));
    return config;
}

///////////////////////////////////////////////////////////////////////////////
// TProgramFactory
///////////////////////////////////////////////////////////////////////////////
TProgramFactory::TProgramFactory(
    bool useRepeatableRandomAndTimeProviders,
    const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry,
    ui64 nextUniqueId,
    const TVector<TDataProviderInitializer>& dataProvidersInit,
    TString runner)
    : UseRepeatableRandomAndTimeProviders_(useRepeatableRandomAndTimeProviders)
    , FunctionRegistry_(functionRegistry)
    , NextUniqueId_(nextUniqueId)
    , DataProvidersInit_(dataProvidersInit)
    , Credentials_(MakeIntrusive<TCredentials>())
    , GatewaysConfig_(nullptr)
    , Runner_(std::move(runner))
    , ArrowResolver_(MakeSimpleArrowResolver(*functionRegistry))
{
}

void TProgramFactory::UnrepeatableRandom() {
    UseUnrepeatableRandom_ = true;
}

void TProgramFactory::EnableRangeComputeFor() {
    EnableRangeComputeFor_ = true;
}

void TProgramFactory::EnableAutoUseYqlLibs() {
    AutoUseYqlLibs_ = true;
}

void TProgramFactory::SetIssueReportTarget(const TString& reportTarget) {
    IssueReportTarget_ = reportTarget;
}

void TProgramFactory::SetLanguageVersion(TLangVersion version) {
    LangVer_ = version;
}

void TProgramFactory::SetMaxLanguageVersion(TLangVersion version) {
    MaxLangVer_ = version;
}

void TProgramFactory::SetVolatileResults() {
    VolatileResults_ = true;
}

void TProgramFactory::AddUserDataTable(const TUserDataTable& userDataTable) {
    for (const auto& p : userDataTable) {
        if (!UserDataTable_.emplace(p).second) {
            ythrow yexception() << "UserDataTable already has user data block with key " << p.first;
        }
    }
}

void TProgramFactory::SetCredentials(TCredentials::TPtr credentials) {
    Credentials_ = std::move(credentials);
}

void TProgramFactory::AddRemoteLayersProvider(const TString& alias, NLayers::IRemoteLayerProviderPtr provider) {
    RemoteLayersProviders_.emplace(alias, std::move(provider));
}

void TProgramFactory::SetTranslatorsRegistry(NSQLTranslation::TTranslatorsRegistry translatorsRegistry) {
    TranslatorsRegistry_ = std::move(translatorsRegistry);
}

void TProgramFactory::SetGatewaysConfig(const TGatewaysConfig* gatewaysConfig) {
    GatewaysConfig_ = gatewaysConfig;
}

void TProgramFactory::SetModules(IModuleResolver::TPtr modules) {
    Modules_ = modules;
}

void TProgramFactory::SetUdfResolver(IUdfResolver::TPtr udfResolver) {
    UdfResolver_ = udfResolver;
}

void TProgramFactory::SetUdfIndex(TUdfIndex::TPtr udfIndex, TUdfIndexPackageSet::TPtr udfIndexPackageSet) {
    UdfIndex_ = std::move(udfIndex);
    UdfIndexPackageSet_ = std::move(udfIndexPackageSet);
}

void TProgramFactory::SetFileStorage(TFileStoragePtr fileStorage) {
    FileStorage_ = std::move(fileStorage);
}

void TProgramFactory::SetUrlPreprocessing(IUrlPreprocessing::TPtr urlPreprocessing) {
    UrlPreprocessing_ = std::move(urlPreprocessing);
}

void TProgramFactory::SetArrowResolver(IArrowResolver::TPtr arrowResolver) {
    ArrowResolver_ = arrowResolver;
}

void TProgramFactory::SetUdfResolverLogfile(const TString& path) {
    UdfResolverLogfile_ = path;
}

void TProgramFactory::SetUdfBridgeBinaryPath(const TString& path) {
    BridgeBinaryPath_ = path;
}

void TProgramFactory::SetUrlListerManager(IUrlListerManagerPtr urlListerManager) {
    UrlListerManager_ = std::move(urlListerManager);
}

TProgramPtr TProgramFactory::Create(
    const TFile& file,
    const TString& sessionId,
    const TQContext& qContext)
{
    TString sourceCode = TFileInput(file).ReadAll();
    return Create(file.GetName(), sourceCode, sessionId, EHiddenMode::Disable, qContext);
}

TProgramPtr TProgramFactory::Create(
    const TString& filename,
    const TString& sourceCode,
    const TString& sessionId,
    EHiddenMode hiddenMode,
    const TQContext& qContext)
{
    auto randomProvider = UseRepeatableRandomAndTimeProviders_ && !UseUnrepeatableRandom_ && hiddenMode == EHiddenMode::Disable ? CreateDeterministicRandomProvider(1) : CreateDefaultRandomProvider();
    auto timeProvider = UseRepeatableRandomAndTimeProviders_ ? CreateDeterministicTimeProvider(10000000) : CreateDefaultTimeProvider();

    TUdfIndex::TPtr udfIndex = UdfIndex_ ? UdfIndex_->Clone() : nullptr;
    TUdfIndexPackageSet::TPtr udfIndexPackageSet = (UdfIndexPackageSet_ && hiddenMode == EHiddenMode::Disable) ? UdfIndexPackageSet_->Clone() : nullptr;
    IModuleResolver::TPtr moduleResolver = Modules_ ? Modules_->CreateMutableChild() : nullptr;
    auto projectSettings = HandleProjectSettings(ProjectSettings_, qContext);
    if (moduleResolver) {
        moduleResolver->SetProjectSettings(std::make_shared<const TProjectSettings>(projectSettings));
    }
    IUrlListerManagerPtr urlListerManager = UrlListerManager_ ? UrlListerManager_->Clone() : nullptr;

    auto udfResolver = UdfResolver_;

    if (UdfResolverLogfile_) {
        udfResolver = NCommon::CreateUdfResolverDecoratorWithLogger(FunctionRegistry_, udfResolver, *UdfResolverLogfile_, sessionId);
    }

    // make UserDataTable_ copy here
    return new TProgram(IssueReportTarget_, FunctionRegistry_, randomProvider, timeProvider, NextUniqueId_, DataProvidersInit_,
                        LangVer_, MaxLangVer_, VolatileResults_, UserDataTable_, Credentials_, moduleResolver, urlListerManager,
                        udfResolver, udfIndex, udfIndexPackageSet, FileStorage_, UrlPreprocessing_,
                        GatewaysConfig_ ? MakeHolder<TGatewaysConfig>(*GatewaysConfig_) : nullptr,
                        filename, sourceCode, sessionId, Runner_, EnableRangeComputeFor_, AutoUseYqlLibs_, ArrowResolver_, hiddenMode,
                        qContext, RemoteLayersProviders_, BridgeBinaryPath_, TranslatorsRegistry_, std::move(projectSettings));
}

void TProgramFactory::SetProjectSettings(TProjectSettings settings) {
    settings.ValidateParameters();
    ProjectSettings_ = std::move(settings);
}

///////////////////////////////////////////////////////////////////////////////
// TProgram
///////////////////////////////////////////////////////////////////////////////
TProgram::TProgram(
    TString issueReportTarget,
    const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry,
    TIntrusivePtr<IRandomProvider> randomProvider,
    TIntrusivePtr<ITimeProvider> timeProvider,
    ui64 nextUniqueId,
    const TVector<TDataProviderInitializer>& dataProvidersInit,
    TLangVersion langVer,
    TLangVersion maxLangVer,
    bool volatileResults,
    TUserDataTable userDataTable,
    const TCredentials::TPtr& credentials,
    IModuleResolver::TPtr modules,
    IUrlListerManagerPtr urlListerManager,
    const IUdfResolver::TPtr& udfResolver,
    const TUdfIndex::TPtr& udfIndex,
    TUdfIndexPackageSet::TPtr udfIndexPackageSet,
    const TFileStoragePtr& fileStorage,
    const IUrlPreprocessing::TPtr& urlPreprocessing,
    THolder<TGatewaysConfig> gatewaysConfig,
    TString filename,
    TString sourceCode,
    TString sessionId,
    const TString& runner,
    bool enableRangeComputeFor,
    bool autoUseYqlLibs,
    IArrowResolver::TPtr arrowResolver,
    EHiddenMode hiddenMode,
    const TQContext& qContext,
    THashMap<TString, NLayers::IRemoteLayerProviderPtr> remoteLayersProviders,
    TString bridgeBinaryPath,
    NSQLTranslation::TTranslatorsRegistry translatorsRegistry,
    TProjectSettings projectSettings)
    : IssueReportTarget_(std::move(issueReportTarget))
    , FunctionRegistry_(functionRegistry)
    , RandomProvider_(std::move(randomProvider))
    , TimeProvider_(std::move(timeProvider))
    , NextUniqueId_(nextUniqueId)
    , AstRoot_(nullptr)
    , Modules_(std::move(modules))
    , DataProvidersInit_(dataProvidersInit)
    , LangVer_(langVer)
    , MaxLangVer_(maxLangVer)
    , VolatileResults_(volatileResults)
    , Credentials_(MakeIntrusive<NYql::TCredentials>(*credentials))
    , UrlListerManager_(std::move(urlListerManager))
    , UdfResolver_(udfResolver)
    , UdfIndex_(udfIndex)
    , UdfIndexPackageSet_(std::move(udfIndexPackageSet))
    , FileStorage_(fileStorage)
    , UrlPreprocessing_(urlPreprocessing)
    , SavedUserDataTable_(std::move(userDataTable))
    , GatewaysConfig_(std::move(gatewaysConfig))
    , Filename_(std::move(filename))
    , SourceCode_(std::move(sourceCode))
    , SourceSyntax_(ESourceSyntax::Unknown)
    , SyntaxVersion_(0)
    , ExprRoot_(nullptr)
    , SessionId_(std::move(sessionId))
    , ResultType_(IDataProvider::EResultFormat::Yson)
    , ResultFormat_(NYson::EYsonFormat::Binary)
    , OutputFormat_(NYson::EYsonFormat::Pretty)
    , ProjectSettings_(std::move(projectSettings))
    , BridgeBinaryPath_(std::move(bridgeBinaryPath))
    , EnableRangeComputeFor_(enableRangeComputeFor)
    , ArrowResolver_(std::move(arrowResolver))
    , HiddenMode_(hiddenMode)
    , QContext_(qContext)
    , RemoteLayersProviders_(std::move(remoteLayersProviders))
    , TranslatorsRegistry_(std::move(translatorsRegistry))
{
    if (!ProjectSettings_.Attributes.AsMap().empty()) {
        SetOperationAttrsYson({});
    }
    if (SessionId_.empty()) {
        SessionId_ = CreateGuidAsString();
    }

    if (QContext_.CanWrite()) {
        QContext_.GetWriter()->Put({.Component = GeneralInfoComponent, .Label = StartTimeLabel}, TInstant::Now().ToStringLocalUpToSeconds()).GetValueSync();
        NYT::TNode credListNode = NYT::TNode::CreateList();
        Credentials_->ForEach([&](const TString name, const TCredential& cred) {
            credListNode.Add(NYT::TNode()("Name", name)("Category", cred.Category)("Subcategory", cred.Subcategory));
        });

        auto credList = NYT::NodeToYsonString(credListNode, NYT::NYson::EYsonFormat::Binary);
        QContext_.GetWriter()->Put({.Component = FacadeComponent, .Label = StaticCredentialsLabel}, credList).GetValueSync();
    } else if (QContext_.CaptureMode() == EQPlayerCaptureMode::MetaOnly) {
        Credentials_ = MakeIntrusive<TCredentials>();
        Credentials_->SetUserCredentials({.OauthToken = "REPLAY_OAUTH",
                                          .BlackboxSessionIdCookie = "REPLAY_SESSIONID"});

        for (const auto& label : {StaticCredentialsLabel, DynamicCredentialsLabel}) {
            auto item = QContext_.GetReader()->Get({.Component = FacadeComponent, .Label = label}).GetValueSync();
            if (item) {
                auto node = NYT::NodeFromYsonString(item->Value);
                for (const auto& c : node.AsList()) {
                    Credentials_->AddCredential(c["Name"].AsString(), TCredential(
                                                                          c["Category"].AsString(), c["Subcategory"].AsString(), "REPLAY"));
                }
            }
        }
    }

    if (QContext_.CanWrite() && !SavedUserDataTable_.empty()) {
        NYT::TNode userFilesNode = NYT::TNode::CreateList();
        for (const auto& p : SavedUserDataTable_) {
            userFilesNode.Add(p.first.Alias());
        }

        auto userFiles = NYT::NodeToYsonString(userFilesNode, NYT::NYson::EYsonFormat::Binary);
        QContext_.GetWriter()->Put({.Component = FacadeComponent, .Label = StaticUserFilesLabel}, userFiles).GetValueSync();
    } else if (QContext_.CanRead()) {
        SavedUserDataTable_.clear();
        for (const auto& label : {StaticUserFilesLabel, DynamicUserFilesLabel}) {
            auto item = QContext_.GetReader()->Get({.Component = FacadeComponent, .Label = label}).GetValueSync();
            if (item) {
                auto node = NYT::NodeFromYsonString(item->Value);
                for (const auto& alias : node.AsList()) {
                    TUserDataBlock block;
                    block.Type = EUserDataType::RAW_INLINE_DATA;
                    YQL_ENSURE(SavedUserDataTable_.emplace(TUserDataKey::File(alias.AsString()), block).second);
                }
            }
        }
    }

    auto projectData = ProjectFilesToUserDataTable(ProjectSettings_);
    if (autoUseYqlLibs) {
        const auto libraryPrefix = GetDefaultFilePrefix() + "yql_libs/";
        for (auto* data : {&SavedUserDataTable_, &projectData}) {
            for (auto& [key, block] : *data) {
                if (key.Alias().StartsWith(libraryPrefix)) {
                    block.Usage.Set(EUserDataBlockUsage::Library, /*val=*/true);
                }
            }
        }
    }

    UserDataStorage_ = MakeIntrusive<TUserDataStorage>(fileStorage, SavedUserDataTable_, udfResolver, udfIndex, std::move(projectData));
    if (auto modules = dynamic_cast<TModuleResolver*>(Modules_.get())) {
        modules->AttachUserData(UserDataStorage_);
        modules->SetUrlLoader(new TUrlLoader(FileStorage_));
        modules->SetCredentials(Credentials_);
        if (QContext_) {
            modules->SetQContext(QContext_);
        }
    }

    if (UrlListerManager_) {
        UrlListerManager_->SetCredentials(Credentials_);
        UrlListerManager_->SetUrlPreprocessing(urlPreprocessing);
    }

    OperationOptions_.Runner = runner;
    UserDataStorage_->SetUrlPreprocessor(urlPreprocessing);

    if (!ProjectSettings_.Parameters.AsMap().empty()) {
        auto values = NYT::TNode::CreateMap();
        ProjectSettings_.AddParameterDefaults(values);
        ApplyParameters(values);
    }
    if (QContext_) {
        if (UrlListerManager_) {
            UrlListerManager_ = NCommon::WrapUrlListerManagerWithQContext(UrlListerManager_, qContext);
        }
        if (QContext_.CanWrite() && GatewaysConfig_) {
            auto data = GatewaysConfig_->SerializeAsString();
            QContext_.GetWriter()->Put({.Component = FacadeComponent, .Label = GatewaysLabel}, data).GetValueSync();
        }

        if (QContext_.CanRead()) {
            auto item = QContext_.GetReader()->Get({.Component = FacadeComponent, .Label = ParametersLabel}).GetValueSync();
            if (item) {
                SetParametersYson(item->Value);
            }
        }
    }
}

TProgram::~TProgram() {
    try {
        CloseLastSession().GetValueSync();
    } catch (...) {
        Cerr << "CloseLastSession failed when destroying TProgram: " << CurrentExceptionMessage() << Endl;
    }
}

void TProgram::ConfigureYsonResultFormat(NYson::EYsonFormat format) {
    ResultFormat_ = format;
    OutputFormat_ = format;
}

void TProgram::SetValidateOptions(NUdf::EValidateMode validateMode) {
    Y_ENSURE(!TypeCtx_, "TypeCtx_ already created");
    ValidateMode_ = validateMode;
}

void TProgram::SetDisableNativeUdfSupport(bool disable) {
    Y_ENSURE(!TypeCtx_, "TypeCtx_ already created");
    DisableNativeUdfSupport_ = disable;
}

void TProgram::SetUseTableMetaFromGraph(bool use) {
    Y_ENSURE(!TypeCtx_, "TypeCtx_ already created");
    UseTableMetaFromGraph_ = use;
}

void TProgram::SetStrictConfigValidation(bool strict) {
    Y_ENSURE(!TypeCtx_, "TypeCtx_ already created");
    StrictConfigValidation_ = strict;
}

void TProgram::SetOperationTitle(const TString& title) {
    Y_ENSURE(!TypeCtx_, "TypeCtx_ already created");
    if (title.Contains("YQL")) {
        OperationOptions_.Title = title;
        return;
    }

    OperationOptions_.Title = (title.empty() ? "" : title + " ") + "[Powered by YQL]";
}

TTypeAnnotationContextPtr TProgram::GetAnnotationContext() const {
    Y_ENSURE(TypeCtx_, "TypeCtx_ is not created");
    return TypeCtx_;
}

TTypeAnnotationContextPtr TProgram::ProvideAnnotationContext(const TString& username) {
    if (!TypeCtx_) {
        TypeCtx_ = BuildTypeAnnotationContext(username);
        TypeCtx_->OperationOptions = OperationOptions_;
        TypeCtx_->ValidateMode = ValidateMode_;
        TypeCtx_->DisableNativeUdfSupport = DisableNativeUdfSupport_;
        TypeCtx_->UseTableMetaFromGraph = UseTableMetaFromGraph_;
        TypeCtx_->UdfBridgeBinaryPath = BridgeBinaryPath_;
    }

    return TypeCtx_;
}

IPlanBuilder& TProgram::GetPlanBuilder() {
    if (!PlanBuilder_) {
        PlanBuilder_ = CreatePlanBuilder(*GetAnnotationContext());
    }

    return *PlanBuilder_;
}

TString TProgram::GetSourceCode() const {
    return SourceCode_;
}

bool TProgram::IsFullCaptureReady() const {
    if (!TypeCtx_ || !QContext_.CanWrite() || QContext_.CaptureMode() != EQPlayerCaptureMode::Full) {
        return false;
    }

    for (auto& source : TypeCtx_->DataSources) {
        if (!source->IsFullCaptureReady()) {
            return false;
        }
    }
    for (auto& sink : TypeCtx_->DataSinks) {
        if (!sink->IsFullCaptureReady()) {
            return false;
        }
    }
    return true;
}

void TProgram::CommitFullCapture() const {
    if (IsFullCaptureReady()) {
        QContext_.GetWriter()->Put({.Component = FacadeComponent, .Label = FullCaptureLabel}, "").GetValueSync();
    }
}

void TProgram::SetParametersYson(const TString& parameters) {
    Y_ENSURE(!TypeCtx_, "TypeCtx_ already created");
    NYT::TNode node;
    try {
        try {
            node = NYT::NodeFromYsonString(parameters);
        } catch (const std::exception& e) {
            throw TErrorException(0) << "Invalid parameters: " << e.what();
        }

        if (!node.IsMap()) {
            throw TErrorException(0) << "Invalid parameters: expected Map at first level";
        }
        for (const auto& [name, value] : node.AsMap()) {
            if (!value.IsMap()) {
                throw TErrorException(0) << "expected Map at second level for parameter " << name;
            }
            if (!value.HasKey("Data")) {
                throw TErrorException(0) << "expected Data key for parameter " << name;
            }
            if (value.Size() != 1) {
                throw TErrorException(0) << "expected Map with single element for parameter " << name;
            }
        }
        ProjectSettings_.AddParameterDefaults(node);
    } catch (const std::exception& e) {
        ParametersIssue_ = ExceptionToIssue(e);
        return;
    }
    ApplyParameters(node);
    if (QContext_.CanWrite()) {
        QContext_.GetWriter()->Put({.Component = FacadeComponent, .Label = ParametersLabel}, parameters).GetValueSync();
    }
}

void TProgram::ApplyParameters(const NYT::TNode& node) {
    OperationOptions_.ParametersYson = node;
    if (auto modules = dynamic_cast<TModuleResolver*>(Modules_.get())) {
        modules->SetParameters(node);
    }

    if (UrlListerManager_) {
        UrlListerManager_->SetParameters(node);
    }
}

bool TProgram::ExtractQueryParametersMetadata() {
    auto& types = *GetAnnotationContext();
    NYT::TNode params = NYT::TNode::CreateMap();
    Y_ENSURE(ExprCtx_);
    if (!ExtractParametersMetaAsYson(ExprRoot_, types, *ExprCtx_, params)) {
        return false;
    }

    ExtractedQueryParametersMetadataYson_ = NYT::NodeToYsonString(params, ResultFormat_);
    return true;
}

bool TProgram::FillParseResult(NYql::TAstParseResult&& astRes, NYql::TWarningRules* warningRules) {
    if (!astRes.Issues.Empty()) {
        if (!ExprCtx_) {
            ExprCtx_.Reset(new TExprContext(NextUniqueId_));
        }
        auto& iManager = ExprCtx_->IssueManager;
        if (warningRules) {
            for (auto warningRule : *warningRules) {
                iManager.AddWarningRule(warningRule);
            }
        }
        iManager.AddScope([this]() {
            TIssuePtr issueHolder = new TIssue();
            issueHolder->SetMessage(TStringBuilder() << "Parse " << SourceSyntax_);
            issueHolder->Severity = TSeverityIds::S_INFO;
            return issueHolder;
        });
        for (auto issue : astRes.Issues) {
            iManager.RaiseWarning(issue);
        }
        iManager.LeaveScope();
    }
    if (!astRes.IsOk()) {
        return false;
    }
    AstRoot_ = astRes.Root;
    AstPool_ = std::move(astRes.Pool);
    return true;
}

TString TProgram::GetSessionId() const {
    with_lock (SessionIdLock_) {
        return SessionId_;
    }
}

void TProgram::SetOperationAttrsYson(const TString& attrs) {
    Y_ENSURE(!TypeCtx_, "TypeCtx_ already created");
    OperationAttrsIssue_.Clear();
    OperationAttrs_ = ProjectSettings_.Attributes;
    OperationOptions_.AttrsYson.Clear();
    if (!attrs.empty()) {
        try {
            auto operationAttrs = NYT::NodeFromYsonString(attrs);
            if (OperationAttrs_.AsMap().empty()) {
                Y_ENSURE(operationAttrs.IsMap(), "Expected a map");
                OperationAttrs_ = std::move(operationAttrs);
            } else {
                for (auto& [key, value] : operationAttrs.AsMap()) {
                    OperationAttrs_[key] = std::move(value);
                }
            }
        } catch (const std::exception& e) {
            OperationAttrsIssue_ = TIssue({}, TStringBuilder() << "Invalid operation attributes: " << e.what());
            return;
        }
    }
    if (ProjectSettings_.Attributes.AsMap().empty()) {
        OperationOptions_.AttrsYson = attrs;
        return;
    }
    OperationOptions_.AttrsYson = NYT::NodeToYsonString(OperationAttrs_, NYT::NYson::EYsonFormat::Binary);
}

void TProgram::SetLanguageVersion(TLangVersion version) {
    LangVer_ = version;
}

void TProgram::SetMaxLanguageVersion(TLangVersion version) {
    MaxLangVer_ = version;
}

void TProgram::SetVolatileResults() {
    VolatileResults_ = true;
}

void TProgram::AddCredentials(const TVector<std::pair<TString, TCredential>>& credentials) {
    Y_ENSURE(!TypeCtx_, "TypeCtx_ already created");

    if (QContext_.CanWrite()) {
        NYT::TNode credListNode = NYT::TNode::CreateList();
        for (const auto& c : credentials) {
            credListNode.Add(NYT::TNode()("Name", c.first)("Category", c.second.Category)("Subcategory", c.second.Subcategory));
        }

        auto credList = NYT::NodeToYsonString(credListNode, NYT::NYson::EYsonFormat::Binary);
        QContext_.GetWriter()->Put({.Component = FacadeComponent, .Label = DynamicCredentialsLabel}, credList).GetValueSync();
    }

    for (const auto& credential : credentials) {
        Credentials_->AddCredential(credential.first, credential.second);
    }

    if (auto modules = dynamic_cast<TModuleResolver*>(Modules_.get())) {
        modules->SetCredentials(Credentials_);
    }
    if (UrlListerManager_) {
        UrlListerManager_->SetCredentials(Credentials_);
    }
}

void TProgram::SetUserCredentials(const TUserCredentials& userCredentials) {
    Y_ENSURE(!TypeCtx_, "TypeCtx_ already created");
    Credentials_->SetUserCredentials(userCredentials);
}

void TProgram::ClearCredentials() {
    Y_ENSURE(!TypeCtx_, "TypeCtx_ already created");

    Credentials_ = MakeIntrusive<TCredentials>();

    if (auto modules = dynamic_cast<TModuleResolver*>(Modules_.get())) {
        modules->SetCredentials(Credentials_);
    }
    if (UrlListerManager_) {
        UrlListerManager_->SetCredentials(Credentials_);
    }
}

void TProgram::AddUserDataTable(const TUserDataTable& userDataTable) {
    for (const auto& p : userDataTable) {
        if (!SavedUserDataTable_.emplace(p).second) {
            ythrow yexception() << "UserDataTable already has user data block with key " << p.first;
        }
        UserDataStorage_->AddUserDataBlock(p.first, p.second);
    }

    if (QContext_.CanWrite()) {
        NYT::TNode userFilesNode;
        for (const auto& p : userDataTable) {
            userFilesNode.Add(p.first.Alias());
        }

        auto userFiles = NYT::NodeToYsonString(userFilesNode, NYT::NYson::EYsonFormat::Binary);
        QContext_.GetWriter()->Put({.Component = FacadeComponent, .Label = DynamicUserFilesLabel}, userFiles).GetValueSync();
    }
}

void TProgram::HandleSourceCode() {
    if (QContext_.CanWrite()) {
        QContext_.GetWriter()->Put({.Component = FacadeComponent, .Label = SourceCodeLabel}, SourceCode_).GetValueSync();
    } else if (QContext_.CanRead()) {
        auto loaded = QContext_.GetReader()->Get({.Component = FacadeComponent, .Label = SourceCodeLabel}).GetValueSync();
        Y_ENSURE(loaded.Defined(), "No source code");
        SourceCode_ = loaded->Value;
    }
}

bool HasFullCapture(const IQReaderPtr& reader) {
    auto fullCaptureItem = reader->Get({.Component = FacadeComponent, .Label = FullCaptureLabel}).GetValueSync();
    return fullCaptureItem.Defined();
}

void TProgram::HandleTranslationSettings(NSQLTranslation::TTranslationSettings& settings)
{
    if (QContext_.CanWrite()) {
        auto clusterMappingsNode = NYT::TNode::CreateMap();
        for (const auto& c : settings.ClusterMapping) {
            clusterMappingsNode(c.first, c.second);
        }

        auto sqlFlagsNode = NYT::TNode::CreateList();
        for (const auto& f : settings.Flags) {
            sqlFlagsNode.Add(f);
        }

        // clang-format off
        auto dataNode = NYT::TNode()
            ("ClusterMapping", clusterMappingsNode)
            ("V0Behavior", ui64(settings.V0Behavior))
            ("V0WarnAsError", settings.V0WarnAsError->Allow())
            ("DqDefaultAuto", settings.DqDefaultAuto->Allow())
            ("BlockDefaultAuto", settings.BlockDefaultAuto->Allow())
            ("SqlFlags", sqlFlagsNode);
        // clang-format on

        auto data = NYT::NodeToYsonString(dataNode, NYT::NYson::EYsonFormat::Binary);
        QContext_.GetWriter()->Put({.Component = FacadeComponent, .Label = TranslationLabel}, data).GetValueSync();
    } else if (QContext_.CanRead()) {
        auto loaded = QContext_.GetReader()->Get({.Component = FacadeComponent, .Label = TranslationLabel}).GetValueSync();
        if (!loaded) {
            return;
        }

        auto dataNode = NYT::NodeFromYsonString(loaded->Value);
        settings.ClusterMapping.clear();
        for (const auto& c : dataNode["ClusterMapping"].AsMap()) {
            settings.ClusterMapping[c.first] = c.second.AsString();
        }

        settings.V0Behavior = (NSQLTranslation::EV0Behavior)dataNode["V0Behavior"].AsUint64();
        settings.V0WarnAsError = NSQLTranslation::ISqlFeaturePolicy::Make(dataNode["V0WarnAsError"].AsBool());
        settings.DqDefaultAuto = NSQLTranslation::ISqlFeaturePolicy::Make(dataNode["DqDefaultAuto"].AsBool());
        settings.BlockDefaultAuto = NSQLTranslation::ISqlFeaturePolicy::Make(dataNode["BlockDefaultAuto"].AsBool());
        settings.IsReplay = true;
    }
}

bool TProgram::CheckParameters() {
    if (ParametersIssue_) {
        if (!ExprCtx_) {
            ExprCtx_.Reset(new TExprContext(NextUniqueId_));
        }

        ExprCtx_->AddError(*ParametersIssue_);
        return false;
    }

    if (StrictConfigValidation_ && !ProjectSettings_.Parameters.AsMap().empty()) {
        if (!ExprCtx_) {
            ExprCtx_.Reset(new TExprContext(NextUniqueId_));
        }
        return ValidateProjectParameterDefaults(ProjectSettings_.Parameters, *ExprCtx_, *FunctionRegistry_);
    }
    return true;
}

bool TProgram::SuppressLangVersionWarnings() const {
    if (!OperationAttrs_.IsMap()) {
        return false;
    }
    const auto& suppress = OperationAttrs_["suppress_langver_warnings"];
    return (suppress.IsBool() && suppress.AsBool()) ||
           (suppress.IsString() && (suppress.AsString() == "true" || suppress.AsString() == "1"));
}

bool TProgram::ValidateLangVersion() {
    if (QContext_.CanRead()) {
        auto loaded = QContext_.GetReader()->Get({.Component = FacadeComponent, .Label = LangVerLabel}).GetValueSync();
        if (loaded.Defined()) {
            LangVer_ = FromString<TLangVersion>(loaded->Value);
        } else {
            LangVer_ = UnknownLangVersion;
        }

        return true;
    }

    if (QContext_.CanWrite()) {
        QContext_.GetWriter()->Put({.Component = FacadeComponent, .Label = LangVerLabel}, ToString(LangVer_)).GetValueSync();
    }

    TMaybe<TIssue> issue;
    const auto ret = CheckLangVersion(LangVer_, MaxLangVer_, issue);
    if (issue && (!ret || !SuppressLangVersionWarnings())) {
        if (!ExprCtx_) {
            ExprCtx_.Reset(new TExprContext(NextUniqueId_));
        }

        ExprCtx_->AddError(*issue);
    }

    return ret;
}

bool TProgram::ParseYql() {
    YQL_PROFILE_FUNC(TRACE);
    if (OperationAttrsIssue_ || !ValidateLangVersion() || !CheckParameters()) {
        return false;
    }

    YQL_ENSURE(SourceSyntax_ == ESourceSyntax::Unknown);
    SourceSyntax_ = ESourceSyntax::Yql;
    SyntaxVersion_ = 1;
    HandleSourceCode();
    return FillParseResult(ParseAst(SourceCode_));
}

bool TProgram::ParseSql() {
    YQL_PROFILE_FUNC(TRACE);

    static const THashMap<TString, TString> Clusters = {
        {"plato", TString(YtProviderName)}};

    NSQLTranslation::TTranslationSettings settings;
    settings.ClusterMapping = Clusters;
    return ParseSql(settings);
}

bool TProgram::ParseSql(const NSQLTranslation::TTranslationSettings& settings)
{
    YQL_PROFILE_FUNC(TRACE);
    if (OperationAttrsIssue_ || !ValidateLangVersion() || !CheckParameters()) {
        return false;
    }

    YQL_ENSURE(SourceSyntax_ == ESourceSyntax::Unknown);
    SourceSyntax_ = ESourceSyntax::Sql;
    SyntaxVersion_ = settings.SyntaxVersion;
    NYql::TWarningRules warningRules;
    HandleSourceCode();
    NSQLTranslation::TTranslationSettings currentSettings = settings;
    currentSettings.ProjectSettings = ProjectSettings_;
    if (!ProjectSettings_.DefaultCluster.empty()) {
        currentSettings.DefaultCluster = ProjectSettings_.DefaultCluster;
    }
    if (currentSettings.StrictConfigValidation) {
        for (const auto& flag : currentSettings.Flags) {
            if (!NSQLTranslationV1::IsKnownSimpleFlag(flag)) {
                throw TErrorException(EYqlIssueCode::TIssuesIds_EIssueCode_DEFAULT_ERROR) << "Unknown SQL flag: " << flag;
            }
        }
    }
    currentSettings.StrictConfigValidation = false;
    if (QContext_) {
        HandleTranslationSettings(currentSettings);
    }

    SqlFlags_ = currentSettings.Flags;
    currentSettings.LangVer = LangVer_;

    NSQLTranslationV1::TLexers lexers;
    lexers.Antlr4 = NSQLTranslationV1::MakeAntlr4LexerFactory();
    lexers.Antlr4Ansi = NSQLTranslationV1::MakeAntlr4AnsiLexerFactory();
    NSQLTranslationV1::TParsers parsers;
    parsers.Antlr4 = NSQLTranslationV1::MakeAntlr4ParserFactory(
        /*isAmbiguityError=*/false,
        /*isAmbiguityDebugging=*/false,
        currentSettings.MaxParseTreeDepth);
    parsers.Antlr4Ansi = NSQLTranslationV1::MakeAntlr4AnsiParserFactory(
        /*isAmbiguityError=*/false,
        /*isAmbiguityDebugging=*/false,
        currentSettings.MaxParseTreeDepth);

    NSQLTranslation::TTranslators translators(
        nullptr,
        NSQLTranslationV1::MakeTranslator(lexers, parsers),
        NSQLTranslationPG::MakeTranslator(),
        TranslatorsRegistry_);

    if (StrictConfigValidation_ && !ProjectSettings_.Pragmas.empty()) {
        TVector<NSQLTranslation::TTranslatorPtr> projectSettingsTranslators = {translators.V1, translators.PG};
        for (const auto& [syntax, factory] : TranslatorsRegistry_) {
            projectSettingsTranslators.push_back(factory());
        }
        for (const auto& pragma : ProjectSettings_.Pragmas) {
            for (const auto& translator : projectSettingsTranslators) {
                if (translator && translator->AcceptsProjectSetting(pragma)) {
                    AcceptedSqlProjectSettings_.insert(pragma.Name);
                    break;
                }
            }
        }
    }

    return FillParseResult(SqlToYql(translators, SourceCode_, currentSettings, &warningRules), &warningRules);
}

TProgram::TStatus TProgram::TestPartialTypecheck() {
    YQL_PROFILE_FUNC(TRACE);

    Y_ENSURE(AstRoot_ || ExprCtx_, "Program not parsed or compiled yet");

    const TPartialAnnotationConfig config = {
        .LangVer = LangVer_,
        .ConfigProviderFactory = [](TTypeAnnotationContext& newTypeCtx) {
            return CreateConfigProvider(newTypeCtx, /*config=*/nullptr, "", {}, /*forPartialTypeCheck=*/true);
        },
    };

    TIssues issues;
    auto ret = PartiallyAnnotateTypes(AstRoot_, issues, config)
                   ? TProgram::TStatus::Ok
                   : TProgram::TStatus::Error;
    ExprCtx_->IssueManager.AddIssues(issues);
    return ret;
}

bool TProgram::Compile(const TString& username, bool skipLibraries) {
    YQL_PROFILE_FUNC(TRACE);

    Y_ENSURE(AstRoot_, "Program not parsed yet");
    if (OperationAttrsIssue_) {
        return false;
    }
    if (!ExprCtx_) {
        ExprCtx_.Reset(new TExprContext(NextUniqueId_));
    }

    if (!ProvideAnnotationContext(username)->Initialize(*ExprCtx_)) {
        return false;
    }
    TypeCtx_->IsReadOnly = true;
    if (!skipLibraries && Modules_.get()) {
        if (auto* modules = dynamic_cast<TModuleResolver*>(Modules_.get())) {
            modules->SetQueryLangVer(TypeCtx_->LangVer);
        }
        auto libs = UserDataStorage_->GetLibraries();
        for (auto lib : libs) {
            if (!Modules_->AddFromFile(lib, *ExprCtx_, SyntaxVersion_, 0)) {
                return false;
            }
        }
    }

    if (!CompileExpr(
            *AstRoot_, ExprRoot_, *ExprCtx_,
            skipLibraries ? nullptr : Modules_.get(),
            skipLibraries ? nullptr : UrlListerManager_.Get(), 0, SyntaxVersion_)) {
        return false;
    }

    return true;
}

bool TProgram::CollectUsedClusters() {
    using namespace NNodes;

    if (!UsedClusters_) {
        UsedClusters_.ConstructInPlace();
        UsedProviders_.ConstructInPlace();

        auto& typesCtx = *GetAnnotationContext();
        auto& ctx = *ExprCtx_;
        auto& usedClusters = *UsedClusters_;
        auto& usedProviders = *UsedProviders_;
        bool hasErrors = false;

        VisitExpr(ExprRoot_, [&typesCtx, &ctx, &usedClusters, &usedProviders, &hasErrors](const TExprNode::TPtr& node) {
            if (auto dsNode = TMaybeNode<TCoDataSource>(node)) {
                auto datasource = typesCtx.DataSourceMap.FindPtr(dsNode.Cast().Category());
                YQL_ENSURE(datasource, "Unknown DataSource: " << dsNode.Cast().Category().Value());

                TMaybe<TString> cluster;
                if (!(*datasource)->ValidateParameters(*node, ctx, cluster)) {
                    hasErrors = true;
                    return false;
                }

                usedProviders.insert(TString(dsNode.Cast().Category().Value()));
                if (cluster && *cluster != NCommon::ALL_CLUSTERS) {
                    usedClusters.insert(*cluster);
                }
            }

            if (auto dsNode = TMaybeNode<TCoDataSink>(node)) {
                auto datasink = typesCtx.DataSinkMap.FindPtr(dsNode.Cast().Category());
                YQL_ENSURE(datasink, "Unknown DataSink: " << dsNode.Cast().Category().Value());

                TMaybe<TString> cluster;
                if (!(*datasink)->ValidateParameters(*node, ctx, cluster)) {
                    hasErrors = true;
                    return false;
                }

                usedProviders.insert(TString(dsNode.Cast().Category().Value()));
                if (cluster) {
                    usedClusters.insert(*cluster);
                }
            }

            return true;
        });

        if (hasErrors) {
            UsedClusters_ = Nothing();
            UsedProviders_ = Nothing();
            return false;
        }
    }

    return true;
}

TProgram::TStatus TProgram::Discover(const TString& username) {
    YQL_PROFILE_FUNC(TRACE);
    auto m = &TProgram::DiscoverAsync;
    return SyncExecution(this, m, username);
}

TProgram::TFutureStatus TProgram::DiscoverAsync(const TString& username) {
    if (!ProvideAnnotationContext(username)->Initialize(*ExprCtx_) || !CollectUsedClusters()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }
    TypeCtx_->DiscoveryMode = true;

    Y_ENSURE(ExprRoot_, "Program not compiled yet");

    Transformer_ = TTransformationPipeline(TypeCtx_)
                       .AddServiceTransformers()
                       .AddParametersEvaluation(*FunctionRegistry_)
                       .AddPreTypeAnnotation()
                       .AddExpressionEvaluation(*FunctionRegistry_)
                       .AddPreIOAnnotation()
                       .Build();

    TFuture<void> openSession = OpenSession(username);
    if (!openSession.Initialized()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }

    return openSession.Apply([this](const TFuture<void>& f) {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());
        try {
            f.GetValue();
        } catch (const std::exception& e) {
            YQL_LOG(ERROR) << "OpenSession error: " << e.what();
            ExprCtx_->IssueManager.RaiseIssue(ExceptionToIssue(e));
            return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
        }
        return AsyncTransform(*Transformer_, ExprRoot_, *ExprCtx_, /*applyAsyncChanges=*/false);
    });
}

TProgram::TStatus TProgram::Lineage(const TString& username, IOutputStream* traceOut, IOutputStream* exprOut, bool withTypes) {
    YQL_PROFILE_FUNC(TRACE);
    auto m = &TProgram::LineageAsync;
    return SyncExecution(this, m, username, traceOut, exprOut, withTypes);
}

TProgram::TFutureStatus TProgram::LineageAsync(const TString& username, IOutputStream* traceOut, IOutputStream* exprOut, bool withTypes) {
    if (!ProvideAnnotationContext(username)->Initialize(*ExprCtx_) || !CollectUsedClusters()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }
    TypeCtx_->IsReadOnly = true;

    Y_ENSURE(ExprRoot_, "Program not compiled yet");

    ExprStream_ = exprOut;
    Transformer_ = TTransformationPipeline(TypeCtx_)
                       .AddServiceTransformers()
                       .AddParametersEvaluation(*FunctionRegistry_)
                       .AddPreTypeAnnotation()
                       .AddExpressionEvaluation(*FunctionRegistry_)
                       .AddIOAnnotation()
                       .AddTypeAnnotation(TIssuesIds::CORE_TYPE_ANN, /*twoStages=*/true)
                       .AddPostTypeAnnotation()
                       .Add(TExprOutputTransformer::Sync(ExprRoot_, traceOut), "ExprOutput")
                       .AddLineageOptimization(LineageStr_)
                       .Add(TExprOutputTransformer::Sync(ExprRoot_, exprOut, withTypes), "AstOutput")
                       .Build();

    TFuture<void> openSession = OpenSession(username);
    if (!openSession.Initialized()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }

    SaveExprRoot();

    return openSession.Apply([this](const TFuture<void>& f) {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());
        try {
            f.GetValue();
        } catch (const std::exception& e) {
            YQL_LOG(ERROR) << "OpenSession error: " << e.what();
            ExprCtx_->IssueManager.RaiseIssue(ExceptionToIssue(e));
            return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
        }
        return AsyncTransformWithFallback(false);
    });
}

TProgram::TStatus TProgram::Validate(const TString& username, IOutputStream* exprOut, bool withTypes) {
    YQL_PROFILE_FUNC(TRACE);
    auto m = &TProgram::ValidateAsync;
    return SyncExecution(this, m, username, exprOut, withTypes);
}

TProgram::TFutureStatus TProgram::ValidateAsync(const TString& username, IOutputStream* exprOut, bool withTypes) {
    if (!ProvideAnnotationContext(username)->Initialize(*ExprCtx_) || !CollectUsedClusters()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }
    TypeCtx_->IsReadOnly = true;

    TVector<TDataProviderInfo> dataProviders;
    with_lock (DataProvidersLock_) {
        dataProviders = DataProviders_;
    }

    for (const auto& dp : dataProviders) {
        if (!dp.RemoteClusterProvider || !dp.RemoteValidate) {
            continue;
        }

        if (auto cluster = dp.RemoteClusterProvider(UsedClusters_, UsedProviders_, SourceSyntax_)) {
            return dp.RemoteValidate(*cluster, SourceSyntax_, SourceCode_, *ExprCtx_);
        }
    }

    Y_ENSURE(ExprRoot_, "Program not compiled yet");

    ExprStream_ = exprOut;
    Transformer_ = TTransformationPipeline(TypeCtx_)
                       .AddServiceTransformers()
                       .AddParametersEvaluation(*FunctionRegistry_)
                       .AddPreTypeAnnotation()
                       .AddExpressionEvaluation(*FunctionRegistry_)
                       .AddIOAnnotation()
                       .AddTypeAnnotation(TIssuesIds::CORE_TYPE_ANN, /*twoStages=*/true)
                       .Add(TExprOutputTransformer::Sync(ExprRoot_, exprOut, withTypes), "AstOutput")
                       .Build();

    TFuture<void> openSession = OpenSession(username);
    if (!openSession.Initialized()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }

    SaveExprRoot();

    return openSession.Apply([this](const TFuture<void>& f) {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());
        try {
            f.GetValue();
        } catch (const std::exception& e) {
            YQL_LOG(ERROR) << "OpenSession error: " << e.what();
            ExprCtx_->IssueManager.RaiseIssue(ExceptionToIssue(e));
            return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
        }
        return AsyncTransformWithFallback(false);
    });
}

TProgram::TStatus TProgram::Optimize(
    const TString& username,
    IOutputStream* traceOut,
    IOutputStream* tracePlan,
    IOutputStream* exprOut,
    bool withTypes)
{
    YQL_PROFILE_FUNC(TRACE);
    auto m = &TProgram::OptimizeAsync;
    return SyncExecution(this, m, username, traceOut, tracePlan, exprOut, withTypes);
}

TProgram::TFutureStatus TProgram::OptimizeAsync(
    const TString& username,
    IOutputStream* traceOut,
    IOutputStream* tracePlan,
    IOutputStream* exprOut,
    bool withTypes)
{
    if (!ProvideAnnotationContext(username)->Initialize(*ExprCtx_) || !CollectUsedClusters()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }
    TypeCtx_->IsReadOnly = true;

    TVector<TDataProviderInfo> dataProviders;
    with_lock (DataProvidersLock_) {
        dataProviders = DataProviders_;
    }

    for (const auto& dp : dataProviders) {
        if (!dp.RemoteClusterProvider || !dp.RemoteOptimize) {
            continue;
        }

        if (auto cluster = dp.RemoteClusterProvider(UsedClusters_, UsedProviders_, SourceSyntax_)) {
            return dp.RemoteOptimize(*cluster,
                                     SourceSyntax_, SourceCode_, nullptr,
                                     TypeCtx_, ExprRoot_, *ExprCtx_, ExternalQueryAst_, ExternalQueryPlan_);
        }
    }

    Y_ENSURE(ExprRoot_, "Program not compiled yet");

    ExprStream_ = exprOut;
    PlanStream_ = tracePlan;
    Transformer_ = TTransformationPipeline(TypeCtx_)
                       .AddServiceTransformers()
                       .AddParametersEvaluation(*FunctionRegistry_)
                       .AddPreTypeAnnotation()
                       .AddExpressionEvaluation(*FunctionRegistry_)
                       .AddIOAnnotation()
                       .AddTypeAnnotation(TIssuesIds::CORE_TYPE_ANN, /*twoStages=*/true)
                       .AddPostTypeAnnotation()
                       .Add(TExprOutputTransformer::Sync(ExprRoot_, traceOut), "ExprOutput")
                       .AddOptimizationWithLineage(EnableLineage_)
                       .Add(TExprOutputTransformer::Sync(ExprRoot_, exprOut, withTypes), "AstOutput")
                       .Build();

    TFuture<void> openSession = OpenSession(username);
    if (!openSession.Initialized()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }

    SaveExprRoot();

    return openSession.Apply([this](const TFuture<void>& f) {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());
        try {
            f.GetValue();
        } catch (const std::exception& e) {
            YQL_LOG(ERROR) << "OpenSession error: " << e.what();
            ExprCtx_->IssueManager.RaiseIssue(ExceptionToIssue(e));
            return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
        }
        return AsyncTransformWithFallback(false);
    });
}

TProgram::TStatus TProgram::OptimizeWithConfig(
    const TString& username, const IPipelineConfigurator& pipelineConf)
{
    YQL_PROFILE_FUNC(TRACE);
    auto m = &TProgram::OptimizeAsyncWithConfig;
    return SyncExecution(this, m, username, pipelineConf);
}

TProgram::TFutureStatus TProgram::OptimizeAsyncWithConfig(
    const TString& username, const IPipelineConfigurator& pipelineConf)
{
    if (!ProvideAnnotationContext(username)->Initialize(*ExprCtx_) || !CollectUsedClusters()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }
    TypeCtx_->IsReadOnly = true;

    TVector<TDataProviderInfo> dataProviders;
    with_lock (DataProvidersLock_) {
        dataProviders = DataProviders_;
    }

    for (const auto& dp : dataProviders) {
        if (!dp.RemoteClusterProvider || !dp.RemoteOptimize) {
            continue;
        }

        if (auto cluster = dp.RemoteClusterProvider(UsedClusters_, UsedProviders_, SourceSyntax_)) {
            return dp.RemoteOptimize(*cluster,
                                     SourceSyntax_, SourceCode_, &pipelineConf,
                                     TypeCtx_, ExprRoot_, *ExprCtx_, ExternalQueryAst_, ExternalQueryPlan_);
        }
    }

    Y_ENSURE(ExprRoot_, "Program not compiled yet");

    TTransformationPipeline pipeline(TypeCtx_);
    pipelineConf.AfterCreate(&pipeline);
    pipeline.AddServiceTransformers();
    pipeline.AddParametersEvaluation(*FunctionRegistry_);
    pipeline.AddPreTypeAnnotation();
    pipeline.AddExpressionEvaluation(*FunctionRegistry_);
    pipeline.AddIOAnnotation();
    pipeline.AddTypeAnnotation(TIssuesIds::CORE_TYPE_ANN, /*twoStages=*/true);
    pipeline.AddPostTypeAnnotation();
    pipelineConf.AfterTypeAnnotation(&pipeline);

    pipeline.AddOptimizationWithLineage(EnableLineage_);
    if (EnableRangeComputeFor_) {
        pipeline.Add(MakeExpandRangeComputeForTransformer(pipeline.GetTypeAnnotationContext()),
                     "ExpandRangeComputeFor", TIssuesIds::CORE_EXEC);
    }

    pipeline.Add(CreatePlanInfoTransformer(*TypeCtx_), "PlanInfo");
    pipelineConf.AfterOptimize(&pipeline);

    Transformer_ = pipeline.Build();

    TFuture<void> openSession = OpenSession(username);
    if (!openSession.Initialized()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }

    SaveExprRoot();

    return openSession.Apply([this](const TFuture<void>& f) {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());
        try {
            f.GetValue();
        } catch (const std::exception& e) {
            YQL_LOG(ERROR) << "OpenSession error: " << e.what();
            ExprCtx_->IssueManager.RaiseIssue(ExceptionToIssue(e));
            return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
        }
        return AsyncTransformWithFallback(false);
    });
}

TProgram::TStatus TProgram::LineageWithConfig(
    const TString& username, const IPipelineConfigurator& pipelineConf)
{
    YQL_PROFILE_FUNC(TRACE);
    auto m = &TProgram::LineageAsyncWithConfig;
    return SyncExecution(this, m, username, pipelineConf);
}

TProgram::TFutureStatus TProgram::LineageAsyncWithConfig(
    const TString& username, const IPipelineConfigurator& pipelineConf)
{
    if (!ProvideAnnotationContext(username)->Initialize(*ExprCtx_) || !CollectUsedClusters()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }
    TypeCtx_->IsReadOnly = true;

    Y_ENSURE(ExprRoot_, "Program not compiled yet");

    TTransformationPipeline pipeline(TypeCtx_);
    pipelineConf.AfterCreate(&pipeline);
    pipeline.AddServiceTransformers();
    pipeline.AddParametersEvaluation(*FunctionRegistry_);
    pipeline.AddPreTypeAnnotation();
    pipeline.AddExpressionEvaluation(*FunctionRegistry_);
    pipeline.AddIOAnnotation();
    pipeline.AddTypeAnnotation(TIssuesIds::CORE_TYPE_ANN, /*twoStages=*/true);
    pipeline.AddPostTypeAnnotation();
    pipelineConf.AfterTypeAnnotation(&pipeline);

    pipeline.AddLineageOptimization(LineageStr_);

    Transformer_ = pipeline.Build();

    TFuture<void> openSession = OpenSession(username);
    if (!openSession.Initialized()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }

    SaveExprRoot();

    return openSession.Apply([this](const TFuture<void>& f) {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());
        try {
            f.GetValue();
        } catch (const std::exception& e) {
            YQL_LOG(ERROR) << "OpenSession error: " << e.what();
            ExprCtx_->IssueManager.RaiseIssue(ExceptionToIssue(e));
            return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
        }
        return AsyncTransformWithFallback(false);
    });
}

TProgram::TStatus TProgram::Run(
    const TString& username,
    IOutputStream* traceOut,
    IOutputStream* tracePlan,
    IOutputStream* exprOut,
    bool withTypes)
{
    YQL_PROFILE_FUNC(TRACE);
    auto m = &TProgram::RunAsync;
    return SyncExecution(this, m, username, traceOut, tracePlan, exprOut, withTypes);
}

TProgram::TFutureStatus TProgram::RunAsync(
    const TString& username,
    IOutputStream* traceOut,
    IOutputStream* tracePlan,
    IOutputStream* exprOut,
    bool withTypes)
{
    if (!ProvideAnnotationContext(username)->Initialize(*ExprCtx_) || !CollectUsedClusters()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }
    TypeCtx_->IsReadOnly = (HiddenMode_ != EHiddenMode::Disable) || QContext_.CanRead();

    TVector<TDataProviderInfo> dataProviders;
    with_lock (DataProvidersLock_) {
        dataProviders = DataProviders_;
    }

    for (const auto& dp : dataProviders) {
        if (!dp.RemoteClusterProvider || !dp.RemoteRun) {
            continue;
        }

        if (auto cluster = dp.RemoteClusterProvider(UsedClusters_, UsedProviders_, SourceSyntax_)) {
            return dp.RemoteRun(*cluster, SourceSyntax_, SourceCode_,
                                OutputFormat_, ResultFormat_, nullptr,
                                TypeCtx_, ExprRoot_, *ExprCtx_, ExternalQueryAst_, ExternalQueryPlan_, ExternalDiagnostics_,
                                ResultProviderConfig_);
        }
    }

    Y_ENSURE(ExprRoot_, "Program not compiled yet");

    ExprStream_ = exprOut;
    PlanStream_ = tracePlan;

    TTransformationPipeline pipeline(TypeCtx_);
    pipeline.AddServiceTransformers();
    pipeline.AddParametersEvaluation(*FunctionRegistry_);
    pipeline.AddPreTypeAnnotation();
    pipeline.AddExpressionEvaluation(*FunctionRegistry_);
    pipeline.AddIOAnnotation();
    pipeline.AddTypeAnnotation(TIssuesIds::CORE_TYPE_ANN, /*twoStages=*/true);
    pipeline.AddPostTypeAnnotation();
    pipeline.Add(TExprOutputTransformer::Sync(ExprRoot_, traceOut), "ExprOutput");
    pipeline.AddOptimizationWithLineage(EnableLineage_);
    if (EnableRangeComputeFor_) {
        pipeline.Add(MakeExpandRangeComputeForTransformer(pipeline.GetTypeAnnotationContext()),
                     "ExpandRangeComputeFor", TIssuesIds::CORE_EXEC);
    }
    pipeline.Add(TExprOutputTransformer::Sync(ExprRoot_, exprOut, withTypes), "AstOutput");
    pipeline.Add(TPlanOutputTransformer::Sync(tracePlan, GetPlanBuilder(), OutputFormat_), "PlanOutput");
    pipeline.AddRun(ProgressWriter_);

    Transformer_ = pipeline.Build();

    TFuture<void> openSession = OpenSession(username);
    if (!openSession.Initialized()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }

    SaveExprRoot();

    return openSession.Apply([this](const TFuture<void>& f) {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());
        try {
            f.GetValue();
        } catch (const std::exception& e) {
            YQL_LOG(ERROR) << "OpenSession error: " << e.what();
            ExprCtx_->IssueManager.RaiseIssue(ExceptionToIssue(e));
            return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
        }
        return AsyncTransformWithFallback(false);
    });
}

TProgram::TStatus TProgram::RunWithConfig(
    const TString& username, const IPipelineConfigurator& pipelineConf)
{
    YQL_PROFILE_FUNC(TRACE);
    auto m = &TProgram::RunAsyncWithConfig;
    return SyncExecution(this, m, username, pipelineConf);
}

TProgram::TFutureStatus TProgram::RunAsyncWithConfig(
    const TString& username, const IPipelineConfigurator& pipelineConf)
{
    if (!ProvideAnnotationContext(username)->Initialize(*ExprCtx_) || !CollectUsedClusters()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }
    TypeCtx_->IsReadOnly = (HiddenMode_ != EHiddenMode::Disable) || QContext_.CanRead();

    TVector<TDataProviderInfo> dataProviders;
    with_lock (DataProvidersLock_) {
        dataProviders = DataProviders_;
    }

    for (const auto& dp : dataProviders) {
        if (!dp.RemoteClusterProvider || !dp.RemoteRun) {
            continue;
        }

        if (auto cluster = dp.RemoteClusterProvider(UsedClusters_, UsedProviders_, SourceSyntax_)) {
            return dp.RemoteRun(*cluster, SourceSyntax_, SourceCode_,
                                OutputFormat_, ResultFormat_, &pipelineConf,
                                TypeCtx_, ExprRoot_, *ExprCtx_, ExternalQueryAst_, ExternalQueryPlan_, ExternalDiagnostics_,
                                ResultProviderConfig_);
        }
    }

    Y_ENSURE(ExprRoot_, "Program not compiled yet");

    TTransformationPipeline pipeline(TypeCtx_);
    pipelineConf.AfterCreate(&pipeline);
    pipeline.AddServiceTransformers();
    pipeline.AddParametersEvaluation(*FunctionRegistry_);
    pipeline.AddPreTypeAnnotation();
    pipeline.AddExpressionEvaluation(*FunctionRegistry_);
    pipeline.AddIOAnnotation();
    pipeline.AddTypeAnnotation(TIssuesIds::CORE_TYPE_ANN, /*twoStages=*/true);
    pipeline.AddPostTypeAnnotation();
    pipelineConf.AfterTypeAnnotation(&pipeline);

    pipeline.AddOptimizationWithLineage(EnableLineage_);
    if (EnableRangeComputeFor_) {
        pipeline.Add(MakeExpandRangeComputeForTransformer(pipeline.GetTypeAnnotationContext()),
                     "ExpandRangeComputeFor", TIssuesIds::CORE_EXEC);
    }
    pipelineConf.AfterOptimize(&pipeline);
    pipeline.AddRun(ProgressWriter_);

    Transformer_ = pipeline.Build();

    TFuture<void> openSession = OpenSession(username);
    if (!openSession.Initialized()) {
        return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
    }

    SaveExprRoot();

    return openSession.Apply([this](const TFuture<void>& f) {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());
        try {
            f.GetValue();
        } catch (const std::exception& e) {
            YQL_LOG(ERROR) << "OpenSession error: " << e.what();
            ExprCtx_->IssueManager.RaiseIssue(ExceptionToIssue(e));
            return NThreading::MakeFuture<TStatus>(IGraphTransformer::TStatus::Error);
        }
        return AsyncTransformWithFallback(false);
    });
}

void TProgram::SaveExprRoot() {
    TNodeOnNodeOwnedMap deepClones;
    SavedExprRoot_ = ExprCtx_->DeepCopy(*ExprRoot_, *ExprCtx_, deepClones, /*internStrings*/ false, /*copyTypes*/ true, /*copyResult*/ false, {});
}

std::optional<bool> TProgram::CheckFallbackIssues(const TIssues& issues) {
    auto isFallback = std::optional<bool>();
    auto checkIssue = [&](const TIssue& issue) {
        if (issue.GetCode() == TIssuesIds::DQ_GATEWAY_ERROR) {
            YQL_LOG(DEBUG) << "Gateway Error " << issue;
            isFallback = false;
        } else if (issue.GetCode() == TIssuesIds::DQ_GATEWAY_NEED_FALLBACK_ERROR) {
            YQL_LOG(DEBUG) << "Gateway Fallback Error " << issue;
            isFallback = true;
        } else if (issue.GetCode() == TIssuesIds::DQ_OPTIMIZE_ERROR) {
            YQL_LOG(DEBUG) << "Optimize Error " << issue;
            isFallback = true;
        } else if (issue.GetCode() >= TIssuesIds::YT_ACCESS_DENIED &&
                   issue.GetCode() <= TIssuesIds::YT_FOLDER_INPUT_IS_NOT_A_FOLDER &&
                   (issue.GetSeverity() == TSeverityIds::S_ERROR ||
                    issue.GetSeverity() == TSeverityIds::S_FATAL)) {
            YQL_LOG(DEBUG) << "Yt Error " << issue;
            isFallback = false;
        }
    };

    std::function<void(const TIssuePtr& issue)> recursiveCheck = [&](const TIssuePtr& issue) {
        checkIssue(*issue);
        for (const auto& subissue : issue->GetSubIssues()) {
            recursiveCheck(subissue);
        }
    };

    for (const auto& issue : issues) {
        checkIssue(issue);
        // check subissues
        for (const auto& subissue : issue.GetSubIssues()) {
            recursiveCheck(subissue);
        }
    }
    return isFallback;
}

TFuture<IGraphTransformer::TStatus> TProgram::AsyncTransformWithFallback(bool applyAsyncChanges)
{
    return AsyncTransform(*Transformer_, ExprRoot_, *ExprCtx_, applyAsyncChanges).Apply([this](const TFuture<IGraphTransformer::TStatus>& res) {
        auto status = res.GetValueSync();
        if (status == IGraphTransformer::TStatus::Error && !TypeCtx_->ForceDq && SavedExprRoot_ && TypeCtx_->DqCaptured && TypeCtx_->DqFallbackPolicy != EFallbackPolicy::Never)
        {
            auto issues = ExprCtx_->IssueManager.GetIssues();
            bool isFallback = CheckFallbackIssues(issues).value_or(true);

            if (!isFallback && TypeCtx_->DqFallbackPolicy != EFallbackPolicy::Always) {
                // unrecoverable error
                return res;
            }

            ExprRoot_ = SavedExprRoot_;
            SavedExprRoot_ = nullptr;
            UserDataStorage_->SetUserDataTable(std::move(SavedUserDataTable_));

            ExprCtx_->IssueManager.Reset();
            YQL_LOG(DEBUG) << "Fallback, Issues: " << issues.ToString();

            ExprCtx_->Reset();
            Transformer_->Rewind();

            for (auto sink : TypeCtx_->DataSinks) {
                sink->Reset();
            }
            for (auto source : TypeCtx_->DataSources) {
                source->Reset();
            }
            TypeCtx_->Reset();
            try {
                CleanupLastSession().GetValueSync();
            } catch (...) {
                ExprCtx_->IssueManager.RaiseIssue(TIssue({}, "Failed to cleanup session: " + CurrentExceptionMessage()));
                return NThreading::MakeFuture<IGraphTransformer::TStatus>(IGraphTransformer::TStatus::Error);
            }

            std::function<void(const TIssuePtr& issue)> toInfo = [&](const TIssuePtr& issue) {
                if (issue->Severity == TSeverityIds::S_ERROR || issue->Severity == TSeverityIds::S_FATAL || issue->Severity == TSeverityIds::S_WARNING)
                {
                    issue->Severity = TSeverityIds::S_INFO;
                }
                for (const auto& subissue : issue->GetSubIssues()) {
                    toInfo(subissue);
                }
            };

            TIssue info("DQ cannot execute the query");
            info.Severity = TSeverityIds::S_INFO;

            for (auto& issue : issues) {
                TIssuePtr newIssue = new TIssue(issue);
                if (newIssue->Severity == TSeverityIds::S_ERROR || issue.Severity == TSeverityIds::S_FATAL || issue.Severity == TSeverityIds::S_WARNING)
                {
                    newIssue->Severity = TSeverityIds::S_INFO;
                }
                for (auto& subissue : newIssue->GetSubIssues()) {
                    toInfo(subissue);
                }
                info.AddSubIssue(newIssue);
            }

            ExprCtx_->IssueManager.AddIssues({info});

            ++FallbackCounter_;
            TypeCtx_->IsDqFallback = true;
            if (QContext_.CanWrite()) {
                QContext_.GetWriter()->Put({.Component = FacadeComponent, .Label = IsDqFallbackLabel}, "1").GetValueSync();
            }
            // don't execute recapture again
            ExprCtx_->Step.Done(TExprStep::Recapture);
            AbortHidden_();
            return AsyncTransformWithFallback(false);
        }
        if (status == IGraphTransformer::TStatus::Error && (TypeCtx_->DqFallbackPolicy == EFallbackPolicy::Never || TypeCtx_->ForceDq)) {
            YQL_LOG(INFO) << "Fallback skipped due to per query policy";
        }
        if (status == IGraphTransformer::TStatus::Ok && TypeCtx_->HasLineageReplayMismatch) {
            if (TypeCtx_->IsDqFallback) {
                YQL_LOG(INFO) << "Skip deferred lineage replay mismatch after DQ fallback";
            } else if (TypeCtx_->MayChangeLineage) {
                ++TypeCtx_->LineageStats.ReplaySkipped;
                YQL_LOG(INFO) << "Skip deferred lineage replay mismatch: optimizer may have changed lineage";
            } else {
                ExprCtx_->IssueManager.RaiseIssue(TIssue("Lineage in replay is different"));
                return NThreading::MakeFuture<IGraphTransformer::TStatus>(IGraphTransformer::TStatus::Error);
            }
        }
        return res;
    });
}

TMaybe<TString> TProgram::GetQueryAst(TMaybe<size_t> memoryLimit) {
    if (ExternalQueryAst_) {
        return ExternalQueryAst_;
    }

    TStringStream astStream;
    astStream.Reserve(DEFAULT_AST_BUF_SIZE);

    if (ExprRoot_) {
        std::unique_ptr<IAllocator> limitingAllocator;
        TConvertToAstSettings settings;
        settings.AnnotationFlags = TExprAnnotationFlags::None;
        settings.RefAtoms = true;
        settings.Allocator = TDefaultAllocator::Instance();
        if (memoryLimit) {
            limitingAllocator = MakeLimitingAllocator(*memoryLimit, TDefaultAllocator::Instance());
            settings.Allocator = limitingAllocator.get();
        }

        auto ast = ConvertToAst(*ExprRoot_, *ExprCtx_, settings);
        ast.Root->PrettyPrintTo(astStream, TAstPrintFlags::ShortQuote | TAstPrintFlags::PerLine);
        return astStream.Str();
    } else if (AstRoot_) {
        AstRoot_->PrettyPrintTo(astStream, TAstPrintFlags::ShortQuote | TAstPrintFlags::PerLine);
        return astStream.Str();
    }

    return Nothing();
}

TMaybe<TString> TProgram::GetQueryPlan(const TPlanSettings& settings) {
    if (ExternalQueryPlan_) {
        return ExternalQueryPlan_;
    }

    if (ExprRoot_) {
        TStringStream planStream;
        planStream.Reserve(DEFAULT_PLAN_BUF_SIZE);

        NYson::TYsonWriter writer(&planStream, OutputFormat_);
        PlanBuilder_->WritePlan(writer, ExprRoot_, settings);

        return planStream.Str();
    }

    return Nothing();
}

TMaybe<TString> TProgram::GetDiagnostics() {
    if (ExternalDiagnostics_) {
        return ExternalDiagnostics_;
    }

    if (!TypeCtx_ || !TypeCtx_->Diagnostics) {
        return Nothing();
    }

    if (!Transformer_) {
        return Nothing();
    }

    if (VolatileResults_) {
        return Nothing();
    }

    TStringStream out;
    NYson::TYsonWriter writer(&out, DiagnosticFormat_.GetOrElse(ResultFormat_));

    writer.OnBeginMap();
    writer.OnKeyedItem("Write");
    writer.OnBeginList();
    writer.OnListItem();
    writer.OnBeginMap();
    writer.OnKeyedItem("Data");
    writer.OnBeginMap();
    writer.OnKeyedItem("Diagnostics");
    writer.OnBeginMap();
    writer.OnKeyedItem("TransformStats");

    auto transformStats = Transformer_->GetStatistics();
    NCommon::TransformerStatsToYson("", transformStats, writer);

    for (auto& datasink : TypeCtx_->DataSinks) {
        writer.OnKeyedItem(datasink->GetName());
        if (!datasink->CollectDiagnostics(writer)) {
            writer.OnEntity();
        }
    }

    writer.OnEndMap();
    writer.OnEndMap();
    writer.OnEndMap();
    writer.OnEndList();
    writer.OnEndMap();

    return out.Str();
}

IGraphTransformer::TStatistics TProgram::GetRawDiagnostics() {
    return Transformer_ ? Transformer_->GetStatistics() : IGraphTransformer::TStatistics::NotPresent();
}

TMaybe<TString> TProgram::GetTasksInfo() {
    if (!TypeCtx_) {
        return Nothing();
    }

    bool hasTasks = false;

    TStringStream out;
    NYson::TYsonWriter writer(&out, ResultFormat_);

    writer.OnBeginMap();
    writer.OnKeyedItem("Write");
    writer.OnBeginList();
    writer.OnListItem();
    writer.OnBeginMap();
    writer.OnKeyedItem("Tasks");
    writer.OnBeginList();

    for (auto& datasink : TypeCtx_->DataSinks) {
        hasTasks = hasTasks || datasink->GetTasksInfo(writer);
    }

    writer.OnEndList();
    writer.OnEndMap();
    writer.OnEndList();
    writer.OnEndMap();

    if (hasTasks) {
        return out.Str();
    } else {
        return Nothing();
    }
}

void TProgram::SaveFlexibleStats() const {
    if (!QContext_.CanWrite() && !FlexibleStatsOutput_) {
        return;
    }

    static const auto EmptyStats = NYT::TNode::CreateMap();
    const auto& stats = TypeCtx_ ? TypeCtx_->FlexibleStats : EmptyStats;
    if (QContext_.CanWrite()) {
        const auto binary = NYT::NodeToYsonString(stats, NYson::EYsonFormat::Binary);
        QContext_.GetWriter()->Put({.Component = FacadeComponent, .Label = FlexibleStatsLabel}, binary).GetValueSync();
    }
    if (FlexibleStatsOutput_) {
        NYT::NodeToYsonStream(stats, FlexibleStatsOutput_, FlexibleStatsOutputFormat_);
    }
}

TMaybe<TString> TProgram::GetStatistics(bool totalOnly, THashMap<TString, TStringBuf> extraYsons) {
    if (!TypeCtx_) {
        return Nothing();
    }

    TStringStream out;
    NYson::TYsonWriter writer(&out, OutputFormat_);
    // Header
    writer.OnBeginMap();
    writer.OnKeyedItem("ExecutionStatistics");
    writer.OnBeginMap();

    // Providers
    THashSet<TStringBuf> processed;
    for (auto& datasink : TypeCtx_->DataSinks) {
        TStringStream providerOut;
        NYson::TYsonWriter providerWriter(&providerOut);
        if (datasink->CollectStatistics(providerWriter, totalOnly)) {
            writer.OnKeyedItem(datasink->GetName());
            writer.OnRaw(providerOut.Str());
            processed.insert(datasink->GetName());
        }
    }
    for (auto& datasource : TypeCtx_->DataSources) {
        if (processed.insert(datasource->GetName()).second) {
            TStringStream providerOut;
            NYson::TYsonWriter providerWriter(&providerOut);
            if (datasource->CollectStatistics(providerWriter, totalOnly)) {
                writer.OnKeyedItem(datasource->GetName());
                writer.OnRaw(providerOut.Str());
            }
        }
    }

    auto rusage = TRusage::Get();
    // System stats
    // clang-format off
    writer.OnKeyedItem("system");
    writer.OnBeginMap();
        writer.OnKeyedItem("MaxRSS");
        writer.OnBeginMap();
        writer.OnKeyedItem("max");
        writer.OnInt64Scalar(rusage.MaxRss);
        writer.OnEndMap();

    writer.OnKeyedItem("MajorPageFaults");
        writer.OnBeginMap();
        writer.OnKeyedItem("count");
        writer.OnInt64Scalar(rusage.MajorPageFaults);
        writer.OnEndMap();

    if (FallbackCounter_) {
        writer.OnKeyedItem("Fallback");
            writer.OnBeginMap();
            writer.OnKeyedItem("count");
            writer.OnInt64Scalar(FallbackCounter_);
            writer.OnEndMap();
    }

    writer.OnEndMap(); // system

    if (TypeCtx_->EvaluationStats.Count > 0) {
        WriteEvaluationStatistics(writer, TypeCtx_->EvaluationStats);
    }

    if (TypeCtx_->Modules) {
        writer.OnKeyedItem("moduleResolver");
            writer.OnBeginMap();
            TypeCtx_->Modules->WriteStatistics(writer);
            writer.OnEndMap();
    }

    // lineage
    if (TypeCtx_->LineageStats.Correct || TypeCtx_->LineageStats.CorrectStandalone) {
        writer.OnKeyedItem("Lineage");
        writer.OnBeginMap();
            if (TypeCtx_->LineageStats.Correct) {
                writer.OnKeyedItem("Correct");
                writer.OnBeginMap();
                writer.OnKeyedItem("count");
                writer.OnInt64Scalar(*TypeCtx_->LineageStats.Correct);
                writer.OnEndMap();
            }
            if (TypeCtx_->LineageStats.CorrectStandalone) {
                writer.OnKeyedItem("CorrectStandalone");
                writer.OnBeginMap();
                writer.OnKeyedItem("count");
                writer.OnInt64Scalar(*TypeCtx_->LineageStats.CorrectStandalone);
                writer.OnEndMap();
            }
            writer.OnKeyedItem("ReplaySkipped");
            writer.OnBeginMap();
            writer.OnKeyedItem("count");
            writer.OnInt64Scalar(TypeCtx_->LineageStats.ReplaySkipped);
            writer.OnEndMap();
            if (TypeCtx_->LineageStats.Size > 0) {
                writer.OnKeyedItem("Size");
                writer.OnBeginMap();
                writer.OnKeyedItem("count");
                writer.OnInt64Scalar(TypeCtx_->LineageStats.Size);
                writer.OnEndMap();
            }
            if (TypeCtx_->LineageStats.Memory > 0) {
                writer.OnKeyedItem("Memory");
                writer.OnBeginMap();
                writer.OnKeyedItem("count");
                writer.OnInt64Scalar(TypeCtx_->LineageStats.Memory);
                writer.OnEndMap();
            }
            if (TypeCtx_->LineageStats.Duration > 0) {
                writer.OnKeyedItem("DurationUs");
                writer.OnBeginMap();
                writer.OnKeyedItem("count");
                writer.OnInt64Scalar(TypeCtx_->LineageStats.Duration);
                writer.OnEndMap();
            }
            if (TypeCtx_->LineageStats.Version > 0) {
                writer.OnKeyedItem("Version");
                writer.OnBeginMap();
                writer.OnKeyedItem("count");
                writer.OnInt64Scalar(TypeCtx_->LineageStats.Version);
                writer.OnEndMap();
            }
        writer.OnEndMap();
    }

    // extra
    for (const auto& [k, extraYson] : extraYsons) {
        writer.OnKeyedItem(k);
        writer.OnRaw(extraYson);
    }

    // Footer
    writer.OnEndMap();
    writer.OnEndMap();
    // clang-format on
    return out.Str();
}

TMaybe<TString> TProgram::GetDiscoveredData() {
    if (!TypeCtx_) {
        return Nothing();
    }

    TStringStream out;
    NYson::TYsonWriter writer(&out, OutputFormat_);
    writer.OnBeginMap();
    for (auto& datasource : TypeCtx_->DataSources) {
        TStringStream providerOut;
        NYson::TYsonWriter providerWriter(&providerOut);
        if (datasource->CollectDiscoveredData(providerWriter)) {
            writer.OnKeyedItem(datasource->GetName());
            writer.OnRaw(providerOut.Str());
        }
    }
    writer.OnEndMap();
    return out.Str();
}

TMaybe<TString> TProgram::GetLineage() {
    return LineageStr_;
}

TProgram::TFutureStatus TProgram::ContinueAsync() {
    YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());
    return AsyncTransformWithFallback(true);
}

NThreading::TFuture<void> TProgram::Abort()
{
    return CloseLastSession();
}

TIssues TProgram::Issues() const {
    TIssues result;
    if (OperationAttrsIssue_) {
        result.AddIssue(*OperationAttrsIssue_);
    }
    if (ExprCtx_) {
        result.AddIssues(ExprCtx_->IssueManager.GetIssues());
    }
    CheckFatalIssues(result, IssueReportTarget_);
    return result;
}

TIssues TProgram::CompletedIssues() const {
    TIssues result;
    if (OperationAttrsIssue_) {
        result.AddIssue(*OperationAttrsIssue_);
    }
    if (ExprCtx_) {
        result.AddIssues(ExprCtx_->IssueManager.GetCompletedIssues());
    }
    CheckFatalIssues(result, IssueReportTarget_);
    return result;
}

NThreading::TFuture<void> TProgram::CleanupLastSession() {
    YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());

    TString sessionId = GetSessionId();
    if (sessionId.empty()) {
        return MakeFuture();
    }

    TVector<TDataProviderInfo> dataProviders;
    with_lock (DataProvidersLock_) {
        dataProviders = DataProviders_;
    }

    TVector<NThreading::TFuture<void>> cleanupFutures;
    cleanupFutures.reserve(dataProviders.size());
    for (const auto& dp : dataProviders) {
        if (dp.CleanupSession) {
            dp.CleanupSession(sessionId);
        }
        if (dp.CleanupSessionAsync) {
            cleanupFutures.push_back(dp.CleanupSessionAsync(sessionId));
        }
    }

    return NThreading::WaitExceptionOrAll(cleanupFutures);
}

NThreading::TFuture<void> TProgram::CloseLastSession() {
    YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());

    TVector<TDataProviderInfo> dataProviders;
    with_lock (DataProvidersLock_) {
        dataProviders = DataProviders_;
    }

    auto promise = NThreading::NewPromise<void>();

    TString sessionId;
    with_lock (SessionIdLock_) {
        // post-condition: SessionId_ will be empty
        sessionId = std::move(SessionId_);
        if (sessionId.empty()) {
            return CloseLastSessionFuture_;
        }

        CloseLastSessionFuture_ = promise.GetFuture();
    }

    TVector<NThreading::TFuture<void>> closeFutures;
    closeFutures.reserve(dataProviders.size());
    for (const auto& dp : dataProviders) {
        if (dp.CloseSession) {
            dp.CloseSession(sessionId);
        }
        if (dp.CloseSessionAsync) {
            closeFutures.push_back(dp.CloseSessionAsync(sessionId));
        }
    }

    // TODO: should be WaitAll()
    NThreading::WaitExceptionOrAll(closeFutures)
        .Subscribe([promise = std::move(promise), sessionId = std::move(sessionId)](const NThreading::TFuture<void>& f) mutable {
            try {
                f.TryRethrow();
                promise.SetValue();
            } catch (...) {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(sessionId);
                YQL_LOG(ERROR) << "CloseSession failed: " << CurrentExceptionMessage();
                promise.SetException(std::current_exception());
            }
        });

    return CloseLastSessionFuture_;
}

TString TProgram::ResultsAsString() const {
    if (!ResultProviderConfig_) {
        return "";
    }

    TStringStream resultOut;
    NYson::TYsonWriter yson(&resultOut, OutputFormat_);
    yson.OnBeginList();
    for (const auto& result : Results()) {
        yson.OnListItem();
        yson.OnRaw(result);
    }
    yson.OnEndList();
    return resultOut.Str();
}

TTypeAnnotationContextPtr TProgram::BuildTypeAnnotationContext(const TString& username) {
    auto typeAnnotationContext = MakeIntrusive<TTypeAnnotationContext>();
    typeAnnotationContext->LayersRegistryFactory = NLayers::MakeLayersRegistry;

    const auto activatedGroups = GatewaysConfig_
                                     ? NCommon::ApplyActivationGroupsInplace(*GatewaysConfig_, username, Credentials_, QContext_)
                                     : TVector<TString>{};

    typeAnnotationContext->LangVer = LangVer_;
    typeAnnotationContext->UseTypeDiffForConvertToError = true;
    typeAnnotationContext->UserDataStorage = UserDataStorage_;
    typeAnnotationContext->Credentials = Credentials_;
    typeAnnotationContext->Modules = Modules_;
    typeAnnotationContext->UrlListerManager = UrlListerManager_;
    typeAnnotationContext->UdfResolver = UdfResolver_;
    typeAnnotationContext->UdfIndex = UdfIndex_;
    typeAnnotationContext->UdfIndexPackageSet = UdfIndexPackageSet_;
    typeAnnotationContext->RandomProvider = RandomProvider_;
    typeAnnotationContext->TimeProvider = TimeProvider_;
    if (DiagnosticFormat_) {
        typeAnnotationContext->Diagnostics = true;
    }
    typeAnnotationContext->ArrowResolver = ArrowResolver_;
    typeAnnotationContext->FileStorage = FileStorage_;
    typeAnnotationContext->QContext = QContext_;
    if (QContext_.CanRead()) {
        const auto fallback = QContext_.GetReader()->Get({.Component = FacadeComponent, .Label = IsDqFallbackLabel}).GetValueSync();
        typeAnnotationContext->IsDqFallback = fallback && fallback->Value == "1";
    }
    typeAnnotationContext->HiddenMode = HiddenMode_;
    typeAnnotationContext->SqlFlags = SqlFlags_;
    typeAnnotationContext->FuzzUntypedLambda = FuzzUntypedLambda_;
    typeAnnotationContext->FuzzUniversal = FuzzUniversal_;
    typeAnnotationContext->StrictConfigValidation = StrictConfigValidation_;
    typeAnnotationContext->ProjectSettings = ProjectSettings_;
    typeAnnotationContext->AcceptedSqlProjectSettings = AcceptedSqlProjectSettings_;
    for (auto& [alias, provider] : RemoteLayersProviders_) {
        typeAnnotationContext->AddRemoteLayersProvider(alias, provider);
    }
    if (UdfIndex_ && UdfIndexPackageSet_) {
        // setup default versions at the beginning
        // could be overridden by pragma later
        UdfIndexPackageSet_->AddResourcesTo(UdfIndex_);
    }

    PlanBuilder_ = CreatePlanBuilder(*typeAnnotationContext);
    THashSet<TString> providerNames;
    TVector<TString> fullResultDataSinks;
    TVector<std::function<TString(const TString&, const TString&)>> tokenResolvers;
    for (const auto& dpi : DataProvidersInit_) {
        auto dp = dpi(
            username,
            SessionId_,
            GatewaysConfig_.Get(),
            FunctionRegistry_,
            RandomProvider_,
            typeAnnotationContext,
            ProgressWriter_,
            OperationOptions_,
            AbortHidden_,
            QContext_);
        if (HiddenMode_ != EHiddenMode::Disable && !dp.SupportsHidden) {
            continue;
        }

        providerNames.insert(dp.Names.begin(), dp.Names.end());
        with_lock (DataProvidersLock_) {
            DataProviders_.emplace_back(dp);
        }
        if (dp.Source) {
            typeAnnotationContext->AddDataSource(dp.Names, dp.Source);
        }

        if (dp.Sink) {
            typeAnnotationContext->AddDataSink(dp.Names, dp.Sink);
        }

        if (dp.TokenResolver) {
            tokenResolvers.push_back(dp.TokenResolver);
        }

        if (dp.SupportFullResultDataSink) {
            fullResultDataSinks.insert(fullResultDataSinks.end(), dp.Names.begin(), dp.Names.end());
        }
    }

    TVector<TString> resultProviderDataSources;
    if (providerNames.contains(YtProviderName)) {
        resultProviderDataSources.push_back(TString(YtProviderName));
    }

    if (providerNames.contains(KikimrProviderName)) {
        resultProviderDataSources.push_back(TString(KikimrProviderName));
    }

    if (providerNames.contains(PqProviderName)) {
        resultProviderDataSources.push_back(TString(PqProviderName));
    }

    if (providerNames.contains(DqProviderName)) {
        resultProviderDataSources.push_back(TString(DqProviderName));
    }

    if (providerNames.contains(PureProviderName)) {
        resultProviderDataSources.push_back(TString(PureProviderName));
    }

    if (!resultProviderDataSources.empty())
    {
        auto resultFormat = ResultFormat_;
        auto writerFactory = [resultFormat]() { return CreateYsonResultWriter(resultFormat); };
        ResultProviderConfig_ = MakeIntrusive<TResultProviderConfig>(*typeAnnotationContext,
                                                                     *FunctionRegistry_, ResultType_, ToString((ui32)resultFormat), writerFactory);
        ResultProviderConfig_->SupportsResultPosition = SupportsResultPosition_;
        if (VolatileResults_) {
            constexpr ui64 BytesLimitForVolatileResults = 10 * 1024 * 1024;
            ResultProviderConfig_->FillSettings.AllResultsBytesLimit = BytesLimitForVolatileResults;
            ResultProviderConfig_->FillSettings.RowsLimitPerWrite.Clear();
        }

        auto resultProvider = CreateResultProvider(ResultProviderConfig_);
        typeAnnotationContext->AddDataSink(ResultProviderName, resultProvider);
        typeAnnotationContext->AvailablePureResultDataSources = resultProviderDataSources;
    }

    if (!fullResultDataSinks.empty()) {
        typeAnnotationContext->FullResultDataSink = fullResultDataSinks.front();
    }

    {
        auto configProvider = CreateConfigProvider(
            *typeAnnotationContext,
            GatewaysConfig_.Get(),
            username,
            {},
            /*forPartialTypeCheck=*/false,
            activatedGroups);
        typeAnnotationContext->AddDataSource(ConfigProviderName, configProvider);
    }

    tokenResolvers.push_back(BuildDefaultTokenResolver(typeAnnotationContext->Credentials));
    auto tokenResolver = BuildCompositeTokenResolver(std::move(tokenResolvers));

    typeAnnotationContext->UserDataStorage->SetTokenResolver(tokenResolver);

    if (UdfIndex_) {
        typeAnnotationContext->UdfResolver = NCommon::CreateUdfResolverWithIndex(
            UdfIndex_,
            typeAnnotationContext->UdfResolver,
            FileStorage_,
            UrlPreprocessing_,
            tokenResolver);
    }

    if (QContext_) {
        typeAnnotationContext->UdfResolver = NCommon::WrapUdfResolverWithQContext(typeAnnotationContext->UdfResolver, QContext_);
    }

    if (auto* urlListerManager = typeAnnotationContext->UrlListerManager.Get()) {
        urlListerManager->SetTokenResolver(std::move(tokenResolver));
    }

    return typeAnnotationContext;
}

TFuture<void> TProgram::OpenSession(const TString& username)
{
    TVector<TFuture<void>> openFutures;
    with_lock (DataProvidersLock_) {
        for (const auto& dp : DataProviders_) {
            if (dp.OpenSession) {
                auto future = dp.OpenSession(SessionId_, username, ProgressWriter_, OperationOptions_,
                                             RandomProvider_, TimeProvider_);
                openFutures.push_back(future);
            }
        }
    }

    return WaitExceptionOrAll(openFutures);
}

void TProgram::Print(IOutputStream* exprOut, IOutputStream* planOut, bool cleanPlan) {
    TVector<TTransformStage> printTransformers;
    const auto issueCode = TIssuesIds::DEFAULT_ERROR;
    if (exprOut) {
        printTransformers.push_back(TTransformStage(
            TExprOutputTransformer::Sync(ExprRoot_, exprOut),
            "ExprOutput",
            issueCode));
    }
    if (planOut) {
        if (cleanPlan) {
            GetPlanBuilder().Clear();
        }
        printTransformers.push_back(TTransformStage(
            TPlanOutputTransformer::Sync(planOut, GetPlanBuilder(), OutputFormat_),
            "PlanOutput",
            issueCode));
    }

    auto compositeTransformer = CreateCompositeGraphTransformer(printTransformers, /*useIssueScopes=*/false);
    InstantTransform(*compositeTransformer, ExprRoot_, *ExprCtx_);
}

bool TProgram::HasActiveProcesses() {
    with_lock (DataProvidersLock_) {
        for (const auto& dp : DataProviders_) {
            if (dp.HasActiveProcesses && dp.HasActiveProcesses()) {
                return true;
            }
        }
    }

    return false;
}

bool TProgram::NeedWaitForActiveProcesses() {
    with_lock (DataProvidersLock_) {
        for (const auto& dp : DataProviders_) {
            if (dp.HasActiveProcesses && dp.HasActiveProcesses() && dp.WaitForActiveProcesses) {
                return true;
            }
        }
    }

    return false;
}

TProgram::TStatus WaitExecution(TProgramPtr program, TProgram::TFutureStatus futureStatus) {
    YQL_ENSURE(program);
    YQL_ENSURE(futureStatus.Initialized());
    futureStatus.Wait();
    HandleFutureException(futureStatus);

    TProgram::TStatus status = futureStatus.GetValue();
    while (status == TProgram::TStatus::Async) {
        auto continueFuture = program->ContinueAsync();
        continueFuture.Wait();
        HandleFutureException(continueFuture);
        status = continueFuture.GetValue();
    }

    if (status == TProgram::TStatus::Error) {
        program->Print(program->ExprStream(), program->PlanStream());
    }

    return status;
}

} // namespace NYql
