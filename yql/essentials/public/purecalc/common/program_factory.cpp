#include "program_factory.h"
#include "logger_init.h"
#include "names.h"
#include "worker_factory.h"

#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/public/udf/udf_static_registry.h>

using namespace NYql;
using namespace NYql::NPureCalc;

namespace {
TVector<NUserData::TUserData> ResolveResources(const TVector<NUserData::TUserData>& userData, const THashMap<TString, TString>& resources) {
    auto result = userData;
    for (auto& item : result) {
        if (item.Disposition != NUserData::EDisposition::RESOURCE && item.Disposition != NUserData::EDisposition::RESOURCE_FILE) {
            continue;
        }
        if (const auto* content = resources.FindPtr(item.Content)) {
            if (item.Disposition == NUserData::EDisposition::RESOURCE) {
                item.Name = item.Content;
            }
            item.Content = *content;
            item.Disposition = NUserData::EDisposition::INLINE;
        }
    }
    return result;
}
} // namespace

TProgramFactory::TProgramFactory(const TProgramFactoryOptions& options)
    : TProgramFactory(options, NYql::NUdf::GetStaticUdfLibraryList())
{
}

TProgramFactory::TProgramFactory(const TProgramFactoryOptions& options, TArrayRef<const NYql::NUdf::TYqlUdfStaticLibrary* const> staticLibraries,
                                 const THashMap<TString, TString>& resources)
    : Options_(options)
    , ExprOutputStream_(Options_.ExprOutputStream)
    , CountersProvider_(nullptr)
{
    EnsureLoggingInitialized();

    if (!TryFromString(Options_.BlockEngineSettings, BlockEngineMode_)) {
        ythrow TCompileError("", "") << "Unknown BlockEngineSettings value: expected "
                                     << GetEnumAllNames<EBlockEngineMode>()
                                     << ", but got: "
                                     << Options_.BlockEngineSettings;
    }

    NUserData::TUserData::UserDataToLibraries(Options_.UserData, Modules_);

    UserData_ = GetYqlModuleResolver(ExprContext_, ModuleResolver_, ResolveResources(Options_.UserData, resources), {}, {}, /*optimizeLibraries=*/false);

    if (!ModuleResolver_) {
        auto issues = ExprContext_.IssueManager.GetIssues();
        CheckFatalIssues(issues, options.IssueReportTarget);
        ythrow TCompileError("", issues.ToString()) << "failed to compile modules";
    }

    TVector<TString> UDFsPaths;
    for (const auto& item : Options_.UserData) {
        if (
            item.Type == NUserData::EType::UDF &&
            item.Disposition == NUserData::EDisposition::FILESYSTEM) {
            UDFsPaths.push_back(item.Content);
        }
    }

    if (!Options_.UdfsDir.empty()) {
        NKikimr::NMiniKQL::FindUdfsInDir(Options_.UdfsDir, &UDFsPaths);
    }

    FuncRegistry_ = NKikimr::NMiniKQL::CreateFunctionRegistry(
                        &NYql::NBacktrace::KikimrBackTrace, NKikimr::NMiniKQL::CreateBuiltinRegistry(), /*allowUdfPatch=*/false, UDFsPaths)
                        ->Clone();

    NKikimr::NMiniKQL::FillStaticModules(*FuncRegistry_, staticLibraries);
}

TProgramFactory::~TProgramFactory() = default;

void TProgramFactory::AddUdfModule(
    const TStringBuf& moduleName,
    NKikimr::NUdf::TUniquePtr<NKikimr::NUdf::IUdfModule>&& module) {
    FuncRegistry_->AddModule(
        TString::Join(PurecalcUdfModulePrefix, moduleName), moduleName, std::move(module));
}

void TProgramFactory::SetCountersProvider(NKikimr::NUdf::ICountersProvider* provider) {
    CountersProvider_ = provider;
}

IPullStreamWorkerFactoryPtr TProgramFactory::MakePullStreamWorkerFactory(
    const TInputSpecBase& inputSpec,
    const TOutputSpecBase& outputSpec,
    TString query,
    ETranslationMode mode,
    ui16 syntaxVersion) {
    return std::make_shared<TPullStreamWorkerFactory>(TWorkerFactoryOptions(
        TIntrusivePtr<TProgramFactory>(this),
        inputSpec,
        outputSpec,
        query,
        FuncRegistry_,
        ModuleResolver_,
        UserData_,
        Modules_,
        Options_.LLVMSettings,
        BlockEngineMode_,
        ExprOutputStream_,
        CountersProvider_,
        mode,
        syntaxVersion,
        Options_.LangVer,
        Options_.NativeYtTypeFlags,
        Options_.DeterministicTimeProviderSeed,
        Options_.UseSystemColumns,
        Options_.UseWorkerPool,
        Options_.InternalSettings,
        Options_.IssueReportTarget,
        Options_.RemoveUnsupportedPragmas));
}

IPullListWorkerFactoryPtr TProgramFactory::MakePullListWorkerFactory(
    const TInputSpecBase& inputSpec,
    const TOutputSpecBase& outputSpec,
    TString query,
    ETranslationMode mode,
    ui16 syntaxVersion) {
    return std::make_shared<TPullListWorkerFactory>(TWorkerFactoryOptions(
        TIntrusivePtr<TProgramFactory>(this),
        inputSpec,
        outputSpec,
        query,
        FuncRegistry_,
        ModuleResolver_,
        UserData_,
        Modules_,
        Options_.LLVMSettings,
        BlockEngineMode_,
        ExprOutputStream_,
        CountersProvider_,
        mode,
        syntaxVersion,
        Options_.LangVer,
        Options_.NativeYtTypeFlags,
        Options_.DeterministicTimeProviderSeed,
        Options_.UseSystemColumns,
        Options_.UseWorkerPool,
        Options_.InternalSettings,
        Options_.IssueReportTarget,
        Options_.RemoveUnsupportedPragmas));
}

IPushStreamWorkerFactoryPtr TProgramFactory::MakePushStreamWorkerFactory(
    const TInputSpecBase& inputSpec,
    const TOutputSpecBase& outputSpec,
    TString query,
    ETranslationMode mode,
    ui16 syntaxVersion) {
    if (inputSpec.GetSchemas().size() > 1) {
        ythrow yexception() << "push stream mode doesn't support several inputs";
    }

    return std::make_shared<TPushStreamWorkerFactory>(TWorkerFactoryOptions(
        TIntrusivePtr<TProgramFactory>(this),
        inputSpec,
        outputSpec,
        query,
        FuncRegistry_,
        ModuleResolver_,
        UserData_,
        Modules_,
        Options_.LLVMSettings,
        BlockEngineMode_,
        ExprOutputStream_,
        CountersProvider_,
        mode,
        syntaxVersion,
        Options_.LangVer,
        Options_.NativeYtTypeFlags,
        Options_.DeterministicTimeProviderSeed,
        Options_.UseSystemColumns,
        Options_.UseWorkerPool,
        Options_.InternalSettings,
        Options_.IssueReportTarget,
        Options_.RemoveUnsupportedPragmas));
}
