#include "yql_outproc_udf_resolver.h"
#include "yql_simple_udf_resolver.h"
#include "yql_files_box.h"

#include <yql/essentials/minikql/runtime_settings/runtime_settings_serialization.h>
#include <yql/essentials/providers/common/proto/udf_resolver.pb.h>
#include <yql/essentials/providers/common/schema/expr/yql_expr_schema.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/utils/retry.h>

#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_type_builder.h>
#include <yql/essentials/minikql/mkql_program_builder.h>
#include <yql/essentials/minikql/mkql_utils.h>

#include <library/cpp/protobuf/util/pb_io.h>

#include <util/folder/path.h>
#include <util/generic/hash.h>
#include <util/generic/scope.h>
#include <util/stream/str.h>
#include <util/string/join.h>
#include <util/string/strip.h>
#include <util/system/fs.h>
#include <util/system/shellcommand.h>
#include <util/string/split.h>

#include <regex>
#include <utility>

namespace NYql::NCommon {

using namespace NKikimr;
using namespace NKikimr::NMiniKQL;

namespace {

constexpr TStringBuf UdfResolverMountPoint = "/usr/bin/udf_resolver";

TString PreparePortoMounts(const TString& resolverPath, const THashMap<TString, TString>& extraMounts) {
    TStringBuilder builder;
    const auto addMount = [&](const TString& hostPath, TStringBuf containerPath) {
        if (!builder.empty()) {
            builder << "; ";
        }

        // porto bind mount requires symlinks to be resolved
        builder << TFsPath(hostPath).RealPath() << " " << containerPath << " ro";
    };

    addMount(resolverPath, UdfResolverMountPoint);
    for (const auto& [hostPath, containerPath] : extraMounts) {
        addMount(hostPath, containerPath);
    }

    return builder;
}

void ConfigurePortoProxy(
    const TOutProcUdfResolverOptions::TPortoConfig& portoConfig,
    const THashMap<TString, TString>& extraMounts,
    TString& commandPath,
    TList<TString>& commandArgs,
    THashMap<TString, TString>& commandEnv) {
    commandEnv["PORTO_PROXY_MOUNTS"] = PreparePortoMounts(commandPath, extraMounts);

    YQL_ENSURE(!portoConfig.Layers.empty());
    commandEnv["PORTO_PROXY_LAYERS"] = JoinSeq(" ", portoConfig.Layers);

    commandArgs.emplace_front(UdfResolverMountPoint);
    commandPath = portoConfig.ProxyBinaryPath;
}

template <typename F>
void RunResolver(
    const TOutProcUdfResolverOptions& options,
    const TVector<TString>& additionalArgs,
    IInputStream* input,
    const F& outputHandler,
    const TString& ldLibraryPath = {},
    const THashMap<TString, TString>& extraMounts = {}) {
    TString commandPath = options.ResolverPath;
    TList<TString> commandArgs;
    if (options.User) {
        commandArgs.insert(commandArgs.end(), {"-U", *options.User});
    }
    if (options.Group) {
        commandArgs.insert(commandArgs.end(), {"-G", *options.Group});
    }
    if (options.FilterSysCalls) {
        commandArgs.push_back("-F");
    }
    commandArgs.insert(commandArgs.end(), additionalArgs.begin(), additionalArgs.end());

    TShellCommandOptions shellOptions;
    shellOptions
        .SetUseShell(false)
        .SetDetachSession(true)
        .SetInputStream(input) // input can be nullptr
        .SetFuncAfterFork([]() {
#ifdef _unix_
            signal(SIGUSR1, SIG_IGN);
#endif
        });

    if (ldLibraryPath) {
        YQL_LOG(DEBUG) << "Using LD_LIBRARY_PATH = " << ldLibraryPath << " for Udf resolver";
        shellOptions.Environment["LD_LIBRARY_PATH"] = ldLibraryPath;
    }

    if (options.PortoConfig) {
        ConfigurePortoProxy(*options.PortoConfig, extraMounts, commandPath, commandArgs, shellOptions.Environment);
    }

    TShellCommand shell(commandPath, commandArgs, shellOptions);
    auto status = shell.Run().GetStatus();
    auto exitCode = shell.GetExitCode();
    TStringBuilder formattedExitcode;
    formattedExitcode << "Exit code: ";
    if (exitCode) {
        formattedExitcode << *exitCode;
    } else {
        formattedExitcode << "(empty)";
    }

    switch (status) {
        case TShellCommand::SHELL_INTERNAL_ERROR:
            ythrow yexception() << "Udf resolver internal error: "
                                << shell.GetInternalError();
        case TShellCommand::SHELL_ERROR:
            ythrow yexception() << "Udf resolver shell error. " << formattedExitcode
                                << " StdErr: " << StripString(shell.GetError());
        case TShellCommand::SHELL_FINISHED:
            break;
        default:
            ythrow yexception() << "Unexpected udf resolver state: "
                                << int(shell.GetStatus());
    }

    if (shell.GetError()) {
        YQL_LOG(INFO) << "UdfResolver stderr: " << shell.GetError();
    }

    outputHandler(shell.GetOutput());
}

template <typename F>
void RunResolver(
    const TOutProcUdfResolverOptions& options,
    const TVector<TString>& additionalArgs,
    const TResolve& request,
    const F& outputHandler,
    const TString& ldLibraryPath = {},
    const THashMap<TString, TString>& extraMounts = {}) {
    TStringStream input;
    YQL_ENSURE(request.SerializeToArcadiaStream(&input), "Cannot serialize TResolve proto message");
    RunResolver(options, additionalArgs, &input, outputHandler, ldLibraryPath, extraMounts);
}

TString ExtractSharedObjectNameFromErrorMessage(const char* message) {
    if (!message) {
        return "";
    }

    // Examples:
    // util/system/dynlib.cpp:56: libcuda.so.1: cannot open shared object file: No such file or directory
    // (or)
    // Importing layer some-udf-layer.tar.zst as SOME_LAYER
    // util/system/dynlib.cpp:56: libcuda.so.1: cannot open shared object file: No such file or directory
    // Container exit code: 1
    static std::regex Re(".*: (.+): cannot open shared object file: No such file or directory");
    std::cmatch match;
    if (!std::regex_search(message, match, Re)) {
        return "";
    }

    return TString(match[1].str());
}
} // namespace

class TOutProcUdfResolver: public IUdfResolver {
public:
    TOutProcUdfResolver(const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry,
                        TFileStoragePtr fileStorage, TOutProcUdfResolverOptions options,
                        const TMap<TString, TString>& path2md5)
        : FunctionRegistry_(functionRegistry)
        , TypeInfoHelper_(new TTypeInfoHelper)
        , FileStorage_(std::move(fileStorage))
        , Options_(std::move(options))
        , Path2Md5_(path2md5)
    {
        YQL_ENSURE(!Options_.PortoConfig || (!Options_.User && !Options_.Group),
                   "user/group settings cannot be combined with Porto configuration");
    }

    TMaybe<TFilePathWithMd5> GetSystemModulePath(const TStringBuf& moduleName) const override {
        auto path = FunctionRegistry_->FindUdfPath(moduleName);
        if (!path) {
            return Nothing();
        }

        const TString md5 = Path2Md5_.Value(*path, "");
        return MakeMaybe<TFilePathWithMd5>(*path, md5);
    }

    bool ContainsModule(const TStringBuf& moduleName) const override {
        return FunctionRegistry_->IsLoadedUdfModule(moduleName);
    }

    bool LoadMetadata(const TVector<TImport*>& imports, const TVector<TFunction*>& functions,
                      TExprContext& ctx, NUdf::ELogLevel logLevel, THoldingFileStorage& storage,
                      const NUdf::ISecureParamsProvider* secureParamsProvider) const override {
        THashSet<TString> requiredLoadedModules;
        THashSet<TString> requiredExternalModules;
        TVector<TFunction*> loadedFunctions;
        TVector<TFunction*> externalFunctions;

        bool hasErrors = false;
        for (auto udf : functions) {
            TStringBuf moduleName;
            TStringBuf funcName;
            if (!SplitUdfName(udf->Name, moduleName, funcName) || moduleName.empty() || funcName.empty()) {
                ctx.AddError(TIssue(udf->Pos, TStringBuilder() << "Incorrect format of function name: " << udf->Name));
                hasErrors = true;
            } else {
                if (FunctionRegistry_->IsLoadedUdfModule(moduleName)) {
                    requiredLoadedModules.insert(TString(moduleName));
                    loadedFunctions.push_back(udf);
                } else {
                    requiredExternalModules.insert(TString(moduleName));
                    externalFunctions.push_back(udf);
                }
            }
        }

        TResolve request;
        request.SetRuntimeLogLevel(static_cast<ui32>(logLevel));
        TVector<TImport*> usedImports;
        THolder<TFilesBox> filesBox = CreateFilesBoxOverFileStorageTemp();

        THashMap<TString, TImport*> path2LoadedImport;
        for (auto import : imports) {
            if (import->Modules) {
                bool needLibrary = false;
                for (auto& m : *import->Modules) {
                    if (requiredLoadedModules.contains(m)) {
                        if (import->Block->Type == EUserDataType::PATH) {
                            path2LoadedImport[import->Block->Data] = import;
                        }
                    }

                    if (requiredExternalModules.contains(m)) {
                        needLibrary = true;
                        break;
                    }
                }

                if (!needLibrary) {
                    continue;
                }
            } else {
                import->Modules.ConstructInPlace();
            }

            try {
                LoadImport(storage, *filesBox, *import, request);
                usedImports.push_back(import);
            } catch (const std::exception& e) {
                ctx.AddError(ExceptionToIssue(e));
                hasErrors = true;
            }
        }

        for (auto& module : requiredExternalModules) {
            if (auto path = FunctionRegistry_->FindUdfPath(module)) {
                auto importRequest = request.AddImports();
                const TString hiddenPath = filesBox->MakeLinkFrom(*path);
                importRequest->SetFileAlias(hiddenPath);
                importRequest->SetPath(hiddenPath);
                importRequest->SetSystem(true);
            }
        }

        for (auto udf : externalFunctions) {
            auto udfRequest = request.AddUdfs();
            udfRequest->SetName(udf->Name);
            udfRequest->SetTypeConfig(udf->TypeConfig);
            if (udf->UserType) {
                udfRequest->SetUserType(WriteTypeToYson(udf->UserType));
            }

            udfRequest->SetLangVer(udf->LangVer);
            *udfRequest->MutableRuntimeSettings() = SerializeRuntimeSettingsToProto(*udf->RuntimeSettings);
        }

        TResolveResult response;
        try {
            response = RunResolverAndParseResult(request, {}, *filesBox);
            filesBox->Destroy();
        } catch (const std::exception& e) {
            ctx.AddError(ExceptionToIssue(e));
            return false;
        }

        // extract regardless of hasErrors value
        hasErrors = !ExtractMetadata(response, usedImports, externalFunctions, ctx) || hasErrors;
        hasErrors = !LoadFunctionsMetadata(loadedFunctions, *FunctionRegistry_, TypeInfoHelper_, ctx, logLevel, secureParamsProvider) || hasErrors;

        if (!hasErrors) {
            for (auto& m : FunctionRegistry_->GetAllModuleNames()) {
                auto path = *FunctionRegistry_->FindUdfPath(m);
                if (auto import = path2LoadedImport.FindPtr(path)) {
                    (*import)->Modules->push_back(m);
                }
            }
        }

        return !hasErrors;
    }

    TResolveResult LoadRichMetadata(const TVector<TImport>& imports, NUdf::ELogLevel logLevel, THoldingFileStorage& storage) const override {
        TResolve request;
        request.SetRuntimeLogLevel(static_cast<ui32>(logLevel));
        THolder<TFilesBox> filesBox = CreateFilesBoxOverFileStorageTemp();
        Y_DEFER {
            filesBox->Destroy();
        };

        for (auto import : imports) {
            LoadImport(storage, *filesBox, import, request);
        }

        return RunResolverAndParseResult(request, {"--discover-proto"}, *filesBox);
    }

private:
    THolder<TFilesBox> CreateFilesBoxOverFileStorageTemp() const {
        return CreateFilesBox(FileStorage_->GetTemp());
    }

    void LoadImport(THoldingFileStorage& holdingFileStorage, TFilesBox& filesBox, const TImport& import, TResolve& request) const {
        const TString path = (import.Block->Type == EUserDataType::PATH) ? import.Block->Data : holdingFileStorage.FreezeFile(*import.Block)->GetPath().GetPath();

        const TString hiddenPath = filesBox.MakeLinkFrom(path);
        auto importRequest = request.AddImports();
        importRequest->SetFileAlias(import.FileAlias);
        importRequest->SetPath(hiddenPath);
        importRequest->SetCustomUdfPrefix(import.Block->CustomUdfPrefix);
    }

    TResolveResult RunResolverAndParseResult(const TResolve& request, const TVector<TString>& additionalArgs, TFilesBox& filesBox) const {
        TString ldLibraryPath;
        TSet<TString> stubbedLibraries;
        return WithRetry<yexception>(10, [&]() {
            THashMap<TString, TString> extraMounts;
            if (Options_.PortoConfig) {
                // Mount all UDF stuff to container, accessible at the same paths
                for (const auto& link : filesBox.GetLinks()) {
                    extraMounts.emplace(link, link);
                }
            }
            TResolveResult response;
            RunResolver(Options_, additionalArgs, request, [&](const TString& output) {
                YQL_ENSURE(response.ParseFromString(output), "Cannot deserialize TResolveResult proto message");
            }, ldLibraryPath, extraMounts);
            return response; }, [&](const yexception& e, int, int) {
            TStringStream stream;
            SerializeToTextFormat(request, stream);
            YQL_LOG(DEBUG) << "Exception from UdfResolver: " << e.what() << " for request " << stream.Str();
            if (!Options_.UdfDependencyStubPath) {
                YQL_LOG(DEBUG) << "UdfDependencyStubPath is not specified, unable to recover error " << e.what();
                throw e;
            }

            TString sharedLibrary = ExtractSharedObjectNameFromErrorMessage(e.what());
            if (!sharedLibrary) {
                throw e;
            }

            YQL_LOG(DEBUG) << "UdfResolver needs shared library " << sharedLibrary;
            if (!stubbedLibraries.emplace(sharedLibrary).second) {
                // already tried, giving up
                YQL_LOG(ERROR) << "Unable to load shared library " << sharedLibrary << " even after using dependency stub";
                throw e;
            }

            YQL_LOG(DEBUG) << "Using dependency stub for shared library " << sharedLibrary;
            PutSharedLibraryStub(sharedLibrary, filesBox);
            ldLibraryPath = filesBox.GetDir(); });
    }

    void PutSharedLibraryStub(const TString& sharedLibrary, TFilesBox& filesBox) const {
        YQL_ENSURE(Options_.UdfDependencyStubPath);
        filesBox.MakeLinkFrom(*Options_.UdfDependencyStubPath, sharedLibrary);
    }

    static bool ExtractMetadata(const TResolveResult& response, const TVector<TImport*>& usedImports, const TVector<TFunction*>& functions, TExprContext& ctx) {
        bool hasErrors = false;
        YQL_ENSURE(response.UdfsSize() == functions.size(), "Number of returned udf signatures doesn't match original one");
        YQL_ENSURE(response.ImportsSize() >= usedImports.size(), "Number of returned udf modules is too low");

        for (size_t i = 0; i < usedImports.size(); ++i) {
            const TImportResult& importRes = response.GetImports(i);

            TImport* import = usedImports[i];
            if (importRes.HasError()) {
                ctx.AddError(TIssue(import ? import->Pos : TPosition(), importRes.GetError()));
                hasErrors = true;
            } else {
                import->Modules.ConstructInPlace();
                for (auto& module : importRes.GetModules()) {
                    import->Modules->push_back(module);
                }
            }
        }

        for (size_t i = 0; i < response.UdfsSize(); ++i) {
            TFunction* udf = functions[i];
            const TFunctionResult& udfRes = response.GetUdfs(i);
            if (udfRes.HasError()) {
                ctx.AddError(TIssue(udf->Pos, udfRes.GetError()));
                hasErrors = true;
            } else {
                udf->NormalizedName = udf->Name;
                udf->CallableType = ParseTypeFromYson(TStringBuf{udfRes.GetCallableType()}, ctx, udf->Pos);
                if (!udf->CallableType) {
                    hasErrors = true;
                    continue;
                }
                if (udfRes.HasNormalizedUserType()) {
                    udf->NormalizedUserType = ParseTypeFromYson(TStringBuf{udfRes.GetNormalizedUserType()}, ctx, udf->Pos);
                    if (!udf->NormalizedUserType) {
                        hasErrors = true;
                        continue;
                    }
                }
                if (udfRes.HasRunConfigType()) {
                    udf->RunConfigType = ParseTypeFromYson(TStringBuf{udfRes.GetRunConfigType()}, ctx, udf->Pos);
                    if (!udf->RunConfigType) {
                        hasErrors = true;
                        continue;
                    }
                }
                udf->SupportsBlocks = udfRes.GetSupportsBlocks();
                udf->IsStrict = udfRes.GetIsStrict();
                udf->MinLangVer = udfRes.GetMinLangVer();
                udf->MaxLangVer = udfRes.GetMaxLangVer();
                for (const auto& m : udfRes.GetMessages()) {
                    udf->Messages.push_back(m);
                }
            }
        }

        return !hasErrors;
    }

    const NKikimr::NMiniKQL::IFunctionRegistry* FunctionRegistry_;
    NUdf::ITypeInfoHelper::TPtr TypeInfoHelper_;
    TFileStoragePtr FileStorage_;
    const TOutProcUdfResolverOptions Options_;
    const TMap<TString, TString> Path2Md5_;
};

void LoadSystemModulePaths(
    const TOutProcUdfResolverOptions& options,
    const TString& dir,
    TUdfModulePathsMap* paths)
{
    RunResolver(options, {"--list", dir}, /*input=*/nullptr, [&](const TString& output) {
        // output format is:
        // {{module_name}}\t{{module_path}}\n

        for (const auto& it : StringSplitter(output).Split('\n')) {
            TStringBuf moduleName;
            TStringBuf modulePath;
            const TStringBuf& line = it.Token();
            if (!line.empty()) {
                line.Split('\t', moduleName, modulePath);
                paths->emplace(moduleName, modulePath);
            }
        }
    }, /*ldLibraryPath=*/{}, /*extraMounts=*/{{dir, dir}});
}

IUdfResolver::TPtr CreateOutProcUdfResolver(
    const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry,
    const TFileStoragePtr& fileStorage,
    TOutProcUdfResolverOptions options,
    const TMap<TString, TString>& path2md5) {
    return new TOutProcUdfResolver(functionRegistry, fileStorage, std::move(options), path2md5);
}

} // namespace NYql::NCommon
