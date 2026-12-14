#include "mkql_function_registry.h"
#include "mkql_utils.h"
#include "mkql_type_builder.h"
#include <yql/essentials/public/udf/udf_static_registry.h>

#include <util/folder/iterator.h>
#include <util/folder/dirut.h>
#include <util/folder/path.h>
#include <util/system/dynlib.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/string/split.h>

#include <utility>

namespace {

using namespace NKikimr;
using namespace NMiniKQL;

const char MODULE_NAME_DELIMITER = '.';
TStaticUdfLibrariesGetter StaticUdfLibrariesGetter = nullptr;
const char* RegisterFuncName = "Register";
const char* AbiVersionFuncName = "AbiVersion";
#if defined(_win_) || defined(_darwin_)
const char* BindSymbolsFuncName = "BindSymbols";
#endif
const char* SetBackTraceCallbackName = "SetBackTraceCallback";
const char* GetUnwindFrameCallbackName = "GetUnwindFrameCallback";

//////////////////////////////////////////////////////////////////////////////
// TMutableFunctionRegistry
//////////////////////////////////////////////////////////////////////////////
class TMutableFunctionRegistry: public IMutableFunctionRegistry {
    struct TUdfModule {
        TString LibraryPath;
        std::shared_ptr<NUdf::IUdfModule> Impl;
    };

    using TUdfModulesMap = THashMap<TString, TUdfModule>;

    struct TUdfLibrary: public TThrRefBase {
        ui32 AbiVersion = 0;
        NUdf::TUnwindFrameCallback UnwindFrameCallback = nullptr;
        TDynamicLibrary Lib;
        TUdfLibrary() = default;
    };
    using TUdfLibraryPtr = TIntrusivePtr<TUdfLibrary>;

    class TUdfModuleLoader: public NUdf::IRegistrator {
    public:
        TUdfModuleLoader(
            TUdfModulesMap& modulesMap,
            THashSet<TString>* newModules,
            TString libraryPath,
            const TUdfModuleRemappings& remappings,
            ui32 abiVersion,
            TString customUdfPrefix = {})
            : ModulesMap_(modulesMap)
            , NewModules_(newModules)
            , LibraryPath_(std::move(libraryPath))
            , Remappings_(remappings)
            , AbiVersion_(NUdf::AbiVersionToStr(abiVersion))
            , CustomUdfPrefix_(std::move(customUdfPrefix))
        {
        }

        void AddModule(
            const NUdf::TStringRef& name,
            NUdf::TUniquePtr<NUdf::IUdfModule> module) override {
            Y_DEBUG_ABORT_UNLESS(module, "Module is empty");

            if (!HasError()) {
                TUdfModule m;
                m.LibraryPath = LibraryPath_;
                m.Impl.reset(module.Release());

                auto it = Remappings_.find(name);
                const TString& newName = CustomUdfPrefix_ + ((it == Remappings_.end())
                                                                 ? TString(name)
                                                                 : it->second);

                auto i = ModulesMap_.insert({newName, std::move(m)});
                if (!i.second) {
                    TUdfModule* oldModule = ModulesMap_.FindPtr(newName);
                    Y_DEBUG_ABORT_UNLESS(oldModule != nullptr);
                    Error_ = (TStringBuilder()
                              << "UDF module duplication: name " << TStringBuf(name)
                              << ", already loaded from " << oldModule->LibraryPath
                              << ", trying to load from " << LibraryPath_);
                } else if (NewModules_) {
                    NewModules_->insert(newName);
                }
            }
        }

        const TString& GetError() const {
            return Error_;
        }
        bool HasError() const {
            return !Error_.empty();
        }

    private:
        TUdfModulesMap& ModulesMap_;
        THashSet<TString>* NewModules_;
        const TString LibraryPath_;
        const TUdfModuleRemappings& Remappings_;
        const TString AbiVersion_;
        TString Error_;
        const TString CustomUdfPrefix_;
    };

public:
    explicit TMutableFunctionRegistry(IBuiltinFunctionRegistry::TPtr builtins)
        : Builtins_(std::move(builtins))
    {
    }

    TMutableFunctionRegistry(const TMutableFunctionRegistry& rhs)
        : IMutableFunctionRegistry(rhs)
        , Builtins_(rhs.Builtins_)
        , LoadedLibraries_(rhs.LoadedLibraries_)
        , UdfModules_(rhs.UdfModules_)
    {
    }

    ~TMutableFunctionRegistry() override = default;

    void AllowUdfPatch() override {
    }

    void LoadUdfs(
        const TString& libraryPath,
        const TUdfModuleRemappings& remmapings,
        ui32 flags = 0,
        const TString& customUdfPrefix = {},
        THashSet<TString>* modules = nullptr) override {
        TUdfLibraryPtr lib;

        auto libIt = LoadedLibraries_.find(libraryPath);
        if (libIt == LoadedLibraries_.end()) {
            lib = MakeIntrusive<TUdfLibrary>();
#ifdef _win32_
            ui32 loadFlags = 0;
#else
            ui32 loadFlags = RTLD_GLOBAL | ((flags & NUdf::IRegistrator::TFlags::TypesOnly) ? RTLD_LAZY : RTLD_NOW);
#endif
            TPathSplit absPathSplit(libraryPath);
            TString absPath = libraryPath;
            if (!absPathSplit.IsAbsolute) {
                absPath = JoinPaths(TFsPath::Cwd().PathSplit(), absPathSplit);
            }

            lib->Lib.Open(absPath.data(), loadFlags);
            lib->Lib.SetUnloadable(false);

            // (1) check ABI version
            auto abiVersionFunc = reinterpret_cast<NUdf::TAbiVersionFunctionPtr>(
                lib->Lib.SymOptional(AbiVersionFuncName));
            if (!abiVersionFunc) {
                return;
            }

            ui32 version = abiVersionFunc();
            Y_ENSURE(NUdf::IsAbiCompatible(version) && version >= NUdf::MakeAbiVersion(2, 8, 0),
                     "Non compatible ABI version of UDF library " << libraryPath
                                                                  << ", expected up to " << NUdf::AbiVersionToStr(NUdf::CurrentCompatibilityAbiVersion() * 100)
                                                                  << ", got " << NUdf::AbiVersionToStr(version)
                                                                  << "; try to re-compile library using "
                                                                  << "YQL_ABI_VERSION(" << UDF_ABI_VERSION_MAJOR
                                                                  << " " << UDF_ABI_VERSION_MINOR << " 0) macro in ya.make");
            lib->AbiVersion = version;

            if (const auto getCallback = reinterpret_cast<NUdf::TGetUnwindFrameCallbackPtr>(
                    lib->Lib.SymOptional(GetUnwindFrameCallbackName))) {
                lib->UnwindFrameCallback = getCallback();
            }

#if defined(_win_) || defined(_darwin_)
            auto bindSymbolsFunc = reinterpret_cast<NUdf::TBindSymbolsFunctionPtr>(lib->Lib.Sym(BindSymbolsFuncName));
            bindSymbolsFunc(NUdf::GetStaticSymbols());
#endif

            if (BackTraceCallback_) {
                auto setter = reinterpret_cast<NUdf::TSetBackTraceCallbackPtr>(lib->Lib.SymOptional(SetBackTraceCallbackName));
                if (setter) {
                    setter(BackTraceCallback_);
                }
            }

            libIt = LoadedLibraries_.insert({libraryPath, lib}).first;
        } else {
            lib = libIt->second;
        }

        // (2) ensure that Register() func is present
        auto registerFunc = reinterpret_cast<NUdf::TRegisterFunctionPtr>(
            lib->Lib.Sym(RegisterFuncName));

        // (3) do load
        THashSet<TString> newModules;
        TUdfModuleLoader loader(
            UdfModules_,
            &newModules,
            libraryPath,
            remmapings,
            lib->AbiVersion, customUdfPrefix);
        registerFunc(loader, flags);
        Y_ENSURE(!loader.HasError(), loader.GetError());

        if (modules) {
            *modules = std::move(newModules);
        }
    }

    void AddModule(
        const TStringBuf& libraryPath,
        const TStringBuf& moduleName,
        NUdf::TUniquePtr<NUdf::IUdfModule> module) override {
        TString libraryPathStr(libraryPath);
        auto inserted = LoadedLibraries_.insert({libraryPathStr, nullptr});
        if (!inserted.second) {
            return;
        }

        TUdfModuleRemappings remappings;
        TUdfModuleLoader loader(
            UdfModules_, /*newModules=*/nullptr, libraryPathStr,
            remappings, NUdf::CurrentAbiVersion());
        loader.AddModule(moduleName, std::move(module));

        Y_ENSURE(!loader.HasError(), loader.GetError());
    }

    void SetSystemModulePaths(const TUdfModulePathsMap& paths) override {
        SystemModulePaths_ = paths;
    }

    const IBuiltinFunctionRegistry::TPtr& GetBuiltins() const override {
        return Builtins_;
    }

    TVector<NUdf::TUnwindFrameCallback> GetUnwindFrameCallbacks() const override {
        TVector<NUdf::TUnwindFrameCallback> callbacks;
        for (const auto& [path, library] : LoadedLibraries_) {
            if (library && library->UnwindFrameCallback) {
                callbacks.push_back(library->UnwindFrameCallback);
            }
        }
        return callbacks;
    }

    TStatus FindFunctionTypeInfo(
        NYql::TLangVersion langver,
        const NYql::TRuntimeSettings& runtimeSettings,
        const TTypeEnvironment& env,
        NUdf::ITypeInfoHelper::TPtr typeInfoHelper,
        NUdf::ICountersProvider* countersProvider,
        const TStringBuf& name,
        TType* userType,
        const TStringBuf& typeConfig,
        ui32 flags,
        const NUdf::TSourcePosition& pos,
        const NUdf::ISecureParamsProvider* secureParamsProvider,
        const NUdf::ILogProvider* logProvider,
        TFunctionTypeInfo* funcInfo) const override {
        TStringBuf moduleName;
        TStringBuf funcName;
        if (name.TrySplit(MODULE_NAME_DELIMITER, moduleName, funcName)) {
            auto it = UdfModules_.find(moduleName);
            if (it != UdfModules_.end()) {
                TFunctionTypeInfoBuilder typeInfoBuilder(langver, runtimeSettings, env, typeInfoHelper, moduleName,
                                                         (flags & NUdf::IUdfModule::TFlags::TypesOnly) ? nullptr : countersProvider, pos,
                                                         secureParamsProvider, logProvider);
                const auto& module = *it->second.Impl;
                module.BuildFunctionTypeInfo(
                    funcName, userType, typeConfig, flags, typeInfoBuilder);

                if (typeInfoBuilder.HasError()) {
                    return TStatus::Error()
                           << "Module: " << moduleName
                           << ", function: " << funcName
                           << ", error: " << typeInfoBuilder.GetError();
                }

                try {
                    typeInfoBuilder.Build(funcInfo);
                } catch (yexception& e) {
                    return TStatus::Error()
                           << "Module: " << moduleName
                           << ", function: " << funcName
                           << ", error: " << e.what();
                }

                if ((flags & NUdf::IRegistrator::TFlags::TypesOnly) &&
                    !funcInfo->FunctionType)
                {
                    return TStatus::Error()
                           << "Module: " << moduleName
                           << ", function: " << funcName
                           << ", function not found";
                }

                if (funcInfo->ModuleIRUniqID) {
                    funcInfo->ModuleIRUniqID.prepend(moduleName);
                }

                return TStatus::Ok();
            }

            return TStatus::Error()
                   << "Module " << moduleName << " is not registered";
        }

        return TStatus::Error()
               << "Function name must be in <module>.<func_name> scheme. "
               << "But get " << name;
    }

    TMaybe<TString> FindUdfPath(const TStringBuf& moduleName) const override {
        if (const TUdfModule* udf = UdfModules_.FindPtr(moduleName)) {
            return udf->LibraryPath;
        }

        if (const TString* path = SystemModulePaths_.FindPtr(moduleName)) {
            return *path;
        }

        return Nothing();
    }

    bool IsLoadedUdfModule(const TStringBuf& moduleName) const override {
        return UdfModules_.contains(moduleName);
    }

    THashSet<TString> GetAllModuleNames() const override {
        THashSet<TString> names;
        names.reserve(UdfModules_.size());
        for (const auto& module : UdfModules_) {
            names.insert(module.first);
        }
        return names;
    }

    TFunctionsMap GetModuleFunctions(const TStringBuf& moduleName) const override {
        struct TFunctionNamesSink: public NUdf::IFunctionNamesSink {
            TFunctionsMap Functions;
            class TFuncDescriptor: public NUdf::IFunctionDescriptor {
            public:
                explicit TFuncDescriptor(TFunctionProperties& properties)
                    : Properties_(properties)
                {
                }

            private:
                void SetTypeAwareness() final {
                    Properties_.IsTypeAwareness = true;
                }

                void SetPolyArgs(const NUdf::TStringRef& config) final {
                    Properties_.PolyArgs = config;
                }

                TFunctionProperties& Properties_;
            };

            NUdf::IFunctionDescriptor::TPtr Add(const NUdf::TStringRef& name) final {
                const auto it = Functions.emplace(name, TFunctionProperties{});
                return new TFuncDescriptor(it.first->second);
            }
        } sink;

        const auto it = UdfModules_.find(moduleName);
        if (UdfModules_.cend() == it) {
            return TFunctionsMap();
        }
        it->second.Impl->GetAllFunctions(sink);
        return sink.Functions;
    }

    void PrintInfoTo(IOutputStream& out) const override {
        Builtins_->PrintInfoTo(out);
    }

    void CleanupModulesOnTerminate() const override {
        for (const auto& module : UdfModules_) {
            module.second.Impl->CleanupOnTerminate();
        }
    }

    TIntrusivePtr<IMutableFunctionRegistry> Clone() const override {
        return new TMutableFunctionRegistry(*this);
    }

    void SetBackTraceCallback(NUdf::TBackTraceCallback callback) override {
        BackTraceCallback_ = callback;
        if (callback) {
            for (const auto& library : NUdf::GetStaticUdfLibraryList()) {
                if (library->SetBackTraceCallback) {
                    library->SetBackTraceCallback(callback);
                }
            }
        }
    }

private:
    const IBuiltinFunctionRegistry::TPtr Builtins_;

    THashMap<TString, TUdfLibraryPtr> LoadedLibraries_;
    TUdfModulesMap UdfModules_;
    THolder<TMemoryUsageHolder> UdfMemoryInfo_;
    TUdfModulePathsMap SystemModulePaths_;
    NUdf::TBackTraceCallback BackTraceCallback_ = nullptr;
};

//////////////////////////////////////////////////////////////////////////////
// TBuiltinsWrapper
//////////////////////////////////////////////////////////////////////////////
class TBuiltinsWrapper: public IFunctionRegistry {
public:
    explicit TBuiltinsWrapper(IBuiltinFunctionRegistry::TPtr&& builtins)
        : Builtins_(std::move(builtins))
    {
    }

    const IBuiltinFunctionRegistry::TPtr& GetBuiltins() const override {
        return Builtins_;
    }

    void AllowUdfPatch() override {
    }

    TStatus FindFunctionTypeInfo(
        NYql::TLangVersion langver,
        const NYql::TRuntimeSettings& runtimeSettings,
        const TTypeEnvironment& env,
        NUdf::ITypeInfoHelper::TPtr typeInfoHelper,
        NUdf::ICountersProvider* countersProvider,
        const TStringBuf& name,
        TType* userType,
        const TStringBuf& typeConfig,
        ui32 flags,
        const NUdf::TSourcePosition& pos,
        const NUdf::ISecureParamsProvider* secureParamsProvider,
        const NUdf::ILogProvider* logProvider,
        TFunctionTypeInfo* funcInfo) const override {
        Y_UNUSED(langver);
        Y_UNUSED(runtimeSettings);
        Y_UNUSED(env);
        Y_UNUSED(typeInfoHelper);
        Y_UNUSED(countersProvider);
        Y_UNUSED(name);
        Y_UNUSED(userType);
        Y_UNUSED(typeConfig);
        Y_UNUSED(flags);
        Y_UNUSED(pos);
        Y_UNUSED(secureParamsProvider);
        Y_UNUSED(logProvider);
        Y_UNUSED(funcInfo);
        return TStatus::Error(TStringBuf("Unsupported access to builtins registry"));
    }

    TMaybe<TString> FindUdfPath(
        const TStringBuf& /* moduleName */) const override {
        return {};
    }

    bool IsLoadedUdfModule(const TStringBuf& /* moduleName */) const override {
        return false;
    }

    THashSet<TString> GetAllModuleNames() const override {
        return {};
    }

    TFunctionsMap GetModuleFunctions(const TStringBuf&) const override {
        return TFunctionsMap();
    }

    void PrintInfoTo(IOutputStream& out) const override {
        Builtins_->PrintInfoTo(out);
    }

    void CleanupModulesOnTerminate() const override {
    }

    TIntrusivePtr<IMutableFunctionRegistry> Clone() const override {
        return new TMutableFunctionRegistry(Builtins_);
    }

private:
    const IBuiltinFunctionRegistry::TPtr Builtins_;
};

class TStaticModuleLoader final: public NUdf::IRegistrator {
public:
    TStaticModuleLoader(IMutableFunctionRegistry& registry, bool skipLoaded)
        : Registry_(registry)
        , SkipLoaded_(skipLoaded)
    {
    }

    void AddModule(const NUdf::TStringRef& name, NUdf::TUniquePtr<NUdf::IUdfModule> module) override {
        if (!SkipLoaded_ || !Registry_.IsLoadedUdfModule(name)) {
            Registry_.AddModule(TString(StaticModulePrefix) + name, name, std::move(module));
        }
    }

private:
    IMutableFunctionRegistry& Registry_;
    const bool SkipLoaded_;
};

} // namespace

namespace NKikimr::NMiniKQL {

void FindUdfsInDir(const TString& dirPath, TVector<TString>* paths)
{
    static const TStringBuf LibPrefix = TStringBuf(MKQL_UDF_LIB_PREFIX);
    static const TStringBuf LibSuffix = TStringBuf(MKQL_UDF_LIB_SUFFIX);

    if (!dirPath.empty()) {
        std::vector<TString> dirs;
        StringSplitter(dirPath).Split(';').AddTo(&dirs);

        for (auto d : dirs) {
            TDirIterator dir(d, TDirIterator::TOptions(FTS_LOGICAL).SetMaxLevel(10));

            for (const auto& file : dir) {
                // skip entries with empty name, and all non-files
                // all valid symlinks are already dereferenced, provided by FTS_LOGICAL
                if (file.fts_pathlen == file.fts_namelen || file.fts_info != FTS_F) {
                    continue;
                }

                TString path(file.fts_path);
                TString fileName = GetBaseName(path);

                // skip non shared libraries
                if (!fileName.StartsWith(LibPrefix) ||
                    !fileName.EndsWith(LibSuffix))
                {
                    continue;
                }

                // skip test udfs when scanning dir
                auto udfName = TStringBuf(fileName).Skip(LibPrefix.length());
                if (udfName.StartsWith(TStringBuf("test_"))) {
                    continue;
                }

                paths->push_back(std::move(path));
            }
        }
    }
}

bool SplitModuleAndFuncName(const TStringBuf& name, TStringBuf& module, TStringBuf& func)
{
    return name.TrySplit(MODULE_NAME_DELIMITER, module, func);
}

TString FullName(const TStringBuf& module, const TStringBuf& func)
{
    TString fullName;
    fullName.reserve(module.size() + func.size() + 1);
    fullName.append(module);
    fullName.append(MODULE_NAME_DELIMITER);
    fullName.append(func);
    return fullName;
}

TIntrusivePtr<IFunctionRegistry> CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr&& builtins)
{
    return new TBuiltinsWrapper(std::move(builtins));
}

TIntrusivePtr<IFunctionRegistry> CreateFunctionRegistry(
    NKikimr::NUdf::TBackTraceCallback backtraceCallback,
    IBuiltinFunctionRegistry::TPtr&& builtins,
    bool allowUdfPatch,
    const TVector<TString>& udfsPaths,
    ui32 flags /* = 0 */)
{
    auto registry = MakeHolder<TMutableFunctionRegistry>(std::move(builtins));
    if (allowUdfPatch) {
        registry->AllowUdfPatch();
    }
    registry->SetBackTraceCallback(backtraceCallback);

    // system UDFs loaded with default names
    TUdfModuleRemappings remappings;
    THashSet<TString> usedUdfPaths;
    for (const TString& udfPath : udfsPaths) {
        if (usedUdfPaths.insert(udfPath).second) {
            registry->LoadUdfs(udfPath, remappings, flags);
        }
    }

    return registry.Release();
}

void SetStaticUdfLibrariesGetter(TStaticUdfLibrariesGetter getter) {
    Y_ENSURE(getter, "Static UDFs require a live library getter");
    Y_ENSURE(!StaticUdfLibrariesGetter || StaticUdfLibrariesGetter == getter,
             "MiniKQL runtime is already configured with a different static UDF library getter");
    if (!StaticUdfLibrariesGetter) {
        StaticUdfLibrariesGetter = getter;
    }
}

void FillStaticModules(IMutableFunctionRegistry& registry, bool skipLoaded) {
    if (StaticUdfLibrariesGetter) {
        size_t count = 0;
        const auto* libraries = StaticUdfLibrariesGetter(&count);
        Y_ENSURE(libraries || !count, "Null static UDF descriptor array");
        FillStaticModules(registry, {libraries, count}, skipLoaded);
    } else {
        FillStaticModules(registry, NUdf::GetStaticUdfLibraryList(), skipLoaded);
    }
}

void FillStaticModules(IMutableFunctionRegistry& registry, TArrayRef<const NUdf::TYqlUdfStaticLibrary* const> libraries, bool skipLoaded) {
    TStaticModuleLoader loader(registry, skipLoaded);

    for (const auto* library : libraries) {
        const ui32 version = library->AbiVersion;
        Y_ENSURE(NUdf::IsAbiCompatible(version) && version >= NUdf::MakeAbiVersion(2, 8, 0),
                 "Incompatible static UDF ABI version: " << NUdf::AbiVersionToStr(version));
        library->Register(loader, 0);
    }
}

} // namespace NKikimr::NMiniKQL
