#pragma once

#include "mkql_function_metadata.h"

#include <yql/essentials/minikql/runtime_settings/runtime_settings.h>
#include <yql/essentials/public/langver/yql_langver.h>
#include <yql/essentials/public/udf/udf_counter.h>
#include <yql/essentials/public/udf/udf_registrator.h>
#include <yql/essentials/public/udf/udf_type_builder.h>

#include <util/generic/ptr.h>
#include <util/generic/array_ref.h>
#include <util/generic/vector.h>
#include <util/generic/maybe.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <map>

#ifdef _win_
    #define MKQL_UDF_LIB_PREFIX ""
    #define MKQL_UDF_LIB_SUFFIX ".dll"
#elif defined(_darwin_)
    #define MKQL_UDF_LIB_PREFIX "lib"
    #define MKQL_UDF_LIB_SUFFIX ".dylib"
#else
    #define MKQL_UDF_LIB_PREFIX "lib"
    #define MKQL_UDF_LIB_SUFFIX ".so"
#endif

//////////////////////////////////////////////////////////////////////////////
// forward declarations
//////////////////////////////////////////////////////////////////////////////
class IOutputStream;

namespace NKikimr::NMiniKQL {
class IMutableFunctionRegistry;
class TTypeEnvironment;
struct TFunctionTypeInfo;
class TStatus;
class TType;
} // namespace NKikimr::NMiniKQL

namespace NKikimr::NMiniKQL {

using TUdfModuleRemappings = THashMap<TString, TString>; // old => new
using TUdfModulePathsMap = THashMap<TString, TString>;   // module name => udf path

//////////////////////////////////////////////////////////////////////////////
// IFunctionRegistry
//////////////////////////////////////////////////////////////////////////////
class IFunctionRegistry: public TThrRefBase {
public:
    using TPtr = TIntrusivePtr<IFunctionRegistry>;

    ~IFunctionRegistry() override = default;

    virtual const IBuiltinFunctionRegistry::TPtr& GetBuiltins() const = 0;

    virtual void AllowUdfPatch() = 0;

    virtual TStatus FindFunctionTypeInfo(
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
        TFunctionTypeInfo* funcInfo) const = 0;

    virtual TMaybe<TString> FindUdfPath(const TStringBuf& moduleName) const = 0;

    virtual bool IsLoadedUdfModule(const TStringBuf& moduleName) const = 0;

    virtual THashSet<TString> GetAllModuleNames() const = 0;

    virtual void PrintInfoTo(IOutputStream& out) const = 0;

    virtual void CleanupModulesOnTerminate() const = 0;

    virtual TIntrusivePtr<IMutableFunctionRegistry> Clone() const = 0;

    virtual TVector<NUdf::TUnwindFrameCallback> GetUnwindFrameCallbacks() const {
        return {};
    }

    struct TFunctionProperties {
        bool IsTypeAwareness = false;
        TMaybe<TString> PolyArgs;
    };

    using TFunctionsMap = std::map<TString, TFunctionProperties>;

    virtual TFunctionsMap GetModuleFunctions(const TStringBuf& moduleName) const = 0;
};

//////////////////////////////////////////////////////////////////////////////
// IMutableFunctionRegistry
//////////////////////////////////////////////////////////////////////////////
class IMutableFunctionRegistry: public IFunctionRegistry {
public:
    virtual void SetBackTraceCallback(NUdf::TBackTraceCallback callback) = 0;

    virtual void LoadUdfs(
        const TString& libraryPath,
        const TUdfModuleRemappings& remmapings,
        ui32 flags = 0,
        const TString& customUdfPrefix = {},
        THashSet<TString>* modules = nullptr) = 0;

    virtual void AddModule(
        const TStringBuf& libraryPath,
        const TStringBuf& moduleName,
        NUdf::TUniquePtr<NUdf::IUdfModule> module) = 0;

    virtual void SetSystemModulePaths(const TUdfModulePathsMap& paths) = 0;
};

//////////////////////////////////////////////////////////////////////////////
// factories
//////////////////////////////////////////////////////////////////////////////
TIntrusivePtr<IFunctionRegistry> CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr&& builtins);

TIntrusivePtr<IFunctionRegistry> CreateFunctionRegistry(
    NKikimr::NUdf::TBackTraceCallback backtraceCallback,
    IBuiltinFunctionRegistry::TPtr&& builtins,
    bool allowUdfPatch,
    const TVector<TString>& udfsPaths,
    ui32 flags = 0); // see NUdf::IRegistrator::TFlags

//////////////////////////////////////////////////////////////////////////////
// helper functions
//////////////////////////////////////////////////////////////////////////////
void FindUdfsInDir(const TString& dirPath, TVector<TString>* paths);

bool SplitModuleAndFuncName(
    const TStringBuf& name, TStringBuf& module, TStringBuf& func);
TString FullName(const TStringBuf& module, const TStringBuf& func);

inline TStringBuf ModuleName(const TStringBuf& name) {
    TStringBuf moduleName;
    TStringBuf _;
    if (SplitModuleAndFuncName(name, moduleName, _)) {
        return moduleName;
    }
    return name;
}

const TStringBuf StaticModulePrefix(TStringBuf("<static>::"));

using TStaticUdfLibrariesGetter = const NYql::NUdf::TYqlUdfStaticLibrary* const* (*)(size_t* count);

// Register before starting runtime workers. The callback and descriptors must
// outlive the runtime; repeated registration must use the same callback.
void SetStaticUdfLibrariesGetter(TStaticUdfLibrariesGetter getter);

void FillStaticModules(IMutableFunctionRegistry& registry, bool skipLoaded = false);
void FillStaticModules(IMutableFunctionRegistry& registry, TArrayRef<const NYql::NUdf::TYqlUdfStaticLibrary* const> libraries, bool skipLoaded = false);

} // namespace NKikimr::NMiniKQL
