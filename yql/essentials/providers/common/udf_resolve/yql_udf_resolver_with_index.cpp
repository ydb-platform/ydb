#include "yql_udf_resolver_with_index.h"

#include <yql/essentials/providers/common/schema/expr/yql_expr_schema.h>
#include <yql/essentials/core/yql_type_annotation.h>

#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_type_builder.h>
#include <yql/essentials/minikql/mkql_program_builder.h>
#include <yql/essentials/minikql/mkql_utils.h>

#include <util/generic/hash_set.h>
#include <util/generic/hash.h>
#include <util/generic/map.h>
#include <util/generic/set.h>
#include <util/generic/string.h>
#include <util/system/guard.h>
#include <util/system/mutex.h>

#include <utility>

namespace NYql::NCommon {

using namespace NKikimr;
using namespace NKikimr::NMiniKQL;

class TUdfResolverWithIndex: public IUdfResolver {
    class TResourceFile: public TThrRefBase {
    public:
        using TPtr = TIntrusivePtr<TResourceFile>;

        TResourceFile(TString alias, const TVector<TString>& modules, TFileLinkPtr link)
            : Link(std::move(link))
        {
            Import.FileAlias = alias;
            Import.Block = &Block;
            Import.Modules = MakeMaybe(modules);

            Block.Type = EUserDataType::PATH;
            Block.Data = Link->GetPath();
            Block.Usage.Set(EUserDataBlockUsage::Udf);
            Block.FrozenFile = Link;
        }

        static TResourceFile::TPtr Create(const TString& packageName, const TSet<TString>& modules, TFileLinkPtr link) {
            // assume package name has no bad symbols for file name
            TString basename = link->GetPath().Basename();
            TString alias = basename.StartsWith("lib") ? basename : ("lib_" + packageName + "_udf.so");
            alias.to_lower();
            return MakeIntrusive<TResourceFile>(std::move(alias), TVector<TString>(modules.begin(), modules.end()), std::move(link));
        }

        TFileLinkPtr Link;
        TUserDataBlock Block;
        TImport Import;
    };

public:
    TUdfResolverWithIndex(TUdfIndex::TPtr udfIndex, IUdfResolver::TPtr fallback, TFileStoragePtr fileStorage,
                          IUrlPreprocessing::TPtr urlPreprocessing, TTokenResolver tokenResolver)
        : UdfIndex_(std::move(udfIndex))
        , Fallback_(std::move(fallback))
        , FileStorage_(std::move(fileStorage))
        , UrlPreprocessing_(std::move(urlPreprocessing))
        , TokenResolver_(std::move(tokenResolver))
    {
        Y_ENSURE(UdfIndex_);
        Y_ENSURE(FileStorage_);
        // fallback is required only to handle type aware functions and loading rich metadata
        Y_ENSURE(Fallback_);
    }

    TMaybe<TFilePathWithMd5> GetSystemModulePath(const TStringBuf& moduleName) const override {
        with_lock (Lock_) {
            TString moduleNameStr(moduleName);
            if (!UdfIndex_->ContainsModuleStrict(moduleNameStr)) {
                return Nothing();
            }

            auto file = DownloadFileWithModule(moduleNameStr);
            return MakeMaybe<TFilePathWithMd5>(file->Link->GetPath(), file->Link->GetMd5());
        }
    }

    bool LoadMetadata(const TVector<TImport*>& imports, const TVector<TFunction*>& functions,
                      TExprContext& ctx, NUdf::ELogLevel logLevel, THoldingFileStorage& storage,
                      const NUdf::ISecureParamsProvider* secureParamsProvider) const override {
        with_lock (Lock_) {
            bool hasErrors = false;
            THashSet<TString> requiredModules;
            TVector<TFunction*> fallbackFunctions;
            TVector<TImport*> fallbackImports = imports;
            TSet<TImport*> additionalImports; // avoid duplicates

            for (auto udfPtr : functions) {
                TImport* additionalImport = nullptr;
                TFunction* fallbackFunction = nullptr;
                if (!LoadFunctionMetadata(*udfPtr, ctx, fallbackFunction, additionalImport)) {
                    hasErrors = true;
                    continue;
                }

                if (additionalImport) {
                    additionalImports.insert(additionalImport);
                }

                if (fallbackFunction) {
                    fallbackFunctions.push_back(fallbackFunction);
                }
            }

            fallbackImports.insert(fallbackImports.end(), additionalImports.begin(), additionalImports.end());

            return Fallback_->LoadMetadata(fallbackImports, fallbackFunctions, ctx, logLevel, storage, secureParamsProvider) && !hasErrors;
        }
    }

    TResolveResult LoadRichMetadata(const TVector<TImport>& imports, NUdf::ELogLevel logLevel, THoldingFileStorage& storage) const override {
        return Fallback_->LoadRichMetadata(imports, logLevel, storage);
    }

    bool ContainsModule(const TStringBuf& moduleName) const override {
        TString moduleNameStr = TString(moduleName);
        if (UdfIndex_->ContainsModuleStrict(moduleNameStr)) {
            return true;
        }

        return Fallback_->ContainsModule(moduleName);
    }

    bool IsPartial() const override {
        return Fallback_->IsPartial();
    }

private:
    bool LoadFunctionMetadata(TFunction& function, TExprContext& ctx, TFunction*& fallbackFunction, TImport*& additionalImport) const {
        TStringBuf moduleName;
        TStringBuf funcName;
        if (!SplitUdfName(function.Name, moduleName, funcName) || moduleName.empty() || funcName.empty()) {
            ctx.AddError(TIssue(function.Pos, TStringBuilder() << "Incorrect format of function name: " << function.Name));
            return false;
        }

        /*
        the order is really important:
        1) check we have such module
            no-> fallback function
        2) check we have such function
            no -> error
        3) download resource file
            fail -> error
        4) if polymorphic function -> fallback function with additional Import for downloaded file
        */

        TString moduleNameStr = TString(moduleName);
        auto moduleStatus = UdfIndex_->ContainsModule(moduleNameStr);
        if (moduleStatus == TUdfIndex::EStatus::NotFound) {
            fallbackFunction = &function;
            return true;
        }

        if (moduleStatus == TUdfIndex::EStatus::Ambigious) {
            ctx.AddError(TIssue(function.Pos, TStringBuilder() << "Ambigious module name: " << moduleName));
            return false;
        }

        TFunctionInfo info;
        auto functionStatus = UdfIndex_->FindFunction(moduleNameStr, function.Name, info);
        if (functionStatus == TUdfIndex::EStatus::NotFound) {
            ctx.AddError(TIssue(function.Pos, TStringBuilder() << "Function not found: " << function.Name));
            return false;
        }

        if (functionStatus == TUdfIndex::EStatus::Ambigious) {
            ctx.AddError(TIssue(function.Pos, TStringBuilder() << "Ambigious function: " << function.Name));
            return false;
        }

        TResourceFile::TPtr file = DownloadFileWithModule(moduleName, function.Pos, ctx);
        if (!file) {
            return false;
        }

        additionalImport = &file->Import;

        if (info.IsTypeAwareness) {
            function.Name = info.Name;
            fallbackFunction = &function;
            return true;
        }

        if (!info.CallableType) {
            ctx.AddError(TIssue(function.Pos, TStringBuilder() << "CallableType for function " << function.Name << " is empty. Check UDF source code for errors."));
            return false;
        }

        function.NormalizedName = info.Name;
        function.CallableType = ParseTypeFromYson(TStringBuf{info.CallableType}, ctx, function.Pos);
        if (!function.CallableType) {
            ctx.AddError(TIssue(function.Pos, TStringBuilder() << "Failed to build callable type from YSON for function " << function.Name));
            return false;
        }

        if (info.RunConfigType) {
            function.RunConfigType = ParseTypeFromYson(TStringBuf{info.RunConfigType}, ctx, function.Pos);
            if (!function.RunConfigType) {
                ctx.AddError(TIssue(function.Pos, TStringBuilder() << "Failed to build run config type from YSON for function " << function.Name));
                return false;
            }
        } else {
            function.RunConfigType = std::get<0>(ctx.SingletonTypeCache);
        }

        function.NormalizedUserType = std::get<0>(ctx.SingletonTypeCache);
        function.IsStrict = info.IsStrict;
        function.SupportsBlocks = info.SupportsBlocks;
        function.Messages = info.Messages;
        function.MinLangVer = info.MinLangVer;
        function.MaxLangVer = info.MaxLangVer;
        return true;
    }

    TResourceFile::TPtr DownloadFileWithModule(const TStringBuf& module, const TPosition& pos, TExprContext& ctx) const {
        try {
            return DownloadFileWithModule(module);
        } catch (const std::exception& e) {
            ctx.AddError(ExceptionToIssue(e, pos));
        }

        return nullptr;
    }

    TResourceFile::TPtr DownloadFileWithModule(const TStringBuf& module) const {
        TString moduleName(module);

        auto resource = UdfIndex_->FindResourceByModule(moduleName);
        if (!resource) {
            ythrow yexception() << "No resource has been found for registered module " << moduleName;
        }

        auto canonizedModuleName = moduleName;
        Y_ENSURE(UdfIndex_->CanonizeModule(canonizedModuleName));

        const auto it = DownloadedFiles_.find(canonizedModuleName);
        if (it != DownloadedFiles_.end()) {
            return it->second;
        }

        const TDownloadLink& downloadLink = resource->Link;
        TFileLinkPtr link;
        if (downloadLink.IsUrl) {
            TString url = downloadLink.Path;
            TString alias;
            if (UrlPreprocessing_) {
                std::tie(url, alias) = UrlPreprocessing_->Preprocess(url);
            }

            TString token;
            if (TokenResolver_) {
                token = TokenResolver_(url, alias);
            }

            link = FileStorage_->PutUrl(url, token);
        } else {
            // assumption: file path is frozen already, no need to put into file storage
            link = CreateFakeFileLink(downloadLink.Path, downloadLink.Md5);
        }
        TResourceFile::TPtr file = TResourceFile::Create(canonizedModuleName, resource->Modules, link);
        for (auto& d : resource->Modules) {
            auto p = DownloadedFiles_.emplace(d, file);
            if (!p.second) {
                // should not happen because UdfIndex handles conflicts
                ythrow yexception() << "file already downloaded for module " << canonizedModuleName << ", conflicting path " << downloadLink.Path << ", existing local file " << p.first->second->Link->GetPath();
            }
        }

        return file;
    }

    mutable TMutex Lock_;
    const TUdfIndex::TPtr UdfIndex_;
    const IUdfResolver::TPtr Fallback_;
    const TFileStoragePtr FileStorage_;
    const IUrlPreprocessing::TPtr UrlPreprocessing_;
    const TTokenResolver TokenResolver_;
    // module -> downloaded resource file
    mutable TMap<TString, TResourceFile::TPtr> DownloadedFiles_;
};

IUdfResolver::TPtr CreateUdfResolverWithIndex(
    TUdfIndex::TPtr udfIndex,
    IUdfResolver::TPtr fallback,
    TFileStoragePtr fileStorage,
    IUrlPreprocessing::TPtr urlPreprocessing,
    TTokenResolver tokenResolver)
{
    return new TUdfResolverWithIndex(
        std::move(udfIndex),
        std::move(fallback),
        std::move(fileStorage),
        std::move(urlPreprocessing),
        std::move(tokenResolver));
}

} // namespace NYql::NCommon
