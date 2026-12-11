#include "base.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/path_aliasing/path_normalizer.h>

#include <algorithm>
#include <utility>

namespace NKikimr::NGRpcService {

    void IRequestCtxBaseMtSafe::EnablePathNormalization() noexcept {
        PathNormalizationEnabled_ = true;
    }

    void IRequestCtxBaseMtSafe::DisablePathNormalization() noexcept {
        PathNormalizationEnabled_ = false;
        PathNormalizer_.reset();
    }

    bool IRequestCtxBaseMtSafe::IsPathNormalizationEnabled() const noexcept {
        return PathNormalizationEnabled_;
    }

    void IRequestCtxBaseMtSafe::SetPathNormalizer(
        std::shared_ptr<const NPathAliasing::TPathNormalizer> normalizer) noexcept {
        PathNormalizer_ = std::move(normalizer);
    }

    bool IRequestCtxBaseMtSafe::IsRelativePathResolutionEnabled() const {
        if (StreamWriteRelativePaths_.Defined()) {
            return *StreamWriteRelativePaths_;
        }
        const auto* appData = HasAppData() ? AppData() : nullptr;
        return appData && appData->FeatureFlags.GetEnableRelativePaths();
    }

    TString IRequestCtxBaseMtSafe::NormalizePath(TStringBuf path, TStringBuf base) const {
        TString resolved(path);
        const bool relativePathsEnabled = IsRelativePathResolutionEnabled();
        if (relativePathsEnabled && !path.empty() && !path.StartsWith('/')) {
            auto database = StreamWriteDatabaseBase_;
            if (database.empty()) {
                database = GetDatabaseName().GetOrElse(TString());
                const auto* appData = HasAppData() ? AppData() : nullptr;
                if (const auto header = GetPeerMetaValues(NYdb::YDB_DATABASE_HEADER); header && !header->empty() && appData && appData->DomainsInfo && appData->DomainsInfo->Domain) {
                    database = PrependDomainIfNeeded("/" + appData->DomainsInfo->Domain->Name, CGIUnescapeRet(*header));
                }
            }
            resolved = PrependDomainIfNeeded(
                base.empty() ? database : PrependDomainIfNeeded(database, base), path);
            if (resolved.StartsWith('/')) {
                resolved = CanonizePath(resolved);
            }
        }
        if (relativePathsEnabled && resolved.Contains('.')) {
            auto parts = NKikimr::SplitPath(resolved);
            if (std::erase(parts, TString("."))) {
                resolved = (resolved.StartsWith('/') ? "/" : "") + JoinPath(parts);
            }
        }
        return PathNormalizer_ ? PathNormalizer_->NormalizePath(resolved) : resolved;
    }

    void IRequestProxyCtx::InitializePathNormalization(
        std::shared_ptr<const NPathAliasing::TPathNormalizer> normalizer)
    {
        if (PathNormalizationInitialized_) {
            return;
        }

        const TString method = GetRpcMethodName();
        if (method == "Ydb.Discovery.V1.DiscoveryService/NodeRegistration") {
            DisablePathNormalization();
            return;
        }

        auto database = GetDatabaseNameFromRequest();
        const auto* appData = HasAppData() ? AppData() : nullptr;
        const bool relativePathsEnabled = appData && appData->FeatureFlags.GetEnableRelativePaths();
        const bool relativeDatabase = database && !database->empty() && !database->StartsWith('/')
            && relativePathsEnabled
            && appData->DomainsInfo && appData->DomainsInfo->Domain;

        if (method.StartsWith("Ydb.PersQueue.V1.") ||
            method.StartsWith("Ydb.Cms.V1.CmsService/")) {
            DisablePathNormalization();
        }
        if (!IsPathNormalizationEnabled() && !relativeDatabase) {
            return;
        }

        if (relativeDatabase) {
            database = PrependDomainIfNeeded("/" + appData->DomainsInfo->Domain->Name, *database);
        }
        if (method == "Ydb.Topic.V1.TopicService/StreamWrite") {
            // Init must use the same path rules as admission, even after a config update.
            StreamWriteRelativePaths_ = relativePathsEnabled;
            if (relativePathsEnabled && appData->DomainsInfo && appData->DomainsInfo->Domain) {
                // Keep the database base before aliasing so topic-specific rules match the joined path.
                StreamWriteDatabaseBase_ = database && !database->empty()
                    ? CanonizePath(*database)
                    : "/" + appData->DomainsInfo->Domain->Name;
            }
        }
        if (database) {
            database = IsPathNormalizationEnabled() && normalizer ? normalizer->NormalizePath(*database) : *database;
        }

        SetPathNormalizer(IsPathNormalizationEnabled() ? std::move(normalizer) : nullptr);
        EffectiveDatabaseName_ = std::move(database);
        PathNormalizationInitialized_ = true;
    }

} // namespace NKikimr::NGRpcService
