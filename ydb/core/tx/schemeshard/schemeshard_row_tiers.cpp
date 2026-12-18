#include "schemeshard_row_tiers.h"

#include "schemeshard__operation_part.h"
#include "schemeshard_impl.h"

#include <ydb/core/base/auth.h>
#include <library/cpp/uri/uri.h>
#include <util/generic/algorithm.h>
#include <util/string/builder.h>
#include <util/string/split.h>

namespace NKikimr::NSchemeShard {
namespace {

using namespace NKikimrSchemeOp;

bool ParseStorage(const TExternalDataSourceInfo& source, TS3Settings& settings, TString& error) {
    if (source.SourceType != "ObjectStorage" || !source.Auth.HasNone()) {
        error = "An external row tier requires an ObjectStorage data source with AUTH_METHOD=NONE";
        return false;
    }

    // LOCATION is a path-style S3 URL. The first path segment is the bucket,
    // the rest is a prefix. Never let the SDK silently normalize a different key.
    using TUri = NUri::TUri;
    TUri uri;
    if (uri.ParseAbsUri(source.Location) != TUri::ParsedOK ||
        (uri.GetScheme() != TUri::SchemeHTTP && uri.GetScheme() != TUri::SchemeHTTPS) ||
        uri.GetHost().empty() || (uri.GetFieldMask() & (TUri::FlagUser | TUri::FlagPass |
            TUri::FlagQuery | TUri::FlagFrag | TUri::FlagHashBang))) {
        error = "Expected an HTTP(S) ObjectStorage LOCATION of the form https://host/bucket/prefix/";
        return false;
    }
    const auto path = TStringBuf(source.Location).After(':').SubStr(2).After('/');
    TStringBuf rest = path;
    const auto bucket = rest.NextTok('/');
    if (!bucket || bucket == "." || bucket == ".." || path.Contains("//") ||
        path.Contains('%') || path.Contains('\\') || path.Contains('?') || path.Contains('#')) {
        error = "Invalid bucket or key prefix in ObjectStorage LOCATION";
        return false;
    }
    for (TStringBuf segment : StringSplitter(rest).Split('/')) {
        if (segment == "." || segment == "..") {
            error = "Relative path components in an S3 key prefix are unsupported";
            return false;
        }
    }
    if (rest.size() > 800) {
        error = "S3 key prefix exceeds 800 bytes";
        return false;
    }
    settings.SetEndpoint(uri.PrintS(TUri::FlagHostPort));
    if (settings.GetEndpoint() == "fake.fake") {
        error = "The in-memory test endpoint is not a persistent S3 destination";
        return false;
    }
    settings.SetScheme(uri.GetScheme() == TUri::SchemeHTTPS ? TS3Settings::HTTPS : TS3Settings::HTTP);
    settings.SetVerifySSL(true);
    settings.SetUseVirtualAddressing(false);
    settings.SetBucket(TString(bucket));
    settings.SetObjectKeyPattern(TString(rest));
    return true;
}

bool CheckAccess(const TPath& path, ui32 rights, const TProposeContext& context, TString& error) {
    if (!context.UserToken || context.UserToken->IsSystemUser() ||
        (!AppData()->AdministrationAllowedSIDs.empty() && IsAdministrator(AppData(), context.UserToken.Get()))) {
        return true;
    }
    NACLib::TSecurityObject security(path.Base()->Owner, false);
    if (!security.MutableACL()->ParseFromString(path.GetEffectiveACL()) ||
        !security.CheckAccess(rights, *context.UserToken)) {
        error = TStringBuilder() << "Access denied to " << path.PathString() << " for external row tier";
        return false;
    }
    return true;
}

bool CheckEnabled(TString& error) {
#if defined(KIKIMR_DISABLE_S3_OPS) || defined(_win_)
    error = "S3 row table tiers are unsupported in this build";
    return false;
#else
    if (!AppData()->FeatureFlags.GetEnableDataTiering()) {
        error = "Only DELETE via TTL is allowed for row-oriented tables when data tiering is disabled";
        return false;
    }
    return true;
#endif
}

} // namespace

TString ExternalTierName(const TString& sourcePath) {
    return TStringBuilder() << "__ydb_eds:" << sourcePath;
}

bool CheckRowTierCopy(const TPath& source, const TPath& destination,
        const TPartitionConfig& config, const TProposeContext& context, TString& error) {
    const auto ids = GetTierDataSourceIds(config);
    if (ids.empty()) {
        return true;
    }
    if (!CheckEnabled(error) || !CheckAccess(source, NACLib::SelectRow, context, error) ||
        !CheckAccess(destination.Parent(), NACLib::CreateTable, context, error)) {
        return false;
    }
    for (const auto& id : ids) {
        if (!context.SS->ExternalDataSources.contains(id)) {
            error = "Missing external data source for copied row tier";
            return false;
        }
        if (!CheckAccess(TPath::Init(id, context.SS), NACLib::SelectRow | NACLib::UpdateRow, context, error)) {
            return false;
        }
    }
    return true;
}

bool PrepareRowExternalTiers(const TPath& table, TTableDescription& description,
        TPartitionConfig& config, TProposeContext& context, TString& error) {
    // Implicit tiers may be targeted only through an EDS action. Preserve an
    // inherited resolved policy on unrelated ALTERs.
    for (const auto& rule : description.GetPartitionConfig().GetTieringPolicy().GetRules()) {
        if (AnyOf(config.GetTiers(), [&](const auto& tier) {
            return tier.HasExternalDataSourceId() && tier.GetFamily().GetId() == rule.GetTierId();
        })) {
            error = "Use TO EXTERNAL DATA SOURCE to target an external row tier";
            return false;
        }
    }
    const auto& ttl = description.GetTTLSettings().GetEnabled();
    if (!AnyOf(ttl.GetTiers(), [](const auto& action) { return action.HasEvictToExternalStorage(); })) {
        return true;
    }
    if (!CheckEnabled(error)) {
        return false;
    }
    if (!context.RowTierProvisioning) {
        error = "This operation cannot provision S3 row tiers";
        return false;
    }
    // Validate identity and permissions again after the asynchronous BSC call.
    // A concurrent DROP + CREATE at the same path must not redirect this ALTER.
    auto& provisioning = *context.RowTierProvisioning;
    const bool alter = table.IsResolved();
    const auto targetPath = alter ? table : table.Parent();
    if (!provisioning.Ready->empty() && provisioning.Target != targetPath.Base()->PathId) {
        error = "Row tier target changed while provisioning storage";
        return false;
    }
    provisioning.Target = targetPath.Base()->PathId;
    const ui32 rights = alter ? NACLib::SelectRow | NACLib::AlterSchema : ui32(NACLib::CreateTable);
    if (!CheckAccess(targetPath, rights, context, error)) {
        return false;
    }
    const auto database = table.GetDomainPathString();
    const auto& domain = table.DomainInfo();
    if (static_cast<ui64>(ttl.TiersSize()) > domain->GetSchemeLimits().GetMaxTieringRules()) {
        error = "Too many TTL rules";
        return false;
    }
    const auto& pools = domain->EffectiveStoragePools();
    if (pools.empty()) {
        error = "An external row tier requires a database storage pool";
        return false;
    }
    const auto* hot = &pools.front();
    for (const auto& family : config.GetColumnFamilies()) {
        if (family.GetId() == 0) {
            const auto& kind = family.GetStorageConfig().GetData().GetPreferredPoolKind();
            for (const auto& pool : pools) {
                if (pool.GetKind() == kind) {
                    hot = &pool;
                    break;
                }
            }
        }
    }

    const size_t firstNew = config.TiersSize();
    TPartitionConfig additions;
    THashMap<TString, TPathId> bindings;
    for (auto& action : *description.MutableTTLSettings()->MutableEnabled()->MutableTiers()) {
        if (!action.HasEvictToExternalStorage()) {
            continue;
        }
        auto& target = *action.MutableEvictToExternalStorage();
        if (target.GetStorage().empty() || target.HasObjectKeyPrefix()) {
            error = "Specify the external data source and put the key prefix in its LOCATION";
            return false;
        }
        const TString absolute = target.GetStorage().StartsWith("/") ? target.GetStorage()
            : database + "/" + target.GetStorage();
        const auto source = TPath::Resolve(absolute, context.SS);
        const auto check = source.Check();
        check.NotEmpty().IsResolved().IsAtLocalSchemeShard().NotUnderDomainUpgrade()
            .NotDeleted().NotUnderDeleting().IsExternalDataSource().NotUnderOperation().IsTheSameDomain(table);
        if (!check) {
            error = TStringBuilder() << "Invalid external data source " << absolute << ": " << check.GetError();
            return false;
        }
        if (!CheckAccess(source, NACLib::SelectRow | NACLib::UpdateRow, context, error)) {
            return false;
        }
        target.SetStorage(source.PathString());
        const auto id = source.Base()->PathId;
        const TString name = ExternalTierName(target.GetStorage());
        if (!bindings.emplace(name, id).second) {
            error = "Duplicate external data source in row table TTL";
            return false;
        }
        const auto& info = *context.SS->ExternalDataSources.at(id);
        // BlobDepot uses the group name as an S3 key prefix. Reuse it across
        // tables, but not after recreating the source or changing its location.
        const TString groupName = TStringBuilder() << "row-tier-" << id.OwnerId << "-" << id.LocalPathId
            << "-" << ui64(source->StepCreated) << "-v" << info.AlterVersion;
        const TString poolName = database + ":" + groupName;
        const auto& tiers = config.GetTiers();
        const auto found = FindIf(tiers, [&](const auto& tier) { return tier.GetFamily().GetName() == name; });
        if (found != tiers.end()) {
            if (!found->HasExternalDataSourceId() || TPathId::FromProto(found->GetExternalDataSourceId()) != id ||
                found->GetFamily().GetStorageConfig().GetData().GetPreferredPoolKind() != poolName) {
                error = "Conflicting external tier binding";
                return false;
            }
            continue;
        }

        TRowTierStorage route{poolName, groupName, hot->GetName(), database, {}};
        if (!ParseStorage(info, route.Settings, error)) {
            return false;
        }
        if (!provisioning.Ready->contains(poolName)) {
            if (!provisioning.Ready->empty()) {
                error = "External data source changed while provisioning row tier storage";
                return false;
            }
            provisioning.Pending.push_back(std::move(route));
        }

        auto* family = additions.AddTiers()->MutableFamily();
        family->SetName(name);
        auto* storage = family->MutableStorageConfig();
        for (auto* destination : {storage->MutableData(), storage->MutableExternal()}) {
            destination->SetPreferredPoolKind(poolName);
            destination->SetAllowOtherKinds(false);
        }
    }
    if (!TPartitionConfigMerger::ApplyChangesInTiers(config, additions, AppData(),
            context.SS->IsServerlessDomain(TPath::Init(context.SS->RootPathId(), context.SS)), error)) {
        return false;
    }
    for (size_t i = firstNew; i < config.TiersSize(); ++i) {
        auto* tier = config.MutableTiers(i);
        bindings.at(tier->GetFamily().GetName()).ToProto(tier->MutableExternalDataSourceId());
    }
    TPartitionConfigMerger::AddMissingTierGenerations(config, firstNew);
    return true;
}

bool DeferRowTierProvisioning(TProposeContext& context) {
    if (auto* storage = context.RowTierProvisioning; storage && !storage->Pending.empty()) {
        storage->Deferred = true;
        return true;
    }
    return false;
}

} // namespace NKikimr::NSchemeShard
