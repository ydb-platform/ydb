#include "bootstrap_storage.h"
#include "logging.h"
#include "private_events.h"

#include <ydb/core/util/s3_uri/s3_uri.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/public/api/protos/ydb_import.pb.h>

#include <util/string/builder.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

TString TBootstrapStorage::AttemptPrefix(const TString& prefix, const TString& bootstrapId, ui32 attempt) {
    TStringBuilder out;
    if (prefix) {
        out << prefix << '/';
    }
    out << bootstrapId << "/attempt-" << attempt;
    return out;
}

namespace {

template <typename TSettings>
void FillS3Settings(const TBootstrapStorage& storage, TSettings& settings) {
    settings.set_endpoint(storage.Endpoint);
    settings.set_bucket(storage.Bucket);
    settings.set_scheme(storage.UseHttps
        ? Ydb::Import::ImportFromS3Settings::HTTPS
        : Ydb::Import::ImportFromS3Settings::HTTP);
    settings.set_access_key(storage.AccessKeyId);
    settings.set_secret_key(storage.SecretAccessKey);
    settings.set_disable_virtual_addressing(!storage.UseVirtualAddressing);
    settings.set_region(storage.Region);
}

} // anonymous namespace

void TBootstrapStorage::FillImport(Ydb::Import::ImportFromS3Settings& settings) const {
    FillS3Settings(*this, settings);
}

namespace {

class TBootstrapStorageResolver: public TActorBootstrapped<TBootstrapStorageResolver> {
    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto* response = ev->Get()->Request.Get();
        Y_ABORT_UNLESS(response->ResultSet.size() == 1);
        const auto& entry = response->ResultSet.front();

        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()},
            {"entry", entry});

        switch (entry.Status) {
        case NSchemeCache::TSchemeCacheNavigate::EStatus::Ok:
            break;
        case NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError:
        case NSchemeCache::TSchemeCacheNavigate::EStatus::RedirectLookupError:
            YDB_LOG_NOTICE("Cannot resolve the storage yet, retrying",
                {"status", entry.Status});
            return (void)Schedule(RetryInterval, new TEvents::TEvWakeup());
        default:
            return Reply(TStringBuilder()
                << "Cannot resolve BOOTSTRAP_STORAGE '" << Path << "': " << entry.Status);
        }

        if (Pin.PathId && entry.TableId.PathId != Pin.PathId) {
            return Reply(TStringBuilder()
                << "BOOTSTRAP_STORAGE '" << Path << "' is no longer the external data source pinned at CREATE"
                   " (" << Pin.PathId << ", now " << entry.TableId.PathId << ")");
        }

        if (entry.Kind != NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource
                || !entry.ExternalDataSourceInfo)
        {
            return Reply(TStringBuilder()
                << "BOOTSTRAP_STORAGE '" << Path << "' is not an external data source");
        }

        const auto& desc = entry.ExternalDataSourceInfo->Description;
        if (desc.GetSourceType() != "ObjectStorage") {
            return Reply(TStringBuilder()
                << "BOOTSTRAP_STORAGE '" << Path << "' has source type '" << desc.GetSourceType()
                << "'; ObjectStorage is required");
        }
        if (!desc.GetAuth().HasAws()) {
            return Reply(TStringBuilder()
                << "BOOTSTRAP_STORAGE '" << Path << "' must use AUTH_METHOD = 'AWS'");
        }

        auto uri = NS3::TS3Uri::ParseUri(desc.GetLocation());
        if (uri.IsFail()) {
            return Reply(TStringBuilder()
                << "BOOTSTRAP_STORAGE '" << Path << "': " << uri.GetErrorMessage());
        }

        TBootstrapStorage storage;
        storage.Bucket = uri->GetBucket();
        storage.Endpoint = uri->GetHost();
        if (const auto port = uri->GetPort()) {
            storage.Endpoint += TStringBuilder() << ':' << *port;
        }
        if (const auto& scheme = uri->GetScheme()) {
            storage.UseHttps = *scheme != NKikimrSchemeOp::TS3Settings::HTTP;
        }
        if (Pin.UseHttps.value_or(false) && !storage.UseHttps) {
            return Reply(TStringBuilder()
                << "BOOTSTRAP_STORAGE '" << Path << "' LOCATION now uses plain HTTP, but the replication is pinned to"
                   " HTTPS since CREATE");
        }
        if (!storage.UseHttps) {
            YDB_LOG_WARN("BOOTSTRAP_STORAGE uses plain HTTP; the bucket keys travel unencrypted",
                {"path", Path});
        }
        // Keep the addressing style the parser deduced from the URI.
        {
            NKikimrSchemeOp::TS3Settings probe;
            uri->FillSettings(probe);
            storage.UseVirtualAddressing = probe.GetUseVirtualAddressing();
        }
        // Path-style LOCATION takes the last segment as the bucket, so any other segment is a misplaced folder.
        if (const auto& folder = uri->GetFolder(); folder && *folder) {
            return Reply(TStringBuilder()
                << "BOOTSTRAP_STORAGE '" << Path << "' LOCATION must be scheme://host[:port]/bucket with no"
                   " further path; it was read as bucket '" << uri->GetBucket() << "' under '" << *folder
                << "'. Put any folder in BOOTSTRAP_PREFIX instead");
        }

        if (Pin.Endpoint && (storage.Endpoint != Pin.Endpoint || storage.Bucket != Pin.Bucket)) {
            return Reply(TStringBuilder()
                << "BOOTSTRAP_STORAGE '" << Path << "' LOCATION now names " << storage.Endpoint << "/" << storage.Bucket
                << ", but the replication is pinned to " << Pin.Endpoint << "/" << Pin.Bucket
                << " since CREATE; credentials may change, the location may not");
        }
        if (Pin.UseVirtualAddressing && storage.UseVirtualAddressing != *Pin.UseVirtualAddressing) {
            return Reply(TStringBuilder()
                << "BOOTSTRAP_STORAGE '" << Path << "' LOCATION now uses "
                << (storage.UseVirtualAddressing ? "virtual-hosted" : "path-style") << " addressing, but the replication is"
                   " pinned to " << (*Pin.UseVirtualAddressing ? "virtual-hosted" : "path-style") << " since CREATE");
        }

        const auto& aws = desc.GetAuth().GetAws();
        storage.Region = aws.GetAwsRegion();
        // Metadata secrets resolve in the replication owner's namespace, not the source owner's.
        for (const auto& name : {aws.GetAwsAccessKeyIdSecretName(), aws.GetAwsSecretAccessKeySecretName()}) {
            if (!name.StartsWith('/')) {
                return Reply(TStringBuilder()
                    << "BOOTSTRAP_STORAGE '" << Path << "' must name its AWS secrets by absolute paths of schema"
                       " secrets, but has '" << name << "'");
            }
        }

        Send(Parent, new TEvPrivate::TEvResolveBootstrapStorageResult(ReplicationId, std::move(storage),
            aws.GetAwsAccessKeyIdSecretName(), aws.GetAwsSecretAccessKeySecretName()));
        PassAway();
    }

    void Reply(const TString& error) {
        Send(Parent, new TEvPrivate::TEvResolveBootstrapStorageResult(ReplicationId, error));
        PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_SECRET_RESOLVER;
    }

    explicit TBootstrapStorageResolver(const TActorId& parent, ui64 rid, const TString& path,
            const TString& database, const TBootstrapStoragePin& pin)
        : Parent(parent)
        , ReplicationId(rid)
        , Path(path)
        , Database(database)
        , Pin(pin)
        , LogPrefix(CreateActorLogPrefix("BootstrapStorageResolver", ReplicationId))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        Resolve();
        Become(&TThis::StateWork);
    }

    void Resolve() {
        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = Database;

        auto& entry = request->ResultSet.emplace_back();
        entry.Path = SplitPath(Path);
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByPath;
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;

        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            sFunc(TEvents::TEvWakeup, Resolve);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    static constexpr auto RetryInterval = TDuration::Seconds(1);

    const TActorId Parent;
    const ui64 ReplicationId;
    const TString Path;
    const TString Database;
    const TBootstrapStoragePin Pin;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

}; // TBootstrapStorageResolver

} // anonymous namespace

IActor* CreateBootstrapStorageResolver(const TActorId& parent, ui64 rid, const TString& path,
        const TString& database, const TBootstrapStoragePin& pin)
{
    return new TBootstrapStorageResolver(parent, rid, path, database, pin);
}

}
