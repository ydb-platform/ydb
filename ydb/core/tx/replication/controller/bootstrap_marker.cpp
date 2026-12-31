#include "bootstrap_marker.h"
#include "logging.h"
#include "private_events.h"

#include <ydb/core/backup/common/metadata.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/wrappers/events/common.h>
#include <ydb/core/wrappers/events/get_object.h>
#include <ydb/core/wrappers/events/object_exists.h>
#include <ydb/core/wrappers/retry_policy.h>
#include <ydb/core/wrappers/s3_wrapper.h>
#include <ydb/public/api/protos/ydb_import.pb.h>

#include <library/cpp/json/json_reader.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/string/builder.h>
#include <util/string/cast.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

using namespace NKikimr::NWrappers;
using namespace NKikimr::NWrappers::NExternalStorage;

class TBootstrapMarkerVerifier: public TActorBootstrapped<TBootstrapMarkerVerifier> {
    TString Key() const {
        return Prefix ? TStringBuilder() << Prefix << '/' << NBackup::ExportCompleteFileName
                      : TString(NBackup::ExportCompleteFileName);
    }

    void CreateClient() {
        Ydb::Import::ImportFromS3Settings settings;
        Storage.FillImport(settings);
        auto config = IExternalStorageConfig::Construct(AppData()->AwsClientConfig, settings);
        Client = RegisterWithSameMailbox(CreateStorageWrapper(config->ConstructStorageOperator()));
    }

    enum EWakeup: ui64 {
        WakeupObject,
        WakeupMarkerHead,
        WakeupMarkerGet,
    };

    static bool IsMissing(const Aws::S3::S3Error& error) {
        return error.GetErrorType() == Aws::S3::S3Errors::NO_SUCH_KEY
            || error.GetErrorType() == Aws::S3::S3Errors::RESOURCE_NOT_FOUND
            || error.GetResponseCode() == Aws::Http::HttpResponseCode::NOT_FOUND;
    }

    bool RetryLater(const Aws::S3::S3Error& error, EWakeup tag) {
        if (IsMissing(error) || !NWrappers::ShouldRetry(error) || ++Retries > MaxRetries) {
            return false;
        }
        Schedule(TDuration::Seconds(Retries), new TEvents::TEvWakeup(tag));
        return true;
    }

    void HeadMarker() {
        Send(Client, new TEvExternalStorage::TEvHeadObjectRequest(Aws::S3::Model::HeadObjectRequest().WithKey(Key())));
    }

    void GetMarker() {
        auto request = Aws::S3::Model::GetObjectRequest()
            .WithKey(Key())
            .WithRange(TStringBuilder() << "bytes=0-" << (MarkerLength - 1));
        Send(Client, new TEvExternalStorage::TEvGetObjectRequest(request));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        switch (ev->Get()->Tag) {
        case WakeupMarkerHead:
            return HeadMarker();
        case WakeupMarkerGet:
            return GetMarker();
        default:
            return HeadObject();
        }
    }

    void Handle(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        if (MarkerRead) {
            return HandleObject(ev);
        }
        const auto& result = ev->Get()->Result;
        YDB_LOG_TRACE("Handle",
            {"key", Key()},
            {"ok", result.IsSuccess()});

        if (!result.IsSuccess() && RetryLater(result.GetError(), WakeupMarkerHead)) {
            return;
        }
        if (!result.IsSuccess()) {
            // Fail closed: not our snapshot, or a source too old to write the marker.
            return Reply(TStringBuilder()
                << "Cannot read the export completion marker '" << Key() << "': "
                << result.GetError().GetMessage()
                << ". The storage may not hold this attempt's export, or the source may predate"
                   " export completion markers.");
        }

        const auto length = result.GetResult().GetContentLength();
        if (length <= 0 || length > MaxMarkerSize) {
            return Reply(TStringBuilder()
                << "Export completion marker '" << Key() << "' has implausible size " << length);
        }

        Retries = 0;
        MarkerLength = length;
        GetMarker();
    }

    void Handle(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        auto& msg = *ev->Get();
        if (!msg.Result.IsSuccess() && RetryLater(msg.Result.GetError(), WakeupMarkerGet)) {
            return;
        }
        if (!msg.Result.IsSuccess()) {
            return Reply(TStringBuilder()
                << "Cannot read the export completion marker '" << Key() << "': "
                << msg.Result.GetError().GetMessage());
        }

        NJson::TJsonValue marker;
        if (!NJson::ReadJsonTree(msg.Body, &marker) || !marker.IsMap()) {
            return Reply(TStringBuilder()
                << "Export completion marker '" << Key() << "' is not a JSON object");
        }

        const auto& id = marker["export_id"];
        ui64 found = 0;
        if (!id.IsString() || !TryFromString(id.GetString(), found)) {
            return Reply(TStringBuilder()
                << "Export completion marker '" << Key() << "' has no usable export_id");
        }

        if (found != ExpectedExportId) {
            // Export ids are never reused within a cluster, so another attempt cannot match.
            return Reply(TStringBuilder()
                << "The storage at '" << Prefix << "' holds export " << found
                << ", but this attempt made export " << ExpectedExportId
                << "; refusing to import a snapshot this bootstrap did not produce");
        }

        MarkerRead = true;
        Retries = 0;
        HeadObject();
    }

    TString ObjectKey() const {
        return TStringBuilder() << ObjectPrefixes[ObjectIdx] << "/metadata.json";
    }

    // One HEAD per expected key: a listing would have to follow every page to be sure.
    void HeadObject() {
        if (ObjectIdx >= ObjectPrefixes.size()) {
            return Missing ? Reply(TStringBuilder() << "The export is missing " << Missing << " of "
                << ObjectPrefixes.size() << " replicated tables, starting with '" << FirstMissing << "'")
                : Reply({});
        }
        Send(Client, new TEvExternalStorage::TEvHeadObjectRequest(Aws::S3::Model::HeadObjectRequest().WithKey(ObjectKey())));
    }

    void HandleObject(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            const auto& error = result.GetError();
            const bool missing = IsMissing(error);
            if (RetryLater(error, WakeupObject)) {
                return;
            }
            if (!missing) {
                return Reply(TStringBuilder() << "Cannot check the exported object '" << ObjectKey() << "': "
                    << error.GetMessage());
            }
            if (!Missing++) {
                FirstMissing = ObjectKey();
            }
        }
        Retries = 0;
        ++ObjectIdx;
        HeadObject();
    }

    void Reply(const TString& error) {
        Send(Parent, new TEvPrivate::TEvBootstrapMarkerVerified(ReplicationId, error));
        PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_SECRET_RESOLVER;
    }

    explicit TBootstrapMarkerVerifier(const TActorId& parent, ui64 rid,
            const TBootstrapStorage& storage, const TString& prefix, ui64 expectedExportId,
            TVector<TString>&& objectPrefixes)
        : Parent(parent)
        , ReplicationId(rid)
        , Storage(storage)
        , Prefix(prefix)
        , ExpectedExportId(expectedExportId)
        , ObjectPrefixes(std::move(objectPrefixes))
        , LogPrefix(CreateActorLogPrefix("BootstrapMarkerVerifier", ReplicationId))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        CreateClient();
        HeadMarker();
        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, Handle);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void PassAway() override {
        if (Client) {
            Send(Client, new TEvents::TEvPoisonPill());
        }
        TActorBootstrapped::PassAway();
    }

private:
    static constexpr i64 MaxMarkerSize = 64_KB;
    static constexpr ui32 MaxRetries = 5;

    const TActorId Parent;
    const ui64 ReplicationId;
    const TBootstrapStorage Storage;
    const TString Prefix;
    const ui64 ExpectedExportId;
    const TVector<TString> ObjectPrefixes;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;
    TActorId Client;
    i64 MarkerLength = 0;
    bool MarkerRead = false;
    size_t ObjectIdx = 0;
    ui32 Retries = 0;
    size_t Missing = 0;
    TString FirstMissing;

}; // TBootstrapMarkerVerifier

} // anonymous namespace

IActor* CreateBootstrapMarkerVerifier(const TActorId& parent, ui64 rid,
        const TBootstrapStorage& storage, const TString& prefix, ui64 expectedExportId,
        TVector<TString>&& objectPrefixes)
{
    return new TBootstrapMarkerVerifier(parent, rid, storage, prefix, expectedExportId, std::move(objectPrefixes));
}

}
