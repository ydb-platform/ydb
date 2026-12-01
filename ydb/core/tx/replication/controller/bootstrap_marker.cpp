#include "bootstrap_marker.h"
#include "logging.h"
#include "private_events.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/wrappers/events/common.h>
#include <ydb/core/wrappers/events/get_object.h>
#include <ydb/core/wrappers/events/object_exists.h>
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

// Written by the source once the whole export is done; never encrypted.
constexpr TStringBuf ExportCompleteFileName = "export_complete.json";

class TBootstrapMarkerVerifier: public TActorBootstrapped<TBootstrapMarkerVerifier> {
    TString Key() const {
        return Prefix ? TStringBuilder() << Prefix << '/' << ExportCompleteFileName
                      : TString(ExportCompleteFileName);
    }

    void CreateClient() {
        Ydb::Import::ImportFromS3Settings settings;
        Storage.FillImport(settings);
        auto config = IExternalStorageConfig::Construct(AppData()->AwsClientConfig, settings);
        Client = RegisterWithSameMailbox(CreateStorageWrapper(config->ConstructStorageOperator()));
    }

    void Handle(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;
        YDB_LOG_TRACE("Handle",
            {"key", Key()},
            {"ok", result.IsSuccess()});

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

        auto request = Aws::S3::Model::GetObjectRequest()
            .WithKey(Key())
            .WithRange(TStringBuilder() << "bytes=0-" << (length - 1));
        Send(Client, new TEvExternalStorage::TEvGetObjectRequest(request));
    }

    void Handle(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        auto& msg = *ev->Get();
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

        Send(Parent, new TEvPrivate::TEvBootstrapMarkerVerified(ReplicationId));
        PassAway();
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
            const TBootstrapStorage& storage, const TString& prefix, ui64 expectedExportId)
        : Parent(parent)
        , ReplicationId(rid)
        , Storage(storage)
        , Prefix(prefix)
        , ExpectedExportId(expectedExportId)
        , LogPrefix(CreateActorLogPrefix("BootstrapMarkerVerifier", ReplicationId))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        CreateClient();
        auto request = Aws::S3::Model::HeadObjectRequest().WithKey(Key());
        Send(Client, new TEvExternalStorage::TEvHeadObjectRequest(request));
        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, Handle);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, Handle);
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

    const TActorId Parent;
    const ui64 ReplicationId;
    const TBootstrapStorage Storage;
    const TString Prefix;
    const ui64 ExpectedExportId;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;
    TActorId Client;

}; // TBootstrapMarkerVerifier

} // anonymous namespace

IActor* CreateBootstrapMarkerVerifier(const TActorId& parent, ui64 rid,
        const TBootstrapStorage& storage, const TString& prefix, ui64 expectedExportId)
{
    return new TBootstrapMarkerVerifier(parent, rid, storage, prefix, expectedExportId);
}

}
