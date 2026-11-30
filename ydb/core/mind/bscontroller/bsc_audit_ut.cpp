#include "bsc_audit.h"

#include <ydb/core/protos/blob_depot_config.pb.h>
#include <ydb/core/protos/blobstorage_config.pb.h>
#include <ydb/core/protos/blobstorage_disk.pb.h>
#include <ydb/core/protos/blobstorage_distributed_config.pb.h>
#include <ydb/core/protos/s3_settings.pb.h>

#include <google/protobuf/any.pb.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NBsController {

Y_UNIT_TEST_SUITE(BsControllerOperationLog) {
    Y_UNIT_TEST(VirtualGroupCredentials) {
        NKikimrBlobStorage::TConfigRequest request;
        auto* allocate = request.AddCommand()->MutableAllocateVirtualGroup();
        allocate->SetName("new-depot");
        auto* settings = allocate->MutableS3BackendSettings()->MutableSettings();
        settings->SetBucket("depot-bucket");
        settings->SetAccessKey("depot-access-key");
        settings->SetSecretKey("depot-secret-key");
        auto* reconfigure = request.AddCommand()->MutableReconfigureVirtualGroup();
        reconfigure->SetName("existing-depot");
        reconfigure->SetConfirmS3RouteChange(true);
        auto* replacement = reconfigure->MutableS3BackendSettings()->MutableSettings();
        replacement->MutableSecretableSecretKey()->MutableValue()->SetData("new-secret-value");

        NKikimrBlobStorage::TStorageConfig storage;
        storage.SetGeneration(42);
        storage.SetFingerprint("storage-fingerprint");
        storage.SetConfigComposite("opaque-config-composite");
        storage.SetCompressedStorageYaml("opaque-storage-yaml");
        auto* previous = storage.MutablePrevConfig();
        previous->SetGeneration(41);
        previous->SetConfigComposite("opaque-previous-config");
        previous->SetCompressedStorageYaml("opaque-previous-storage-yaml");
        UNIT_ASSERT(request.MutableStorageConfig()->PackFrom(storage));

        const auto original = request.SerializeAsString();
        NKikimrBlobStorage::TConfigRequest historicalRequest;
        UNIT_ASSERT(historicalRequest.ParseFromString(original));
        const auto formatted = RedactAndFormatOperationLogRequest(historicalRequest);
        UNIT_ASSERT_STRING_CONTAINS(formatted, "depot-bucket");
        UNIT_ASSERT_STRING_CONTAINS(formatted, "existing-depot");
        UNIT_ASSERT_STRING_CONTAINS(formatted, "Generation: 42");
        UNIT_ASSERT_STRING_CONTAINS(formatted, "Generation: 41");
        UNIT_ASSERT_STRING_CONTAINS(formatted, "storage-fingerprint");
        UNIT_ASSERT(!formatted.Contains("depot-access-key"));
        UNIT_ASSERT(!formatted.Contains("depot-secret-key"));
        UNIT_ASSERT(!formatted.Contains("new-secret-value"));
        UNIT_ASSERT(!formatted.Contains("opaque-"));

        const auto serializedDiagnostic = SerializeForOperationLog(request);
        UNIT_ASSERT_VALUES_EQUAL(serializedDiagnostic, historicalRequest.SerializeAsString());
        NKikimrBlobStorage::TConfigRequest diagnostic;
        UNIT_ASSERT(diagnostic.ParseFromString(serializedDiagnostic));
        UNIT_ASSERT_VALUES_EQUAL(diagnostic.CommandSize(), 2);
        const auto& diagnosticSettings = diagnostic.GetCommand(0).GetAllocateVirtualGroup().GetS3BackendSettings().GetSettings();
        UNIT_ASSERT_VALUES_EQUAL(diagnosticSettings.GetBucket(), "depot-bucket");
        UNIT_ASSERT(!diagnosticSettings.HasAccessKey());
        UNIT_ASSERT(!diagnosticSettings.HasSecretKey());
        const auto& diagnosticReconfigure = diagnostic.GetCommand(1).GetReconfigureVirtualGroup();
        UNIT_ASSERT(diagnosticReconfigure.GetConfirmS3RouteChange());
        UNIT_ASSERT(!diagnosticReconfigure.GetS3BackendSettings().GetSettings().GetSecretableSecretKey().GetValue().HasData());
        NKikimrBlobStorage::TStorageConfig diagnosticStorage;
        UNIT_ASSERT(diagnostic.GetStorageConfig().UnpackTo(&diagnosticStorage));
        UNIT_ASSERT_VALUES_EQUAL(diagnosticStorage.GetGeneration(), 42);
        UNIT_ASSERT_VALUES_EQUAL(diagnosticStorage.GetFingerprint(), "storage-fingerprint");
        UNIT_ASSERT_VALUES_EQUAL(diagnosticStorage.GetPrevConfig().GetGeneration(), 41);
        UNIT_ASSERT(!diagnosticStorage.HasConfigComposite());
        UNIT_ASSERT(!diagnosticStorage.HasCompressedStorageYaml());
        UNIT_ASSERT(!diagnosticStorage.GetPrevConfig().HasConfigComposite());
        UNIT_ASSERT(!diagnosticStorage.GetPrevConfig().HasCompressedStorageYaml());
        UNIT_ASSERT_VALUES_EQUAL(request.SerializeAsString(), original);
    }

    Y_UNIT_TEST(OpaqueStorageConfigIsOmitted) {
        auto assertOmitted = [](NKikimrBlobStorage::TConfigRequest& request) {
            request.AddCommand()->MutableQueryBaseConfig();
            const auto original = request.SerializeAsString();
            NKikimrBlobStorage::TConfigRequest diagnostic;
            UNIT_ASSERT(diagnostic.ParseFromString(SerializeForOperationLog(request)));
            UNIT_ASSERT(!diagnostic.HasStorageConfig());
            UNIT_ASSERT_VALUES_EQUAL(request.SerializeAsString(), original);
            NKikimrBlobStorage::TConfigRequest historicalRequest;
            UNIT_ASSERT(historicalRequest.ParseFromString(original));
            const auto formatted = RedactAndFormatOperationLogRequest(historicalRequest);
            UNIT_ASSERT(!historicalRequest.HasStorageConfig());
            UNIT_ASSERT_STRING_CONTAINS(formatted, "QueryBaseConfig");
            UNIT_ASSERT(!formatted.Contains("StorageConfig"));
        };

        NKikimrBlobStorage::TConfigRequest foreign;
        NKikimrBlobStorage::TStorageConfigMeta metadata;
        metadata.SetFingerprint("foreign-payload");
        UNIT_ASSERT(foreign.MutableStorageConfig()->PackFrom(metadata));
        assertOmitted(foreign);

        NKikimrBlobStorage::TConfigRequest malformed;
        UNIT_ASSERT(malformed.MutableStorageConfig()->PackFrom(NKikimrBlobStorage::TStorageConfig{}));
        malformed.MutableStorageConfig()->set_value(TString(1, '\x80'));
        assertOmitted(malformed);
    }

    Y_UNIT_TEST(HealthEventsFields) {
        NKikimrBlobStorage::TConfigResponse response;
        response.SetSuccess(true);
        auto* status = response.AddStatus();
        status->SetSuccess(true);
        auto* reassigned = status->AddReassignedItem();
        reassigned->MutableFrom()->SetNodeId(11);
        reassigned->MutableTo()->SetNodeId(21);

        UNIT_ASSERT_VALUES_EQUAL(SerializeForOperationLog(response), response.SerializeAsString());
    }
}

} // namespace NKikimr::NBsController
