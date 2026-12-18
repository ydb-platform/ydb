#include "upsert_opt.h"
#include <util/string/type.h>
#include <library/cpp/json/json_reader.h>

namespace NKikimr::NKqp {

namespace {

template <class T>
TConclusionStatus ExtractInsertOption(
    NYql::TObjectSettingsImpl::TFeaturesExtractor& features, const TString& featureId, std::optional<T>& target) {
    if (auto rawValue = features.Extract(featureId)) {
        T parsed;
        if (!TryFromString(*rawValue, parsed)) {
            return TConclusionStatus::Fail("Incorrect value for " + featureId + ": cannot parse as expected type");
        }
        target = parsed;
    }
    return TConclusionStatus::Success();
}

}   // namespace

TConclusionStatus TUpsertOptionsOperation::DoDeserialize(NYql::TObjectSettingsImpl::TFeaturesExtractor& features) {
    auto value = features.Extract<bool>("SCHEME_NEED_ACTUALIZATION", false);
    if (!value) {
        return TConclusionStatus::Fail("Incorrect value for SCHEME_NEED_ACTUALIZATION: cannot parse as boolean");
    }
    SchemeNeedActualization = *value;
    if (auto status = ExtractInsertOption(features, "TIERING_NEED_ACTUALIZATION", TieringNeedActualization); status.IsFail()) {
        return status;
    }

    ScanReaderPolicyName = features.Extract<TString>("SCAN_READER_POLICY_NAME");
    if (ScanReaderPolicyName) {
        if (*ScanReaderPolicyName != "PLAIN" && *ScanReaderPolicyName != "SIMPLE" && *ScanReaderPolicyName != "TRIVIAL") {
            return TConclusionStatus::Fail("SCAN_READER_POLICY_NAME have to be in ['PLAIN', 'SIMPLE', 'TRIVIAL']");
        }
    }
    if (auto status = ExtractInsertOption(features, "DEDUPLICATION_ENABLED", DeduplicationEnabled); status.IsFail()) {
        return status;
    }
    if (auto status = ExtractInsertOption(features, "CACHE_BLOBS_AFTER_WRITE", CacheBlobsAfterWrite); status.IsFail()) {
        return status;
    }
    if (auto status = ExtractInsertOption(features, "INSERT_OPTIONS.BUILD_INDEXES_ENABLED", InsertOptionsBuildIndexesEnabled); status.IsFail()) {
        return status;
    }
    if (auto status = ExtractInsertOption(features, "INSERT_OPTIONS.BUILD_INDEXES_MIN_BLOB_BYTES", InsertOptionsBuildIndexesMinBlobBytes);
        status.IsFail()) {
        return status;
    }
    CompactionResourcePool = features.Extract<TString>("COMPACTION_RESOURCE_POOL");
    if (const auto className = features.Extract<TString>("COMPACTION_PLANNER.CLASS_NAME")) {
        if (!CompactionPlannerConstructor.Initialize(*className)) {
            return TConclusionStatus::Fail("incorrect class name for compaction planner:" + *className);
        }

        NJson::TJsonValue jsonData = NJson::JSON_MAP;
        auto fValue = features.Extract("COMPACTION_PLANNER.FEATURES");
        if (fValue) {
            if (!NJson::ReadJsonFastTree(*fValue, &jsonData)) {
                return TConclusionStatus::Fail("incorrect json in request COMPACTION_PLANNER.FEATURES parameter");
            }
        }
        auto result = CompactionPlannerConstructor->DeserializeFromJson(jsonData);
        if (result.IsFail()) {
            return result;
        }
    }

    if (const auto className = features.Extract<TString>("METADATA_MEMORY_MANAGER.CLASS_NAME")) {
        if (!MetadataManagerConstructor.Initialize(*className)) {
            return TConclusionStatus::Fail("incorrect class name for metadata manager:" + *className);
        }

        NJson::TJsonValue jsonData = NJson::JSON_MAP;
        auto fValue = features.Extract("METADATA_MEMORY_MANAGER.FEATURES");
        if (fValue) {
            if (!NJson::ReadJsonFastTree(*fValue, &jsonData)) {
                return TConclusionStatus::Fail("incorrect json in request METADATA_MEMORY_MANAGER.FEATURES parameter");
            }
        }
        auto result = MetadataManagerConstructor->DeserializeFromJson(jsonData);
        if (result.IsFail()) {
            return result;
        }
    }

    return TConclusionStatus::Success();
}

void TUpsertOptionsOperation::DoSerializeScheme(NKikimrSchemeOp::TAlterColumnTableSchema& schemaData) const {
    schemaData.MutableOptions()->SetSchemeNeedActualization(SchemeNeedActualization);
    if (TieringNeedActualization) {
        schemaData.MutableOptions()->SetTieringNeedActualization(*TieringNeedActualization);
    }

    if (ScanReaderPolicyName) {
        schemaData.MutableOptions()->SetScanReaderPolicyName(*ScanReaderPolicyName);
    }
    if (DeduplicationEnabled) {
        schemaData.MutableOptions()->SetDeduplicationEnabled(*DeduplicationEnabled);
    }
    if (CacheBlobsAfterWrite) {
        schemaData.MutableOptions()->SetCacheBlobsAfterWrite(*CacheBlobsAfterWrite);
    }
    if (CompactionPlannerConstructor.HasObject()) {
        CompactionPlannerConstructor.SerializeToProto(*schemaData.MutableOptions()->MutableCompactionPlannerConstructor());
    }
    if (CompactionResourcePool) {
        schemaData.MutableOptions()->SetCompactionResourcePool(*CompactionResourcePool);
    }
    if (MetadataManagerConstructor.HasObject()) {
        MetadataManagerConstructor.SerializeToProto(*schemaData.MutableOptions()->MutableMetadataManagerConstructor());
    }
    if (InsertOptionsBuildIndexesEnabled || InsertOptionsBuildIndexesMinBlobBytes) {
        auto& options = *schemaData.MutableOptions()->MutableInsertOptions();
        if (InsertOptionsBuildIndexesEnabled) {
            options.SetBuildIndexesEnabled(*InsertOptionsBuildIndexesEnabled);
        }
        if (InsertOptionsBuildIndexesMinBlobBytes) {
            options.SetBuildIndexesMinBlobBytes(*InsertOptionsBuildIndexesMinBlobBytes);
        }
    }
}

}
