#include "schema.h"

#include <util/generic/algorithm.h>
#include <util/generic/is_in.h>
#include <util/string/builder.h>
#include <util/string/join.h>

#include <functional>

namespace NKikimr::NSchemeShard {

bool TOlapOptionsDescription::ApplyUpdate(const TOlapOptionsUpdate& schemaUpdate, IErrorCollector& errors) {
    // The options that ALTER OBJECT ... SET (ACTION=RESET_OPTIONS, NAME=...) can name: the option is cleared, so
    // the columnshard falls back to its defaults. Resetting the class of a constructor clears its features too.
    struct TResettableOption {
        TVector<TStringBuf> Names;
        bool IsSet;
        std::function<void()> Reset;
    };
    const TVector<TResettableOption> resettableOptions = {
        {
            .Names = { "COMPACTION_PLANNER", "COMPACTION_PLANNER.CLASS_NAME" },
            .IsSet = schemaUpdate.GetCompactionPlannerConstructor().HasObject(),
            .Reset = [this] { CompactionPlannerConstructor = {}; },
        },
        {
            .Names = { "COMPACTION_RESOURCE_POOL" },
            .IsSet = schemaUpdate.GetCompactionResourcePool().has_value(),
            .Reset = [this] { CompactionResourcePool.reset(); },
        },
        {
            .Names = { "METADATA_MEMORY_MANAGER", "METADATA_MEMORY_MANAGER.CLASS_NAME" },
            .IsSet = schemaUpdate.GetMetadataManagerConstructor().HasObject(),
            .Reset = [this] { MetadataManagerConstructor = {}; },
        },
        {
            .Names = { "SCAN_READER_POLICY_NAME" },
            .IsSet = schemaUpdate.GetScanReaderPolicyName().has_value(),
            .Reset = [this] { ScanReaderPolicyName.reset(); },
        },
        {
            .Names = { "DEDUPLICATION_ENABLED" },
            .IsSet = schemaUpdate.GetDeduplicationEnabled().has_value(),
            .Reset = [this] { DeduplicationEnabled.reset(); },
        },
        {
            .Names = { "INSERT_OPTIONS" },
            .IsSet = schemaUpdate.GetInsertOptionsBuildIndexesEnabled().has_value() ||
                     schemaUpdate.GetInsertOptionsBuildIndexesMinBlobBytes().has_value(),
            .Reset = [this] { InsertOptions = {}; },
        },
        {
            .Names = { "CACHE_BLOBS_AFTER_WRITE" },
            .IsSet = schemaUpdate.GetCacheBlobsAfterWrite().has_value(),
            .Reset = [this] { CacheBlobsAfterWrite.reset(); },
        },
    };
    // every name is checked before anything is reset
    TVector<const TResettableOption*> optionsToReset;
    for (const TString& name : schemaUpdate.GetResetOptions()) {
        const auto* option = FindIfPtr(resettableOptions, [&](const TResettableOption& candidate) {
            return IsIn(candidate.Names, name);
        });
        if (!option) {
            TVector<TStringBuf> knownNames;
            for (const auto& known : resettableOptions) {
                knownNames.insert(knownNames.end(), known.Names.begin(), known.Names.end());
            }
            errors.AddError(NKikimrScheme::StatusInvalidParameter,
                TStringBuilder() << "unknown option '" << name << "'; known options: " << JoinSeq(", ", knownNames));
            return false;
        }
        if (option->IsSet) {
            errors.AddError(NKikimrScheme::StatusInvalidParameter, TStringBuilder() << "option " << name << " is both set and reset");
            return false;
        }
        optionsToReset.emplace_back(option);
    }
    for (const auto* option : optionsToReset) {
        option->Reset();
    }

    SchemeNeedActualization = schemaUpdate.GetSchemeNeedActualization();
    if (schemaUpdate.GetTieringNeedActualization()) {
        TieringNeedActualization = *schemaUpdate.GetTieringNeedActualization();
    }

    if (!!schemaUpdate.GetScanReaderPolicyName()) {
        ScanReaderPolicyName = *schemaUpdate.GetScanReaderPolicyName();
    }
    if (schemaUpdate.GetDeduplicationEnabled()) {
        DeduplicationEnabled = *schemaUpdate.GetDeduplicationEnabled();
    }
    if (schemaUpdate.GetCacheBlobsAfterWrite()) {
        CacheBlobsAfterWrite = *schemaUpdate.GetCacheBlobsAfterWrite();
    }
    if (schemaUpdate.GetCompactionPlannerConstructor().HasObject()) {
        CompactionPlannerConstructor = schemaUpdate.GetCompactionPlannerConstructor();
    }
    if (schemaUpdate.GetCompactionResourcePool()) {
        CompactionResourcePool = schemaUpdate.GetCompactionResourcePool();
    }
    if (schemaUpdate.GetMetadataManagerConstructor().HasObject()) {
        MetadataManagerConstructor = schemaUpdate.GetMetadataManagerConstructor();
    }
    if (schemaUpdate.GetInsertOptionsBuildIndexesEnabled()) {
        InsertOptions.BuildIndexesEnabled = *schemaUpdate.GetInsertOptionsBuildIndexesEnabled();
    }
    if (schemaUpdate.GetInsertOptionsBuildIndexesMinBlobBytes()) {
        InsertOptions.BuildIndexesMinBlobBytes = *schemaUpdate.GetInsertOptionsBuildIndexesMinBlobBytes();
    }
    return true;
}

void TOlapOptionsDescription::Parse(const NKikimrSchemeOp::TColumnTableSchema& tableSchema) {
    SchemeNeedActualization = tableSchema.GetOptions().GetSchemeNeedActualization();
    if (tableSchema.GetOptions().HasTieringNeedActualization()) {
        TieringNeedActualization = tableSchema.GetOptions().GetTieringNeedActualization();
    }

    if (tableSchema.GetOptions().HasScanReaderPolicyName()) {
        ScanReaderPolicyName = tableSchema.GetOptions().GetScanReaderPolicyName();
    }
    if (tableSchema.GetOptions().HasCompactionResourcePool()) {
        CompactionResourcePool = tableSchema.GetOptions().GetCompactionResourcePool();
    }
    if (tableSchema.GetOptions().HasDeduplicationEnabled()) {
        DeduplicationEnabled = tableSchema.GetOptions().GetDeduplicationEnabled();
    }
    if (tableSchema.GetOptions().HasCacheBlobsAfterWrite()) {
        CacheBlobsAfterWrite = tableSchema.GetOptions().GetCacheBlobsAfterWrite();
    }
    if (tableSchema.GetOptions().HasCompactionPlannerConstructor()) {
        YDB_LOG_VERIFY(CompactionPlannerConstructor.DeserializeFromProto(tableSchema.GetOptions().GetCompactionPlannerConstructor()));
    }
    if (tableSchema.GetOptions().HasMetadataManagerConstructor()) {
        YDB_LOG_VERIFY(MetadataManagerConstructor.DeserializeFromProto(tableSchema.GetOptions().GetMetadataManagerConstructor()));
    }
    if (tableSchema.GetOptions().HasInsertOptions()) {
        const auto& options = tableSchema.GetOptions().GetInsertOptions();
        if (options.HasBuildIndexesEnabled()) {
            InsertOptions.BuildIndexesEnabled = options.GetBuildIndexesEnabled();
        }
        if (options.HasBuildIndexesMinBlobBytes()) {
            InsertOptions.BuildIndexesMinBlobBytes = options.GetBuildIndexesMinBlobBytes();
        }
    }
}

void TOlapOptionsDescription::Serialize(NKikimrSchemeOp::TColumnTableSchema& tableSchema) const {
    tableSchema.MutableOptions()->SetSchemeNeedActualization(SchemeNeedActualization);
    if (TieringNeedActualization) {
        tableSchema.MutableOptions()->SetTieringNeedActualization(*TieringNeedActualization);
    }

    if (ScanReaderPolicyName) {
        tableSchema.MutableOptions()->SetScanReaderPolicyName(*ScanReaderPolicyName);
    }
    if (CompactionResourcePool) {
        tableSchema.MutableOptions()->SetCompactionResourcePool(*CompactionResourcePool);
    }
    if (DeduplicationEnabled) {
        tableSchema.MutableOptions()->SetDeduplicationEnabled(*DeduplicationEnabled);
    }
    if (CacheBlobsAfterWrite) {
        tableSchema.MutableOptions()->SetCacheBlobsAfterWrite(*CacheBlobsAfterWrite);
    }
    if (CompactionPlannerConstructor.HasObject()) {
        CompactionPlannerConstructor.SerializeToProto(*tableSchema.MutableOptions()->MutableCompactionPlannerConstructor());
    }
    if (MetadataManagerConstructor.HasObject()) {
        MetadataManagerConstructor.SerializeToProto(*tableSchema.MutableOptions()->MutableMetadataManagerConstructor());
    }
    if (InsertOptions.IsConfigured()) {
        auto& options = *tableSchema.MutableOptions()->MutableInsertOptions();
        if (InsertOptions.BuildIndexesEnabled) {
            options.SetBuildIndexesEnabled(*InsertOptions.BuildIndexesEnabled);
        }
        if (InsertOptions.BuildIndexesMinBlobBytes) {
            options.SetBuildIndexesMinBlobBytes(*InsertOptions.BuildIndexesMinBlobBytes);
        }
    }
}

bool TOlapOptionsDescription::ValidateForStore(const NKikimrSchemeOp::TColumnTableSchema& opSchema, IErrorCollector& /*errors*/) const {
    if (!opSchema.HasOptions()) {
        return true;
    }
    return true;
}

}
