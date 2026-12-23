#include <ydb/core/formats/arrow/save_load/loader.h>
#include <ydb/core/tx/columnshard/blobs_reader/task.h>
#include <ydb/core/tx/columnshard/counters/indexation.h>
#include <ydb/core/tx/columnshard/engines/portions/read_with_blobs.h>
#include <ydb/core/tx/columnshard/engines/portions/write_with_blobs.h>
#include <ydb/core/tx/columnshard/engines/portions/written.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/snapshot_scheme.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/column.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/data.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/abstract.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bloom/const.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bloom/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/splitter/batch_slice.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/record_batch.h>
#include <library/cpp/testing/unittest/registar.h>

#include <array>

namespace NKikimr::NOlap::NTest {

namespace {

constexpr ui32 PkColumnId = 1;
constexpr ui32 ValueColumnId = 2;
constexpr ui32 MinMaxIndexId = 1001;
constexpr ui32 BloomIndexId = 1002;
constexpr const char* MinMaxIndexMarker = "REUSE_MIN_MAX_INDEX_MARKER_v1";
constexpr const char* BloomIndexMarker = "REUSE_BLOOM_INDEX_MARKER_v1";
constexpr std::array<i32, 3> TestValueColumnData = { 10, 20, 30 };
constexpr i32 ExpectedMaxColumnValue = TestValueColumnData.back();

struct TTestSchemaOptions {
    bool WithMinMaxIndex = false;
    bool WithBloomIndex = false;
};

void FillDefaultSchemaProto(NKikimrSchemeOp::TColumnTableSchema& proto, const ui64 presetId) {
    const std::vector<NArrow::NTest::TTestColumn> columns = {
        NArrow::NTest::TTestColumn("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)),
        NArrow::NTest::TTestColumn("value", NScheme::TTypeInfo(NScheme::NTypeIds::Int32)),
    };
    *proto.MutableColumns()->Add() = columns[0].CreateColumn(PkColumnId);
    *proto.MutableColumns()->Add() = columns[1].CreateColumn(ValueColumnId);
    proto.AddKeyColumnNames("pk");
    proto.SetVersion(presetId);
}

ISnapshotSchema::TPtr MakeTestSchema(const ui64 presetId, const TTestSchemaOptions& options) {
    auto storages = TTestStoragesManager::GetInstance();
    auto cache = std::make_shared<TSchemaObjectsCache>();

    NKikimrSchemeOp::TColumnTableSchema proto;
    FillDefaultSchemaProto(proto, presetId);

    if (options.WithMinMaxIndex) {
        *proto.AddIndexes() = NIndexes::TIndexMetaContainer(
            std::make_shared<NIndexes::NMinMax::TIndexMeta>(MinMaxIndexId, "min_max_value", IStoragesManager::LocalMetadataStorageId, false,
                ValueColumnId, NIndexes::TReadDataExtractorContainer(std::make_shared<NIndexes::TDefaultDataExtractor>())))
                                  .SerializeToProto();
    }
    if (options.WithBloomIndex) {
        NIndexes::TRequestSettings bloomRequest;
        bloomRequest.FalsePositiveProbability = NIndexes::NDefaults::FalsePositiveProbability;
        *proto.AddIndexes() = NIndexes::TIndexMetaContainer(
            std::make_shared<NIndexes::TBloomIndexMeta>(BloomIndexId, "bloom_value", IStoragesManager::LocalMetadataStorageId, false,
                ValueColumnId, bloomRequest, NIndexes::TReadDataExtractorContainer(std::make_shared<NIndexes::TDefaultDataExtractor>()),
                NIndexes::IBitsStorageConstructor::GetDefault()))
                                  .SerializeToProto();
    }

    auto indexInfoOpt = TIndexInfo::BuildFromProto(presetId, proto, storages, cache);
    UNIT_ASSERT(indexInfoOpt);
    return std::make_shared<TSnapshotSchema>(cache->GetOrInsertIndexInfo(std::move(*indexInfoOpt)), TSnapshot(1, 1));
}

std::shared_ptr<arrow::RecordBatch> MakeTestBatch() {
    arrow::UInt64Builder pkBuilder;
    arrow::Int32Builder valueBuilder;
    UNIT_ASSERT(pkBuilder.AppendValues({ 1, 2, 3 }).ok());
    UNIT_ASSERT(valueBuilder.AppendValues({ TestValueColumnData[0], TestValueColumnData[1], TestValueColumnData[2] }).ok());
    auto schema = arrow::schema({ arrow::field("pk", arrow::uint64()), arrow::field("value", arrow::int32()) });
    return arrow::RecordBatch::Make(schema, 3, { pkBuilder.Finish().ValueOrDie(), valueBuilder.Finish().ValueOrDie() });
}

std::shared_ptr<arrow::RecordBatch> MakeTestBatch(const ui32 rowsCount) {
    arrow::UInt64Builder pkBuilder;
    arrow::Int32Builder valueBuilder;
    for (ui32 i = 0; i < rowsCount; ++i) {
        UNIT_ASSERT(pkBuilder.Append(i + 1).ok());
        UNIT_ASSERT(valueBuilder.Append(static_cast<i32>(i)).ok());
    }
    auto schema = arrow::schema({ arrow::field("pk", arrow::uint64()), arrow::field("value", arrow::int32()) });
    return arrow::RecordBatch::Make(schema, rowsCount, { pkBuilder.Finish().ValueOrDie(), valueBuilder.Finish().ValueOrDie() });
}

THashMap<ui32, std::vector<std::shared_ptr<IPortionDataChunk>>> BuildColumnChunks(
    const ISnapshotSchema::TPtr& schema, const std::shared_ptr<arrow::RecordBatch>& batch) {
    THashMap<ui32, std::vector<std::shared_ptr<IPortionDataChunk>>> chunks;
    for (const auto& field : batch->schema()->fields()) {
        const auto columnId = schema->GetColumnIdOptional(field->name());
        if (!columnId || schema->IsSpecialColumnId(*columnId)) {
            continue;
        }
        const int fieldIndex = batch->schema()->GetFieldIndex(field->name());
        UNIT_ASSERT(fieldIndex >= 0);
        const auto columnChunk = BuildColumnChunkFromArray(*schema, *columnId, batch->column(fieldIndex));
        UNIT_ASSERT(chunks.emplace(*columnId, std::vector<std::shared_ptr<IPortionDataChunk>>{ columnChunk }).second);
    }
    return chunks;
}

TWritePortionInfoWithBlobsResult BuildTestPortion(const ISnapshotSchema::TPtr& schema, const std::shared_ptr<arrow::RecordBatch>& batch,
    const THashMap<ui32, TString>& indexMarkers, const std::shared_ptr<NColumnShard::TSplitterCounters>& splitterCounters,
    const EPortionType type = EPortionType::Written) {
    auto storages = TTestStoragesManager::GetInstance();
    const auto entityChunks = BuildColumnChunks(schema, batch);

    std::shared_ptr<TDefaultSchemaDetails> schemaDetails(
        new TDefaultSchemaDetails(schema, std::make_shared<NArrow::NSplitter::TSerializationStats>()));
    TGeneralSerializedSlice slice(entityChunks, schemaDetails, splitterCounters);

    const NSplitter::TEntityGroups groups(
        NYDBTest::TControllers::GetColumnShardController()->GetBlobSplitSettings(), NBlobOperations::TGlobal::DefaultStorageId);

    THashMap<ui32, std::shared_ptr<IPortionDataChunk>> inplaceChunks;
    for (auto&& [indexId, marker] : indexMarkers) {
        inplaceChunks[indexId] =
            std::make_shared<NChunks::TPortionIndexChunk>(TChunkAddress(indexId, 0), batch->num_rows(), marker.size(), marker);
    }

    std::vector<TSplittedBlob> blobs;
    UNIT_ASSERT(slice.GroupBlobs(blobs, groups).IsSuccess());

    auto constructor = TWritePortionInfoWithBlobsConstructor::BuildByBlobs(std::move(blobs), inplaceChunks, TInternalPathId::FromRawValue(1),
        schema->GetVersion(), schema->GetSnapshot(), storages, type, schema->GetIndexInfo());

    NArrow::TFirstLastSpecialKeys primaryKeys(slice.GetFirstLastPKBatch(schema->GetIndexInfo().GetReplaceKey()));
    auto& portionCtor = constructor.GetPortionConstructor().MutablePortionConstructor();
    if (type == EPortionType::Written) {
        static_cast<TWrittenPortionInfoConstructor&>(portionCtor).SetInsertWriteId(TInsertWriteId(1));
    }
    portionCtor.SetPortionId(1);
    portionCtor.AddMetadata(*schema, 0, primaryKeys, std::nullopt);
    portionCtor.MutableMeta().SetTierName(IStoragesManager::DefaultStorageId);
    portionCtor.MutableMeta().SetCompactionLevel(0);

    return TWritePortionInfoWithBlobsResult(std::move(constructor));
}

void FillReadBlobs(TWritePortionInfoWithBlobsResult& portion, NBlobOperations::NRead::TCompositeReadBlobs& blobs) {
    for (auto& blob : portion.MutableBlobs()) {
        const TString& data = blob.GetResultBlob();
        for (auto&& chunkAddress : blob.GetChunks()) {
            const auto* recordInfo = portion.GetPortionResult().GetRecordPointer(chunkAddress);
            YDB_LOG_VERIFY(recordInfo);
            const auto range = portion.GetPortionResult().RestoreBlobRange(recordInfo->GetBlobRange());
            blobs.Add(IStoragesManager::DefaultStorageId, range, data.substr(range.Offset, range.Size));
        }
    }
}

TString GetInplaceIndexData(const TWritePortionInfoWithBlobsResult& result, const ui32 indexId) {
    for (auto&& index : result.GetPortionResult().GetIndexesVerified()) {
        if (index.GetIndexId() != indexId) {
            continue;
        }
        if (const auto* data = index.GetBlobDataOptional()) {
            return *data;
        }
    }
    UNIT_ASSERT_C(false, "inplace index not found: " + ::ToString(indexId));
    return "";
}

void CheckMinMaxIndexValues(const ISnapshotSchema::TPtr& schema, const TString& indexData) {
    const auto dataType = schema->GetFieldByColumnIdOptional(ValueColumnId)->type();
    const auto minmax = NArrow::NAccessor::TMinMax::FromBinaryString(indexData, dataType);
    UNIT_ASSERT_VALUES_EQUAL(std::static_pointer_cast<arrow::Int32Scalar>(minmax.Min())->value, TestValueColumnData.front());
    UNIT_ASSERT_VALUES_EQUAL(std::static_pointer_cast<arrow::Int32Scalar>(minmax.Max())->value, ExpectedMaxColumnValue);
}

std::shared_ptr<NColumnShard::TSplitterCounters> MakeSplitterCounters() {
    return std::make_shared<NColumnShard::TIndexationCounters>("test")->SplitterCounters;
}

void FinalizeWritePortion(TWritePortionInfoWithBlobsResult& portion, const TSnapshot& snapshot = TSnapshot(1, 1)) {
    portion.RegisterFakeBlobIds();
    portion.FinalizePortionConstructor(snapshot);
}

std::optional<TWritePortionInfoWithBlobsResult> RunSyncPortion(TWritePortionInfoWithBlobsResult& writePortion,
    const ISnapshotSchema::TPtr& schemaFrom, const ISnapshotSchema::TPtr& schemaTo, const TString& targetTier,
    const std::shared_ptr<NColumnShard::TSplitterCounters>& splitterCounters) {
    NBlobOperations::NRead::TCompositeReadBlobs blobs;
    FillReadBlobs(writePortion, blobs);

    auto readPortion = TReadPortionInfoWithBlobs::RestorePortion(writePortion.GetPortionResult(), blobs, schemaFrom->GetIndexInfo());
    return TReadPortionInfoWithBlobs::SyncPortion(
        std::move(readPortion), schemaFrom, schemaTo, targetTier, TTestStoragesManager::GetInstance(), splitterCounters);
}

bool IsMemoryTierAvailable() {
    return TTestStoragesManager::GetInstance()->GetOperatorOptional(IStoragesManager::MemoryStorageId) != nullptr;
}

ISnapshotSchema::TPtr MakeSchemaWithExtraColumn(
    const ui64 version, const std::optional<ui64> writeDefault, const std::optional<ui64> createdDefault, const bool notNull = false) {
    auto storages = TTestStoragesManager::GetInstance();
    auto cache = std::make_shared<TSchemaObjectsCache>();
    NKikimrSchemeOp::TColumnTableSchema proto;
    FillDefaultSchemaProto(proto, version);
    auto* extra = proto.AddColumns();
    *extra = NArrow::NTest::TTestColumn("extra", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)).CreateColumn(3);
    extra->SetNotNull(notNull);
    if (writeDefault) {
        extra->MutableDefaultValue()->MutableScalar()->SetUint64(*writeDefault);
    }
    if (createdDefault) {
        extra->MutableCreatedDefaultValue()->MutableScalar()->SetUint64(*createdDefault);
    }
    auto indexInfoOpt = TIndexInfo::BuildFromProto(version, proto, storages, cache);
    UNIT_ASSERT(indexInfoOpt);
    return std::make_shared<TSnapshotSchema>(cache->GetOrInsertIndexInfo(std::move(*indexInfoOpt)), TSnapshot(1, 1));
}

bool PortionHasColumn(const TWritePortionInfoWithBlobsResult& portion, const ui32 columnId) {
    for (const auto& record : portion.GetPortionResult().GetRecordsVerified()) {
        if (record.GetColumnId() == columnId) {
            return true;
        }
    }
    return false;
}

std::optional<std::vector<std::optional<ui64>>> ReadStoredUint64Column(
    TWritePortionInfoWithBlobsResult& portion, const ISnapshotSchema::TPtr& schema, const ui32 columnId) {
    if (!PortionHasColumn(portion, columnId)) {
        return std::nullopt;
    }
    NBlobOperations::NRead::TCompositeReadBlobs blobs;
    FillReadBlobs(portion, blobs);
    auto readPortion = TReadPortionInfoWithBlobs::RestorePortion(portion.GetPortionResult(), blobs, schema->GetIndexInfo());
    const auto chunks = readPortion.GetEntityChunks(columnId);
    UNIT_ASSERT(!chunks.empty());
    auto loader = schema->GetColumnLoaderVerified(columnId);
    std::vector<std::optional<ui64>> values;
    for (const auto& chunk : chunks) {
        auto array =
            loader->ApplyVerified(chunk->GetData(), chunk->GetRecordsCountVerified(), std::nullopt, chunk->GetAdditionalAccessorDataOptional());
        for (ui32 i = 0; i < array->GetRecordsCount(); ++i) {
            const auto scalar = array->GetScalar(i);
            if (!scalar || !scalar->is_valid) {
                values.emplace_back(std::nullopt);
            } else {
                values.emplace_back(std::static_pointer_cast<arrow::UInt64Scalar>(scalar)->value);
            }
        }
    }
    return values;
}

std::shared_ptr<arrow::RecordBatch> MakeBatchWithExtra(const std::vector<std::optional<ui64>>& extra) {
    arrow::UInt64Builder pkBuilder;
    arrow::Int32Builder valueBuilder;
    arrow::UInt64Builder extraBuilder;
    for (ui32 i = 0; i < extra.size(); ++i) {
        UNIT_ASSERT(pkBuilder.Append(i + 1).ok());
        UNIT_ASSERT(valueBuilder.Append(static_cast<i32>(10 * (i + 1))).ok());
        if (extra[i]) {
            UNIT_ASSERT(extraBuilder.Append(*extra[i]).ok());
        } else {
            UNIT_ASSERT(extraBuilder.AppendNull().ok());
        }
    }
    auto schema =
        arrow::schema({ arrow::field("pk", arrow::uint64()), arrow::field("value", arrow::int32()), arrow::field("extra", arrow::uint64()) });
    return arrow::RecordBatch::Make(
        schema, extra.size(), { pkBuilder.Finish().ValueOrDie(), valueBuilder.Finish().ValueOrDie(), extraBuilder.Finish().ValueOrDie() });
}

TWritePortionInfoWithBlobsResult SyncChecked(
    TWritePortionInfoWithBlobsResult& source, const ISnapshotSchema::TPtr& from, const ISnapshotSchema::TPtr& to) {
    auto synced = RunSyncPortion(source, from, to, IStoragesManager::DefaultStorageId, MakeSplitterCounters());
    UNIT_ASSERT(synced);
    FinalizeWritePortion(*synced);
    return std::move(*synced);
}

}   // namespace

Y_UNIT_TEST_SUITE(TReuseIndexChunksTests) {
    Y_UNIT_TEST(PlacesInplaceIndexChunk) {
        const auto schema = MakeTestSchema(1, { .WithMinMaxIndex = true });
        const auto batch = MakeTestBatch();
        const TString marker(MinMaxIndexMarker);

        TIndexInfo::TSecondaryData secondaryData;
        std::vector<std::shared_ptr<IPortionDataChunk>> chunks = {
            std::make_shared<NChunks::TPortionIndexChunk>(TChunkAddress(MinMaxIndexId, 0), batch->num_rows(), marker.size(), marker),
        };

        const auto status = schema->GetIndexInfo().ReuseIndexChunks(std::move(chunks), MinMaxIndexId, TTestStoragesManager::GetInstance(),
            batch->num_rows(), IStoragesManager::DefaultStorageId, secondaryData);
        UNIT_ASSERT(status.Ok());

        const auto& inplace = secondaryData.GetSecondaryInplaceData();
        UNIT_ASSERT_EQUAL(inplace.size(), 1u);
        UNIT_ASSERT(inplace.contains(MinMaxIndexId));
        UNIT_ASSERT_VALUES_EQUAL(inplace.at(MinMaxIndexId)->GetData(), marker);
    }
}

Y_UNIT_TEST_SUITE(TSyncPortion) {
    Y_UNIT_TEST(CompactedPortionBecomesVisibleAtRewriteCommit) {
        const auto from = MakeTestSchema(1, {});
        const auto to = MakeTestSchema(2, {});
        const auto counters = MakeSplitterCounters();
        auto source = BuildTestPortion(from, MakeTestBatch(), {}, counters, EPortionType::Compacted);
        FinalizeWritePortion(source);

        auto replacement = RunSyncPortion(source, from, to, IStoragesManager::DefaultStorageId, counters);
        UNIT_ASSERT(replacement);
        replacement->GetPortionConstructor().MutablePortionConstructor().SetPortionId(2);
        FinalizeWritePortion(*replacement, TSnapshot(1, 3));

        const auto& portion = replacement->GetPortionResult().GetPortionInfo();
        UNIT_ASSERT(!portion.IsVisible(TSnapshot(1, 2)));
        UNIT_ASSERT(portion.IsVisible(TSnapshot(1, 3)));
    }
}

Y_UNIT_TEST_SUITE(TSyncPortionIndexReuseTests) {
    Y_UNIT_TEST(TierChangeReusesMinMaxIndex) {
        if (!IsMemoryTierAvailable()) {
            return;
        }

        const auto schema = MakeTestSchema(1, { .WithMinMaxIndex = true });
        const auto batch = MakeTestBatch();
        const auto splitterCounters = MakeSplitterCounters();

        auto writePortion = BuildTestPortion(schema, batch, { { MinMaxIndexId, MinMaxIndexMarker } }, splitterCounters);
        FinalizeWritePortion(writePortion);

        auto syncResult = RunSyncPortion(writePortion, schema, schema, IStoragesManager::MemoryStorageId, splitterCounters);

        UNIT_ASSERT(syncResult);
        FinalizeWritePortion(*syncResult);
        UNIT_ASSERT_VALUES_EQUAL(syncResult->GetPortionResult().GetPortionInfo().GetTierNameDef(IStoragesManager::DefaultStorageId),
            IStoragesManager::MemoryStorageId);
        UNIT_ASSERT_VALUES_EQUAL(GetInplaceIndexData(*syncResult, MinMaxIndexId), MinMaxIndexMarker);
    }

    Y_UNIT_TEST(DifferentSchemaReusesCompatibleBloomIndex) {
        const auto schemaFrom = MakeTestSchema(1, { .WithBloomIndex = true });
        const auto schemaTo = MakeTestSchema(2, { .WithBloomIndex = true });
        const auto batch = MakeTestBatch();
        const auto splitterCounters = MakeSplitterCounters();

        auto writePortion = BuildTestPortion(schemaFrom, batch, { { BloomIndexId, BloomIndexMarker } }, splitterCounters);
        FinalizeWritePortion(writePortion);

        auto syncResult = RunSyncPortion(writePortion, schemaFrom, schemaTo, IStoragesManager::DefaultStorageId, splitterCounters);

        UNIT_ASSERT(syncResult);
        FinalizeWritePortion(*syncResult);
        UNIT_ASSERT_VALUES_EQUAL(GetInplaceIndexData(*syncResult, BloomIndexId), BloomIndexMarker);
    }

    Y_UNIT_TEST(DifferentSchemaRebuildsIncompatibleMinMaxIndex) {
        const auto schemaFrom = MakeTestSchema(1, { .WithMinMaxIndex = true });
        const auto schemaTo = MakeTestSchema(2, { .WithMinMaxIndex = true });
        const auto batch = MakeTestBatch();
        const auto splitterCounters = MakeSplitterCounters();

        auto writePortion = BuildTestPortion(schemaFrom, batch, { { MinMaxIndexId, MinMaxIndexMarker } }, splitterCounters);
        FinalizeWritePortion(writePortion);

        auto syncResult = RunSyncPortion(writePortion, schemaFrom, schemaTo, IStoragesManager::DefaultStorageId, splitterCounters);

        UNIT_ASSERT(syncResult);
        FinalizeWritePortion(*syncResult);
        const TString indexData = GetInplaceIndexData(*syncResult, MinMaxIndexId);
        UNIT_ASSERT_VALUES_UNEQUAL(indexData, MinMaxIndexMarker);
        CheckMinMaxIndexValues(schemaTo, indexData);
    }

    Y_UNIT_TEST(MissingIndexChunksRebuildsIndex) {
        const auto schemaFrom = MakeTestSchema(1, { .WithMinMaxIndex = true });
        const auto schemaTo = MakeTestSchema(2, { .WithMinMaxIndex = true });
        const auto batch = MakeTestBatch();
        const auto splitterCounters = MakeSplitterCounters();

        auto writePortion = BuildTestPortion(schemaFrom, batch, {}, splitterCounters);
        FinalizeWritePortion(writePortion);

        auto syncResult = RunSyncPortion(writePortion, schemaFrom, schemaTo, IStoragesManager::DefaultStorageId, splitterCounters);

        UNIT_ASSERT(syncResult);
        FinalizeWritePortion(*syncResult);
        const TString indexData = GetInplaceIndexData(*syncResult, MinMaxIndexId);
        UNIT_ASSERT_VALUES_UNEQUAL(indexData, MinMaxIndexMarker);
        CheckMinMaxIndexValues(schemaTo, indexData);
    }

    // ReuseIndexChunks rejects index blobs above MaxBlobSize; SyncPortion must rebuild via AppendIndex.
    Y_UNIT_TEST(OversizedIndexFallsBackToRebuild) {
        const auto schemaFrom = MakeTestSchema(1, { .WithMinMaxIndex = true });
        const auto schemaTo = MakeTestSchema(2, { .WithMinMaxIndex = true });
        const auto batch = MakeTestBatch();
        const auto splitterCounters = MakeSplitterCounters();
        const auto storages = TTestStoragesManager::GetInstance();
        const auto maxBlobSize =
            storages->GetOperatorVerified(IStoragesManager::LocalMetadataStorageId)->GetBlobSplitSettings().GetMaxBlobSize();
        const TString hugeMarker(maxBlobSize + 1024, 'X');

        auto writePortion = BuildTestPortion(schemaFrom, batch, { { MinMaxIndexId, hugeMarker } }, splitterCounters);
        FinalizeWritePortion(writePortion);

        auto syncResult = RunSyncPortion(writePortion, schemaFrom, schemaTo, IStoragesManager::DefaultStorageId, splitterCounters);

        UNIT_ASSERT(syncResult);
        FinalizeWritePortion(*syncResult);
        const TString indexData = GetInplaceIndexData(*syncResult, MinMaxIndexId);
        UNIT_ASSERT_VALUES_UNEQUAL(indexData, hugeMarker);
        CheckMinMaxIndexValues(schemaTo, indexData);
    }

    Y_UNIT_TEST(MixedIndexesPartialReuse) {
        const TTestSchemaOptions options{ .WithMinMaxIndex = true, .WithBloomIndex = true };
        const auto schemaFrom = MakeTestSchema(1, options);
        const auto schemaTo = MakeTestSchema(2, options);
        const auto batch = MakeTestBatch();
        const auto splitterCounters = MakeSplitterCounters();

        auto writePortion =
            BuildTestPortion(schemaFrom, batch, { { MinMaxIndexId, MinMaxIndexMarker }, { BloomIndexId, BloomIndexMarker } }, splitterCounters);
        FinalizeWritePortion(writePortion);

        auto syncResult = RunSyncPortion(writePortion, schemaFrom, schemaTo, IStoragesManager::DefaultStorageId, splitterCounters);

        UNIT_ASSERT(syncResult);
        FinalizeWritePortion(*syncResult);
        const TString minMaxIndexData = GetInplaceIndexData(*syncResult, MinMaxIndexId);
        UNIT_ASSERT_VALUES_UNEQUAL(minMaxIndexData, MinMaxIndexMarker);
        CheckMinMaxIndexValues(schemaTo, minMaxIndexData);
        UNIT_ASSERT_VALUES_EQUAL(GetInplaceIndexData(*syncResult, BloomIndexId), BloomIndexMarker);
    }

    Y_UNIT_TEST(AbsentColumnMaterializedOnlyWhenFillDiffers) {
        const auto source = MakeTestSchema(1, {});
        const auto sameFill = MakeSchemaWithExtraColumn(2, 5, 5);
        const auto changedFill = MakeSchemaWithExtraColumn(3, 9, 5);
        const auto batch = MakeTestBatch();
        const auto splitterCounters = MakeSplitterCounters();
        auto writePortion = BuildTestPortion(source, batch, {}, splitterCounters);
        FinalizeWritePortion(writePortion);

        auto same = RunSyncPortion(writePortion, source, sameFill, IStoragesManager::DefaultStorageId, splitterCounters);
        UNIT_ASSERT(same);
        FinalizeWritePortion(*same);
        UNIT_ASSERT(!PortionHasColumn(*same, 3));

        auto changed = RunSyncPortion(writePortion, source, changedFill, IStoragesManager::DefaultStorageId, splitterCounters);
        UNIT_ASSERT(changed);
        FinalizeWritePortion(*changed);
        UNIT_ASSERT(PortionHasColumn(*changed, 3));
        const auto stored = ReadStoredUint64Column(*changed, changedFill, 3);
        UNIT_ASSERT(stored);
        UNIT_ASSERT_VALUES_EQUAL(stored->size(), 3u);
        for (const auto& value : *stored) {
            UNIT_ASSERT(value);
            UNIT_ASSERT_VALUES_EQUAL(*value, 5u);
        }
    }
}

Y_UNIT_TEST_SUITE(TDefaultPortionActualization) {
    Y_UNIT_TEST(AbsentFillChunksFitChunkIndex) {
        const ui32 recordsCount = 200000;
        const auto fill = std::make_shared<arrow::StringScalar>(std::string(1 << 20, 'x'));
        const auto chunks = ISnapshotSchema::BuildAbsentColumnChunks(arrow::utf8(), fill, recordsCount);
        UNIT_ASSERT_LE(chunks.size(), (ui64)std::numeric_limits<ui16>::max() + 1);
        ui64 total = 0;
        for (auto&& chunk : chunks) {
            total += chunk->GetRecordsCount();
        }
        UNIT_ASSERT_VALUES_EQUAL(total, recordsCount);
    }

    Y_UNIT_TEST(MultiChunkFillIsMaterialized) {
        const ui32 recordsCount = 300000;
        const auto from = MakeSchemaWithExtraColumn(1, 5, 5);
        const auto to = MakeSchemaWithExtraColumn(2, 9, 5);
        auto portion = BuildTestPortion(from, MakeTestBatch(recordsCount), {}, MakeSplitterCounters());
        FinalizeWritePortion(portion);
        auto synced = SyncChecked(portion, from, to);
        ui32 chunksCount = 0;
        for (const auto& record : synced.GetPortionResult().GetRecordsVerified()) {
            if (record.GetColumnId() == 3) {
                ++chunksCount;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(chunksCount, 3u);
        const auto stored = ReadStoredUint64Column(synced, to, 3);
        UNIT_ASSERT(stored);
        UNIT_ASSERT_VALUES_EQUAL(stored->size(), recordsCount);
        for (const auto& value : *stored) {
            UNIT_ASSERT(value);
            UNIT_ASSERT_VALUES_EQUAL(*value, 5u);
        }
    }

    Y_UNIT_TEST(SameFillStaysAbsent) {
        const auto from = MakeSchemaWithExtraColumn(1, 5, 5);
        const auto to = MakeSchemaWithExtraColumn(2, 5, 5);
        auto portion = BuildTestPortion(from, MakeTestBatch(), {}, MakeSplitterCounters());
        FinalizeWritePortion(portion);
        auto synced = SyncChecked(portion, from, to);
        UNIT_ASSERT(!ReadStoredUint64Column(synced, to, 3));
    }

    Y_UNIT_TEST(PortionDefaultIsMaterializedNotTargetDefault) {
        const auto from = MakeSchemaWithExtraColumn(1, 5, 5);
        const auto to = MakeSchemaWithExtraColumn(2, 9, 5);
        auto portion = BuildTestPortion(from, MakeTestBatch(), {}, MakeSplitterCounters());
        FinalizeWritePortion(portion);
        auto synced = SyncChecked(portion, from, to);
        const auto stored = ReadStoredUint64Column(synced, to, 3);
        UNIT_ASSERT(stored);
        for (const auto& value : *stored) {
            UNIT_ASSERT_VALUES_EQUAL(*value, 5u);
        }
    }

    Y_UNIT_TEST(CreatedDefaultIsMaterializedWhenPortionPredatesColumn) {
        const auto from = MakeTestSchema(1, {});
        const auto to = MakeSchemaWithExtraColumn(2, 9, 5);
        auto portion = BuildTestPortion(from, MakeTestBatch(), {}, MakeSplitterCounters());
        FinalizeWritePortion(portion);
        auto synced = SyncChecked(portion, from, to);
        const auto stored = ReadStoredUint64Column(synced, to, 3);
        UNIT_ASSERT(stored);
        for (const auto& value : *stored) {
            UNIT_ASSERT_VALUES_EQUAL(*value, 5u);
        }
    }

    Y_UNIT_TEST(EqualCreatedDefaultStaysAbsent) {
        const auto from = MakeTestSchema(1, {});
        const auto to = MakeSchemaWithExtraColumn(2, 5, 5);
        auto portion = BuildTestPortion(from, MakeTestBatch(), {}, MakeSplitterCounters());
        FinalizeWritePortion(portion);
        auto synced = SyncChecked(portion, from, to);
        UNIT_ASSERT(!ReadStoredUint64Column(synced, to, 3));
    }

    Y_UNIT_TEST(AddedColumnWithoutDefaultStaysAbsent) {
        const auto from = MakeTestSchema(1, {});
        const auto to = MakeSchemaWithExtraColumn(2, std::nullopt, std::nullopt);
        auto portion = BuildTestPortion(from, MakeTestBatch(), {}, MakeSplitterCounters());
        FinalizeWritePortion(portion);
        auto synced = SyncChecked(portion, from, to);
        UNIT_ASSERT(!ReadStoredUint64Column(synced, to, 3));
    }

    Y_UNIT_TEST(DropDefaultMaterializesOldFill) {
        const auto from = MakeSchemaWithExtraColumn(1, 5, 5);
        const auto to = MakeSchemaWithExtraColumn(2, std::nullopt, 5);
        auto portion = BuildTestPortion(from, MakeTestBatch(), {}, MakeSplitterCounters());
        FinalizeWritePortion(portion);
        auto synced = SyncChecked(portion, from, to);
        const auto stored = ReadStoredUint64Column(synced, to, 3);
        UNIT_ASSERT(stored);
        for (const auto& value : *stored) {
            UNIT_ASSERT_VALUES_EQUAL(*value, 5u);
        }
    }

    Y_UNIT_TEST(ExplicitValueSurvivesTargetDefaultChange) {
        const auto from = MakeSchemaWithExtraColumn(1, 5, 5);
        const auto to = MakeSchemaWithExtraColumn(2, 99, 5);
        auto portion = BuildTestPortion(from, MakeBatchWithExtra({ 11, 22, 33 }), {}, MakeSplitterCounters());
        FinalizeWritePortion(portion);
        auto synced = SyncChecked(portion, from, to);
        const auto stored = ReadStoredUint64Column(synced, to, 3);
        UNIT_ASSERT(stored);
        UNIT_ASSERT_VALUES_EQUAL(*(*stored)[0], 11u);
        UNIT_ASSERT_VALUES_EQUAL(*(*stored)[1], 22u);
        UNIT_ASSERT_VALUES_EQUAL(*(*stored)[2], 33u);
    }

    Y_UNIT_TEST(ExplicitNullSurvivesTargetDefaultChange) {
        const auto from = MakeSchemaWithExtraColumn(1, 5, 5);
        const auto to = MakeSchemaWithExtraColumn(2, 7, 5);
        auto portion = BuildTestPortion(from, MakeBatchWithExtra({ std::nullopt, std::nullopt, std::nullopt }), {}, MakeSplitterCounters());
        FinalizeWritePortion(portion);
        auto synced = SyncChecked(portion, from, to);
        const auto stored = ReadStoredUint64Column(synced, to, 3);
        UNIT_ASSERT(stored);
        for (const auto& value : *stored) {
            UNIT_ASSERT(!value);
        }
    }
}

Y_UNIT_TEST_SUITE(TDefaultWriteValidation) {
    Y_UNIT_TEST(NotNullDefaultColumnRejectsExplicitNull) {
        const auto schema = MakeSchemaWithExtraColumn(1, 5, 5, true);
        const auto withNull = MakeBatchWithExtra({ 1, std::nullopt, 3 });
        for (const auto mType :
            { NEvWrite::EModificationType::Upsert, NEvWrite::EModificationType::Insert, NEvWrite::EModificationType::Replace }) {
            const auto prepared = schema->PrepareForModification(withNull, mType);
            UNIT_ASSERT(prepared.IsFail());
            UNIT_ASSERT_STRING_CONTAINS(prepared.GetErrorMessage(), "null data for not null column 'extra'");
        }
        UNIT_ASSERT(schema->PrepareForModification(MakeBatchWithExtra({ 1, 2, 3 }), NEvWrite::EModificationType::Upsert).IsSuccess());
    }

    Y_UNIT_TEST(NullableDefaultColumnKeepsExplicitNull) {
        const auto schema = MakeSchemaWithExtraColumn(1, 5, 5);
        const auto prepared = schema->PrepareForModification(MakeBatchWithExtra({ 1, std::nullopt, 3 }), NEvWrite::EModificationType::Upsert);
        UNIT_ASSERT_C(prepared.IsSuccess(), prepared.GetErrorMessage());
    }
}

}   // namespace NKikimr::NOlap::NTest
