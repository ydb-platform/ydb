#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/direct_builder.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/ut_common/ut_helpers.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tablet_flat/test/libs/table/test_dbase.h>
#include <ydb/core/tablet_flat/test/libs/table/test_envs.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/db_wrapper.h>
#include <ydb/core/tx/columnshard/engines/global_dictionary.h>
#include <ydb/core/tx/columnshard/engines/portions/write_with_blobs.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/column.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/data.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>
#include <ydb/core/tx/columnshard/test_helper/portion_test_helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <library/cpp/testing/unittest/registar.h>

#include <map>

namespace NKikimr::NOlap::NTest {
namespace {

namespace NSubColumns = NArrow::NAccessor::NSubColumns;
using TArray = NArrow::NAccessor::IChunkedArray;
using TSubColumnsMetadata = NArrow::NAccessor::TSubColumnsAccessorData;
using TSchema = NColumnShard::Schema;

struct TTestSchema: NIceDb::Schema {
    using TTables = SchemaTables<TSchema::DictionaryEntries, TSchema::DictionaryLookup, TSchema::DictionaryMetadata>;
};

class TTestDb {
public:
    NTable::NTest::TDbExec Storage;

    TTestDb() {
        Storage.Begin();
        NIceDb::TNiceDb(Database()).Materialize<TTestSchema>();
        Storage.Commit();
    }

    NTable::TDatabase& Database() {
        return *Storage.operator->();
    }
};

struct TTestDictionaryMetadata: NArrow::NAccessor::IAdditionalAccessorData {
    std::optional<NArrow::NAccessor::TDictionaryRequest> Request;
    ui64 DictionaryId = 0;
    std::vector<ui64> EntityIds;
    mutable ui32 BindCalls = 0;

    std::optional<NKikimrArrowAccessorProto::TAdditionalAccessorData> SerializeToProto() const override {
        return std::nullopt;
    }

    std::optional<NArrow::NAccessor::TDictionaryRequest> GetDictionaryRequest() const override {
        return Request;
    }

    TConclusion<std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData>> BindDictionary(
        const ui64 dictionaryId, const std::vector<ui64>& entityIds) const override {
        ++BindCalls;
        if (!Request || entityIds.size() != Request->Values.size()) {
            return TConclusionStatus::Fail("Unexpected dictionary entity IDs count");
        }
        auto result = std::make_shared<TTestDictionaryMetadata>();
        result->DictionaryId = dictionaryId;
        result->EntityIds = entityIds;
        return std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData>(std::move(result));
    }
};

NKikimrConfig::TColumnShardConfig MakeConfig(const ui64 maxBytes, const ui64 maxEntries) {
    NKikimrConfig::TColumnShardConfig config;
    config.SetGlobalDictionaryMaxSizeBytes(maxBytes);
    config.SetGlobalDictionaryMaxEntriesCount(maxEntries);
    return config;
}

void AssertReady(const TConclusion<bool>& result) {
    UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
    UNIT_ASSERT(*result);
}

constexpr ui32 PkColumnId = 1;
constexpr ui32 JsonColumnId = 2;
constexpr ui32 LocalColumnId = 3;
constexpr ui32 BlobIndexId = 1001;
constexpr ui32 InplaceIndexId = 1002;
constexpr ui32 Rows = 40;
constexpr ui32 FirstChunkRows = 32;
const TString PkPayload = "unchanged-pk";
const TString LocalPayload = "unchanged-local-column";
const TString BlobIndexPayload = "unchanged-blob-index";
const TString InplaceIndexPayload = "unchanged-inplace-index";
const NGlobalDictionary::TDictionaryIds DefaultDictionaryIds = { { 1, { { JsonColumnId, 1 } } } };

NSubColumns::TSettings Settings() {
    NSubColumns::TSettings settings;
    settings.SetFormatVersion(2);
    settings.SetDenseEncodingVersion(1);
    settings.SetEnableNativeColumns(false);
    settings.SetDictionaryUniqueFraction(0);
    return settings;
}

TString Letters(ui32 seed, const ui32 size) {
    TString result;
    result.reserve(size);
    for (ui32 i = 0; i < size; ++i) {
        seed = seed * 1664525u + 1013904223u;
        result += 'a' + ((seed >> 16) % 26);
    }
    return result;
}

NArrow::NAccessor::TChunkConstructionData Context(const ui32 rows) {
    return { rows, nullptr, arrow::binary(), NArrow::NSerialization::TSerializerContainer::GetDefaultSerializer() };
}

ISnapshotSchema::TPtr MakeSchema(const ui64 version) {
    NKikimrSchemeOp::TColumnTableSchema proto;
    const std::vector<NArrow::NTest::TTestColumn> columns = { NArrow::NTest::TTestColumn("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)),
        NArrow::NTest::TTestColumn("json", NScheme::TTypeInfo(NScheme::NTypeIds::JsonDocument)),
        NArrow::NTest::TTestColumn("local", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)) };
    for (ui32 i = 0; i < columns.size(); ++i) {
        *proto.AddColumns() = columns[i].CreateColumn(i + 1);
    }
    proto.AddKeyColumnNames("pk");
    proto.SetVersion(version);
    for (const auto& [id, storage] : std::vector<std::pair<ui32, TString>>{
             { BlobIndexId, IStoragesManager::DefaultStorageId }, { InplaceIndexId, IStoragesManager::LocalMetadataStorageId } }) {
        *proto.AddIndexes() = NIndexes::TIndexMetaContainer(
            std::make_shared<NIndexes::NMinMax::TIndexMeta>(id, TStringBuilder() << "index_" << id, storage, false, PkColumnId,
                NIndexes::TReadDataExtractorContainer(std::make_shared<NIndexes::TDefaultDataExtractor>())))
                                  .SerializeToProto();
    }
    auto cache = std::make_shared<TSchemaObjectsCache>();
    auto indexInfo = TIndexInfo::BuildFromProto(1, proto, TTestStoragesManager::GetInstance(), cache);
    UNIT_ASSERT(indexInfo);
    return std::make_shared<TSnapshotSchema>(cache->GetOrInsertIndexInfo(std::move(*indexInfo)), TSnapshot(1, 1));
}

struct TFixture {
    const ISnapshotSchema::TPtr Schema;
    const NSubColumns::TSettings Config;
    const TString Path;
    std::shared_ptr<TArray> Original;
    std::vector<NArrow::NAccessor::TBlobWithAdditionalAccessorData> Serialized;
    std::unique_ptr<TWritePortionInfoWithBlobsResult> Portion;

    explicit TFixture(const ui32 pathSeed = 1, const ui64 schemaVersion = 1)
        : Schema(MakeSchema(schemaVersion))
        , Config(Settings())
        , Path(TStringBuilder() << '"' << Letters(pathSeed, 2048) << '"')
    {
        NSubColumns::TDataBuilder builder(arrow::binary(), Config);
        for (ui32 row = 0; row < Rows; ++row) {
            const TString json = TStringBuilder() << '"' << Letters(row + 10, 512) << '"';
            auto encoded = NBinaryJson::SerializeToBinaryJson(json);
            UNIT_ASSERT(std::holds_alternative<NBinaryJson::TBinaryJson>(encoded));
            builder.AddKV(Path, std::get<NBinaryJson::TBinaryJson>(encoded));
            builder.StartNextRecord();
        }
        Original = builder.Finish();
        std::vector<std::shared_ptr<IPortionDataChunk>> jsonChunks;
        const NSubColumns::TConstructor constructor(Config);
        for (const auto& [offset, count] :
            std::vector<std::pair<ui32, ui32>>{ { 0, FirstChunkRows }, { FirstChunkRows, Rows - FirstChunkRows } }) {
            const auto array = Original->ISlice(offset, count);
            Serialized.emplace_back(constructor.SerializeToBlobAndMeta(array, Context(count)));
            jsonChunks.emplace_back(MakeColumn(JsonColumnId, jsonChunks.size(), array, Serialized.back().Blob, Serialized.back().Meta));
        }
        arrow::UInt64Builder plain;
        for (ui32 row = 0; row < Rows; ++row) {
            UNIT_ASSERT(plain.Append(row).ok());
        }
        const auto plainArray = std::make_shared<NArrow::NAccessor::TTrivialArray>(plain.Finish().ValueOrDie());
        auto blobIndex = std::make_shared<NChunks::TPortionIndexChunk>(TChunkAddress(BlobIndexId, 0), Rows, 73, BlobIndexPayload);
        auto inplaceIndex = std::make_shared<NChunks::TPortionIndexChunk>(TChunkAddress(InplaceIndexId, 0), Rows, 79, InplaceIndexPayload);
        std::vector<TSplittedBlob> blobs;
        blobs.emplace_back(IStoragesManager::DefaultStorageId,
            std::vector<std::shared_ptr<IPortionDataChunk>>{ MakeColumn(PkColumnId, 0, plainArray, PkPayload), jsonChunks[0], blobIndex });
        blobs.emplace_back(IStoragesManager::DefaultStorageId, std::vector<std::shared_ptr<IPortionDataChunk>>{ jsonChunks[1] });
        blobs.emplace_back(IStoragesManager::LocalMetadataStorageId,
            std::vector<std::shared_ptr<IPortionDataChunk>>{ MakeColumn(LocalColumnId, 0, plainArray, LocalPayload) });
        auto portion = TWritePortionInfoWithBlobsConstructor::BuildByBlobs(std::move(blobs), { { InplaceIndexId, inplaceIndex } },
            TInternalPathId::FromRawValue(17), Schema->GetVersion(), Schema->GetSnapshot(), TTestStoragesManager::GetInstance(),
            EPortionType::Written, Schema->GetIndexInfo());
        Portion = std::make_unique<TWritePortionInfoWithBlobsResult>(std::move(portion));
    }

    std::shared_ptr<IPortionDataChunk> MakeColumn(const ui32 column, const ui16 chunk, const std::shared_ptr<TArray>& array,
        const TString& payload, std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData> metadata = {}) {
        auto result = std::make_shared<NChunks::TChunkPreparation>(
            payload, array, TChunkAddress(column, chunk), Schema->GetIndexInfo().GetColumnFeaturesVerified(column), std::move(metadata));
        result->SetChunkIdx(chunk);
        return result;
    }

    std::shared_ptr<TSubColumnsMetadata> Pending(const ui32 chunk) const {
        const auto pending = std::dynamic_pointer_cast<TSubColumnsMetadata>(Serialized[chunk].Meta);
        UNIT_ASSERT(pending && pending->IsDictionaryPending() && pending->GetPathNames());
        return pending;
    }

    ui32 CheckReads(const ui64 entityId = 1, const ui64 dictionaryId = 1) const {
        std::map<ui16, const TColumnRecord*> records;
        for (const auto& record : Portion->GetPortionConstructor().GetRecords()) {
            if (const auto metadata = std::dynamic_pointer_cast<TSubColumnsMetadata>(record.GetMeta().GetAdditionalAccessorData())) {
                UNIT_ASSERT(!metadata->IsDictionaryPending());
            }
            if (record.GetColumnId() == JsonColumnId) {
                UNIT_ASSERT(records.emplace(record.GetChunkIdx(), &record).second);
            }
        }
        ui32 offset = 0;
        ui32 nextChunk = 0;
        for (const auto& [chunk, record] : records) {
            UNIT_ASSERT_VALUES_EQUAL(chunk, nextChunk++);
            auto metadata = std::dynamic_pointer_cast<TSubColumnsMetadata>(record->GetMeta().GetAdditionalAccessorData());
            UNIT_ASSERT(metadata && !metadata->GetPathNames());
            UNIT_ASSERT_VALUES_EQUAL(metadata->GetProto().GetDictionaryId(), dictionaryId);
            UNIT_ASSERT_VALUES_EQUAL(metadata->GetProto().GetKeySubColumns(0).GetGlobalPathId(), entityId);
            metadata = metadata->WithPathNames(*Pending(0)->GetPathNames());
            UNIT_ASSERT_VALUES_EQUAL(*metadata->GetPathNames()->KeyPaths[0], Path);
            const auto payload = Portion->GetBlobByRangeVerified(JsonColumnId, chunk);
            const auto restored = NSubColumns::TConstructor(Config).DeserializeFromString(
                payload, Context(record->GetMeta().GetRecordsCount()).WithAdditionalAccessorData(metadata));
            UNIT_ASSERT_C(restored.IsSuccess(), restored.GetErrorMessage());
            const auto expected = Original->ISlice(offset, record->GetMeta().GetRecordsCount());
            UNIT_ASSERT_VALUES_EQUAL(NSubColumns::NTesting::PrintBinaryJsons((*restored)->GetChunkedArray()),
                NSubColumns::NTesting::PrintBinaryJsons(expected->GetChunkedArray()));
            offset += record->GetMeta().GetRecordsCount();
        }
        UNIT_ASSERT_VALUES_EQUAL(offset, Rows);
        return records.size();
    }
};

TColumnRecord StoredRecord(const ui16 chunk, const ui64 dictionaryId, const std::vector<ui64>& keys, const std::vector<ui64>& others = {}) {
    NKikimrArrowAccessorProto::TSubColumnsAccessorData proto;
    proto.SetDictionaryId(dictionaryId);
    for (const auto id : keys) {
        proto.AddKeySubColumns()->SetGlobalPathId(id);
    }
    for (const auto id : others) {
        proto.AddOtherSubColumns()->SetGlobalPathId(id);
    }
    auto record = TColumnRecord::TTestInstanceBuilder::Build(JsonColumnId, chunk, 0, 100, 1, 100);
    record.MutableMeta().SetAdditionalAccessorData(std::make_shared<TSubColumnsMetadata>(std::move(proto)));
    return record;
}

std::shared_ptr<TPortionDataAccessor> StoredAccessor(const std::vector<TColumnRecord>& records) {
    const std::vector<TUnifiedBlobId> blobs;
    const std::vector<TIndexChunk> indexes;
    return std::make_shared<TPortionDataAccessor>(
        MakeTestCompactedPortion(TInternalPathId::FromRawValue(17), 1, 0, 0, 1, TSnapshot(1, 1), std::nullopt), blobs, records, indexes, false);
}

}   // namespace

Y_UNIT_TEST_SUITE(TSubColumnsPortionWriter) {
    Y_UNIT_TEST(LoadsKeyAndOtherPathsIntoAccessor) {
        TTestDb env;
        env.Storage.Begin();
        std::vector<ui64> ids;
        AssertReady(NGlobalDictionary::TDb(env.Database()).RegisterValues({ TInternalPathId::FromRawValue(17), JsonColumnId, 7 },
            { "other", "key", TString() }, {}, ids));
        env.Storage.Commit();
        auto accessor = StoredAccessor({ StoredRecord(0, 7, { 2, 3 }, { 1 }), StoredRecord(1, 7, { 1 }, { 2 }) });
        const auto original = accessor;
        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).LoadAccessorData(accessor));
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
        UNIT_ASSERT(accessor != original);
        for (const auto& record : original->GetRecordsVerified()) {
            UNIT_ASSERT(!std::dynamic_pointer_cast<TSubColumnsMetadata>(record.GetMeta().GetAdditionalAccessorData())->GetPathNames());
        }
        const auto first =
            std::dynamic_pointer_cast<TSubColumnsMetadata>(accessor->GetRecordsVerified()[0].GetMeta().GetAdditionalAccessorData());
        const auto second =
            std::dynamic_pointer_cast<TSubColumnsMetadata>(accessor->GetRecordsVerified()[1].GetMeta().GetAdditionalAccessorData());
        UNIT_ASSERT_VALUES_EQUAL(*first->GetPathNames()->KeyPaths[0], "key");
        UNIT_ASSERT(first->GetPathNames()->KeyPaths[1]->empty());
        UNIT_ASSERT_VALUES_EQUAL(*first->GetPathNames()->OtherPaths[0], "other");
        UNIT_ASSERT_VALUES_EQUAL(*second->GetPathNames()->KeyPaths[0], "other");
        UNIT_ASSERT_VALUES_EQUAL(*second->GetPathNames()->OtherPaths[0], "key");
        for (size_t i = 0; i < original->GetRecordsVerified().size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(original->GetRecordsVerified()[i].GetMeta().SerializeToProto().SerializeAsString(),
                accessor->GetRecordsVerified()[i].GetMeta().SerializeToProto().SerializeAsString());
        }
    }

    Y_UNIT_TEST(DictionaryReadPageFaultLeavesAccessorUnchanged) {
        TTestDb env;
        env.Storage.Begin();
        std::vector<ui64> ids;
        AssertReady(
            NGlobalDictionary::TDb(env.Database()).RegisterValues({ TInternalPathId::FromRawValue(17), JsonColumnId, 7 }, { "key" }, {}, ids));
        env.Storage.Commit();
        env.Storage.Snap(TSchema::DictionaryEntries::TableId).Compact(TSchema::DictionaryEntries::TableId);
        auto accessor = StoredAccessor({ StoredRecord(0, 0, {}), StoredRecord(1, 7, { 1 }) });
        const auto original = accessor;
        NTable::NTest::TNoEnv pages(false, NTable::NTest::ELargeObjNeed::Has);
        const NTable::TTxStamp stamp(1, 100);
        env.Database().Begin(stamp, pages);
        const auto loaded = TDbWrapper(env.Database(), nullptr).LoadAccessorData(accessor);
        UNIT_ASSERT_C(loaded.IsSuccess(), loaded.GetErrorMessage());
        UNIT_ASSERT(!*loaded);
        UNIT_ASSERT(accessor == original);
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Database().Commit(stamp, false);
        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).LoadAccessorData(accessor));
        env.Storage.Commit();
        UNIT_ASSERT(accessor != original);
        for (const auto& record : accessor->GetRecordsVerified()) {
            UNIT_ASSERT(std::dynamic_pointer_cast<TSubColumnsMetadata>(record.GetMeta().GetAdditionalAccessorData())->GetPathNames());
        }
    }

    Y_UNIT_TEST(DictionaryReadErrorsLeaveAccessorUnchanged) {
        TTestDb env;
        env.Storage.Begin();
        std::vector<ui64> ids;
        AssertReady(
            NGlobalDictionary::TDb(env.Database()).RegisterValues({ TInternalPathId::FromRawValue(17), JsonColumnId, 7 }, { "key" }, {}, ids));
        env.Storage.Commit();
        for (const auto& record :
            { StoredRecord(1, 7, { 0 }), StoredRecord(1, 0, { 1 }), StoredRecord(1, 8, { 1 }), StoredRecord(1, 7, { 2 }) }) {
            auto accessor = StoredAccessor({ StoredRecord(0, 7, { 1 }), record });
            const auto original = accessor;
            env.Storage.Begin();
            const auto loaded = TDbWrapper(env.Database(), nullptr).LoadAccessorData(accessor);
            UNIT_ASSERT(loaded.IsFail());
            UNIT_ASSERT(accessor == original);
            UNIT_ASSERT(!env.Database().HasChanges());
            env.Storage.Commit();
        }
        auto accessor = StoredAccessor({ StoredRecord(0, 0, {}), StoredRecord(1, 7, {}) });
        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).LoadAccessorData(accessor));
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
    }

    Y_UNIT_TEST(BindsMetadataAndPreservesBlobsAndRanges) {
        TFixture fixture;
        TTestDb env;
        const auto blobs = fixture.Portion->GetBlobs();
        const auto records = fixture.Portion->GetPortionConstructor().GetRecords();
        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).PrepareAccessorData({ &fixture.Portion->GetPortionConstructor() }, MakeConfig(10000, 10),
            DefaultDictionaryIds));
        env.Storage.Commit();
        env.Storage.Begin();
        NGlobalDictionary::TDb dictionary(env.Database());
        const NGlobalDictionary::TDictionaryAddress address{ TInternalPathId::FromRawValue(17), JsonColumnId, 1 };
        std::vector<ui64> ids;
        AssertReady(dictionary.RegisterValues(address, { fixture.Path }, MakeConfig(0, 0), ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ 1 }));
        std::vector<std::optional<TString>> values;
        UNIT_ASSERT(dictionary.LoadValues(address, ids, values));
        UNIT_ASSERT(values == std::vector<std::optional<TString>>({ fixture.Path }));
        UNIT_ASSERT(!env.Database().HasChanges());
        std::optional<NGlobalDictionary::TDictionaryInfo> info;
        UNIT_ASSERT(dictionary.LoadDictionary(address, info));
        UNIT_ASSERT(info);
        UNIT_ASSERT_VALUES_EQUAL(info->LastEntityId, 1);
        UNIT_ASSERT_VALUES_EQUAL(info->TotalValueBytes, fixture.Path.size());
        env.Storage.Commit();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Portion->GetBlobs().size(), blobs.size());
        for (ui32 i = 0; i < blobs.size(); ++i) {
            const auto& blob = fixture.Portion->GetBlobs()[i];
            UNIT_ASSERT_VALUES_EQUAL(blob.GetResultBlob(), blobs[i].GetResultBlob());
            UNIT_ASSERT(blob.GetChunks() == blobs[i].GetChunks());
            UNIT_ASSERT(blob.GetOperator() == blobs[i].GetOperator());
        }
        const auto boundRecords = fixture.Portion->GetPortionConstructor().GetRecords();
        UNIT_ASSERT_VALUES_EQUAL(boundRecords.size(), records.size());
        for (ui32 i = 0; i < records.size(); ++i) {
            UNIT_ASSERT(boundRecords[i].GetAddress() == records[i].GetAddress());
            UNIT_ASSERT_VALUES_EQUAL(boundRecords[i].GetBlobRange().Offset, records[i].GetBlobRange().Offset);
            UNIT_ASSERT_VALUES_EQUAL(boundRecords[i].GetBlobRange().Size, records[i].GetBlobRange().Size);
            UNIT_ASSERT_VALUES_EQUAL(boundRecords[i].GetMeta().GetRecordsCount(), records[i].GetMeta().GetRecordsCount());
        }
        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).PrepareAccessorData({ &fixture.Portion->GetPortionConstructor() }, MakeConfig(0, 0),
            DefaultDictionaryIds));
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
        const auto& registeredAgain = fixture.Portion->GetPortionConstructor().GetRecords();
        UNIT_ASSERT_VALUES_EQUAL(registeredAgain.size(), boundRecords.size());
        for (ui32 i = 0; i < boundRecords.size(); ++i) {
            UNIT_ASSERT(registeredAgain[i].GetMeta().GetAdditionalAccessorData() == boundRecords[i].GetMeta().GetAdditionalAccessorData());
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.CheckReads(), 2);
    }

    Y_UNIT_TEST(DictionaryLimitLeavesAllPortionsUnchanged) {
        TTestDb env;
        TFixture first;
        TFixture second(2);
        std::vector<TPortionAccessorConstructor*> portions = { &first.Portion->GetPortionConstructor(),
            &second.Portion->GetPortionConstructor() };
        const auto firstRecords = portions[0]->GetRecords();
        const auto secondRecords = portions[1]->GetRecords();
        env.Storage.Begin();
        const auto registered = TDbWrapper(env.Database(), nullptr).PrepareAccessorData(portions, MakeConfig(10000, 1), DefaultDictionaryIds);
        UNIT_ASSERT(registered.IsFail());
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
        for (ui32 i = 0; i < portions.size(); ++i) {
            const auto& before = i ? secondRecords : firstRecords;
            const auto& after = portions[i]->GetRecords();
            UNIT_ASSERT_VALUES_EQUAL(before.size(), after.size());
            for (ui32 j = 0; j < before.size(); ++j) {
                UNIT_ASSERT(before[j].GetMeta().GetAdditionalAccessorData() == after[j].GetMeta().GetAdditionalAccessorData());
            }
        }
        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).PrepareAccessorData(portions, MakeConfig(10000, 2), DefaultDictionaryIds));
        env.Storage.Commit();
        UNIT_ASSERT_VALUES_EQUAL(first.CheckReads(1), 2);
        UNIT_ASSERT_VALUES_EQUAL(second.CheckReads(2), 2);
    }

    Y_UNIT_TEST(DictionaryRequestsAreBoundAtomicallyAcrossChunks) {
        TTestDb env;
        const NGlobalDictionary::TDictionaryIds dictionaryIds = { { 1, { { JsonColumnId, 7 } } } };
        TFixture fixture;
        auto& portion = fixture.Portion->GetPortionConstructor();
        std::vector<std::shared_ptr<TTestDictionaryMetadata>> pending;
        for (auto& record : portion.TestMutableRecords()) {
            if (record.GetColumnId() == JsonColumnId) {
                auto metadata = std::make_shared<TTestDictionaryMetadata>();
                metadata->Request = NArrow::NAccessor::TDictionaryRequest{ pending.empty() ? std::vector<TString>{ "shared", "left", "shared" }
                                                                                           : std::vector<TString>{ "left", "right" } };
                record.MutableMeta().SetAdditionalAccessorData(metadata);
                pending.emplace_back(std::move(metadata));
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(pending.size(), 2);
        const auto before = portion.GetRecords();
        env.Storage.Begin();
        const auto limited = TDbWrapper(env.Database(), nullptr).PrepareAccessorData({ &portion }, MakeConfig(100, 2), dictionaryIds);
        UNIT_ASSERT(limited.IsFail());
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
        for (ui32 i = 0; i < before.size(); ++i) {
            UNIT_ASSERT(before[i].GetMeta().GetAdditionalAccessorData() == portion.GetRecords()[i].GetMeta().GetAdditionalAccessorData());
        }
        for (const auto& metadata : pending) {
            UNIT_ASSERT_VALUES_EQUAL(metadata->BindCalls, 0);
        }

        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).PrepareAccessorData({ &portion }, MakeConfig(100, 3), dictionaryIds));
        env.Storage.Commit();
        env.Storage.Begin();
        NGlobalDictionary::TDb dictionary(env.Database());
        ui32 index = 0;
        for (const auto& record : portion.GetRecords()) {
            if (record.GetColumnId() != JsonColumnId) {
                continue;
            }
            const auto metadata = std::dynamic_pointer_cast<TTestDictionaryMetadata>(record.GetMeta().GetAdditionalAccessorData());
            UNIT_ASSERT(metadata && metadata != pending[index]);
            UNIT_ASSERT(!metadata->GetDictionaryRequest());
            UNIT_ASSERT_VALUES_EQUAL(pending[index]->BindCalls, 1);
            UNIT_ASSERT_VALUES_EQUAL(metadata->DictionaryId, 7);
            UNIT_ASSERT(metadata->EntityIds == (index ? std::vector<ui64>{ 2, 3 } : std::vector<ui64>{ 1, 2, 1 }));
            std::vector<std::optional<TString>> values;
            UNIT_ASSERT(
                dictionary.LoadValues({ TInternalPathId::FromRawValue(17), JsonColumnId, metadata->DictionaryId }, metadata->EntityIds, values));
            UNIT_ASSERT_VALUES_EQUAL(values.size(), pending[index]->Request->Values.size());
            for (ui32 i = 0; i < values.size(); ++i) {
                UNIT_ASSERT(values[i] && *values[i] == pending[index]->Request->Values[i]);
            }
            ++index;
        }
        UNIT_ASSERT_VALUES_EQUAL(index, pending.size());
        env.Storage.Commit();
    }

    Y_UNIT_TEST(SchemaVersionSelectsDictionaryForLateWrites) {
        TTestDb env;
        const NGlobalDictionary::TDictionaryIds dictionaryIds = { { 1, { { JsonColumnId, 11 } } }, { 2, { { JsonColumnId, 29 } } } };
        TFixture previous;
        TFixture current(1, 2);
        TFixture latePrevious;
        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).PrepareAccessorData({ &previous.Portion->GetPortionConstructor() }, MakeConfig(10000, 1),
            dictionaryIds));
        env.Storage.Commit();
        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).PrepareAccessorData({ &current.Portion->GetPortionConstructor() }, MakeConfig(10000, 1),
            dictionaryIds));
        env.Storage.Commit();
        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).PrepareAccessorData({ &latePrevious.Portion->GetPortionConstructor() }, MakeConfig(0, 0),
            dictionaryIds));
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
        UNIT_ASSERT_VALUES_EQUAL(previous.CheckReads(1, 11), 2);
        UNIT_ASSERT_VALUES_EQUAL(current.CheckReads(1, 29), 2);
        UNIT_ASSERT_VALUES_EQUAL(latePrevious.CheckReads(1, 11), 2);
    }

    Y_UNIT_TEST(MissingDictionaryBindingLeavesAllPortionsUnchanged) {
        TTestDb env;
        TFixture first;
        TFixture second(1, 2);
        std::vector<TPortionAccessorConstructor*> portions = { &first.Portion->GetPortionConstructor(),
            &second.Portion->GetPortionConstructor() };
        const auto firstRecords = portions[0]->GetRecords();
        const auto secondRecords = portions[1]->GetRecords();
        for (const NGlobalDictionary::TDictionaryIds dictionaryIds :
            { DefaultDictionaryIds, NGlobalDictionary::TDictionaryIds{ { 1, { { JsonColumnId, 1 } } }, { 2, { { PkColumnId, 2 } } } } }) {
            env.Storage.Begin();
            const auto registered = TDbWrapper(env.Database(), nullptr).PrepareAccessorData(portions, MakeConfig(10000, 1), dictionaryIds);
            UNIT_ASSERT(registered.IsFail());
            UNIT_ASSERT_C(registered.GetErrorMessage().Contains("schema version 2"), registered.GetErrorMessage());
            UNIT_ASSERT(!env.Database().HasChanges());
            env.Storage.Commit();
            for (ui32 i = 0; i < portions.size(); ++i) {
                const auto& before = i ? secondRecords : firstRecords;
                const auto& after = portions[i]->GetRecords();
                UNIT_ASSERT_VALUES_EQUAL(before.size(), after.size());
                for (ui32 j = 0; j < before.size(); ++j) {
                    UNIT_ASSERT(before[j].GetMeta().GetAdditionalAccessorData() == after[j].GetMeta().GetAdditionalAccessorData());
                }
            }
        }
        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).PrepareAccessorData(portions, MakeConfig(10000, 1),
            { { 1, { { JsonColumnId, 1 } } }, { 2, { { JsonColumnId, 2 } } } }));
        env.Storage.Commit();
        UNIT_ASSERT_VALUES_EQUAL(first.CheckReads(1, 1), 2);
        UNIT_ASSERT_VALUES_EQUAL(second.CheckReads(1, 2), 2);
    }

    Y_UNIT_TEST(PageFaultLeavesMetadataUnchanged) {
        TTestDb env;
        TFixture existing;
        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).PrepareAccessorData({ &existing.Portion->GetPortionConstructor() },
            MakeConfig(10000, 10), DefaultDictionaryIds));
        env.Storage.Commit();
        env.Storage.Snap(TSchema::DictionaryLookup::TableId).Compact(TSchema::DictionaryLookup::TableId);
        TFixture fixture;
        const auto records = fixture.Portion->GetPortionConstructor().GetRecords();
        NTable::NTest::TNoEnv pages(false, NTable::NTest::ELargeObjNeed::Has);
        const NTable::TTxStamp stamp(1, 100);
        env.Database().Begin(stamp, pages);
        const auto registered = TDbWrapper(env.Database(), nullptr).PrepareAccessorData({ &fixture.Portion->GetPortionConstructor() },
            MakeConfig(10000, 10), DefaultDictionaryIds);
        UNIT_ASSERT_C(registered.IsSuccess(), registered.GetErrorMessage());
        UNIT_ASSERT(!*registered);
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Database().Commit(stamp, false);
        const auto& after = fixture.Portion->GetPortionConstructor().GetRecords();
        UNIT_ASSERT_VALUES_EQUAL(records.size(), after.size());
        for (ui32 i = 0; i < records.size(); ++i) {
            UNIT_ASSERT(records[i].GetMeta().GetAdditionalAccessorData() == after[i].GetMeta().GetAdditionalAccessorData());
        }
        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).PrepareAccessorData({ &fixture.Portion->GetPortionConstructor() }, MakeConfig(10000, 10),
            DefaultDictionaryIds));
        env.Storage.Commit();
        UNIT_ASSERT_VALUES_EQUAL(fixture.CheckReads(), 2);
    }

    Y_UNIT_TEST(PageFaultAfterEarlierDictionaryWriteRollsBackOnRetry) {
        TTestDb env;
        TFixture existing;
        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).PrepareAccessorData({ &existing.Portion->GetPortionConstructor() },
            MakeConfig(10000, 10), DefaultDictionaryIds));
        env.Storage.Commit();
        env.Storage.Snap(TSchema::DictionaryLookup::TableId).Compact(TSchema::DictionaryLookup::TableId);

        TFixture first(2, 2);
        TFixture second;
        const NGlobalDictionary::TDictionaryIds dictionaryIds = { { 1, { { JsonColumnId, 1 } } }, { 2, { { JsonColumnId, 2 } } } };
        std::vector<TPortionAccessorConstructor*> portions = { &first.Portion->GetPortionConstructor(),
            &second.Portion->GetPortionConstructor() };
        const auto firstRecords = portions[0]->GetRecords();
        const auto secondRecords = portions[1]->GetRecords();
        NTable::NTest::TNoEnv pages(false, NTable::NTest::ELargeObjNeed::Has);
        const NTable::TTxStamp stamp(1, 100);
        env.Database().Begin(stamp, pages);
        const auto registered = TDbWrapper(env.Database(), nullptr).PrepareAccessorData(portions, MakeConfig(10000, 10), dictionaryIds);
        UNIT_ASSERT_C(registered.IsSuccess(), registered.GetErrorMessage());
        UNIT_ASSERT(!*registered);
        UNIT_ASSERT(env.Database().HasChanges());
        env.Database().Commit(stamp, false);
        for (ui32 i = 0; i < portions.size(); ++i) {
            const auto& before = i ? secondRecords : firstRecords;
            const auto& after = portions[i]->GetRecords();
            UNIT_ASSERT_VALUES_EQUAL(before.size(), after.size());
            for (ui32 j = 0; j < before.size(); ++j) {
                UNIT_ASSERT(before[j].GetMeta().GetAdditionalAccessorData() == after[j].GetMeta().GetAdditionalAccessorData());
            }
        }

        env.Storage.Begin();
        NGlobalDictionary::TDb dictionary(env.Database());
        const NGlobalDictionary::TDictionaryAddress address{ TInternalPathId::FromRawValue(17), JsonColumnId, 2 };
        std::optional<NGlobalDictionary::TDictionaryInfo> info;
        UNIT_ASSERT(dictionary.LoadDictionary(address, info));
        UNIT_ASSERT(!info);
        auto lookup = NIceDb::TNiceDb(env.Database())
                          .Table<TSchema::DictionaryLookup>()
                          .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, first.Path)
                          .Select<TSchema::DictionaryLookup::EntityId>();
        UNIT_ASSERT(lookup.IsReady() && !lookup.IsValid());
        std::vector<std::optional<TString>> values;
        UNIT_ASSERT(dictionary.LoadValues(address, { 1 }, values));
        UNIT_ASSERT(values == std::vector<std::optional<TString>>({ std::nullopt }));
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();

        env.Storage.Begin();
        AssertReady(TDbWrapper(env.Database(), nullptr).PrepareAccessorData(portions, MakeConfig(10000, 10), dictionaryIds));
        env.Storage.Commit();
        UNIT_ASSERT_VALUES_EQUAL(first.CheckReads(1, 2), 2);
        UNIT_ASSERT_VALUES_EQUAL(second.CheckReads(1, 1), 2);
    }
}

}   // namespace NKikimr::NOlap::NTest
