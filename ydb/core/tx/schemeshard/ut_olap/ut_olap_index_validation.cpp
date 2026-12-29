#include <ydb/core/formats/arrow/accessor/sub_columns/constructor.h>
#include <ydb/core/scheme_types/scheme_types_defs.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/helper/index_parameters.h>
#include <ydb/core/tx/schemeshard/olap/schema/schema.h>

#include <library/cpp/testing/unittest/registar.h>

#include <limits>

namespace NKikimr::NSchemeShard {
namespace {

NKikimrSchemeOp::TOlapIndexDescription MakeIndex(const TString& className) {
    NKikimrSchemeOp::TOlapIndexDescription index;
    index.SetId(3);
    index.SetName("test_index");
    index.SetClassName(className);
    if (className == "MIN_MAX") {
        index.MutableMinMaxIndex()->SetColumnId(2);
    } else if (className == "BLOOM_NGRAMM_FILTER") {
        index.MutableBloomNGrammFilter()->SetColumnId(2);
    } else if (className == "COUNT_MIN_SKETCH") {
        index.MutableCountMinSketch()->AddColumnIds(2);
    } else {
        index.MutableBloomFilter()->AddColumnIds(2);
    }
    return index;
}

NKikimrSchemeOp::TOlapIndexRequested MakeRequest(const TString& className) {
    NKikimrSchemeOp::TOlapIndexRequested index;
    index.SetName("test_index");
    index.SetClassName(className);
    if (className == "MIN_MAX") {
        index.MutableMinMaxIndex()->SetColumnName("value");
    } else if (className == "BLOOM_NGRAMM_FILTER") {
        index.MutableBloomNGrammFilter()->SetColumnName("value");
    } else if (className == "COUNT_MIN_SKETCH") {
        index.MutableCountMinSketch()->AddColumnNames("value");
    } else {
        index.MutableBloomFilter()->AddColumnNames("value");
    }
    return index;
}

TOlapSchema MakeSchema(const TString& typeName, ui32 typeId, bool subColumns = false) {
    NKikimrSchemeOp::TColumnTableSchema proto;
    proto.SetNextColumnId(3);
    proto.SetVersion(1);
    auto* key = proto.AddColumns();
    key->SetId(1);
    key->SetName("key");
    key->SetType("Uint64");
    key->SetTypeId(NScheme::NTypeIds::Uint64);
    key->SetNotNull(true);
    proto.AddKeyColumnNames("key");
    auto* value = proto.AddColumns();
    value->SetId(2);
    value->SetName("value");
    value->SetType(typeName);
    value->SetTypeId(typeId);
    if (subColumns) {
        *value->MutableDataAccessorConstructor() = NArrow::NAccessor::NSubColumns::TConstructor().SerializeToProto();
        value->MutableDataAccessorConstructor()->SetClassName("SUB_COLUMNS");
    }
    TOlapSchema schema;
    schema.ParseFromLocalDB(proto);
    return schema;
}

void CheckIndexError(const NKikimrSchemeOp::TOlapIndexDescription& index, const TString& message) {
    NKikimrSchemeOp::TColumnTableSchema proto;
    *proto.AddIndexes() = index;
    TOlapIndexesDescription indexes;
    TSimpleErrorCollector errors;
    UNIT_ASSERT(!indexes.Parse(proto, errors));
    UNIT_ASSERT_VALUES_EQUAL(errors->GetStatus(), NKikimrScheme::StatusInvalidParameter);
    UNIT_ASSERT_C(errors->GetErrorDescription().Contains(index.GetName()), errors->GetErrorDescription());
    UNIT_ASSERT_C(errors->GetErrorDescription().Contains(message), errors->GetErrorDescription());
}

void CheckRequestError(const NKikimrSchemeOp::TOlapIndexRequested& index, const TString& message) {
    NKikimrSchemeOp::TAlterColumnTableSchema proto;
    *proto.AddUpsertIndexes() = index;
    TOlapIndexesUpdate update;
    TSimpleErrorCollector errors;
    UNIT_ASSERT(!update.Parse(proto, errors));
    UNIT_ASSERT_VALUES_EQUAL(errors->GetStatus(), NKikimrScheme::StatusInvalidParameter);
    UNIT_ASSERT_C(errors->GetErrorDescription().Contains(index.GetName()), errors->GetErrorDescription());
    UNIT_ASSERT_C(errors->GetErrorDescription().Contains(message), errors->GetErrorDescription());
}

void CheckSchema(TOlapSchema schema, const NKikimrSchemeOp::TOlapIndexDescription& index, const TString& message = {}) {
    NKikimrSchemeOp::TColumnTableSchema proto;
    *proto.AddIndexes() = index;
    TSimpleErrorCollector errors;
    const bool success = schema.ParseIndexesFromFullSchema(proto, errors);
    UNIT_ASSERT_VALUES_EQUAL_C(success, message.empty(), errors->GetErrorDescription());
    if (!success) {
        UNIT_ASSERT_C(errors->GetErrorDescription().Contains(message), errors->GetErrorDescription());
    }
}

void SetSubColumn(NKikimrSchemeOp::TIndexDataExtractor* extractor) {
    extractor->SetClassName("SUB_COLUMN");
    extractor->MutableSubColumn()->SetSubColumnName("field");
}

} // namespace

Y_UNIT_TEST_SUITE(OlapIndexValidation) {
    Y_UNIT_TEST(PersistedIndexesRoundTripWithLegacyIds) {
        auto schema = MakeSchema("Utf8", NScheme::NTypeIds::Utf8);
        NKikimrSchemeOp::TColumnTableSchema proto;
        schema.Serialize(proto);
        ui32 id = 1;
        for (const TString className : {"MIN_MAX", "BLOOM_FILTER", "BLOOM_NGRAMM_FILTER", "CATEGORY_BLOOM_FILTER", "COUNT_MIN_SKETCH"}) {
            auto index = MakeIndex(className);
            index.SetId(id++);
            index.SetName(className);
            *proto.AddIndexes() = index;
        }
        TOlapSchema restored;
        restored.ParseFromLocalDB(proto);
        UNIT_ASSERT_VALUES_EQUAL(restored.GetNextColumnId(), id);
        restored.Serialize(proto);
        TOlapSchema roundTrip;
        roundTrip.ParseFromLocalDB(proto);
        UNIT_ASSERT_VALUES_EQUAL(roundTrip.GetNextColumnId(), id);
        UNIT_ASSERT_VALUES_EQUAL(roundTrip.GetIndexes().GetIndexes().size(), 5);
    }

    Y_UNIT_TEST(MaxIndexIdIsRejectedForNewSchemas) {
        for (const TString className : {"MIN_MAX", "BLOOM_FILTER", "BLOOM_NGRAMM_FILTER", "CATEGORY_BLOOM_FILTER", "COUNT_MIN_SKETCH"}) {
            auto schema = MakeSchema("Utf8", NScheme::NTypeIds::Utf8);
            auto index = MakeIndex(className);
            index.SetId(Max<ui32>());
            NKikimrSchemeOp::TColumnTableSchema proto;
            *proto.AddIndexes() = index;
            TSimpleErrorCollector errors;
            UNIT_ASSERT(!schema.ParseIndexesFromFullSchema(proto, errors));
            UNIT_ASSERT_VALUES_EQUAL(errors->GetStatus(), NKikimrScheme::StatusInvalidParameter);
            UNIT_ASSERT_STRING_CONTAINS(errors->GetErrorDescription(), index.GetName());
            UNIT_ASSERT_STRING_CONTAINS(errors->GetErrorDescription(), "Index id is out of range");

            index.SetId(Max<ui32>() - 1);
            if (className == "CATEGORY_BLOOM_FILTER") {
                CheckSchema(MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument, true), index);
            } else {
                CheckSchema(MakeSchema("Utf8", NScheme::NTypeIds::Utf8), index);
            }
        }
    }

    Y_UNIT_TEST(PersistedMaxIndexIdsCanBeAlteredAndDropped) {
        for (const TString className : {"MIN_MAX", "BLOOM_FILTER", "BLOOM_NGRAMM_FILTER", "CATEGORY_BLOOM_FILTER", "COUNT_MIN_SKETCH"}) {
            NKikimrSchemeOp::TColumnTableSchema persisted;
            MakeSchema("Utf8", NScheme::NTypeIds::Utf8).Serialize(persisted);
            auto index = MakeIndex(className);
            index.SetId(Max<ui32>());
            *persisted.AddIndexes() = index;

            TOlapSchema restored;
            restored.ParseFromLocalDB(persisted);
            UNIT_ASSERT_VALUES_EQUAL(restored.GetIndexes().GetByName(index.GetName())->GetId(), Max<ui32>());
            UNIT_ASSERT_VALUES_EQUAL(restored.GetNextColumnId(), 3u);

            NKikimrSchemeOp::TAlterColumnTableSchema alterProto;
            auto* rename = alterProto.AddMoveIndex();
            rename->SetSourceName(index.GetName());
            rename->SetDestinationName("legacy_index");
            auto request = MakeRequest("MIN_MAX");
            request.SetName("new_index");
            request.MutableMinMaxIndex()->SetColumnName("key");
            *alterProto.AddUpsertIndexes() = request;
            TOlapSchemaUpdate alter;
            TSimpleErrorCollector alterErrors;
            UNIT_ASSERT_C(alter.Parse(alterProto, alterErrors), alterErrors->GetErrorDescription());
            UNIT_ASSERT_C(restored.Update(alter, alterErrors), alterErrors->GetErrorDescription());
            UNIT_ASSERT_VALUES_EQUAL(restored.GetIndexes().GetByName("legacy_index")->GetId(), Max<ui32>());
            UNIT_ASSERT_VALUES_EQUAL(restored.GetIndexes().GetByName("new_index")->GetId(), 3u);
            UNIT_ASSERT_VALUES_EQUAL(restored.GetNextColumnId(), 4u);

            restored.Serialize(persisted);
            TOlapSchema roundTrip;
            roundTrip.ParseFromLocalDB(persisted);
            UNIT_ASSERT_VALUES_EQUAL(roundTrip.GetIndexes().GetByName("legacy_index")->GetId(), Max<ui32>());
            UNIT_ASSERT_VALUES_EQUAL(roundTrip.GetNextColumnId(), 4u);

            NKikimrSchemeOp::TAlterColumnTableSchema dropProto;
            dropProto.AddDropIndexes("legacy_index");
            TOlapSchemaUpdate drop;
            TSimpleErrorCollector dropErrors;
            UNIT_ASSERT_C(drop.Parse(dropProto, dropErrors), dropErrors->GetErrorDescription());
            UNIT_ASSERT_C(roundTrip.Update(drop, dropErrors), dropErrors->GetErrorDescription());
            UNIT_ASSERT(!roundTrip.GetIndexes().GetByName("legacy_index"));
            UNIT_ASSERT_VALUES_EQUAL(roundTrip.GetIndexes().GetIndexes().size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(roundTrip.GetIndexes().GetByName("new_index")->GetId(), 3u);
            UNIT_ASSERT_VALUES_EQUAL(roundTrip.GetNextColumnId(), 4u);
        }
    }

    Y_UNIT_TEST(ProbabilityErrorsReachSchemaCollector) {
        for (const TString className : {"BLOOM_FILTER", "BLOOM_NGRAMM_FILTER", "CATEGORY_BLOOM_FILTER"}) {
            for (double probability : {0.0, -0.1, 1.0, 1.5, std::numeric_limits<double>::quiet_NaN(),
                     std::numeric_limits<double>::infinity(), -std::numeric_limits<double>::infinity()}) {
                auto index = MakeIndex(className);
                auto request = MakeRequest(className);
                if (className == "BLOOM_NGRAMM_FILTER") {
                    index.MutableBloomNGrammFilter()->SetFalsePositiveProbability(probability);
                    request.MutableBloomNGrammFilter()->SetFalsePositiveProbability(probability);
                } else {
                    index.MutableBloomFilter()->SetFalsePositiveProbability(probability);
                    request.MutableBloomFilter()->SetFalsePositiveProbability(probability);
                }
                CheckIndexError(index, "interval");
                CheckRequestError(request, "interval");
            }
            // Omitted and explicitly valid probabilities remain supported after failed requests.
            for (bool explicitProbability : {false, true}) {
                auto index = MakeIndex(className);
                auto request = MakeRequest(className);
                if (explicitProbability) {
                    if (className == "BLOOM_NGRAMM_FILTER") {
                        index.MutableBloomNGrammFilter()->SetFalsePositiveProbability(0.1);
                        request.MutableBloomNGrammFilter()->SetFalsePositiveProbability(0.1);
                    } else {
                        index.MutableBloomFilter()->SetFalsePositiveProbability(0.1);
                        request.MutableBloomFilter()->SetFalsePositiveProbability(0.1);
                    }
                }
                TOlapIndexSchema parsed;
                UNIT_ASSERT(parsed.DeserializeFromProto(index));
                TOlapIndexUpsert upsert;
                UNIT_ASSERT(upsert.DeserializeFromProto(request));
            }
        }
    }

    Y_UNIT_TEST(NgramRangeErrorsReachSchemaCollector) {
        for (ui32 size : {2, 9}) {
            auto index = MakeIndex("BLOOM_NGRAMM_FILTER");
            index.MutableBloomNGrammFilter()->SetNGrammSize(size);
            CheckIndexError(index, "[3, 8]");
            auto request = MakeRequest("BLOOM_NGRAMM_FILTER");
            request.MutableBloomNGrammFilter()->SetNGrammSize(size);
            CheckRequestError(request, "[3, 8]");
        }
        for (ui32 size : {3, 8}) {
            auto index = MakeIndex("BLOOM_NGRAMM_FILTER");
            index.MutableBloomNGrammFilter()->SetNGrammSize(size);
            CheckSchema(MakeSchema("Utf8", NScheme::NTypeIds::Utf8), index);
        }
    }

    Y_UNIT_TEST(MalformedDescriptionsReturnErrors) {
        for (const TString className : {"MIN_MAX", "BLOOM_FILTER", "BLOOM_NGRAMM_FILTER", "CATEGORY_BLOOM_FILTER", "COUNT_MIN_SKETCH"}) {
            NKikimrSchemeOp::TOlapIndexDescription index;
            index.SetId(3);
            index.SetName("test_index");
            index.SetClassName(className);
            CheckIndexError(index, "Missing");
            auto valid = MakeIndex(className);
            valid.SetId(0);
            CheckIndexError(valid, "zero");
        }
        for (const TString className : {"UNKNOWN", "__UNDEFINED", ""}) {
            CheckIndexError(MakeIndex(className), "Unknown index class");
            CheckRequestError(MakeRequest(className), "Unknown index class");
        }
        for (const TString className : {"BLOOM_FILTER", "CATEGORY_BLOOM_FILTER", "COUNT_MIN_SKETCH"}) {
            auto index = MakeIndex(className);
            if (className == "COUNT_MIN_SKETCH") {
                index.MutableCountMinSketch()->AddColumnIds(2);
            } else {
                index.MutableBloomFilter()->AddColumnIds(2);
            }
            CheckIndexError(index, "exactly one");
        }
        auto index = MakeIndex("MIN_MAX");
        index.MutableMinMaxIndex()->MutableDataExtractor()->SetClassName("__UNDEFINED");
        CheckIndexError(index, "extractor");
        auto request = MakeRequest("MIN_MAX");
        request.MutableMinMaxIndex()->MutableDataExtractor()->SetClassName("__UNDEFINED");
        CheckRequestError(request, "extractor");
    }

    Y_UNIT_TEST(DuplicateNamesAndIdsReturnErrors) {
        for (bool duplicateName : {false, true}) {
            NKikimrSchemeOp::TColumnTableSchema proto;
            *proto.AddIndexes() = MakeIndex("MIN_MAX");
            auto second = MakeIndex("BLOOM_FILTER");
            if (duplicateName) {
                second.SetId(4);
            } else {
                second.SetName("another_index");
            }
            *proto.AddIndexes() = second;
            TOlapIndexesDescription indexes;
            TSimpleErrorCollector errors;
            UNIT_ASSERT(!indexes.Parse(proto, errors));
            UNIT_ASSERT_VALUES_EQUAL(errors->GetStatus(), NKikimrScheme::StatusInvalidParameter);
            UNIT_ASSERT_VALUES_EQUAL(errors->GetErrorMessage(),
                duplicateName ? "Duplicate index name: 'test_index'" : "Duplicate index id: 3");
        }
    }

    Y_UNIT_TEST(InvalidNamesAndNestedSettingsReturnErrors) {
        auto request = MakeRequest("MIN_MAX");
        request.SetName("");
        CheckRequestError(request, "name cannot be empty");
        request = MakeRequest("MIN_MAX");
        request.MutableMinMaxIndex()->SetColumnName("");
        CheckRequestError(request, "column_name cannot be empty");

        std::shared_ptr<NOlap::NIndexes::IIndexMetaConstructor> constructor(
            NOlap::NIndexes::IIndexMetaConstructor::TFactory::Construct("MIN_MAX"));
        UNIT_ASSERT(constructor);
        NJson::TJsonValue json;
        json["column_name"] = "";
        UNIT_ASSERT(constructor->DeserializeFromJson(json).IsFail());

        for (const TString className : {"BLOOM_FILTER", "BLOOM_NGRAMM_FILTER"}) {
            auto index = MakeIndex(className);
            request = MakeRequest(className);
            if (className == "BLOOM_NGRAMM_FILTER") {
                index.MutableBloomNGrammFilter()->MutableBitsStorage()->SetClassName("UNKNOWN");
                request.MutableBloomNGrammFilter()->MutableBitsStorage()->SetClassName("UNKNOWN");
            } else {
                index.MutableBloomFilter()->MutableBitsStorage()->SetClassName("UNKNOWN");
                request.MutableBloomFilter()->MutableBitsStorage()->SetClassName("UNKNOWN");
            }
            CheckIndexError(index, "bits_storage_type");
            CheckRequestError(request, "bits_storage_type");
        }
    }

    Y_UNIT_TEST(EmptyColumnNamesReturnErrorsForNewIndexes) {
        for (const TString className : {"BLOOM_FILTER", "BLOOM_NGRAMM_FILTER", "CATEGORY_BLOOM_FILTER"}) {
            auto request = MakeRequest(className);
            if (className == "BLOOM_NGRAMM_FILTER") {
                request.MutableBloomNGrammFilter()->ClearColumnName();
            } else {
                request.MutableBloomFilter()->SetColumnNames(0, "");
            }
            NKikimrSchemeOp::TAlterColumnTableSchema proto;
            *proto.AddUpsertIndexes() = request;
            TOlapSchemaUpdate update;
            TSimpleErrorCollector errors;
            UNIT_ASSERT(update.Parse(proto, errors));
            auto schema = MakeSchema("Utf8", NScheme::NTypeIds::Utf8);
            UNIT_ASSERT(!schema.Update(update, errors));
            UNIT_ASSERT_C(errors->GetErrorDescription().Contains("column_name cannot be empty"), errors->GetErrorDescription());

            // ALTER can resolve an omitted column name from the existing index.
            if (className != "CATEGORY_BLOOM_FILTER") {
                schema = MakeSchema("Utf8", NScheme::NTypeIds::Utf8);
                NKikimrSchemeOp::TColumnTableSchema indexes;
                *indexes.AddIndexes() = MakeIndex(className);
                TSimpleErrorCollector alterErrors;
                UNIT_ASSERT(schema.ParseIndexesFromFullSchema(indexes, alterErrors));
                UNIT_ASSERT_C(schema.Update(update, alterErrors), alterErrors->GetErrorDescription());
            }
        }
    }

    Y_UNIT_TEST(ValidateIndexColumnTypes) {
        for (bool subColumns : {false, true}) {
            CheckSchema(MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument, subColumns), MakeIndex("MIN_MAX"), "min_max");
        }
        auto subColumnMinMax = MakeIndex("MIN_MAX");
        SetSubColumn(subColumnMinMax.MutableMinMaxIndex()->MutableDataExtractor());
        CheckSchema(MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument, true), subColumnMinMax, "min_max");
        CheckSchema(MakeSchema("Json", NScheme::NTypeIds::Json), MakeIndex("MIN_MAX"), "min_max");
        CheckSchema(MakeSchema("Int32", NScheme::NTypeIds::Int32), MakeIndex("MIN_MAX"));
        CheckSchema(MakeSchema("Int32", NScheme::NTypeIds::Int32), MakeIndex("BLOOM_NGRAMM_FILTER"), "bloom ngramm");
        CheckSchema(MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument, true), MakeIndex("BLOOM_NGRAMM_FILTER"), "bloom ngramm");
        CheckSchema(MakeSchema("String", NScheme::NTypeIds::String), MakeIndex("BLOOM_NGRAMM_FILTER"));
        auto index = MakeIndex("MIN_MAX");
        index.MutableMinMaxIndex()->SetColumnId(100);
        CheckSchema(MakeSchema("Int32", NScheme::NTypeIds::Int32), index, "Unknown index column");
    }

    Y_UNIT_TEST(BloomColumnTypesAreValidatedForRequestsAndFullSchemas) {
        const auto check = [](const TOlapSchema& original, const TString& message = {}, bool subColumn = false) {
            auto index = MakeIndex("BLOOM_FILTER");
            auto request = MakeRequest("BLOOM_FILTER");
            if (subColumn) {
                SetSubColumn(index.MutableBloomFilter()->MutableDataExtractor());
                SetSubColumn(request.MutableBloomFilter()->MutableDataExtractor());
            }

            {
                auto schema = original;
                NKikimrSchemeOp::TColumnTableSchema proto;
                *proto.AddIndexes() = index;
                TSimpleErrorCollector errors;
                const bool success = schema.ParseIndexesFromFullSchema(proto, errors);
                UNIT_ASSERT_VALUES_EQUAL_C(success, message.empty(), errors->GetErrorDescription());
                if (!success) {
                    UNIT_ASSERT_VALUES_EQUAL(errors->GetStatus(), NKikimrScheme::StatusInvalidParameter);
                    UNIT_ASSERT_STRING_CONTAINS(errors->GetErrorMessage(), "Invalid index 'test_index'");
                    UNIT_ASSERT_STRING_CONTAINS(errors->GetErrorMessage(), message);
                } else {
                    UNIT_ASSERT(schema.GetIndexes().GetByName("test_index"));
                }
            }

            for (const bool existingIndex : {false, true}) {
                auto schema = original;
                if (existingIndex) {
                    NKikimrSchemeOp::TColumnTableSchema persisted;
                    original.Serialize(persisted);
                    *persisted.AddIndexes() = index;
                    schema = TOlapSchema();
                    schema.ParseFromLocalDB(persisted);
                }

                NKikimrSchemeOp::TAlterColumnTableSchema proto;
                *proto.AddUpsertIndexes() = request;
                TOlapSchemaUpdate update;
                TSimpleErrorCollector errors;
                UNIT_ASSERT_C(update.Parse(proto, errors), errors->GetErrorDescription());
                const bool success = schema.Update(update, errors);
                UNIT_ASSERT_VALUES_EQUAL_C(success, message.empty(), errors->GetErrorDescription());
                if (!success) {
                    // Preserve the constructor's existing error status.
                    UNIT_ASSERT_VALUES_EQUAL(errors->GetStatus(), NKikimrScheme::StatusSchemeError);
                    UNIT_ASSERT_STRING_CONTAINS(errors->GetErrorMessage(), message);
                } else {
                    UNIT_ASSERT(schema.GetIndexes().GetByName("test_index"));
                }
            }
        };

        check(MakeSchema("Json", NScheme::NTypeIds::Json), "inappropriate column type for bloom index: Json");
        check(MakeSchema("Yson", NScheme::NTypeIds::Yson), "inappropriate column type for bloom index: Yson");
        check(MakeSchema("Utf8", NScheme::NTypeIds::Utf8));
        check(MakeSchema("Int32", NScheme::NTypeIds::Int32));
        check(MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument));
        check(MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument, true), {}, true);
    }

    Y_UNIT_TEST(LegacyBloomUnsupportedColumnTypesDoNotBlockCleanup) {
        for (const auto typeId : {NScheme::NTypeIds::Json, NScheme::NTypeIds::Yson}) {
            const TString typeName = typeId == NScheme::NTypeIds::Json ? "Json" : "Yson";
            NKikimrSchemeOp::TColumnTableSchema persisted;
            MakeSchema(typeName, typeId).Serialize(persisted);
            *persisted.AddIndexes() = MakeIndex("BLOOM_FILTER");

            TOlapSchema schema;
            schema.ParseFromLocalDB(persisted);
            UNIT_ASSERT(schema.GetIndexes().GetByName("test_index"));

            // An unrelated valid index can still be created and renamed alongside the legacy index.
            NKikimrSchemeOp::TAlterColumnTableSchema upsertProto;
            auto request = MakeRequest("BLOOM_FILTER");
            request.SetName("valid_index");
            request.MutableBloomFilter()->SetColumnNames(0, "key");
            *upsertProto.AddUpsertIndexes() = request;
            TOlapSchemaUpdate upsert;
            TSimpleErrorCollector upsertErrors;
            UNIT_ASSERT_C(upsert.Parse(upsertProto, upsertErrors), upsertErrors->GetErrorDescription());
            UNIT_ASSERT_C(schema.Update(upsert, upsertErrors), upsertErrors->GetErrorDescription());

            NKikimrSchemeOp::TAlterColumnTableSchema renameProto;
            auto* renameIndex = renameProto.AddMoveIndex();
            renameIndex->SetSourceName("valid_index");
            renameIndex->SetDestinationName("renamed_index");
            TOlapSchemaUpdate rename;
            TSimpleErrorCollector renameErrors;
            UNIT_ASSERT_C(rename.Parse(renameProto, renameErrors), renameErrors->GetErrorDescription());
            UNIT_ASSERT_C(schema.Update(rename, renameErrors), renameErrors->GetErrorDescription());
            UNIT_ASSERT(schema.GetIndexes().GetByName("test_index"));
            UNIT_ASSERT(schema.GetIndexes().GetByName("renamed_index"));
            UNIT_ASSERT(!schema.GetIndexes().GetByName("valid_index"));

            schema.Serialize(persisted);
            TOlapSchema restored;
            restored.ParseFromLocalDB(persisted);
            UNIT_ASSERT_VALUES_EQUAL(restored.GetIndexes().GetIndexes().size(), 2);

            NKikimrSchemeOp::TAlterColumnTableSchema dropProto;
            dropProto.AddDropIndexes("test_index");
            TOlapSchemaUpdate drop;
            TSimpleErrorCollector dropErrors;
            UNIT_ASSERT_C(drop.Parse(dropProto, dropErrors), dropErrors->GetErrorDescription());
            UNIT_ASSERT_C(restored.Update(drop, dropErrors), dropErrors->GetErrorDescription());
            UNIT_ASSERT(!restored.GetIndexes().GetByName("test_index"));
            UNIT_ASSERT(restored.GetIndexes().GetByName("renamed_index"));
            UNIT_ASSERT_VALUES_EQUAL(restored.GetIndexes().GetIndexes().size(), 1);
        }
    }

    Y_UNIT_TEST(CategoryBloomRequiresJsonSubColumns) {
        const auto check = [](const TOlapSchema& original, const TString& message, bool subColumnExtractor = false) {
            auto index = MakeIndex("CATEGORY_BLOOM_FILTER");
            auto request = MakeRequest("CATEGORY_BLOOM_FILTER");
            if (subColumnExtractor) {
                SetSubColumn(index.MutableBloomFilter()->MutableDataExtractor());
                SetSubColumn(request.MutableBloomFilter()->MutableDataExtractor());
            }
            CheckSchema(original, index, message);

            for (const bool existingIndex : {false, true}) {
                auto schema = original;
                if (existingIndex) {
                    // Legacy indexes remain loadable, but modifications must satisfy the new checks.
                    NKikimrSchemeOp::TColumnTableSchema persisted;
                    original.Serialize(persisted);
                    *persisted.AddIndexes() = MakeIndex("CATEGORY_BLOOM_FILTER");
                    schema = TOlapSchema();
                    schema.ParseFromLocalDB(persisted);
                }

                NKikimrSchemeOp::TAlterColumnTableSchema proto;
                *proto.AddUpsertIndexes() = request;
                TOlapSchemaUpdate update;
                TSimpleErrorCollector errors;
                UNIT_ASSERT_C(update.Parse(proto, errors), errors->GetErrorDescription());
                const bool success = schema.Update(update, errors);
                UNIT_ASSERT_VALUES_EQUAL_C(success, message.empty(), errors->GetErrorDescription());
                if (!success) {
                    UNIT_ASSERT_VALUES_EQUAL(errors->GetStatus(), NKikimrScheme::StatusInvalidParameter);
                    UNIT_ASSERT_STRING_CONTAINS(errors->GetErrorMessage(), "Invalid index 'test_index'");
                    UNIT_ASSERT_STRING_CONTAINS(errors->GetErrorMessage(), message);
                } else {
                    UNIT_ASSERT(schema.GetIndexes().GetByName("test_index"));
                }
            }
        };

        check(MakeSchema("Int32", NScheme::NTypeIds::Int32), "requires a JsonDocument column");
        check(MakeSchema("Utf8", NScheme::NTypeIds::Utf8), "requires a JsonDocument column");
        check(MakeSchema("Json", NScheme::NTypeIds::Json), "requires a JsonDocument column");
        check(MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument), "requires sub_columns accessor");
        check(MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument, true), "");
        check(MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument, true), "requires DEFAULT data extractor", true);
    }

    Y_UNIT_TEST(SubColumnIndexesRequireSubColumnsAccessor) {
        for (const TString className : {"BLOOM_FILTER", "BLOOM_NGRAMM_FILTER"}) {
            auto index = MakeIndex(className);
            auto request = MakeRequest(className);
            if (className == "BLOOM_NGRAMM_FILTER") {
                SetSubColumn(index.MutableBloomNGrammFilter()->MutableDataExtractor());
                SetSubColumn(request.MutableBloomNGrammFilter()->MutableDataExtractor());
            } else {
                SetSubColumn(index.MutableBloomFilter()->MutableDataExtractor());
                SetSubColumn(request.MutableBloomFilter()->MutableDataExtractor());
            }
            CheckSchema(MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument), index, "sub_columns");
            CheckSchema(MakeSchema("Utf8", NScheme::NTypeIds::Utf8), index, "JsonDocument");
            CheckSchema(MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument, true), index);

            for (bool subColumns : {false, true}) {
                auto schema = MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument, subColumns);
                NKikimrSchemeOp::TAlterColumnTableSchema proto;
                *proto.AddUpsertIndexes() = request;
                TOlapSchemaUpdate update;
                TSimpleErrorCollector errors;
                UNIT_ASSERT(update.Parse(proto, errors));
                UNIT_ASSERT_VALUES_EQUAL_C(schema.Update(update, errors), subColumns, errors->GetErrorDescription());
                if (!subColumns) {
                    UNIT_ASSERT_C(errors->GetErrorDescription().Contains("sub_columns"), errors->GetErrorDescription());
                }
            }
        }
    }

    Y_UNIT_TEST(InvalidSubColumnPathsReturnErrors) {
        auto index = MakeIndex("BLOOM_FILTER");
        auto request = MakeRequest("BLOOM_FILTER");
        SetSubColumn(index.MutableBloomFilter()->MutableDataExtractor());
        SetSubColumn(request.MutableBloomFilter()->MutableDataExtractor());
        index.MutableBloomFilter()->MutableDataExtractor()->MutableSubColumn()->SetSubColumnName("\"unterminated");
        request.MutableBloomFilter()->MutableDataExtractor()->MutableSubColumn()->SetSubColumnName("\"unterminated");
        auto schema = MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument, true);
        CheckSchema(schema, index, "Invalid sub_column_name");

        NKikimrSchemeOp::TAlterColumnTableSchema proto;
        *proto.AddUpsertIndexes() = request;
        TOlapSchemaUpdate update;
        TSimpleErrorCollector errors;
        UNIT_ASSERT(update.Parse(proto, errors));
        UNIT_ASSERT(!schema.Update(update, errors));
        UNIT_ASSERT_C(errors->GetErrorDescription().Contains("Invalid sub_column_name"), errors->GetErrorDescription());
    }

    Y_UNIT_TEST(LegacyInvalidSubColumnIndexesCanBeDroppedSeparately) {
        auto schema = MakeSchema("JsonDocument", NScheme::NTypeIds::JsonDocument, true);
        NKikimrSchemeOp::TColumnTableSchema persisted;
        schema.Serialize(persisted);

        ui32 id = 3;
        for (const TString className : {"BLOOM_FILTER", "BLOOM_NGRAMM_FILTER"}) {
            auto index = MakeIndex(className);
            index.SetId(id++);
            index.SetName(className);
            auto* extractor = className == "BLOOM_FILTER"
                ? index.MutableBloomFilter()->MutableDataExtractor()
                : index.MutableBloomNGrammFilter()->MutableDataExtractor();
            SetSubColumn(extractor);
            extractor->MutableSubColumn()->SetSubColumnName("\"unterminated");
            CheckSchema(schema, index, "Invalid sub_column_name");
            *persisted.AddIndexes() = index;
        }

        // Each request drops one index and leaves any other legacy indexes untouched.
        ui32 remaining = 2;
        for (const TString indexName : {"BLOOM_FILTER", "BLOOM_NGRAMM_FILTER"}) {
            TOlapSchema restored;
            restored.ParseFromLocalDB(persisted);
            UNIT_ASSERT_VALUES_EQUAL(restored.GetIndexes().GetIndexes().size(), remaining);
            UNIT_ASSERT(restored.GetIndexes().GetByName(indexName));

            NKikimrSchemeOp::TAlterColumnTableSchema proto;
            proto.AddDropIndexes(indexName);
            TOlapSchemaUpdate update;
            TSimpleErrorCollector errors;
            UNIT_ASSERT_C(update.Parse(proto, errors), errors->GetErrorDescription());
            UNIT_ASSERT_C(restored.Update(update, errors), errors->GetErrorDescription());
            UNIT_ASSERT(!restored.GetIndexes().GetByName(indexName));
            --remaining;
            UNIT_ASSERT_VALUES_EQUAL(restored.GetIndexes().GetIndexes().size(), remaining);
            restored.Serialize(persisted);
            UNIT_ASSERT_VALUES_EQUAL(persisted.IndexesSize(), remaining);
        }
    }

    Y_UNIT_TEST(CountMinSketchRejectsMultipleColumns) {
        auto schema = MakeSchema("Utf8", NScheme::NTypeIds::Utf8);
        NKikimrSchemeOp::TAlterColumnTableSchema proto;
        *proto.AddUpsertIndexes() = MakeRequest("COUNT_MIN_SKETCH");
        proto.MutableUpsertIndexes(0)->MutableCountMinSketch()->AddColumnNames("key");
        TOlapSchemaUpdate update;
        TSimpleErrorCollector errors;
        UNIT_ASSERT(update.Parse(proto, errors));
        UNIT_ASSERT(!schema.Update(update, errors));
        UNIT_ASSERT_C(errors->GetErrorDescription().Contains("exactly one"), errors->GetErrorDescription());
    }

    Y_UNIT_TEST(JsonUintParametersDoNotTruncate) {
        using namespace NOlap::NIndexes::NIndexParameters;
        std::optional<ui32> size;
        NJson::TJsonValue json;
        json[NGrammSize] = (ui64(1) << 32) + 3;
        auto status = MakeOptionalUintField(NGrammSize, size, "invalid ngram size").Parse(json);
        UNIT_ASSERT(status.IsFail());
        UNIT_ASSERT(!size);
        json[NGrammSize] = ui64(3);
        UNIT_ASSERT(MakeOptionalUintField(NGrammSize, size, "invalid ngram size").Parse(json));
        UNIT_ASSERT_VALUES_EQUAL(*size, 3);
    }
}

} // namespace NKikimr::NSchemeShard
