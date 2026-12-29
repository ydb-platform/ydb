#include <library/cpp/testing/unittest/registar.h>

#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/lib/idx_test/idx_test_checker.h>
#include <ydb/public/lib/idx_test/idx_test_stress_generator.h>

#include <util/generic/hash_set.h>
#include <util/generic/is_in.h>
#include <util/generic/yexception.h>

namespace NIdxTest::NStress {
namespace {

Ydb::Table::DescribeTableResult SchemaProto(bool serialPk, bool indexTenant) {
    Ydb::Table::DescribeTableResult table;
    auto add = [&](const char* name, bool nullable) {
        auto* column = table.add_columns();
        column->set_name(name);
        auto* type = column->mutable_type();
        if (nullable) {
            type = type->mutable_optional_type()->mutable_item();
        }
        type->set_type_id(Ydb::Type::INT32);
        return column;
    };
    add("tenant", false);
    auto* pk = add("id", !serialPk);
    if (serialPk) {
        pk->mutable_from_sequence()->set_name("seq");
    }
    add("u", true);
    add("c", true)->mutable_from_literal()->mutable_value()->set_int32_value(42);
    add("s", false)->mutable_from_sequence()->set_name("payload_seq");
    add("required", false);
    table.add_primary_key("tenant");
    table.add_primary_key("id");
    auto* index = table.add_indexes();
    index->set_name("idx");
    index->set_status(Ydb::Table::TableIndexDescription::STATUS_READY);
    index->mutable_global_unique_index();
    if (indexTenant) {
        index->add_index_columns("tenant");
    }
    index->add_index_columns("u");
    index->add_data_columns("c");
    return table;
}

NYdb::NTable::TTableDescription Schema(bool serialPk = false, bool indexTenant = true) {
    return NYdb::NTable::TTableDescription(SchemaProto(serialPk, indexTenant), NYdb::NTable::TDescribeTableSettings());
}

NYdb::NTable::TTableDescription SmallSchema(bool composite, Ydb::Type::PrimitiveTypeId payload) {
    Ydb::Table::DescribeTableResult table;
    auto* key = table.add_columns();
    key->set_name("k");
    key->mutable_type()->set_type_id(Ydb::Type::INT32);
    table.add_primary_key("k");
    auto* value = table.add_columns();
    value->set_name("v");
    value->mutable_type()->set_type_id(payload);
    if (composite) {
        table.add_primary_key("v");
    }
    return NYdb::NTable::TTableDescription(std::move(table), NYdb::NTable::TDescribeTableSettings());
}

} // namespace

Y_UNIT_TEST_SUITE(IdxTestStress) {
    Y_UNIT_TEST(BuildingIndexRejectedBeforeDmlAndBeforeCheck) {
        for (bool unique : {false, true}) {
            auto table = SchemaProto(false, true);
            auto* index = table.mutable_indexes(0);
            if (!unique) {
                index->mutable_global_index();
            }
            index->set_status(Ydb::Table::TableIndexDescription::STATUS_BUILDING);
            const NYdb::NTable::TTableDescription schema(std::move(table), NYdb::NTable::TDescribeTableSettings());
            UNIT_ASSERT_EXCEPTION_CONTAINS(TGenerator("/Root/T", schema, TStressSettings{}),
                yexception, "Index idx on /Root/T is still building");
            const NDetail::TReadRows read = [](const auto&, const auto&, const auto&) {
                UNIT_FAIL("Checker must reject an incomplete index before reading any rows");
            };
            UNIT_ASSERT_EXCEPTION_CONTAINS(NDetail::CheckIndexes("/Root/T", schema, IChecker::EIndexScope::Synchronous, read),
                yexception, "Index idx on /Root/T is still building");
            UNIT_ASSERT_EXCEPTION_CONTAINS(NDetail::CheckIndexes("/Root/T", schema, IChecker::EIndexScope::SynchronousAllowEmpty, read),
                yexception, "Index idx on /Root/T is still building");
        }
    }

    Y_UNIT_TEST(BuildingAsyncIndexDoesNotBlockStress) {
        auto table = SchemaProto(false, true);
        auto* index = table.add_indexes();
        index->set_name("pending");
        index->add_index_columns("c");
        index->mutable_global_async_index();
        index->set_status(Ydb::Table::TableIndexDescription::STATUS_BUILDING);
        const NYdb::NTable::TTableDescription schema(std::move(table), NYdb::NTable::TDescribeTableSettings());
        TGenerator generator("/Root/T", schema, TStressSettings{});
        UNIT_ASSERT_VALUES_EQUAL(generator.IndexCount(), 1);
        NDetail::CheckIndexes("/Root/T", schema, IChecker::EIndexScope::Synchronous,
            [](const TString& path, const auto&, const auto&) {
                UNIT_ASSERT(path == "/Root/T" || path == "/Root/T/idx/indexImplTable");
            });
    }

    Y_UNIT_TEST(OnlineKeyMustDifferFromPrimaryKey) {
        TStressSettings settings;
        settings.OnlineIndexes = 1;
        for (bool composite : {false, true}) {
            const auto schema = SmallSchema(composite, Ydb::Type::INT32);
            TGenerator generator("/Root/T", schema, settings);
            bool seenSingle = false;
            bool seenPair = false;
            for (ui64 seed = 0; seed < 100; ++seed) {
                const auto index = generator.MakeIndex(seed, seed % 2);
                const auto& key = index.GetIndexColumns();
                UNIT_ASSERT(key != schema.GetPrimaryKeyColumns());
                seenSingle |= key.size() == 1;
                seenPair |= key.size() == 2;
            }
            UNIT_ASSERT(seenSingle && seenPair);
        }
        // The only indexable column is the entire PK.
        const auto schema = SmallSchema(false, Ydb::Type::DOUBLE);
        UNIT_ASSERT_EXCEPTION_CONTAINS(TGenerator("/Root/T", schema, settings), yexception, "No valid secondary index key");
        settings.OnlineIndexes = 0;
        settings.OnlineUniqueIndexes = 1;
        UNIT_ASSERT_EXCEPTION_CONTAINS(TGenerator("/Root/T", schema, settings), yexception, "No valid secondary index key");
        settings.OnlineUniqueIndexes = 0;
        UNIT_ASSERT_NO_EXCEPTION(TGenerator("/Root/T", schema, settings));
    }

    Y_UNIT_TEST(OnlineKeyIncludesAppendedPrimaryKeyColumns) {
        TStressSettings settings;
        settings.OnlineIndexes = 1;
        // The PK is (tenant, id). The physical key can include at most one
        // extra column when the configured limit is three.
        for (ui32 limit : {2u, 3u}) {
            settings.MaxTableKeyColumns = limit;
            TGenerator generator("/Root/T", Schema(), settings);
            bool reachedLimit = false;
            for (ui64 seed = 0; seed < 100; ++seed) {
                const auto index = generator.MakeIndex(seed, seed % 2);
                THashSet<std::string> physicalKey{"tenant", "id"};
                const auto& key = index.GetIndexColumns();
                UNIT_ASSERT(!key.empty());
                physicalKey.insert(key.begin(), key.end());
                UNIT_ASSERT(physicalKey.size() <= limit);
                reachedLimit |= physicalKey.size() == limit;
            }
            UNIT_ASSERT(reachedLimit);
        }
        settings.MaxTableKeyColumns = 1;
        UNIT_ASSERT_EXCEPTION_CONTAINS(TGenerator("/Root/T", Schema(), settings), yexception, "key column limit");
    }

    Y_UNIT_TEST(RejectUnsupportedPayloadBeforeGeneration) {
        const auto schema = SmallSchema(false, Ydb::Type::TIMESTAMP);
        UNIT_ASSERT_EXCEPTION_CONTAINS(TGenerator("/Root/T", schema, TStressSettings{}), yexception, "column v");
    }

    Y_UNIT_TEST(ExpressionColumnsAreIncludedInIndexesAndOmittedFromWrites) {
        auto table = SchemaProto(false, true);
        table.mutable_columns(3)->mutable_default_from_expression()->set_expression("RandomNumber(1) % 100ul");
        auto* column = table.add_columns();
        column->set_name("generated");
        column->mutable_type()->set_type_id(Ydb::Type::INT32);
        auto* expression = column->mutable_generated_from_expression();
        expression->set_expression("COALESCE(c, 0) + 1");
        expression->set_mode(Ydb::Table::GeneratedExpression::MODE_STORED);
        table.mutable_indexes(0)->add_index_columns("generated");

        NYdb::NTable::TDescribeTableSettings describeSettings;
        const NYdb::NTable::TTableDescription schema(Ydb::Table::DescribeTableResult(table), describeSettings);
        TStressSettings settings;
        UNIT_ASSERT_EXCEPTION_CONTAINS(TGenerator("/Root/T", schema, settings), yexception, "require opt-in");
        settings.AllowColumnExpressions = true;
        settings.UniqueReuse = 100;
        settings.SerialDuplicates = 0;
        settings.AllColumns = settings.OmitAllDefaults = 50;
        const TGenerator generator("/Root/T", schema, settings);
        bool seenFullWrite = false;
        bool seenOmittedDefault = false;
        bool seenGeneratedKey = false;
        bool seenGeneratedCover = false;
        for (ui64 seed = 0; seed < 100; ++seed) {
            const auto index = generator.MakeIndex(seed, false);
            seenGeneratedKey |= IsIn(index.GetIndexColumns(), "generated");
            seenGeneratedCover |= IsIn(index.GetDataColumns(), "generated");
            for (const auto& stmt : generator.Generate(seed)) {
                UNIT_ASSERT(!stmt.Sql.Contains("generated"));
                UNIT_ASSERT(!stmt.Scenario);
                seenFullWrite |= stmt.Coverage.FullWrite;
                seenOmittedDefault |= stmt.Coverage.OmittedExpressionDefault > 0;
            }
        }
        UNIT_ASSERT(seenFullWrite && seenOmittedDefault && seenGeneratedKey && seenGeneratedCover);

        auto* index = table.mutable_indexes(0);
        index->mutable_index_columns()->RemoveLast();
        index->add_data_columns("generated");
        const NYdb::NTable::TTableDescription coverSchema(Ydb::Table::DescribeTableResult(table), describeSettings);
        const auto reuse = TGenerator("/Root/T", coverSchema, settings).Generate(42);
        UNIT_ASSERT_VALUES_EQUAL(reuse.front().Scenario, "unique_reuse");
        for (const auto& stmt : reuse) {
            UNIT_ASSERT(!stmt.Sql.Contains("generated"));
        }

        expression->set_mode(Ydb::Table::GeneratedExpression::MODE_VIRTUAL);
        const NYdb::NTable::TTableDescription virtualSchema(std::move(table), describeSettings);
        UNIT_ASSERT_EXCEPTION_CONTAINS(TGenerator("/Root/T", virtualSchema, settings), yexception, "Only STORED");
    }

    Y_UNIT_TEST(ReuseCompositeUniqueKeyInFourRequests) {
        TStressSettings settings;
        settings.UniqueReuse = 100;
        settings.SerialDuplicates = 0;
        settings.NullPk = settings.NullValue = 100;
        TGenerator generator("/Root/T", Schema(), settings);
        const auto tx = generator.Generate(42);
        UNIT_ASSERT_VALUES_EQUAL(tx.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(tx[0].Scenario, "unique_reuse");
        UNIT_ASSERT_VALUES_EQUAL(tx[0].Operation, "UPSERT");
        UNIT_ASSERT_VALUES_EQUAL(tx[1].Operation, "UPDATE");
        UNIT_ASSERT_VALUES_EQUAL(tx[2].Operation, "UPDATE");
        UNIT_ASSERT_VALUES_EQUAL(tx[3].Operation, "INSERT");
        const auto setup = tx[0].Params.GetValue("$rows");
        const auto insert = tx[3].Params.GetValue("$rows");
        UNIT_ASSERT(setup && insert);
        UNIT_ASSERT_VALUES_EQUAL(setup->GetProto().items_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(insert->GetProto().items_size(), 1);
        const auto& a = setup->GetProto().items(0);
        const auto& b = setup->GetProto().items(1);
        const auto& c = insert->GetProto().items(0);
        // tenant is shared by the PK and UNIQUE. id identifies the owner,
        // u is transferred, and the UPDATEs must leave c out of SET.
        for (const auto* row : {&a, &b, &c}) {
            UNIT_ASSERT_VALUES_EQUAL(row->items(0).int32_value(), a.items(0).int32_value());
            UNIT_ASSERT(!row->items(1).has_null_flag_value());
            UNIT_ASSERT(!row->items(2).has_null_flag_value());
        }
        for (int id : {1, 3}) {
            UNIT_ASSERT_UNEQUAL(a.items(id).int32_value(), b.items(id).int32_value());
            UNIT_ASSERT_UNEQUAL(a.items(id).int32_value(), c.items(id).int32_value());
            UNIT_ASSERT_UNEQUAL(b.items(id).int32_value(), c.items(id).int32_value());
        }
        auto param = [&](size_t i, const char* name) {
            const auto v = tx[i].Params.GetValue(name);
            UNIT_ASSERT(v && !v->GetProto().has_null_flag_value());
            return v->GetProto().int32_value();
        };
        for (size_t i : {1u, 2u}) {
            UNIT_ASSERT_VALUES_EQUAL(param(i, "$p0"), a.items(0).int32_value());
            UNIT_ASSERT_VALUES_EQUAL(param(i, "$p1"), setup->GetProto().items(i - 1).items(1).int32_value());
            UNIT_ASSERT(!tx[i].Params.GetValue("$p3"));
        }
        UNIT_ASSERT_UNEQUAL(a.items(2).int32_value(), b.items(2).int32_value());
        UNIT_ASSERT_UNEQUAL(param(1, "$p2"), a.items(2).int32_value());
        UNIT_ASSERT_UNEQUAL(param(1, "$p2"), b.items(2).int32_value());
        UNIT_ASSERT_VALUES_EQUAL(param(2, "$p2"), a.items(2).int32_value());
        UNIT_ASSERT_VALUES_EQUAL(c.items(2).int32_value(), b.items(2).int32_value());
    }

    Y_UNIT_TEST(DuplicatePkWithIndexedSerialOmitted) {
        TStressSettings settings;
        settings.UniqueReuse = 0;
        settings.SerialDuplicates = 100;
        settings.OmitSerialPk = 100;
        for (bool inKey : {false, true}) {
            auto table = SchemaProto(true, true);
            auto* index = table.mutable_indexes(0);
            if (inKey) {
                index->add_index_columns("s");
            } else {
                index->add_data_columns("s");
            }
            const NYdb::NTable::TTableDescription schema(std::move(table), NYdb::NTable::TDescribeTableSettings());
            for (ui32 returning : {0u, 100u}) {
                settings.Returning = returning;
                TGenerator generator("/Root/T", schema, settings);
                const auto tx = generator.Generate(42);
                UNIT_ASSERT_VALUES_EQUAL(tx.size(), 1);
                const auto& stmt = tx.front();
                UNIT_ASSERT_VALUES_EQUAL(stmt.Scenario, "serial_duplicates");
                UNIT_ASSERT_VALUES_EQUAL(stmt.Operation, "UPSERT");
                UNIT_ASSERT_VALUES_EQUAL(stmt.Sql.EndsWith(" RETURNING *;"), returning != 0);
                UNIT_ASSERT_VALUES_EQUAL(stmt.Coverage.OmittedSerial, 4);
                UNIT_ASSERT_VALUES_EQUAL(stmt.Coverage.OmittedSerialPk, 0);
                UNIT_ASSERT_VALUES_EQUAL(stmt.Coverage.DuplicatePkRows, 3);
                const auto rows = stmt.Params.GetValue("$rows");
                UNIT_ASSERT(rows);
                const auto& fields = rows->GetType().GetProto().list_type().item().struct_type().members();
                UNIT_ASSERT_VALUES_EQUAL(fields.size(), 5);
                UNIT_ASSERT_VALUES_EQUAL(fields[1].name(), "id");
                UNIT_ASSERT_VALUES_EQUAL(fields[4].name(), "required");
                THashSet<i32> payloads;
                for (const auto& row : rows->GetProto().items()) {
                    payloads.insert(row.items(4).int32_value());
                }
                UNIT_ASSERT_VALUES_EQUAL(payloads.size(), 4);
            }
        }
    }

    Y_UNIT_TEST(DirectedScenariosRespectSchemaAndLimits) {
        TStressSettings settings;
        settings.UniqueReuse = 100;
        settings.SerialDuplicates = 0;
        settings.MaxOperations = 3;
        TGenerator shortTx("/Root/T", Schema(), settings);
        UNIT_ASSERT(shortTx.Generate(42).front().Scenario.empty());
        settings.MaxOperations = 4;
        settings.MaxRows = 1;
        TGenerator singleRow("/Root/T", Schema(), settings);
        UNIT_ASSERT(singleRow.Generate(42).front().Scenario.empty());
        settings.MaxRows = 4;
        settings.UniqueReuse = 0;
        settings.SerialDuplicates = 100;
        TGenerator unindexedSerial("/Root/T", Schema(true), settings);
        UNIT_ASSERT(unindexedSerial.Generate(42).front().Scenario.empty());
    }

    Y_UNIT_TEST(InteractiveHistoryAndNullPredicates) {
        TStressSettings settings;
        settings.UniqueReuse = settings.SerialDuplicates = 0;
        settings.PreviousOperation = 100;
        settings.AnyOperation = 0;
        settings.NullPk = 100;
        settings.Returning = 100;
        TGenerator generator("/Root/T", Schema(), settings);
        THashSet<TString> operations;
        bool linked = false;
        for (ui64 seed = 0; seed < 100; ++seed) {
            auto tx = generator.Generate(seed);
            UNIT_ASSERT(!tx.empty() && tx.size() <= 4);
            for (size_t i = 0; i < tx.size(); ++i) {
                const auto& statement = tx[i];
                UNIT_ASSERT_VALUES_EQUAL(statement.Source, i ? "previous" : "random");
                linked |= i != 0;
                UNIT_ASSERT(statement.Sql.EndsWith(" RETURNING *;"));
                UNIT_ASSERT(!statement.Sql.Contains("COMMIT"));
                operations.insert(statement.Operation);
                // Later related operations can deliberately change a NULL PK to a non-NULL value.
                if (i == 0 && (statement.Operation == "DELETE" || statement.Operation == "UPDATE")) {
                    UNIT_ASSERT_C(statement.Sql.Contains("`id` IS NULL"), statement.Sql);
                    UNIT_ASSERT(!statement.Sql.Contains("`tenant` IS NULL"));
                }
            }
        }
        UNIT_ASSERT(linked);
        UNIT_ASSERT_VALUES_EQUAL(operations.size(), 7);
    }

    Y_UNIT_TEST(ForcedDuplicates) {
        for (ui32 kind = 0; kind < 3; ++kind) {
            TStressSettings settings;
            settings.AllColumns = 100;
            settings.OmitAllDefaults = 0;
            settings.DuplicatePk = kind == 0 ? 100 : 0;
            settings.DuplicateIndex = kind == 1 ? 100 : 0;
            settings.DuplicateRow = kind == 2 ? 100 : 0;
            settings.MaxRows = 2;
            settings.MaxOperations = 1;
            TGenerator generator("/Root/T", Schema(true), settings);
            bool checked = false;
            for (ui64 seed = 0; seed < 100; ++seed) {
                const auto tx = generator.Generate(seed);
                const auto& statement = tx.front();
                const auto rows = statement.Params.GetValue("$rows");
                if (!rows || rows->GetProto().items_size() != 2 || statement.Operation == "DELETE ON") {
                    continue;
                }
                UNIT_ASSERT_VALUES_EQUAL(statement.Coverage.Rows, 2);
                UNIT_ASSERT_VALUES_EQUAL(statement.Coverage.DuplicatePkRows, kind == 0 ? 1 : 0);
                UNIT_ASSERT_VALUES_EQUAL(statement.Coverage.DuplicateIndexRows, kind == 1 ? 1 : 0);
                UNIT_ASSERT_VALUES_EQUAL(statement.Coverage.DuplicateRows, kind == 2 ? 1 : 0);
                const auto& a = rows->GetProto().items(0);
                const auto& b = rows->GetProto().items(1);
                UNIT_ASSERT_VALUES_EQUAL(a.items_size(), 6);
                UNIT_ASSERT_VALUES_EQUAL(a.items(0).int32_value(), b.items(0).int32_value());
                if (kind == 1) {
                    UNIT_ASSERT_UNEQUAL(a.items(1).int32_value(), b.items(1).int32_value());
                    UNIT_ASSERT_VALUES_EQUAL(a.items(2).SerializeAsString(), b.items(2).SerializeAsString());
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(a.items(1).int32_value(), b.items(1).int32_value());
                    UNIT_ASSERT_VALUES_EQUAL(a.SerializeAsString() == b.SerializeAsString(), kind == 2);
                }
                checked = true;
            }
            UNIT_ASSERT(checked);
        }
    }

    Y_UNIT_TEST(IneligibleDuplicatesAndAccidentalCollisions) {
        TStressSettings settings;
        settings.MaxRows = 2;
        settings.MaxOperations = 1;
        settings.KeyPoolSize = 1;
        settings.NullPk = settings.NullValue = 0;
        settings.DuplicateRow = 0;
        settings.DuplicatePk = settings.DuplicateIndex = 50;
        settings.AllColumns = settings.OmitAllDefaults = 0;
        settings.OmitColumn = 100;
        TGenerator generator("/Root/T", Schema(), settings);
        bool checkedDelete = false;
        bool checkedWrite = false;
        for (ui64 seed = 0; seed < 100; ++seed) {
            for (const auto& stmt : generator.Generate(seed)) {
                if (stmt.Coverage.Rows != 2) {
                    continue;
                }
                if (stmt.Operation == "DELETE ON") {
                    UNIT_ASSERT_VALUES_EQUAL(stmt.Duplicates, "independent");
                    // Both PKs are equal by chance despite disabled duplicate-row generation.
                    UNIT_ASSERT_VALUES_EQUAL(stmt.Coverage.DuplicateRows, 1);
                    checkedDelete = true;
                } else if (stmt.Operation != "UPDATE ON" && stmt.RequestedDuplicates == "duplicate_index") {
                    // Column u is omitted and no complete secondary key is available.
                    UNIT_ASSERT_VALUES_EQUAL(stmt.Duplicates, "duplicate_pk");
                    UNIT_ASSERT_VALUES_EQUAL(stmt.Coverage.DuplicatePkRows, 1);
                    checkedWrite = true;
                }
            }
        }
        UNIT_ASSERT(checkedDelete && checkedWrite);
    }

    Y_UNIT_TEST(DuplicateIndexWithOmittedSerialPk) {
        TStressSettings settings;
        settings.KeyPoolSize = 2;
        settings.MaxOperations = 1;
        settings.MaxRows = 2;
        settings.AllColumns = settings.OmitAllDefaults = 0;
        settings.OmitSerialPk = 100;
        settings.OmitColumn = settings.NullValue = 0;
        settings.DuplicatePk = settings.DuplicateIndex = settings.DuplicateRow = 0;
        TGenerator generator("/Root/T", Schema(true, false), settings);
        bool seenDistinct = false;
        bool seenUnknown = false;
        for (ui64 seed = 0; seed < 300; ++seed) {
            const auto tx = generator.Generate(seed);
            const auto& stmt = tx.front();
            if (stmt.Coverage.OmittedSerialPk != 2) {
                continue;
            }
            const auto rows = stmt.Params.GetValue("$rows");
            UNIT_ASSERT(rows);
            // With id omitted, the first two fields are tenant and u.
            const auto& a = rows->GetProto().items(0);
            const auto& b = rows->GetProto().items(1);
            if (a.items(1).int32_value() != b.items(1).int32_value()) {
                continue;
            }
            const bool distinct = a.items(0).int32_value() != b.items(0).int32_value();
            UNIT_ASSERT_VALUES_EQUAL(stmt.Coverage.DuplicateIndexRows, distinct ? 1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(stmt.Coverage.DuplicatePkRows, 0);
            seenDistinct |= distinct;
            seenUnknown |= !distinct;
        }
        UNIT_ASSERT(seenDistinct && seenUnknown);
    }

    Y_UNIT_TEST(RelatedWritesRespectProjectionAndNullSettings) {
        TStressSettings settings;
        settings.PreviousOperation = 100;
        settings.AnyOperation = 0;
        settings.AllColumns = settings.OmitAllDefaults = 0;
        settings.OmitColumn = settings.OmitDefault = settings.OmitSerial = 0;
        settings.NullValue = settings.NullPk = 0;
        settings.MaxRows = 1;
        TGenerator generator("/Root/T", Schema(), settings);
        bool checkedIncomplete = false;
        bool checkedCover = false;
        for (ui64 seed = 0; seed < 300; ++seed) {
            const auto tx = generator.Generate(seed);
            for (size_t i = 0; i < tx.size(); ++i) {
                const auto& stmt = tx[i];
                UNIT_ASSERT(stmt.Mutation != "toggle_null");
                if (stmt.Operation == "DELETE" || stmt.Operation == "DELETE ON") {
                    continue;
                }
                UNIT_ASSERT(stmt.Coverage.FullWrite);
                const auto rows = stmt.Params.GetValue("$rows");
                if (rows) {
                    for (const auto& cell : rows->GetProto().items(0).items()) {
                        UNIT_ASSERT(!cell.has_null_flag_value());
                    }
                }
                if (i && (tx[i - 1].Operation == "DELETE" || tx[i - 1].Operation == "DELETE ON")) {
                    UNIT_ASSERT_VALUES_EQUAL(stmt.Mutation, "partial_source");
                    UNIT_ASSERT_VALUES_EQUAL(stmt.Coverage.ReusedPkRows, 1);
                    checkedIncomplete = true;
                }
                if (stmt.Mutation == "cover" && rows) {
                    const auto previous = tx[i - 1].Params.GetValue("$rows");
                    if (previous) {
                        for (int id = 0; id < 6; ++id) {
                            const auto& before = previous->GetProto().items(0).items(id);
                            const auto& after = rows->GetProto().items(0).items(id);
                            UNIT_ASSERT_VALUES_EQUAL(before.SerializeAsString() != after.SerializeAsString(), id == 3);
                        }
                        checkedCover = true;
                    }
                }
            }
        }
        UNIT_ASSERT(checkedIncomplete && checkedCover);
    }

    Y_UNIT_TEST(PartialReplaceCannotBeASingleColumnChange) {
        TStressSettings settings;
        settings.PreviousOperation = 100;
        settings.AnyOperation = 0;
        settings.AllColumns = 0;
        settings.OmitAllDefaults = 100;
        settings.MaxRows = 1;
        TGenerator generator("/Root/T", Schema(), settings);
        bool checked = false;
        for (ui64 seed = 0; seed < 100; ++seed) {
            const auto tx = generator.Generate(seed);
            for (size_t i = 1; i < tx.size(); ++i) {
                if (tx[i].Operation == "REPLACE" && tx[i - 1].Coverage.PartialWrite) {
                    UNIT_ASSERT_VALUES_EQUAL(tx[i].Mutation, "partial_replace");
                    UNIT_ASSERT_VALUES_EQUAL(tx[i].Coverage.ReusedPkRows, 1);
                    checked = true;
                }
            }
        }
        UNIT_ASSERT(checked);
    }

    Y_UNIT_TEST(NullCoverageByColumnRole) {
        TStressSettings settings;
        settings.MaxOperations = settings.MaxRows = 1;
        settings.NullPk = settings.NullValue = settings.AllColumns = 100;
        settings.OmitAllDefaults = 0;
        TGenerator generator("/Root/T", Schema(), settings);
        for (ui64 seed = 0; seed < 30; ++seed) {
            const auto tx = generator.Generate(seed);
            const auto& input = tx.front().Coverage;
            UNIT_ASSERT_VALUES_EQUAL(input.NullPk, 1);
            UNIT_ASSERT_VALUES_EQUAL(input.NullIndexKey, input.FullWrite ? 1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(input.NullCover, input.FullWrite ? 1 : 0);
        }
    }

    Y_UNIT_TEST(PartialWritesAndReplay) {
        TStressSettings settings;
        settings.AllColumns = settings.OmitAllDefaults = 0;
        settings.OmitDefault = settings.OmitSerial = settings.OmitColumn = settings.OmitSerialPk = 100;
        settings.MaxOperations = settings.MaxRows = 1;
        TGenerator generator("/Root/T", Schema(true), settings);
        bool checked = false;
        for (ui64 seed = 0; seed < 100; ++seed) {
            const auto tx = generator.Generate(seed);
            const auto& statement = tx.front();
            if (statement.Operation != "UPSERT" && statement.Operation != "REPLACE") {
                continue;
            }
            const auto rows = statement.Params.GetValue("$rows");
            UNIT_ASSERT(rows);
            UNIT_ASSERT(statement.Coverage.PartialWrite);
            UNIT_ASSERT_VALUES_EQUAL(statement.Coverage.OmittedDefault, 1);
            UNIT_ASSERT_VALUES_EQUAL(statement.Coverage.OmittedSerial, 1);
            UNIT_ASSERT_VALUES_EQUAL(statement.Coverage.OmittedSerialPk, 1);
            const auto& fields = rows->GetType().GetProto().list_type().item().struct_type().members();
            UNIT_ASSERT_VALUES_EQUAL(fields.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(fields[0].name(), "tenant");
            UNIT_ASSERT_VALUES_EQUAL(fields[1].name(), "required");
            auto replay = generator.Generate(seed);
            UNIT_ASSERT_VALUES_EQUAL(statement.Sql, replay.front().Sql);
            UNIT_ASSERT_VALUES_EQUAL(rows->GetProto().SerializeAsString(),
                replay.front().Params.GetValue("$rows")->GetProto().SerializeAsString());
            checked = true;
        }
        UNIT_ASSERT(checked);
    }
}

} // namespace NIdxTest::NStress
