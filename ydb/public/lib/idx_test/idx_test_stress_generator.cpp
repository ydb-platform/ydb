#include "idx_test_stress_generator.h"
#include "idx_test_common.h"

#include <ydb/library/sql_identifier/sql_identifier.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>
#include <util/string/join.h>

namespace NIdxTest::NStress {

using namespace NYdb;
using NKikimr::QuoteYqlIdentifier;

namespace {

TValue MakeValue(EPrimitiveType type, bool nullable, ui64 value, TStringBuf column = {}) {
    TValueBuilder b;
    if (nullable) {
        b.BeginOptional();
    }
    switch (type) {
        case EPrimitiveType::Bool: b.Bool(value % 2); break;
        case EPrimitiveType::Int8: b.Int8(value); break;
        case EPrimitiveType::Uint8: b.Uint8(value); break;
        case EPrimitiveType::Int16: b.Int16(value); break;
        case EPrimitiveType::Uint16: b.Uint16(value); break;
        case EPrimitiveType::Int32: b.Int32(value); break;
        case EPrimitiveType::Uint32: b.Uint32(value); break;
        case EPrimitiveType::Int64: b.Int64(value); break;
        case EPrimitiveType::Uint64: b.Uint64(value); break;
        case EPrimitiveType::Float: b.Float(value); break;
        case EPrimitiveType::Double: b.Double(value); break;
        case EPrimitiveType::String: b.String(ToString(value)); break;
        case EPrimitiveType::Utf8: b.Utf8(ToString(value)); break;
        case EPrimitiveType::Json: b.Json(ToString(value)); break;
        case EPrimitiveType::JsonDocument: b.JsonDocument(ToString(value)); break;
        case EPrimitiveType::Uuid: b.Uuid(TUuidValue(value, value)); break;
        default: ythrow yexception() << "Unsupported idx_test type " << static_cast<ui32>(type) << " for column " << column;
    }
    if (nullable) {
        b.EndOptional();
    }
    return b.Build();
}

bool IsNull(const TValue& value) {
    return value.GetProto().has_null_flag_value();
}

enum class EDml { Insert, Upsert, Replace, Delete, DeleteOn, Update, UpdateOn };
constexpr TStringBuf Names[] = {"INSERT", "UPSERT", "REPLACE", "DELETE", "DELETE ON", "UPDATE", "UPDATE ON"};

} // namespace

TGenerator::TGenerator(const TString& table, const NTable::TTableDescription& description, const TStressSettings& settings)
    : Table(QuoteYqlIdentifier(table))
    , Settings(settings)
{
    Y_ENSURE(settings.KeyPoolSize && settings.MaxRows && settings.MaxOperations, "Empty stress generator range");
    Y_ENSURE(ui64(settings.UniqueReuse) + settings.SerialDuplicates <= 100
        && ui64(settings.PreviousOperation) + settings.AnyOperation <= 100
        && ui64(settings.DuplicatePk) + settings.DuplicateIndex + settings.DuplicateRow <= 100
        && ui64(settings.AllColumns) + settings.OmitAllDefaults <= 100, "Invalid stress weights");
    for (auto percent : {settings.NullPk, settings.NullValue, settings.Returning, settings.OmitDefault,
                         settings.OmitSerial, settings.OmitSerialPk, settings.OmitColumn}) {
        Y_ENSURE(percent <= 100, "Invalid percentage: " << percent);
    }

    EnsureSynchronousIndexesReady(table, description);
    const auto& proto = TProtoAccessor::GetProto(description);
    const auto& primary = description.GetPrimaryKeyColumns();
    for (const auto& col : proto.columns()) {
        const bool generated = col.has_generated_from_expression();
        const bool expressionDefault = col.has_default_from_expression();
        Y_ENSURE(settings.AllowColumnExpressions || (!generated && !expressionDefault),
            "Column expressions require opt-in: " << col.name());
        Y_ENSURE(!generated || col.generated_from_expression().mode() == Ydb::Table::GeneratedExpression::MODE_STORED,
            "Only STORED generated columns are supported: " << col.name());
        TTypeParser parser(TType(col.type()));
        const bool optional = parser.GetKind() == TTypeParser::ETypeKind::Optional;
        if (optional) {
            parser.OpenOptional();
        }
        Y_ENSURE(parser.GetKind() == TTypeParser::ETypeKind::Primitive, "Unsupported column " << col.name());
        // Validate even columns that a partial write might never select, before starting workers.
        const auto type = parser.GetPrimitive();
        MakeValue(type, false, 0, col.name());
        if (type != EPrimitiveType::Float && type != EPrimitiveType::Double
                && type != EPrimitiveType::Json && type != EPrimitiveType::JsonDocument) {
            IndexCandidates.push_back(Columns.size());
        }
        const bool pk = IsIn(primary, col.name());
        Y_ENSURE(!generated || !pk, "Generated primary key column: " << col.name());
        if (!pk && !generated) {
            NonPk.push_back(Columns.size());
        }
        Columns.push_back({col.name(), type, optional && !col.not_null(), pk,
            col.has_from_sequence(), col.has_from_literal() || expressionDefault, expressionDefault, generated});
    }
    auto ids = [&](const std::vector<std::string>& names) {
        TIds result;
        for (const auto& name : names) {
            auto it = FindIf(Columns, [&](const TColumn& col) { return col.Name == name; });
            Y_ENSURE(it != Columns.end(), "Missing column " << name);
            result.push_back(it - Columns.begin());
        }
        return result;
    };
    Pk = ids(primary);
    Y_ENSURE(!Pk.empty(), "Expected a row table with a primary key");
    // The physical key contains every PK column, including those omitted from ON.
    // Once the PK fills the limit, only its subsets or permutations can fit.
    if (Pk.size() >= settings.MaxTableKeyColumns) {
        EraseIf(IndexCandidates, [&](size_t id) { return !Columns[id].Primary; });
    }
    if (settings.OnlineIndexes || settings.OnlineUniqueIndexes) {
        Y_ENSURE(Pk.size() <= settings.MaxTableKeyColumns, "Primary key exceeds configured key column limit");
        Y_ENSURE(!IndexCandidates.empty() && (IndexCandidates.size() > 1 || IndexCandidates != Pk),
            "No valid secondary index key for " << table);
    }
    Unindexed = NonPk;
    for (const auto& index : description.GetIndexDescriptions()) {
        IndexNames.emplace_back(index.GetIndexName());
        if (index.GetIndexType() != NTable::EIndexType::GlobalSync && index.GetIndexType() != NTable::EIndexType::GlobalUnique) {
            continue;
        }
        TIndex info{ids(index.GetIndexColumns()), ids(index.GetDataColumns()), {}, {}};
        for (auto id : Pk) {
            if (!IsIn(info.Key, id)) {
                info.OtherPk.push_back(id);
            }
        }
        for (auto id : info.Key) {
            Columns[id].IndexKey = true;
            if (!Columns[id].Primary && !Columns[id].Generated) {
                info.MutableKey.push_back(id);
            }
        }
        for (auto id : info.MutableCover) {
            Columns[id].Cover = true;
        }
        EraseIf(info.MutableCover, [&](size_t id) { return Columns[id].Generated; });
        if (index.GetIndexType() == NTable::EIndexType::GlobalUnique && settings.MaxOperations >= 4
                && AllOf(info.Key, [&](size_t id) { return !Columns[id].Generated; })
                && settings.MaxRows >= 2 && settings.KeyPoolSize >= 3) {
            // PK components in ON must stay fixed when a key changes owners.
            // The remaining parts of both keys must each encode three values.
            auto hasThreeValues = [&](const TIds& parts) {
                return parts.size() >= 2 || (!parts.empty() && Columns[parts.front()].Type != EPrimitiveType::Bool);
            };
            if (hasThreeValues(info.OtherPk) && hasThreeValues(info.MutableKey)) {
                ReusableUniqueIndexes.push_back(Indexes.size());
            }
        }
        Indexes.push_back(std::move(info));
    }

    EraseIf(Unindexed, [&](size_t id) { return Columns[id].IndexKey || Columns[id].Cover; });
    for (auto id : NonPk) {
        const auto& col = Columns[id];
        if (col.Serial && (col.IndexKey || col.Cover)) {
            IndexedSerial.push_back(id);
        }
    }

    // Sample complete tuples, not a Cartesian product. Include real split points so a
    // short numeric/string domain does not confine all writes to the first partition.
    TFastRng64 rng(settings.Seed);
    for (ui32 i = 0; i < settings.KeyPoolSize; ++i) {
        TRow row(Columns.size());
        for (auto id : Pk) {
            const auto& col = Columns[id];
            row[id] = MakeValue(col.Type, col.Nullable, id == Pk.front() ? i : rng.Uniform(settings.KeyPoolSize));
        }
        KeyPool.push_back(std::move(row));
    }
    for (const auto& bound : proto.shard_key_bounds()) {
        TRow row = KeyPool[rng.Uniform(settings.KeyPoolSize)];
        const auto& parts = bound.value().items();
        Y_ENSURE(static_cast<size_t>(parts.size()) <= Pk.size());
        for (int i = 0; i < parts.size(); ++i) {
            auto& cell = row[Pk[i]];
            if (!parts[i].has_null_flag_value()) {
                cell = TValue(cell->GetType(), parts[i]);
            }
        }
        KeyPool.push_back(std::move(row));
    }
}

struct TGenerator::TBuilder {
    const TGenerator& G;
    const TStressSettings& S;
    TFastRng64 Rng;
    TVector<TBatch> History;
    THashSet<TString> PreviousPks;
    std::optional<bool> FirstReturning;

    bool Chance(ui32 percentage) {
        return Rng.Uniform(100) < percentage;
    }

    template<class T>
    const T& Pick(const TVector<T>& values) {
        Y_ABORT_UNLESS(!values.empty());
        return values[Rng.Uniform(values.size())];
    }

    TValue RandomCell(size_t id) {
        const auto& col = G.Columns[id];
        if (col.Nullable && Chance(col.Primary ? S.NullPk : S.NullValue)) {
            return TValueBuilder().EmptyOptional(col.Type).Build();
        }
        return MakeValue(col.Type, col.Nullable, Rng.Uniform(S.KeyPoolSize));
    }

    void Change(TRow& row, size_t id) {
        const auto& col = G.Columns[id];
        auto& cell = row[id];
        Y_ABORT_UNLESS(cell);
        auto next = RandomCell(id);
        if (next.GetProto().SerializeAsString() == cell->GetProto().SerializeAsString()) {
            // Even a two-valued column must change in a forced duplicate scenario.
            const auto zero = MakeValue(col.Type, col.Nullable, 0);
            next = zero.GetProto().SerializeAsString() == cell->GetProto().SerializeAsString()
                ? MakeValue(col.Type, col.Nullable, 1) : zero;
        }
        cell = std::move(next);
    }

    TIds SelectColumns(EDml op, bool keepPk) {
        if (op == EDml::Delete || op == EDml::DeleteOn) {
            return G.Pk;
        }
        const bool update = op == EDml::Update || op == EDml::UpdateOn;
        const auto mode = Rng.Uniform(100);
        const bool partial = mode >= S.AllColumns + S.OmitAllDefaults;
        TIds ids;
        for (size_t id = 0; id < G.Columns.size(); ++id) {
            const auto& col = G.Columns[id];
            if (col.Generated) {
                continue;
            }
            if (col.Primary) {
                if (partial && col.Serial && !keepPk && !update && Chance(S.OmitSerialPk)) {
                    continue;
                }
            } else if (partial) {
                if ((update || col.Nullable || col.Serial || col.HasDefault)
                        && Chance(col.Serial ? S.OmitSerial : col.HasDefault ? S.OmitDefault : S.OmitColumn)) {
                    continue;
                }
            } else if (mode >= S.AllColumns && (col.Serial || col.HasDefault)) {
                continue;
            }
            ids.push_back(id);
        }
        if (update && ids.size() == G.Pk.size()) {
            ids.push_back(Pick(G.NonPk));
        } else if (ids.empty()) {
            ids.push_back(G.Pk.front());
        }
        return ids;
    }

    TRow Fresh(const TIds& ids) {
        TRow row(G.Columns.size());
        const auto& key = Pick(G.KeyPool);
        for (auto id : ids) {
            const auto& col = G.Columns[id];
            if (col.Primary) {
                row[id] = col.Nullable && Chance(S.NullPk)
                    ? TValueBuilder().EmptyOptional(col.Type).Build() : *key[id];
            } else {
                row[id] = RandomCell(id);
            }
        }
        return row;
    }

    // History is input data only. It never asserts that an UPDATE actually found its row.
    TString Relate(TRow& row, const TRow& from, const TIds& ids, EDml op) {
        TIds mutableIds;
        TIds nullable;
        bool complete = true;
        for (auto id : ids) {
            if (from[id]) {
                row[id] = from[id];
            } else {
                complete = false;
            }
            if (!G.Columns[id].Primary) {
                mutableIds.push_back(id);
                if (S.NullValue && G.Columns[id].Nullable) {
                    nullable.push_back(id);
                }
            }
        }
        // A missing source value makes a one-column change unverifiable. REPLACE
        // also resets omitted columns even when the supplied values are identical.
        if (!complete) {
            return "partial_source";
        }
        if (op == EDml::Replace && ids.size() != G.Pk.size() + G.NonPk.size()) {
            return "partial_replace";
        }
        if (mutableIds.empty()) {
            return "reuse_pk";
        }
        TVector<std::pair<TString, TIds>> choices{{"rewrite", mutableIds}};
        const bool sameProjection = AllOf(G.NonPk, [&](auto id) {
            return from[id].has_value() == row[id].has_value();
        });
        if (sameProjection) {
            choices.emplace_back("same", TIds{});
        }
        auto add = [&](const TString& name, const TIds& candidates) {
            TIds present;
            for (auto id : candidates) {
                if (IsIn(mutableIds, id)) {
                    present.push_back(id);
                }
            }
            if (!present.empty()) {
                choices.emplace_back(name, std::move(present));
            }
        };
        add("unindexed", G.Unindexed);
        add("toggle_null", nullable);
        for (const auto& index : G.Indexes) {
            add("index_key", index.MutableKey);
            add("cover", index.MutableCover);
            if (!index.OtherPk.empty() && AllOf(index.Key, [&](auto id) { return row[id].has_value(); })) {
                choices.emplace_back("new_pk", index.OtherPk);
            }
        }
        const auto& [kind, columns] = Pick(choices);
        if (kind == "rewrite") {
            for (auto id : columns) {
                Change(row, id);
            }
        } else if (kind == "toggle_null") {
            const auto id = Pick(columns);
            const auto type = G.Columns[id].Type;
            row[id] = IsNull(*row[id]) ? MakeValue(type, true, Rng.Uniform(S.KeyPoolSize))
                                       : TValueBuilder().EmptyOptional(type).Build();
        } else if (!columns.empty()) {
            Change(row, Pick(columns));
        }
        return kind;
    }

    TString PickDuplicate(bool allowPk, bool allowIndex) {
        const ui32 pk = allowPk ? S.DuplicatePk : 0;
        const ui32 index = allowIndex ? S.DuplicateIndex : 0;
        const ui32 independent = 100 - S.DuplicatePk - S.DuplicateIndex - S.DuplicateRow;
        const ui32 total = pk + index + S.DuplicateRow + independent;
        if (!total) {
            return "independent";
        }
        const auto mode = Rng.Uniform(total);
        if (mode < pk) {
            return "duplicate_pk";
        }
        if (mode < pk + index) {
            return "duplicate_index";
        }
        return mode < pk + index + S.DuplicateRow ? "duplicate_row" : "independent";
    }

    TString Duplicate(TBatch& batch, const TIds& ids, TString mode) {
        TIds changeable;
        for (auto id : ids) {
            if (!G.Columns[id].Primary) {
                changeable.push_back(id);
            }
        }
        TVector<const TIndex*> candidates;
        for (const auto& index : G.Indexes) {
            if (!index.OtherPk.empty() && AllOf(index.Key, [&](auto id) { return batch.front()[id].has_value(); })) {
                candidates.push_back(&index);
            }
        }
        // Redistribute an impossible request only among enabled, applicable modes.
        if ((mode == "duplicate_pk" && changeable.empty()) || (mode == "duplicate_index" && candidates.empty())) {
            mode = PickDuplicate(!changeable.empty(), !candidates.empty());
            if (mode == "independent") {
                return mode;
            }
        }
        const auto first = Rng.Uniform(batch.size() - 1);
        const auto second = Rng.Uniform(first + 1, batch.size());
        const auto& original = batch[first];
        auto& copy = batch[second];
        if (mode == "duplicate_pk") {
            copy = original;
            Change(copy, Pick(changeable));
            // Exercise A-B-A and interleaved PKs only if identical rows are enabled.
            if (S.DuplicateRow && second + 1 < batch.size() && Chance(50)) {
                batch.back() = first + 1 < second && Chance(50) ? batch[first + 1] : original;
            }
        } else if (mode == "duplicate_index") {
            const auto& index = *Pick(candidates);
            for (auto id : index.Key) {
                copy[id] = original[id];
            }
            // Only a PK component outside the index can distinguish the two rows.
            const auto id = Pick(index.OtherPk);
            copy[id] = original[id];
            Change(copy, id);
        } else {
            Y_ABORT_UNLESS(mode == "duplicate_row");
            copy = original;
        }
        return mode;
    }

    // Column types are fixed by the schema. Length prefixes keep arbitrary binary
    // values unambiguous. An omitted component makes the requested key unknown.
    static std::optional<TString> Key(const TRow& row, const TIds& ids) {
        TStringBuilder key;
        for (auto id : ids) {
            if (!row[id]) {
                return std::nullopt;
            }
            const auto bytes = row[id]->GetProto().SerializeAsString();
            key << bytes.size() << ":" << bytes;
        }
        return TString(key);
    }

    TInputCoverage Measure(const TBatch& batch, const TIds& ids, EDml op) {
        TInputCoverage result;
        result.Rows = batch.size();
        if (op != EDml::Delete && op != EDml::DeleteOn) {
            result.FullWrite = ids.size() == G.Pk.size() + G.NonPk.size();
            result.PartialWrite = !result.FullWrite;
            const bool canInsert = op != EDml::Update && op != EDml::UpdateOn;
            // All rows in AS_TABLE have the same projection. Count omitted cells.
            for (size_t id = 0; id < G.Columns.size(); ++id) {
                if (!batch.front()[id]) {
                    const auto& col = G.Columns[id];
                    result.OmittedDefault += col.HasDefault ? batch.size() : 0;
                    result.OmittedExpressionDefault += canInsert && col.ExpressionDefault ? batch.size() : 0;
                    result.OmittedSerial += col.Serial && !col.Primary ? batch.size() : 0;
                    result.OmittedSerialPk += col.Serial && col.Primary ? batch.size() : 0;
                }
            }
        }

        // Count each later row once per category, including accidental collisions.
        // Compare with earlier statements separately from collisions inside this batch.
        THashSet<TString> rows;
        THashSet<TString> batchPks;
        // All rows have the same supplied PK components. A difference proves
        // distinct PKs even when Serial is omitted. Equality requires the full PK.
        auto suppliedPk = G.Pk;
        EraseIf(suppliedPk, [&](size_t id) { return !batch.front()[id]; });
        const bool fullPk = suppliedPk.size() == G.Pk.size();
        // A disengaged value means that at least two different PKs share this key.
        TVector<THashMap<TString, std::optional<TString>>> indexPks(G.Indexes.size());
        for (const auto& row : batch) {
            // Count a cell once per role, even if several indexes use it.
            for (auto id : ids) {
                if (IsNull(*row[id])) {
                    result.NullPk += G.Columns[id].Primary;
                    result.NullIndexKey += G.Columns[id].IndexKey;
                    result.NullCover += G.Columns[id].Cover;
                }
            }
            const auto pk = *Key(row, suppliedPk);
            const bool repeated = batch.size() > 1 && !rows.insert(*Key(row, ids)).second;
            result.DuplicateRows += repeated;
            if (fullPk) {
                result.ReusedPkRows += PreviousPks.contains(pk);
                // Exact input repeats are counted separately from conflicting payloads.
                result.DuplicatePkRows += !batchPks.insert(pk).second && !repeated;
            }
            if (batch.size() == 1 || suppliedPk.empty()) {
                continue;
            }
            bool sameIndex = false;
            for (size_t i = 0; i < G.Indexes.size(); ++i) {
                if (const auto key = Key(row, G.Indexes[i].Key)) {
                    auto [it, added] = indexPks[i].emplace(*key, pk);
                    if (!added && it->second != pk) {
                        it->second.reset();
                        sameIndex = true;
                    }
                }
            }
            result.DuplicateIndexRows += sameIndex;
        }
        PreviousPks.insert(batchPks.begin(), batchPks.end());
        return result;
    }

    TStatement Next() {
        const auto op = static_cast<EDml>(Rng.Uniform(G.NonPk.empty() ? 5 : 7));
        const bool point = op == EDml::Update || op == EDml::Delete;
        const auto count = point ? 1 : 1 + Rng.Uniform(S.MaxRows);
        const TString requested = count > 1 ? PickDuplicate(true, true) : TString("independent");
        const bool duplicate = requested != "independent";
        const auto sourceMode = History.empty() ? 100 : Rng.Uniform(100);
        const TBatch* source = nullptr;
        TString origin = "random";
        if (sourceMode < S.PreviousOperation) {
            source = &History.back();
            origin = "previous";
        } else if (sourceMode < S.PreviousOperation + S.AnyOperation) {
            source = &Pick(History);
            origin = "history";
        }

        // A generated Serial PK is unknown until execution. Never invent its value when
        // reusing an earlier row, and keep the full PK explicit for intentional duplicates.
        if (source && !AllOf(G.Pk, [&](auto id) { return source->front()[id].has_value(); })) {
            source = nullptr;
            origin = "random";
        }
        const auto ids = SelectColumns(op, duplicate || source);
        TBatch batch;
        for (size_t i = 0; i < count; ++i) {
            batch.push_back(Fresh(ids));
        }
        TString mutation;
        if (source) {
            mutation = Relate(batch.front(), Pick(*source), ids, op);
        }
        const TString duplicates = duplicate ? Duplicate(batch, ids, requested) : requested;
        return Statement(op, ids, std::move(batch), origin, mutation, requested, duplicates);
    }

    TStatement Statement(EDml op, const TIds& ids, TBatch batch, const TString& origin, const TString& mutation,
                         const TString& requested = "independent", const TString& duplicates = "independent") {
        const auto coverage = Measure(batch, ids, op);
        const bool returning = History.empty() && FirstReturning ? *FirstReturning : Chance(S.Returning);
        const bool point = op == EDml::Update || op == EDml::Delete;
        const TString name(Names[static_cast<size_t>(op)]);
        TStringBuilder declarations;
        TStringBuilder sql;
        TParamsBuilder params;
        if (point) {
            TVector<TString> predicates;
            TVector<TString> assignments;
            for (auto id : ids) {
                const auto& col = G.Columns[id];
                const auto& value = *batch.front()[id];
                auto quoted = QuoteYqlIdentifier(col.Name);
                if (col.Primary && IsNull(value)) {
                    predicates.push_back(quoted + " IS NULL");
                    continue;
                }
                TString param = "$p" + ToString(id);
                declarations << "DECLARE " << param << " AS " << FormatType(value.GetType()) << ";\n";
                params.AddParam(param, value);
                (col.Primary ? predicates : assignments).push_back(quoted + " = " + param);
            }
            if (op == EDml::Update) {
                Y_ABORT_UNLESS(!assignments.empty());
                sql << "UPDATE " << G.Table << " SET " << JoinSeq(", ", assignments);
            } else {
                sql << "DELETE FROM " << G.Table;
            }
            sql << " WHERE " << JoinSeq(" AND ", predicates);
        } else {
            TValueBuilder rows;
            rows.BeginList();
            for (const auto& row : batch) {
                rows.AddListItem().BeginStruct();
                for (auto id : ids) {
                    rows.AddMember(G.Columns[id].Name, *row[id]);
                }
                rows.EndStruct();
            }
            const auto values = rows.EndList().Build();
            declarations << "DECLARE $rows AS " << FormatType(values.GetType()) << ";\n";
            params.AddParam("$rows", values);
            if (op == EDml::DeleteOn) {
                sql << "DELETE FROM " << G.Table << " ON";
            } else if (op == EDml::UpdateOn) {
                sql << "UPDATE " << G.Table << " ON";
            } else {
                sql << name << " INTO " << G.Table;
            }
            sql << " SELECT * FROM AS_TABLE($rows)";
        }
        if (returning) {
            sql << " RETURNING *";
        }
        History.push_back(std::move(batch));
        return {declarations << sql << ";", params.Build(), name, origin, mutation, requested, duplicates, coverage, returning};
    }

    // Vary non-NULL tuples within the configured domain. Two Bool columns
    // need different strides to distinguish three or four rows.
    void Vary(TBatch& batch, const TIds& ids) {
        Y_ABORT_UNLESS(batch.size() >= 2 && batch.size() <= 4 && S.KeyPoolSize >= 2);
        size_t stride = 1;
        for (auto id : ids) {
            const auto& col = G.Columns[id];
            const size_t radix = Min<size_t>(batch.size(), col.Type == EPrimitiveType::Bool ? 2 : S.KeyPoolSize);
            const auto base = Rng.Uniform(S.KeyPoolSize - radix + 1);
            const auto shift = Rng.Uniform(radix);
            const auto step = radix == batch.size() ? 1 : stride;
            for (size_t i = 0; i < batch.size(); ++i) {
                batch[i][id] = MakeValue(col.Type, col.Nullable, base + (i / step + shift) % radix);
            }
            stride = step * radix >= batch.size() ? 1 : step * radix;
        }
    }

    TTransaction ReuseUnique() {
        const auto& index = G.Indexes[Pick(G.ReusableUniqueIndexes)];
        TIds all = G.Pk;
        all.insert(all.end(), G.NonPk.begin(), G.NonPk.end());
        TBatch rows{Fresh(all), Fresh(all), Fresh(all)};
        // All owners must agree on PK columns shared with the UNIQUE key.
        const auto& common = Pick(G.KeyPool);
        for (auto& row : rows) {
            for (auto id : index.Key) {
                if (G.Columns[id].Primary) {
                    row[id] = common[id];
                }
            }
        }
        Vary(rows, index.OtherPk);
        Vary(rows, index.MutableKey);
        Vary(rows, index.MutableCover);

        // Establish 1:A and 2:B in the same transaction. Move 1 to C, move
        // 2 to A, then insert 3 with B. Each UPDATE preserves its owner's COVER.
        auto update = [&](const TRow& owner, const TRow& key, const TString& source) {
            TRow row(G.Columns.size());
            TIds ids = G.Pk;
            for (auto id : G.Pk) {
                row[id] = owner[id];
            }
            for (auto id : index.MutableKey) {
                row[id] = key[id];
                ids.push_back(id);
            }
            return Statement(EDml::Update, ids, {std::move(row)}, source, "index_key");
        };
        TTransaction tx;
        tx.push_back(Statement(EDml::Upsert, all, {rows[0], rows[1]}, "random", {}));
        tx.push_back(update(rows[0], rows[2], "previous"));
        tx.push_back(update(rows[1], rows[0], "history"));
        for (auto id : index.MutableKey) {
            rows[2][id] = rows[1][id];
        }
        tx.push_back(Statement(EDml::Insert, all, {std::move(rows[2])}, "history", "new_pk"));
        tx.front().Scenario = "unique_reuse";
        return tx;
    }

    TTransaction DuplicateWithSerial() {
        const auto omitted = Pick(G.IndexedSerial);
        auto payload = G.NonPk;
        EraseIf(payload, [&](size_t id) { return id == omitted; });
        TIds ids = G.Pk;
        ids.insert(ids.end(), payload.begin(), payload.end());
        // Keep even Serial PK components explicit. A generated PK would turn
        // these updates into independent inserts.
        TBatch batch(Min<ui32>(S.MaxRows, 4), Fresh(ids));
        Vary(batch, payload);
        const TString mode = payload.empty() ? "duplicate_row" : "duplicate_pk";
        TTransaction tx;
        tx.push_back(Statement(EDml::Upsert, ids, std::move(batch), "random", {}, mode, mode));
        tx.front().Scenario = "serial_duplicates";
        return tx;
    }
};

TTransaction TGenerator::Generate(ui64 seed) const {
    TBuilder builder{*this, Settings, TFastRng64(seed), {}, {}, {}};
    const bool serial = !IndexedSerial.empty() && Settings.MaxRows >= 2 && Settings.KeyPoolSize >= 2
        && (Settings.OmitSerial || Settings.OmitAllDefaults) && Settings.AllColumns < 100
        && (NonPk.size() > 1 ? Settings.DuplicatePk : Settings.DuplicateRow);
    const auto mode = builder.Rng.Uniform(100);
    if (serial && Settings.SerialDuplicates) {
        // Share the scenario draw with the first RETURNING draw half the time.
        // Both remain uniform, but rare Serial batches exercise RETURNING more often.
        if (builder.Chance(50)) {
            builder.FirstReturning = mode < Settings.Returning;
        }
        if (mode < Settings.SerialDuplicates) {
            return builder.DuplicateWithSerial();
        }
    }
    if (!ReusableUniqueIndexes.empty() && mode >= Settings.SerialDuplicates
            && mode < Settings.SerialDuplicates + Settings.UniqueReuse) {
        return builder.ReuseUnique();
    }
    TTransaction tx;
    const auto count = 1 + builder.Rng.Uniform(Settings.MaxOperations);
    for (size_t i = 0; i < count; ++i) {
        tx.push_back(builder.Next());
    }
    return tx;
}

NTable::TIndexDescription TGenerator::MakeIndex(ui64 seed, bool unique) const {
    TFastRng64 rng(seed);
    auto candidates = IndexCandidates;
    Y_ENSURE(!candidates.empty() && (candidates.size() > 1 || candidates != Pk), "No valid secondary index key");
    std::vector<std::string> key;
    std::vector<std::string> cover;
    const auto count = 1 + rng.Uniform(Min<size_t>(2, candidates.size()));
    TIds selected;
    size_t width = Pk.size();
    for (size_t i = 0; i < count && !candidates.empty(); ++i) {
        const auto pos = rng.Uniform(candidates.size());
        selected.push_back(candidates[pos]);
        candidates.erase(candidates.begin() + pos);
        if (Columns[selected.back()].Primary) {
            continue;
        }
        ++width;
        if (width == Settings.MaxTableKeyColumns && i + 1 < count) {
            EraseIf(candidates, [&](size_t id) { return !Columns[id].Primary; });
        }
    }
    // SchemeShard forbids only the exact ordered PK. A permutation is a valid index.
    if (selected == Pk) {
        if (selected.size() == 1) {
            selected.front() = candidates[rng.Uniform(candidates.size())];
        } else {
            std::swap(selected[0], selected[1]);
        }
    }
    for (auto id : selected) {
        key.push_back(Columns[id].Name);
    }
    if (rng.Uniform(2)) {
        for (const auto& column : Columns) {
            if (!column.Primary && !IsIn(key, column.Name) && rng.Uniform(2)) {
                cover.push_back(column.Name);
            }
        }
    }
    TString name;
    do {
        name = "idx_stress_" + ToString(rng.GenRand());
    } while (IsIn(IndexNames, name));
    return NTable::TIndexDescription(name, unique ? NTable::EIndexType::GlobalUnique : NTable::EIndexType::GlobalSync,
        key, cover);
}

} // namespace NIdxTest::NStress
