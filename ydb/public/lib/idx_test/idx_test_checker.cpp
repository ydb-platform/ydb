#include "idx_test_checker.h"
#include "idx_test_common.h"

#include <ydb/library/sql_identifier/sql_identifier.h>
#include <ydb/public/api/protos/ydb_value.pb.h>
#include <ydb/public/lib/yson_value/ydb_yson_value.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/scope.h>
#include <util/generic/yexception.h>
#include <util/stream/output.h>
#include <util/string/builder.h>
#include <util/string/join.h>

using namespace NYdb;
using namespace NYdb::NTable;

namespace NIdxTest {
namespace NDetail {

static TString FormatCell(const TValue& value) {
    // The implementation table may wrap a NOT NULL base column in Optional.
    const auto& type = value.GetType().GetProto();
    if (type.has_optional_type() && !value.GetProto().has_null_flag_value()) {
        return FormatValueYson(TValue(TType(type.optional_type().item()), value.GetProto()));
    }
    return FormatValueYson(value);
}

using TCells = TVector<TString>;

struct TProjection {
    TColumns Names;
    THashMap<std::string, size_t> Positions;
    TVector<std::string> Types;

    void Add(const TColumns& columns) {
        for (const auto& name : columns) {
            if (Positions.emplace(name, Names.size()).second) {
                Names.push_back(name);
            }
        }
    }

    TCells Collect(const TRow& row) {
        Y_ENSURE(row.size() == Names.size(), "Unexpected number of columns in checker row");
        // All rows in one stream share the same types. Keep labels out of the
        // comparison keys: the index can wrap a NOT NULL column in Optional.
        if (Types.empty()) {
            for (const auto& cell : row) {
                Types.push_back(cell.GetType().ToString());
            }
        }
        TCells values;
        values.reserve(row.size());
        for (const auto& cell : row) {
            values.push_back(FormatCell(cell));
        }
        return values;
    }

    TString Key(const TCells& values, const TColumns& columns) const {
        TStringBuilder key;
        for (const auto& column : columns) {
            key << values[Positions.at(column)] << ";";
        }
        return key;
    }

    TString Describe(const TCells& values, const TColumns& columns) const {
        TStringBuilder out;
        out << "{";
        for (size_t i = 0; i < columns.size(); ++i) {
            if (i) {
                out << ", ";
            }
            const auto& column = columns[i];
            const auto pos = Positions.at(column);
            out << column << ":" << Types[pos] << "=" << values[pos];
        }
        return out << "}";
    }
};

static TString IndexTablePath(const TString& tableName, const TIndexDescription& index) {
    return tableName + "/" + index.GetIndexName() + "/indexImplTable";
}

void CheckIndexes(const TString& tableName, const TTableDescription& description,
                  IChecker::EIndexScope scope, const TReadRows& read) {
    auto indexes = description.GetIndexDescriptions();
    if (scope != IChecker::EIndexScope::All) {
        EnsureSynchronousIndexesReady(tableName, description);
        // Stress checks immediately after writes, before asynchronous indexes can catch up.
        EraseIf(indexes, [](const auto& index) {
            return index.GetIndexType() != EIndexType::GlobalSync && index.GetIndexType() != EIndexType::GlobalUnique;
        });
        if (indexes.empty() && scope == IChecker::EIndexScope::SynchronousAllowEmpty) {
            Cerr << "No synchronous indexes to check on " << tableName << " after rejected UNIQUE builds" << Endl;
            return;
        }
    }
    Y_ENSURE(!indexes.empty(), "No matching secondary indexes found on " << tableName);

    const auto& pk = description.GetPrimaryKeyColumns();
    TProjection base;
    for (const auto& index : indexes) {
        base.Add(index.GetIndexColumns());
        base.Add(index.GetDataColumns());
    }
    base.Add(pk);

    THashMap<TString, TCells> mainTable;
    read(tableName, base.Names, [&](const TRow& row) {
        auto values = base.Collect(row);
        auto key = base.Key(values, pk);
        const auto [it, inserted] = mainTable.try_emplace(std::move(key), std::move(values));
        if (!inserted) {
            ythrow TIndexMismatch() << "Duplicate PK in " << tableName << ": " << base.Describe(values, pk)
                << "\n  first:  " << base.Describe(it->second, base.Names)
                << "\n  second: " << base.Describe(values, base.Names);
        }
    });

    for (const auto& index : indexes) {
        const TString path = IndexTablePath(tableName, index);
        TProjection projection;
        projection.Add(index.GetIndexColumns());
        projection.Add(index.GetDataColumns());
        const auto compared = projection.Names.size();
        // An index can already contain part of the PK, in a different order.
        projection.Add(pk);

        THashSet<TString> primaryKeys;
        // The first row for a key has already matched its base row, otherwise
        // checking would have stopped. Reuse that projection for diagnostics.
        THashMap<TString, const TCells*> uniqueKeys;
        read(path, projection.Names, [&](const TRow& row) {
            const auto values = projection.Collect(row);
            const auto key = projection.Key(values, pk);
            const auto it = mainTable.find(key);
            if (it == mainTable.end()) {
                ythrow TIndexMismatch() << path << " has unknown key: " << projection.Describe(values, pk)
                    << "\n  unexpected: " << projection.Describe(values, projection.Names);
            }
            if (!primaryKeys.insert(key).second) {
                ythrow TIndexMismatch() << path << " has duplicate primary key: " << projection.Describe(values, pk)
                    << "\n  first:  " << base.Describe(it->second, projection.Names)
                    << "\n  second: " << projection.Describe(values, projection.Names);
            }

            if (index.GetIndexType() == EIndexType::GlobalUnique) {
                // Appended PK and COVER do not participate. Any NULL exempts the tuple.
                const auto& columns = index.GetIndexColumns();
                if (!AnyOf(columns, [&](const auto& name) {
                    return row[projection.Positions.at(name)].GetProto().has_null_flag_value();
                })) {
                    const auto [owner, inserted] = uniqueKeys.emplace(projection.Key(values, columns), &it->second);
                    if (!inserted) {
                        ythrow TIndexMismatch() << path << " has duplicate unique key: " << projection.Describe(values, columns)
                            << "\n  first PK:  " << base.Describe(*owner->second, pk)
                            << "\n  second PK: " << projection.Describe(values, pk)
                            << "\n  first:  " << base.Describe(*owner->second, projection.Names)
                            << "\n  second: " << projection.Describe(values, projection.Names);
                    }
                }
            }
            for (size_t i = 0; i < compared; ++i) {
                const auto& column = projection.Names[i];
                const auto& expected = it->second[base.Positions.at(column)];
                if (values[i] != expected) {
                    const auto role = i < index.GetIndexColumns().size() ? "key" : "COVER";
                    ythrow TIndexMismatch() << path << " mismatch for PK " << projection.Describe(values, pk)
                        << " column " << column << " (" << role << "), expected " << expected << ", got " << values[i]
                        << "\n  expected: " << base.Describe(it->second, projection.Names)
                        << "\n  actual:   " << projection.Describe(values, projection.Names);
                }
            }
        });
        if (primaryKeys.size() != mainTable.size()) {
            // Unknown and duplicate PKs were rejected while streaming the index.
            const auto missing = FindIf(mainTable, [&](const auto& item) { return !primaryKeys.contains(item.first); });
            Y_ENSURE(missing != mainTable.end());
            ythrow TIndexMismatch() << path << " has " << primaryKeys.size() << " rows, but main table has "
                << mainTable.size() << " rows, missing PK " << base.Describe(missing->second, pk)
                << "\n  expected: " << base.Describe(missing->second, projection.Names);
        }
    }
}

} // namespace NDetail

class TChecker : public IChecker {
public:
    TChecker(TDriver& driver, IProgressTracker::TPtr&& progressTracker)
        : Tables_(driver)
        , Queries_(driver)
        , ProgressTracker_(std::move(progressTracker))
    {}

    void Run(const TString& tableName, EIndexScope scope) override {
        const auto description = DescribeTable(tableName, Tables_);
        Y_ENSURE(description, "Unable to load table description for " << tableName);
        THashSet<TString> asyncIndexes;
        if (scope == EIndexScope::All) {
            for (const auto& index : description->GetIndexDescriptions()) {
                if (index.GetIndexType() == EIndexType::GlobalAsync) {
                    asyncIndexes.insert(NDetail::IndexTablePath(tableName, index));
                }
            }
        }

        // A write with a lost Commit response can finish between scans. Retry
        // the entire comparison on a fresh snapshot, never an individual scan.
        NStatusHelpers::ThrowOnError(RetryWithSession(Queries_, [&](NQuery::TSession session) -> TStatus {
            auto begin = session.BeginTransaction(NQuery::TTxSettings::SnapshotRO()).ExtractValueSync();
            if (!begin.IsSuccess()) {
                return begin;
            }
            auto transaction = begin.GetTransaction();
            TDeferredOnceFunction rollback([&]() noexcept {
                try {
                    transaction.Rollback().GetValueSync();
                } catch (...) {
                    // Preserve the original read error or index mismatch.
                }
            });
            try {
                NDetail::CheckIndexes(tableName, *description, scope, [&](const auto& path, const auto& columns, const auto& consume) {
                    ReadTable(transaction, path, columns, consume, asyncIndexes.contains(path));
                });
                auto commit = transaction.Commit().ExtractValueSync();
                if (commit.IsSuccess()) {
                    std::move(rollback).Drop();
                }
                return commit;
            } catch (const NStatusHelpers::TYdbErrorException& error) {
                return error.GetStatus();
            }
        }, NQuery::TRetryOperationSettings().Idempotent(true)));
    }

private:
    static void ReadStream(auto iterator, const auto& consumePart) {
        NStatusHelpers::ThrowOnError(iterator);
        for (;;) {
            auto part = iterator.ReadNext().ExtractValueSync();
            if (part.EOS()) {
                return;
            }
            NStatusHelpers::ThrowOnError(part);
            consumePart(part);
        }
    }

    void ReadTable(const NQuery::TTransaction& transaction, const TString& path, const NDetail::TColumns& columns,
                   const NDetail::TConsumeRow& consume, bool asyncIndex) {
        if (ProgressTracker_) {
            ProgressTracker_->Start("rows read", "Reading " + path + "...");
        }
        size_t rows = 0;
        auto consumeRows = [&](const TResultSet& result) {
            TResultSetParser parser(result);
            while (parser.TryNextRow()) {
                NDetail::TRow row;
                row.reserve(columns.size());
                for (size_t i = 0; i < columns.size(); ++i) {
                    row.push_back(parser.GetValue(i));
                }
                consume(row);
                if (ProgressTracker_) {
                    ProgressTracker_->Update(rows++);
                }
            }
        };
        if (asyncIndex) {
            // Only the standalone checker includes async indexes. KQP allows
            // only StaleRO for them, so keep their original Table API scan.
            TReadTableSettings settings;
            for (const auto& column : columns) {
                settings.AppendColumns(column);
            }
            auto session = Tables_.GetSession().ExtractValueSync();
            NStatusHelpers::ThrowOnError(session);
            ReadStream(session.GetSession().ReadTable(path, settings).ExtractValueSync(),
                [&](const TReadTableResultPart& part) { consumeRows(part.GetPart()); });
        } else {
            TVector<TString> projection;
            for (const auto& column : columns) {
                projection.push_back(NKikimr::QuoteYqlIdentifier(column));
            }
            // The reference scan must never be served by the index being checked.
            const TString sql = TStringBuilder() << "PRAGMA ydb.OptDisableAutoIndexSelection = \"true\";\n"
                << "SELECT " << JoinSeq(", ", projection) << " FROM " << NKikimr::QuoteYqlIdentifier(path) << ";";
            ReadStream(transaction.GetSession().StreamExecuteQuery(sql, NQuery::TTxControl::Tx(transaction)).ExtractValueSync(),
                [&](const NQuery::TExecuteQueryPart& part) {
                    if (part.HasResultSet()) {
                        Y_ENSURE(!part.GetResultSet().Truncated(), "Truncated checker result for " << path);
                        consumeRows(part.GetResultSet());
                    }
                });
        }
        if (ProgressTracker_) {
            ProgressTracker_->Finish("Done.");
        }
    }

    TTableClient Tables_;
    NQuery::TQueryClient Queries_;
    IProgressTracker::TPtr ProgressTracker_;
};

IChecker::TPtr CreateChecker(NYdb::TDriver& driver, IProgressTracker::TPtr&& progressTracker) {
    return std::make_unique<TChecker>(driver, std::move(progressTracker));
}

} // namespace NIdxTest
