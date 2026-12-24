#pragma once

#include "idx_test.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/params/params.h>

#include <util/random/fast.h>

namespace NIdxTest::NStress {

struct TInputCoverage {
    size_t Rows = 0;
    size_t ReusedPkRows = 0;
    size_t DuplicatePkRows = 0;
    size_t DuplicateIndexRows = 0;
    size_t DuplicateRows = 0;
    size_t NullPk = 0;
    size_t NullIndexKey = 0;
    size_t NullCover = 0;
    size_t OmittedDefault = 0;
    size_t OmittedExpressionDefault = 0;
    size_t OmittedSerial = 0;
    size_t OmittedSerialPk = 0;
    bool FullWrite = false;
    bool PartialWrite = false;
};

struct TStatement {
    TString Sql;
    NYdb::TParams Params;
    TString Operation;
    TString Source;
    TString Mutation;
    TString RequestedDuplicates;
    TString Duplicates;
    TInputCoverage Coverage;
    bool Returning;
    TString Scenario = {}; // Set on the first statement of a directed transaction.
};

using TTransaction = TVector<TStatement>;

// A schema snapshot is shared by workers. Online builds replace it between transactions.
class TGenerator {
public:
    TGenerator(const TString& table, const NYdb::NTable::TTableDescription& description, const TStressSettings& settings);

    size_t IndexCount() const { return Indexes.size(); }
    TTransaction Generate(ui64 seed) const;
    NYdb::NTable::TIndexDescription MakeIndex(ui64 seed, bool unique) const;

private:
    struct TColumn {
        std::string Name;
        NYdb::EPrimitiveType Type;
        bool Nullable;
        bool Primary;
        bool Serial;
        bool HasDefault;
        bool ExpressionDefault;
        bool Generated;
        bool IndexKey = false;
        bool Cover = false;
    };

    using TIds = TVector<size_t>;
    struct TIndex {
        TIds Key;
        TIds MutableCover;
        TIds OtherPk;
        TIds MutableKey;
    };

    // An absent cell means an omitted input column. An explicit NULL is a typed TValue.
    using TRow = TVector<std::optional<NYdb::TValue>>;
    using TBatch = TVector<TRow>;

    struct TBuilder;
    TString Table;
    TStressSettings Settings;
    TVector<TColumn> Columns;
    TIds Pk;
    TIds NonPk;
    TIds IndexCandidates;
    TIds Unindexed;
    TVector<TIndex> Indexes;
    TIds ReusableUniqueIndexes;
    TIds IndexedSerial;
    TVector<TString> IndexNames;
    TBatch KeyPool;
};

} // namespace NIdxTest::NStress
