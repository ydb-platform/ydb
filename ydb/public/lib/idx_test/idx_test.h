#pragma once

#include <util/generic/yexception.h>
#include <util/stream/fwd.h>
#include <util/system/types.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <memory>

#include <library/cpp/json/json_value.h>

namespace NIdxTest {

class IDataProvider {
public:
    using TPtr = std::unique_ptr<IDataProvider>;
public:
    virtual ~IDataProvider() = default;

    virtual NYdb::NTable::TTableDescription GetTableSchema() = 0;
    virtual TMaybe<TVector<NYdb::TValue>> GetBatch(ui32 upload_id) = 0;
    virtual NYdb::TType GetRowType() = 0;
};

class IUploader {
public:
    using TPtr = std::unique_ptr<IUploader>;
public:
    virtual ~IUploader() = default;

    virtual void Run(IDataProvider::TPtr dataProvider) = 0;
};

class IWorkLoader {
public:
    using TPtr = std::unique_ptr<IWorkLoader>;
    enum ELoadCommand {
        LC_UPSERT = 1,
        LC_INSERT = 2,
        LC_UPDATE = 4,
        LC_UPDATE_ON = 8,
        LC_REPLACE = 16,
        LC_DELETE = 32,
        LC_DELETE_ON = 64,
        LC_SELECT = 128,
        LC_UPSERT_IF_UNIQ = 256,
        LC_ALTER_ADD_INDEX = 512,
        LC_ALTER_ADD_INDEX_WITH_DATA_COLUMN = 1024
    };
public:
    virtual ~IWorkLoader() = default;

    struct TRunSettings {
        size_t RunLimit;
        size_t Infly;
        size_t OpsPerTx;
    };

    virtual NJson::TJsonValue Run(const TString& tableName, ui32 loadCommands, const TRunSettings& settings) = 0;
};

class IProgressTracker {
public:
    using TPtr = std::unique_ptr<IProgressTracker>;
public:
    virtual ~IProgressTracker() = default;
    virtual void Start(const TString& progressString, const TString& freeMessage) = 0;
    virtual void Update(size_t progress) = 0;
    virtual void Finish(const TString& freeMessage) = 0;
};

// A proven data inconsistency, distinct from a failed SDK read.
class TIndexMismatch : public yexception {};

class IChecker {
public:
    using TPtr = std::unique_ptr<IChecker>;
public:
    virtual ~IChecker() = default;

    enum class EIndexScope { All, Synchronous, SynchronousAllowEmpty };
    virtual void Run(const TString& tableName, EIndexScope scope = EIndexScope::All) = 0;
};

struct TUploaderParams {
    ui32 ShardsCount;
};

struct TStressSettings {
    ui64 Seed = 1;
    ui32 Transactions = 1000;
    ui32 Workers = 5;
    ui32 MaxOperations = 4;
    ui32 MaxRows = 4;
    ui32 KeyPoolSize = 100;
    ui32 OnlineIndexes = 0;
    ui32 OnlineUniqueIndexes = 0;
    // DescribeTable does not expose the database's TSchemeLimits override.
    ui32 MaxTableKeyColumns = 30;
    // The caller runs the final checker unless --skip-check was requested.
    bool RequireIndex = true;
    bool AllowColumnExpressions = false;
    TString LogPath;
    // When this file appears, finish in-flight work and return to the checker.
    TString StopFile;

    // Percentages within each group leave the remainder for independent random input.
    ui32 UniqueReuse = 4;
    ui32 SerialDuplicates = 4;

    ui32 PreviousOperation = 30;
    ui32 AnyOperation = 20;
    ui32 DuplicatePk = 20;
    ui32 DuplicateIndex = 20;
    ui32 DuplicateRow = 10;

    ui32 NullPk = 5;
    ui32 NullValue = 10;
    ui32 Returning = 2;
    ui32 AllColumns = 25;
    ui32 OmitAllDefaults = 25;
    ui32 OmitDefault = 50;
    ui32 OmitSerial = 50;
    ui32 OmitSerialPk = 20;
    ui32 OmitColumn = 30;
};

// Only confirmed commits and expected key conflicts count toward Transactions
// and the report's attempts. DML and input coverage include requests from retries,
// even if the transaction rolled back or its commit outcome is unknown.
NJson::TJsonValue RunStress(NYdb::TDriver& driver, const TString& table, const TStressSettings& settings);

// Generate against the current schema without executing any statements.
void PrintStressQueries(NYdb::TDriver& driver, const TString& table, const TStressSettings& settings, IOutputStream& out);

IUploader::TPtr CreateUploader(NYdb::TDriver& driver, const TString& table, const TUploaderParams& params);
IDataProvider::TPtr CreateDataProvider(ui32 rowsCount, ui32 shardsCount, NYdb::NTable::TTableDescription tableDesc);
IWorkLoader::TPtr CreateWorkLoader(NYdb::TDriver& driver, IProgressTracker::TPtr&& progressTracker = IProgressTracker::TPtr(nullptr));
IChecker::TPtr CreateChecker(NYdb::TDriver& driver, IProgressTracker::TPtr&& progressTracker = IProgressTracker::TPtr(nullptr));

IProgressTracker::TPtr CreateStderrProgressTracker(size_t subsampling, const TString& title = "");

} // namespace NIdxTest
