#include <util/generic/algorithm.h>
#include <util/generic/strbuf.h>
#include <util/system/env.h>
#include <util/random/random.h>
#include <util/string/printf.h>
#include <util/stream/file.h>

#include <library/cpp/getopt/last_getopt.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/resource/resource.h>

#include <ydb/public/lib/idx_test/idx_test.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#if defined(__linux__)
    #include <cerrno>
    #include <csignal>
    #include <cstring>
    #include <sys/prctl.h>
    #include <unistd.h>
#endif

using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYdb::NScheme;
using namespace NIdxTest;
using namespace NLastGetopt;

// Also consumed by the secondary index workload after the DML report is saved.
static constexpr int IndexMismatchExitCode = 3;
static constexpr int CheckerReadFailedExitCode = 4;

static TMap<TString, IWorkLoader::ELoadCommand> Cmds {
    {"upsert", IWorkLoader::LC_UPSERT},
    {"insert", IWorkLoader::LC_INSERT},
    {"update", IWorkLoader::LC_UPDATE},
    {"update_on", IWorkLoader::LC_UPDATE_ON},
    {"replace", IWorkLoader::LC_REPLACE},
    {"delete", IWorkLoader::LC_DELETE},
    {"delete_on", IWorkLoader::LC_DELETE_ON},
    {"select", IWorkLoader::LC_SELECT},
    {"upsert_if_uniq", IWorkLoader::LC_UPSERT_IF_UNIQ},
    {"add_index", IWorkLoader::LC_ALTER_ADD_INDEX},
    {"add_covering_index", IWorkLoader::LC_ALTER_ADD_INDEX_WITH_DATA_COLUMN},
};

static TString GetWorkLoadList() {
    TString res;
    auto i = Cmds.size();
    for (const auto& c : Cmds) {
        res += c.first;
        if (--i)
            res += " ";
    }
    return res + " | stress";
}

static ui32 ParseCmd(int argc, char** argv) {
    ui32 res = 0;
    for (int i = 0; i < argc; i++) {
        auto it = Cmds.find(TString(argv[i]));
        if (it != Cmds.end()) {
            res |= it->second;
        }
    }
    return res;
}

static void ExecuteDDL(TTableClient client, const TString& sql) {
    Cerr << "Try to execute DDL query: " << sql << Endl;
    NStatusHelpers::ThrowOnError(client.RetryOperationSync([sql](TSession session) {
        return session.ExecuteSchemeQuery(sql).GetValueSync();
    }));
}

static void CreatePath(TSchemeClient scheme, const TString& database, const TString prefix) {
    size_t prevPos = 0;
    size_t pos = 0;
    TString curPath = database + "/";
    curPath.reserve(database.size() + prefix.size() + 1);
    for (;;) {
        prevPos = pos;
        pos = prefix.find('/', pos+1);
        if (pos == prefix.npos)
            break;
        curPath += prefix.substr(prevPos, pos - prevPos);
        NStatusHelpers::ThrowOnError(scheme.MakeDirectory(curPath, TMakeDirectorySettings()
            .ClientTimeout(TDuration::Seconds(10))).GetValueSync());
    }
}

static void ExecuteCreateUniformTable(TTableClient client, const TString& tablePath, ui32 shardsCount) {
    Cerr << "Try to create table " << tablePath << " shards count: " << shardsCount << Endl;

    auto builder = TTableBuilder()
        .AddNullableColumn("key", EPrimitiveType::Uint32)
        .AddNullableColumn("index1", EPrimitiveType::Uint32)
        .AddNullableColumn("value", EPrimitiveType::String)
        .SetPrimaryKeyColumn("key")
        .AddSecondaryIndex("index_name", "index1");

    auto desc = builder.Build();

    NStatusHelpers::ThrowOnError(client.RetryOperationSync([tablePath, desc, shardsCount](TSession session) {
        auto d = desc;
        return session.CreateTable(tablePath,
            std::move(d),
            TCreateTableSettings()
                .PartitioningPolicy(
                    TPartitioningPolicy()
                        .UniformPartitions(shardsCount)
                )
            ).GetValueSync();
    }));
}
/*
static void UploadData(TDriver driver, const TString& tablePath, ui32 rows) {
    auto param = TUploaderParams{1};
    // Uploader will try to create table again, but table already exixts. It is not a error
    auto uploader = NIdxTest::CreateUploader(driver, tablePath, param);
    TTableClient client(driver);
    TMaybe<TTableDescription> desc;
    ThrowOnError(client.RetryOperationSync([&desc, tablePath](TSession session) {
        auto result = session.DescribeTable(tablePath).GetValueSync();
        if (result.IsSuccess()) {
            desc = result.GetTableDescription();
        }
        return result;
    }));
    uploader->Run(CreateDataProvider(rows, 1, desc.GetRef()));
}
*/
static void SaveReport(const NJson::TJsonValue& report, const TString& json) {
    if (json) {
        TOFStream jStream{json};
        NJson::WriteJson(&jStream, &report, /*formatOutput*/ true);
        jStream.Finish();
    }
}

int main(int argc, char** argv) {
    TString endpoint;
    TString database;
    TString prefix;
    TString table = "TestTable1";
    TString json;
    int parentPid = 0;
    bool createTable = false;
    ui32 rows = 1000;
    ui32 opsPerTx = 1;
    ui32 createUniformTable = 0;
    ui32 infly = 100;
    bool skipCheck = false;
    TStressSettings stress;
    stress.Seed = RandomNumber<ui64>();

    TOpts opts = TOpts::Default();

    opts.AddLongOption('e', "endpoint", "YDB endpoint (optional grpc:// or grpcs:// prefix)").Required().RequiredArgument("HOST:PORT")
        .StoreResult(&endpoint);
    opts.AddLongOption('d', "database", "YDB database").Required().RequiredArgument("PATH")
        .StoreResult(&database);
    opts.AddLongOption('p', "prefix", "Base prefix for tables").Optional().RequiredArgument("PATH")
        .StoreResult(&prefix);
    opts.AddLongOption('t', "table", "Table name (required for stress)").Optional().RequiredArgument("NAME")
        .StoreResult(&table);
    opts.AddLongOption('i', "infly", "Number of requests infly").Optional().RequiredArgument("NUM")
        .StoreResult(&infly);
    opts.AddLongOption('j', "json", "Path to json stat result").Optional().RequiredArgument("PATH")
        .StoreResult(&json);

    opts.AddLongOption("create", "Create table before run").Optional()
        .StoreTrue(&createTable);
    opts.AddLongOption("skip-check", "Skip data and index table comparation").Optional()
        .StoreTrue(&skipCheck);
    opts.AddLongOption("create_uniform", "Create table with uniform partitioning using given number of shards")
        .Optional().RequiredArgument("SHARD_COUNT").StoreResult(&createUniformTable);
    opts.AddLongOption("rows", "Number of requests, or commits and expected key conflicts in stress mode").Optional()
        .StoreResult(&rows);
    opts.AddLongOption("ops", "Operations per transaction (maximum in stress mode, default 4)").Optional()
        .StoreResult(&opsPerTx);
    opts.AddLongOption("seed", "Stress generator seed").RequiredArgument("N").StoreResult(&stress.Seed);
    opts.AddLongOption("max-rows", "Maximum rows per batch").RequiredArgument("N").StoreResult(&stress.MaxRows);
    opts.AddLongOption("key-pool", "Number of generated keys before adding split points").RequiredArgument("N").StoreResult(&stress.KeyPoolSize);
    opts.AddLongOption("online-indexes", "Number of online sync index builds").RequiredArgument("N").StoreResult(&stress.OnlineIndexes);
    opts.AddLongOption("online-unique-indexes", "Number of online unique index build attempts").RequiredArgument("N").StoreResult(&stress.OnlineUniqueIndexes);
    opts.AddLongOption("column-expressions", "Allow DEFAULT expressions and STORED generated columns in stress mode")
        .NoArgument().StoreTrue(&stress.AllowColumnExpressions);
    opts.AddLongOption("max-table-key-columns", "Database key column limit for online index builds (default 30)")
        .RequiredArgument("N").StoreResult(&stress.MaxTableKeyColumns);
    opts.AddLongOption("query-log", "Log stress transactions with parameters").RequiredArgument("PATH").StoreResult(&stress.LogPath);
    opts.AddLongOption("print-queries", "Print stress SQL and parameters to stderr for the current schema without running them (requires --seed)")
        .NoArgument();
    opts.AddLongOption("stop-file", "Stop scheduling stress work when this file appears, then run the usual checks")
        .RequiredArgument("PATH").StoreResult(&stress.StopFile);
    opts.AddLongOption("subprocess", "Terminate when the parent process exits (Linux only)")
        .RequiredArgument("PARENT_PID").StoreResult(&parentPid);
    auto percentage = [&](const char* name, const char* help, ui32& value) {
        opts.AddLongOption(name, help).RequiredArgument("PERCENT").StoreResult(&value);
    };
    percentage("unique-reuse", "Transactions releasing and reusing UNIQUE keys (default 4%)", stress.UniqueReuse);
    percentage("serial-duplicates", "Transactions with duplicate PKs and omitted indexed Serial (default 4%)", stress.SerialDuplicates);
    percentage("previous", "Reuse the previous DML", stress.PreviousOperation);
    percentage("history", "Reuse any earlier DML", stress.AnyOperation);
    percentage("duplicate-pk", "Force duplicate primary keys", stress.DuplicatePk);
    percentage("duplicate-index", "Force duplicate secondary keys", stress.DuplicateIndex);
    percentage("duplicate-row", "Force identical rows", stress.DuplicateRow);
    percentage("null-pk", "Generate NULL in nullable primary keys", stress.NullPk);
    percentage("null-value", "Generate NULL in other nullable columns", stress.NullValue);
    percentage("returning", "Add RETURNING *", stress.Returning);
    percentage("all-columns", "Write all columns", stress.AllColumns);
    percentage("omit-all-defaults", "Omit non-key defaults and sequences", stress.OmitAllDefaults);
    percentage("omit-default", "Omit a default column in partial writes", stress.OmitDefault);
    percentage("omit-serial", "Omit a non-key Serial in partial writes", stress.OmitSerial);
    percentage("omit-serial-pk", "Omit a Serial PK in eligible partial writes", stress.OmitSerialPk);
    percentage("omit-column", "Omit a regular column in partial writes", stress.OmitColumn);

    opts.SetFreeArgsMin(0);
    opts.SetFreeArgTitle(0, "<WORKLOAD>", GetWorkLoadList());

    TOptsParseResult res(&opts, argc, argv);
    if (res.Has("subprocess")) {
        if (parentPid <= 0) {
            Cerr << "--subprocess requires a positive parent PID" << Endl;
            return 1;
        }
#if defined(__linux__)
        if (prctl(PR_SET_PDEATHSIG, SIGKILL) == -1) {
            Cerr << "Cannot set parent-death signal: " << std::strerror(errno) << Endl;
            return 1;
        }
        // The parent could have died before main() or while arming the signal.
        if (const auto actualParent = getppid(); actualParent != parentPid) {
            Cerr << "Expected parent PID " << parentPid << ", got " << actualParent << Endl;
            return 1;
        }
#endif
    }
    size_t freeArgsPos = res.GetFreeArgsPos();

    argv += freeArgsPos;

    ui32 op = ParseCmd(argc - freeArgsPos, argv);
    const bool runStress = IsIn(res.GetFreeArgs(), TString("stress"));
    const bool printQueries = res.Has("print-queries");
    if (printQueries && (!runStress || !res.Has("seed"))) {
        Cerr << "--print-queries requires stress and an explicit --seed" << Endl;
        return 1;
    }
    if (runStress && (!res.Has("table") || table.empty())) {
        Cerr << "Stress requires an explicit non-empty table name (-t, --table)" << Endl;
        return 1;
    }

    // Keep bare HOST:PORT plaintext, just like the Python workload driver.
    TStringBuf address(endpoint);
    TDriverConfig config;
    if (address.SkipPrefix("grpcs://")) {
        config.UseSecureConnection();
    } else {
        address.SkipPrefix("grpc://");
    }
    auto driver = TDriver(
        config.SetEndpoint(std::string(address))
            .SetDatabase(database)
            .SetAuthToken(GetEnv("YDB_TOKEN"))
            .SetGRpcKeepAliveTimeout(TDuration::Seconds(20))
            .SetGRpcKeepAlivePermitWithoutCalls(true));

    auto client = TTableClient(driver);
    if (prefix) {
        if (prefix[prefix.size() - 1] != '/') {
            prefix += "/";
        }
    }
    const auto tablePath = database + "/" + prefix + table;
    bool checking = false;

    try {
        if (runStress && (res.GetFreeArgCount() != 1 || createTable || createUniformTable)) {
            ythrow yexception() << "Use stress alone with an existing table";
        }
        if (createTable && createUniformTable) {
            Cerr << "Only one option create or create_uniform allowed" << Endl;
            return 1;
        }
        if (createTable) {
            auto sql = Sprintf(NResource::Find("create_table1").c_str(), tablePath.c_str());
            ExecuteDDL(client, sql);
            Cerr << "Table created" << Endl;
        }
        if (createUniformTable) {
            CreatePath(TSchemeClient(driver), database, prefix);
            ExecuteCreateUniformTable(client, tablePath, createUniformTable);
            Cerr << "Table created" << Endl;
        }

        auto scope = IChecker::EIndexScope::All;
        if (runStress) {
            stress.Transactions = rows;
            stress.RequireIndex = !skipCheck;
            if (res.Has("infly")) {
                stress.Workers = infly;
            }
            if (res.Has("ops")) {
                stress.MaxOperations = opsPerTx;
            }
            if (printQueries) {
                PrintStressQueries(driver, tablePath, stress, Cerr);
                driver.Stop(true);
                return 0;
            }
            const auto report = RunStress(driver, tablePath, stress);
            Cerr << NJson::WriteJson(report) << Endl;
            SaveReport(report, json);
            scope = IChecker::EIndexScope::Synchronous;
            if (!report["initial_sync_indexes"].GetUInteger()
                    && !report["built_indexes"].GetUInteger() && report["rejected_unique_builds"].GetUInteger()) {
                // Another client may have added an index during the workload.
                // Only the checker's final DescribeTable can establish that none exist.
                scope = IChecker::EIndexScope::SynchronousAllowEmpty;
            }
        } else if (op) {
            auto tracker = CreateStderrProgressTracker(500, "OPERATIONS LOADER");
            auto workLoader = CreateWorkLoader(driver, std::move(tracker));
            SaveReport(workLoader->Run(tablePath, op, IWorkLoader::TRunSettings{rows, infly, opsPerTx}), json);
        }

        if (!skipCheck) {
            auto tracker = CreateStderrProgressTracker(500, "CHECKER");
            auto checker = CreateChecker(driver, std::move(tracker));
            checking = true;
            checker->Run(tablePath, scope);
        }
    } catch (const std::exception& ex) {
        driver.Stop(true);
        Cerr << "Test failed: " << ex.what() << Endl;
        Cerr << "..." << Endl;
        auto ydbEx = dynamic_cast<const NStatusHelpers::TYdbErrorException*>(&ex);
        if (ydbEx) {
            Cerr << *ydbEx << Endl;
        }
        if (runStress && checking) {
            if (dynamic_cast<const TIndexMismatch*>(&ex)) {
                return IndexMismatchExitCode;
            }
            if (ydbEx) {
                return CheckerReadFailedExitCode;
            }
        }
        return 1;
    }
    driver.Stop(true);
    return 0;
}
