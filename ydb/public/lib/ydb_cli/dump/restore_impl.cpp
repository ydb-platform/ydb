#include "restore_compat.h"
#include "restore_impl.h"
#include "restore_import_data.h"

#include <ydb/public/api/protos/ydb_cms.pb.h>
#include <ydb/public/api/protos/ydb_rate_limiter.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/lib/ydb_cli/common/normalize_path.h>
#include <ydb/public/lib/ydb_cli/common/recursive_list.h>
#include <ydb/public/lib/ydb_cli/common/recursive_remove.h>
#include <ydb/public/lib/ydb_cli/common/retry_func.h>
#include <ydb/public/lib/ydb_cli/common/sys.h>
#include <ydb/public/lib/ydb_cli/dump/files/files.h>
#include <ydb/public/lib/ydb_cli/dump/util/compatibility/compatibility.h>
#include <ydb/public/lib/ydb_cli/dump/util/external_data_source_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/external_table_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/log.h>
#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/replication_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/streaming_query_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/util.h>
#include <ydb/public/lib/ydb_cli/dump/util/view_utils.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/discovery/discovery.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/value/value.h>

#include <yql/essentials/public/issue/yql_issue.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/threading/future/core/future.h>

#include <google/protobuf/text_format.h>

#include <util/folder/iterator.h>
#include <util/generic/deque.h>
#include <util/generic/guid.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/maybe.h>
#include <util/generic/vector.h>
#include <util/stream/file.h>
#include <util/string/join.h>
#include <util/string/split.h>
#include <util/system/hp_timer.h>
#include <util/system/info.h>
#include <util/thread/pool.h>

namespace NYdb::NDump {

using namespace NCms;
using namespace NConsoleClient;
using namespace NImport;
using namespace NOperation;
using namespace NPrivate;
using namespace NRateLimiter;
using namespace NScheme;
using namespace NTable;
using namespace NThreading;
using namespace NTopic;

extern const char DOC_API_TABLE_VERSION_ATTR[] = "__document_api_version";
extern const char DOC_API_REQUEST_TYPE[] = "_document_api_request";

namespace {

bool IsFileExists(const TFsPath& path) {
    return path.Exists() && path.IsFile();
}

TString ReadFromFile(const TFsPath& fsDirPath, const TLog* log, const NFiles::TFileInfo& fileInfo) {
    const auto fsPath = fsDirPath.Child(fileInfo.FileName);
    LOG_IMPL(log, ELogPriority::TLOG_DEBUG, "Read " << fileInfo.LogObjectType << " from " << fsPath.GetPath().Quote());
    return TFileInput(fsPath).ReadAll();
}

TString ReadAsyncReplicationQuery(const TFsPath& fsDirPath, const TLog* log) {
    return ReadFromFile(fsDirPath, log, NFiles::CreateAsyncReplication());
}

TString ReadTransferQuery(const TFsPath& fsDirPath, const TLog* log) {
    return ReadFromFile(fsDirPath, log, NFiles::CreateTransfer());
}

TString ReadExternalDataSourceQuery(const TFsPath& fsDirPath, const TLog* log) {
    return ReadFromFile(fsDirPath, log, NFiles::CreateExternalDataSource());
}

TString ReadExternalTableQuery(const TFsPath& fsDirPath, const TLog* log) {
    return ReadFromFile(fsDirPath, log, NFiles::CreateExternalTable());
}

template <typename TProtoType>
TProtoType ReadProtoFromFile(const TFsPath& fsDirPath, const TLog* log, const NFiles::TFileInfo& fileInfo) {
    TProtoType proto;
    Y_ENSURE(google::protobuf::TextFormat::ParseFromString(ReadFromFile(fsDirPath, log, fileInfo), &proto));
    return proto;
}

Ydb::Table::CreateTableRequest ReadTableScheme(const TFsPath& fsDirPath, const TLog* log) {
    return ReadProtoFromFile<Ydb::Table::CreateTableRequest>(fsDirPath, log, NFiles::TableScheme());
}

Ydb::Table::ChangefeedDescription ReadChangefeedDescription(const TFsPath& fsDirPath, const TLog* log) {
    return ReadProtoFromFile<Ydb::Table::ChangefeedDescription>(fsDirPath, log, NFiles::Changefeed());
}

Ydb::Topic::DescribeTopicResult ReadTopicDescription(const TFsPath& fsDirPath, const TLog* log) {
    return ReadProtoFromFile<Ydb::Topic::DescribeTopicResult>(fsDirPath, log, NFiles::TopicDescription());
}

Ydb::Topic::CreateTopicRequest ReadTopicCreationRequest(const TFsPath& fsDirPath, const TLog* log) {
    return ReadProtoFromFile<Ydb::Topic::CreateTopicRequest>(fsDirPath, log, NFiles::CreateTopic());
}

Ydb::Coordination::CreateNodeRequest ReadCoordinationNodeCreationRequest(const TFsPath& fsDirPath, const TLog* log) {
    return ReadProtoFromFile<Ydb::Coordination::CreateNodeRequest>(fsDirPath, log, NDump::NFiles::CreateCoordinationNode());
}

Ydb::RateLimiter::CreateResourceRequest ReadRateLimiterCreationRequest(const TFsPath& fsDirPath, const TLog* log) {
    return ReadProtoFromFile<Ydb::RateLimiter::CreateResourceRequest>(fsDirPath, log, NDump::NFiles::CreateRateLimiter());
}

Ydb::Scheme::ModifyPermissionsRequest ReadPermissions(const TFsPath& fsDirPath, const TLog* log) {
    return ReadProtoFromFile<Ydb::Scheme::ModifyPermissionsRequest>(fsDirPath, log, NFiles::Permissions());
}

Ydb::Cms::CreateDatabaseRequest ReadDatabaseDescription(const TFsPath& fsDirPath, const TLog* log) {
    return ReadProtoFromFile<Ydb::Cms::CreateDatabaseRequest>(fsDirPath, log, NFiles::Database());
}

Ydb::Table::DescribeSystemViewResult ReadSystemViewDescription(const TFsPath& fsDirPath, const TLog* log) {
    return ReadProtoFromFile<Ydb::Table::DescribeSystemViewResult>(fsDirPath, log, NFiles::SystemView());
}

TTableDescription TableDescriptionFromProto(const Ydb::Table::CreateTableRequest& proto) {
    return TProtoAccessor::FromProto(proto);
}

TChangefeedDescription ChangefeedDescriptionFromProto(const Ydb::Table::ChangefeedDescription& proto) {
    return TProtoAccessor::FromProto(proto);
}

TTopicDescription TopicDescriptionFromProto(Ydb::Topic::DescribeTopicResult&& proto) {
    return TTopicDescription(std::move(proto));
}

TTableDescription TableDescriptionWithoutIndexesFromProto(Ydb::Table::CreateTableRequest proto) {
    proto.clear_indexes();
    return TableDescriptionFromProto(proto);
}

TStatus WaitForIndexBuild(TOperationClient& client, const TOperation::TOperationId& id) {
    TDuration retrySleep = TDuration::MilliSeconds(100);
    while (true) {
        auto operation = client.Get<TBuildIndexOperation>(id).GetValueSync();
        if (!operation.Status().IsTransportError()) {
            switch (operation.Status().GetStatus()) {
                case EStatus::OVERLOADED:
                case EStatus::UNAVAILABLE:
                case EStatus::STATUS_UNDEFINED:
                    break; // retry
                default:
                    return operation.Status();
            }
        }
        ExponentialBackoff(retrySleep, TDuration::Minutes(1));
    }
}

bool IsOperationStarted(TStatus operationStatus) {
    return operationStatus.IsSuccess() || operationStatus.GetStatus() == EStatus::STATUS_UNDEFINED;
}

TVector<TFsPath> CollectDataFiles(const TFsPath& fsPath) {
    TVector<TFsPath> dataFiles;
    ui32 dataFileId = 0;
    TFsPath dataFile = fsPath.Child(DataFileName(dataFileId));
    while (dataFile.Exists()) {
        dataFiles.push_back(std::move(dataFile));
        dataFile = fsPath.Child(DataFileName(++dataFileId));
    }
    return dataFiles;
}

TRestoreResult CombineResults(const TVector<TFuture<TRestoreResult>>& results) {
    try {
        for (auto result : results) {
            auto status = result.ExtractValueSync();
            if (!status.IsSuccess()) {
                return status;
            }
        }
    } catch (NStatusHelpers::TYdbErrorException& e) {
        return e.ExtractStatus();
    } catch (const std::exception& e) {
        return Result<TRestoreResult>(EStatus::INTERNAL_ERROR,
            TStringBuilder() << "Caught exception: " << e.what()
        );
    }

    return Result<TRestoreResult>();
}

bool IsDatabase(TSchemeClient& client, const TString& path) {
    auto result = DescribePath(client, path);
    return result.GetStatus() == EStatus::SUCCESS && result.GetEntry().Type == ESchemeEntryType::SubDomain;
}

TMaybe<TRestoreResult> ErrorOnIncomplete(const TFsPath& fsPath) {
    if (fsPath.Child(NFiles::Incomplete().FileName).Exists()) {
        return Result<TRestoreResult>(EStatus::BAD_REQUEST,
            TStringBuilder() << "There is incomplete file in folder: " << fsPath.GetPath().Quote()
        );
    }
    return Nothing();
}

TStatus CreateTopic(TTopicClient& client, const TString& dbPath, const Ydb::Topic::CreateTopicRequest& request) {
    const auto settings = TCreateTopicSettings(request);
    auto result = RetryFunction([&]() {
        return client.CreateTopic(dbPath, settings).ExtractValueSync();
    });
    return result;
}

std::vector<TConsumer> ExtractConsumers(Ydb::Topic::CreateTopicRequest& request) {
    std::vector<TConsumer> consumers;
    consumers.reserve(request.consumers_size());
    for (const auto& consumer : request.consumers()) {
        consumers.emplace_back(consumer);
    }
    request.clear_consumers();
    return consumers;
}

TStatus CreateCoordinationNode(
    NCoordination::TClient& client,
    const TString& dbPath,
    const Ydb::Coordination::CreateNodeRequest& request)
{
    const auto settings = NCoordination::TCreateNodeSettings(request.config());
    auto result = RetryFunction([&]() {
        return client.CreateNode(dbPath, settings).ExtractValueSync();
    });
    return result;
}

TStatus CreateRateLimiter(
    TRateLimiterClient& client,
    const TString& coordinationNodePath,
    const TString& rateLimiterPath,
    const Ydb::RateLimiter::CreateResourceRequest& request)
{
    const auto settings = TCreateResourceSettings(request);
    auto result = RetryFunction([&]() {
        return client.CreateResource(coordinationNodePath, rateLimiterPath, settings).ExtractValueSync();
    });
    return result;
}

bool ShouldRetry(const TStatus& result, ESchemeEntryType type) {
    return type == ESchemeEntryType::View && result.GetStatus() == EStatus::SCHEME_ERROR;
}

} // anonymous

namespace NPrivate {

TLocation::TLocation(TStringBuf file, ui64 lineNo)
    : File(file)
    , LineNo(lineNo)
{
}

void TLocation::Out(IOutputStream& out) const {
    out << File << ":" << LineNo;
}

TLine::TLine(TString&& data, TStringBuf file, ui64 lineNo)
    : Data(std::move(data))
    , Location(file, lineNo)
{
}

TLine::TLine(TString&& data, const TLocation& location)
    : Data(std::move(data))
    , Location(location)
{
}

void TBatch::Add(const TLine& line) {
    Data << line.GetData() << "\n";
    Locations.push_back(line.GetLocation());
}

TString TBatch::GetLocation() const {
    THashMap<TStringBuf, std::pair<ui64, ui64>> locations;
    for (const auto& location : Locations) {
        auto it = locations.find(location.File);
        if (it == locations.end()) {
            it = locations.emplace(location.File, std::make_pair(Max<ui64>(), Min<ui64>())).first;
        }
        it->second.first = Min(location.LineNo, it->second.first);
        it->second.second = Max(location.LineNo, it->second.second);
    }

    TStringBuilder result;
    bool comma = false;
    for (const auto& [file, range] : locations) {
        if (comma) {
            result << ", ";
        }
        result << file << ":" << range.first << "-" << range.second;
        comma = true;
    }

    return result;
}

TDelayedRestoreCall::TDelayedRestoreCall(
    ESchemeEntryType type,
    TFsPath fsPath,
    TString dbPath,
    TRestoreSettings settings
)
    : Type(type)
    , FsPath(fsPath)
    , DbPath(dbPath)
    , Settings(settings)
{}

TDelayedRestoreCall::TDelayedRestoreCall(
    ESchemeEntryType type,
    TFsPath fsPath,
    TString dbRestoreRoot,
    TString dbPathRelativeToRestoreRoot,
    TRestoreSettings settings
)
    : Type(type)
    , FsPath(fsPath)
    , DbPath(TTwoComponentPath(dbRestoreRoot, dbPathRelativeToRestoreRoot))
    , Settings(settings)
{}

int TDelayedRestoreCall::GetOrder() const {
    switch (Type) {
        case ESchemeEntryType::View:
            return 1;
        case ESchemeEntryType::StreamingQuery:
            return 2;
        default:
            return 0;
    }
}

auto operator<=>(const TDelayedRestoreCall& lhs, const TDelayedRestoreCall& rhs) {
    return lhs.GetOrder() <=> rhs.GetOrder();
}

TRestoreResult TDelayedRestoreManager::Restore(const TDelayedRestoreCall& call) {
    switch (call.Type) {
        case ESchemeEntryType::StreamingQuery:
        case ESchemeEntryType::View: {
            const auto& [dbRestoreRoot, dbPathRelativeToRestoreRoot] = std::get<TDelayedRestoreCall::TTwoComponentPath>(call.DbPath);
            return Client->RestoreQuery(call.Type, call.FsPath, dbRestoreRoot, dbPathRelativeToRestoreRoot, call.Settings);
        }
        case ESchemeEntryType::ExternalTable: {
            const auto& [dbRestoreRoot, dbPathRelativeToRestoreRoot] = std::get<TDelayedRestoreCall::TTwoComponentPath>(call.DbPath);
            return Client->RestoreExternalTable(call.FsPath, dbRestoreRoot, dbPathRelativeToRestoreRoot, call.Settings);
        }
        case ESchemeEntryType::Replication: {
            const auto& [dbRestoreRoot, dbPathRelativeToRestoreRoot] = std::get<TDelayedRestoreCall::TTwoComponentPath>(call.DbPath);
            return Client->RestoreReplication(call.FsPath, dbRestoreRoot, dbPathRelativeToRestoreRoot, call.Settings);
        }
        case ESchemeEntryType::Transfer: {
            const auto& [dbRestoreRoot, dbPathRelativeToRestoreRoot] = std::get<TDelayedRestoreCall::TTwoComponentPath>(call.DbPath);
            return Client->RestoreTransfer(call.FsPath, dbRestoreRoot, dbPathRelativeToRestoreRoot, call.Settings);
        }
        default:
            ythrow TBadArgumentException() << "Attempting to restore an unexpected object from: " << call.FsPath;
    }
}


TRestoreResult TDelayedRestoreManager::RestoreWithRetries(TVector<TDelayedRestoreCall>&& callsToRetry) {
    bool stopRetries = false;
    TVector<TDelayedRestoreCall> nextRound;
    while (!callsToRetry.empty()) {
        nextRound.clear();
        for (const auto& call : callsToRetry) {
            LOG_IMPL(Client->Log, ELogPriority::TLOG_INFO, "Retrying restore of " << call.Type << " from " << call.FsPath.GetPath().Quote());
            auto result = Restore(call);
            if (!result.IsSuccess()) {
                if (stopRetries || !ShouldRetry(result, call.Type)) {
                    return result;
                }
                nextRound.emplace_back(call);
            }
        }
        // errors are persistent
        stopRetries = nextRound.size() == callsToRetry.size();
        std::swap(nextRound, callsToRetry);
    }
    return Result<TRestoreResult>();
}

void TDelayedRestoreManager::SetClient(TRestoreClient& client) {
    Client = &client;
}

TRestoreResult TDelayedRestoreManager::RestoreDelayed() {
    std::sort(Calls.begin(), Calls.end());
    TVector<TDelayedRestoreCall> callsToRetry;
    for (const auto& call : Calls) {
        if (call.Type == ESchemeEntryType::StreamingQuery && !callsToRetry.empty()) {
            if (auto result = RestoreWithRetries(std::move(callsToRetry)); !result.IsSuccess()) {
                return result;
            }

            callsToRetry.clear();
        }

        auto result = Restore(call);
        if (!result.IsSuccess()) {
            if (!ShouldRetry(result, call.Type)) {
                return result;
            }
            callsToRetry.emplace_back(call);
        }
    }
    return RestoreWithRetries(std::move(callsToRetry));
}

} // NPrivate

TRestoreClient::TRestoreClient(const TDriver& driver, const std::shared_ptr<TLog>& log)
    : ImportClient(driver)
    , OperationClient(driver)
    , SchemeClient(driver)
    , TableClient(driver)
    , TopicClient(driver)
    , CoordinationNodeClient(driver)
    , Remover(NInternal::CreateDefaultRemover(driver, {}))
    , RateLimiterClient(driver)
    , QueryClient(driver)
    , CmsClient(driver)
    , ReplicationClient(driver)
    , Log(log)
    , DriverConfig(driver.GetConfig())
{
    DelayedRestoreManager.SetClient(*this);
}

TRestoreResult TRestoreClient::Restore(const TString& fsPath, const TString& dbPath, const TRestoreSettings& settings) {
    LOG_I("Restore " << fsPath.Quote() << " to " << dbPath.Quote());

    if (dbPath.empty()) {
        return Result<TRestoreResult>(dbPath, EStatus::BAD_REQUEST, "Restore destination must not be empty");
    }

    if (HasParentPathComponent(dbPath)) {
        return Result<TRestoreResult>(dbPath, EStatus::BAD_REQUEST, "Restore destination must not contain '..' path components");
    }

    // Restore queries and directory listings must use the same absolute paths.
    TString dbRestorePath = dbPath;
    if (!dbRestorePath.StartsWith('/')) {
        TString databasePath;
        if (auto result = GetRestoreDatabase(/* restoreRoot */ {}, databasePath); !result.IsSuccess()) {
            return result;
        }

        dbRestorePath = Join('/', databasePath, dbRestorePath);
    }

    const TString normalizedPath = NormalizePath(dbRestorePath);
    dbRestorePath = normalizedPath.empty() && dbRestorePath.StartsWith('/') ? "/" : normalizedPath;

    // Find first existing path on the way from the dbRestorePath to the root of the cluster.
    TPathSplitUnix dbPathSplit(dbRestorePath);

    while (true) {
        auto result = DescribePath(SchemeClient, dbPathSplit.Reconstruct());

        if (result.GetStatus() == EStatus::SUCCESS) {
            break;
        }

        if (result.GetStatus() != EStatus::SCHEME_ERROR) {
            LOG_E("Error finding db base path: " << result.GetIssues().ToOneLineString());
            return Result<TRestoreResult>(dbPathSplit.Reconstruct(), EStatus::SCHEME_ERROR, "Can not find existing path");
        }

        if (std::ssize(dbPathSplit) <= 1) {
            LOG_E("Can not resolve cluster root: " << result.GetIssues().ToOneLineString());
            return Result<TRestoreResult>(dbPathSplit.Reconstruct(), EStatus::SCHEME_ERROR, "Can not find existing path");
        }

        dbPathSplit.pop_back();
    }

    const TString dbBasePath = dbPathSplit.Reconstruct();
    LOG_D("Resolved db base path: " << dbBasePath.Quote());

    auto oldDirectoryList = RecursiveList(SchemeClient, dbBasePath, TRecursiveListSettings().SkipMode(ERecursiveListSkipMode::None));
    if (const auto& status = oldDirectoryList.Status; !status.IsSuccess()) {
        LOG_E("Error listing db base path: " << dbBasePath.Quote() << ": " << status.GetIssues().ToOneLineString());
        return Result<TRestoreResult>(dbBasePath, EStatus::SCHEME_ERROR, "Can not list existing directory");
    }

    for (const auto& entry : oldDirectoryList.Entries) {
        ExistingEntries.emplace(TString{entry.Name}, entry.Type);
    }

    PendingConsumersRestores.clear();

    // restore
    auto restoreResult = Result<TRestoreResult>();
    if (settings.Replace_) {
        restoreResult = DropAndRestore(fsPath, dbRestorePath, settings);
    } else {
        restoreResult = RestoreFolder(fsPath, dbRestorePath, settings);
    }
    if (auto result = DelayedRestoreManager.RestoreDelayed(); !result.IsSuccess()) {
        restoreResult = result;
    }
    if (auto result = RestorePendingConsumers(); !result.IsSuccess()) {
        restoreResult = result;
    }

    if (restoreResult.IsSuccess()) {
        LOG_I("Restore completed successfully");
        return restoreResult;
    }

    LOG_E("Restore failed: " << restoreResult.GetIssues().ToOneLineString());
    if (settings.SavePartialResult_) {
        LOG_I("Partial result saved");
        return restoreResult;
    }

    LOG_I("Cleanup");

    auto newListing = RecursiveList(SchemeClient, dbBasePath, TRecursiveListSettings().SkipMode(ERecursiveListSkipMode::None));
    if (!newListing.Status.IsSuccess()) {
        return restoreResult;
    }

    // Why don't we use the built-in RecursiveList filter?
    // TSchemeEntry::Name is rewritten in the RecursiveList to become the full path to the object.
    // Until it is rewritten, we can only use the entry name to filter it out, which is not enough.
    std::erase_if(newListing.Entries, [&](const TSchemeEntry& entry) {
        return ExistingEntries.contains(entry.Name);
    });

    // Why do we reverse the list?
    // RecursiveList outputs elements in pre-order: root, root's children, ...
    // We reverse it to delete scheme objects before directories.
    auto cleanupResult = RemovePathsRecursive(
        newListing.Entries.rbegin(),
        newListing.Entries.rend(),
        Remover
    );
    if (!cleanupResult.IsSuccess()) {
        LOG_E("Error on cleanup, issues: " << cleanupResult.GetIssues().ToOneLineString());
        return restoreResult;
    }

    return restoreResult;
}

TRestoreResult TRestoreClient::GetRestoreDatabase(const TString& restoreRoot, TString& database) {
    database = DriverConfig.GetDatabase();
    if (restoreRoot && restoreRoot != database && IsDatabase(SchemeClient, restoreRoot)) {
        database = restoreRoot;
    } else if (!database.StartsWith('/')) {
        if (auto result = FindClusterRootPath(); !result.IsSuccess()) {
            return result;
        }

        database = Join('/', ClusterRootPath, database);
    }

    if (database != "/") {
        database = NormalizePath(database);
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::FindClusterRootPath() {
    if (!ClusterRootPath.empty()) {
        return Result<TRestoreResult>();
    }

    LOG_D("Try to find cluster root path");

    auto status = NDump::ListDirectory(SchemeClient, "/");
    if (!status.IsSuccess()) {
        LOG_E("Error finding cluster root path: " << status.GetIssues().ToOneLineString());
        return status;
    }

    if (status.GetChildren().size() != 1) {
        return Result<TRestoreResult>(EStatus::PRECONDITION_FAILED,
            TStringBuilder() << "Exactly one cluster root expected, found: " << JoinSeq(", ", status.GetChildren()));
    }

    ClusterRootPath = "/" + status.GetChildren().begin()->Name;

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::RestoreClusterRoot(const TFsPath& fsPath) {
    if (auto result = FindClusterRootPath(); !result.IsSuccess()) {
        return result;
    }

    LOG_I("Restore cluster root " << ClusterRootPath.Quote() << " from " << fsPath.GetPath().Quote());

    if (!fsPath.Exists()) {
        return Result<TRestoreResult>(EStatus::BAD_REQUEST,
            TStringBuilder() << "Specified folder does not exist: " << fsPath.GetPath());
    }

    if (!fsPath.IsDirectory()) {
        return Result<TRestoreResult>(EStatus::BAD_REQUEST,
            TStringBuilder() << "Specified folder is not a directory: " << fsPath.GetPath());
    }

    if (auto error = ErrorOnIncomplete(fsPath)) {
        return *error;
    }

    TDriverConfig rootDriverConfig(DriverConfig);
    rootDriverConfig.SetDatabase(ClusterRootPath);
    TDriver rootDriver(rootDriverConfig);
    TSchemeClient rootSchemeClient(rootDriver);
    TTableClient rootTableClient(rootDriver);

    if (auto result = RestoreUsers(rootTableClient, fsPath, ClusterRootPath); !result.IsSuccess()) {
        return result;
    }

    if (auto result = RestoreGroups(rootTableClient, fsPath, ClusterRootPath); !result.IsSuccess()) {
        return result;
    }

    if (auto result = RestoreGroupMembers(rootTableClient, fsPath, ClusterRootPath); !result.IsSuccess()) {
        return result;
    }

    if (auto result = RestorePermissionsImpl(rootSchemeClient, fsPath, ClusterRootPath); !result.IsSuccess()) {
        return result;
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::WaitForAvailableNodes(const TString& database, TDuration waitDuration) {
    TDriverConfig dbDriverConfig = DriverConfig;
    dbDriverConfig.SetDatabase(database);

    THPTimer timer;

    NDiscovery::TDiscoveryClient client(dbDriverConfig);
    TDuration retrySleep = TDuration::MilliSeconds(1000);
    while (true) {
        auto result = client.ListEndpoints().GetValueSync();
        if (result.GetStatus() == EStatus::UNAVAILABLE || (result.IsSuccess() && result.GetEndpointsInfo().empty())) {
            auto timeSpent = TDuration::Seconds(timer.Passed());
            if (timeSpent > waitDuration) {
                auto error = TStringBuilder()
                    << "Timeout waiting for available database nodes for " << database.Quote()
                    << " for " << waitDuration
                    << ", make sure that nodes are running and restart restore";
                LOG_E(error);
                return Result<TRestoreResult>(EStatus::TIMEOUT, error);
            }

            auto timeLeft = waitDuration - timeSpent;
            LOG_I("Waiting for available database nodes for " << database.Quote()
                << ", make sure that nodes are running"
                << ", time left: " << timeLeft);
            retrySleep = Min(retrySleep, timeLeft);
            ExponentialBackoff(retrySleep, TDuration::Minutes(1));
        } else {
            return result;
        }
    }
}

TRestoreResult TRestoreClient::RestoreUsers(TTableClient& client, const TFsPath& fsPath, const TString& dbPath) {
    LOG_D("Restore users to " << dbPath.Quote());

    const auto createUserPath = fsPath.Child(NFiles::CreateUser().FileName);
    auto query = TFileInput(createUserPath).ReadAll();

    TVector<TString> statements;
    Split(query, "\n", statements);
    for (const auto& statement : statements) {
        auto statementResult = client.RetryOperationSync([&](TSession session) {
            return session.ExecuteSchemeQuery(statement).ExtractValueSync();
        });

        if (statement.StartsWith("CREATE")
            && statementResult.GetStatus() == EStatus::PRECONDITION_FAILED
            && statementResult.GetIssues().ToOneLineString().find("exists") != TString::npos)
        {
            LOG_D("User from create statement " << statement.Quote() << " already exists, trying to alter it");
            auto alterStatement = "ALTER" + statement.substr(6);
            auto alterStatementResult = client.RetryOperationSync([&](TSession session) {
                return session.ExecuteSchemeQuery(alterStatement).ExtractValueSync();
            });
            if (alterStatementResult.GetStatus() == EStatus::UNAUTHORIZED) {
                LOG_W("Not enough rights to restore user from statement " << alterStatement.Quote() << ", skipping");
                continue;
            } else if (!alterStatementResult.IsSuccess()) {
                LOG_E("Failed to execute statement for restoring user: "
                    << alterStatement.Quote() << ", error: "
                    << alterStatementResult.GetIssues().ToOneLineString());
                return alterStatementResult;
            }
        } else if (statementResult.GetStatus() == EStatus::UNAUTHORIZED) {
            LOG_W("Not enough rights to restore user from statement " << statement.Quote() << ", skipping");
            continue;
        } else if (!statementResult.IsSuccess()) {
            LOG_E("Failed to execute statement for restoring user: "
                << statement.Quote() << ", error: "
                << statementResult.GetIssues().ToOneLineString());
            return statementResult;
        }
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::RestoreGroups(TTableClient& client, const TFsPath& fsPath, const TString& dbPath) {
    LOG_D("Restore groups to " << dbPath.Quote());

    const auto createGroupPath = fsPath.Child(NFiles::CreateGroup().FileName);
    auto query = TFileInput(createGroupPath).ReadAll();

    TVector<TString> statements;
    Split(query, "\n", statements);
    for (const auto& statement : statements) {
        auto statementResult = client.RetryOperationSync([&](TSession session) {
            return session.ExecuteSchemeQuery(statement).ExtractValueSync();
        });

        if (statementResult.GetStatus() == EStatus::PRECONDITION_FAILED
            && statementResult.GetIssues().ToOneLineString().find("exists") != TString::npos) {
            LOG_D("Group from create statement " << statement.Quote() << " already exists, skipping");
            continue;
        } else if (statementResult.GetStatus() == EStatus::UNAUTHORIZED) {
            LOG_W("Not enough rights to restore group from statement " << statement.Quote() << ", skipping");
            continue;
        } else if (!statementResult.IsSuccess()) {
            LOG_E("Failed to execute statement for restoring group: "
                << statement.Quote() << ", error: "
                << statementResult.GetIssues().ToOneLineString());
            return statementResult;
        }
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::RestoreGroupMembers(TTableClient& client, const TFsPath& fsPath, const TString& dbPath) {
    LOG_D("Restore group members to " << dbPath.Quote());

    const auto alterGroupPath = fsPath.Child(NFiles::AlterGroup().FileName);
    auto query = TFileInput(alterGroupPath).ReadAll();

    TVector<TString> statements;
    Split(query, "\n", statements);
    for (const auto& statement : statements) {
        auto statementResult = client.RetryOperationSync([&](TSession session) {
            return session.ExecuteSchemeQuery(statement).ExtractValueSync();
        });

        if (statementResult.GetStatus() == EStatus::UNAUTHORIZED) {
            LOG_W("Not enough rights to restore group member from statement " << statement.Quote() << ", skipping");
            continue;
        } else if (!statementResult.IsSuccess()) {
            LOG_E("Failed to execute statement for restoring group members: "
                << statement.Quote() << ", error: "
                << statementResult.GetIssues().ToOneLineString());
            return statementResult;
        }
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::ReplaceClusterRoot(TString& outPath) {
    if (auto result = FindClusterRootPath(); !result.IsSuccess()) {
        return result;
    }

    size_t clusterRootEnd = outPath.find('/', 1);
    if (clusterRootEnd != std::string::npos) {
        outPath = ClusterRootPath + outPath.substr(clusterRootEnd);
    } else {
        return Result<TRestoreResult>(EStatus::INTERNAL_ERROR,
            TStringBuilder() << "Can't find cluster root path in "
            << outPath.Quote() << " to replace it on "
            << ClusterRootPath.Quote());
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::RestoreDatabaseImpl(const TString& fsPath, const TRestoreDatabaseSettings& settings) {
    if (auto error = ErrorOnIncomplete(fsPath)) {
        return *error;
    }

    PendingConsumersRestores.clear();

    auto dbDesc = ReadDatabaseDescription(fsPath, Log.get());

    TString dbPath;
    if (settings.Database_.has_value()) {
        dbPath = *settings.Database_;
    } else {
        // Get database path from dump and adjust it to the cluster
        dbPath = dbDesc.path();
        if (auto result = ReplaceClusterRoot(dbPath); !result.IsSuccess()) {
            return result;
        }
    }

    if (!dbPath.empty() && !dbPath.StartsWith('/')) {
        if (auto result = FindClusterRootPath(); !result.IsSuccess()) {
            return result;
        }
        dbPath = NormalizePath(Join('/', ClusterRootPath, dbPath));
    }

    LOG_I("Restore database from " << fsPath.Quote() << " to " << dbPath.Quote());

    if (auto result = CreateDatabase(CmsClient, dbPath, TCreateDatabaseSettings(dbDesc)); !result.IsSuccess()) {
        if (result.GetStatus() == EStatus::ALREADY_EXISTS) {
            LOG_W("Database " << dbPath.Quote() << " already exists, continue restoring to this database");
        } else if (result.GetStatus() == EStatus::UNAUTHORIZED) {
            LOG_W("Not enough rights to create database " << dbPath.Quote() << ", try to restore to existing database");
        } else {
            return result;
        }
    }

    if (auto result = WaitForAvailableNodes(dbPath, settings.WaitNodesDuration_); !result.IsSuccess()) {
        return result;
    }

    TDriverConfig dbDriverConfig(DriverConfig);
    dbDriverConfig.SetDatabase(dbPath);
    TDriver dbDriver(dbDriverConfig);
    TSchemeClient dbSchemeClient(dbDriver);
    TTableClient dbTableClient(dbDriver);

    if (auto result = RestoreUsers(dbTableClient, fsPath, dbPath); !result.IsSuccess()) {
        return result;
    }

    if (auto result = RestoreGroups(dbTableClient, fsPath, dbPath); !result.IsSuccess()) {
        return result;
    }

    if (auto result = RestoreGroupMembers(dbTableClient, fsPath, dbPath); !result.IsSuccess()) {
        return result;
    }

    if (auto result = RestorePermissionsImpl(dbSchemeClient, fsPath, dbPath); !result.IsSuccess()) {
        return result;
    }

    if (settings.WithContent_) {
        TRestoreClient dbRestoreClient(dbDriver, Log);
        dbRestoreClient.ExistingEntries.emplace(dbPath, ESchemeEntryType::SubDomain);
        TRestoreSettings restoreSettings;
        restoreSettings.ReplaceSysACL(true);
        auto restoreResult = dbRestoreClient.RestoreFolder(fsPath, dbPath, restoreSettings);
        if (auto result = dbRestoreClient.DelayedRestoreManager.RestoreDelayed(); !result.IsSuccess()) {
            restoreResult = result;
        }
        if (auto result = dbRestoreClient.RestorePendingConsumers(); !result.IsSuccess()) {
            restoreResult = result;
        }
        return restoreResult;
    } else {
        return Result<TRestoreResult>();
    }
}

TRestoreResult TRestoreClient::RestoreDatabase(const TString& fsPath, const TRestoreDatabaseSettings& settings) {
    auto result = RestoreDatabaseImpl(fsPath, settings);
    if (result.IsSuccess()) {
        LOG_I("Restore database completed successfully");
    } else {
        LOG_E("Restore database failed: " << result.GetIssues().ToOneLineString());
    }

    return result;
}

TRestoreResult TRestoreClient::RestoreDatabases(const TFsPath& fsPath, const TRestoreClusterSettings& settings) {
    if (!fsPath.Exists()) {
        return Result<TRestoreResult>(EStatus::BAD_REQUEST,
            TStringBuilder() << "Specified folder does not exist: " << fsPath.GetPath());
    }

    if (!fsPath.IsDirectory()) {
        return Result<TRestoreResult>(EStatus::BAD_REQUEST,
            TStringBuilder() << "Specified folder is not a directory: " << fsPath.GetPath());
    }

    if (auto error = ErrorOnIncomplete(fsPath)) {
        return *error;
    }

    if (IsFileExists(fsPath.Child(NFiles::Database().FileName))) {
        TRestoreDatabaseSettings dbSettings = {
            .WaitNodesDuration_ = settings.WaitNodesDuration_,
            .Database_ = std::nullopt,
            .WithContent_ = false
        };

        if (auto result = RestoreDatabaseImpl(fsPath, dbSettings); !result.IsSuccess()) {
            return result;
        }
    }

    TVector<TFsPath> children;
    fsPath.List(children);

    EStatus statusCode = EStatus::SUCCESS;
    NIssue::TIssues issues;

    for (const auto& child : children) {
        if (child.IsDirectory()) {
            if (auto result = RestoreDatabases(child, settings); !result.IsSuccess()) {
                // don't abort, try to restore all databases
                issues.AddIssues(result.GetIssues());
                statusCode = EStatus::GENERIC_ERROR;
            }
        }
    }

    return TStatus(statusCode, std::move(issues));
}

TRestoreResult TRestoreClient::RestoreClusterImpl(const TString& fsPath, const TRestoreClusterSettings& settings) {
    if (auto result = RestoreClusterRoot(fsPath); !result.IsSuccess()) {
        return result;
    }

    if (auto result = RestoreDatabases(fsPath, settings); !result.IsSuccess()) {
        return result;
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::RestoreCluster(const TString& fsPath, const TRestoreClusterSettings& settings) {
    LOG_I("Restore cluster from " << fsPath.Quote());

    auto result = RestoreClusterImpl(fsPath, settings);
    if (result.IsSuccess()) {
        LOG_I("Restore cluster completed successfully");
    } else {
        LOG_E("Restore cluster failed: " << result.GetIssues().ToOneLineString());
    }

    return result;
}

namespace {

    TVector<ESchemeEntryType> GetSchemeEntryTypes(const TFsPath& path) {
        TVector<ESchemeEntryType> types;

        if (IsFileExists(path.Child(NFiles::TableScheme().FileName))) {
            types.emplace_back(ESchemeEntryType::Table);
        }

        if (IsFileExists(path.Child(NFiles::CreateStreamingQuery().FileName))) {
            types.emplace_back(ESchemeEntryType::StreamingQuery);
        }

        if (IsFileExists(path.Child(NFiles::CreateView().FileName))) {
            types.emplace_back(ESchemeEntryType::View);
        }

        if (IsFileExists(path.Child(NFiles::CreateTopic().FileName))) {
            types.emplace_back(ESchemeEntryType::Topic);
        }

        if (IsFileExists(path.Child(NFiles::CreateCoordinationNode().FileName))) {
            types.emplace_back(ESchemeEntryType::CoordinationNode);
        }

        if (IsFileExists(path.Child(NFiles::CreateAsyncReplication().FileName))) {
            types.emplace_back(ESchemeEntryType::Replication);
        }

        if (IsFileExists(path.Child(NFiles::CreateTransfer().FileName))) {
            types.emplace_back(ESchemeEntryType::Transfer);
        }

        if (IsFileExists(path.Child(NFiles::CreateExternalDataSource().FileName))) {
            types.emplace_back(ESchemeEntryType::ExternalDataSource);
        }

        if (IsFileExists(path.Child(NFiles::CreateExternalTable().FileName))) {
            types.emplace_back(ESchemeEntryType::ExternalTable);
        }

        if (IsFileExists(path.Child(NFiles::SystemView().FileName))) {
            types.emplace_back(ESchemeEntryType::SysView);
        }

        if (IsFileExists(path.Child(NFiles::Empty().FileName))) {
            types.emplace_back(ESchemeEntryType::Directory);
        }

        return types;
    }

    TString GetDbPath(const TFsPath& fsPath, const TFsPath& fsBackupRoot, const TString& dbRestoreRoot) {
        auto relativeFsPath = fsPath.RelativeTo(fsBackupRoot);
        const auto& split = relativeFsPath.PathSplit();
        if (split.empty()) {
            return dbRestoreRoot;
        }
        TPathSplitUnix canonicalSplit;
        canonicalSplit.AppendMany(split.begin(), split.end());
        return Join('/', dbRestoreRoot, canonicalSplit.Reconstruct());
    }

    TRestoreResult ListBackupEntries(const TFsPath& fsBackupRoot, const TString& dbRestoreRoot, TVector<TFsBackupEntry>& backupEntries) {
        TDirIterator backupIterator(fsBackupRoot, TDirIterator::TOptions(FTS_LOGICAL));
        THashSet<TString> visited;
        for (auto* file = backupIterator.Next(); file; file = backupIterator.Next()) {
            if (file->fts_info == FTS_D) {
                TFsPath fsPath(file->fts_path);

                auto [it, emplaced] = visited.emplace(fsPath.GetPath());
                if (!emplaced) {
                    return Result<TRestoreResult>(EStatus::BAD_REQUEST,
                        TStringBuilder() << "Backup folder must not contain duplicate paths to the same folder: "
                            << fsPath.GetPath().Quote()
                    );
                }

                if (fsPath.Child(NFiles::Incomplete().FileName).Exists()) {
                    return Result<TRestoreResult>(EStatus::BAD_REQUEST,
                        TStringBuilder() << "There is incomplete file in folder: " << fsPath.GetPath().Quote()
                    );
                }

                const auto types = GetSchemeEntryTypes(fsPath);

                if (types.empty()) {
                    TVector<TFsPath> children;
                    if (fsPath.List(children); children.empty()) {
                        continue;
                    }
                    // intermediate folder
                    backupEntries.emplace_back(fsPath, GetDbPath(fsPath, fsBackupRoot, dbRestoreRoot), ESchemeEntryType::Directory);
                } else if (types.size() == 1) {
                    backupEntries.emplace_back(fsPath, GetDbPath(fsPath, fsBackupRoot, dbRestoreRoot), types.front());
                    if (types.front() != ESchemeEntryType::Directory) {
                        backupIterator.Skip(file);
                    }
                } else {
                    return Result<TRestoreResult>(fsPath, EStatus::BAD_REQUEST,
                        "A single backup folder cannot contain multiple scheme object definitions."
                    );
                }
            }
        }

        return Result<TRestoreResult>();
    }

    NJson::TJsonArray ConvertToJson(const TVector<TFsBackupEntry>& in) {
        NJson::TJsonArray out;
        for (const auto& [fsPath, dbPath, type] : in) {
            NJson::TJsonMap entry;
            entry["type"] = TStringBuilder() << type;
            entry["dbPath"] = dbPath;
            entry["fsPath"] = fsPath.GetPath();
            out.AppendValue(entry);
        }
        return out;
    }

    bool TypesAreMatching(ESchemeEntryType lhs, ESchemeEntryType rhs) {
        return lhs == rhs
            || lhs == ESchemeEntryType::SubDomain && rhs == ESchemeEntryType::Directory
            || rhs == ESchemeEntryType::SubDomain && lhs == ESchemeEntryType::Directory;
    }

    TStatus GetExternalTablesReferencingSource(TTableClient& client, const TString& path, TVector<TString>& references) {
        references.clear();

        Ydb::Table::DescribeExternalDataSourceResult description;
        auto status = DescribeExternalDataSource(client, path, description);
        if (!status.IsSuccess()) {
            return status;
        }
        auto iteratorToReferences = description.properties().find("REFERENCES");
        if (iteratorToReferences == description.properties().end()) {
            return status;
        }
        auto items = NJson::ReadJsonFastTree(iteratorToReferences->second).GetArray();
        references.reserve(items.size());
        for (const auto& item : items) {
            references.emplace_back(item.GetString());
        }
        return status;
    }

    TStatus GetReplicationSourceTables(NReplication::TReplicationClient& client, const TString& path, TVector<TString>& sources) {
        sources.clear();

        TMaybe<NReplication::TReplicationDescription> description;
        auto status = DescribeReplication(client, path, description);
        if (!status.IsSuccess()) {
            return status;
        }
        const auto& items = description->GetItems();
        sources.reserve(items.size());
        for (const auto& item : items) {
            sources.emplace_back(item.SrcPath);
        }
        return status;
    }

}

TRestoreResult TRestoreClient::RestoreFolder(
        const TFsPath& fsBackupRoot,
        const TString& dbRestoreRoot,
        const TRestoreSettings& settings)
{
    TVector<TFsBackupEntry> backupEntries;
    if (auto result = ListBackupEntries(fsBackupRoot, dbRestoreRoot, backupEntries); !result.IsSuccess()) {
        return result;
    }

    if (backupEntries.size() == 1) {
        auto& entry = backupEntries.front();
        TStringBuf parent(entry.DbPath);
        parent.ChopSuffix("/");
        entry.DbPath = Join('/', parent, entry.FsPath.Basename());
    }

    LOG_D("List of entries in the backup: " << NJson::WriteJson(ConvertToJson(backupEntries), false));

    for (const auto& [fsPath, dbPath, type] : backupEntries) {
        Y_ENSURE(dbPath.StartsWith(dbRestoreRoot),
            "Implementation error, dbPath: " << dbPath.Quote()
                << " must be built by appending a relative path to dbRestoreRoot: " << dbRestoreRoot.Quote()
        );
        if (auto result = Restore(type, fsPath, dbRestoreRoot, dbPath.substr(dbRestoreRoot.size()), settings, true); !result.IsSuccess()) {
            return result;
        }
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::Drop(ESchemeEntryType type, const TString& path, const TRestoreSettings& settings) {
    LOG_D("Preparing to drop " << path.Quote());
    if (settings.DryRun_) {
        return Result<TRestoreResult>();
    }

    TSchemeEntry entry;
    entry.Type = type;
    entry.Name = path;
    TStatus result = Remover(entry);

    if (result.IsSuccess()) {
        LOG_D("Dropped " << path.Quote());
        ExistingEntries.erase(path);
        return Result<TRestoreResult>();
    }
    LOG_E("Failed to drop " << path.Quote());
    return Result<TRestoreResult>(path, std::move(result));
}

TRestoreResult TRestoreClient::Restore(NScheme::ESchemeEntryType type, const TFsPath& fsPath, const TString& dbRestoreRoot, const TString& dbPathRelativeToRestoreRoot, const TRestoreSettings& settings, bool delay) {
    const auto dbPath = dbRestoreRoot + dbPathRelativeToRestoreRoot;
    switch (type) {
        case ESchemeEntryType::Directory:
            return RestoreDir(fsPath, dbPath, settings);
        case ESchemeEntryType::Table:
            return RestoreTable(fsPath, dbPath, settings);
        case ESchemeEntryType::Topic:
            return RestoreTopic(fsPath, dbPath, settings);
        case ESchemeEntryType::CoordinationNode:
            return RestoreCoordinationNode(fsPath, dbPath, settings);
        case ESchemeEntryType::ExternalDataSource:
            return RestoreExternalDataSource(fsPath, dbRestoreRoot, dbPath, settings);
        case ESchemeEntryType::SysView:
            return RestoreSysView(fsPath, dbPath, settings);

        case ESchemeEntryType::StreamingQuery:
        case ESchemeEntryType::View:
            if (!delay) {
                return RestoreQuery(type, fsPath, dbRestoreRoot, dbPathRelativeToRestoreRoot, settings);
            }
            [[fallthrough]];
        case ESchemeEntryType::Replication:
            if (!delay) {
                return RestoreReplication(fsPath, dbRestoreRoot, dbPathRelativeToRestoreRoot, settings);
            }
            [[fallthrough]];
        case ESchemeEntryType::Transfer:
            if (!delay) {
                return RestoreTransfer(fsPath, dbRestoreRoot, dbPathRelativeToRestoreRoot, settings);
            }
            [[fallthrough]];
        case ESchemeEntryType::ExternalTable:
            if (!delay) {
                return RestoreExternalTable(fsPath, dbRestoreRoot, dbPathRelativeToRestoreRoot, settings);
            }

            DelayedRestoreManager.Add(type, fsPath, dbRestoreRoot, dbPathRelativeToRestoreRoot, settings);
            return Result<TRestoreResult>();

        default:
            ythrow TBadArgumentException() << "Attempting to restore an unexpected object from: " << fsPath << ", type: " << type;
    }
}

TRestoreResult TRestoreClient::DropAndRestoreExternals(const TVector<TFsBackupEntry>& backupEntries, const TVector<size_t>& externalDataSources,
    const THashMap<TString, size_t>& externalTables, const TString& dbRestoreRoot, const TRestoreSettings& settings)
{
    for (size_t i : externalDataSources) {
        const auto& [fsPath, dbPath, type] = backupEntries[i];
        if (!ExistingEntries.contains(dbPath)) {
            continue;
        }
        TVector<TString> references;
        if (auto status = GetExternalTablesReferencingSource(TableClient, dbPath, references); !status.IsSuccess()) {
            return Result<TRestoreResult>(fsPath, std::move(status));
        }
        if (!AllOf(references, [&externalTables](const TString& dbPath) {
            return externalTables.contains(dbPath);
        })) {
            return Result<TRestoreResult>(fsPath, EStatus::BAD_REQUEST,
                "External data source cannot be replaced, because it is referenced by an external table that is not in the backup."
            );
        }
    }

    for (const auto& [dbPath, i] : externalTables) {
        if (ExistingEntries.contains(dbPath)) {
            if (auto result = Drop(ESchemeEntryType::ExternalTable, dbPath, settings); !result.IsSuccess()) {
                return result;
            }
        }
    }
    for (size_t i : externalDataSources) {
        const auto& [fsPath, dbPath, type] = backupEntries[i];
        if (ExistingEntries.contains(dbPath)) {
            if (auto result = Drop(type, dbPath, settings); !result.IsSuccess()) {
                return result;
            }
        }
        if (auto result = RestoreExternalDataSource(fsPath, dbRestoreRoot, dbPath, settings); !result.IsSuccess()) {
            return result;
        }
    }
    for (const auto& [dbPath, i] : externalTables) {
        const auto& fsPath = backupEntries[i].FsPath;
        auto result = RestoreExternalTable(fsPath, dbRestoreRoot, dbPath.substr(dbRestoreRoot.size()), settings);
        if (!result.IsSuccess()) {
            return result;
        }
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::DropAndRestoreTablesAndDependents(const TVector<TFsBackupEntry>& backupEntries,
    const THashMap<TString, size_t>& tables, const TVector<size_t>& streamingQueries, const TVector<size_t>& views,
    const THashMap<TString, size_t>& replications, const TVector<size_t>& transfers, const TString& dbRestoreRoot, const TRestoreSettings& settings)
{
    // to do: verify that no replication in the entire database (not just the restore root!) depends on the tables we are going to drop
    for (const auto& [dbPath, type] : ExistingEntries) {
        if (type == ESchemeEntryType::Replication && !replications.contains(dbPath)) {
            // a replication that is not present in the backup, but present in the database
            TVector<TString> sources;
            if (auto status = GetReplicationSourceTables(ReplicationClient, dbPath, sources); !status.IsSuccess()) {
                return status;
            }
            for (const auto& source : sources) {
                if (tables.contains(source)) {
                    return Result<TRestoreResult>(dbPath, EStatus::BAD_REQUEST,
                        TStringBuilder() << "Cannot replace the table: " << source << ", because the replication: " << dbPath << " depends on it."
                    );
                }
            }
        }
    }

    for (size_t i : streamingQueries) {
        const auto& entry = backupEntries[i];
        if (ExistingEntries.contains(entry.DbPath)) {
            if (auto result = Drop(entry.Type, entry.DbPath, settings); !result.IsSuccess()) {
                return result;
            }
        }
    }

    for (size_t i : views) {
        const auto& [fsPath, dbPath, type] = backupEntries[i];
        if (ExistingEntries.contains(dbPath)) {
            if (auto result = Drop(type, dbPath, settings); !result.IsSuccess()) {
                return result;
            }
        }
    }

    for (const auto& [dbPath, i] : replications) {
        if (ExistingEntries.contains(dbPath)) {
            if (auto result = Drop(ESchemeEntryType::Replication, dbPath, settings); !result.IsSuccess()) {
                return result;
            }
        }
    }

    for (size_t i : transfers) {
        const auto& [fsPath, dbPath, type] = backupEntries[i];
        if (ExistingEntries.contains(dbPath)) {
            if (auto result = Drop(type, dbPath, settings); !result.IsSuccess()) {
                return result;
            }
        }
    }

    // the main loop: tables are restored here
    for (const auto& [_, i] : tables) {
        const auto& [fsPath, dbPath, type] = backupEntries[i];
        if (ExistingEntries.contains(dbPath)) {
            if (auto result = Drop(type, dbPath, settings); !result.IsSuccess()) {
                return result;
            }
        }
        if (auto result = RestoreTable(fsPath, dbPath, settings); !result.IsSuccess()) {
            return result;
        }
    }

    for (const auto& [dbPath, i] : replications) {
        const auto& fsPath = backupEntries[i].FsPath;
        if (auto result = RestoreReplication(fsPath, dbRestoreRoot, dbPath.substr(dbRestoreRoot.size()), settings); !result.IsSuccess()) {
            return result;
        }
    }

    for (size_t i : views) {
        const auto& [fsPath, dbPath, type] = backupEntries[i];
        Y_ENSURE(dbPath.StartsWith(dbRestoreRoot), "dbPath must be built by appending a relative path to dbRestoreRoot");
        // views might depend on other views, so we restore them with the help of a dedicated manager
        DelayedRestoreManager.Add(type, fsPath, dbRestoreRoot, dbPath.substr(dbRestoreRoot.size()), settings);
    }

    for (size_t i : transfers) {
        const auto& [fsPath, dbPath, type] = backupEntries[i];
        DelayedRestoreManager.Add(type, fsPath, dbRestoreRoot, dbPath.substr(dbRestoreRoot.size()), settings);
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::DropAndRestore(const TFsPath& fsBackupRoot, const TString& dbRestoreRoot, const TRestoreSettings& settings) {
    TVector<TFsBackupEntry> backupEntries;
    if (auto result = ListBackupEntries(fsBackupRoot, dbRestoreRoot, backupEntries); !result.IsSuccess()) {
        return result;
    }
    LOG_D("List of entries in the backup: " << NJson::WriteJson(ConvertToJson(backupEntries), false));

    for (const auto& [fsPath, dbPath, type] : backupEntries) {
        const auto* existingType = ExistingEntries.FindPtr(dbPath);
        // verify that types are matching
        if (existingType && !TypesAreMatching(*existingType, type)) {
            return Result<TRestoreResult>(fsPath, EStatus::BAD_REQUEST,
                TStringBuilder() << "Type mismatch: " << dbPath.Quote() << " already exists and has " << *existingType << " type."
                    " It cannot be replaced with " << type << " from the backup."
            );
        }

        // verify existence
        if (!existingType && settings.VerifyExistence_) {
            return Result<TRestoreResult>(fsPath, EStatus::BAD_REQUEST,
                TStringBuilder() << "Object is present in the backup but is missing from the database"
            );
        }
    }

    TVector<size_t> directories;
    THashMap<TString, size_t> tables;
    TVector<size_t> views;
    TVector<size_t> streamingQueries;
    TVector<size_t> systemViews;
    THashMap<TString, size_t> replications;
    TVector<size_t> transfers;
    TVector<size_t> externalDataSources;
    THashMap<TString, size_t> externalTables;
    // scheme entries that do not require special handling (i.e. cannot have dependents)
    TVector<size_t> regular;

    for (size_t i = 0; i < backupEntries.size(); ++i) {
        const auto& [fsPath, dbPath, type] = backupEntries[i];
        switch (type) {
            case ESchemeEntryType::Directory:
                directories.emplace_back(i);
                break;
            case ESchemeEntryType::ExternalTable:
                externalTables.emplace(dbPath, i);
                break;
            case ESchemeEntryType::ExternalDataSource:
                externalDataSources.emplace_back(i);
                break;
            case ESchemeEntryType::Table:
                tables.emplace(dbPath, i);
                break;
            case ESchemeEntryType::Replication:
                replications.emplace(dbPath, i);
                break;
            case ESchemeEntryType::Transfer:
                transfers.emplace_back(i);
                break;
            case ESchemeEntryType::StreamingQuery:
                streamingQueries.emplace_back(i);
                break;
            case ESchemeEntryType::View:
                views.emplace_back(i);
                break;
            case ESchemeEntryType::SysView:
                systemViews.emplace_back(i);
                break;
            default:
                regular.emplace_back(i);
                break;
        }
    }

    for (size_t i : directories) {
        const auto& [fsPath, dbPath, type] = backupEntries[i];
        if (auto result = RestoreDir(fsPath, dbPath, settings); !result.IsSuccess()) {
            return result;
        }
    }

    for (size_t i : systemViews) {
        const auto& [fsPath, dbPath, type] = backupEntries[i];
        if (auto result = RestoreSysView(fsPath, dbPath, settings); !result.IsSuccess()) {
            return result;
        }
    }

    if (auto result = DropAndRestoreExternals(backupEntries, externalDataSources, externalTables, dbRestoreRoot, settings);
        !result.IsSuccess()) {
        return result;
    }

    if (auto result = DropAndRestoreTablesAndDependents(backupEntries, tables, streamingQueries, views, replications, transfers, dbRestoreRoot, settings);
        !result.IsSuccess()) {
        return result;
    }

    for (size_t i : regular) {
        const auto& [fsPath, dbPath, type] = backupEntries[i];
        if (ExistingEntries.contains(dbPath)) {
            if (auto result = Drop(type, dbPath, settings); !result.IsSuccess()) {
                return result;
            }
        }
        Y_ENSURE(dbPath.StartsWith(dbRestoreRoot), "dbPath must be built by appending a relative path to dbRestoreRoot");
        if (auto result = Restore(type, fsPath, dbRestoreRoot, dbPath.substr(dbRestoreRoot.size()), settings, false); !result.IsSuccess()) {
            return result;
        }
    }

    for (size_t i : streamingQueries) {
        const auto& [fsPath, dbPath, type] = backupEntries[i];
        TString queryRoot = dbRestoreRoot;

        if (dbPath == dbRestoreRoot) {
            // Standalone replacement names the query itself. Relocate its references relative to the parent directory.
            const auto slash = dbPath.rfind('/');
            queryRoot = dbPath.substr(0, slash == 0 ? 1 : slash);
        }

        DelayedRestoreManager.Add(type, fsPath, queryRoot, dbPath.substr(queryRoot.size()), settings);
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::RestoreQuery(ESchemeEntryType type, const TFsPath& fsPath, const TString& dbRestoreRoot,
    const TString& dbPathRelativeToRestoreRoot, const TRestoreSettings& settings)
{
    LOG_D("Process " << fsPath.GetPath().Quote());

    const TString dbPath = dbRestoreRoot + dbPathRelativeToRestoreRoot;
    const bool streaming = type == ESchemeEntryType::StreamingQuery;
    LOG_I("Restore " << type << " " << fsPath.GetPath().Quote() << " to " << dbPath.Quote());

    if (settings.DryRun_) {
        return CheckExistenceAndType(dbPath, type);
    }

    TString query = ReadFromFile(fsPath, Log.get(), streaming ? NFiles::CreateStreamingQuery() : NFiles::CreateView());

    TString restoreDatabase;
    if (auto result = GetRestoreDatabase(dbRestoreRoot, restoreDatabase); !result.IsSuccess()) {
        return result;
    }

    NYql::TIssues issues;
    const auto rewrite = streaming ? RewriteCreateStreamingQuery : RewriteCreateViewQueryWithDatabase;
    if (!rewrite(query, restoreDatabase, dbRestoreRoot, dbPath, issues)) {
        return Result<TRestoreResult>(fsPath.GetPath(), EStatus::BAD_REQUEST, issues.ToString());
    }

    if (!issues.Empty()) {
        LOG_W(issues.ToString());
    }

    auto result = QueryClient.RetryQuerySync([&](NQuery::TSession session) {
        return session.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
    });

    if (result.IsSuccess()) {
        LOG_D("Created " << dbPath.Quote());
        return RestorePermissions(fsPath, dbPath, settings, ExistingEntries.contains(dbPath), false);
    }

    const auto level = ShouldRetry(result, type) ? ELogPriority::TLOG_INFO : ELogPriority::TLOG_ERR;
    LOG_IMPL(Log, level, "Failed to create " << dbPath.Quote());
    return Result<TRestoreResult>(dbPath, std::move(result));
}

TRestoreResult TRestoreClient::RestoreTopic(
    const TFsPath& fsPath,
    const TString& dbPath,
    const TRestoreSettings& settings)
{
    LOG_D("Process " << fsPath.GetPath().Quote());

    LOG_I("Restore topic " << fsPath.GetPath().Quote() << " to " << dbPath.Quote());

    if (settings.DryRun_) {
        return CheckExistenceAndType(dbPath, ESchemeEntryType::Topic);
    }

    auto request = ReadTopicCreationRequest(fsPath, Log.get());
    auto consumers = ExtractConsumers(request);
    auto result = CreateTopic(TopicClient, dbPath, request);
    if (result.IsSuccess()) {
        LOG_D("Created " << dbPath.Quote());
        ScheduleConsumersRestore(dbPath, std::move(consumers));
        return RestorePermissions(fsPath, dbPath, settings, ExistingEntries.contains(dbPath), false);
    }

    LOG_E("Failed to create " << dbPath.Quote());
    return Result<TRestoreResult>(dbPath, std::move(result));
}

TRestoreResult TRestoreClient::CheckSecretExistence(const TString& secretName, const TLog* log, NQuery::TQueryClient& queryClient) {
    LOG_IMPL(log, ELogPriority::TLOG_DEBUG, "Check existence of the secret " << secretName.Quote());

    const auto tmpUser = CreateGuidAsString();
    TString createAccessQuery;
    TString dropAccessQuery;
    if (IsSchemaSecret(secretName)) {
        createAccessQuery = std::format("GRANT describe schema ON `{}` TO `{}`;", secretName.c_str(), tmpUser.c_str());
        dropAccessQuery = std::format("REVOKE describe schema ON `{}` FROM `{}`;", secretName.c_str(), tmpUser.c_str());
    } else {
        createAccessQuery = std::format("CREATE OBJECT `{}:{}` (TYPE SECRET_ACCESS);", secretName.c_str(), tmpUser.c_str());
        dropAccessQuery = std::format("DROP OBJECT `{}:{}` (TYPE SECRET_ACCESS);", secretName.c_str(), tmpUser.c_str());
    }

    auto result = queryClient.RetryQuerySync([&](NQuery::TSession session) {
        return session.ExecuteQuery(createAccessQuery, NQuery::TTxControl::NoTx()).ExtractValueSync();
    });
    if (!result.IsSuccess()) {
        return Result<TRestoreResult>(EStatus::PRECONDITION_FAILED, TStringBuilder()
            << "Secret " << secretName.Quote() << " does not exist or you do not have access permissions");
    }

    result = queryClient.RetryQuerySync([&](NQuery::TSession session) {
        return session.ExecuteQuery(dropAccessQuery, NQuery::TTxControl::NoTx()).ExtractValueSync();
    });
    if (!result.IsSuccess()) {
        return Result<TRestoreResult>(EStatus::INTERNAL_ERROR, TStringBuilder()
            << "Failed to drop temporary secret access " << secretName << ":" << tmpUser);
    }

    return result;
}

TRestoreResult TRestoreClient::CheckSecretsAndRewriteTheirPathsIfNeeded(TString& query, const TString& dbRestoreRoot,
    const TFsPath& fsPath, const TLog* log, NQuery::TQueryClient& queryClient)
{
    auto secretSettings = GetSecretSettings(query);
    RewriteSecretSettings(secretSettings, GetDatabase(query), dbRestoreRoot);
    for (const auto& secretSetting : secretSettings) {
        if (auto result = CheckSecretExistence(secretSetting.Value, log, queryClient); !result.IsSuccess()) {
            return Result<TRestoreResult>(fsPath.GetPath(), std::move(result));
        }
    }
    NYql::TIssues issues;
    if (!RewriteQuerySecrets(query, secretSettings, issues)) {
        return Result<TRestoreResult>(fsPath.GetPath(), EStatus::BAD_REQUEST, issues.ToString());
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::RestoreReplication(
    const TFsPath& fsPath,
    const TString& dbRestoreRoot,
    const TString& dbPathRelativeToRestoreRoot,
    const TRestoreSettings& settings)
{
    LOG_D("Process " << fsPath.GetPath().Quote());

    const TString dbPath = dbRestoreRoot + dbPathRelativeToRestoreRoot;
    LOG_I("Restore async replication " << fsPath.GetPath().Quote() << " to " << dbPath.Quote());

    if (settings.DryRun_) {
        return CheckExistenceAndType(dbPath, ESchemeEntryType::Replication);
    }

    auto query = ReadAsyncReplicationQuery(fsPath, Log.get());
    if (const auto result = CheckSecretsAndRewriteTheirPathsIfNeeded(query, dbRestoreRoot, fsPath, Log.get(), QueryClient); !result.IsSuccess()) {
        return result;
    }

    TString restoreDatabase;
    if (auto result = GetRestoreDatabase(dbRestoreRoot, restoreDatabase); !result.IsSuccess()) {
        return result;
    }

    NYql::TIssues issues;
    if (!RewriteCreateAsyncReplicationQueryNoSecrets(query, restoreDatabase, dbRestoreRoot, dbPath, issues)) {
        return Result<TRestoreResult>(fsPath.GetPath(), EStatus::BAD_REQUEST, issues.ToString());
    }

    if (!issues.Empty()) {
        LOG_W(issues.ToString());
    }

    auto result = QueryClient.RetryQuerySync([&](NQuery::TSession session) {
        return session.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
    });

    if (result.IsSuccess()) {
        LOG_D("Created " << dbPath.Quote());
        return RestorePermissions(fsPath, dbPath, settings, ExistingEntries.contains(dbPath), false);
    }

    LOG_E("Failed to create " << dbPath.Quote());
    return Result<TRestoreResult>(dbPath, std::move(result));
}

TRestoreResult TRestoreClient::RestoreTransfer(
    const TFsPath& fsPath,
    const TString& dbRestoreRoot,
    const TString& dbPathRelativeToRestoreRoot,
    const TRestoreSettings& settings)
{
    LOG_D("Process " << fsPath.GetPath().Quote());

    const TString dbPath = dbRestoreRoot + dbPathRelativeToRestoreRoot;
    LOG_I("Restore transfer " << fsPath.GetPath().Quote() << " to " << dbPath.Quote());

    if (settings.DryRun_) {
        return CheckExistenceAndType(dbPath, ESchemeEntryType::Transfer);
    }

    auto query = ReadTransferQuery(fsPath, Log.get());
    if (const auto result = CheckSecretsAndRewriteTheirPathsIfNeeded(query, dbRestoreRoot, fsPath,  Log.get(), QueryClient); !result.IsSuccess()) {
        return result;
    }

    TString restoreDatabase;
    if (auto result = GetRestoreDatabase(dbRestoreRoot, restoreDatabase); !result.IsSuccess()) {
        return result;
    }

    NYql::TIssues issues;
    if (!RewriteCreateTransferQueryNoSecrets(query, restoreDatabase, dbRestoreRoot, dbPath, issues)) {
        return Result<TRestoreResult>(fsPath.GetPath(), EStatus::BAD_REQUEST, issues.ToString());
    }

    if (!issues.Empty()) {
        LOG_W(issues.ToString());
    }

    auto result = QueryClient.RetryQuerySync([&](NQuery::TSession session) {
        return session.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
    });

    if (result.IsSuccess()) {
        LOG_D("Created " << dbPath.Quote());
        return RestorePermissions(fsPath, dbPath, settings, ExistingEntries.contains(dbPath), false);
    }

    LOG_E("Failed to create " << dbPath.Quote());
    return Result<TRestoreResult>(dbPath, std::move(result));
}

TRestoreResult TRestoreClient::RestoreRateLimiter(
    const TFsPath& fsPath,
    const TString& coordinationNodePath,
    const TString& rateLimiterPath)
{
    LOG_D("Process " << fsPath.GetPath().Quote());

    const auto request = ReadRateLimiterCreationRequest(fsPath, Log.get());
    auto result = CreateRateLimiter(RateLimiterClient, coordinationNodePath, rateLimiterPath, request);
    if (result.IsSuccess()) {
        LOG_D("Created rate limiter: " << rateLimiterPath.Quote()
            << " dependent on the coordination node: " << coordinationNodePath.Quote()
        );
        return Result<TRestoreResult>();
    }

    LOG_E("Failed to create rate limiter: " << rateLimiterPath.Quote()
        << " dependent on the coordination node: " << coordinationNodePath.Quote()
    );
    return Result<TRestoreResult>(Join("/", coordinationNodePath, rateLimiterPath), std::move(result));
}

TRestoreResult TRestoreClient::RestoreDependentResources(const TFsPath& fsPath, const TString& dbPath) {
    LOG_I("Restore coordination node's resources " << fsPath.GetPath().Quote()
        << " to " << dbPath.Quote()
    );

    TVector<TFsPath> children;
    fsPath.List(children);
    TDeque<TFsPath> pathQueue(children.begin(), children.end());
    while (!pathQueue.empty()) {
        const auto path = pathQueue.front();
        pathQueue.pop_front();

        if (path.IsDirectory()) {
            if (IsFileExists(path.Child(NFiles::CreateRateLimiter().FileName))) {
                auto resourcePath = path.RelativeTo(fsPath);
                const auto& resourcePathSplit = resourcePath.PathSplit();
                TPathSplitUnix canonicalPathSplit;
                canonicalPathSplit.AppendMany(resourcePathSplit.begin(), resourcePathSplit.end());
                const auto result = RestoreRateLimiter(path, dbPath, canonicalPathSplit.Reconstruct());
                if (!result.IsSuccess()) {
                    return result;
                }
            }

            children.clear();
            path.List(children);
            pathQueue.insert(pathQueue.end(), children.begin(), children.end());
        }

    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::RestoreCoordinationNode(
    const TFsPath& fsPath,
    const TString& dbPath,
    const TRestoreSettings& settings)
{
    LOG_D("Process " << fsPath.GetPath().Quote());

    LOG_I("Restore coordination node " << fsPath.GetPath().Quote() << " to " << dbPath.Quote());

    if (settings.DryRun_) {
        return CheckExistenceAndType(dbPath, ESchemeEntryType::CoordinationNode);
    }

    const auto request = ReadCoordinationNodeCreationRequest(fsPath, Log.get());
    auto result = CreateCoordinationNode(CoordinationNodeClient, dbPath, request);
    if (result.IsSuccess()) {
        if (auto result = RestoreDependentResources(fsPath, dbPath); !result.IsSuccess()) {
            LOG_E("Failed to create coordination node's resources " << dbPath.Quote());
            return Result<TRestoreResult>(dbPath, std::move(result));
        }

        LOG_D("Created " << dbPath.Quote());
        return RestorePermissions(fsPath, dbPath, settings, ExistingEntries.contains(dbPath), false);
    }

    LOG_E("Failed to create " << dbPath.Quote());
    return Result<TRestoreResult>(dbPath, std::move(result));
}

TRestoreResult TRestoreClient::RestoreExternalDataSource(
    const TFsPath& fsPath,
    const TString& dbRestoreRoot,
    const TString& dbPath,
    const TRestoreSettings& settings)
{
    LOG_D("Process " << fsPath.GetPath().Quote());

    LOG_I("Restore external data source " << fsPath.GetPath().Quote() << " to " << dbPath.Quote());

    if (settings.DryRun_) {
        return CheckExistenceAndType(dbPath, ESchemeEntryType::ExternalDataSource);
    }

    TString query = ReadExternalDataSourceQuery(fsPath, Log.get());
    if (const auto result = CheckSecretsAndRewriteTheirPathsIfNeeded(query, dbRestoreRoot, fsPath,  Log.get(), QueryClient); !result.IsSuccess()) {
        return result;
    }

    NYql::TIssues issues;
    if (!RewriteCreateExternalDataSourceQueryNoSecrets(query, dbPath, issues)) {
        return Result<TRestoreResult>(fsPath.GetPath(), EStatus::BAD_REQUEST, issues.ToString());
    }

    auto result = QueryClient.RetryQuerySync([&](NQuery::TSession session) {
        return session.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
    });

    if (result.IsSuccess()) {
        LOG_D("Created " << dbPath.Quote());
        return RestorePermissions(fsPath, dbPath, settings, ExistingEntries.contains(dbPath), false);
    }

    LOG_E("Failed to create " << dbPath.Quote());
    return Result<TRestoreResult>(dbPath, std::move(result));
}

TRestoreResult TRestoreClient::RestoreExternalTable(
    const TFsPath& fsPath,
    const TString& dbRestoreRoot,
    const TString& dbPathRelativeToRestoreRoot,
    const TRestoreSettings& settings)
{
    LOG_D("Process " << fsPath.GetPath().Quote());
    const auto dbPath = dbRestoreRoot + dbPathRelativeToRestoreRoot;

    LOG_I("Restore external table " << fsPath.GetPath().Quote() << " to " << dbPath.Quote());

    if (settings.DryRun_) {
        return CheckExistenceAndType(dbPath, ESchemeEntryType::ExternalTable);
    }

    TString query = ReadExternalTableQuery(fsPath, Log.get());

    NYql::TIssues issues;
    if (!RewriteCreateExternalTableQuery(query, dbRestoreRoot, dbPath, issues)) {
        return Result<TRestoreResult>(fsPath.GetPath(), EStatus::BAD_REQUEST, issues.ToString());
    }

    auto result = QueryClient.RetryQuerySync([&](NQuery::TSession session) {
        return session.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
    });

    if (result.IsSuccess()) {
        LOG_D("Created " << dbPath.Quote());
        return RestorePermissions(fsPath, dbPath, settings, ExistingEntries.contains(dbPath), false);
    }

    LOG_E("Failed to create " << dbPath.Quote());
    return Result<TRestoreResult>(dbPath, std::move(result));
}

TRestoreResult TRestoreClient::RestoreSysView(
    const TFsPath& fsPath,
    const TString& dbPath,
    const TRestoreSettings& settings)
{
    LOG_D("Process " << fsPath.GetPath().Quote());

    LOG_I("Restore system view " << fsPath.GetPath().Quote() << " to " << dbPath.Quote());

    auto existenceResult = CheckExistenceAndType(dbPath, ESchemeEntryType::SysView);

    if (!existenceResult.IsSuccess()) {
        if (settings.DryRun_) {
            return existenceResult;
        } else {
            LOG_D("System view " << dbPath.Quote() << " does not exist, skipping");
            return Result<TRestoreResult>();
        }
    }

    auto dumpedProto = ReadSystemViewDescription(fsPath, Log.get());

    Ydb::Table::DescribeSystemViewResult actualProto;
    auto describeStatus = DescribeSystemView(TableClient, dbPath, actualProto);
    if (!describeStatus.IsSuccess()) {
        LOG_E("Failed to describe system view " << dbPath.Quote());
        return Result<TRestoreResult>(dbPath, std::move(describeStatus));
    }

    TRestoreResult compatibilityStatus = CheckSysViewCompatibility(dumpedProto, actualProto);
    if (!compatibilityStatus.IsSuccess()) {
        LOG_E("System view compatibility check failed for " << dbPath.Quote()
                << ": " << compatibilityStatus.GetIssues().ToOneLineString());
        return Result<TRestoreResult>(dbPath, std::move(compatibilityStatus));
    } else {
        LOG_D("System view " << dbPath.Quote() << " is compatible");
    }

    if (settings.DryRun_) {
        return Result<TRestoreResult>();
    } else {
        return RestorePermissions(fsPath, dbPath, settings, true, true);
    }
}

TRestoreResult TRestoreClient::RestoreTable(
        const TFsPath& fsPath,
        const TString& dbPath,
        const TRestoreSettings& settings)
{
    LOG_D("Process " << fsPath.GetPath().Quote());

    auto scheme = ReadTableScheme(fsPath, Log.get());
    auto dumpedDesc = TableDescriptionFromProto(scheme);

    if (dumpedDesc.GetAttributes().contains(DOC_API_TABLE_VERSION_ATTR) && settings.SkipDocumentTables_) {
        LOG_I("Skip document table: " << fsPath.GetPath().Quote());
        return Result<TRestoreResult>();
    }

    if (settings.DryRun_) {
        return CheckSchema(dbPath, dumpedDesc);
    }

    LOG_I("Restore table " << fsPath.GetPath().Quote() << " to " << dbPath.Quote());

    auto withoutIndexesDesc = TableDescriptionWithoutIndexesFromProto(scheme);
    auto createResult = TableClient.RetryOperationSync([&dbPath, &withoutIndexesDesc](TSession session) {
        return session.CreateTable(dbPath, TTableDescription(withoutIndexesDesc),
            TCreateTableSettings().RequestType(DOC_API_REQUEST_TYPE)).GetValueSync();
    });
    if (createResult.IsSuccess()) {
        LOG_D("Created " << dbPath.Quote());
    } else {
        LOG_E("Failed to create " << dbPath.Quote());
        return Result<TRestoreResult>(dbPath, std::move(createResult));
    }

    if (settings.RestoreData_) {
        const ui32 partitionCount = scheme.partition_at_keys().split_points().size() + 1;
        auto result = RestoreData(fsPath, dbPath, settings, withoutIndexesDesc, partitionCount);
        if (!result.IsSuccess()) {
            return result;
        }
    } else {
        LOG_D("Skip restoring data of " << dbPath.Quote());
    }

    if (settings.RestoreIndexes_) {
        auto result = RestoreIndexes(dbPath, dumpedDesc);
        if (!result.IsSuccess()) {
            return result;
        }
    } else if (!scheme.indexes().empty()) {
        LOG_D("Skip restoring indexes of " << dbPath.Quote());
    }

    if (settings.RestoreChangefeeds_) {
        TVector<TFsPath> children;
        fsPath.List(children);
        for (const auto& fsChildPath : children) {
            const bool isChangefeedDir = IsFileExists(fsChildPath.Child(NFiles::Changefeed().FileName));
            if (isChangefeedDir) {
                auto result = RestoreChangefeeds(fsChildPath, dbPath);
                if (!result.IsSuccess()) {
                    return result;
                }
            }
        }
    } else {
        LOG_D("Skip restoring changefeeds of " << dbPath.Quote());
    }

    return RestorePermissions(fsPath, dbPath, settings, ExistingEntries.contains(dbPath), false);
}

TRestoreResult TRestoreClient::CheckExistenceAndType(const TString& dbPath, ESchemeEntryType expectedType) const {
    const auto entry = ExistingEntries.find(dbPath);
    if (entry == ExistingEntries.end()) {
        return Result<TRestoreResult>(dbPath, EStatus::SCHEME_ERROR, "Entry doesn't exist");
    }

    const auto& [path, type] = *entry;

    if (!TypesAreMatching(type, expectedType)) {
        return Result<TRestoreResult>(dbPath, EStatus::SCHEME_ERROR,
            TStringBuilder() << "Expected a " << expectedType << ", but got: " << type
        );
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::CheckSchema(const TString& dbPath, const TTableDescription& desc) {
    LOG_I("Check schema of " << dbPath.Quote());

    TMaybe<TTableDescription> actualDesc;
    auto descResult = DescribeTable(TableClient, dbPath, actualDesc);
    if (!descResult.IsSuccess()) {
        return Result<TRestoreResult>(dbPath, std::move(descResult));
    }

    auto unorderedColumns = [](const std::vector<TColumn>& orderedColumns) {
        THashMap<TString, TColumn> result;
        for (const auto& column : orderedColumns) {
            result.emplace(column.Name, column);
        }
        return result;
    };

    auto unorderedIndexes = [](const std::vector<TIndexDescription>& orderedIndexes) {
        THashMap<TString, TIndexDescription> result;
        for (const auto& index : orderedIndexes) {
            result.emplace(index.GetIndexName(), index);
        }
        return result;
    };

    if (unorderedColumns(desc.GetColumns()) != unorderedColumns(actualDesc->GetColumns())) {
        return Result<TRestoreResult>(dbPath, EStatus::SCHEME_ERROR, TStringBuilder() << "Columns differ"
            << ": dumped# " << JoinSeq(", ", desc.GetColumns())
            << ", actual# " << JoinSeq(", ", actualDesc->GetColumns()));
    }

    if (desc.GetPrimaryKeyColumns() != actualDesc->GetPrimaryKeyColumns()) {
        return Result<TRestoreResult>(dbPath, EStatus::SCHEME_ERROR, TStringBuilder() << "Primary key columns differ"
            << ": dumped# " << JoinSeq(", ", desc.GetPrimaryKeyColumns())
            << ", actual# " << JoinSeq(", ", actualDesc->GetPrimaryKeyColumns()));
    }

    if (unorderedIndexes(desc.GetIndexDescriptions()) != unorderedIndexes(actualDesc->GetIndexDescriptions())) {
        return Result<TRestoreResult>(dbPath, EStatus::SCHEME_ERROR, TStringBuilder() << "Indexes differ"
            << ": dumped# " << JoinSeq(", ", desc.GetIndexDescriptions())
            << ", actual# " << JoinSeq(", ", actualDesc->GetIndexDescriptions()));
    }

    return Result<TRestoreResult>();
}

namespace {

// ImportData is not supported for column-oriented tables; BulkUpsert is the efficient fallback.
TRestoreSettings RestoreSettingsForTable(const TRestoreSettings& settings, const TTableDescription& desc) {
    if (settings.Mode_ != TRestoreSettings::EMode::ImportData || desc.GetStoreType() != EStoreType::Column) {
        return settings;
    }

    auto adjusted = settings;
    adjusted.Mode(TRestoreSettings::EMode::BulkUpsert);
    if (!adjusted.MaxInFlight_) {
        adjusted.MaxInFlight(NSystemInfo::CachedNumberOfCpus());
    }
    return adjusted;
}

} // namespace

THolder<NPrivate::IDataWriter> TRestoreClient::CreateDataWriter(
        const TString& dbPath,
        const TRestoreSettings& settings,
        const TTableDescription& desc,
        ui32 partitionCount,
        const TVector<THolder<NPrivate::IDataAccumulator>>& accumulators)
{
    const auto tableSettings = RestoreSettingsForTable(settings, desc);

    THolder<NPrivate::IDataWriter> writer;
    switch (tableSettings.Mode_) {
        case TRestoreSettings::EMode::Yql:
        case TRestoreSettings::EMode::BulkUpsert: {
            // Need only one accumulator to initialize query string
            writer.Reset(CreateCompatWriter(dbPath, TableClient, QueryClient, accumulators[0].Get(), tableSettings,
                desc.GetStoreType() == EStoreType::Column));
            break;
        }

        case TRestoreSettings::EMode::ImportData: {
            writer.Reset(CreateImportDataWriter(dbPath, desc, partitionCount, ImportClient, TableClient, accumulators, tableSettings, Log));
            break;
        }
    }

    return writer;
}

TRestoreResult TRestoreClient::CreateDataAccumulators(
        TVector<THolder<NPrivate::IDataAccumulator>>& outAccumulators,
        const TString& dbPath,
        const TRestoreSettings& settings,
        const TTableDescription& desc,
        ui32 dataFilesCount)
{
    const auto tableSettings = RestoreSettingsForTable(settings, desc);

    size_t accumulatorsCount = tableSettings.MaxInFlight_;
    if (!accumulatorsCount) {
        accumulatorsCount = Min<size_t>(dataFilesCount, NSystemInfo::CachedNumberOfCpus());
    }

    outAccumulators.resize(accumulatorsCount);

    switch (tableSettings.Mode_) {
        case TRestoreSettings::EMode::Yql:
        case TRestoreSettings::EMode::BulkUpsert:
            for (size_t i = 0; i < accumulatorsCount; ++i) {
                outAccumulators[i].Reset(CreateCompatAccumulator(dbPath, desc, tableSettings));
            }
            break;

        case TRestoreSettings::EMode::ImportData: {
            TMaybe<TTableDescription> actualDesc;
            auto descResult = DescribeTable(TableClient, dbPath, actualDesc);
            if (!descResult.IsSuccess()) {
                return Result<TRestoreResult>(dbPath, std::move(descResult));
            }
            for (size_t i = 0; i < accumulatorsCount; ++i) {
                outAccumulators[i].Reset(CreateImportDataAccumulator(desc, *actualDesc, tableSettings, Log));
            }
            break;
        }
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::RestoreData(
        const TFsPath& fsPath,
        const TString& dbPath,
        const TRestoreSettings& settings,
        const TTableDescription& desc,
        ui32 partitionCount)
{
    // Threads can access memory owned by this vector through pointers during restore operation
    TVector<TFsPath> dataFiles = CollectDataFiles(fsPath);

    const ui32 dataFilesCount = dataFiles.size();
    if (dataFilesCount == 0) {
        return Result<TRestoreResult>();
    }

    if (settings.Mode_ == TRestoreSettings::EMode::ImportData && desc.GetStoreType() == EStoreType::Column) {
        LOG_W("ImportData restore mode is not supported for column-oriented table " << dbPath.Quote()
            << ", falling back to BulkUpsert");
    }

    TVector<THolder<NPrivate::IDataAccumulator>> accumulators;
    if (auto res = CreateDataAccumulators(accumulators, dbPath, settings, desc, dataFilesCount); !res.IsSuccess()) {
        return res;
    }

    THolder<NPrivate::IDataWriter> writer = CreateDataWriter(dbPath, settings, desc, partitionCount, accumulators);

    TVector<TFuture<TRestoreResult>> accumulatorResults(Reserve(accumulators.size()));
    TThreadPool accumulatorWorkers(TThreadPool::TParams().SetBlocking(true));
    accumulatorWorkers.Start(accumulators.size(), accumulators.size());

    const ui32 dataFilesPerAccumulator = dataFilesCount / accumulators.size();
    const ui32 dataFilesPerAccumulatorRemainder = dataFilesCount % accumulators.size();

    for (ui32 i = 0; i < accumulators.size(); ++i) {
        auto* accumulator = accumulators[i].Get();
        auto promise = NewPromise<TRestoreResult>();
        accumulatorResults.emplace_back(promise);

        ui32 idStart = dataFilesPerAccumulator * i + std::min(i, dataFilesPerAccumulatorRemainder);
        ui32 idEnd = dataFilesPerAccumulator * (i + 1) + std::min(i + 1, dataFilesPerAccumulatorRemainder);

        auto func = [&, idStart, idEnd, accumulator, result = std::move(promise)]() mutable {
            try {
                for (size_t id = idStart; id < idEnd; ++id) {
                    const TFsPath& dataFile = dataFiles[id];

                    LOG_D("Read data from " << dataFile.GetPath().Quote());

                    TFileInput input(dataFile, settings.FileBufferSize_);
                    TString line;
                    ui64 lineNo = 0;

                    while (input.ReadLine(line)) {
                        auto l = NPrivate::TLine(std::move(line), dataFile.GetPath(), ++lineNo);

                        for (auto status = accumulator->Check(l); status != NPrivate::IDataAccumulator::OK; status = accumulator->Check(l)) {
                            if (status == NPrivate::IDataAccumulator::ERROR) {
                                return result.SetValue(Result<TRestoreResult>(dbPath, EStatus::GENERIC_ERROR,
                                    TStringBuilder() << "Invalid data: " << l.GetLocation()));
                            }

                            if (!accumulator->Ready(true)) {
                                LOG_E("Error reading data from " << dataFile.GetPath().Quote());
                                return result.SetValue(Result<TRestoreResult>(dbPath, EStatus::INTERNAL_ERROR, "Data is not ready"));
                            }

                            if (!writer->Push(accumulator->GetData(true))) {
                                LOG_E("Error writing data to " << dbPath.Quote() << ", file: " << dataFile.GetPath().Quote());
                                return result.SetValue(Result<TRestoreResult>(dbPath, EStatus::GENERIC_ERROR, "Cannot write data #1"));
                            }
                        }

                        accumulator->Feed(std::move(l));
                        if (accumulator->Ready()) {
                            if (!writer->Push(accumulator->GetData())) {
                                LOG_E("Error writing data to " << dbPath.Quote() << ", file: " << dataFile.GetPath().Quote());
                                return result.SetValue(Result<TRestoreResult>(dbPath, EStatus::GENERIC_ERROR, "Cannot write data #2"));
                            }
                        }
                    }
                }

                while (accumulator->Ready(true)) {
                    if (!writer->Push(accumulator->GetData(true))) {
                        return result.SetValue(Result<TRestoreResult>(dbPath, EStatus::GENERIC_ERROR, "Cannot write data #3"));
                    }
                }

                result.SetValue(Result<TRestoreResult>());
            } catch (...) {
                result.SetException(std::current_exception());
            }
        };

        if (!accumulatorWorkers.AddFunc(std::move(func))) {
            return Result<TRestoreResult>(dbPath, EStatus::GENERIC_ERROR, "Can't start restoring data: queue is full or shutting down");
        }
    }

    accumulatorWorkers.Stop();
    if (auto res = CombineResults(accumulatorResults); !res.IsSuccess()) {
        return res;
    }

    // ensure that all data is restored
    while (true) {
        writer->Wait();

        bool dataFound = false;
        for (auto& acc : accumulators) {
            if (acc->Ready(true)) {
                dataFound = true;
                break;
            }
        }

        if (dataFound) {
            writer = CreateDataWriter(dbPath, settings, desc, partitionCount, accumulators);
            for (auto& acc : accumulators) {
                while (acc->Ready(true)) {
                    if (!writer->Push(acc->GetData(true))) {
                        return Result<TRestoreResult>(dbPath, EStatus::GENERIC_ERROR, "Cannot write data #4");
                    }
                }
            }
        } else {
            break;
        }
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::RestoreIndexes(const TString& dbPath, const TTableDescription& desc) {
    TMaybe<TTableDescription> actualDesc;
    auto descResult = DescribeTable(TableClient, dbPath, actualDesc);
    if (!descResult.IsSuccess()) {
        return Result<TRestoreResult>(dbPath, std::move(descResult));
    }

    for (const auto& index : desc.GetIndexDescriptions()) {
        if (FindPtr(actualDesc->GetIndexDescriptions(), index)) {
            continue;
        }

        LOG_D("Restore index " << TString{index.GetIndexName()}.Quote() << " on " << dbPath.Quote());

        TOperation::TOperationId buildIndexId;
        auto buildIndexStatus = TableClient.RetryOperationSync([&, &outId = buildIndexId](TSession session) {
            auto settings = TAlterTableSettings().AppendAddIndexes(index);
            auto result = session.AlterTableLong(dbPath, settings).GetValueSync();
            if (IsOperationStarted(result.Status())) {
                outId = result.Id();
            }
            return result.Status();
        });

        if (!IsOperationStarted(buildIndexStatus)) {
            LOG_E("Error building index " << TString{index.GetIndexName()}.Quote() << " on " << dbPath.Quote());
            return Result<TRestoreResult>(dbPath, std::move(buildIndexStatus));
        }

        auto waitForIndexBuildStatus = WaitForIndexBuild(OperationClient, buildIndexId);
        if (!waitForIndexBuildStatus.IsSuccess()) {
            LOG_E("Error building index " << TString{index.GetIndexName()}.Quote() << " on " << dbPath.Quote());
            return Result<TRestoreResult>(dbPath, std::move(waitForIndexBuildStatus));
        }

        auto forgetStatus = RetryFunction([&]() {
            return OperationClient.Forget(buildIndexId).GetValueSync();
        });
        if (!forgetStatus.IsSuccess()) {
            LOG_E("Error building index " << TString{index.GetIndexName()}.Quote() << " on " << dbPath.Quote());
            return Result<TRestoreResult>(dbPath, std::move(forgetStatus));
        }
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::RestoreChangefeeds(const TFsPath& fsPath, const TString& dbPath) {
    LOG_D("Process " << fsPath.GetPath().Quote());

    auto changefeedProto = ReadChangefeedDescription(fsPath, Log.get());
    auto topicProto = ReadTopicDescription(fsPath, Log.get());

    auto changefeedDesc = ChangefeedDescriptionFromProto(changefeedProto);
    auto topicDesc = TopicDescriptionFromProto(std::move(topicProto));

    changefeedDesc = changefeedDesc.WithRetentionPeriod(topicDesc.GetRetentionPeriod());

    auto result = TableClient.RetryOperationSync([&changefeedDesc, &dbPath](TSession session) {
        return session.AlterTable(dbPath, TAlterTableSettings().AppendAddChangefeeds(changefeedDesc)).GetValueSync();
    });
    if (result.IsSuccess()) {
        LOG_D("Created " << fsPath.GetPath().Quote());
    } else {
        LOG_E("Failed to create " << fsPath.GetPath().Quote());
        return Result<TRestoreResult>(fsPath.GetPath(), std::move(result));
    }

    const auto topicPath = Join("/", dbPath, fsPath.GetName());
    ScheduleConsumersRestore(topicPath, topicDesc.GetConsumers());
    return Result<TRestoreResult>();
}

void TRestoreClient::ScheduleConsumersRestore(const TString& topicPath, std::vector<TConsumer> consumers) {
    if (consumers.empty()) {
        return;
    }
    PendingConsumersRestores.emplace_back(TPendingConsumersRestore{
        .TopicPath = topicPath,
        .Consumers = std::move(consumers),
    });
}

TRestoreResult TRestoreClient::RestorePendingConsumers() {
    auto pending = std::exchange(PendingConsumersRestores, {});
    for (const auto& entry : pending) {
        if (auto result = RestoreConsumers(entry.TopicPath, entry.Consumers); !result.IsSuccess()) {
            return result;
        }
    }
    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::RestoreConsumers(const TString& topicPath, const std::vector<TConsumer>& consumers) {
    for (const auto& consumer : consumers) {
        const auto& dlp = consumer.GetDeadLetterPolicy();
        TAlterTopicSettings settings;
        auto& addConsumer = settings.BeginAddConsumer(consumer.GetConsumerType());
        addConsumer.ConsumerName(consumer.GetConsumerName())
            .Important(consumer.GetImportant())
            .AvailabilityPeriod(consumer.GetAvailabilityPeriod())
            .Attributes(consumer.GetAttributes())
            .KeepMessagesOrder(consumer.GetKeepMessagesOrder())
            .DefaultProcessingTimeout(consumer.GetDefaultProcessingTimeout())
            .ReceiveMessageDelay(consumer.GetReceiveMessageDelay())
            .ReceiveMessageWaitTime(consumer.GetReceiveMessageWaitTime())
            .ReadFrom(consumer.GetReadFrom());

        for (const auto& codec : consumer.GetSupportedCodecs()) {
            addConsumer.AppendSupportedCodecs(codec);
        }

        auto result = [&]() {
            if (!dlp.GetEnabled()) {
                return TopicClient.AlterTopic(
                    topicPath,
                    addConsumer.EndAddConsumer()
                ).ExtractValueSync();
            }

            auto deadLetterPolicy = addConsumer
                .BeginDeadLetterPolicy()
                    .Enabled(dlp.GetEnabled());

            switch (dlp.GetAction()) {
                case EDeadLetterAction::Move:
                    deadLetterPolicy
                        .BeginCondition()
                            .MaxProcessingAttempts(dlp.GetCondition().GetMaxProcessingAttempts())
                        .EndCondition()
                        .MoveAction(dlp.GetDeadLetterQueue());
                    return TopicClient.AlterTopic(
                        topicPath,
                        deadLetterPolicy.EndDeadLetterPolicy().EndAddConsumer()
                    ).ExtractValueSync();

                case EDeadLetterAction::Delete:
                    deadLetterPolicy
                        .BeginCondition()
                            .MaxProcessingAttempts(dlp.GetCondition().GetMaxProcessingAttempts())
                        .EndCondition()
                        .DeleteAction();
                    return TopicClient.AlterTopic(
                        topicPath,
                        deadLetterPolicy.EndDeadLetterPolicy().EndAddConsumer()
                    ).ExtractValueSync();

                case EDeadLetterAction::Unspecified:
                    return TopicClient.AlterTopic(
                        topicPath,
                        addConsumer.EndAddConsumer()
                    ).ExtractValueSync();
            }
        }();
        if (result.IsSuccess()) {
            LOG_D("Created consumer " << TString{consumer.GetConsumerName()}.Quote() << " for " << topicPath.Quote());
        } else {
            LOG_E("Failed to create " << TString{consumer.GetConsumerName()}.Quote() << " for " << topicPath.Quote());
            return Result<TRestoreResult>(topicPath, std::move(result));
        }
    }

    return Result<TRestoreResult>();
}

TRestoreResult TRestoreClient::RestorePermissionsImpl(
    TSchemeClient& client,
    const TFsPath& fsPath,
    const TString& dbPath)
{
    if (!fsPath.Child(NFiles::Permissions().FileName).Exists()) {
        return Result<TRestoreResult>();
    }

    LOG_D("Restore ACL " << fsPath.GetPath().Quote() << " to " << dbPath.Quote());

    auto permissions = ReadPermissions(fsPath, Log.get());
    permissions.set_clear_permissions(true);
    auto result = ModifyPermissions(client, dbPath, TModifyPermissionsSettings(permissions));

    if (result.GetStatus() == EStatus::UNAUTHORIZED) {
        LOG_W("Not enough rights to restore permissions on " << dbPath.Quote() << ", skipping");
        return Result<TRestoreResult>();
    }

    return result;
}

TRestoreResult TRestoreClient::RestorePermissions(
        const TFsPath& fsPath,
        const TString& dbPath,
        const TRestoreSettings& settings,
        bool isAlreadyExisting,
        bool isSystemObject)
{
    if (isSystemObject) {
        if (!isAlreadyExisting || !settings.ReplaceSysACL_) {
            return Result<TRestoreResult>();
        }
    } else {
        if (isAlreadyExisting || !settings.RestoreACL_) {
            return Result<TRestoreResult>();
        }
    }

    return RestorePermissionsImpl(SchemeClient, fsPath, dbPath);
}

TRestoreResult TRestoreClient::RestoreDir(
        const TFsPath& fsPath,
        const TString& dbPath,
        const TRestoreSettings& settings)
{
    LOG_D("Process " << fsPath.GetPath().Quote());

    LOG_I("Restore directory " << fsPath.GetPath().Quote() << " to " << dbPath.Quote());

    if (settings.DryRun_) {
        return CheckExistenceAndType(dbPath, ESchemeEntryType::Directory);
    }

    TPathSplitUnix dbPathSplit(dbPath);
    if (IsInternalName(dbPathSplit.back())) {
        if (auto result = CheckExistenceAndType(dbPath, ESchemeEntryType::Directory); !result.IsSuccess()) {
            LOG_D("System dir " << dbPath.Quote() << " does not exist, skipping");
            return Result<TRestoreResult>();
        }

        return RestorePermissions(fsPath, dbPath, settings, true, true);
    } else {
        bool isAlreadyExisting = ExistingEntries.contains(dbPath);
        if (!isAlreadyExisting) {
            if (auto result = MakeDirectory(SchemeClient, dbPath); !result.IsSuccess()) {
                return result;
            }
        }

        return RestorePermissions(fsPath, dbPath, settings, isAlreadyExisting, false);
    }
}

} // NYdb::NDump

Y_DECLARE_OUT_SPEC(, NYdb::NDump::NPrivate::TLocation, o, x) {
    return x.Out(o);
}
