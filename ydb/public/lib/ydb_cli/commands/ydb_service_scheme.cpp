#include "ydb_service_scheme.h"

#include <ydb/public/lib/json_value/ydb_json_value.h>
#include <ydb/public/lib/ydb_cli/common/scheme_path_completer.h>
#include <ydb/public/lib/ydb_cli/common/describe.h>
#include <ydb/public/lib/ydb_cli/common/normalize_path.h>
#include <ydb/public/lib/ydb_cli/common/pretty_table.h>
#include <ydb/public/lib/ydb_cli/common/recursive_list.h>
#include <ydb/public/lib/ydb_cli/common/scheme_printers.h>
#include <ydb/public/lib/ydb_cli/common/colors.h>
#include <ydb/public/lib/ydb_cli/dump/util/util.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <google/protobuf/port_def.inc>

#include <util/generic/algorithm.h>
#include <util/stream/format.h>
#include <util/string/builder.h>
#include <util/string/join.h>

namespace NYdb {
namespace NConsoleClient {

namespace {

bool IsDirectory(NScheme::ESchemeEntryType type) {
    return type == NScheme::ESchemeEntryType::Directory || type == NScheme::ESchemeEntryType::SubDomain;
}

bool IsWithinPath(TStringBuf parent, TStringBuf path) {
    return parent == path || (path.StartsWith(parent) && path[parent.size()] == '/');
}

TStringBuf BaseName(TStringBuf path) {
    return path.RNextTok('/');
}

TString ParentPath(TStringBuf path) {
    const auto slash = path.rfind('/');
    return slash == TStringBuf::npos ? TString(".") : TString(path.substr(0, slash == 0 ? 1 : slash));
}

TString NormalizeSchemePath(const TString& path) {
    auto result = NormalizePath(path);
    if (result.StartsWith("./")) {
        result.erase(0, 2);
    }
    return result;
}

// A relative -d is resolved under the domain, not under '/'. The first
// component of an absolute argument is that domain. Keep RPC paths as given.
TString DatabaseRoot(const TString& database, const TString& path) {
    if (database.StartsWith('/')) {
        return NormalizePath(database);
    }
    if (!path.StartsWith('/')) {
        return ".";
    }
    return NormalizePath(Join('/', path.substr(0, path.find('/', 1)), database));
}

TString ComparablePath(const TString& path, const TString& database) {
    return path.StartsWith('/') ? path : NormalizePath(Join('/', database, path));
}

void AdjustCopyPath(TString& path, const TClientCommand::TConfig& config) {
    if (path.empty()) {
        throw TMisuseException() << "Source and destination paths must not be empty";
    }
    if (NDump::HasParentPathComponent(path)) {
        throw TMisuseException() << "Parent navigation (..) is not supported in a copy path";
    }
    AdjustPath(path, config);
    path = NormalizeSchemePath(path);
    if (path.empty()) {
        throw TMisuseException() << "Cannot copy from or to the cluster root";
    }
}

void CheckDatabaseBoundary(NScheme::TSchemeClient& client, const TString& path, const TString& database,
                           const NScheme::TDescribePathSettings& settings) {
    if (path.StartsWith('/') && !IsWithinPath(database, path)) {
        throw TMisuseException() << "Path must be within the connected database: " << path;
    }
    if (path == database) {
        return;
    }
    // A nested database can be a lexical descendant of the connected database.
    // Do not cross its boundary even if DescribePath is allowed there.
    for (auto parent = ParentPath(path); parent != "." && parent != "/" && parent != database;
         parent = ParentPath(parent))
    {
        const auto result = client.DescribePath(parent, settings).ExtractValueSync();
        NStatusHelpers::ThrowOnErrorOrPrintIssues(result);
        if (result.GetEntry().Type == NScheme::ESchemeEntryType::SubDomain) {
            throw TMisuseException() << "Path must be within the connected database: " << path;
        }
    }
}

TString UnsupportedCopyMessage(const TString& path, NScheme::ESchemeEntryType type) {
    return TStringBuilder() << "Cannot copy '" << path << "': copying objects of type " << type << " is not supported yet.";
}

struct TDirectoryCopyPlan {
    TVector<TString> Directories;
    TVector<TString> Tables;
    bool SkippedEntries = false;
};

TDirectoryCopyPlan BuildCopyPlan(NScheme::TSchemeClient& client, const TString& source,
                                 const NScheme::TListDirectorySettings& settings, bool bestEffort) {
    using NScheme::ESchemeEntryType;

    TDirectoryCopyPlan plan;
    plan.Directories.push_back(source);
    // The directory list doubles as a queue, so parents always precede their children.
    for (size_t i = 0; i < plan.Directories.size(); ++i) {
        const auto directory = plan.Directories[i];
        const auto listing = client.ListDirectory(directory, settings).ExtractValueSync();
        NStatusHelpers::ThrowOnErrorOrPrintIssues(listing);
        if (listing.GetEntry().Type != ESchemeEntryType::Directory) {
            throw TMisuseException() << "Source is no longer a directory: " << directory;
        }
        for (const auto& child : listing.GetChildren()) {
            auto path = Join('/', directory, child.Name);
            if (child.Type == ESchemeEntryType::Directory) {
                plan.Directories.push_back(std::move(path));
            } else if (child.Type == ESchemeEntryType::Table) {
                plan.Tables.push_back(std::move(path));
            } else if (!bestEffort) {
                throw TMisuseException() << UnsupportedCopyMessage(path, child.Type) << Endl
                    << "Use --best-effort to copy only supported objects.";
            } else {
                Cerr << "Skipped: " << path << " (" << child.Type << " is not supported)" << Endl;
                plan.SkippedEntries = true;
            }
        }
    }
    return plan;
}

} // anonymous namespace

TCommandScheme::TCommandScheme()
    : TClientCommandTree("scheme", {}, "Scheme service operations")
{
    AddCommand(std::make_unique<TCommandMakeDirectory>());
    AddCommand(std::make_unique<TCommandRemoveSchemeObject>(/* directoryOnly */ true));
    AddCommand(std::make_unique<TCommandRemoveSchemeObject>(/* directoryOnly */ false));
    AddCommand(std::make_unique<TCommandCopySchemeObject>());
    AddCommand(std::make_unique<TCommandDescribe>());
    AddCommand(std::make_unique<TCommandList>());
    AddCommand(std::make_unique<TCommandPermissions>());
}

TCommandMakeDirectory::TCommandMakeDirectory()
    : TYdbOperationCommand("mkdir", std::initializer_list<TString>(), "Make directory")
{}

void TCommandMakeDirectory::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);

    config.SetFreeArgsNum(1);
    SetFreeArgTitle(0, "<path>", "Path to create");
    SetSchemePathCompletionForDir(config.Opts->GetOpts().GetFreeArgSpec(0));
}

void TCommandMakeDirectory::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    ParsePath(config, 0);
}

int TCommandMakeDirectory::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    NScheme::TSchemeClient client(driver);
    NStatusHelpers::ThrowOnErrorOrPrintIssues(
        client.MakeDirectory(
            Path,
            FillSettings(NScheme::TMakeDirectorySettings())
        ).GetValueSync()
    );
    return EXIT_SUCCESS;
}

TCommandRemoveSchemeObject::TCommandRemoveSchemeObject(bool directoryOnly)
    : TYdbOperationCommand(directoryOnly ? "rmdir" : "rm", {},
        directoryOnly ? "Remove directory" : "Remove a scheme object. Prompt once by default")
    , DirectoryOnly(directoryOnly)
{}

void TCommandRemoveSchemeObject::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);
    config.Opts->AddLongOption('r', "recursive",
        "Remove a directory tree or a backup collection with all its snapshots. Prompt once by default")
        .StoreTrue(&Recursive);
    config.Opts->AddLongOption('f', "force", "Never prompt")
        .NoArgument().StoreValue(&Prompt, ERecursiveRemovePrompt::Never);
    config.Opts->AddCharOption('i', "Prompt before every removal")
        .NoArgument().StoreValue(&Prompt, ERecursiveRemovePrompt::Always);
    config.Opts->AddCharOption('I', "Prompt once")
        .NoArgument().StoreValue(&Prompt, ERecursiveRemovePrompt::Once);
    config.Opts->AddLongOption("in-flight", "Maximum number of objects removed at the same time in recursive mode. Objects are removed one by one with -i")
        .CompletionArgHelp("number of concurrent removals")
        .DefaultValue(InFlight).StoreResult(&InFlight);

    config.SetFreeArgsNum(1);
    SetFreeArgTitle(0, "<path>", "Path to remove");
    SetSchemePathCompletionForAll(config.Opts->GetOpts().GetFreeArgSpec(0));
}

void TCommandRemoveSchemeObject::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    ParsePath(config, 0);
    Path = NormalizeSchemePath(Path);
    if (Path.empty()) {
        throw TMisuseException() << "Cannot remove the cluster root";
    }
    if (!DirectoryOnly) {
        if (Path == "." || Path == DatabaseRoot(config.Database, Path)) {
            throw TMisuseException() << "Cannot remove a database with scheme rm";
        }
        if (NDump::HasParentPathComponent(Path)) {
            throw TMisuseException() << "Parent navigation (..) is not supported in a removal path";
        }
    }
    if (InFlight == 0) {
        throw TMisuseException() << "--in-flight must be greater than 0";
    }
}

int TCommandRemoveSchemeObject::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    NScheme::TSchemeClient schemeClient(driver);
    if (!DirectoryOnly) {
        CheckDatabaseBoundary(schemeClient, Path, DatabaseRoot(config.Database, Path), FillSettings(NScheme::TDescribePathSettings()));
    }
    const auto defaultPrompt = Recursive || !DirectoryOnly ? ERecursiveRemovePrompt::Once : ERecursiveRemovePrompt::Never;
    const auto settings = FillSettings(TRemoveDirectoryRecursiveSettings())
        .SkipMode(ERecursiveListSkipMode::System)
        .Prompt(Prompt.GetOrElse(defaultPrompt))
        .Threads(InFlight)
        .RejectSubdomains(!DirectoryOnly)
        .CreateProgressBar(Recursive);

    if (Recursive) {
        NStatusHelpers::ThrowOnErrorOrPrintIssues(DirectoryOnly
            ? RemoveDirectoryRecursive(driver, Path, settings)
            : RemovePathRecursive(driver, Path, settings));
        return EXIT_SUCCESS;
    }

    if (DirectoryOnly) {
        if (NConsoleClient::Prompt(settings.Prompt_, Path, NScheme::ESchemeEntryType::Directory)) {
            NStatusHelpers::ThrowOnErrorOrPrintIssues(
                schemeClient.RemoveDirectory(Path, NScheme::TRemoveDirectorySettings(settings)).GetValueSync());
        }
    } else {
        const auto result = schemeClient.DescribePath(Path, FillSettings(NScheme::TDescribePathSettings())).ExtractValueSync();
        NStatusHelpers::ThrowOnErrorOrPrintIssues(result);
        auto entry = result.GetEntry();
        if (entry.Type == NScheme::ESchemeEntryType::Directory) {
            throw TMisuseException() << "Use scheme rm --recursive to remove a directory tree or scheme rmdir to remove an empty directory";
        }
        if (entry.Type == NScheme::ESchemeEntryType::BackupCollection) {
            throw TMisuseException() << "Use scheme rm --recursive to remove backup collection '" << Path << "' and all its snapshots";
        }
        entry.Name = Path;
        NStatusHelpers::ThrowOnErrorOrPrintIssues(RemoveSchemeObject(driver, entry, settings));
    }

    return EXIT_SUCCESS;
}

TCommandCopySchemeObject::TCommandCopySchemeObject()
    : TYdbOperationCommand("cp", {"copy"}, "Copy a row table or directory tree")
{}

void TCommandCopySchemeObject::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);
    config.Opts->AddLongOption('r', "recursive", "Copy a directory tree of row tables. The command checks the tree before writing, but the copy is not atomic")
        .StoreTrue(&Recursive);
    config.Opts->AddLongOption("best-effort", "Skip unsupported entries. Still stop on any copy error. An incomplete copy returns a nonzero exit code")
        .StoreTrue(&BestEffort);
    config.SetFreeArgsNum(2);
    SetFreeArgTitle(0, "<source>", "Scheme path to copy");
    SetFreeArgTitle(1, "<destination>", "New scheme path or an existing destination directory");
    SetSchemePathCompletionForTables(config.Opts->GetOpts().GetFreeArgSpec(0));
    SetSchemePathCompletionForDir(config.Opts->GetOpts().GetFreeArgSpec(1));
}

void TCommandCopySchemeObject::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    Source = config.ParseResult->GetFreeArgs()[0];
    Destination = config.ParseResult->GetFreeArgs()[1];
    AdjustCopyPath(Source, config);
    AdjustCopyPath(Destination, config);
}

void TCommandCopySchemeObject::ResolveDestination(NScheme::TSchemeClient& schemeClient, const TString& database) {
    const auto describeSettings = FillSettings(NScheme::TDescribePathSettings());
    const auto destination = schemeClient.DescribePath(Destination, describeSettings).ExtractValueSync();
    if (destination.IsSuccess() && IsDirectory(destination.GetEntry().Type)) {
        Destination = Join('/', Destination, BaseName(Source));
    } else if (destination.GetStatus() != EStatus::SCHEME_ERROR) {
        NStatusHelpers::ThrowOnErrorOrPrintIssues(destination);
        throw TMisuseException() << "Destination already exists: " << Destination;
    }
    if (IsWithinPath(ComparablePath(Source, database), ComparablePath(Destination, database))) {
        throw TMisuseException() << "Cannot copy a path onto itself or into its own subtree";
    }
    CheckDatabaseBoundary(schemeClient, Destination, database, describeSettings);

    // DescribePath reports SCHEME_ERROR both for missing paths and for other scheme errors.
    // Verify the parent and check for name conflicts, including copies into an existing directory.
    const auto parent = ParentPath(Destination);
    const auto listing = schemeClient.ListDirectory(parent, FillSettings(NScheme::TListDirectorySettings())).ExtractValueSync();
    NStatusHelpers::ThrowOnErrorOrPrintIssues(listing);
    if (!IsDirectory(listing.GetEntry().Type)) {
        throw TMisuseException() << "Destination parent is not a directory: " << parent;
    }
    const auto destinationName = BaseName(Destination);
    for (const auto& entry : listing.GetChildren()) {
        if (TStringBuf(entry.Name) == destinationName) {
            throw TMisuseException() << "Destination already exists: " << Destination;
        }
    }
}

int TCommandCopySchemeObject::Run(TConfig& config) {
    using NScheme::ESchemeEntryType;

    auto driver = CreateDriver(config);
    NScheme::TSchemeClient schemeClient(driver);
    const auto describeSettings = FillSettings(NScheme::TDescribePathSettings());
    const auto database = DatabaseRoot(config.Database, Source.StartsWith('/') ? Source : Destination);
    CheckDatabaseBoundary(schemeClient, Source, database, describeSettings);
    const auto source = schemeClient.DescribePath(Source, describeSettings).ExtractValueSync();
    NStatusHelpers::ThrowOnErrorOrPrintIssues(source);

    const auto sourceType = source.GetEntry().Type;
    if (sourceType != ESchemeEntryType::Table && sourceType != ESchemeEntryType::Directory) {
        throw TMisuseException() << UnsupportedCopyMessage(Source, sourceType);
    }
    if (sourceType == ESchemeEntryType::Directory && !Recursive) {
        throw TMisuseException() << "Use --recursive to copy a directory";
    }

    ResolveDestination(schemeClient, database);

    NTable::TTableClient tableClient(driver);
    const auto copySettings = FillSettings(NTable::TCopyTablesSettings());
    const auto sessionSettings = FillSettings(NTable::TCreateSessionSettings());
    const auto copyTable = [&](const TString& src, const TString& dst) -> TStatus {
        auto session = tableClient.GetSession(sessionSettings).ExtractValueSync();
        if (!session.IsSuccess()) {
            return session;
        }
        // Unlike CopyTable, CopyTables fails atomically if another client created the destination.
        return session.GetSession().CopyTables({NTable::TCopyItem(src, dst)}, copySettings).ExtractValueSync();
    };

    if (sourceType == ESchemeEntryType::Table) {
        NStatusHelpers::ThrowOnErrorOrPrintIssues(copyTable(Source, Destination));
        Cout << "Copied: " << Source << " -> " << Destination << Endl;
        return EXIT_SUCCESS;
    }

    const auto listSettings = FillSettings(NScheme::TListDirectorySettings());
    const auto plan = BuildCopyPlan(schemeClient, Source, listSettings, BestEffort);
    const auto destinationPath = [&](const TString& src) {
        return Destination + src.substr(Source.size());
    };
    const auto mkdirSettings = FillSettings(NScheme::TMakeDirectorySettings());
    for (const auto& directory : plan.Directories) {
        const auto dst = destinationPath(directory);
        const auto mkdir = schemeClient.MakeDirectory(dst, mkdirSettings).ExtractValueSync();
        // MakeDirectory maps AlreadyExists to SUCCESS with an error issue. An empty
        // directory created by another client would pass the listing check below.
        if (mkdir.IsSuccess() && AnyOf(mkdir.GetIssues(), [](const auto& issue) {
            return issue.GetSeverity() <= NIssue::ESeverity::Error;
        })) {
            throw yexception() << "Cannot confirm creation of a new directory: " << dst << Endl << mkdir.GetIssues().ToString();
        }
        NStatusHelpers::ThrowOnErrorOrPrintIssues(mkdir);
        const auto created = schemeClient.ListDirectory(dst, listSettings).ExtractValueSync();
        NStatusHelpers::ThrowOnErrorOrPrintIssues(created);
        if (created.GetEntry().Type != ESchemeEntryType::Directory || !created.GetChildren().empty()) {
            throw TMisuseException() << "Destination is no longer an empty directory: " << dst;
        }
        Cout << "Created directory: " << dst << Endl;
    }

    for (const auto& src : plan.Tables) {
        const auto dst = destinationPath(src);
        const auto status = copyTable(src, dst);
        if (!status.IsSuccess()) {
            Cerr << "Failed: " << src << " -> " << dst << " (" << status.GetStatus() << "): "
                 << status.GetIssues().ToString() << Endl;
            return EXIT_FAILURE;
        }
        NStatusHelpers::ThrowOnErrorOrPrintIssues(status);
        Cout << "Copied: " << src << " -> " << dst << Endl;
    }
    return plan.SkippedEntries ? EXIT_FAILURE : EXIT_SUCCESS;
}

TCommandDescribe::TCommandDescribe()
    : TYdbOperationCommand("describe", std::initializer_list<TString>(), "Show information about object at given object")
{
    ExperimentalNote = "Describing asynchronous replications and transfers uses a draft YDB API. The output for these objects may change.";
    OutputStream = &Cout;
}

void TCommandDescribe::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);
    // Common options
    config.Opts->AddLongOption("permissions", "Show owner and permissions").StoreTrue(&ShowPermissions);

    // Table options
    config.Opts->AddLongOption("partition-boundaries", "[Table] Show partition key boundaries").StoreTrue(&ShowKeyShardBoundaries)
        .AddLongName("shard-boundaries");
    config.Opts->AddLongOption("stats", "[Table|Topic|Replication] Show table/topic/replication statistics").StoreTrue(&ShowStats);
    config.Opts->AddLongOption("partition-stats", "[Table|Topic|Consumer] Show partition statistics").StoreTrue(&ShowPartitionStats);

    AddDeprecatedJsonOption(config, "(Deprecated, will be removed soon. Use --format option instead) [Table] Output in json format");
    AddOutputFormats(config, { EDataFormat::Pretty, EDataFormat::ProtoJsonBase64 });
    config.Opts->MutuallyExclusive("json", "format");

    config.SetFreeArgsNum(1);
    SetFreeArgTitle(0, "<path>", "Path to an object to describe. If object is topic consumer, it must be specified as <topic_path>/<consumer_name>");
    SetSchemePathCompletionForAll(config.Opts->GetOpts().GetFreeArgSpec(0));
}

void TCommandDescribe::Parse(TConfig& config) {
    TClientCommand::Parse(config);
    Database = config.Database;
    ParseOutputFormats();
}

void TCommandDescribe::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    ParsePath(config, 0);
}

int TCommandDescribe::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    TDescribeOptions options;
    options.ShowPermissions = ShowPermissions;
    options.ShowKeyShardBoundaries = ShowKeyShardBoundaries;
    options.ShowStats = ShowStats;
    options.ShowPartitionStats = ShowPartitionStats;
    options.Database = Database;

    TDescribeLogic describeLogic(driver, *OutputStream);
    return describeLogic.Describe(Path, options, OutputFormat);
}

TCommandList::TCommandList()
    : TYdbOperationCommand("ls", std::initializer_list<TString>(), "Show information about objects inside given directory")
{}

void TCommandList::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);

    config.Opts->AddCharOption('l', "List objects with detailed information")
        .StoreTrue(&AdvancedMode);
    config.Opts->AddCharOption('R', "List subdirectories recursively")
        .StoreTrue(&Recursive);
    config.Opts->AddCharOption('1', "List one object per line")
        .StoreTrue(&FromNewLine);
    config.Opts->AddCharOption('m', "Multithread recursive request")
        .StoreTrue(&Multithread);
    AddOutputFormats(config, { EDataFormat::Pretty, EDataFormat::Json });
    config.SetFreeArgsMax(1);
    SetFreeArgTitle(0, "<path>", "Path to list");
    SetSchemePathCompletionForAll(config.Opts->GetOpts().GetFreeArgSpec(0));
}

void TCommandList::Parse(TConfig& config) {
    TClientCommand::Parse(config);
    if (AdvancedMode && FromNewLine) {
        // TODO: add "consider using --format shell"
        throw TMisuseException() << "Options -1 and -l are incompatible";
    }
}

void TCommandList::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    ParsePath(config, 0, true);
}

int TCommandList::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    ISchemePrinter::TSettings settings = {
        Path,
        Recursive,
        Multithread,
        FromNewLine,
        FillSettings(NScheme::TListDirectorySettings()),
        FillSettings(NTable::TDescribeTableSettings().WithTableStatistics(true))
    };
    std::unique_ptr<ISchemePrinter> printer;

    switch (OutputFormat) {
    case EDataFormat::Default:
    case EDataFormat::Pretty:
        if (AdvancedMode) {
            printer = std::make_unique<TTableSchemePrinter>(driver, std::move(settings));
        } else {
            printer = std::make_unique<TDefaultSchemePrinter>(driver, std::move(settings));
        }
        break;
    case EDataFormat::Json:
    {
        printer = std::make_unique<TJsonSchemePrinter>(driver, std::move(settings), AdvancedMode);
        break;
    }
    default:
        throw TMisuseException() << "This command doesn't support " << OutputFormat << " output format";
    }
    printer->Print();
    return EXIT_SUCCESS;
}

TCommandPermissions::TCommandPermissions()
    : TClientCommandTree("permissions", {}, "Modify permissions")
{
    AddCommand(std::make_unique<TCommandPermissionGrant>());
    AddCommand(std::make_unique<TCommandPermissionRevoke>());
    AddCommand(std::make_unique<TCommandPermissionSet>());
    AddCommand(std::make_unique<TCommandChangeOwner>());
    AddCommand(std::make_unique<TCommandPermissionClear>());
    AddCommand(std::make_unique<TCommandPermissionSetInheritance>());
    AddCommand(std::make_unique<TCommandPermissionClearInheritance>());
    AddCommand(std::make_unique<TCommandPermissionList>());
}

TCommandPermissionGrant::TCommandPermissionGrant()
    : TYdbOperationCommand("grant", { "add" }, "Grant permission")
{}

void TCommandPermissionGrant::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);

    config.SetFreeArgsNum(2);
    SetFreeArgTitle(0, "<path>", "Path to grant permissions to");
    SetSchemePathCompletionForAll(config.Opts->GetOpts().GetFreeArgSpec(0));
    SetFreeArgTitle(1, "<subject>", "Subject to grant permissions");

    config.Opts->AddLongOption('p', "permission", "[At least one] Permission(s) to grant")
        .DocLink("ydb.tech/docs/en/yql/reference/syntax/grant")
        .RequiredArgument("NAME").AppendTo(&PermissionsToGrant);
}

void TCommandPermissionGrant::Parse(TConfig& config) {
    TClientCommand::Parse(config);
    Subject = config.ParseResult->GetFreeArgs()[1];
    if (Subject.empty()) {
        throw TMisuseException() << "Missing required argument <subject>";
    }
    if (!PermissionsToGrant.size()) {
        throw TMisuseException() << "At least one permission to grant should be provided";
    }
}

void TCommandPermissionGrant::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    ParsePath(config, 0);
}

int TCommandPermissionGrant::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    NScheme::TSchemeClient client(driver);
    NStatusHelpers::ThrowOnErrorOrPrintIssues(
        client.ModifyPermissions(
            Path,
            FillSettings(
                NScheme::TModifyPermissionsSettings()
                .AddGrantPermissions({ Subject, PermissionsToGrant })
            )
        ).GetValueSync()
    );
    return EXIT_SUCCESS;
}

TCommandPermissionRevoke::TCommandPermissionRevoke()
    : TYdbOperationCommand("revoke", { "remove" }, "Revoke permission")
{}

void TCommandPermissionRevoke::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);

    config.SetFreeArgsNum(2);
    SetFreeArgTitle(0, "<path>", "Path to revoke permissions to");
    SetSchemePathCompletionForAll(config.Opts->GetOpts().GetFreeArgSpec(0));
    SetFreeArgTitle(1, "<subject>", "Subject to revoke permissions");

    config.Opts->AddLongOption('p', "permission", "[At least one] Permission(s) to revoke")
        .DocLink("ydb.tech/docs/en/yql/reference/syntax/revoke")
        .RequiredArgument("NAME").AppendTo(&PermissionsToRevoke);
}

void TCommandPermissionRevoke::Parse(TConfig& config) {
    TClientCommand::Parse(config);
    Subject = config.ParseResult->GetFreeArgs()[1];
    if (Subject.empty()) {
        throw TMisuseException() << "Missing required argument <subject>";
    }
    if (!PermissionsToRevoke.size()) {
        throw TMisuseException() << "At least one permission to revoke should be provided";
    }
}

void TCommandPermissionRevoke::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    ParsePath(config, 0);
}

int TCommandPermissionRevoke::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    NScheme::TSchemeClient client(driver);
    NStatusHelpers::ThrowOnErrorOrPrintIssues(
        client.ModifyPermissions(
            Path,
            FillSettings(
                NScheme::TModifyPermissionsSettings()
                .AddRevokePermissions({ Subject, PermissionsToRevoke })
            )
        ).GetValueSync()
    );
    return EXIT_SUCCESS;
}

TCommandPermissionSet::TCommandPermissionSet()
    : TYdbOperationCommand("set", std::initializer_list<TString>(), "Set permissions")
{}

void TCommandPermissionSet::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);

    config.SetFreeArgsNum(2);
    SetFreeArgTitle(0, "<path>", "Path to set permissions to");
    SetSchemePathCompletionForAll(config.Opts->GetOpts().GetFreeArgSpec(0));
    SetFreeArgTitle(1, "<subject>", "Subject to set permissions");

    config.Opts->AddLongOption('p', "permission", "[At least one] Permission(s) to set")
        .DocLink("ydb.tech/docs/en/yql/reference/syntax/grant")
        .RequiredArgument("NAME").AppendTo(&PermissionsToSet);
}

void TCommandPermissionSet::Parse(TConfig& config) {
    TClientCommand::Parse(config);
    Subject = config.ParseResult->GetFreeArgs()[1];
    if (Subject.empty()) {
        throw TMisuseException() << "Missing required argument <subject>";
    }
    if (!PermissionsToSet.size()) {
        throw TMisuseException() << "At least one permission to set should be provided";
    }
}

void TCommandPermissionSet::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    ParsePath(config, 0);
}

int TCommandPermissionSet::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    NScheme::TSchemeClient client(driver);
    NStatusHelpers::ThrowOnErrorOrPrintIssues(
        client.ModifyPermissions(
            Path,
            FillSettings(
                NScheme::TModifyPermissionsSettings()
                .AddSetPermissions({ Subject, PermissionsToSet })
            )
        ).GetValueSync()
    );
    return EXIT_SUCCESS;
}

TCommandChangeOwner::TCommandChangeOwner()
    : TYdbOperationCommand("chown", std::initializer_list<TString>(), "Change owner")
{}

void TCommandChangeOwner::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);

    config.Opts->AddLongOption('R', "recursive",
        "Change the owner of the object and its descendants. Non-transactional: earlier changes are not rolled back on failure.\n"
        "Use the root -v flag to show paths as they are processed")
        .StoreTrue(&Recursive);
    config.SetFreeArgsNum(2);
    SetFreeArgTitle(0, "<path>", "Path to change owner for");
    SetSchemePathCompletionForAll(config.Opts->GetOpts().GetFreeArgSpec(0));
    SetFreeArgTitle(1, "<owner>", "Owner to set");
    config.Opts->GetOpts().GetFreeArgSpec(1).CompletionArgHelp("YDB user or group SID");
}

void TCommandChangeOwner::Parse(TConfig& config) {
    TClientCommand::Parse(config);
    Owner = config.ParseResult->GetFreeArgs()[1];
    if (!Owner){
        throw TMisuseException() << "Missing required argument <owner>";
    }
}

void TCommandChangeOwner::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    ParsePath(config, 0);
}

int TCommandChangeOwner::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    NScheme::TSchemeClient client(driver);
    const auto settings = FillSettings(NScheme::TModifyPermissionsSettings().AddChangeOwner(Owner));
    const auto changeOwner = [&](const std::string& path) {
        if (Recursive && config.IsVerbose()) {
            Cout << path << Endl;
        }
        const auto result = client.ModifyPermissions(path, settings).ExtractValueSync();
        if (!result.IsSuccess() && Recursive) {
            Cerr << "Failed to change owner of '" << path << "'" << Endl;
        }
        NStatusHelpers::ThrowOnErrorOrPrintIssues(result);
    };

    if (!Recursive) {
        changeOwner(Path);
        return EXIT_SUCCESS;
    }

    const auto listing = RecursiveList(client, Path, TRecursiveListSettings()
        .ListDirectorySettings(FillSettings(NScheme::TListDirectorySettings()))
        .SkipMode(ERecursiveListSkipMode::Virtual)
        .SkipOldSecrets(false));
    NStatusHelpers::ThrowOnErrorOrPrintIssues(listing.Status);
    for (const auto& entry : listing.Entries) {
        changeOwner(entry.Name);
    }
    return EXIT_SUCCESS;
}

TCommandPermissionClear::TCommandPermissionClear()
    : TYdbOperationCommand("clear", std::initializer_list<TString>(), "Clear permissions")
{}

void TCommandPermissionClear::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);

    config.SetFreeArgsNum(1);
    SetFreeArgTitle(0, "<path>", "Path to clear permissions to");
    SetSchemePathCompletionForAll(config.Opts->GetOpts().GetFreeArgSpec(0));
}

void TCommandPermissionClear::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    ParsePath(config, 0);
}

int TCommandPermissionClear::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    NScheme::TSchemeClient client(driver);
    NStatusHelpers::ThrowOnErrorOrPrintIssues(
        client.ModifyPermissions(
            Path,
            FillSettings(
                NScheme::TModifyPermissionsSettings()
                .AddClearAcl()
            )
        ).GetValueSync()
    );
    return EXIT_SUCCESS;
}

TCommandPermissionSetInheritance::TCommandPermissionSetInheritance()
    : TYdbOperationCommand("set-inheritance", std::initializer_list<TString>(), "Set to inherit permissions from the parent")
{}

void TCommandPermissionSetInheritance::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);

    config.SetFreeArgsNum(1);
    SetFreeArgTitle(0, "<path>", "Path to set interrupt-inheritance flag for");
    SetSchemePathCompletionForAll(config.Opts->GetOpts().GetFreeArgSpec(0));
}

void TCommandPermissionSetInheritance::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    ParsePath(config, 0);
}

int TCommandPermissionSetInheritance::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    NScheme::TSchemeClient client(driver);
    NStatusHelpers::ThrowOnErrorOrPrintIssues(
        client.ModifyPermissions(
            Path,
            FillSettings(
                NScheme::TModifyPermissionsSettings()
                .AddInterruptInheritance(false)
            )
        ).GetValueSync()
    );
    return EXIT_SUCCESS;
}

TCommandPermissionClearInheritance::TCommandPermissionClearInheritance()
    : TYdbOperationCommand("clear-inheritance", std::initializer_list<TString>(), "Set to do not inherit permissions from the parent")
{}

void TCommandPermissionClearInheritance::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);

    config.SetFreeArgsNum(1);
    SetFreeArgTitle(0, "<path>", "Path to set interrupt-inheritance flag for");
    SetSchemePathCompletionForAll(config.Opts->GetOpts().GetFreeArgSpec(0));
}

void TCommandPermissionClearInheritance::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    ParsePath(config, 0);
}

int TCommandPermissionClearInheritance::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    NScheme::TSchemeClient client(driver);
    NStatusHelpers::ThrowOnErrorOrPrintIssues(
        client.ModifyPermissions(
            Path,
            FillSettings(
                NScheme::TModifyPermissionsSettings()
                .AddInterruptInheritance(true)
            )
        ).GetValueSync()
    );
    return EXIT_SUCCESS;
}

TCommandPermissionList::TCommandPermissionList()
    : TYdbOperationCommand("list", std::initializer_list<TString>(), "List permissions")
{}

void TCommandPermissionList::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);

    config.SetFreeArgsNum(1);
    SetFreeArgTitle(0, "<path>", "Path to list permissions for");
    SetSchemePathCompletionForAll(config.Opts->GetOpts().GetFreeArgSpec(0));
}

void TCommandPermissionList::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    ParsePath(config, 0);
}

int TCommandPermissionList::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    NScheme::TSchemeClient client(driver);
    NScheme::TDescribePathResult result = client.DescribePath(
        Path,
        FillSettings(NScheme::TDescribePathSettings())
    ).GetValueSync();
    NStatusHelpers::ThrowOnErrorOrPrintIssues(result);
    NScheme::TSchemeEntry entry = result.GetEntry();
    Cout << Endl;
    PrintAllPermissions(entry.Owner, entry.Permissions, entry.EffectivePermissions, entry.InterruptInheritance);
    return EXIT_SUCCESS;
}

}
}
