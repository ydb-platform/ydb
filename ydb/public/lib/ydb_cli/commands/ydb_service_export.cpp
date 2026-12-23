#include "ydb_service_export.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/lib/ydb_cli/common/exclude_item.h>
#include <ydb/public/lib/ydb_cli/common/sys.h>
#include <ydb/public/lib/ydb_cli/common/normalize_path.h>
#include <ydb/public/lib/ydb_cli/common/print_operation.h>
#include <ydb/public/lib/ydb_cli/common/recursive_list.h>
#include <ydb/public/lib/ydb_cli/common/colors.h>

#include <algorithm>
#include <optional>

#include <util/generic/is_in.h>
#include <util/generic/serialized_enum.h>
#include <library/cpp/getopt/small/completer.h>
#include <util/string/builder.h>
#include <util/string/hex.h>

namespace NYdb {
namespace NConsoleClient {

static const TString AppendPrefix = "<append=true>";

namespace {

    constexpr ui32 MaxParquetRowGroupSize = 10000000;

    const char slashC = '/';
    const TStringBuf slash(&slashC, 1);

    bool FilterTables(const NScheme::TSchemeEntry& entry) {
        return entry.Type == NScheme::ESchemeEntryType::Table;
    }

    bool FilterLegacyExportItems(const NScheme::TSchemeEntry& entry) {
        return IsIn({
            NScheme::ESchemeEntryType::Table,
            NScheme::ESchemeEntryType::ColumnTable,
            NScheme::ESchemeEntryType::View,
            NScheme::ESchemeEntryType::Topic,
            NScheme::ESchemeEntryType::CoordinationNode,
            NScheme::ESchemeEntryType::ExternalDataSource,
        }, entry.Type);
    }

    // The legacy replica-table rule is independent of __omit_backup.
    TStatus FilterNotExportableTables(NTable::TSession& session, TVector<NScheme::TSchemeEntry>& entries) {
        auto isNotExportable = [&session](const NScheme::TSchemeEntry& entry) {
            if (entry.Type != NScheme::ESchemeEntryType::Table
                && entry.Type != NScheme::ESchemeEntryType::ColumnTable)
            {
                // Other objects are filtered by the export service, which can
                // read their scheme attributes without extending the public API.
                return false;
            }
            auto describeResult = session.DescribeTable(entry.Name).ExtractValueSync();
            NStatusHelpers::ThrowOnErrorOrPrintIssues(describeResult);

            const auto& attributes = describeResult.GetTableDescription().GetAttributes();
            for (const auto* name : {"__async_replica", "__omit_backup"}) {
                auto it = attributes.find(name);
                if (it != attributes.end() && it->second == "true") {
                    return true;
                }
            }
            return false;
        };

        try {
            std::erase_if(entries, isNotExportable);
        } catch (NStatusHelpers::TYdbErrorException& e) {
            return e.ExtractStatus();
        }
        return TStatus(EStatus::SUCCESS, {});
    }

    bool SupportsExplicitItems(const TStatus& status) {
        const auto& metadata = status.GetResponseMetadata();
        const auto [begin, end] = metadata.equal_range(YDB_SERVER_HINTS);
        return std::any_of(begin, end, [](const auto& header) {
            return header.second == YDB_CLIENT_CAPABILITY_EXPLICIT_EXPORT_ITEMS;
        });
    }

    bool IsExportableDirectory(TStringBuf path, TStringBuf database) {
        if (path == database || path == ".") {
            return false;
        }
        // An explicitly listed subtree may start below a reserved component
        // which RecursiveList never visited. Keep its independently selected leaves.
        TStringBuf relative = path;
        if (relative.SkipPrefix(database) && relative.SkipPrefix("/")) {
            path = relative;
        }
        while (path) {
            if (IsInternalName(path.NextTok('/'))) {
                return false;
            }
        }
        return true;
    }

    TString RelativeExportSource(TStringBuf source, TStringBuf sourceRoot) {
        while (sourceRoot.ChopSuffix("/")) {
        }
        TStringBuf relative = source;
        if (relative.SkipPrefix(sourceRoot) && (relative.empty() || relative.StartsWith('/'))) {
            while (relative.SkipPrefix("/")) {
            }
            source = relative;
        }
        if (source.StartsWith('/')) {
            return TString(source);
        }
        const TString normalized = NormalizePath("/" + TString(source));
        return normalized.empty() ? TString(".") : normalized.substr(1);
    }

    template <typename TSettings>
    void AppendExpandedItems(
        NScheme::TSchemeClient& schemeClient,
        NTable::TTableClient tableClient,
        TSettings& settings,
        const TExportItem& item,
        const TVector<TRegExMatch>& exclusionPatterns,
        TStringBuf exportRoot,
        std::optional<bool>& explicitItems,
        const TString& database = {},
        bool implicitRoot = false)
    {
        constexpr bool isYt = std::is_same_v<TSettings, NExport::TExportToYtSettings>;
        TRecursiveListSettings listSettings;
        if constexpr (isYt) {
            listSettings.Filter(FilterTables);
        } else {
            listSettings.Filter([](const NScheme::TSchemeEntry& entry) {
                using EType = NScheme::ESchemeEntryType;
                // Keep the CLI's existing leaf selection. A recursive listing must
                // not turn additional, disabled object types into required items.
                return FilterLegacyExportItems(entry)
                    || (entry.Type == EType::Directory && !IsInternalDir(entry));
            });
            listSettings.ListDirectorySettings_.Header({{YDB_CLIENT_CAPABILITIES, YDB_CLIENT_CAPABILITY_EXPLICIT_EXPORT_ITEMS}});
        }

        TStringBuf src(item.Source);
        TStringBuf dst(item.Destination);
        src.ChopSuffix(slash);
        dst.ChopSuffix(slash);

        auto listing = RecursiveList(schemeClient, TString(src), listSettings);
        NStatusHelpers::ThrowOnErrorOrPrintIssues(listing.Status);
        if constexpr (!isYt) {
            const bool supported = SupportsExplicitItems(listing.Status);
            if (explicitItems && *explicitItems != supported) {
                throw TMisuseException() << "Directory export support changed while listing export items";
            }
            explicitItems = supported;
            settings.ExplicitItems(supported);
        }

        // The explicit RPC checks attributes while resolving the selected
        // entries. Legacy exports still require client-side table filtering.
        if (!explicitItems.value_or(false)) {
            if constexpr (!isYt) {
                std::erase_if(listing.Entries, [](const auto& entry) { return !FilterLegacyExportItems(entry); });
            }
            const auto status = tableClient.RetryOperationSync([&listing](NTable::TSession session) {
                return FilterNotExportableTables(session, listing.Entries);
            });
            NStatusHelpers::ThrowOnErrorOrPrintIssues(status);
        }

        for (const auto& entry : listing.Entries) {
            if (entry.Type == NScheme::ESchemeEntryType::Directory
                && !IsExportableDirectory(entry.Name, database)) {
                continue;
            }
            typename TSettings::TItem expanded{.Src = entry.Name, .Dst = {}};
            if (IsItemExcluded(expanded, exclusionPatterns, exportRoot)) {
                continue;
            }
            // Only legacy servers expect the common prefix copied into
            // every item. The explicit API derives automatic destinations.
            if (dst && !(implicitRoot && explicitItems.value_or(false))) {
                expanded.Dst = TStringBuilder() << dst << TStringBuf(entry.Name).SubStr(src.size());
            }
            if constexpr (!isYt) {
                if (database == ".") {
                    const TStringBuf root = settings.SourcePath_ ? TStringBuf(*settings.SourcePath_) : TStringBuf(".");
                    expanded.Src = RelativeExportSource(expanded.Src, root);
                }
                if (*explicitItems) {
                    const auto [it, inserted] = settings.ExpectedTypes_.emplace(expanded.Src, entry.Type);
                    if (!inserted && it->second != entry.Type) {
                        throw TMisuseException() << "Conflicting export types for " << expanded.Src;
                    }
                }
            }
            settings.AppendItem(std::move(expanded));
        }
    }

} // anonymous namespace

TCommandExport::TCommandExport(bool useExportToYt)
    : TClientCommandTree("export", {}, "Export service operations")
{
    if (useExportToYt) {
        AddCommand(std::make_unique<TCommandExportToYt>());
    }
    AddCommand(std::make_unique<TCommandExportToS3>());
    AddCommand(std::make_unique<TCommandExportToNfs>());
}

/// YT
TCommandExportToYt::TCommandExportToYt()
    : TYdbOperationCommand("yt", {}, "Create export to YT")
{
    NColorizer::TColors colors = NConsoleClient::AutoColors(Cout);
    TItem::DefineFields({
        {"Source", {{"source", "src", "s"}, "Database path to a directory or a table to be exported", true}},
        {"Destination", {{"destination", "dst", "d"}, "Path to a table or a directory in YT", true}},
        {"Append", {{"append", "a"}, TStringBuilder() << "Append rows to existent YT table (default: "
            << colors.CyanColor() << "true" << colors.OldColor() << ")", false}}
    });
}

void TCommandExportToYt::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);

    TStringBuilder proxyHelp;
    proxyHelp << "YT proxy to connect to: [http://|https://]HOST[:PORT]" << Endl
        << "  HTTPS uses port 443 by default; other proxies use port 80" << Endl
        << "  Search order:" << Endl
        << "    1. This option" << Endl
        << "    2. \"YT_PROXY\" environment variable";
    config.Opts->AddLongOption("proxy", proxyHelp)
        .RequiredArgument("PROXY");

    TStringBuilder tokenHelp;
    tokenHelp << "OAuth token" << Endl
        << "  Search order:" << Endl
        << "    1. This option" << Endl
        << "    2. \"YT_TOKEN\" environment variable" << Endl
        << "    3. \"" << YtTokenFile << "\" file";
    config.Opts->AddLongOption("token", tokenHelp)
        .RequiredArgument("TOKEN");

    config.Opts->AddLongOption("item", TItem::FormatHelp("[At least one] Item specification", config.HelpCommandVerbosityLevel, 2))
        .RequiredArgument("PROPERTY=VALUE,...");

    config.Opts->AddLongOption("exclude", "Pattern (PCRE) for paths excluded from export operation")
        .RequiredArgument("STRING").Handler([this](const TString& arg) {
            ExclusionPatterns.emplace_back(TRegExMatch(arg));
        });

    config.Opts->AddLongOption("description", "Textual description of export operation")
        .RequiredArgument("STRING").StoreResult(&Description);

    config.Opts->AddLongOption("retries", "Number of retries")
        .RequiredArgument("NUM").StoreResult(&NumberOfRetries).DefaultValue(NumberOfRetries);

    config.Opts->AddLongOption("use-type-v3", "Use YT's type_v3")
        .NoArgument().StoreTrue(&UseTypeV3);

    AddDeprecatedJsonOption(config);
    AddOutputFormats(config, { EDataFormat::Pretty, EDataFormat::ProtoJsonBase64 });
    config.Opts->MutuallyExclusive("json", "format");
}

void TCommandExportToYt::Parse(TConfig& config) {
    TClientCommand::Parse(config);
    ParseOutputFormats();

    ParseYtProxy(config, "proxy");
    ParseYtToken(config, "token");

    Items = TItem::Parse(config, "item");
    if (Items.empty()) {
        throw TMisuseException() << "At least one item should be provided";
    }
}

void TCommandExportToYt::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    for (auto& item : Items) {
        NConsoleClient::AdjustPath(item.Source, config);

        const bool hasAppendPrefix = item.Destination.StartsWith(AppendPrefix);
        if (item.Append && !hasAppendPrefix) {
            item.Destination.prepend(AppendPrefix);
        } else if (!item.Append && hasAppendPrefix) {
            Cerr << "warning: 'Append' option is false, but path has "
                 << "'" << AppendPrefix << "' prefix: " << item.Destination << Endl;
        }
    }
}

int TCommandExportToYt::Run(TConfig& config) {
    using namespace NExport;
    using namespace NScheme;
    using namespace NTable;

    TExportToYtSettings settings = FillSettings(TExportToYtSettings());

    settings.Host(YtHost);
    settings.Port(YtPort);
    settings.Token(YtToken);

    if (Description) {
        settings.Description(Description);
    }

    settings.NumberOfRetries(NumberOfRetries);
    settings.UseTypeV3(UseTypeV3);

    const auto driver = CreateDriver(config);

    TSchemeClient schemeClient(driver);
    TTableClient tableClient(driver);
    std::optional<bool> explicitItems;
    for (const auto& item : Items) {
        AppendExpandedItems(schemeClient, tableClient, settings, item, ExclusionPatterns, /* exportRoot */ "", explicitItems);
    }

    TExportClient client(driver);
    TExportToYtResponse response = client.ExportToYt(std::move(settings)).GetValueSync();
    ThrowOnError(response);
    PrintOperation(response, OutputFormat);

    return EXIT_SUCCESS;
}

TCommandExportBase::TCommandExportBase(const TString& name, const TString& description)
    : TYdbOperationCommand(name, {}, description)
{
    TItem::DefineFields({
        {"Source", {{"source", "src", "s"}, "Database path to a directory or a table to be exported", true}},
        {"Destination", {{"destination", "dst", "d"}, "Destination path", true}},
    });
}

void TCommandExportBase::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);
    auto colors = NConsoleClient::AutoColors(Cout);

    config.Opts->AddLongOption("root-path", "Export root directory, absolute or relative to the database. Defaults to the database root")
        .RequiredArgument("PATH").StoreResult(&CommonSourcePath);

    config.Opts->AddLongOption("include", "Schema object path, absolute or relative to the export root directory. "
        "Directories are traversed recursively. The option can be used multiple times")
        .RequiredArgument("PATH").Handler([this](const TString& arg) {
            TItem item;
            item.Source = arg;
            Items.emplace_back(std::move(item));
        });

    config.Opts->AddLongOption("exclude", "Pattern (PCRE) to exclude paths relative to the export root directory, "
        "including objects selected with --include and --item. Paths outside the root are matched in full")
        .RequiredArgument("STRING").Handler([this](const TString& arg) {
            if (arg.empty()) {
                throw TMisuseException() << "--exclude requires a non-empty pattern";
            }
            ExclusionPatterns.emplace_back(TRegExMatch(arg));
        });

    config.Opts->AddLongOption("description", "Textual description of export operation")
        .RequiredArgument("STRING").StoreResult(&Description);

    config.Opts->AddLongOption("retries", "Number of retries")
        .RequiredArgument("NUM").StoreResult(&NumberOfRetries).DefaultValue(NumberOfRetries);

    {
        TStringBuilder codecHelp;
        codecHelp << "Codec used to compress data. Available options: ";
        if (config.HelpCommandVerbosityLevel >= 2) {
            codecHelp << Endl
                << "    - " << colors.BoldColor() << "zstd" << colors.OldColor() << Endl
                << "    - " << colors.BoldColor() << "zstd-N" << colors.OldColor() << " (N is compression level in range [1, 22], e.g. zstd-3)" << Endl;
        } else {
            codecHelp << colors.BoldColor() << "zstd" << colors.OldColor() << ", "
                << colors.BoldColor() << "zstd-N" << colors.OldColor();
        }
        config.Opts->AddLongOption("compression", codecHelp)
            .RequiredArgument("STRING").StoreResult(&Compression)
            .Completer(NLastGetopt::NComp::Choice({{"zstd", "ZSTD default level"}}));
    }

    {
        TStringBuilder help;
        help << "Include index data or not";
        if (config.HelpCommandVerbosityLevel >= 2) {
            help << Endl << "    By default, only index metadata is uploaded and indexes are built during import — it"
                 << Endl << "    saves space and reduces export time, but it can potentially increase the import time."
                 << Endl << "    Index data can be uploaded and downloaded back during import.";
        }
        config.Opts->AddLongOption("include-index-data", help)
            .RequiredArgument("BOOL").StoreResult<bool>(&IncludeIndexData).DefaultValue("false");
    }

    {
        TStringBuilder encryptionAlgorithmHelp;
        encryptionAlgorithmHelp << "Encryption algorithm. Supported values: ";
        bool first = true;
        for (const auto& alg : {"AES-128-GCM", "AES-256-GCM", "ChaCha20-Poly1305"}) {
            if (first) {
                first = false;
            } else {
                encryptionAlgorithmHelp << ", ";
            }
            encryptionAlgorithmHelp << colors.BoldColor() << alg << colors.OldColor();
        }
        config.Opts->AddLongOption("encryption-algorithm", encryptionAlgorithmHelp)
            .RequiredArgument("NAME").StoreResult(&EncryptionAlgorithm)
            .ChoicesWithCompletion({{"AES-128-GCM"}, {"AES-256-GCM"}, {"ChaCha20-Poly1305"}});
    }

    config.Opts->AddLongOption("encryption-key-file", "File path that contains encryption key or env that contains hex encoded key value")
        .Env("YDB_ENCRYPTION_KEY_FILE", true, "encryption key file")
        .Env("YDB_ENCRYPTION_KEY", false)
        .FileName("encryption key file").RequiredArgument("PATH")
        .StoreFilePath(&EncryptionKeyFile)
        .StoreResult(&EncryptionKey);

    AddDeprecatedJsonOption(config);
    AddOutputFormats(config, { EDataFormat::Pretty, EDataFormat::ProtoJsonBase64 });
    config.Opts->MutuallyExclusive("json", "format");
}

void TCommandExportBase::ParseItems(TConfig& config, const TString& optionName) {
    for (auto& item : TItem::Parse(config, "item")) {
        Items.emplace_back(std::move(item));
    }
    if (Items.empty() && !CommonDestinationPrefix) {
        throw TMisuseException() << "No " << optionName << " was provided";
    }
}

void TCommandExportBase::Parse(TConfig& config) {
    TClientCommand::Parse(config);
    ParseOutputFormats();
}

bool TCommandExportBase::ShouldExpandItems() const {
    // A common destination lets the server expand directories when the CLI has no exclusions to apply.
    return !CommonDestinationPrefix || !ExclusionPatterns.empty();
}

void TCommandExportBase::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);

    const bool expandItems = ShouldExpandItems();
    const bool relativeDatabase = !config.Database.empty() && !config.Database.StartsWith('/');
    // Normalize the root for directory listing when the CLI can resolve it against the database path.
    if (CommonSourcePath && expandItems && !relativeDatabase) {
        if (CommonSourcePath.StartsWith('/')) {
            CommonSourcePath = NormalizePath(CommonSourcePath);
        } else {
            NConsoleClient::AdjustPath(CommonSourcePath, config);
        }
        if (CommonSourcePath.empty()) {
            throw TMisuseException() << "Export root directory must be a path in the database. "
                << "Omit --root-path to use the database root.";
        }
    }

    for (auto& item : Items) {
        if (CommonSourcePath && item.Source && item.Source[0] != '/'
            && (!relativeDatabase || expandItems)) {
            item.Source = CommonSourcePath + "/" + item.Source;
        }
        NConsoleClient::AdjustPath(item.Source, config);
    }
}

template<typename TResponse>
struct TExportTraits;

template<>
struct TExportTraits<NExport::TExportToS3Response> {
    using TSettings = NExport::TExportToS3Settings;
    static auto Call(NExport::TExportClient& client, const TSettings& settings) {
        return client.ExportToS3(settings);
    }
};

template<>
struct TExportTraits<NExport::TExportToFsResponse> {
    using TSettings = NExport::TExportToFsSettings;
    static auto Call(NExport::TExportClient& client, const TSettings& settings) {
        return client.ExportToFs(settings);
    }
};

template<typename TResponse>
auto CallExport(NExport::TExportClient& client, const typename TExportTraits<TResponse>::TSettings& settings) {
    return TExportTraits<TResponse>::Call(client, settings);
}

template <typename TSettings, typename TResponse>
int TCommandExportBase::Run(TConfig& config, TSettings& settings) {
    if (EncryptionKey && !EncryptionKeyFile) { // We read key from env YDB_ENCRYPTION_KEY, treat as hex encoded
        try {
            EncryptionKey = HexDecode(EncryptionKey);
        } catch (const std::exception&) {
            // Don't print error, it may contain secret.
            Cerr << "Failed to decode encryption key from hex" << Endl;
            return EXIT_FAILURE;
        }
    }

    if (EncryptionAlgorithm && !EncryptionKey) {
        Cerr << "No encryption key provided" << Endl;
        return EXIT_FAILURE;
    }

    if (EncryptionKey && !EncryptionAlgorithm) {
        Cerr << "No encryption algorithm provided" << Endl;
        return EXIT_FAILURE;
    }

    if (Description) {
        settings.Description(Description);
    }

    settings.NumberOfRetries(NumberOfRetries);

    if (Compression) {
        settings.Compression(Compression);
    }

    if (CommonSourcePath) {
        settings.SourcePath(CommonSourcePath);
    }

    const bool encryption = EncryptionAlgorithm && EncryptionKey;
    if (encryption) {
        settings.SymmetricEncryption(EncryptionAlgorithm, EncryptionKey);
    }

    settings.IncludeIndexData(IncludeIndexData);

    const bool relativeDatabase = !config.Database.empty() && !config.Database.StartsWith('/');
    const TString sourceRoot = CommonSourcePath ? CommonSourcePath
        : (relativeDatabase ? TString(".") : NormalizePath(config.Database));
    const auto driver = CreateDriver(config);

    using namespace NExport;
    using namespace NScheme;
    using namespace NTable;

    TSchemeClient schemeClient(driver);
    TExportClient client(driver);
    TTableClient tableClient(driver);

    if (ShouldExpandItems()) {
        const TStringBuf exportRootForExclusions = relativeDatabase || ExclusionPatterns.empty() ? TStringBuf{} : TStringBuf(sourceRoot);
        static const TVector<TRegExMatch> noExclusions;
        const auto& exclusionPatterns = relativeDatabase ? noExclusions : ExclusionPatterns;
        const TString database = relativeDatabase ? TString(".") : NormalizePath(config.Database);
        std::optional<bool> explicitItems;
        if (Items.empty()) {
            constexpr bool isFs = std::is_same_v<TSettings, NExport::TExportToFsSettings>;
            const TExportItem defaultRoot{
                .Source = sourceRoot,
                .Destination = !encryption && !isFs ? CommonDestinationPrefix : TString{},
            };
            AppendExpandedItems(schemeClient, tableClient, settings, defaultRoot, exclusionPatterns,
                exportRootForExclusions, explicitItems, database, /* implicitRoot */ true);
        } else {
            for (const auto& item : Items) {
                AppendExpandedItems(schemeClient, tableClient, settings, item, exclusionPatterns,
                    exportRootForExclusions, explicitItems, database);
            }
        }
        if (relativeDatabase) {
            // Only the server knows how aliases resolve relative to the export root.
            for (const auto& pattern : ExclusionPatterns) {
                settings.AppendExcludeRegexp(pattern.GetRegExpr().c_str());
            }
            if (!settings.ExplicitItems_ && ExclusionPatterns.size() > 1) {
                // Older servers join the patterns as (?:a)|(?:b), changing backreferences
                // and control verbs. This never matches; its start-only option makes those
                // servers fall back to matching the original expressions independently.
                settings.AppendExcludeRegexp("(*NO_START_OPT)(?!)");
            }
        }
        if (settings.Item_.empty()) {
            if (!ExclusionPatterns.empty()) {
                Cerr << "No items to export after applying exclude filters" << Endl;
            } else {
                Cerr << "No items to export" << Endl;
            }
            return EXIT_FAILURE;
        }
    } else {
        for (const auto& item : Items) {
            settings.AppendItem({item.Source, item.Destination});
        }
    }

    // BAD_REQUEST does not identify an old server: it can also mean that all
    // requested objects were excluded. Retrying with fewer items could turn an
    // empty selection into a request to export the entire source directory.
    const TResponse response = CallExport<TResponse>(client, settings).ExtractValueSync();
    ThrowOnError(response);
    PrintOperation(response, OutputFormat);

    return EXIT_SUCCESS;
}

/// S3
TCommandExportToS3::TCommandExportToS3()
    : TCommandExportBase("s3", TStringBuilder() << "Create export to S3.\nFor more info go to: " << HttpsLink("ydb.tech/docs/en/reference/ydb-cli/export-import/export-s3", NConsoleClient::AutoColors(Cout)))
{
    TItemS3::DefineFields({
        {"Source", {{"source", "src", "s"}, "Database path to a directory or a table to be exported", true}},
        {"Destination", {{"destination", "dst", "d"}, "S3 object key prefix", true}},
    });
}

void TCommandExportToS3::Config(TConfig& config) {
    TCommandExportBase::Config(config);

    config.Opts->AddLongOption("s3-endpoint", "S3 endpoint to connect to")
        .Required().RequiredArgument("ENDPOINT").StoreResult(&AwsEndpoint);

    auto colors = NConsoleClient::AutoColors(Cout);
    config.Opts->AddLongOption("scheme", TStringBuilder()
            << "S3 endpoint scheme - "
            << colors.BoldColor() << "http" << colors.OldColor()
            << " or "
            << colors.BoldColor() << "https" << colors.OldColor())
        .RequiredArgument("SCHEME").StoreResult(&AwsScheme).DefaultValue(AwsScheme)
        .ChoicesWithCompletion({{"http", "HTTP"}, {"https", "HTTPS"}});

    {
        TStringBuilder storageClassHelp;
        storageClassHelp << "S3 storage class. Available options: ";
        TVector<NLastGetopt::NComp::TChoice> storageClassChoices;
        bool first = true;
        for (auto value : GetEnumAllValues<EStorageClass>()) {
            if (value == EStorageClass::UNKNOWN) {
                continue;
            }
            storageClassChoices.emplace_back(ToString(value));
            if (config.HelpCommandVerbosityLevel >= 2) {
                storageClassHelp << Endl << "    - " << value;
            } else {
                if (first) {
                    first = false;
                } else {
                    storageClassHelp << ", ";
                }
                storageClassHelp << colors.BoldColor() << value << colors.OldColor();
            }
        }
        storageClassHelp << Endl;
        config.Opts->AddLongOption("storage-class", storageClassHelp)
            .RequiredArgument("STORAGE_CLASS").StoreResult(&AwsStorageClass).DefaultValue(AwsStorageClass)
            .Completer(NLastGetopt::NComp::Choice(std::move(storageClassChoices)));
    }

    config.Opts->AddLongOption("bucket", "S3 bucket")
        .Required().RequiredArgument("BUCKET").StoreResult(&AwsBucket);

    config.Opts->AddLongOption("access-key", "AWS access key id")
        .Env("AWS_ACCESS_KEY_ID", false)
        .ManualDefaultValueDescription(TStringBuilder() << colors.Cyan() << "aws_access_key_id" << colors.OldColor() << " key in AWS credentials file \"" << AwsCredentialsFile << "\"")
        .RequiredArgument("STRING");

    config.Opts->AddLongOption("secret-key", "AWS secret key")
        .Env("AWS_SECRET_ACCESS_KEY", false)
        .ManualDefaultValueDescription(TStringBuilder() << colors.Cyan() << "aws_secret_access_key" << colors.OldColor() << " key in AWS credentials file \"" << AwsCredentialsFile << "\"")
        .RequiredArgument("STRING");

    config.Opts->AddLongOption("aws-profile", TStringBuilder() << "Named profile in AWS credentials file \"" << AwsCredentialsFile << "\"")
        .RequiredArgument("STRING")
        .Env("AWS_PROFILE", false)
        .DefaultValue(AwsDefaultProfileName);

    config.Opts->AddLongOption("destination-prefix", "Destination prefix for export in bucket")
        .RequiredArgument("PREFIX").StoreResult(&CommonDestinationPrefix);

    config.Opts->AddLongOption("file-format",
            "Format of table data files. Supported values are csv (YDB backup CSV with URL-encoded strings) and parquet."
            " Parquet requires the EnableExportInParquet server feature flag.")
        .RequiredArgument("FORMAT").StoreResult(&FileFormat).DefaultValue(FileFormat)
        .ChoicesWithCompletion({{"csv", "YDB backup CSV"}, {"parquet", "Apache Parquet"}});

    config.Opts->AddLongOption("parquet-row-group-size", TStringBuilder()
            << "Number of rows per Parquet row group. Requires --file-format parquet."
            << " Allowed range is 1 to " << MaxParquetRowGroupSize
            << " (default: " << NExport::TParquetFormat{}.RowGroupSize_ << ").")
        .RequiredArgument("ROWS").StoreResult(&ParquetRowGroupSize);

    config.Opts->AddLongOption("item", TItemS3::FormatHelp("Item specification", config.HelpCommandVerbosityLevel, 2))
        .RequiredArgument("PROPERTY=VALUE,...");

    config.Opts->AddLongOption("use-virtual-addressing", TStringBuilder()
            << "Sets bucket URL style. Value "
            << colors.BoldColor() << "true" << colors.OldColor()
            << " means use Virtual-Hosted-Style URL, "
            << colors.BoldColor() << "false" << colors.OldColor()
            << " - Path-Style URL")
        .RequiredArgument("BOOL").StoreResult<bool>(&UseVirtualAddressing).DefaultValue("true");
}

void TCommandExportToS3::Parse(TConfig& config) {
    TCommandExportBase::Parse(config);

    if (ParquetRowGroupSize) {
        if (FileFormat != "parquet") {
            throw TMisuseException() << "--parquet-row-group-size requires --file-format parquet";
        }
        if (*ParquetRowGroupSize == 0 || *ParquetRowGroupSize > MaxParquetRowGroupSize) {
            throw TMisuseException() << "--parquet-row-group-size must be between 1 and " << MaxParquetRowGroupSize;
        }
    }
    if (FileFormat == "parquet" && (EncryptionAlgorithm || EncryptionKey)) {
        throw TMisuseException() << "--file-format parquet is incompatible with YDB backup encryption";
    }

    ParseAwsProfile(config, "aws-profile");
    ParseAwsAccessKey(config, "access-key");
    ParseAwsSecretKey(config, "secret-key");

    ParseItems(config, "destination-prefix");
}

void TCommandExportToS3::ExtractParams(TConfig& config) {
    TCommandExportBase::ExtractParams(config);
}

int TCommandExportToS3::Run(TConfig& config) {
    using namespace NExport;
    using namespace NScheme;
    using namespace NTable;

    TExportToS3Settings settings = FillSettings(TExportToS3Settings());

    settings.Endpoint(AwsEndpoint);
    settings.Scheme(AwsScheme);
    settings.StorageClass(AwsStorageClass);
    settings.Bucket(AwsBucket);
    settings.AccessKey(AwsAccessKey);
    settings.SecretKey(AwsSecretKey);
    settings.UseVirtualAddressing(UseVirtualAddressing);

    if (CommonDestinationPrefix) {
        settings.DestinationPrefix(CommonDestinationPrefix);
    }

    if (FileFormat == "parquet") {
        TParquetFormat format;
        if (ParquetRowGroupSize) {
            format.RowGroupSize(*ParquetRowGroupSize);
        }
        settings.Format(format);
    }

    const bool encryption = EncryptionAlgorithm && EncryptionKey;
    if (encryption && !CommonDestinationPrefix) {
        Cerr << "--destination-prefix parameter is required for exports with encryption" << Endl;
        return EXIT_FAILURE;
    }

    return TCommandExportBase::Run<TExportToS3Settings, TExportToS3Response>(config, settings);
}

TCommandExportToNfs::TCommandExportToNfs()
    : TCommandExportBase("nfs", "Create a massively parallel export to a network file system shared across YDB hosts.\n"
        "As a server-side operation, export files are written in massively parallel to an identical NFS-mounted directory path accessed by all YDB hosts.\n"
        "Ensure this directory is mounted on every YDB host.")
{
    CompletionDescription = "Create export to a shared NFS directory";

    TItemNfs::DefineFields({
        {"Source", {{"source", "src", "s"}, "Database path to a directory or a table to be exported", true}},
        {"Destination", {{"destination", "dst", "d"}, "Path in file system (relative to fs-path)", true}},
    });
}

void TCommandExportToNfs::Config(TConfig& config) {
    TCommandExportBase::Config(config);

    config.Opts->AddLongOption("fs-path",
            "The absolute path in the file system on every YDB host where the export files will be located. "
            "Use the full path to the mounted directory. Example: /mnt/export/path.")
        .Required().RequiredArgument("PATH").StoreResult(&CommonDestinationPrefix);

    config.Opts->AddLongOption("item", TItemNfs::FormatHelp("Item specification", config.HelpCommandVerbosityLevel, 2))
        .RequiredArgument("PROPERTY=VALUE,...");
}

void TCommandExportToNfs::Parse(TConfig& config) {
    TCommandExportBase::Parse(config);
    ParseItems(config, "fs-path");
}

void TCommandExportToNfs::ExtractParams(TConfig& config) {
    TCommandExportBase::ExtractParams(config);
}

int TCommandExportToNfs::Run(TConfig& config) {
    using namespace NExport;

    TExportToFsSettings settings = FillSettings(TExportToFsSettings());

    settings.BasePath(CommonDestinationPrefix);

    return TCommandExportBase::Run<TExportToFsSettings, TExportToFsResponse>(config, settings);
}

template int TCommandExportBase::Run<NExport::TExportToS3Settings, NExport::TExportToS3Response>(TConfig& config, NExport::TExportToS3Settings& settings);
template int TCommandExportBase::Run<NExport::TExportToFsSettings, NExport::TExportToFsResponse>(TConfig& config, NExport::TExportToFsSettings& settings);

}
}
