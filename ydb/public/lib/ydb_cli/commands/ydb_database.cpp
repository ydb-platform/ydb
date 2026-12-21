#include "ydb_database.h"
#include "ydb_database_config.h"

#include <ydb/public/lib/ydb_cli/common/format.h>
#include <ydb/public/lib/ydb_cli/common/interactive.h>
#include <ydb/public/lib/ydb_cli/common/print_utils.h>
#include <ydb/public/lib/ydb_cli/common/scheme_path_completer.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/cms/cms.h>

#include <library/cpp/getopt/small/completer.h>
#include <library/cpp/retry/retry_policy.h>

#include <util/generic/guid.h>
#include <util/string/builder.h>
#include <util/string/split.h>

namespace NYdb::NConsoleClient {

TDatabaseCommand::TDatabaseCommand(const TString& name, std::initializer_list<TString> aliases, const TString& description, EScope scope)
    : TYdbOperationCommand(name, aliases, description)
    , Scope(scope)
{}

void TDatabaseCommand::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);
    config.SetFreeArgsNum(0);
    config.AllowEmptyDatabase = true;
    if (Scope != EScope::Cluster) {
        const bool required = Scope != EScope::TargetFromConnection;
        auto& option = config.Opts->AddLongOption("database-path", required
            ? "Absolute path to the target database."
            : "Absolute path to the target database. Defaults to the database selected by -d or the profile.");
        option.RequiredArgument("PATH").StoreResult(&DatabasePath)
            .CompletionArgHelp("Absolute database path")
            .Completer(Scope == EScope::NewDatabase ? DatabaseParentCompleter() : DatabasePathCompleter());
        if (required) {
            option.Required();
        }
    }
}

void TDatabaseCommand::Validate(TConfig& config) {
    TYdbOperationCommand::Validate(config);
    if (Scope == EScope::Cluster) {
        if (!config.Database.empty() &&
            (!config.Database.StartsWith('/') || StringSplitter(config.Database).Split('/').SkipEmpty().Count() != 1)) {
            throw TMisuseException() << "This cluster-wide command requires a root domain, for example '-d /Root', "
                << "or no database. Database '" << config.Database << "' is not a root domain.";
        }
    } else {
        const auto& path = TargetDatabase(config);
        if (path.empty() || (config.ParseResult->Has("database-path") && !path.StartsWith('/'))) {
            throw TMisuseException() << "Specify an absolute database path using --database-path, or select a database using -d or a profile.";
        }
    }
}

const TString& TDatabaseCommand::TargetDatabase(const TConfig& config) const {
    if (config.ParseResult->Has("database-path")) {
        return DatabasePath;
    }
    return config.Database;
}

namespace {

using namespace NDatabase;

constexpr TStringBuf HARD_QUOTA = "data-size-hard-quota";
constexpr TStringBuf SOFT_QUOTA = "data-size-soft-quota";

void AddQuotaOptions(TClientCommand::TConfig& config, TString& hard, TString& soft) {
    config.Opts->AddLongOption(TString(HARD_QUOTA), "Data size limit above which new data is rejected.")
        .RequiredArgument("BYTES").StoreResult(&hard);
    config.Opts->AddLongOption(TString(SOFT_QUOTA), "Data size threshold below which ingestion resumes.")
        .RequiredArgument("BYTES").StoreResult(&soft);
}

TQuotaPatch ParseQuotaOptions(const TClientCommand::TConfig& config, const TString& hard, const TString& soft) {
    TQuotaPatch quotas;
    if (config.ParseResult->Has(TString(HARD_QUOTA))) {
        quotas.Hard = ParseNumber(hard, HARD_QUOTA, true);
    }
    if (config.ParseResult->Has(TString(SOFT_QUOTA))) {
        quotas.Soft = ParseNumber(soft, SOFT_QUOTA, true);
    }
    return quotas;
}

void PrintResources(TStringBuf title, const Ydb::Cms::Resources& resources) {
    Cout << title << ":" << Endl;
    for (const auto& unit : resources.storage_units()) {
        Cout << "  Storage " << unit.unit_kind() << ": " << unit.count() << Endl;
    }
    for (const auto& unit : resources.computational_units()) {
        Cout << "  Compute " << unit.unit_kind() << " (zone: " << unit.availability_zone() << "): "
            << unit.count() << Endl;
    }
}

void PrintQuotas(const Ydb::Cms::DatabaseQuotas& quotas) {
    Cout << "Data size hard quota (bytes): " << quotas.data_size_hard_quota() << Endl
        << "Data size soft quota (bytes): " << quotas.data_size_soft_quota() << Endl;
}

class TDatabaseReadCommand : public TDatabaseCommand, public TCommandWithOutput {
public:
    using TDatabaseCommand::TDatabaseCommand;

    bool Prompt(TConfig&) override {
        return true;
    }

    void Config(TConfig& config) override {
        TDatabaseCommand::Config(config);
        AddOutputFormats(config, {EDataFormat::Pretty, EDataFormat::Json});
    }

    void Parse(TConfig& config) override {
        TDatabaseCommand::Parse(config);
        ParseOutputFormats();
    }
};

class TDatabaseList final : public TDatabaseReadCommand {
public:
    TDatabaseList()
        : TDatabaseReadCommand("list", {}, "List databases registered in the cluster", EScope::Cluster)
    {}

    int Run(TConfig& config) override {
        auto driver = CreateDriver(config);
        NCms::TCmsClient client(driver);
        const auto result = client.ListDatabases(FillSettings(NCms::TListDatabasesSettings())).GetValueSync();
        NStatusHelpers::ThrowOnErrorOrPrintIssues(result);
        if (OutputFormat == EDataFormat::Json) {
            Ydb::Cms::ListDatabasesResult proto;
            for (const auto& path : result.GetPaths()) {
                proto.add_paths(path);
            }
            return PrintProtoJsonBase64(proto, Cout);
        } else {
            Cout << "Databases:" << Endl;
            for (const auto& path : result.GetPaths()) {
                Cout << "  " << path << Endl;
            }
        }
        return EXIT_SUCCESS;
    }
};

class TDatabaseOptions final : public TDatabaseReadCommand {
public:
    TDatabaseOptions()
        : TDatabaseReadCommand("options", {}, "List supported resource kinds and availability zones", EScope::Cluster)
    {}

    int Run(TConfig& config) override {
        auto driver = CreateDriver(config);
        NCms::TCmsClient client(driver);
        const auto result = client.DescribeDatabaseOptions(FillSettings(NCms::TDescribeDatabaseOptionsSettings())).GetValueSync();
        NStatusHelpers::ThrowOnErrorOrPrintIssues(result);
        const auto& proto = result.GetProto();
        if (OutputFormat == EDataFormat::Json) {
            return PrintProtoJsonBase64(proto, Cout);
        }
        Cout << "Storage unit kinds:" << Endl;
        for (const auto& unit : proto.storage_units()) {
            Cout << "  " << unit.kind() << Endl;
        }
        Cout << "Availability zones:" << Endl;
        for (const auto& zone : proto.availability_zones()) {
            Cout << "  " << zone.name() << Endl;
        }
        Cout << "Compute unit kinds:" << Endl;
        for (const auto& unit : proto.computational_units()) {
            Cout << "  " << unit.kind();
            if (unit.allowed_availability_zones_size()) {
                Cout << " (zones: ";
                for (int i = 0; i < unit.allowed_availability_zones_size(); ++i) {
                    if (i) {
                        Cout << ", ";
                    }
                    Cout << unit.allowed_availability_zones(i);
                }
                Cout << ")";
            }
            Cout << Endl;
        }
        return EXIT_SUCCESS;
    }
};

class TDatabaseStatus final : public TDatabaseReadCommand {
public:
    TDatabaseStatus()
        : TDatabaseReadCommand("status", {}, "Show database state and resource allocation")
    {}

    int Run(TConfig& config) override {
        auto driver = CreateDriver(config);
        NCms::TCmsClient client(driver);
        const auto status = client.GetDatabaseStatus(TargetDatabase(config), FillSettings(NCms::TGetDatabaseStatusSettings())).GetValueSync();
        NStatusHelpers::ThrowOnErrorOrPrintIssues(status);
        Ydb::Cms::GetDatabaseStatusResult response;
        status.SerializeTo(response);
        if (OutputFormat == EDataFormat::Json) {
            return PrintProtoJsonBase64(response, Cout);
        }
        Cout << "Database: " << status.GetPath() << Endl
            << "State: " << Ydb::Cms::GetDatabaseStatusResult::State_Name(response.state()) << Endl
            << "Generation: " << status.GetGeneration() << Endl;
        if (response.has_required_resources()) {
            PrintResources("Required resources", response.required_resources());
        } else if (response.has_required_shared_resources()) {
            PrintResources("Required shared resources", response.required_shared_resources());
        } else if (response.has_serverless_resources()) {
            Cout << "Shared database: " << response.serverless_resources().shared_database_path() << Endl;
        }
        if (response.has_allocated_resources()) {
            PrintResources("Allocated resources", response.allocated_resources());
        }
        if (response.registered_resources_size()) {
            Cout << "Registered compute units:" << Endl;
            for (const auto& unit : response.registered_resources()) {
                Cout << "  " << unit.host() << ":" << unit.port() << " (" << unit.unit_kind() << ")" << Endl;
            }
        }
        PrintQuotas(response.database_quotas());
        if (!status.GetResourceIssues().Empty()) {
            Cout << "Resource issues:" << Endl << status.GetResourceIssues().ToString();
        }
        return EXIT_SUCCESS;
    }
};

class TDatabaseQuotasGet final : public TDatabaseReadCommand {
public:
    TDatabaseQuotasGet()
        : TDatabaseReadCommand("get", {}, "Show database quotas")
    {}

    void Config(TConfig& config) override {
        TDatabaseReadCommand::Config(config);
        config.Opts->AddLongOption("name", "Print only data-size-hard-quota or data-size-soft-quota as a number of bytes.")
            .RequiredArgument("NAME").StoreResult(&Quota)
            .ChoicesWithCompletion({{TString(HARD_QUOTA), "Hard data size quota"}, {TString(SOFT_QUOTA), "Soft data size quota"}});
    }

    int Run(TConfig& config) override {
        auto driver = CreateDriver(config);
        NCms::TCmsClient client(driver);
        const auto status = client.GetDatabaseStatus(TargetDatabase(config), FillSettings(NCms::TGetDatabaseStatusSettings())).GetValueSync();
        NStatusHelpers::ThrowOnErrorOrPrintIssues(status);
        const auto& quotas = status.GetDatabaseQuotas();
        if (Quota == HARD_QUOTA) {
            Cout << quotas.DataSizeHardQuota << Endl;
        } else if (Quota == SOFT_QUOTA) {
            Cout << quotas.DataSizeSoftQuota << Endl;
        } else {
            Ydb::Cms::DatabaseQuotas proto;
            quotas.SerializeTo(proto);
            if (OutputFormat == EDataFormat::Json) {
                return PrintProtoJsonBase64(proto, Cout);
            } else {
                PrintQuotas(proto);
            }
        }
        return EXIT_SUCCESS;
    }

private:
    TString Quota;
};

template <typename TSettings, typename TSend>
void ExecuteDatabaseWrite(TSettings settings, TSend send) {
    // Retry only the write. Re-reading the generation or rebuilding a quota patch
    // after a lost reply would turn a retry into a different operation.
    settings.IdempotencyKey(std::string(CreateGuidAsString()));
    const auto deadline = TDeadline::AfterDuration(settings.ClientTimeout_);
    settings.Deadline(deadline);
    auto retry = IRetryPolicy<EStatus>::GetExponentialBackoffPolicy(
        [](EStatus status) {
            switch (status) {
                case EStatus::TRANSPORT_UNAVAILABLE:
                case EStatus::CLIENT_DEADLINE_EXCEEDED:
                    return ERetryErrorClass::ShortRetry;
                case EStatus::UNAVAILABLE:
                case EStatus::OVERLOADED:
                    return ERetryErrorClass::LongRetry;
                default:
                    return ERetryErrorClass::NoRetry;
            }
        }, TDuration::MilliSeconds(100), TDuration::MilliSeconds(500),
        TDuration::Seconds(2), /* maxRetries */ 2)->CreateRetryState();

    auto status = send(settings).GetValueSync();
    while (const auto delay = retry->GetNextRetryDelay(status.GetStatus())) {
        if (deadline <= TDeadline::AfterDuration(*delay)) {
            break;
        }
        Sleep(*delay);
        if (deadline <= TDeadline::Now()) {
            break;
        }
        status = send(settings).GetValueSync();
    }
    NStatusHelpers::ThrowOnErrorOrPrintIssues(status);
}

class TDatabaseCreate final : public TDatabaseCommand {
public:
    enum class EType {
        Dedicated,
        Shared,
        Serverless,
    };

    TDatabaseCreate(EType type, const TString& name, const TString& description)
        : TDatabaseCommand(name, {}, description, EScope::NewDatabase)
        , Type(type)
    {}

    void Config(TConfig& config) override {
        TDatabaseCommand::Config(config);
        if (Type == EType::Serverless) {
            config.Opts->AddLongOption("shared-database-path", "Absolute path to the running shared database providing resources.")
                .Required().RequiredArgument("PATH").StoreResult(&SharedDatabasePath)
                .CompletionArgHelp("Absolute path to a shared database")
                .Completer(DatabasePathCompleter());
        } else {
            config.Opts->AddLongOption("storage-units", "Number of storage groups to allocate, e.g. ssd:2. Repeat for different kinds.")
                .Required().RequiredArgument("KIND:COUNT").AppendTo(&Storage)
                .CompletionArgHelp("Storage kind and group count, e.g. ssd:2")
                .Completer(NLastGetopt::NComp::Choice({}));
        }
        if (Type == EType::Dedicated) {
            config.Opts->AddLongOption("no-tx", "Do not initialize transaction services.")
                .StoreTrue(&NoTx);
        }
        config.Opts->AddLongOption("attribute", "Set an attribute on the new database. Repeat for multiple attributes.")
            .RequiredArgument("KEY=VALUE").AppendTo(&Attributes);
        AddQuotaOptions(config, HardQuota, SoftQuota);
    }

    int Run(TConfig& config) override {
        Ydb::Cms::CreateDatabaseRequest request;
        if (Type == EType::Serverless) {
            if (!SharedDatabasePath.StartsWith('/')) {
                throw TMisuseException() << "An absolute path to the shared database is required for serverless creation.";
            }
            request.mutable_serverless_resources()->set_shared_database_path(SharedDatabasePath);
        } else {
            auto* resources = Type == EType::Shared ? request.mutable_shared_resources() : request.mutable_resources();
            ParseStorageUnits(Storage, *resources->mutable_storage_units());
            ValidateStorageCounts(resources->storage_units());
        }
        for (const auto& attribute : Attributes) {
            TStringBuf key, value;
            if (!TStringBuf(attribute).TrySplit('=', key, value) || key.empty()) {
                throw TMisuseException() << "--attribute expects KEY=VALUE with a nonempty key.";
            }
            if (!request.mutable_attributes()->insert({TString(key), TString(value)}).second) {
                throw TMisuseException() << "Attribute '" << key << "' was specified more than once.";
            }
        }
        if (NoTx) {
            request.mutable_options()->set_disable_tx_service(true);
        }
        if (const auto quotas = ParseQuotaOptions(config, HardQuota, SoftQuota)) {
            quotas.Apply(*request.mutable_database_quotas());
        }
        auto driver = CreateDriver(config);
        NCms::TCmsClient client(driver);
        ExecuteDatabaseWrite(FillSettings(NCms::TCreateDatabaseSettings(request)), [&](const auto& settings) {
            return client.CreateDatabase(TargetDatabase(config), settings);
        });
        return EXIT_SUCCESS;
    }

private:
    const EType Type;
    TVector<TString> Storage;
    TVector<TString> Attributes;
    bool NoTx = false;
    TString SharedDatabasePath;
    TString HardQuota;
    TString SoftQuota;
};

class TDatabaseRemove final : public TDatabaseCommand {
public:
    TDatabaseRemove()
        : TDatabaseCommand("remove", {}, "Remove a database and all its data", EScope::ExplicitTarget)
    {}

    bool Prompt(TConfig& config) override {
        if (config.AssumeYes) {
            return true;
        }
        const TString prompt = TStringBuilder() << "Remove database '" << TargetDatabase(config) << "' and all its data?";
        return AskYesOrNo(prompt, false);
    }

    int Run(TConfig& config) override {
        auto driver = CreateDriver(config);
        NCms::TCmsClient client(driver);
        // The connection database may be the one being removed. Polling GetOperation
        // through it can fail after a successful removal.
        auto settings = FillSettings(NCms::TRemoveDatabaseSettings());
        settings.UseSyncMode();
        const auto status = client.RemoveDatabase(TargetDatabase(config), settings).GetValueSync();
        NStatusHelpers::ThrowOnErrorOrPrintIssues(status);
        return EXIT_SUCCESS;
    }
};

class TDatabaseAlterCommand : public TDatabaseCommand {
public:
    using TDatabaseCommand::TDatabaseCommand;

    void Config(TConfig& config) override {
        TDatabaseCommand::Config(config);
        config.Opts->AddLongOption("expected-generation", "Apply only if the generation from 'admin database status' still matches.")
            .RequiredArgument("N").StoreResult(&ExpectedGeneration);
    }

    void Parse(TConfig& config) override {
        TDatabaseCommand::Parse(config);
        if (config.ParseResult->Has("expected-generation")) {
            Generation = ParseNumber(ExpectedGeneration, "expected generation");
        }
    }

protected:
    int Execute(TConfig& config, Ydb::Cms::AlterDatabaseRequest& request, const TQuotaPatch& quotas = {}) {
        auto driver = CreateDriver(config);
        NCms::TCmsClient client(driver);
        const auto& path = TargetDatabase(config);
        const bool removing = request.storage_units_to_remove_size() != 0;
        // CMS remembers only the last AlterDatabase idempotency key per database.
        // If a reply is lost, another alter can replace our key before we retry.
        // Read the generation once and reuse it on every attempt so CMS rejects
        // a stale retry instead of applying the same storage change twice.
        Ydb::Cms::GetDatabaseStatusResult before;
        const auto initial = client.GetDatabaseStatus(path, FillSettings(NCms::TGetDatabaseStatusSettings())).GetValueSync();
        NStatusHelpers::ThrowOnErrorOrPrintIssues(initial);
        if (!initial.GetGeneration()) {
            throw yexception() << "The server did not report a database generation. Cannot safely update the database.";
        }
        if (Generation && *Generation != initial.GetGeneration()) {
            throw yexception() << "Database generation is " << initial.GetGeneration() << ", expected " << *Generation << ".";
        }
        initial.SerializeTo(before);
        request.set_generation(before.generation());
        if (quotas) {
            // AlterDatabase replaces the entire quota message. Preserve fields the user didn't set.
            request.mutable_database_quotas()->CopyFrom(before.database_quotas());
            quotas.Apply(*request.mutable_database_quotas());
        } else if (!removing) {
            const auto& resources = before.has_required_shared_resources()
                ? before.required_shared_resources() : before.required_resources();
            ValidateStorageCounts(request.storage_units_to_add(), resources.storage_units());
        }
        ExecuteDatabaseWrite(FillSettings(NCms::TAlterDatabaseSettings(request)), [&](const auto& settings) {
            return client.AlterDatabase(path, settings);
        });
        if (removing) {
            // Older servers acknowledge AlterDatabase but ignore storage_units_to_remove.
            // Verify requested counts; physically releasing groups is asynchronous.
            const auto current = client.GetDatabaseStatus(path, FillSettings(NCms::TGetDatabaseStatusSettings())).GetValueSync();
            if (!current.IsSuccess()) {
                Cerr << "The server accepted the request, but verification failed. Check database status before retrying." << Endl;
                NStatusHelpers::ThrowOnErrorOrPrintIssues(current);
            }
            Ydb::Cms::GetDatabaseStatusResult after;
            current.SerializeTo(after);
            VerifyStorageRemoval(request, before, after);
        }
        return EXIT_SUCCESS;
    }

private:
    TString ExpectedGeneration;
    std::optional<ui64> Generation;
};

class TDatabaseQuotasSet final : public TDatabaseAlterCommand {
public:
    TDatabaseQuotasSet()
        : TDatabaseAlterCommand("set", {}, "Change data size quotas, preserving unspecified quotas")
    {}

    void Config(TConfig& config) override {
        TDatabaseAlterCommand::Config(config);
        AddQuotaOptions(config, HardQuota, SoftQuota);
    }

    int Run(TConfig& config) override {
        const auto quotas = ParseQuotaOptions(config, HardQuota, SoftQuota);
        if (!quotas) {
            throw TMisuseException() << "Specify at least one of --data-size-hard-quota or --data-size-soft-quota.";
        }
        Ydb::Cms::AlterDatabaseRequest request;
        return Execute(config, request, quotas);
    }

private:
    TString HardQuota;
    TString SoftQuota;
};

class TDatabaseStorageUnits final : public TDatabaseAlterCommand {
public:
    enum class EAction {
        Add,
        Remove,
    };

    explicit TDatabaseStorageUnits(EAction action)
        : TDatabaseAlterCommand(action == EAction::Add ? "add" : "remove", {},
            action == EAction::Add ? "Add storage groups to a dedicated or shared database"
                                   : "Remove storage groups from a dedicated database")
        , Action(action)
    {}

    void Config(TConfig& config) override {
        TDatabaseAlterCommand::Config(config);
        config.SetFreeArgsNum(1, NLastGetopt::TOpts::UNLIMITED_ARGS);
        SetFreeArgTitle(0, "KIND:COUNT", Action == EAction::Add
            ? "Storage groups to add, e.g. ssd:2 hdd:1. Shared databases can only expand existing pools."
            : "Storage groups to remove, e.g. ssd:2 hdd:1. At least one group must remain in each pool.");
        auto& opts = config.Opts->GetOpts();
        for (auto* spec : {&opts.GetFreeArgSpec(0), &opts.GetTrailingArgSpec()}) {
            spec->CompletionArgHelp("Storage kind and group count, e.g. ssd:2")
                .Completer(NLastGetopt::NComp::Choice({}));
        }
    }

    int Run(TConfig& config) override {
        Ydb::Cms::AlterDatabaseRequest request;
        auto* units = Action == EAction::Add ? request.mutable_storage_units_to_add() : request.mutable_storage_units_to_remove();
        ParseStorageUnits(config.ParseResult->GetFreeArgs(), *units);
        return Execute(config, request);
    }

private:
    const EAction Action;
};

} // anonymous namespace

void AddDatabaseManagementCommands(TClientCommandTree& database) {
    database.AddCommand(std::make_unique<TDatabaseList>());
    database.AddCommand(std::make_unique<TDatabaseOptions>());
    database.AddCommand(std::make_unique<TDatabaseStatus>());
    database.AddCommand(std::make_unique<TDatabaseRemove>());

    auto create = std::make_unique<TClientCommandTree>("create", std::initializer_list<TString>{}, "Create a database");
    create->AddCommand(std::make_unique<TDatabaseCreate>(TDatabaseCreate::EType::Dedicated, "dedicated", "Create a database with dedicated resources"));
    create->AddCommand(std::make_unique<TDatabaseCreate>(TDatabaseCreate::EType::Shared, "shared", "Create a database that provides resources to serverless databases"));
    create->AddCommand(std::make_unique<TDatabaseCreate>(TDatabaseCreate::EType::Serverless, "serverless", "Create a database using resources of a shared database"));
    database.AddCommand(std::move(create));

    auto storage = std::make_unique<TClientCommandTree>("storage-units", std::initializer_list<TString>{}, "Change the number of storage groups");
    storage->AddCommand(std::make_unique<TDatabaseStorageUnits>(TDatabaseStorageUnits::EAction::Add));
    storage->AddCommand(std::make_unique<TDatabaseStorageUnits>(TDatabaseStorageUnits::EAction::Remove));
    database.AddCommand(std::move(storage));

    auto quotas = std::make_unique<TClientCommandTree>("quotas", std::initializer_list<TString>{}, "Manage database quotas");
    quotas->AddCommand(std::make_unique<TDatabaseQuotasGet>());
    quotas->AddCommand(std::make_unique<TDatabaseQuotasSet>());
    database.AddCommand(std::move(quotas));
}

} // namespace NYdb::NConsoleClient
