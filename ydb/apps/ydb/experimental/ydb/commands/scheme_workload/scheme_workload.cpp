#include "scheme_workload.h"
#include "client.h"

#include <ydb/public/lib/ydb_cli/commands/ydb_command.h>
#include <ydb/public/lib/ydb_cli/common/duration.h>
#include <ydb/public/lib/ydb_cli/common/interruptable.h>

#include <library/cpp/time_provider/monotonic.h>

#include <util/generic/scope.h>
#include <util/stream/file.h>

#include <algorithm>
#include <exception>

namespace NYdb::NConsoleClient {
namespace {

class TCommandSchemeWorkloadAction final : public TYdbCommand, private TInterruptableCommand {
public:
    TCommandSchemeWorkloadAction(bool init, const std::optional<TString>& parentPath)
        : TYdbCommand(init ? "init" : "run", {}, init ? "Create initial_count tables and topics"
            : "Run schema operations on tables and topics.\n"
              "Explicit in-flight limits enable only the specified operations (total limit: 256).\n"
              "By default, CREATE and ALTER each allow one in-flight operation, including column and consumer drops.")
        , Init_(init)
        , ParentPath_(parentPath)
    {}

    void Config(TConfig& config) override {
        TYdbCommand::Config(config);
        config.SetFreeArgsNum(0);
        config.Opts->AddLongOption('f', "config-file", "Optional workload YAML configuration file.")
            .RequiredArgument("PATH").StoreResult(&ConfigPath_);
        config.Opts->AddLongOption("path", "Workload directory relative to the database, overriding YAML.")
            .RequiredArgument("PATH").StoreResult(&Overrides_.Path);
        config.Opts->AddLongOption("table-count", "Target number of tables.")
            .RequiredArgument("N").StoreResult(&Overrides_.TableCount);
        config.Opts->AddLongOption("topic-count", "Target number of topics.")
            .RequiredArgument("N").StoreResult(&Overrides_.TopicCount);
        config.Opts->AddLongOption("table-partitions", "Initial partitions per table.")
            .RequiredArgument("N").StoreResult(&Overrides_.TablePartitions);
        config.Opts->AddLongOption("topic-partitions", "Initial partitions per topic.")
            .RequiredArgument("N").StoreResult(&Overrides_.TopicPartitions);
        config.Opts->AddLongOption('t', "threads", "Number of workload threads for preparing and starting operations.")
            .DefaultValue(NYdbWorkload::NScheme::DEFAULT_WORKLOAD_THREADS).StoreResult(&Threads_);
        if (Init_) {
            config.Opts->AddLongOption("max-in-flight", "Maximum concurrent CREATE operations across tables and topics (default: YAML CREATE limit or 1).")
                .RequiredArgument("N").StoreResult(&Overrides_.CreateMaxInFlight);
        } else {
            config.Opts->AddLongOption("create-max-in-flight", "Maximum concurrent table and topic creations.")
                .RequiredArgument("N").StoreResult(&Overrides_.CreateMaxInFlight);
            config.Opts->AddLongOption("alter-max-in-flight", "Maximum concurrent ALTER operations, including column and consumer drops.")
                .RequiredArgument("N").StoreResult(&Overrides_.AlterMaxInFlight);
            config.Opts->AddLongOption("describe-max-in-flight", "Maximum concurrent table and topic descriptions.")
                .RequiredArgument("N").StoreResult(&Overrides_.DescribeMaxInFlight);
            config.Opts->AddLongOption("list-max-in-flight", "Maximum concurrent directory listings.")
                .RequiredArgument("N").StoreResult(&Overrides_.ListMaxInFlight);
            config.Opts->AddLongOption("duration", "Duration after schema validation (e.g. 30s or 5m). Plain numbers mean seconds.")
                .RequiredArgument("DURATION").DefaultValue("60s").StoreMappedResult(&Duration_, &ParseDurationSeconds);
        }
    }

    void Parse(TConfig& config) override {
        TClientCommand::Parse(config);
        if (ParentPath_) {
            if (Overrides_.Path && Overrides_.Path != ParentPath_) {
                throw TMisuseException() << "Conflicting --path values before and after the subcommand";
            }
            Overrides_.Path = ParentPath_;
        }
        const TString yaml = ConfigPath_ ? TFileInput(*ConfigPath_).ReadAll() : TString("{}");
        try {
            WorkloadConfig_ = NYdbWorkload::NScheme::ParseConfig(yaml, Overrides_);
        } catch (const std::exception& e) {
            throw TMisuseException() << "Invalid scheme workload configuration: " << e.what();
        }
        Y_ENSURE(Threads_ > 0 && Threads_ <= NYdbWorkload::NScheme::MAX_WORKLOAD_THREADS,
            "--threads must be in [1, " << NYdbWorkload::NScheme::MAX_WORKLOAD_THREADS << "]");
        if (!Init_ && Duration_ == TDuration::Zero()) {
            throw TMisuseException() << "--duration must be positive";
        }
    }

    int Run(TConfig& config) override {
        SetInterruptHandlers();
        Y_DEFER { ResetInterrupted(); };
        auto driver = CreateDriver(config);
        const ui64 concurrency = Init_ ? std::max(1u, WorkloadConfig_.CreateConcurrency) : WorkloadConfig_.TotalConcurrency();
        auto client = CreateSchemeWorkloadClient(driver, config.Database, std::max<ui64>(1, std::min<ui64>(concurrency, WorkloadConfig_.ObjectCount())));
        NYdbWorkload::NScheme::TRunner runner(WorkloadConfig_, *client, [] { return IsInterrupted(); }, Threads_);
        const auto started = TMonotonic::Now();
        const auto print = [&] {
            const auto counters = runner.Statistics();
            Cout << "Operation\tSucceeded" << Endl;
            for (size_t i = 0; i < counters.size(); ++i) {
                Cout << NYdbWorkload::NScheme::OperationName(static_cast<NYdbWorkload::NScheme::EOperation>(i)) << '\t' << counters[i] << Endl;
            }
            Cout << "ElapsedSeconds\t" << (TMonotonic::Now() - started).SecondsFloat() << Endl;
        };
        try {
            if (Init_) {
                runner.Init();
            } else {
                runner.Run(Duration_);
            }
        } catch (...) {
            print();
            throw;
        }
        print();
        return EXIT_SUCCESS;
    }

private:
    const bool Init_;
    const std::optional<TString>& ParentPath_;
    std::optional<TString> ConfigPath_;
    NYdbWorkload::NScheme::TConfigOverrides Overrides_;
    TDuration Duration_ = TDuration::Seconds(60);
    ui32 Threads_ = NYdbWorkload::NScheme::DEFAULT_WORKLOAD_THREADS;
    NYdbWorkload::NScheme::TConfig WorkloadConfig_;
};

} // namespace

TCommandWorkloadScheme::TCommandWorkloadScheme()
    : TClientCommandTree("scheme", {}, "Stress schema creation, alteration, description and directory listing")
{
    AddCommand(std::make_unique<TCommandSchemeWorkloadAction>(true, Path_));
    AddCommand(std::make_unique<TCommandSchemeWorkloadAction>(false, Path_));
}

void TCommandWorkloadScheme::Config(TConfig& config) {
    TClientCommandTree::Config(config);
    config.Opts->AddLongOption("path", "Workload directory relative to the database, overriding YAML.")
        .RequiredArgument("PATH").StoreResult(&Path_);
}

} // namespace NYdb::NConsoleClient
