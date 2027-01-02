#include "query_replay.h"

#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/executor_pool_basic.h>
#include <ydb/library/actors/core/scheduler_basic.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/util/should_continue.h>

#include <library/cpp/getopt/last_getopt.h>
#include <util/generic/xrange.h>


void TQueryReplayConfig::ParseConfig(int argc, const char** argv) {
    NLastGetopt::TOpts opts = NLastGetopt::TOpts::Default();

    opts.AddLongOption("cluster", "YT cluster").StoreResult(&Cluster);
    opts.AddLongOption("src-path", "Source table path").StoreResult(&SrcPath);
    opts.AddLongOption("dst-path", "Target table path").StoreResult(&DstPath);
    opts.AddLongOption("core-table-path", "Core table path").StoreResult(&CoreTablePath);
    opts.AddLongOption("threads", "Number of ActorSystem threads").StoreResult(&ActorSystemThreadsCount);
    opts.AddLongOption("udf-file", "UDFS to load").AppendTo(&UdfFiles);
    opts.AddLongOption("query", "Single binary protobuf or legacy JSON replay file").StoreResult(&QueryFile);
    opts.AddLongOption("analysis-script", "Trusted Python analysis script (repeatable)")
        .RequiredArgument("NAME=PATH").Handler1T<TString>([this](const TString& value) {
            Analysis.AddScript(value);
        });
    opts.AddLongOption("analysis-dst", "YT table for per-script results").StoreResult(&AnalysisDst);
    opts.AddLongOption("analysis-image", "YT job image with Python and script dependencies").StoreResult(&AnalysisImage);
    opts.AddLongOption("analysis-interpreter", "Python 3 executable on the worker").StoreResult(&Analysis.Interpreter);
    opts.AddLongOption("analysis-timeout", "Seconds per analysis, including worker startup (default 30)")
        .StoreResult(&Analysis.TimeoutSeconds);
    opts.AddLongOption("feature-flag", "Override a TFeatureFlags field (repeatable)")
        .RequiredArgument("Name=Value").Handler1T<TString>([this](const TString& value) {
            Overrides.SetFeatureFlag(value);
        });
    opts.AddLongOption("table-service-flag", "Override a TTableServiceConfig field (repeatable, dotted paths allowed)")
        .RequiredArgument("Name=Value").Handler1T<TString>([this](const TString& value) {
            Overrides.SetTableServiceFlag(value);
        });
    opts.AddLongOption("log-level", "Yql log level").StoreResult(&YqlLogLevel);
    opts.AddLongOption("antlr4-parser-ambiguity-error", "Check queries ambiguity").NoArgument().SetFlag(&Antlr4ParserIsAmbiguityError);

    NLastGetopt::TOptsParseResult parseResult(&opts, argc, argv);
    Y_ENSURE(Analysis.TimeoutSeconds && Analysis.Interpreter, "Analysis requires a positive timeout and an interpreter");
    if (QueryFile) {
        Y_ENSURE(!AnalysisDst && !AnalysisImage, "--analysis-dst and --analysis-image are YT-only");
    } else if (!Analysis.Scripts.empty()) {
        Y_ENSURE(AnalysisDst && AnalysisDst != DstPath && AnalysisDst != SrcPath,
            "YT analysis requires a distinct --analysis-dst table");
    } else {
        Y_ENSURE(!AnalysisDst && !AnalysisImage, "YT analysis options require --analysis-script");
    }
}

THolder<TActorSystemSetup> BuildActorSystemSetup(ui32 threads, ui32 pools) {
    Y_ABORT_UNLESS(threads > 0 && threads < 100);
    Y_ABORT_UNLESS(pools > 0 && pools < 10);

    auto setup = MakeHolder<TActorSystemSetup>();

    setup->NodeId = 1;

    setup->ExecutorsCount = pools;
    setup->Executors.Reset(new TAutoPtr<IExecutorPool>[pools]);
    for (ui32 idx : xrange(pools)) {
        setup->Executors[idx] = new TBasicExecutorPool(idx, threads, 50);
    }

    setup->Scheduler = new TBasicSchedulerThread(TSchedulerConfig(512, 0));

    return setup;
}
