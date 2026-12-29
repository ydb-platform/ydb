#include "kqp_rbo_trace_output.h"
#include "kqp_rbo_trace.h"

#include "../kqp_rbo_context.h"
#include "../html_log/cpp/optimizer_trace_output.h"

#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/opt/rbo/html_log/monitor/kqp_rbo_monitor.h>

#include <util/generic/string.h>
#include <util/system/types.h>

#include <yql/essentials/utils/log/log.h>

#include <atomic>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

namespace NKikimr::NKqp {

using namespace NYql;

namespace {

std::atomic<ui64> RboTraceSeq = 0;

NRboMonitor::TDestination DestinationFor(const NRboMonitor::TCapture* capture) {
    if (capture) return capture->Destination;
    // The optimizer can also run outside the compilation actor.
    return NRboMonitor::TDestination::FromEnvironment();
}

std::string TraceTitle(const TRBOContext& ctx) {
    if (const auto& request = ctx.KqpCtx.UserRequestContext) {
        const std::string_view id(request->TraceId.data(), request->TraceId.size());
        if (id.starts_with("rbo:") && id.size() > 4 && id.size() <= 132) {
            return std::string(id.substr(4));
        }
    }
    return optimizer_trace::MakeDefaultTraceTitle();
}

optimizer_trace::TraceOutputOptions MakeRboTraceOutputOptions(const TString& output, ui64 traceSeq) {
    optimizer_trace::TraceOutputOptions options;
    options.output.assign(output.data(), output.size());
    options.fallbackSuffix = std::to_string(traceSeq);
    options.httpTitle = "RBO Trace";
    options.emptyHttpMessage = "RBO trace is not flushed yet. Refreshing...";
    options.httpThreadNamePrefix = "rbo-trace";
    return options;
}

} // anonymous namespace

bool TRBOTraceOutput::Requested(TCompileTrace* trace) {
    return DestinationFor(dynamic_cast<const NRboMonitor::TCapture*>(trace)).Enabled();
}

TRBOTraceOutput::TRBOTraceOutput(TRBOContext& ctx) {
    auto* capture = dynamic_cast<NRboMonitor::TCapture*>(ctx.GetCompileTrace());
    const auto destination = DestinationFor(capture);
    if (!destination.Enabled()) return;

    auto options = MakeRboTraceOutputOptions(destination.File, ++RboTraceSeq);
    if (destination.Preview) {
        auto owner = TIntrusivePtr<NRboMonitor::TCapture>(capture);
        options.observer = [owner](optimizer_trace::TraceEvent event, std::string_view block) {
            return owner->Append(event, block);
        };
    }
    Output = std::make_unique<optimizer_trace::TraceOutput>(std::move(options));
    if (!Output->isOpen()) {
        YQL_CLOG(WARN, CoreDq) << "Failed to prepare new RBO HTML trace log: "
                               << Output->error();
        return;
    }

    if (!Output->httpMode() && Output->output().find(".fallback.") != std::string::npos) {
        YQL_CLOG(WARN, CoreDq) << "Writing RBO trace to " << Output->output();
    }
    if (Output->httpMode()) {
        YQL_CLOG(WARN, CoreDq) << "Serving new RBO HTML trace log at "
                               << Output->traceUrl();
    }

    auto started = Output->begin(MakeHtmlTraceMetadata(TraceTitle(ctx)));
    if (!started) {
        YQL_CLOG(WARN, CoreDq) << "Failed to start RBO trace: " << started.error;
        return;
    }
    Log = &ctx.TraceLog;
    Log->Configure([this](const std::string& stage, optimizer_trace::Tile tile) {
        const auto result = Output->submit(stage, std::move(tile));
        if (!result) {
            YQL_CLOG(WARN, CoreDq) << "Stopped recording RBO trace to " << Output->output() << ": " << result.error;
        }
        return static_cast<bool>(result);
    }, destination.ForceTypes);
    if (capture && !capture->Query.empty()) {
        Log->SetQueryText(std::string(capture->Query.data(), capture->Query.size()));
    }
}

TRBOTraceOutput::~TRBOTraceOutput() {
    if (Log) Log->Configure({});
}

void TRBOTraceOutput::Flush() {
    if (!Output || !Output->isOpen()) {
        return;
    }

    auto result = Output->finish();
    if (!result) {
        YQL_CLOG(WARN, CoreDq) << "Failed to flush new RBO HTML trace log: "
                               << result.error;
    }
    if (Log) {
        Log->Configure({});
        Log = nullptr;
    }
}

} // namespace NKikimr::NKqp
