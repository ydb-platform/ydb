#include "analysis.h"

#include <ydb/core/protos/kqp_replay.pb.h>
#include <google/protobuf/util/json_util.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/resource/resource.h>

#include <util/datetime/base.h>
#include <util/generic/list.h>
#include <util/stream/file.h>
#include <util/string/hex.h>
#include <util/system/env.h>
#include <util/system/shellcommand.h>

#include <openssl/sha.h>
#include <chrono>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <unistd.h>

namespace NQueryReplay {
namespace {

using TClock = std::chrono::steady_clock;

void WaitFor(int fd, short events, TClock::time_point deadline) {
    pollfd descriptor{fd, events, 0};
    while (true) {
        const auto ms = std::chrono::ceil<std::chrono::milliseconds>(deadline - TClock::now()).count();
        Y_ENSURE(ms > 0, "Python analysis timed out");
        const int result = poll(&descriptor, 1, Min<i64>(ms, Max<int>()));
        if (result == 0 || (result < 0 && errno == EINTR)) {
            continue;
        }
        Y_ENSURE(result > 0 && (descriptor.revents & events), "Python analysis worker disconnected");
        return;
    }
}

} // namespace

void TAnalysisConfig::AddScript(TStringBuf assignment) {
    TStringBuf name, path;
    Y_ENSURE(assignment.TrySplit('=', name, path) && name && path, "Expected --analysis-script NAME=PATH");
    for (const auto& script : Scripts) {
        Y_ENSURE(script.Name != name, "Duplicate analysis name: " << name);
    }
    const auto source = TFileInput(TString(path)).ReadAll();
    unsigned char hash[SHA256_DIGEST_LENGTH];
    SHA256(reinterpret_cast<const unsigned char*>(source.data()), source.size(), hash);
    Scripts.push_back({TString(name), TString(path), HexEncode(hash, sizeof(hash))});
}

TAnalysisWorker::TAnalysisWorker(const TAnalysisConfig& config)
    : Config(config)
{
    // A worker exiting during a large write must only fail this analysis.
    signal(SIGPIPE, SIG_IGN);
}

TAnalysisWorker::~TAnalysisWorker() {
    if (Process) {
        // Allow normal interpreter shutdown on EOF, but bound script exit handlers.
        Process->GetInputHandle().Close();
        const auto deadline = TClock::now() + std::chrono::milliseconds(250);
        while (Process->GetStatus() == TShellCommand::SHELL_RUNNING && TClock::now() < deadline) {
            Sleep(TDuration::MilliSeconds(10));
        }
    }
    Stop();
}

void TAnalysisWorker::Start() {
    TShellCommandOptions options;
    options.SetUseShell(false).SetDetachSession(true).SetCloseAllFdsOnExec(true)
        .SetAsync(true).SetLatency(10).PipeInput().PipeOutput().SetInheritError(true);
    options.Environment["PATH"] = GetEnv("PATH", "/usr/bin:/bin");
    TList<TString> args{"--", Config.Interpreter, "-I", "-u", "-c", NResource::Find("query_replay/analysis_worker.py")};
    Process = MakeHolder<TShellCommand>("/usr/bin/env", args, options);
    Process->Run();
    const int fd = Process->GetInputHandle();
    Y_ENSURE(fd >= 0 && fcntl(fd, F_SETFL, O_NONBLOCK) != -1, "Cannot configure Python analysis pipe");
}

void TAnalysisWorker::Stop() {
    if (Process) {
        try {
            Process->Terminate(SIGKILL);
        } catch (const std::exception&) {
            // The child may already have exited between the status check and kill.
        }
        Process->Wait();
        Process.Reset();
    }
}

NJson::TJsonValue TAnalysisWorker::Exchange(const NJson::TJsonValue& request) {
    // Include both directions in the deadline. A hung worker might not even read stdin.
    const auto deadline = TClock::now() + std::chrono::seconds(Config.TimeoutSeconds);
    const int input = Process->GetInputHandle();
    const int output = Process->GetOutputHandle();
    const auto line = NJson::WriteJson(request, false) + "\n";
    TStringBuf pending(line);
    while (pending) {
        WaitFor(input, POLLOUT, deadline);
        const auto written = write(input, pending.data(), pending.size());
        if (written < 0 && (errno == EINTR || errno == EAGAIN)) {
            continue;
        }
        Y_ENSURE(written > 0, "Cannot write to Python analysis worker");
        pending.Skip(written);
    }

    TString reply;
    while (!reply.EndsWith('\n')) {
        WaitFor(output, POLLIN, deadline);
        char buffer[8192];
        const auto count = read(output, buffer, sizeof(buffer));
        if (count < 0 && errno == EINTR) {
            continue;
        }
        Y_ENSURE(count > 0, "Cannot read from Python analysis worker");
        reply.append(buffer, count);
        Y_ENSURE(reply.size() <= 1024 * 1024 + 1, "Python analysis result exceeds 1 MiB");
    }
    NJson::TJsonValue result;
    Y_ENSURE(NJson::ReadJsonTree(reply, &result) && result["analysis_status"].IsString(),
        "Invalid Python analysis response");
    return result;
}

TVector<NJson::TJsonValue> TAnalysisWorker::Analyze(
    TStringBuf queryId, TStringBuf status, const NKikimrKqp::TQueryReplay* replay, TStringBuf newPlan)
{
    NJson::TJsonValue context;
    context["version"] = 1;
    context["query_id"] = queryId;
    context["replay_status"] = status;
    context["new_plan"] = newPlan;

    TVector<NJson::TJsonValue> rows;
    for (const auto& script : Config.Scripts) {
        const auto started = TClock::now();
        NJson::TJsonValue row;
        try {
            NJson::TJsonValue request;
            // Send the full message (including QueryPlan) once, or again after a restart.
            if (rows.empty() || !Process) {
                if (replay && !context.Has("replay_message")) {
                    google::protobuf::util::JsonPrintOptions options;
                    options.preserve_proto_field_names = true;
                    TString json;
                    const auto result = google::protobuf::util::MessageToJsonString(*replay, &json, options);
                    Y_ENSURE(result.ok(), "Cannot encode replay message for analysis: " << result.ToString());
                    context["replay_message"] = std::move(json);
                }
                request["context"] = context;
            }
            request["path"] = script.Path;
            request["hash"] = script.Hash;
            if (!Process) {
                Start();
            }
            row = Exchange(request);
        } catch (const std::exception& e) {
            Stop();
            row["analysis_status"] = "error";
            row["error"] = e.what();
        }
        row["duration_us"] = std::chrono::duration_cast<std::chrono::microseconds>(TClock::now() - started).count();
        row["query_id"] = queryId;
        row["replay_status"] = status;
        row["analysis_name"] = script.Name;
        row["script_hash"] = script.Hash;
        rows.push_back(std::move(row));
    }
    return rows;
}

} // namespace NQueryReplay
