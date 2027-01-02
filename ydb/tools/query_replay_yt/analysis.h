#pragma once

#include <library/cpp/json/json_value.h>
#include <util/generic/ptr.h>
#include <util/generic/vector.h>
#include <util/ysaveload.h>

class TShellCommand;
namespace NKikimrKqp {
class TQueryReplay;
}

namespace NQueryReplay {

struct TAnalysisScript {
    TString Name;
    TString Path;
    TString Hash;

    Y_SAVELOAD_DEFINE(Name, Path, Hash);
};

struct TAnalysisConfig {
    TVector<TAnalysisScript> Scripts;
    TString Interpreter = "python3";
    ui32 TimeoutSeconds = 30;

    void AddScript(TStringBuf assignment);

    Y_SAVELOAD_DEFINE(Scripts, Interpreter, TimeoutSeconds);
};

// One synchronous caller per mapper, outside the compilation actor system.
class TAnalysisWorker {
public:
    explicit TAnalysisWorker(const TAnalysisConfig& config);
    ~TAnalysisWorker();

    TVector<NJson::TJsonValue> Analyze(TStringBuf queryId, TStringBuf status, const NKikimrKqp::TQueryReplay* replay, TStringBuf newPlan);

private:
    void Start();
    void Stop();
    NJson::TJsonValue Exchange(const NJson::TJsonValue& request);

    const TAnalysisConfig& Config;
    THolder<TShellCommand> Process;
};

} // namespace NQueryReplay
