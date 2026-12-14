#include "state.h"
#include <ydb/library/yverify_stream/yverify_stream.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/json/json_reader.h>
#include <util/stream/file.h>

namespace NYdbWorkload {

TGeneratorStateProcessor::TGeneratorStateProcessor(const TFsPath& path, bool clear)
    : Path(path)
{
    if (Path.IsDefined()) {
        TmpPath = path.Parent() / ("~" + path.Basename());
        if (!Path.Parent().Exists()) {
            Path.Parent().MkDirs();
        }
    }
    if (Path.Exists()) {
        if (clear) {
            Path.ForceDelete();
        } else {
            Load();
        }
    }
}

void TGeneratorStateProcessor::FinishPortion(const TString& source, ui64 from, ui64 size) {
    bool needSave;
    {
        auto g = Guard(Lock);
        needSave = StateImpl[source].FinishPortion(from, size, State[source].Position);
    }
    if (needSave && Path.IsDefined()) {
        auto g = Guard(SaveLock);
        // Take the snapshot after acquiring the writer lock so saves cannot regress.
        Save(GetState());
    }
}

TGeneratorStateProcessor::TState TGeneratorStateProcessor::GetState() const {
    auto g = Guard(Lock);
    return State;
}

std::optional<ui64> TGeneratorStateProcessor::GetPosition(const TString& source) const {
    auto g = Guard(Lock);
    if (const auto it = State.find(source); it != State.end()) {
        return it->second.Position;
    }
    return std::nullopt;
}

bool TGeneratorStateProcessor::TSourceStateImpl::FinishPortion(ui64 from, ui64 size, ui64& position) {
    auto i = FinishedPortions.begin();
    while (i != FinishedPortions.end() && i->first < from) {
         ++i;
    }
    FinishedPortions.emplace(i, TSourcePortion{from, size});
    bool result = false;
    while (!FinishedPortions.empty() && FinishedPortions.front().first < position) {
        FinishedPortions.pop_front();
    }
    while (!FinishedPortions.empty() && FinishedPortions.front().first == position) {
        result = true;
        position += FinishedPortions.front().second;
        FinishedPortions.pop_front();
    }
    return result;
}

void TGeneratorStateProcessor::Load() {
    TFileInput fi(Path);
    NJson::TJsonValue root;
    if (NJson::ReadJsonTree(&fi, &root)) {
        for (const auto& [source, state]: root["sources"].GetMap()) {
            auto& st = State[source];
            st.Position = state["position"].GetUIntegerRobust();
        }
    }
}

void TGeneratorStateProcessor::Save(const TState& snapshot) const {
    if (!snapshot.empty()) {
        NJson::TJsonValue root;
        for (const auto& [source, state]: snapshot) {
            root["sources"][source]["position"] = state.Position;
        }
        {
            TFileOutput fo(TmpPath);
            NJson::WriteJson(&fo, &root, true, true, false);
        }
        TmpPath.RenameTo(Path);
    }
}

}
