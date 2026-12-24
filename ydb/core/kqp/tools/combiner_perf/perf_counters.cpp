#include "perf_counters.h"

#include <util/generic/scope.h>
#include <util/stream/output.h>
#include <util/system/error.h>

#if defined(_linux_)
#include <linux/perf_event.h>
#include <sys/ioctl.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <fstream>
#include <limits>
#include <sstream>
#include <string>
#endif

namespace NKikimr::NMiniKQL {
namespace {

#if defined(_linux_)
void WarnSystemError(const char* operation) {
    const int error = errno;
    Cerr << "Warning: internal perf counters: " << operation << ": " << LastSystemErrorText(error)
         << "; resultCycles/resultInsns will be zero" << Endl;
}

bool HasPerfAncestor() {
    pid_t pid = getppid();
    for (unsigned depth = 0; pid > 1 && depth < 32; ++depth) {
        std::ifstream input("/proc/" + std::to_string(pid) + "/stat");
        std::string stat;
        if (!std::getline(input, stat)) {
            break;
        }
        const auto begin = stat.find('(');
        const auto end = stat.rfind(')');
        if (begin == std::string::npos || end == std::string::npos || end <= begin) {
            break;
        }
        if (stat.substr(begin + 1, end - begin - 1) == "perf") {
            return true;
        }
        std::istringstream fields(stat.substr(end + 1));
        char state;
        pid_t parent;
        if (!(fields >> state >> parent) || parent == pid) {
            break;
        }
        pid = parent;
    }
    return false;
}

TFileHandle OpenCounter(ui64 event, int groupFd) {
    perf_event_attr attr = {};
    attr.type = PERF_TYPE_HARDWARE;
    attr.size = sizeof(attr);
    attr.config = event;
    attr.disabled = 1;
    attr.exclude_kernel = 1;
    attr.exclude_hv = 1;
    attr.read_format = PERF_FORMAT_GROUP | PERF_FORMAT_ID |
        PERF_FORMAT_TOTAL_TIME_ENABLED | PERF_FORMAT_TOTAL_TIME_RUNNING;
    const int fd = syscall(SYS_perf_event_open, &attr, 0, -1, groupFd, PERF_FLAG_FD_CLOEXEC);
    if (fd < 0) {
        WarnSystemError(event == PERF_COUNT_HW_CPU_CYCLES ? "opening cycles" : "opening instructions");
    }
    return TFileHandle(fd);
}
#endif

} // namespace

TPerfCounters::TPerfCounters() {
#if defined(_linux_)
    if (HasPerfAncestor()) {
        Cerr << "Warning: perf found in the parent process chain; internal and external events share PMU slots"
             << " and may be multiplexed; external counts also include measurement overhead" << Endl;
    }
    GroupFd_ = OpenCounter(PERF_COUNT_HW_CPU_CYCLES, -1);
    if (!GroupFd_.IsOpen()) {
        return;
    }
    InstructionsFd_ = OpenCounter(PERF_COUNT_HW_INSTRUCTIONS, GroupFd_);
    if (!InstructionsFd_.IsOpen()) {
        GroupFd_.Close();
        return;
    }
    if (ioctl(GroupFd_, PERF_EVENT_IOC_ID, &CyclesId_) < 0 ||
        ioctl(InstructionsFd_, PERF_EVENT_IOC_ID, &InstructionsId_) < 0) {
        WarnSystemError("reading event IDs");
        InstructionsFd_.Close();
        GroupFd_.Close();
    }
#else
    Cerr << "Warning: internal perf counters require Linux; resultCycles/resultInsns will be zero" << Endl;
#endif
}

void TPerfCounters::Start() {
#if defined(_linux_)
    if (GroupFd_.IsOpen()) {
        if (ioctl(GroupFd_, PERF_EVENT_IOC_ENABLE, PERF_IOC_FLAG_GROUP) < 0) {
            WarnSystemError("enabling events");
            InstructionsFd_.Close();
            GroupFd_.Close();
            return;
        }
        Active_ = true;
    }
#endif
}

void TPerfCounters::Stop(TRunResult::TExecutionStats& stats) {
    stats.Cycles = 0;
    stats.Instructions = 0;
#if defined(_linux_)
    if (!Active_) {
        return;
    }
    Active_ = false;
    Y_DEFER {
        InstructionsFd_.Close();
        GroupFd_.Close();
    };
    if (ioctl(GroupFd_, PERF_EVENT_IOC_DISABLE, PERF_IOC_FLAG_GROUP) < 0) {
        WarnSystemError("disabling events");
        return;
    }
    struct TReadResult {
        ui64 Count;
        ui64 TimeEnabled;
        ui64 TimeRunning;
        struct TEvent {
            ui64 Value;
            ui64 Id;
        };
        std::array<TEvent, 2> Events;
    } data = {};
    ssize_t bytes;
    do {
        bytes = read(GroupFd_, &data, sizeof(data));
    } while (bytes < 0 && errno == EINTR);
    if (bytes < 0) {
        WarnSystemError("reading events");
        return;
    }
    if (bytes != static_cast<ssize_t>(sizeof(data)) || data.Count != data.Events.size() ||
        !data.TimeRunning || data.TimeRunning > data.TimeEnabled) {
        Cerr << "Warning: incomplete or unscheduled internal perf group; resultCycles/resultInsns will be zero" << Endl;
        return;
    }
    std::optional<ui64> cycles;
    std::optional<ui64> instructions;
    for (const auto& event : data.Events) {
        const auto scaled = static_cast<unsigned __int128>(event.Value) * data.TimeEnabled / data.TimeRunning;
        if (scaled > std::numeric_limits<ui64>::max()) {
            Cerr << "Warning: scaled internal perf count overflow; resultCycles/resultInsns will be zero" << Endl;
            return;
        }
        if (event.Id == CyclesId_) {
            cycles = static_cast<ui64>(scaled);
        } else if (event.Id == InstructionsId_) {
            instructions = static_cast<ui64>(scaled);
        }
    }
    if (!cycles || !instructions) {
        Cerr << "Warning: unexpected internal perf event IDs; resultCycles/resultInsns will be zero" << Endl;
        return;
    }
    if (data.TimeRunning < data.TimeEnabled) {
        Cerr << "Warning: internal perf events ran for " << data.TimeRunning << '/' << data.TimeEnabled
             << " ns; resultCycles/resultInsns are scaled estimates due to PMU multiplexing" << Endl;
    }
    stats.Cycles = *cycles;
    stats.Instructions = *instructions;
#endif
}

} // namespace NKikimr::NMiniKQL
