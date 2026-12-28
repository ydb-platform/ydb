#pragma once

#include "printout.h"

#include <util/system/file.h>

namespace NKikimr::NMiniKQL {

class TPerfCounters {
public:
    TPerfCounters();

    void Start();
    void Stop(TRunResult::TExecutionStats& stats);

private:
#if defined(_linux_)
    TFileHandle GroupFd_;
    TFileHandle InstructionsFd_;
    ui64 CyclesId_ = 0;
    ui64 InstructionsId_ = 0;
    bool Active_ = false;
#endif
};

} // namespace NKikimr::NMiniKQL
