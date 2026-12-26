#pragma once

namespace NBridgeSkipper {

int RunSkipper(int argc, char** argv, void (*afterListenCheckpoint)() = nullptr);

} // namespace NBridgeSkipper
