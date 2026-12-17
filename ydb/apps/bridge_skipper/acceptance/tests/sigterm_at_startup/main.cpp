#include <ydb/apps/bridge_skipper/service/entrypoint.h>

#include <csignal>
#include <cstdlib>

int main(int argc, char** argv) {
    return NBridgeSkipper::RunSkipper(argc, argv, [] {
        // raise delivers SIGTERM to this thread before startup can continue.
        if (std::raise(SIGTERM) != 0) {
            std::abort();
        }
    });
}
