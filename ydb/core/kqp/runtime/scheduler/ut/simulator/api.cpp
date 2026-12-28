// The same scheduler and the same command language as the simulator CLI, but linked into the caller's process:
// no pipe, no process switch and no per-command round-trip. Used by bench/engine.py through ctypes.
//
//   void* kqp_sim_new(unsigned long long seed);
//   const char* kqp_sim_exec(void* handle, const char* line);  // the reply line, valid until the next call
//   void kqp_sim_free(void* handle);
//
// The commands are those of main.cpp (see the comment there); an error is replied as "error <message>".

#include "simulator.h"

namespace {

thread_local TString Reply;

}  // namespace

extern "C" {

__attribute__((visibility("default"))) void* kqp_sim_new(unsigned long long seed) {
    try {
        return new NKikimr::NKqp::NSimulator::TSimulator(seed);
    } catch (const std::exception&) {
        return nullptr;
    }
}

__attribute__((visibility("default"))) void kqp_sim_free(void* handle) {
    delete static_cast<NKikimr::NKqp::NSimulator::TSimulator*>(handle);
}

__attribute__((visibility("default"))) const char* kqp_sim_exec(void* handle, const char* line) {
    auto& stand = *static_cast<NKikimr::NKqp::NSimulator::TSimulator*>(handle);

    TStringBuilder reply;
    bool next = true;
    try {
        next = stand.Handle(line, reply);
    } catch (const std::exception& e) {
        reply.clear();
        reply << "error " << TString(e.what()).substr(0, 500);
    }

    if (!next) {
        reply.clear();
        reply << "ok";
    } else {
        stand.AppendWoken(reply);
    }

    // The newlines would break the one-line protocol
    for (auto& c : reply) {
        if (c == '\n') {
            c = ' ';
        }
    }
    Reply = TString(reply);
    return Reply.data();
}

}  // extern "C"
