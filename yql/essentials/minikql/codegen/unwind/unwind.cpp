#include "unwind.h"

#include <util/system/platform.h>

#if defined(_linux_) && defined(_x86_64_)
    #include <contrib/libs/libunwind/include/libunwind.h>

// libunwind exposes section registration only through its internal extension header.
// NOLINTNEXTLINE(readability-identifier-naming): external libunwind symbol.
extern "C" void __unw_add_dynamic_eh_frame_section(unw_word_t address);
// NOLINTNEXTLINE(readability-identifier-naming): external libunwind symbol.
extern "C" void __unw_remove_dynamic_eh_frame_section(unw_word_t address);
#endif

namespace NYql::NCodegen {
namespace {

#if defined(_linux_) && defined(_x86_64_)
void LibunwindFrameCallback(void*, const void* frame, bool registerFrame) noexcept {
    const auto address = reinterpret_cast<unw_word_t>(frame);
    if (registerFrame) {
        __unw_add_dynamic_eh_frame_section(address);
    } else {
        __unw_remove_dynamic_eh_frame_section(address);
    }
}
#endif

} // namespace

TUnwindFrameCallback GetLibunwindFrameCallback() noexcept {
#if defined(_linux_) && defined(_x86_64_)
    return &LibunwindFrameCallback;
#else
    return nullptr;
#endif
}

} // namespace NYql::NCodegen
