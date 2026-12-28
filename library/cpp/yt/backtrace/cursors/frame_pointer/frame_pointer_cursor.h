#pragma once

#ifdef __x86_64__
    #include "frame_pointer_cursor_x86_64.h"
#elif defined(__aarch64__) && defined(__linux__) && !defined(__ANDROID__)
    #include "frame_pointer_cursor_aarch64.h"
#else
    #include "frame_pointer_cursor_dummy.h"
#endif
