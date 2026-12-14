#pragma once

namespace NYql::NCodegen {

using TUnwindFrameCallback = void (*)(void* context, const void* frame, bool registerFrame) noexcept;

// Uses the libunwind linked into this library's binary. Returns nullptr outside Linux amd64.
TUnwindFrameCallback GetLibunwindFrameCallback() noexcept;

} // namespace NYql::NCodegen
