#pragma once

#include <span>
#include <string_view>

// The release build generates optimizer_trace_assets.cpp from the verified
// browser assets. Compile that source alongside optimizer_trace.cpp. Keeping
// storage out of this header avoids compiler-specific embedding extensions and
// prevents every includer from parsing a multi-megabyte asset definition.
namespace optimizer_trace_assets {

std::string_view faviconSvg() noexcept;
std::span<const std::string_view> css() noexcept;
std::span<const std::string_view> runtimeJs() noexcept;
std::string_view brotliDecoderJs() noexcept;
std::string_view brotliDecoderWasm() noexcept;
std::string_view brotliDecoderLicense() noexcept;

}  // namespace optimizer_trace_assets
