#include "optimizer_trace_assets.h"

#include <library/cpp/resource/resource.h>

#include <util/generic/string.h>

namespace optimizer_trace_assets {
namespace {

constexpr char kFaviconResource[] = "/ydb/core/kqp/opt/rbo/favicon.svg";
constexpr char kCssResource[] = "/ydb/core/kqp/opt/rbo/optimizer_trace.css";
constexpr char kJsResource[] = "/ydb/core/kqp/opt/rbo/optimizer_trace.js";
constexpr char kBrotliDecoderJsResource[] = "/ydb/core/kqp/opt/rbo/brotli_decoder.js";
constexpr char kBrotliDecoderWasmResource[] = "/ydb/core/kqp/opt/rbo/brotli_dec_wasm_bg.wasm";
constexpr char kBrotliDecoderLicenseResource[] = "/ydb/core/kqp/opt/rbo/brotli_decoder_LICENSE-MIT";

std::string_view AsView(const TString& data) {
    return {data.data(), data.size()};
}

}  // namespace

std::string_view faviconSvg() noexcept {
    static const TString data = NResource::Find(kFaviconResource);
    return AsView(data);
}

std::span<const std::string_view> css() noexcept {
    static const TString data = NResource::Find(kCssResource);
    static const std::string_view chunks[] = {AsView(data)};
    return chunks;
}

std::span<const std::string_view> runtimeJs() noexcept {
    static const TString data = NResource::Find(kJsResource);
    static const std::string_view chunks[] = {AsView(data)};
    return chunks;
}

std::string_view brotliDecoderJs() noexcept {
    static const TString data = NResource::Find(kBrotliDecoderJsResource);
    return AsView(data);
}

std::string_view brotliDecoderWasm() noexcept {
    static const TString data = NResource::Find(kBrotliDecoderWasmResource);
    return AsView(data);
}

std::string_view brotliDecoderLicense() noexcept {
    static const TString data = NResource::Find(kBrotliDecoderLicenseResource);
    return AsView(data);
}

}  // namespace optimizer_trace_assets
