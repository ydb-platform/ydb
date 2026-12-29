LIBRARY()

# Viewer sources SHA-256 e59703320ba7b0e4824c16d152db7830eba989972358c559b35c4dd4ed98460e (new-rbo-log).
SRCS(
    cpp/optimizer_trace.cpp
    cpp/optimizer_trace_assets.cpp
    cpp/optimizer_trace_output.cpp
)

RESOURCE(
    js/trace_view.js /ydb/core/kqp/opt/rbo/optimizer_trace.js
    js/trace_view.css /ydb/core/kqp/opt/rbo/optimizer_trace.css
    js/vendor/brotli_dec_wasm/brotli_decoder.js /ydb/core/kqp/opt/rbo/brotli_decoder.js
    js/vendor/brotli_dec_wasm/brotli_dec_wasm_bg.wasm /ydb/core/kqp/opt/rbo/brotli_dec_wasm_bg.wasm
    js/vendor/brotli_dec_wasm/LICENSE-MIT /ydb/core/kqp/opt/rbo/brotli_decoder_LICENSE-MIT
)

PEERDIR(
    contrib/libs/brotli/c/enc
    library/cpp/http/misc
    library/cpp/http/server
    library/cpp/resource
)

END()

RECURSE_FOR_TESTS(ut)
