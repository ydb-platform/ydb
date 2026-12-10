#include <library/cpp/monlib/encode/json/json.h>
#include <library/cpp/monlib/encode/fake/fake.h>

#include <util/generic/strbuf.h>

extern "C" int LLVMFuzzerTestOneInput(const ui8* data, size_t size) {
    const TStringBuf input(reinterpret_cast<const char*>(data), size);
    auto encoder = NMonitoring::EncoderFake();

    try {
        NMonitoring::DecodeJson(input, encoder.Get());
    } catch (...) {
    }

    try {
        NMonitoring::DecodeJsonWithStrategy(
            input, encoder.Get(), "name", NMonitoring::ECommonDataParsingStrategy::CutMetricsArrayValidated);
    } catch (...) {
    }

    return 0;
}
