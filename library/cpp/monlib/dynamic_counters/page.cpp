#include "page.h"
#include "encode.h"

#include <library/cpp/html/escape/escape.h>
#include <library/cpp/monlib/encode/spack/spack_v1.h>
#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/string_utils/quote/quote.h>

#include <util/generic/overloaded.h>
#include <util/string/builder.h>
#include <util/string/split.h>
#include <util/system/tls.h>

#include <variant>

using namespace NMonitoring;

namespace {
    Y_POD_STATIC_THREAD(TDynamicCounters*)
    currentCounters(nullptr);

struct TJson {};
struct TPrometheus {};
enum class ESpackVersion { V1_1, V1_2, V1_3, V1_4 };
using TPageFormat = std::variant<TJson, TPrometheus, ESpackVersion>;

ESpackVersion ParseSpackVersion(TStringBuf version) {
    if (!version.SkipPrefix("SPACK_")) {
        version.SkipPrefix("v");
    }
    if (version == "1.2" || version == "1_2") {
        return ESpackVersion::V1_2;
    }
    if (version == "1.3" || version == "1_3") {
        return ESpackVersion::V1_3;
    }
    if (version == "1.4" || version == "1_4") {
        return ESpackVersion::V1_4;
    }
    return ESpackVersion::V1_1;
}

TMaybe<TPageFormat> ParseFormat(TStringBuf token, const IMonHttpRequest& request) {
    if (token == "json") {
        return TJson{};
    }
    if (token == "prometheus") {
        return TPrometheus{};
    }
    if (token == "spack") {
        return ParseSpackVersion(request.GetParams().Get("spackVersion"));
    }
    return Nothing();
}

TStringBuf GetParams(NMonitoring::IMonHttpRequest& request) {
    TStringBuf uri = request.GetUri();
    TStringBuf params = uri.After('?');
    if (params.Size() == uri.Size()) {
        params.Clear();
    }
    return params;
}

}

void TDynamicCountersPage::Output(NMonitoring::IMonHttpRequest& request) {
    if (OutputCallback) {
        OutputCallback();
    }

    TString nameLabel("sensor");
    TCountableBase::EVisibility visibility{
        TCountableBase::EVisibility::Public
    };

    TVector<TStringBuf> queryLabels;
    TMaybe<TPageFormat> format;
    TString set;
    TStringBuf params = GetParams(request);

    if (!params.empty()) {
        StringSplitter(params).Split('&').SkipEmpty().Consume([&](TStringBuf part) {
            TStringBuf name;
            TStringBuf value;
            part.Split('=', name, value);
            if (name.StartsWith("@")) {
                if (name == "@format") {
                    format = ParseFormat(value, request);
                } else if (name == "@name_label") {
                    nameLabel = value;
                } else if (name == "@private") {
                    visibility = TCountableBase::EVisibility::Private;
                } else if (name == "@set") {
                    set = value;
                }
            } else if (name == "labels") {
                StringSplitter(value).Split(',').SkipEmpty().AddTo(&queryLabels);
            }
            return true;
        });
    }
    TVector<TStringBuf> pathParts;
    if (!request.GetPathInfo().empty()) {
        StringSplitter(request.GetPathInfo())
            .Split('/')
            .SkipEmpty()
            .Collect(&pathParts);

        if (const auto suffix = !pathParts.empty() ? ParseFormat(pathParts.back(), request) : Nothing()) {
            format = suffix;
            pathParts.pop_back();
        }

        if (!pathParts.empty() && pathParts.back().StartsWith(TStringBuf("name_label="))) {
            TVector<TString> labels;
            StringSplitter(pathParts.back()).Split('=').SkipEmpty().Collect(&labels);
            if (labels.size() == 2U) {
                nameLabel = labels.back();
            }
            pathParts.pop_back();
        }

        if (!pathParts.empty() && pathParts.back() == TStringBuf("private")) {
            visibility = TCountableBase::EVisibility::Private;
            pathParts.pop_back();
        }
    }

    auto counters = Counters;

    const auto& parts = pathParts.empty() ? queryLabels : pathParts;
    bool exportSubgroup = false;
    for (const auto& escaped : parts) {
        const auto part = CGIUnescapeRet(escaped);

        TVector<TString> labels;
        StringSplitter(part).Split('=').SkipEmpty().Collect(&labels);

        if (labels.size() != 2U)
            return NotFound(request);

        if (const auto child = counters->FindSubgroup(
                labels.front(),
                labels.back())) {

            counters = child;
            exportSubgroup = parts.size() == 1 && PublicExport.Write
                && visibility == TCountableBase::EVisibility::Public
                && labels.front() == PublicExport.Name && labels.back() == PublicExport.Value;
        } else {
            return HandleAbsentSubgroup(request);
        }
    }

    if (!format) {
        currentCounters = counters.Get();
        THtmlMonPage::Output(request);
        currentCounters = nullptr;
        return;
    }

    IOutputStream& out = request.Output();
    auto encoder = std::visit(TOverloaded{
        [&](TJson) {
            out << HTTPOKJSON;
            return CreateEncoder(&out, EFormat::JSON, nameLabel, visibility);
        },
        [&](TPrometheus) {
            out << HTTPOKPROMETHEUS;
            return CreateEncoder(&out, EFormat::PROMETHEUS, nameLabel, visibility);
        },
        [&](ESpackVersion version) {
            out << HTTPOKSPACK;
            switch (version) {
                case ESpackVersion::V1_1:
                    return CreateEncoder(&out, EFormat::SPACK, nameLabel, visibility);
                case ESpackVersion::V1_2:
                    return AsCountableConsumer(EncoderSpackV12(&out, ETimePrecision::SECONDS, ECompression::ZSTD,
                        EMetricsMergingMode::DEFAULT, nameLabel), visibility);
                case ESpackVersion::V1_3:
                    return AsCountableConsumer(EncoderSpackV13(&out, ETimePrecision::SECONDS, ECompression::ZSTD), visibility);
                case ESpackVersion::V1_4: {
                    auto writer = EncoderSpackV14(&out, ETimePrecision::SECONDS, ECompression::ZSTD);
                    // Eager and restored counters have no known generation start.
                    writer->OnCommonStartTimeSeconds(0);
                    return AsCountableConsumer(std::move(writer), visibility);
                }
            }
            Y_UNREACHABLE();
        },
    }, *format);
    if (FilterCallback) {
        encoder = FilterCallback(set, std::move(encoder));
    }

    if (exportSubgroup && encoder->Visibility() != TCountableBase::EVisibility::Private
            && IsVisible(counters->Visibility(), visibility)) {
        PublicExport.Write(*counters, *encoder);
    } else {
        counters->Accept({}, {}, *encoder);
    }
    out.Flush();
}

THolder<ICountableConsumer> TDynamicCountersPage::CreateEncoder(IOutputStream* out, EFormat format, TStringBuf nameLabel, TCountableBase::EVisibility visibility) const {
    return ::CreateEncoder(out, format, nameLabel, visibility);
}

void TDynamicCountersPage::HandleAbsentSubgroup(IMonHttpRequest& request) {
    if (UnknownGroupPolicy == EUnknownGroupPolicy::Error) {
        NotFound(request);
    } else if (UnknownGroupPolicy == EUnknownGroupPolicy::Ignore) {
        NoContent(request);
    } else {
        Y_ABORT("Unsupported policy set");
    }
}

void TDynamicCountersPage::BeforePre(IMonHttpRequest& request) {
    IOutputStream& out = request.Output();
    TStringBuf params = GetParams(request);
    TStringBuilder base;
    TString labels;
    bool wasParam = false;
    base << Path;
    StringSplitter(params).Split('&').SkipEmpty().Consume([&](TStringBuf part) {
        TStringBuf name;
        TStringBuf value;
        part.Split('=', name, value);
        if (name == "labels") {
            if (!labels.empty()) {
                labels += ',';
            }
            labels += value;
        }
        if (name != "labels") {
            if (!wasParam) {
                base << '?';
                wasParam = true;
            } else {
                base << '&';
            }
            base << part;
        }
    });

    if (!labels.empty()) {
        if (!wasParam) {
            base << '?';
            wasParam = true;
        } else {
            base << '&';
        }
        base << "labels=" << labels;
    }

    const TString escapedBase = NHtml::EscapeAttributeValue(base);

    HTML(out) {
        DIV() {
            out << "<a href=\"" << escapedBase;
            if (!wasParam) {
                out << '?';
            } else {
                out << "&amp;";
            }
            out << "@format=json\">Counters as JSON</a>";
            out << " for Solomon";
        }

        TAG(TH5) {
            out << "Counters subgroups";
        }
        UL() {
            currentCounters->EnumerateSubgroups([&](const TString& name, const TString& value) {
                LI() {
                    auto escName = name;
                    auto escValue = value;
                    Quote(escName);
                    Quote(escValue);
                    out << "\n<a href=\"" << escapedBase;
                    if (labels.empty()) {
                        if (!wasParam) {
                            out << '?';
                        } else {
                            out << "&amp;";
                        }
                        out << "labels=";
                    } else {
                        out << ',';
                    }
                    out << escName << '=' << escValue << "\">" << NHtml::EscapeText(name) << " " << NHtml::EscapeText(value) << "</a>";
                }
            });
        }

        TAG(TH4) {
            out << "Counters as text";
        }
    }
}

void TDynamicCountersPage::OutputText(IOutputStream& out, IMonHttpRequest&) {
    currentCounters->OutputPlainText(out);
}

void TDynamicCountersPage::SetUnknownGroupPolicy(EUnknownGroupPolicy value) {
    UnknownGroupPolicy = value;
}
