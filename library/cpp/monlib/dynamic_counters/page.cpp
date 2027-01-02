#include "page.h"
#include "encode.h"

#include <library/cpp/html/escape/escape.h>
#include <library/cpp/monlib/encode/spack/spack_v1.h>
#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/string_utils/quote/quote.h>

#include <util/string/builder.h>
#include <util/string/split.h>
#include <util/system/tls.h>

using namespace NMonitoring;

namespace {
    Y_POD_STATIC_THREAD(TDynamicCounters*)
    currentCounters(nullptr);
}

TMaybe<EFormat> ParseFormat(TStringBuf str) {
    if (str == TStringBuf("json")) {
        return EFormat::JSON;
    } else if (str == TStringBuf("spack")) {
        return EFormat::SPACK;
    } else if (str == TStringBuf("prometheus")) {
        return EFormat::PROMETHEUS;
    } else {
        return Nothing();
    }
}

namespace {

bool IsSpackV14(TStringBuf version) {
    if (!version.SkipPrefix("SPACK_")) {
        version.SkipPrefix("v");
    }
    return version == "1.4" || version == "1_4";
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

    TVector<TStringBuf> parts;
    TMaybe<EFormat> format;
    TStringBuf spackVersion;
    TString set;
    TStringBuf params = GetParams(request);

    if (!params.empty()) {
        StringSplitter(params).Split('&').SkipEmpty().Consume([&](TStringBuf part) {
            TStringBuf name;
            TStringBuf value;
            part.Split('=', name, value);
            if (name.StartsWith("@")) {
                if (name == "@format") {
                    format = ParseFormat(value);
                } else if (name == "@name_label") {
                    nameLabel = value;
                } else if (name == "@private") {
                    visibility = TCountableBase::EVisibility::Private;
                } else if (name == "@set") {
                    set = value;
                }
            } else if (name == "labels") {
                StringSplitter(value).Split(',').SkipEmpty().AddTo(&parts);
            } else if (!spackVersion.IsInited() && (name == "spackVersion" || name.Contains('%'))) {
                // Use the CGI parser only for a potentially escaped version key or value.
                spackVersion = part.Contains('%') ? TStringBuf(request.GetParams().Get("spackVersion")) : value;
            }
            return true;
        });
    }

    const bool spack14 = IsSpackV14(spackVersion);
    if (!request.GetPathInfo().empty()) {
        TVector<TStringBuf> queryLabels;
        if (spack14) {
            queryLabels.swap(parts);
        }
        const auto queryFormat = format;
        StringSplitter(request.GetPathInfo())
            .Split('/')
            .SkipEmpty()
            .Collect(&parts);

        format = !parts.empty() ? ParseFormat(parts.back()) : Nothing();
        if (format) {
            parts.pop_back();
        }

        if (!parts.empty() && parts.back().StartsWith(TStringBuf("name_label="))) {
            TVector<TString> labels;
            StringSplitter(parts.back()).Split('=').SkipEmpty().Collect(&labels);
            if (labels.size() == 2U) {
                nameLabel = labels.back();
            }
            parts.pop_back();
        }

        if (!parts.empty() && parts.back() == TStringBuf("private")) {
            visibility = TCountableBase::EVisibility::Private;
            parts.pop_back();
        }

        // Only 1.4 accepts a missing path format or subgroup from the query on stable.
        if (spack14) {
            if (!format && queryFormat == EFormat::SPACK) {
                format = queryFormat;
            }
            if (format == EFormat::SPACK && parts.empty()) {
                parts = std::move(queryLabels);
            }
        }
    }

    auto counters = Counters;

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
    if (*format == EFormat::JSON) {
        out << HTTPOKJSON;
    } else if (*format == EFormat::SPACK) {
        out << HTTPOKSPACK;
    } else if (*format == EFormat::PROMETHEUS) {
        out << HTTPOKPROMETHEUS;
    } else {
        ythrow yexception() << "unsupported metric encoding format: " << *format;
    }

    THolder<ICountableConsumer> encoder;
    if (*format == EFormat::SPACK && spack14) {
        auto writer = EncoderSpackV14(&out, ETimePrecision::SECONDS, ECompression::ZSTD);
        // Eager and restored counters have no known generation start.
        writer->OnCommonStartTimeSeconds(0);
        encoder = WrapSpackEncoder(std::move(writer), visibility);
    } else {
        encoder = CreateEncoder(&out, *format, nameLabel, visibility);
    }
    if (FilterCallback) {
        encoder = FilterCallback(set, std::move(encoder));
    }

    counters->Accept(TString(), TString(), *encoder);
    out.Flush();
}

THolder<ICountableConsumer> TDynamicCountersPage::CreateEncoder(IOutputStream* out, EFormat format, TStringBuf nameLabel, TCountableBase::EVisibility visibility) const {
    return ::CreateEncoder(out, format, nameLabel, visibility);
}

THolder<ICountableConsumer> TDynamicCountersPage::WrapSpackEncoder(IMetricEncoderPtr encoder, TCountableBase::EVisibility visibility) const {
    return AsCountableConsumer(std::move(encoder), visibility);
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
