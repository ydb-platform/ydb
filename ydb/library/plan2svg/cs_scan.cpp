#include "plan.h"

#include "config.h"
#include "format.h"
#include "model.h"
#include "svg.h"

namespace NPlan2Svg {
    namespace {

        using NJson::TJsonValue;

        void PrintValues(TStringBuilder& out, const TJsonValue& measurement, bool bytes) {
            const auto count = measurement["Count"].GetUInteger();
            const auto sum = measurement["Sum"].GetUInteger();
            if (!count) {
                out << "<span>—</span><span>—</span><span>—</span><span>—</span>";
                return;
            }
            for (ui64 value : {sum, measurement["Min"].GetUInteger(), sum / count, measurement["Max"].GetUInteger()}) {
                out << "<span>" << (bytes ? FormatBytes(value) : FormatInteger(value)) << "</span>";
            }
        }

        void PrintPair(TStringBuilder& out, const TJsonValue& input, const TJsonValue& output, bool bytes) {
            out << "<div class='cs-pair'>";
            const auto side = [&](TStringBuf name, TStringBuf color, const TJsonValue& measurement) {
                const auto count = measurement["Count"].GetUInteger();
                out << "<div><div class='cs-label'><b>" << name << "</b>";
                if (count) {
                    out << "<span>Count " << FormatInteger(count) << "</span>";
                }
                out << "</div><div class='cs-values " << color << "'>"
                    << "<b>Total</b><b>Min</b><b>Avg</b><b>Max</b>";
                PrintValues(out, measurement, bytes);
                out << "</div></div>";
            };
            side(bytes ? "Input" : "Input rows", "cs-input", input);
            side(bytes ? "Output" : "Output rows", "cs-output", output);
            out << "</div>";
        }

        void PrintDetails(TStringBuilder& out, const TJsonValue& details, TStringBuf ranges) {
            const auto& memory = details["RequestedMemoryBytes"];
            const auto& columns = details["Columns"].GetArray();
            const auto& reads = details["ReadBytesPerColumn"].GetArray();
            const auto& input = details["TotalInputBytes"];
            const auto& output = details["TotalOutputBytes"];

            const bool hasMemory = memory["Count"].GetUInteger() != 0;
            if (hasMemory || !reads.empty()) {
                if (!reads.empty()) {
                    out << "<div><b>Total read</b> <span class='cs-input'>" << FormatBytes(details["TotalReadBytes"].GetUInteger()) << "</span></div>";
                }
                out << "<div class='cs-measurements " << (hasMemory ? "cs-memory" : "cs-input") << "'><b>" << (hasMemory ? "Measurement" : "Column")
                    << "</b><b>Total</b><b>Min</b><b>Avg</b><b>Max</b><b>Count</b>";
                const auto row = [&](const TJsonValue& value) {
                    PrintValues(out, value, true);
                    out << "<div>" << FormatInteger(value["Count"].GetUInteger()) << "</div>";
                };
                if (hasMemory) {
                    out << "<div>Requested memory</div>";
                    row(memory);
                }
                for (const auto& column : reads) {
                    out << "<div><mark>" << SvgEscape(column["Column"].GetString()) << "</mark></div>";
                    row(column["ReadBytes"]);
                }
                out << "</div>";
            } else if (input.IsDefined() || output.IsDefined()) {
                out << "<div class='cs-pair cs-totals'><div><b>Total input</b> <span class='cs-input'>" << (input.IsDefined() ? FormatBytes(input.GetUInteger()) : "—")
                    << "</span></div><div><b>Total output</b> <span class='cs-output'>" << (output.IsDefined() ? FormatBytes(output.GetUInteger()) : "—")
                    << "</span></div></div>";
                for (const auto& column : columns) {
                    out << "<div class='cs-label'><span><b>Column</b> <mark>" << SvgEscape(column["Column"].GetString()) << "</mark></span>"
                        << "<span><b>Codec</b> " << SvgEscape(column["Codec"].GetString()) << "</span>"
                        << "<span><b>Encoding</b> " << SvgEscape(column["Encoding"].GetString()) << "</span></div>";
                    PrintPair(out, column["InputBytes"], column["OutputBytes"], true);
                }
            } else {
                if (!columns.empty()) {
                    out << "<div><b>Columns</b>";
                    for (const auto& column : columns) {
                        out << " <mark>" << SvgEscape(column.GetString()) << "</mark>";
                    }
                    out << "</div>";
                }
                if (ranges) {
                    out << "<div><b>Predicate</b> <mark>" << SvgEscape(ranges) << "</mark></div>";
                }
                if (details["Skipped"].IsDefined()) {
                    out << "<div><b>Skipped</b> " << FormatInteger(details["Skipped"].GetUInteger()) << "</div>";
                }
                if (details["InputRows"].IsDefined() || details["OutputRows"].IsDefined()) {
                    PrintPair(out, details["InputRows"], details["OutputRows"], false);
                }
            }
        }

        void PrintTime(TStringBuilder& out, const TJsonValue& stats) {
            const auto active = stats["ActiveTimeUs"].GetUInteger();
            const auto wait = stats["WaitTimeUs"].GetUInteger();
            const double total = static_cast<double>(active) + wait;
            const auto bar = [&](TStringBuf label, ui64 value) {
                out << "<span>" << label << "</span><i><i style='width:" << (total ? 100.0 * value / total : 0)
                    << "%'></i></i><span title='" << value << " us'>" << FormatDurationUs(value) << "</span>";
            };
            out << "<div class='cs-time'>";
            bar("Active", active);
            bar("Wait", wait);
            out << "</div>";
        }

    } // namespace

    void TPlan::PrintCsScanPanel(TStringBuilder& out, const TStage& stage, ui32 y) const {
        const auto& stats = stage.CsScanStats;
        const auto sources = stats["SourcesCount"].GetUInteger();
        const auto& memory = stats["RequestedMemoryBytes"];
        const auto count = memory["Count"].GetUInteger();

        out << "<svg data-cs-panel='' width='" << Config.Width << "' height='0' y='" << y << "'>"
            << "<foreignObject width='100%' height='100%'><div xmlns='http://www.w3.org/1999/xhtml' class='cs' style='"
            << "--name-width:" << Config.HeaderWidth << "px;--cols:var(--name-width) " << Config.OperatorWidth << "px " << Config.TaskWidth << "px "
            << Config.SummaryWidth << "px minmax(0,1fr);--input:" << Config.Palette.Input.Dark << ";--output:" << Config.Palette.Output.Dark
            << ";--mem:" << Config.Palette.Mem.Medium << ";--bg:" << Config.Palette.StageMain << ";--header:" << Config.Palette.StageClone
            << ";color:" << Config.Palette.StageText << "'>"
            << "<div class='cs-header'><b>ColumnShard Stage " << stage.PhysicalStageId << "</b>";
        if (stats["SourcesCount"].IsDefined()) {
            out << "<b>Sources " << FormatInteger(sources) << "</b>";
        }
        out << "<span><b>Active</b> " << FormatDurationUs(stats["ActiveTimeUs"].GetUInteger()) << "</span>"
            << "<span><b>Wait</b> " << FormatDurationUs(stats["WaitTimeUs"].GetUInteger()) << "</span>";
        if (count) {
            const auto sum = memory["Sum"].GetUInteger();
            out << "<span title='Total " << FormatBytes(sum) << "  Min " << FormatBytes(memory["Min"].GetUInteger())
                << "  Avg " << FormatBytes(sum / count) << "  Max " << FormatBytes(memory["Max"].GetUInteger())
                << "  Count " << count << "'><b>Requested memory</b> <span class='cs-memory'>" << FormatBytes(sum) << "</span></span>";
        }
        out << "</div><div class='cs-row'><b>Step</b><b>Sources</b><b>Calls</b><b>Statistics</b><b>Details</b></div>";
        for (const auto& meta : stats["Metasteps"].GetArray()) {
            const auto calls = meta["Calls"].GetUInteger();
            out << "<details><summary class='cs-row'><b>" << SvgEscape(meta["Name"].GetString())
                << "</b><div class='cs-sources'>" << FormatInteger(calls);
            if (sources) {
                const auto percent = 100.0 * calls / sources;
                out << " / " << FormatInteger(sources) << "<i title='" << percent << "%'><i style='width:" << percent << "%'></i></i>";
            }
            out << "</div><div></div>";
            PrintTime(out, meta);
            out << "<div></div></summary>";
            for (const auto& step : meta["Steps"].GetArray()) {
                const auto& name = step["Name"].GetString();
                out << "<div class='cs-row'><div class='cs-step'>" << SvgEscape(name) << "</div><div></div><div><span class='cs-calls'>"
                    << FormatInteger(step["Calls"].GetUInteger()) << "</span></div>";
                PrintTime(out, step);
                out << "<div class='cs-details'>";
                if (step["Details"].IsDefined()) {
                    PrintDetails(out, step["Details"], name == "PREDICATE" ? TStringBuf(stage.ReadRanges) : TStringBuf());
                }
                out << "</div></div>";
            }
            out << "</details>";
        }
        out << "</div></foreignObject></svg>" << Endl;
    }

} // namespace NPlan2Svg
