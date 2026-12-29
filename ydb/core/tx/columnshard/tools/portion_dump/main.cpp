#include <ydb/core/tx/columnshard/portion_dump/decode.h>

#include <library/cpp/getopt/small/last_getopt.h>
#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <util/string/builder.h>

#include <iostream>

namespace {

struct TOptions {
    TString Input;
    TString Format = "summary";
    TString Out;
    ui32 Limit = 0;
    bool LimitSet = false;
};

int Usage() {
    std::cerr << "Read a ColumnShard portion dump (YDBPRT01) and print the column values.\n\n"
              << "portion_dump --input FILE [--format summary|json|arrow|csv] [--out PATH] [--limit N]\n\n"
              << "  summary  human-readable rows (default). --limit defaults to 32, 0 prints every row\n"
              << "  json     one JSON document. --limit 0 (default) prints every row\n"
              << "  arrow    Arrow IPC stream per portion: PATH/portion_<id>.arrow\n"
              << "  csv      CSV per portion: PATH/portion_<id>.csv\n"
              << "           PATH defaults to portion_dump_out\n";
    return 1;
}

}   // namespace

int main(int argc, const char** argv) {
    TOptions options;
    NLastGetopt::TOpts opts;
    opts.AddHelpOption('h');
    opts.AddLongOption('i', "input", "portion dump file").Required().RequiredArgument("FILE").StoreResult(&options.Input);
    opts.AddLongOption('f', "format", "summary|json|arrow|csv").OptionalArgument("FORMAT").StoreResult(&options.Format);
    opts.AddLongOption('o', "out", "output file or directory").OptionalArgument("PATH").StoreResult(&options.Out);
    opts.AddLongOption('l', "limit", "max rows in summary and json, 0 = all").OptionalArgument("N").StoreResult(&options.Limit);
    opts.SetFreeArgsNum(0);

    NLastGetopt::TOptsParseResult parsed(&opts, argc, argv);
    if (parsed.FindLongOptParseResult("limit")) {
        options.LimitSet = true;
    }
    if (options.Format != "summary" && options.Format != "json" && options.Format != "arrow" && options.Format != "csv") {
        std::cerr << "unknown format " << options.Format << "\n";
        return Usage();
    }

    TString bytes;
    try {
        bytes = TFileInput(options.Input).ReadAll();
    } catch (...) {
        std::cerr << "cannot read " << options.Input << ": " << CurrentExceptionMessage() << "\n";
        return 1;
    }

    auto decoded = NKikimr::NOlap::NPortionDump::DecodePortions(bytes);
    if (!decoded) {
        std::cerr << decoded.GetErrorMessage() << "\n";
        return 1;
    }

    if (options.Format == "arrow" || options.Format == "csv") {
        const TString directory = options.Out ? options.Out : "portion_dump_out";
        auto files = options.Format == "arrow" ? NKikimr::NOlap::NPortionDump::WriteArrowFiles(*decoded, directory)
                                               : NKikimr::NOlap::NPortionDump::WriteCsvFiles(*decoded, directory);
        if (!files) {
            std::cerr << files.GetErrorMessage() << "\n";
            return 1;
        }
        for (const TString& file : *files) {
            std::cout << file << "\n";
        }
        return 0;
    }

    ui32 limit = options.Limit;
    if (!options.LimitSet && options.Format == "summary") {
        limit = 32;
    }
    const TString text = options.Format == "json" ? NKikimr::NOlap::NPortionDump::RenderJson(*decoded, limit)
                                                  : NKikimr::NOlap::NPortionDump::RenderSummary(*decoded, limit);
    if (options.Out) {
        TFileOutput output(options.Out);
        output << text;
    } else {
        std::cout << text;
        if (!text.empty() && text.back() != '\n') {
            std::cout << "\n";
        }
    }
    for (const auto& portion : *decoded) {
        if (!portion.Errors.empty()) {
            return 2;
        }
    }
    return 0;
}
