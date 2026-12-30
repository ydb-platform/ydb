#include "optimizer_trace.h"

#include "optimizer_trace_assets.h"

#include <brotli/encode.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>

#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <fcntl.h>
#include <io.h>
#include <windows.h>
#else
#include <unistd.h>
#endif

namespace optimizer_trace {
namespace {

std::string_view warningSeverityName(WarningSeverity severity) {
    switch (severity) {
        case WarningSeverity::Warning: return "warning";
        case WarningSeverity::Error: return "error";
        case WarningSeverity::Info: return "info";
    }
    std::abort();
}

constexpr std::array<std::string_view, 6> operatorColors = {"", "blue", "teal", "violet", "amber", "rose"};

using StringSet = std::unordered_set<std::string>;
using IdSet = std::unordered_set<std::string_view>;
using PlanNodes = std::unordered_map<std::string_view, const Node*>;

struct Limits {
    unsigned brotliQuality = 6;
    std::size_t maxStringBytes = 1024 * 1024;
    std::size_t maxMetadataBytes = 4 * 1024 * 1024;
    std::size_t maxTileBytes = 32 * 1024 * 1024;
    std::size_t maxBlockBytes = 48 * 1024 * 1024;
    std::size_t maxRecords = 2'000'000;
    std::size_t maxStages = 100'000;
    std::size_t maxGroups = 500'000;
    std::size_t maxTreeDepth = Node::MaxDepth;
    std::size_t maxPathDepth = Node::MaxPathDepth;
    std::size_t maxTreeRows = Node::MaxRows;
    std::size_t maxWidgets = 100'000;
    std::size_t maxWidgetDepth = 64;
    std::size_t maxInfoTabs = 256;
    std::size_t maxCollectionItems = 1'000'000;
    std::size_t maxGraphNodes = 150;
    std::size_t maxGraphEdges = 300;
    std::size_t maxTargets = 100'000;
};

Result configureWriter(const WriterOptions& options, Limits& limits) {
    if (!options.maxBlockBytes || options.maxBlockBytes > limits.maxBlockBytes) {
        return Result::failure("maxBlockBytes must be between 1 and 48 MiB");
    }
    if (options.brotliQuality > BROTLI_MAX_QUALITY) {
        return Result::failure("Invalid Brotli quality");
    }
    limits.maxBlockBytes = options.maxBlockBytes;
    limits.brotliQuality = options.brotliQuality;
    return Result::success();
}

#if defined(OPTIMIZER_TRACE_NATIVE_TEST_HOOKS)
std::atomic<bool> failNextStreamOpenShellFinalization{false};
std::atomic<bool> failNextStreamFinishClose{false};

bool consumeTestFailure(std::atomic<bool>& failure) {
    return failure.exchange(false, std::memory_order_relaxed);
}
#endif

bool addWouldOverflow(std::size_t left, std::size_t right) {
    return right > std::numeric_limits<std::size_t>::max() - left;
}

bool addWithin(std::size_t& total, std::size_t amount, std::size_t limit) {
    if (addWouldOverflow(total, amount) || total + amount > limit) return false;
    total += amount;
    return true;
}

// The common case (operator names, identifiers and numbers) can be copied
// directly. Determine the escaping requirement during UTF-8 validation.
bool validUtf8(std::string_view text, bool& escape) {
    std::size_t i = 0;
    while (i < text.size()) {
        const auto first = static_cast<unsigned char>(text[i]);
        if (first <= 0x7f) {
            escape |= first < 0x20 || first == '"' || first == '\\' ||
                first == '<' || first == '>' || first == '&';
            ++i;
            continue;
        }

        std::size_t continuation = 0;
        std::uint32_t value = 0;
        std::uint32_t minimum = 0;
        if (first >= 0xc2 && first <= 0xdf) {
            continuation = 1;
            value = first & 0x1f;
            minimum = 0x80;
        } else if (first >= 0xe0 && first <= 0xef) {
            continuation = 2;
            value = first & 0x0f;
            minimum = 0x800;
        } else if (first >= 0xf0 && first <= 0xf4) {
            continuation = 3;
            value = first & 0x07;
            minimum = 0x10000;
        } else {
            return false;
        }
        if (continuation > text.size() - i - 1) return false;
        for (std::size_t j = 1; j <= continuation; ++j) {
            const auto next = static_cast<unsigned char>(text[i + j]);
            if ((next & 0xc0) != 0x80) return false;
            value = (value << 6) | (next & 0x3f);
        }
        if (value < minimum || value > 0x10ffff ||
            (value >= 0xd800 && value <= 0xdfff)) {
            return false;
        }
        escape |= value == 0x2028 || value == 0x2029;
        i += continuation + 1;
    }
    return true;
}

class JsonSink {
public:
    JsonSink(const Limits& limits, std::size_t byteLimit)
        : limits_(limits), byteLimit_(byteLimit) {}

    bool raw(std::string_view text) {
        if (!ok()) return false;
        if (addWouldOverflow(data_.size(), text.size()) ||
            data_.size() + text.size() > byteLimit_) {
            error_ = "Serialized JSON exceeds its byte limit";
            return false;
        }
        data_.append(text.data(), text.size());
        return true;
    }

    bool string(std::string_view value, std::string_view field) {
        return string(value, field, limits_.maxStringBytes);
    }

    bool string(std::string_view value, std::string_view field, std::size_t stringByteLimit) {
        if (bindings_) {
            const auto marker = value.find(bindings_->prefix);
            if (marker != value.npos) return boundString(value, field, stringByteLimit, marker);
        }
        return literalString(value, field, stringByteLimit);
    }

    // A tile has one feature record for all three column spellings.
    static constexpr unsigned AllSpellings = 0b111;
    bool projectedString(std::string_view value, std::string_view field, unsigned& present) {
        if (bindings_) {
            const auto marker = value.find(bindings_->prefix);
            if (marker != value.npos) return boundString(value, field, limits_.maxStringBytes, marker, &present);
        }
        if (!value.empty()) present |= AllSpellings;
        return literalString(value, field, limits_.maxStringBytes);
    }

    bool inputLabel(std::string_view label) {
        unsigned present = 0;
        if (!projectedString(label, "plan input label", present)) return false;
        if (present == AllSpellings) return true;
        error_ = "Plan input label must not be empty in any column spelling";
        return false;
    }

    bool identity(std::string_view value, std::string_view field) {
        if (bindings_ && value.find(bindings_->prefix) != value.npos) {
            error_ = "Text binding in structural identity: " + std::string(field);
            return false;
        }
        return literalString(value, field, limits_.maxStringBytes);
    }

    void bind(const TextBindings* bindings) {
        bindings_ = bindings;
        // Indices are normally dense within a snapshot. A producer can also
        // supply a sparse dictionary much larger than the individual tile.
        if (bindings && bindings->rows.size() <= limits_.maxCollectionItems) indices_.resize(bindings->rows.size());
    }

    bool memberList(const Field& field, bool& hasDetails) {
        const auto& members = field.members;
        // A names-only field is an ordinary bound string on the wire. Write
        // indices and separators directly instead of formatting tokens in
        // the producer, allocating a long string and parsing them again here.
        const auto start = data_.size();
        if (!field.describeMembers && members.size() > (limits_.maxCollectionItems + 1) / 2) return false;
        if (!bindings_ || !raw("[")) return false;
        // Count the expanded summary and inspector text on every use. A
        // small dictionary must never bypass the document projection cap.
        std::array<std::size_t, 3> sizes{};
        for (std::size_t i = 0; i < members.size(); ++i) {
            const auto index = members[i];
            if (index >= bindings_->rows.size()) return false;
            if ((i && !raw(field.describeMembers ? "," : ",\", \",")) || !integer(useBinding(index))) return false;
            const auto& row = bindings_->rows[index];
            std::size_t longest = 0;
            for (std::size_t j = 0; j < sizes.size(); ++j) {
                const auto n = row[j].size();
                if (!n || !addWithin(sizes[j], n + (i ? 2 : 0), limits_.maxStringBytes)) return false;
                longest = std::max(longest, n);
            }
            if (field.describeMembers && index < bindings_->descriptions.size() && !bindings_->descriptions[index].empty()) {
                const auto n = bindings_->descriptions[index].size();
                if (n > limits_.maxStringBytes || !addWithin(expandedBytes_, longest + n, byteLimit_)) return false;
                hasDetails = true;
            }
        }
        if (used_.size() > limits_.maxCollectionItems || !raw("]")) return false;
        if (!field.describeMembers) templateBytes_ += data_.size() - start;
        const auto longest = *std::max_element(sizes.begin(), sizes.end());
        return addWithin(expandedBytes_, longest + (field.describeMembers ? 0 : 2), byteLimit_);
    }

    bool symbolTable(const SymbolTable& table) {
        if (!raw(",\"symbols\":{\"title\":") || !identity(table.title, "symbol table title") ||
            !raw(",\"headers\":[")) return false;
        for (std::size_t i = 0; i < table.headers.size(); ++i) {
            if ((i && !raw(",")) || !identity(table.headers[i], "symbol table header")) return false;
        }
        if (!raw("],\"rows\":[")) return false;
        for (std::size_t i = 0; i < table.rows.size(); ++i) {
            const auto& entry = table.rows[i];
            const auto& row = bindings_->rows[entry.binding];
            if (!addWithin(expandedBytes_, row[1].size() + row[2].size(), byteLimit_) ||
                (i && !raw(",")) || !raw("[") || !integer(useBinding(entry.binding)) ||
                !raw(",") || !identity(entry.definition, "symbol definition") ||
                !raw(",") || !identity(entry.detail, "symbol detail") || !raw("]")) return false;
        }
        return raw("]}");
    }

    bool finishBindings(std::size_t& projectedBytes) {
        if (used_.empty()) return true;
        const auto* bindings = bindings_;
        bindings_ = nullptr;
        projectedBytes = data_.size() + 1 - templateBytes_ + expandedBytes_;
        if (projectedBytes > byteLimit_) {
            error_ = "Expanded tile exceeds its byte limit";
            return false;
        }
        if (!raw(",\"bindings\":[")) return false;
        for (std::size_t i = 0; i < used_.size(); ++i) {
            if ((i && !raw(",")) || !raw("[")) return false;
            const auto index = used_[i];
            for (std::size_t j = 0; j < 3; ++j) {
                if ((j && !raw(",")) || !string(bindings->rows[index][j], "text binding")) return false;
            }
            if (index < bindings->descriptions.size() && !bindings->descriptions[index].empty()) {
                if (!raw(",") || !string(bindings->descriptions[index], "binding description")) return false;
            }
            if (!raw("]")) return false;
        }
        return raw("]");
    }

    bool literalString(std::string_view value, std::string_view field, std::size_t stringByteLimit) {
        if (!ok()) return false;
        if (value.size() > stringByteLimit) {
            error_ = std::string(field) + " exceeds the string byte limit";
            return false;
        }
        bool escape = false;
        if (!validUtf8(value, escape)) {
            error_ = "Invalid UTF-8 in " + std::string(field);
            return false;
        }
        if (!raw("\"")) return false;
        if (!escape) return raw(value) && raw("\"");
        for (std::size_t i = 0; i < value.size(); ++i) {
            const auto byte = static_cast<unsigned char>(value[i]);
            switch (byte) {
                case '"': if (!raw("\\\"")) return false; break;
                case '\\': if (!raw("\\\\")) return false; break;
                case '\b': if (!raw("\\b")) return false; break;
                case '\f': if (!raw("\\f")) return false; break;
                case '\n': if (!raw("\\n")) return false; break;
                case '\r': if (!raw("\\r")) return false; break;
                case '\t': if (!raw("\\t")) return false; break;
                case '<': if (!raw("\\u003c")) return false; break;
                case '>': if (!raw("\\u003e")) return false; break;
                case '&': if (!raw("\\u0026")) return false; break;
                default:
                    if (byte < 0x20) {
                        static constexpr char hex[] = "0123456789abcdef";
                        char escaped[] = {'\\', 'u', '0', '0', hex[byte >> 4], hex[byte & 0x0f]};
                        if (!raw(std::string_view(escaped, sizeof(escaped)))) return false;
                    } else if (i + 2 < value.size() && byte == 0xe2 &&
                               static_cast<unsigned char>(value[i + 1]) == 0x80 &&
                               (static_cast<unsigned char>(value[i + 2]) == 0xa8 ||
                                static_cast<unsigned char>(value[i + 2]) == 0xa9)) {
                        if (!raw(static_cast<unsigned char>(value[i + 2]) == 0xa8
                                     ? "\\u2028" : "\\u2029")) {
                            return false;
                        }
                        i += 2;
                    } else {
                        const auto start = i;
                        while (i + 1 < value.size()) {
                            const unsigned char next = static_cast<unsigned char>(value[i + 1]);
                            if (next < 0x20 || next == '"' || next == '\\' || next == '<' ||
                                next == '>' || next == '&' || next == 0xe2) break;
                            ++i;
                        }
                        if (!raw(value.substr(start, i - start + 1))) return false;
                    }
            }
        }
        return raw("\"");
    }

    bool integer(std::size_t value) {
        char buffer[32];
        const auto result = std::to_chars(buffer, buffer + sizeof(buffer), value);
        if (result.ec != std::errc()) {
            error_ = "Failed to serialize an integer";
            return false;
        }
        return raw(std::string_view(buffer, static_cast<std::size_t>(result.ptr - buffer)));
    }

    bool number(double value) {
        if (!std::isfinite(value)) {
            error_ = "Non-finite numbers are not valid trace data";
            return false;
        }
        char buffer[64];
        const auto result = std::to_chars(
            buffer,
            buffer + sizeof(buffer),
            value,
            std::chars_format::general
        );
        if (result.ec != std::errc()) {
            error_ = "Failed to serialize a number";
            return false;
        }
        return raw(std::string_view(buffer, static_cast<std::size_t>(result.ptr - buffer)));
    }

    bool ok() const noexcept { return error_.empty(); }
    const std::string& error() const noexcept { return error_; }
    const std::string& data() const noexcept { return data_; }
    std::string take() { return std::move(data_); }

private:
    std::size_t useBinding(std::size_t index) {
        auto& assigned = indices_.empty() ? sparseIndices_[index] : indices_[index];
        if (!assigned) {
            used_.push_back(index);
            assigned = used_.size();
        }
        return assigned - 1;
    }

    bool boundString(std::string_view value, std::string_view field, std::size_t limit,
                     std::size_t marker, unsigned* present = nullptr) {
        const auto start = data_.size();
        std::size_t pos = 0, count = 0;
        std::array<std::size_t, 3> sizes{};
        if (!raw("[")) return false;
        while (pos < value.size()) {
            const auto literal = value.substr(pos, marker == value.npos ? value.size() - pos : marker - pos);
            if (!literal.empty()) {
                if ((count++ && !raw(",")) || !literalString(literal, field, limit)) return false;
                for (auto& size : sizes) size += literal.size();
            }
            if (marker == value.npos) break;
            const auto digits = value.data() + marker + bindings_->prefix.size();
            std::size_t index = 0;
            const auto [end, ec] = std::from_chars(digits, value.data() + value.size(), index);
            if (ec != std::errc{} || end == value.data() + value.size() || *end != ';' ||
                index >= bindings_->rows.size()) {
                error_ = "Invalid text binding in " + std::string(field);
                return false;
            }
            const auto& row = bindings_->rows[index];
            if ((count++ && !raw(",")) || !integer(useBinding(index))) return false;
            for (std::size_t i = 0; i < sizes.size(); ++i) {
                if (!addWithin(sizes[i], row[i].size(), limit)) {
                    error_ = "Expanded text binding exceeds the string byte limit";
                    return false;
                }
            }
            pos = static_cast<std::size_t>(end - value.data()) + 1;
            marker = value.find(bindings_->prefix, pos);
        }
        if (count > limits_.maxCollectionItems || used_.size() > limits_.maxCollectionItems) {
            error_ = "Text binding collection limit exceeded";
            return false;
        }
        if (present) {
            for (std::size_t i = 0; i < sizes.size(); ++i) {
                if (sizes[i]) *present |= 1u << i;
            }
        }
        const auto longest = *std::max_element(sizes.begin(), sizes.end());
        if (longest > limit || !addWithin(expandedBytes_, longest + 2, byteLimit_)) {
            error_ = "Expanded text exceeds the byte limit";
            return false;
        }
        if (!raw("]")) return false;
        templateBytes_ += data_.size() - start;
        return true;
    }

    const TextBindings* bindings_ = nullptr;
    std::vector<std::size_t> indices_;
    std::unordered_map<std::size_t, std::size_t> sparseIndices_;
    std::vector<std::size_t> used_;
    std::size_t templateBytes_ = 0;
    std::size_t expandedBytes_ = 0;
    const Limits& limits_;
    std::size_t byteLimit_;
    std::string data_;
    std::string error_;
};

Result sinkResult(const JsonSink& sink) {
    return sink.ok() ? Result::success() : Result::failure(sink.error());
}

std::string hierarchyId(std::string_view prefix, std::uint64_t ordinal) {
    return std::string(prefix) + "-" + std::to_string(ordinal);
}

bool validOutputPath(const std::string& path) {
    return !path.empty() && path.find('\0') == std::string::npos;
}

std::filesystem::path nativePath(const std::string& path) {
#if defined(_WIN32)
    return std::filesystem::u8path(path);
#else
    return std::filesystem::path(path);
#endif
}

std::FILE* openExclusiveFile(const std::string& path) {
#if defined(_WIN32)
    const HANDLE handle = CreateFileW(
        nativePath(path).c_str(),
        GENERIC_WRITE,
        FILE_SHARE_READ | FILE_SHARE_DELETE,
        nullptr,
        CREATE_NEW,
        FILE_ATTRIBUTE_NORMAL,
        nullptr
    );
    if (handle == INVALID_HANDLE_VALUE) {
        const DWORD error = GetLastError();
        errno = error == ERROR_FILE_EXISTS || error == ERROR_ALREADY_EXISTS
            ? EEXIST
            : EIO;
        return nullptr;
    }
    const int descriptor = _open_osfhandle(
        reinterpret_cast<std::intptr_t>(handle),
        _O_WRONLY | _O_BINARY
    );
    if (descriptor == -1) {
        CloseHandle(handle);
        return nullptr;
    }
    std::FILE* file = _fdopen(descriptor, "wb");
    if (!file) _close(descriptor);
    return file;
#else
    return std::fopen(path.c_str(), "wbx");
#endif
}

std::FILE* duplicateFileForRewrite(std::FILE* file) {
    if (!file) return nullptr;
#if defined(_WIN32)
    const int sourceDescriptor = _fileno(file);
    if (sourceDescriptor == -1) return nullptr;
    const auto sourceHandle = reinterpret_cast<HANDLE>(
        _get_osfhandle(sourceDescriptor)
    );
    if (sourceHandle == INVALID_HANDLE_VALUE) return nullptr;
    HANDLE duplicateHandle = nullptr;
    if (!DuplicateHandle(
            GetCurrentProcess(),
            sourceHandle,
            GetCurrentProcess(),
            &duplicateHandle,
            0,
            FALSE,
            DUPLICATE_SAME_ACCESS)) {
        return nullptr;
    }
    const int duplicateDescriptor = _open_osfhandle(
        reinterpret_cast<std::intptr_t>(duplicateHandle),
        _O_WRONLY | _O_BINARY
    );
    if (duplicateDescriptor == -1) {
        CloseHandle(duplicateHandle);
        return nullptr;
    }
    std::FILE* duplicate = _fdopen(duplicateDescriptor, "wb");
    if (!duplicate) _close(duplicateDescriptor);
    return duplicate;
#else
    const int descriptor = ::dup(::fileno(file));
    if (descriptor == -1) return nullptr;
    std::FILE* duplicate = ::fdopen(descriptor, "wb");
    if (!duplicate) ::close(descriptor);
    return duplicate;
#endif
}

void removeFile(const std::string& path) {
    std::error_code ignored;
    std::filesystem::remove(nativePath(path), ignored);
}

bool replaceFile(const std::string& source, const std::string& destination) {
#if defined(_WIN32)
    const std::filesystem::path nativeSource = nativePath(source);
    const std::filesystem::path nativeDestination = nativePath(destination);
    return MoveFileExW(
        nativeSource.c_str(),
        nativeDestination.c_str(),
        MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH
    ) != 0;
#else
    return std::rename(source.c_str(), destination.c_str()) == 0;
#endif
}

std::string temporaryCandidate(const std::string& path, std::string_view purpose) {
    static std::atomic<std::uint64_t> counter{0};
    const auto tick = std::chrono::steady_clock::now().time_since_epoch().count();
    return path + "." + std::string(purpose) + "." + std::to_string(tick) + "." +
        std::to_string(counter.fetch_add(1, std::memory_order_relaxed));
}

Result createExclusiveSibling(const std::string& path,
                              std::string_view purpose,
                              std::string& temporary,
                              std::FILE*& file) {
    constexpr std::size_t attempts = 64;
    file = nullptr;
    for (std::size_t attempt = 0; attempt < attempts; ++attempt) {
        temporary = temporaryCandidate(path, purpose);
        errno = 0;
        file = openExclusiveFile(temporary);
        if (file) return Result::success();
        if (errno != EEXIST) {
            return Result::failure("Failed to create a temporary trace output beside: " + path);
        }
    }
    return Result::failure("Failed to reserve a unique temporary trace output beside: " + path);
}

Result reserveExclusiveSibling(const std::string& path,
                               std::string_view purpose,
                               std::string& temporary) {
    std::FILE* reservation = nullptr;
    Result result = createExclusiveSibling(path, purpose, temporary, reservation);
    if (!result) return result;
    if (std::fclose(reservation) != 0) {
        removeFile(temporary);
        return Result::failure("Failed to reserve a temporary trace output beside: " + path);
    }
    return Result::success();
}

std::uint64_t nextWriterOwner() {
    static std::atomic<std::uint64_t> next{1};
    return next.fetch_add(1, std::memory_order_relaxed);
}

enum class Base64Format { Standard, UrlUnpadded };

std::string base64Encode(std::string_view data, Base64Format format) {
    const char* alphabet = format == Base64Format::Standard
        ? "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
        : "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    if (data.size() > std::numeric_limits<std::size_t>::max() / 4 * 3) {
        return {};
    }
    std::string output;
    output.reserve((data.size() + 2) / 3 * 4);
    std::size_t i = 0;
    while (i + 3 <= data.size()) {
        const std::uint32_t value =
            (static_cast<std::uint32_t>(static_cast<unsigned char>(data[i])) << 16) |
            (static_cast<std::uint32_t>(static_cast<unsigned char>(data[i + 1])) << 8) |
            static_cast<std::uint32_t>(static_cast<unsigned char>(data[i + 2]));
        output.push_back(alphabet[(value >> 18) & 0x3f]);
        output.push_back(alphabet[(value >> 12) & 0x3f]);
        output.push_back(alphabet[(value >> 6) & 0x3f]);
        output.push_back(alphabet[value & 0x3f]);
        i += 3;
    }
    if (data.size() - i == 1) {
        const std::uint32_t value =
            static_cast<std::uint32_t>(static_cast<unsigned char>(data[i])) << 16;
        output.push_back(alphabet[(value >> 18) & 0x3f]);
        output.push_back(alphabet[(value >> 12) & 0x3f]);
    } else if (data.size() - i == 2) {
        const std::uint32_t value =
            (static_cast<std::uint32_t>(static_cast<unsigned char>(data[i])) << 16) |
            (static_cast<std::uint32_t>(static_cast<unsigned char>(data[i + 1])) << 8);
        output.push_back(alphabet[(value >> 18) & 0x3f]);
        output.push_back(alphabet[(value >> 12) & 0x3f]);
        output.push_back(alphabet[(value >> 6) & 0x3f]);
    }
    if (format == Base64Format::Standard && i < data.size()) {
        output.append(3 - (data.size() - i), '=');
    }
    return output;
}

Result brotliCompress(std::string_view input, std::string& output, unsigned quality) {
    const std::size_t capacity = BrotliEncoderMaxCompressedSize(input.size());
    if (capacity == 0 && !input.empty()) {
        return Result::failure("Brotli input is too large");
    }
    output.resize(std::max<std::size_t>(capacity, 1));
    std::size_t encodedSize = output.size();
    const BROTLI_BOOL encoded = BrotliEncoderCompress(
        static_cast<int>(quality),
        BROTLI_DEFAULT_WINDOW,
        BROTLI_MODE_TEXT,
        input.size(),
        reinterpret_cast<const std::uint8_t*>(input.data()),
        &encodedSize,
        reinterpret_cast<std::uint8_t*>(output.data())
    );
    if (encoded == BROTLI_FALSE) {
        output.clear();
        return Result::failure("Brotli compression failed");
    }
    output.resize(encodedSize);
    return Result::success();
}

bool writeAll(std::FILE* file, std::string_view bytes) {
    if (!file || bytes.empty()) return file != nullptr;
    return std::fwrite(bytes.data(), 1, bytes.size(), file) == bytes.size();
}

bool writeAll(const StreamWriter::Sink& sink, std::string_view bytes) {
    return sink(bytes);
}

template <typename Output>
bool writeAll(const Output& file, std::span<const std::string_view> chunks) {
    for (std::string_view chunk : chunks) {
        if (!writeAll(file, chunk)) return false;
    }
    return true;
}

bool startsWithAsciiCaseless(std::string_view text, std::string_view prefix) {
    if (text.size() < prefix.size()) return false;
    for (std::size_t i = 0; i < prefix.size(); ++i) {
        char ch = text[i];
        if (ch >= 'A' && ch <= 'Z') ch = static_cast<char>(ch - 'A' + 'a');
        if (ch != prefix[i]) return false;
    }
    return true;
}

// Script data is not entity-decoded. Only sequences that can end the element
// or enter the double-escaped state are broken, mirroring the build's
// rejection of the same sequences in inlined assets.
std::string scriptDataEscape(std::string_view text) {
    std::string output;
    output.reserve(text.size());
    for (std::size_t i = 0; i < text.size(); ++i) {
        output.push_back(text[i]);
        if (text[i] != '<') continue;
        const std::string_view rest = text.substr(i + 1);
        if (startsWithAsciiCaseless(rest, "/script") ||
            startsWithAsciiCaseless(rest, "script") || rest.starts_with("!--")) {
            output.push_back('\\');
        }
    }
    return output;
}

template <typename Output>
Result emitShell(const Output& file, const Limits& limits) {
    Limits assetLimits = limits;
    assetLimits.maxStringBytes = std::numeric_limits<std::size_t>::max();
    JsonSink decoderSource(assetLimits, std::numeric_limits<std::size_t>::max());
    if (!decoderSource.string(optimizer_trace_assets::brotliDecoderJs(), "Brotli decoder source")) {
        return sinkResult(decoderSource);
    }
    const std::string wasm = base64Encode(optimizer_trace_assets::brotliDecoderWasm(), Base64Format::UrlUnpadded);
    JsonSink wasmLiteral(assetLimits, std::numeric_limits<std::size_t>::max());
    if (!wasmLiteral.string(wasm, "Brotli decoder Wasm")) return sinkResult(wasmLiteral);

    const std::string_view prefix =
        "<html lang=\"en\"><head>\n"
        "<meta charset=\"utf-8\">\n"
        "<link rel=\"icon\" type=\"image/svg+xml\" sizes=\"any\" href=\"data:image/svg+xml;base64,";
    const std::string_view afterIcon =
        "\">\n"
        "<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\n"
        "<title>RBO Trace</title>\n<style>\n";
    const std::string_view decoderPrefix =
        "\n</style>\n<script>\n";
    const std::string_view decoderSetupA =
        "\nOptimizerTraceBrotliDecoder.workerSource=";
    const std::string_view decoderSetupB =
        ";\nOptimizerTraceBrotliDecoder.wasmBase64=";
    const std::string_view decoderSetupC =
        ";\nOptimizerTraceBrotliDecoder.setWasmBase64(OptimizerTraceBrotliDecoder.wasmBase64);\n"
        "</script>\n<script id=\"optimizer-trace-third-party-notices\" type=\"text/plain\" hidden>\n";
    const std::string notices = scriptDataEscape(
        std::string("brotli-dec-wasm v2.3.0\nLicense: MIT OR Apache-2.0\n\n") +
        std::string(optimizer_trace_assets::brotliDecoderLicense())
    );
    const std::string_view runtimePrefix = "\n</script>\n<script>\n";
    const std::string_view suffix =
        "\n</script>\n</head><body class=\"theme-stone-dark\">\n"
        "<div id=\"optimizer-trace-app\"></div>\n";

    if (!writeAll(file, "<!doctype html>\n") ||
        !writeAll(file, prefix) ||
        !writeAll(file, base64Encode(optimizer_trace_assets::faviconSvg(), Base64Format::Standard)) ||
        !writeAll(file, afterIcon) ||
        !writeAll(file, optimizer_trace_assets::css()) ||
        !writeAll(file, decoderPrefix) ||
        !writeAll(file, optimizer_trace_assets::brotliDecoderJs()) ||
        !writeAll(file, decoderSetupA) ||
        !writeAll(file, decoderSource.data()) ||
        !writeAll(file, decoderSetupB) ||
        !writeAll(file, wasmLiteral.data()) ||
        !writeAll(file, decoderSetupC) ||
        !writeAll(file, notices) ||
        !writeAll(file, runtimePrefix) ||
        !writeAll(file, optimizer_trace_assets::runtimeJs()) ||
        !writeAll(file, suffix)) {
        return Result::failure("Failed to write the trace HTML shell");
    }
    return Result::success();
}

struct TileFacts {
    std::size_t nodes = 0;
    std::size_t references = 0;
    std::size_t fields = 0;
    std::size_t widgets = 0;
    std::size_t collectionItems = 0;
    std::size_t targets = 0;
    bool hasFields = false;
    unsigned pinnedSpellings = 0;
};

Result validateTargets(const std::vector<Target>& targets,
                       const std::optional<Target>& primary,
                       const PlanNodes& planNodeIds) {
    const auto validate = [&](const Target& target) -> Result {
        if (!planNodeIds.contains(target.nodeId)) {
            return Result::failure(
                "Target references undeclared plan node id: " + target.nodeId
            );
        }
        return Result::success();
    };
    for (const Target& target : targets) {
        Result result = validate(target);
        if (!result) return result;
    }
    return primary ? validate(*primary) : Result::success();
}

template <typename Diagram>
Result validateGraph(const Diagram& graph, const PlanNodes& planNodeIds, const Limits& limits) {
    if (graph.nodes.size() > limits.maxGraphNodes || graph.edges.size() > limits.maxGraphEdges) {
        return Result::failure("Graph size limit exceeded");
    }
    IdSet nodeIds;
    for (const GraphNode& node : graph.nodes) {
        if (node.id.empty()) return Result::failure("Graph node id must not be empty");
        if (!nodeIds.emplace(node.id).second) {
            return Result::failure("Duplicate graph node id: " + node.id);
        }
        Result result = validateTargets(node.targets, node.primaryTarget, planNodeIds);
        if (!result) return result;
    }

    IdSet edgeIds;
    for (const auto& edge : graph.edges) {
        if (edge.id.empty()) return Result::failure("Graph edge id must not be empty");
        if (!edgeIds.emplace(edge.id).second) {
            return Result::failure("Duplicate graph edge id: " + edge.id);
        }
        if constexpr (std::is_same_v<Diagram, HypergraphWidget>) {
            IdSet members;
            for (const auto* side : {&edge.left, &edge.right}) {
                if (side->empty()) return Result::failure("Empty endpoint in hyperedge " + edge.id);
                for (const auto& id : *side) {
                    if (!nodeIds.contains(id) || !members.emplace(id).second) {
                        return Result::failure("Unknown or repeated node in hyperedge " + edge.id + ": " + id);
                    }
                }
            }
        } else {
            if (!nodeIds.contains(edge.from)) {
                return Result::failure("Graph edge " + edge.id + " references undeclared source node: " + edge.from);
            }
            if (!nodeIds.contains(edge.to)) {
                return Result::failure("Graph edge " + edge.id + " references undeclared destination node: " + edge.to);
            }
        }
        Result result = validateTargets(edge.targets, edge.primaryTarget, planNodeIds);
        if (!result) return result;
    }
    return Result::success();
}

Result validateWidgets(const std::vector<Widget>& widgets,
                       const PlanNodes& planNodeIds,
                       const Limits& limits,
                       IdSet* comparisons = nullptr) {
    struct PendingWidget {
        const Widget* widget;
        std::size_t depth;
    };
    std::vector<PendingWidget> stack;
    const auto pushWidgets = [&](const std::vector<Widget>& nested,
                                 std::size_t depth) {
        for (auto widget = nested.rbegin(); widget != nested.rend(); ++widget) {
            stack.push_back({&*widget, depth});
        }
    };
    pushWidgets(widgets, 1);

    while (!stack.empty()) {
        const PendingWidget pending = stack.back();
        stack.pop_back();
        if (pending.depth > limits.maxWidgetDepth) {
            return Result::failure("Widget depth limit exceeded");
        }

        const Widget& widget = *pending.widget;
        Result result = validateTargets(
            widget.targets, widget.primaryTarget, planNodeIds
        );
        if (!result) return result;

        if (const auto* graph = std::get_if<GraphWidget>(&widget.body)) {
            const auto& key = graph->graph.comparisonKey;
            if (!key.empty() && (!comparisons || !comparisons->emplace(key).second)) {
                return Result::failure("Expected a unique comparison key on a plan info graph");
            }
            result = validateGraph(graph->graph, planNodeIds, limits);
            if (!result) return result;
            continue;
        }
        if (const auto* graph = std::get_if<HypergraphWidget>(&widget.body)) {
            result = validateGraph(*graph, planNodeIds, limits);
            if (!result) return result;
            continue;
        }
        const auto* switcher = std::get_if<SwitcherWidget>(&widget.body);
        if (!switcher) continue;

        const std::size_t childDepth = pending.depth + 1;
        for (auto option = switcher->additionalOptions.rbegin();
             option != switcher->additionalOptions.rend();
             ++option) {
            pushWidgets(option->widgets, childDepth);
        }
        pushWidgets(switcher->firstOption.widgets, childDepth);
    }
    return Result::success();
}

Result validatePlanTreeAndCollectIds(const Node& root, PlanNodes& planNodeIds, const Limits& limits) {
    if (root.referenceId) return Result::failure("Plan root must be a node definition");
    bool hasReferences = false;
    std::size_t rows = 0;
    std::vector<std::pair<const Node*, std::size_t>> stack = {{&root, 1}};
    while (!stack.empty()) {
        const auto [current, depth] = stack.back();
        stack.pop_back();
        if (depth > limits.maxTreeDepth) return Result::failure("Plan depth limit exceeded");
        if (depth > limits.maxPathDepth) return Result::failure("Plan path depth limit exceeded");
        const Node& node = *current;
        if (!addWithin(rows, 1, limits.maxTreeRows) ||
            !addWithin(rows, node.fields.size(), limits.maxTreeRows)) {
            return Result::failure("Plan row limit exceeded");
        }
        if (node.referenceId) {
            hasReferences = true;
            if (node.referenceId->empty() || !node.id.empty() || !node.op.empty() ||
                !node.label.empty() || !node.fields.empty() || !node.children.empty() ||
                !node.inputLabels.empty() || node.color != OperatorColor::Default || !node.overviewLabel.empty()) {
                return Result::failure("Plan reference must name a node and contain no definition fields");
            }
            continue;
        }
        if (static_cast<std::size_t>(node.color) >= operatorColors.size()) {
            return Result::failure("Unknown operator color");
        }
        if (!node.inputLabels.empty()) {
            if (node.inputLabels.size() != node.children.size()) {
                return Result::failure("Plan input labels must align with children");
            }
            for (const std::string& label : node.inputLabels) {
                if (label.empty()) return Result::failure("Plan input label must not be empty");
            }
        }
        if (!node.id.empty()) {
            if (!planNodeIds.emplace(node.id, &node).second) {
                return Result::failure("Duplicate plan node id: " + node.id);
            }
        }
        // Avoid allocating a hash table for every short metadata list.
        IdSet fieldKeys;
        for (auto it = node.fields.begin(); it != node.fields.end(); ++it) {
            const Field& field = *it;
            if (field.key.empty()) {
                return Result::failure("Plan node field key must not be empty");
            }
            const bool duplicate = node.fields.size() <= 16
                ? std::any_of(node.fields.begin(), it, [&](const Field& prior) { return prior.key == field.key; })
                : !fieldKeys.insert(field.key).second;
            if (duplicate) {
                return Result::failure("Plan node field keys must be unique");
            }
        }
        for (const Node& child : node.children) stack.emplace_back(&child, depth + 1);
    }

    // For ordinary trees the depth check above already checked every path.
    if (!hasReferences) return Result::success();

    struct Frame { const Node* node; std::size_t next; std::size_t height; };
    std::vector<Frame> pending = {{&root, 0, 1}};
    std::unordered_map<const Node*, std::size_t> heights;
    std::unordered_set<const Node*> visiting = {&root};
    while (!pending.empty()) {
        Frame& frame = pending.back();
        if (frame.next == frame.node->children.size()) {
            heights.emplace(frame.node, frame.height);
            visiting.erase(frame.node);
            pending.pop_back();
            continue;
        }
        const Node* child = &frame.node->children[frame.next];
        if (child->referenceId) {
            const auto found = planNodeIds.find(*child->referenceId);
            if (found == planNodeIds.end()) return Result::failure("Unknown plan reference: " + *child->referenceId);
            child = found->second;
        }
        const auto height = heights.find(child);
        if (height == heights.end()) {
            if (!visiting.insert(child).second) return Result::failure("Cyclic plan reference");
            if (pending.size() >= limits.maxPathDepth) return Result::failure("Plan path depth limit exceeded");
            pending.push_back({child, 0, 1});
        } else {
            frame.height = std::max(frame.height, height->second + 1);
            if (frame.height > limits.maxPathDepth) return Result::failure("Plan path depth limit exceeded");
            ++frame.next;
        }
    }
    return Result::success();
}

Result validateTreeWidgets(const Node& root,
                           const PlanNodes& planNodeIds,
                           const Limits& limits) {
    std::vector<const Node*> stack = {&root};
    while (!stack.empty()) {
        const Node& node = *stack.back();
        stack.pop_back();
        for (const Field& field : node.fields) {
            Result result = validateWidgets(field.details, planNodeIds, limits);
            if (!result) return result;
        }
        for (const Node& child : node.children) stack.push_back(&child);
    }
    return Result::success();
}

Result validateTileIdentities(const Tile& tile, const Limits& limits) {
    PlanNodes planNodeIds;
    if (const Node* root = std::get_if<Node>(&tile.body)) {
        Result result = validatePlanTreeAndCollectIds(*root, planNodeIds, limits);
        if (!result) return result;
        result = validateTreeWidgets(*root, planNodeIds, limits);
        if (!result) return result;
    }
    if (tile.bindings && tile.bindings->symbols) {
        const auto& table = *tile.bindings->symbols;
        if (table.title.empty() || table.rows.empty() || table.rows.size() > limits.maxTargets ||
            (tile.info && tile.info->tabs.size() >= limits.maxInfoTabs)) {
            return Result::failure("Invalid symbol table size or title");
        }
        IdSet ids;
        for (const auto& entry : table.rows) {
            if (entry.binding >= tile.bindings->rows.size()) return Result::failure("Unknown symbol binding");
            const auto& row = tile.bindings->rows[entry.binding];
            if (row[1].empty() || !ids.emplace(row[1]).second) return Result::failure("Duplicate or empty symbol ID");
            if (!entry.definition.empty() && !planNodeIds.contains(entry.definition)) {
                return Result::failure("Unknown symbol definition");
            }
        }
    }
    if (!tile.info) return Result::success();
    IdSet comparisons;
    for (const InfoTab& tab : tile.info->tabs) {
        Result result = validateTargets(tab.targets, tab.primaryTarget, planNodeIds);
        if (!result) return result;
        result = validateWidgets(tab.widgets, planNodeIds, limits, planNodeIds.empty() ? nullptr : &comparisons);
        if (!result) return result;
    }
    return Result::success();
}

bool emitTarget(JsonSink& out, const Target& target) {
    if (!out.raw("{\"type\":")) return false;
    if (!out.string(target.kind == Target::Kind::Node ? "node" : "subtree", "target type")) {
        return false;
    }
    if (!out.raw(",\"nodeId\":")) return false;
    if (!out.identity(target.nodeId, "target node id")) return false;
    return out.raw("}");
}

bool emitTargetFields(JsonSink& out,
                      const std::vector<Target>& targets,
                      const std::optional<Target>& primary,
                      TileFacts& facts,
                      const Limits& limits) {
    if (!addWithin(facts.targets, targets.size(), limits.maxTargets) ||
        (primary && !addWithin(facts.targets, 1, limits.maxTargets))) {
        return false;
    }
    if (!targets.empty()) {
        if (!out.raw(",\"targets\":[")) return false;
        for (std::size_t i = 0; i < targets.size(); ++i) {
            if (i && !out.raw(",")) return false;
            if (!emitTarget(out, targets[i])) return false;
        }
        if (!out.raw("]")) return false;
    }
    if (primary) {
        if (!out.raw(",\"primaryTarget\":")) return false;
        if (!emitTarget(out, *primary)) return false;
    }
    return true;
}

bool emitWidgets(JsonSink&,
                 const std::vector<Widget>&,
                 TileFacts&,
                 const Limits&,
                 std::size_t);

std::string_view graphRankDirection(GraphLayout::Direction direction) {
    switch (direction) {
        case GraphLayout::Direction::TopToBottom: return "TB";
        case GraphLayout::Direction::BottomToTop: return "BT";
        case GraphLayout::Direction::LeftToRight: return "LR";
        case GraphLayout::Direction::RightToLeft: return "RL";
    }
    return {};
}

bool emitGraphLayout(JsonSink& out, const Graph& graph) {
    constexpr double maxRankSeparation = 400.0;
    constexpr double maxNodeSeparation = 200.0;
    const std::string_view direction = graphRankDirection(graph.layout.direction);
    const auto validSpacing = [](const std::optional<double>& value, double maximum) {
        return !value || (std::isfinite(*value) && *value >= 0.0 && *value <= maximum);
    };
    if (!validSpacing(graph.layout.rankSeparation, maxRankSeparation) ||
        !validSpacing(graph.layout.nodeSeparation, maxNodeSeparation)) {
        return false;
    }

    if (!out.raw("{\"layout\":{\"rankdir\":")) return false;
    if (!out.string(direction, "graph rank direction")) return false;
    if (graph.layout.rankSeparation) {
        if (!out.raw(",\"ranksep\":")) return false;
        if (!out.number(*graph.layout.rankSeparation)) return false;
    }
    if (graph.layout.nodeSeparation) {
        if (!out.raw(",\"nodesep\":")) return false;
        if (!out.number(*graph.layout.nodeSeparation)) return false;
    }
    return out.raw("}");
}

bool emitEndpoint(JsonSink& out, const std::vector<std::string>& ids) {
    if (!out.raw("[")) return false;
    for (std::size_t i = 0; i < ids.size(); ++i) {
        if (i && !out.raw(",")) return false;
        if (!out.identity(ids[i], "hyperedge member")) return false;
    }
    return out.raw("]");
}

template <typename Diagram>
bool emitGraphItems(JsonSink& out, const Diagram& graph, TileFacts& facts, const Limits& limits) {
    if (!out.raw(",\"nodes\":[")) return false;
    for (std::size_t i = 0; i < graph.nodes.size(); ++i) {
        const GraphNode& node = graph.nodes[i];
        if (i && !out.raw(",")) return false;
        if (!out.raw("{\"id\":")) return false;
        if (!out.identity(node.id, "graph node id") || !out.raw(",\"title\":")) return false;
        if (!out.string(node.title, "graph node title")) return false;
        if (!node.text.empty()) {
            if (!out.raw(",\"text\":")) return false;
            if (!out.string(node.text, "graph node text")) return false;
        }
        if (!emitTargetFields(out, node.targets, node.primaryTarget, facts, limits) ||
            !out.raw("}")) {
            return false;
        }
    }
    if (!out.raw("],\"edges\":[")) return false;
    for (std::size_t i = 0; i < graph.edges.size(); ++i) {
        const auto& edge = graph.edges[i];
        if (i && !out.raw(",")) return false;
        if constexpr (std::is_same_v<Diagram, HypergraphWidget>) {
            if (!addWithin(facts.collectionItems, edge.left.size() + edge.right.size(), limits.maxCollectionItems) ||
                !out.raw("{\"left\":") || !emitEndpoint(out, edge.left) ||
                !out.raw(",\"right\":") || !emitEndpoint(out, edge.right)) return false;
        } else {
            if (!out.raw("{\"from\":")) return false;
            if (!out.identity(edge.from, "graph edge source") || !out.raw(",\"to\":")) return false;
            if (!out.identity(edge.to, "graph edge destination")) return false;
        }
        if (!edge.id.empty()) {
            if (!out.raw(",\"id\":")) return false;
            if (!out.identity(edge.id, "graph edge id")) return false;
        }
        if (!edge.label.empty()) {
            if (!out.raw(",\"label\":")) return false;
            if (!out.string(edge.label, "graph edge label")) return false;
        }
        if (!edge.text.empty()) {
            if (!out.raw(",\"text\":")) return false;
            if (!out.string(edge.text, "graph edge text")) return false;
        }
        if (!emitTargetFields(out, edge.targets, edge.primaryTarget, facts, limits) ||
            !out.raw("}")) {
            return false;
        }
    }
    return out.raw("]");
}

bool emitWidget(JsonSink& out,
                const Widget& widget,
                TileFacts& facts,
                const Limits& limits,
                std::size_t depth) {
    if (depth > limits.maxWidgetDepth || facts.widgets >= limits.maxWidgets) return false;
    ++facts.widgets;
    if (!out.raw("{")) return false;

    const bool bodyOk = std::visit([&](const auto& body) -> bool {
        using Body = std::decay_t<decltype(body)>;
        if constexpr (std::is_same_v<Body, TextWidget>) {
            if (!out.raw("\"type\":\"text\",\"title\":")) return false;
            if (!out.string(body.title, "text widget title") || !out.raw(",\"text\":")) {
                return false;
            }
            if (!out.string(body.text, "text widget body")) return false;
            if (!body.wrap && !out.raw(",\"wrap\":false")) return false;
            return !body.lineNumbers || out.raw(",\"lineNumbers\":true");
        } else if constexpr (std::is_same_v<Body, TableWidget>) {
            if (body.rows.size() > limits.maxCollectionItems - facts.collectionItems) return false;
            facts.collectionItems += body.rows.size();
            if (!out.raw("\"type\":\"table\",\"title\":")) return false;
            if (!out.string(body.title, "table widget title") || !out.raw(",\"rows\":[")) {
                return false;
            }
            for (std::size_t i = 0; i < body.rows.size(); ++i) {
                if (i && !out.raw(",")) return false;
                if (!out.raw("[")) return false;
                if (!out.string(body.rows[i].first, "table key") || !out.raw(",")) return false;
                if (!out.string(body.rows[i].second, "table value") || !out.raw("]")) return false;
            }
            if (!out.raw("]")) return false;
            if (body.monospaceKeys || body.monospaceValues) {
                if (!out.raw(",\"monospace\":{")) return false;
                bool comma = false;
                if (body.monospaceKeys) {
                    if (!out.raw("\"key\":true")) return false;
                    comma = true;
                }
                if (body.monospaceValues) {
                    if (comma && !out.raw(",")) return false;
                    if (!out.raw("\"value\":true")) return false;
                }
                if (!out.raw("}")) return false;
            }
            return true;
        } else if constexpr (std::is_same_v<Body, ListWidget>) {
            if (body.items.size() > limits.maxCollectionItems - facts.collectionItems) return false;
            facts.collectionItems += body.items.size();
            if (!out.raw("\"type\":\"list\",\"title\":")) return false;
            if (!out.string(body.title, "list widget title")) return false;
            if (body.ordered && !out.raw(",\"ordered\":true")) return false;
            if (!out.raw(",\"items\":[")) return false;
            for (std::size_t i = 0; i < body.items.size(); ++i) {
                if (i && !out.raw(",")) return false;
                if (!out.raw("{\"text\":")) return false;
                if (!out.string(body.items[i].text, "list item")) return false;
                if (!body.items[i].detail.empty()) {
                    if (!out.raw(",\"detail\":")) return false;
                    if (!out.string(body.items[i].detail, "list item detail")) return false;
                }
                if (!out.raw("}")) return false;
            }
            if (!out.raw("]")) return false;
            if (body.monospaceText || body.monospaceDetails) {
                if (!out.raw(",\"monospace\":{")) return false;
                bool comma = false;
                if (body.monospaceText) {
                    if (!out.raw("\"text\":true")) return false;
                    comma = true;
                }
                if (body.monospaceDetails) {
                    if (comma && !out.raw(",")) return false;
                    if (!out.raw("\"detail\":true")) return false;
                }
                if (!out.raw("}")) return false;
            }
            return true;
        } else if constexpr (std::is_same_v<Body, WarningWidget>) {
            if (!out.raw("\"type\":\"warning\",\"title\":")) return false;
            if (!out.string(body.title, "warning title") || !out.raw(",\"severity\":")) {
                return false;
            }
            if (!out.string(warningSeverityName(body.severity), "warning severity") ||
                !out.raw(",\"message\":")) {
                return false;
            }
            if (!out.string(body.message, "warning message") || !out.raw(",\"details\":")) {
                return false;
            }
            return out.string(body.details, "warning details");
        } else if constexpr (std::is_same_v<Body, HypergraphWidget>) {
            return out.raw("\"type\":\"hypergraph\",\"title\":") &&
                out.string(body.title, "hypergraph title") && emitGraphItems(out, body, facts, limits);
        } else if constexpr (std::is_same_v<Body, GraphWidget>) {
            if (!out.raw("\"type\":\"graph\",\"title\":")) return false;
            if (!out.string(body.title, "graph widget title") || !out.raw(",\"graph\":")) {
                return false;
            }
            if (!emitGraphLayout(out, body.graph) || !emitGraphItems(out, body.graph, facts, limits)) return false;
            if (!body.graph.comparisonKey.empty() &&
                (!out.raw(",\"comparisonKey\":") || !out.identity(body.graph.comparisonKey, "graph comparison key"))) return false;
            if (!body.graph.directed && !out.raw(",\"directed\":false")) return false;
            if (!out.raw("}")) return false;
            if (body.monospaceNodes || body.monospaceEdges) {
                if (!out.raw(",\"monospace\":{")) return false;
                bool comma = false;
                if (body.monospaceNodes) {
                    if (!out.raw("\"node\":true")) return false;
                    comma = true;
                }
                if (body.monospaceEdges) {
                    if (comma && !out.raw(",")) return false;
                    if (!out.raw("\"edge\":true")) return false;
                }
                if (!out.raw("}")) return false;
            }
            return true;
        } else {
            if (facts.collectionItems >= limits.maxCollectionItems ||
                body.additionalOptions.size() >
                    limits.maxCollectionItems - facts.collectionItems - 1) {
                return false;
            }
            const std::size_t optionCount = body.additionalOptions.size() + 1;
            facts.collectionItems += optionCount;
            if (!out.raw("\"type\":\"switcher\",\"title\":")) return false;
            if (!out.string(body.title, "switcher title")) return false;
            if (!out.raw(",\"options\":[")) return false;
            for (std::size_t i = 0; i < optionCount; ++i) {
                const SwitcherOption& option = i == 0
                    ? body.firstOption
                    : body.additionalOptions[i - 1];
                if (i && !out.raw(",")) return false;
                if (!out.raw("{\"title\":")) return false;
                if (!out.string(option.title, "switcher option title") ||
                    !out.raw(",\"widgets\":")) {
                    return false;
                }
                if (!emitWidgets(out, option.widgets, facts, limits, depth + 1) ||
                    !out.raw("}")) {
                    return false;
                }
            }
            return out.raw("]");
        }
    }, widget.body);
    if (!bodyOk) return false;
    if (!emitTargetFields(out, widget.targets, widget.primaryTarget, facts, limits)) return false;
    return out.raw("}");
}

bool emitWidgets(JsonSink& out,
                 const std::vector<Widget>& widgets,
                 TileFacts& facts,
                 const Limits& limits,
                 std::size_t depth) {
    if (!out.raw("[")) return false;
    for (std::size_t i = 0; i < widgets.size(); ++i) {
        if (i && !out.raw(",")) return false;
        if (!emitWidget(out, widgets[i], facts, limits, depth)) return false;
    }
    return out.raw("]");
}

bool emitInfoPanel(JsonSink& out,
                   const InfoPanel& panel,
                   TileFacts& facts,
                   const Limits& limits) {
    if (panel.tabs.size() > limits.maxInfoTabs) return false;
    if (!out.raw("{\"tabs\":[")) return false;
    for (std::size_t i = 0; i < panel.tabs.size(); ++i) {
        const InfoTab& tab = panel.tabs[i];
        if (i && !out.raw(",")) return false;
        if (!out.raw("{\"title\":")) return false;
        if (!out.string(tab.title, "info tab title") || !out.raw(",\"widgets\":")) return false;
        if (!emitWidgets(out, tab.widgets, facts, limits, 1)) return false;
        if (!emitTargetFields(out, tab.targets, tab.primaryTarget, facts, limits) ||
            !out.raw("}")) {
            return false;
        }
    }
    return out.raw("]}");
}

bool emitFields(JsonSink& out,
                const Node& node,
                TileFacts& facts,
                const Limits& limits,
                const StringSet& pinnedKeys) {
    if (addWouldOverflow(facts.nodes, facts.fields) ||
        facts.nodes + facts.fields + facts.references > limits.maxTreeRows ||
        node.fields.size() > limits.maxTreeRows - facts.nodes - facts.fields - facts.references) {
        return false;
    }
    facts.fields += node.fields.size();
    facts.hasFields = facts.hasFields || !node.fields.empty();
    if (!out.raw("[")) return false;
    for (std::size_t i = 0; i < node.fields.size(); ++i) {
        const Field& field = node.fields[i];
        if (i && !out.raw(",")) return false;
        if (!out.raw("{\"key\":")) return false;
        if (!out.identity(field.key, "node field key")) return false;
        if (!field.note.empty()) {
            if (!field.members.empty() || !field.details.empty()) return false;
            if (!out.raw(",\"note\":") || !out.string(field.note, "node field note")) return false;
        }
        if (!field.members.empty()) {
            bool details = false;
            if (!field.value.empty() || !field.details.empty() ||
                (field.describeMembers && !addWithin(facts.collectionItems, field.members.size(), limits.maxCollectionItems)) ||
                !out.raw(field.describeMembers ? ",\"members\":" : ",\"value\":") ||
                !out.memberList(field, details) || !out.raw("}")) return false;
            if (details && ++facts.widgets > limits.maxWidgets) return false;
            if (pinnedKeys.count(field.key)) facts.pinnedSpellings |= JsonSink::AllSpellings;
            continue;
        }
        if (!out.raw(",\"value\":")) return false;
        if (pinnedKeys.count(field.key)) {
            if (!out.projectedString(field.value, "node field value", facts.pinnedSpellings)) return false;
        } else if (!out.string(field.value, "node field value")) return false;
        if (!field.details.empty()) {
            if (!out.raw(",\"details\":")) return false;
            if (!emitWidgets(out, field.details, facts, limits, 1)) return false;
        }
        if (!out.raw("}")) return false;
    }
    return out.raw("]");
}

bool emitTree(JsonSink& out,
              const Node& root,
              TileFacts& facts,
              const Limits& limits,
              const StringSet& pinnedKeys) {
    struct Frame {
        const Node* node;
        std::size_t nextChild;
        std::size_t depth;
        bool opened;
    };

    std::vector<Frame> stack;
    stack.push_back({&root, 0, 1, false});
    while (!stack.empty()) {
        Frame& frame = stack.back();
        const Node& node = *frame.node;
        if (!frame.opened) {
            if (frame.depth > limits.maxTreeDepth ||
                addWouldOverflow(facts.nodes, facts.fields) ||
                facts.nodes + facts.fields + facts.references >= limits.maxTreeRows) {
                return false;
            }
            if (node.referenceId) {
                ++facts.references;
                if (!out.raw("{\"ref\":") || !out.identity(*node.referenceId, "plan reference") ||
                    !out.raw("}")) return false;
                stack.pop_back();
                continue;
            }
            ++facts.nodes;
            if (!out.raw("{")) return false;
            if (!node.id.empty() && (!out.raw("\"id\":") ||
                !out.identity(node.id, "tree node id") || !out.raw(","))) return false;
            if (!out.raw("\"op\":")) return false;
            if (!out.identity(node.op, "tree node operator")) return false;
            if (node.color != OperatorColor::Default &&
                (!out.raw(",\"color\":\"") || !out.raw(operatorColors[static_cast<std::size_t>(node.color)]) ||
                 !out.raw("\""))) return false;
            if (!node.overviewLabel.empty() &&
                (!out.raw(",\"overviewLabel\":") || !out.string(node.overviewLabel, "tree overview label"))) return false;
            if (!out.raw(",\"label\":") || !out.string(node.label, "tree node label") || !out.raw(",\"fields\":")) return false;
            if (!emitFields(out, node, facts, limits, pinnedKeys)) return false;
            if (!node.inputLabels.empty()) {
                if (!out.raw(",\"inputLabels\":[")) return false;
                for (std::size_t i = 0; i < node.inputLabels.size(); ++i) {
                    if (i && !out.raw(",")) return false;
                    if (!out.inputLabel(node.inputLabels[i])) return false;
                }
                if (!out.raw("]")) return false;
            }
            if (!out.raw(",\"children\":[")) return false;
            frame.opened = true;
        }
        if (frame.nextChild < node.children.size()) {
            if (frame.nextChild++ && !out.raw(",")) return false;
            stack.push_back({&node.children[frame.nextChild - 1], 0, frame.depth + 1, false});
            continue;
        }
        if (!out.raw("]}")) return false;
        stack.pop_back();
    }
    return true;
}

bool samePlanIdentity(const Node& base, const Node& alternate) {
    std::vector<std::pair<const Node*, const Node*>> pending{{&base, &alternate}};
    while (!pending.empty()) {
        const auto [left, right] = pending.back();
        pending.pop_back();
        if (left->id != right->id || left->op != right->op || left->referenceId != right->referenceId ||
            left->inputLabels != right->inputLabels || left->fields.size() != right->fields.size() ||
            left->children.size() != right->children.size()) return false;
        for (std::size_t i = 0; i < left->fields.size(); ++i) {
            if (left->fields[i].key != right->fields[i].key) return false;
        }
        for (std::size_t i = 0; i < left->children.size(); ++i) {
            pending.emplace_back(&left->children[i], &right->children[i]);
        }
    }
    return true;
}

struct SerializedTile {
    std::size_t projectedBytes = 0;
    std::string record;
    std::string payload;
};

Result serializeTile(const Limits& limits,
                     std::string_view groupId,
                     std::string_view tileId,
                     const StringSet& pinnedKeys,
                     const Tile& tile,
                     SerializedTile& serialized) {
    if (tile.textRepresentation && !std::holds_alternative<Node>(tile.body)) {
        return Result::failure("Text representation requires a tree tile");
    }
    if (tile.textLanguage != TextLanguage::Plain && !std::holds_alternative<std::string>(tile.body)) {
        return Result::failure("Text language requires a text tile");
    }
    if (tile.bindings && (tile.bindings->prefix.empty() || !std::holds_alternative<Node>(tile.body) || tile.columnNames)) {
        return Result::failure("Text bindings require a prefix and one tree presentation");
    }
    Result identityResult = validateTileIdentities(tile, limits);
    if (!identityResult) return identityResult;

    JsonSink payload(limits, limits.maxTileBytes);
    payload.bind(tile.bindings.get());
    TileFacts facts;
    if (std::holds_alternative<Node>(tile.body)) {
        if (!payload.raw("{\"tree\":")) return sinkResult(payload);
        if (!emitTree(payload, std::get<Node>(tile.body), facts, limits, pinnedKeys)) {
            return payload.ok()
                ? Result::failure("Tree, field, widget, graph, or target limit exceeded")
                : sinkResult(payload);
        }
        if (tile.textRepresentation &&
            (!payload.raw(",\"text\":") ||
             !payload.string(*tile.textRepresentation, "plan text representation", limits.maxTileBytes))) {
            return sinkResult(payload);
        }
    } else {
        if (!payload.raw("{\"text\":")) return sinkResult(payload);
        if (!payload.string(std::get<std::string>(tile.body), "text tile body", limits.maxTileBytes)) {
            return sinkResult(payload);
        }
        if (tile.textLanguage == TextLanguage::Sql && !payload.raw(",\"language\":\"sql\"")) return sinkResult(payload);
    }
    if (tile.info && !tile.info->tabs.empty()) {
        if (!payload.raw(",\"infoPanel\":")) return sinkResult(payload);
        if (!emitInfoPanel(payload, *tile.info, facts, limits)) {
            return payload.ok()
                ? Result::failure("Info panel, widget, graph, or target limit exceeded")
                : sinkResult(payload);
        }
    }
    const bool hasSymbols = tile.bindings && tile.bindings->symbols;
    if (hasSymbols) {
        const auto& table = *tile.bindings->symbols;
        if (!addWithin(facts.targets, table.rows.size(), limits.maxTargets) ||
            !addWithin(facts.collectionItems, table.rows.size(), limits.maxCollectionItems) ||
            !payload.symbolTable(table)) {
            return payload.ok() ? Result::failure("Symbol table limit exceeded") : sinkResult(payload);
        }
    }
    if (!payload.finishBindings(serialized.projectedBytes) || !payload.raw("}")) return sinkResult(payload);

    JsonSink record(limits, limits.maxMetadataBytes);
    if (!record.raw("{\"type\":\"tile\",\"groupId\":")) return sinkResult(record);
    if (!record.string(groupId, "group id") || !record.raw(",\"tile\":{\"id\":")) {
        return sinkResult(record);
    }
    if (!record.string(tileId, "tile id") || !record.raw(",\"title\":")) {
        return sinkResult(record);
    }
    if (!record.string(tile.title, "tile title") || !record.raw(",\"type\":")) {
        return sinkResult(record);
    }
    const bool isTree = std::holds_alternative<Node>(tile.body);
    if (!record.string(isTree ? "tree" : "text", "tile type")) {
        return sinkResult(record);
    }
    if (isTree &&
            (!record.raw(",\"nodeCount\":") || !record.integer(facts.nodes))) {
        return sinkResult(record);
    }
    if (!tile.series.empty()) {
        if (!isTree) return Result::failure("Only a tree tile may declare a series");
        if (!record.raw(",\"series\":") || !record.string(tile.series, "plan series")) return sinkResult(record);
    }
    if (!record.raw(",\"features\":{\"fields\":")) {
        return sinkResult(record);
    }
    if (!record.raw(facts.hasFields ? "true" : "false") || !record.raw(",\"pinned\":")) {
        return sinkResult(record);
    }
    if (facts.pinnedSpellings && facts.pinnedSpellings != JsonSink::AllSpellings) {
        return Result::failure("Column spellings disagree on pinned field availability");
    }
    if (!record.raw(facts.pinnedSpellings ? "true" : "false") ||
        !record.raw(",\"info\":")) {
        return sinkResult(record);
    }
    const bool hasTabs = tile.info && !tile.info->tabs.empty();
    if (!record.raw(hasTabs || hasSymbols ? "true" : "false")) return sinkResult(record);
    // An index is a reference tool. Keep the plan height when there is no
    // producer-authored evidence to show in the panel by default.
    if (hasSymbols && !hasTabs && !record.raw(",\"infoCollapsed\":true")) return sinkResult(record);
    if (tile.textRepresentation && !record.raw(",\"text\":true")) return sinkResult(record);
    if (!record.raw("}}}")) {
        return sinkResult(record);
    }
    serialized.record = record.take();
    serialized.payload = payload.take();
    return Result::success();
}

Result appendStringArray(JsonSink& out,
                         std::string_view name,
                         const std::vector<std::string>& values,
                         std::string_view valueLabel) {
    if (!out.raw(",\"" + std::string(name) + "\":[")) return sinkResult(out);
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i && !out.raw(",")) return sinkResult(out);
        if (!out.string(values[i], valueLabel)) return sinkResult(out);
    }
    return out.raw("]") ? Result::success() : sinkResult(out);
}

Result emitPresets(JsonSink& out,
                   std::string_view name,
                   const std::vector<FieldPreset>& presets) {
    if (!out.raw(",\"" + std::string(name) + "\":[")) return sinkResult(out);
    for (std::size_t i = 0; i < presets.size(); ++i) {
        if (i && !out.raw(",")) return sinkResult(out);
        if (!out.raw("{\"label\":")) return sinkResult(out);
        if (!out.string(presets[i].label, "field preset label") || !out.raw(",\"keys\":[")) {
            return sinkResult(out);
        }
        for (std::size_t k = 0; k < presets[i].keys.size(); ++k) {
            const std::string& key = presets[i].keys[k];
            if (k && !out.raw(",")) return sinkResult(out);
            if (!out.string(key, "field preset key")) return sinkResult(out);
        }
        if (!out.raw("]}")) return sinkResult(out);
    }
    return out.raw("]") ? Result::success() : sinkResult(out);
}

Result validatePresetKeys(const std::vector<FieldPreset>& presets,
                          const IdSet& declaredKeys,
                          std::string_view presetKind) {
    for (const FieldPreset& preset : presets) {
        IdSet presetKeys;
        for (const std::string& key : preset.keys) {
            if (key.empty()) {
                return Result::failure(
                    std::string(presetKind) + " key must not be empty"
                );
            }
            if (!presetKeys.insert(key).second) {
                return Result::failure(
                    std::string(presetKind) + " keys must be unique"
                );
            }
            if (!declaredKeys.contains(key)) {
                return Result::failure(
                    std::string(presetKind) + " key is not declared"
                );
            }
        }
    }
    return Result::success();
}

Result validateTraceMetadata(const TraceMetadata& trace, StringSet& pinnedKeys) {
    IdSet declaredKeys;
    for (const FieldDefinition& definition : trace.fieldDefinitions) {
        if (definition.key.empty()) {
            return Result::failure("Field definition key must not be empty");
        }
        if (!declaredKeys.insert(definition.key).second) {
            return Result::failure("Field definition keys must be unique");
        }
    }

    IdSet seenPinnedKeys;
    for (const std::string& key : trace.pinnedFields) {
        if (key.empty()) {
            return Result::failure("Pinned field key must not be empty");
        }
        if (!seenPinnedKeys.insert(key).second) {
            return Result::failure("Pinned field keys must be unique");
        }
        if (!declaredKeys.contains(key)) {
            return Result::failure("Pinned field key is not declared");
        }
    }

    if (trace.comparisonFields) {
        IdSet seen;
        for (const auto& key : *trace.comparisonFields) {
            if (!declaredKeys.contains(key) || !seen.insert(key).second) {
                return Result::failure("Comparison field must be declared and unique: " + key);
            }
        }
    }
    Result result = validatePresetKeys(
        trace.pinnedFieldPresets,
        declaredKeys,
        "Pinned field preset"
    );
    if (!result) return result;
    result = validatePresetKeys(
        trace.diffFieldPresets,
        declaredKeys,
        "Diff field preset"
    );
    if (!result) return result;

    pinnedKeys.insert(trace.pinnedFields.begin(), trace.pinnedFields.end());
    return Result::success();
}

struct TraceSerialization {
    std::string record;
    StringSet pinnedKeys;
};

Result serializeTrace(const Limits& limits,
                      std::string_view id,
                      const TraceMetadata& trace,
                      TraceSerialization& serialized) {
    std::size_t metadataItems = 0;
    if (!addWithin(metadataItems, trace.fieldDefinitions.size(), limits.maxCollectionItems) ||
        !addWithin(metadataItems, trace.pinnedFields.size(), limits.maxCollectionItems) ||
        (trace.comparisonFields && !addWithin(metadataItems, trace.comparisonFields->size(), limits.maxCollectionItems)) ||
        !addWithin(metadataItems, trace.pinnedFieldPresets.size(), limits.maxCollectionItems) ||
        !addWithin(metadataItems, trace.diffFieldPresets.size(), limits.maxCollectionItems)) {
        return Result::failure("Trace metadata exceeds the collection item limit");
    }
    for (const FieldPreset& preset : trace.pinnedFieldPresets) {
        if (!addWithin(metadataItems, preset.keys.size(), limits.maxCollectionItems)) {
            return Result::failure("Trace metadata exceeds the collection item limit");
        }
    }
    for (const FieldPreset& preset : trace.diffFieldPresets) {
        if (!addWithin(metadataItems, preset.keys.size(), limits.maxCollectionItems)) {
            return Result::failure("Trace metadata exceeds the collection item limit");
        }
    }
    Result result = validateTraceMetadata(trace, serialized.pinnedKeys);
    if (!result) return result;

    JsonSink out(limits, limits.maxMetadataBytes);
    if (!out.raw("{\"type\":\"trace\",\"trace\":{\"id\":")) return sinkResult(out);
    if (!out.string(id, "trace id") || !out.raw(",\"name\":")) return sinkResult(out);
    if (!out.string(trace.title, "trace title") || !out.raw(",\"fieldDefinitions\":[")) {
        return sinkResult(out);
    }
    for (std::size_t i = 0; i < trace.fieldDefinitions.size(); ++i) {
        const FieldDefinition& definition = trace.fieldDefinitions[i];
        if (i && !out.raw(",")) return sinkResult(out);
        if (!out.raw("{\"key\":")) return sinkResult(out);
        if (!out.string(definition.key, "field definition key") || !out.raw(",\"label\":")) {
            return sinkResult(out);
        }
        if (!out.string(definition.label, "field definition label") ||
            (definition.inlineDiff && !out.raw(",\"inlineDiff\":true")) || !out.raw("}")) {
            return sinkResult(out);
        }
    }
    if (!out.raw("]")) return sinkResult(out);
    result = appendStringArray(out, "pinnedFields", trace.pinnedFields, "pinned field");
    if (!result) return result;
    if (trace.comparisonFields) {
        result = appendStringArray(out, "comparisonFields", *trace.comparisonFields, "comparison field");
        if (!result) return result;
    }
    result = emitPresets(out, "pinnedFieldPresets", trace.pinnedFieldPresets);
    if (!result) return result;
    result = emitPresets(out, "diffFieldPresets", trace.diffFieldPresets);
    if (!result) return result;
    if (!out.raw("}}")) return sinkResult(out);
    serialized.record = out.take();
    return Result::success();
}

Result serializeStage(const Limits& limits,
                      std::string_view traceId,
                      std::string_view stageId,
                      std::string_view name,
                      std::string& record) {
    JsonSink out(limits, limits.maxMetadataBytes);
    if (!out.raw("{\"type\":\"stage\",\"traceId\":")) return sinkResult(out);
    if (!out.string(traceId, "trace id") || !out.raw(",\"stage\":{\"id\":")) {
        return sinkResult(out);
    }
    if (!out.string(stageId, "stage id") || !out.raw(",\"name\":")) return sinkResult(out);
    if (!out.string(name, "stage name") || !out.raw("}}")) return sinkResult(out);
    record = out.take();
    return Result::success();
}

Result serializeGroup(const Limits& limits,
                      std::string_view stageId,
                      std::string_view groupId,
                      std::string_view name,
                      std::string& record) {
    JsonSink out(limits, limits.maxMetadataBytes);
    if (!out.raw("{\"type\":\"group\",\"stageId\":")) return sinkResult(out);
    if (!out.string(stageId, "stage id") || !out.raw(",\"group\":{\"id\":")) {
        return sinkResult(out);
    }
    if (!out.string(groupId, "group id") || !out.raw(",\"name\":")) {
        return sinkResult(out);
    }
    if (!out.string(name, "group name") || !out.raw("}}")) return sinkResult(out);
    record = out.take();
    return Result::success();
}

struct ColumnPayloads {
    std::string ids;
    std::string explain;
};

Result emitEnvelope(JsonSink& block, const std::string& payload, unsigned quality) {
    std::string compressed;
    Result result = brotliCompress(payload, compressed, quality);
    if (!result) return result;
    const auto encoded = base64Encode(compressed, Base64Format::UrlUnpadded);
    if (!compressed.empty() && encoded.empty()) return Result::failure("Compressed payload is too large to encode");
    if (!block.raw("{\"compression\":\"brotli\",\"encoding\":\"base64url\",\"rawBytes\":") ||
        !block.integer(payload.size()) || !block.raw(",\"body\":\"") ||
        !block.raw(encoded) || !block.raw("\"}")) return sinkResult(block);
    return Result::success();
}

Result makeBlock(const Limits& limits,
                 std::size_t sequence,
                 const std::string& record,
                 const std::optional<std::string>& tilePayload,
                 std::string& html,
                 const ColumnPayloads* columns = nullptr, std::size_t projectedBytes = 0) {
    JsonSink block(limits, limits.maxBlockBytes);
    if (!block.raw("{\"schemaVersion\":3,\"sequence\":")) return sinkResult(block);
    if (!block.integer(sequence) || !block.raw(",\"record\":") ||
        !block.raw(record)) {
        return sinkResult(block);
    }
    if (tilePayload) {
        if (!block.raw(",\"payload\":")) return sinkResult(block);
        Result result = emitEnvelope(block, *tilePayload, limits.brotliQuality);
        if (!result) return result;
    }
    if (projectedBytes && (!block.raw(",\"columnNames\":") || !block.integer(projectedBytes))) return sinkResult(block);
    if (columns) {
        if (!block.raw(",\"columnNames\":{\"ids\":")) return sinkResult(block);
        Result result = emitEnvelope(block, columns->ids, limits.brotliQuality);
        if (!result) return result;
        if (!block.raw(",\"explain\":")) return sinkResult(block);
        result = emitEnvelope(block, columns->explain, limits.brotliQuality);
        if (!result) return result;
        if (!block.raw("}")) return sinkResult(block);
    }
    if (!block.raw("}")) return sinkResult(block);

    html = "<script type=\"application/json\" class=\"ot-l\">\n" +
        block.take() + "\n</script>\n";
    if (html.size() > limits.maxBlockBytes) {
        html.clear();
        return Result::failure("Serialized trace block exceeds maxBlockBytes");
    }
    return Result::success();
}

}  // namespace

Tile& Tile::withText(std::string text) {
    if (!std::holds_alternative<Node>(body)) {
        throw std::invalid_argument("Text representation requires a tree tile");
    }
    textRepresentation = std::move(text);
    return *this;
}

#if defined(OPTIMIZER_TRACE_NATIVE_TEST_HOOKS)
namespace testing {

void failNextStreamOpenShellFinalizationForTest() noexcept {
    failNextStreamOpenShellFinalization.store(true, std::memory_order_relaxed);
}

void failNextStreamFinishCloseForTest() noexcept {
    failNextStreamFinishClose.store(true, std::memory_order_relaxed);
}

std::string scriptDataEscapeForTest(std::string_view text) {
    return scriptDataEscape(text);
}

}  // namespace testing
#endif

struct StreamWriter::Impl {
    struct TraceState {
        std::string id;
        StringSet pinnedKeys;
    };
    struct StageState {
        std::string id;
        std::uint64_t trace = 0;
    };
    struct GroupState {
        std::string id;
        std::uint64_t stage = 0;
    };

    std::FILE* file = nullptr;
    Sink sink;
    Limits limits;
    std::uint64_t owner = 0;
    std::size_t nextSequence = 1;
    std::size_t totalRecords = 0;
    std::size_t totalRawPayloadBytes = 0;
    std::uint64_t nextOrdinal = 1;
    bool failed = false;
    bool finished = false;
    std::string error;
    std::unordered_map<std::uint64_t, TraceState> traces;
    std::unordered_map<std::uint64_t, StageState> stages;
    std::unordered_map<std::uint64_t, GroupState> groups;

    ~Impl() {
        // Only finish emits a completion marker and reports flush/close errors.
        // Destruction merely releases an abandoned C stream.
        if (file) std::fclose(file);
    }

    Result stateError(std::string_view operation) const {
        if (failed) return Result::failure("Cannot " + std::string(operation) +
                                          " after writer failure: " + error);
        if (finished) return Result::failure("Cannot " + std::string(operation) +
                                            " after finish");
        if (!file && !sink) return Result::failure("Trace writer is not open");
        return Result::success();
    }

    Result fail(std::string message) {
        failed = true;
        error = std::move(message);
        return Result::failure(error);
    }

    Result publish(std::string_view block) {
        try {
            if (sink ? sink(block) : writeAll(file, block)) return Result::success();
        } catch (const std::exception& e) {
            return fail(e.what());
        }
        return fail("A trace block was only partially written; output is incomplete");
    }

    Result writeRecord(const std::string& record,
                       const std::optional<std::string>& payload = std::nullopt,
                       const ColumnPayloads* columns = nullptr, std::size_t projectedBytes = 0) {
        Result state = stateError("write");
        if (!state) return state;
        const std::size_t recordLimit = limits.maxRecords - 1;
        if (totalRecords >= recordLimit) {
            return fail("Trace record limit exceeded");
        }
        std::size_t payloadBytes = std::max(projectedBytes, payload ? payload->size() : 0);
        if (columns) payloadBytes = std::max({payloadBytes, columns->ids.size(), columns->explain.size()});
        if (payload &&
            (addWouldOverflow(totalRawPayloadBytes, payloadBytes) ||
             totalRawPayloadBytes + payloadBytes > kMaxDocumentRawPayloadBytes)) {
            return Result::failure("Trace document raw payload byte limit exceeded",
                                   Result::Failure::DocumentFull);
        }
        std::string block;
        Result serialized = makeBlock(limits, nextSequence, record, payload, block, columns, projectedBytes);
        if (!serialized) return serialized;
        auto result = publish(block);
        if (!result) return result;
        ++nextSequence;
        ++totalRecords;
        totalRawPayloadBytes += payloadBytes;
        return Result::success();
    }
};

StreamWriter::StreamWriter(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
StreamWriter::~StreamWriter() = default;
StreamWriter::StreamWriter(StreamWriter&&) noexcept = default;
StreamWriter& StreamWriter::operator=(StreamWriter&&) noexcept = default;

Result StreamWriter::openRecords(Sink sink, std::unique_ptr<StreamWriter>& writer, WriterOptions options) {
    if (writer) return Result::failure("The output slot already owns a trace writer");
    if (!sink) return Result::failure("Missing trace record sink");
    auto impl = std::make_unique<Impl>();
    auto result = configureWriter(options, impl->limits);
    if (!result) return result;
    impl->owner = nextWriterOwner();
    impl->sink = std::move(sink);
    writer.reset(new StreamWriter(std::move(impl)));
    return Result::success();
}

Result StreamWriter::writeViewerShell(const Sink& sink) {
    if (!sink) return Result::failure("Missing viewer shell sink");
    try {
        return emitShell(sink, Limits{});
    } catch (const std::exception& e) {
        return Result::failure(e.what());
    }
}

Result StreamWriter::open(const std::string& path,
                          std::unique_ptr<StreamWriter>& writer,
                          WriterOptions options) {
    if (writer) {
        return Result::failure("The output slot already owns a trace writer");
    }
    if (!validOutputPath(path)) {
        return Result::failure("Trace output path must be non-empty and contain no NUL byte");
    }
    Limits limits;
    auto validated = configureWriter(options, limits);
    if (!validated) return validated;

    std::string temporary;
    std::FILE* shell = nullptr;
    Result temporaryResult = createExclusiveSibling(path, "shell.tmp", temporary, shell);
    if (!temporaryResult) return temporaryResult;
    Result shellResult = options.omitViewerShell ? Result::success() : emitShell(shell, limits);
    bool shellFlushOk = shellResult && std::fflush(shell) == 0;
#if defined(OPTIMIZER_TRACE_NATIVE_TEST_HOOKS)
    if (shellResult && consumeTestFailure(failNextStreamOpenShellFinalization)) {
        shellFlushOk = false;
    }
#endif
    if (!shellResult || !shellFlushOk) {
        std::fclose(shell);
        removeFile(temporary);
        return shellResult
            ? Result::failure("Failed to finalize the trace HTML shell")
            : shellResult;
    }

    auto impl = std::make_unique<Impl>();
    impl->file = shell;
    impl->limits = limits;
    impl->owner = nextWriterOwner();
    auto candidate = std::unique_ptr<StreamWriter>(
        new StreamWriter(std::move(impl))
    );
    if (!replaceFile(temporary, path)) {
        candidate.reset();
        removeFile(temporary);
        return Result::failure("Failed to publish the trace HTML shell: " + path);
    }
    writer = std::move(candidate);
    return Result::success();
}

Result StreamWriter::declareTrace(TraceMetadata metadata, TraceHandle& handle) {
    if (!impl_) return Result::failure("Trace writer is not open");
    Result state = impl_->stateError("declare a trace");
    if (!state) return state;
    const std::uint64_t ordinal = impl_->nextOrdinal;
    const std::string id = hierarchyId("trace", ordinal);
    TraceSerialization serialized;
    Result result = serializeTrace(impl_->limits, id, metadata, serialized);
    if (!result) return result;
    impl_->traces.emplace(ordinal, Impl::TraceState{
        id, std::move(serialized.pinnedKeys)
    });
    result = impl_->writeRecord(serialized.record);
    if (!result) {
        impl_->traces.erase(ordinal);
        return result;
    }
    impl_->nextOrdinal++;
    handle.owner_ = impl_->owner;
    handle.value_ = ordinal;
    return Result::success();
}

Result StreamWriter::declareStage(TraceHandle trace, std::string name, StageHandle& handle) {
    if (!impl_) return Result::failure("Trace writer is not open");
    Result state = impl_->stateError("declare a stage");
    if (!state) return state;
    if (impl_->stages.size() >= impl_->limits.maxStages) {
        return Result::failure("Trace stage limit exceeded");
    }
    if (trace.owner_ != impl_->owner) {
        return Result::failure("Trace handle belongs to a different writer");
    }
    const auto traceIt = impl_->traces.find(trace.value_);
    if (traceIt == impl_->traces.end()) return Result::failure("Unknown trace handle");
    const std::uint64_t ordinal = impl_->nextOrdinal;
    const std::string id = hierarchyId("stage", ordinal);
    std::string record;
    Result result = serializeStage(
        impl_->limits, traceIt->second.id, id, name, record
    );
    if (!result) return result;
    impl_->stages.emplace(ordinal, Impl::StageState{id, trace.value_});
    result = impl_->writeRecord(record);
    if (!result) {
        impl_->stages.erase(ordinal);
        return result;
    }
    impl_->nextOrdinal++;
    handle.owner_ = impl_->owner;
    handle.value_ = ordinal;
    return Result::success();
}

Result StreamWriter::declareGroup(StageHandle stage, std::string name, GroupHandle& handle) {
    if (!impl_) return Result::failure("Trace writer is not open");
    Result state = impl_->stateError("declare a rule group");
    if (!state) return state;
    if (impl_->groups.size() >= impl_->limits.maxGroups) {
        return Result::failure("Trace rule-group limit exceeded");
    }
    if (stage.owner_ != impl_->owner) {
        return Result::failure("Stage handle belongs to a different writer");
    }
    const auto stageIt = impl_->stages.find(stage.value_);
    if (stageIt == impl_->stages.end()) return Result::failure("Unknown stage handle");
    const std::uint64_t ordinal = impl_->nextOrdinal;
    const std::string id = hierarchyId("group", ordinal);
    std::string record;
    Result result = serializeGroup(
        impl_->limits, stageIt->second.id, id, name, record
    );
    if (!result) return result;
    impl_->groups.emplace(ordinal, Impl::GroupState{id, stage.value_});
    result = impl_->writeRecord(record);
    if (!result) {
        impl_->groups.erase(ordinal);
        return result;
    }
    impl_->nextOrdinal++;
    handle.owner_ = impl_->owner;
    handle.value_ = ordinal;
    return Result::success();
}

Result StreamWriter::append(GroupHandle group, const Tile& tile) {
    if (!impl_) return Result::failure("Trace writer is not open");
    Result state = impl_->stateError("append a tile");
    if (!state) return state;
    if (group.owner_ != impl_->owner) {
        return Result::failure("Rule-group handle belongs to a different writer");
    }
    const auto groupIt = impl_->groups.find(group.value_);
    if (groupIt == impl_->groups.end()) return Result::failure("Unknown rule group handle");
    const auto& stageState = impl_->stages.at(groupIt->second.stage);
    const auto& traceState = impl_->traces.at(stageState.trace);
    const std::uint64_t ordinal = impl_->nextOrdinal;
    const std::string id = hierarchyId("tile", ordinal);
    SerializedTile serialized;
    Result result = serializeTile(
        impl_->limits,
        groupIt->second.id,
        id,
        traceState.pinnedKeys,
        tile,
        serialized
    );
    if (!result) return result;
    std::optional<ColumnPayloads> columns;
    if (tile.columnNames) {
        if (!std::holds_alternative<Node>(tile.body)) return Result::failure("Column names require a tree tile");
        auto serializeVariant = [&](const Tile& variant, std::string& output) -> Result {
            if (variant.columnNames) return Result::failure("Nested column name variants");
            if (variant.bindings) return Result::failure("Column name variants cannot contain text bindings");
            const Node* root = std::get_if<Node>(&variant.body);
            if (!root || !samePlanIdentity(std::get<Node>(tile.body), *root)) {
                return Result::failure("Column name variant changed the plan structure");
            }
            SerializedTile alternate;
            Result status = serializeTile(impl_->limits, groupIt->second.id, id, traceState.pinnedKeys, variant, alternate);
            if (!status) return status;
            if (alternate.record != serialized.record) return Result::failure("Column name variant changed tile metadata");
            output = std::move(alternate.payload);
            return Result::success();
        };
        columns.emplace();
        result = serializeVariant(tile.columnNames->ids, columns->ids);
        if (!result) return result;
        result = serializeVariant(tile.columnNames->explain, columns->explain);
        if (!result) return result;
        if (columns->ids == serialized.payload && columns->explain == serialized.payload) columns.reset();
    }
    result = impl_->writeRecord(serialized.record, std::move(serialized.payload), columns ? &*columns : nullptr, serialized.projectedBytes);
    if (!result) return result;
    impl_->nextOrdinal++;
    return Result::success();
}

Result StreamWriter::flush() {
    if (!impl_) return Result::failure("Trace writer is not open");
    Result state = impl_->stateError("flush");
    if (!state) return state;
    if (impl_->file && std::fflush(impl_->file) != 0) {
        return impl_->fail("Failed to flush trace output");
    }
    return Result::success();
}

Result StreamWriter::finish() {
    if (!impl_) return Result::failure("Trace writer is not open");
    Result state = impl_->stateError("finish");
    if (!state) return state;

    if (impl_->totalRecords >= impl_->limits.maxRecords) {
        return impl_->fail("Trace record limit exceeded");
    }
    std::string completionBlock;
    Result result = makeBlock(
        impl_->limits,
        impl_->nextSequence,
        "{\"type\":\"complete\"}",
        std::nullopt,
        completionBlock
    );
    if (!result) return result;

    if (impl_->sink) {
        auto published = impl_->publish(completionBlock);
        if (published) impl_->finished = true;
        return published;
    }

    // Reserve the completion block's exact byte range, then successfully finish
    // the surrounding HTML stream before exposing the completion record. A crash or
    // I/O failure before the later rewrite leaves a terminated but incomplete
    // document instead of a falsely complete one.
    std::FILE* completionFile = duplicateFileForRewrite(impl_->file);
    if (!completionFile) {
        return impl_->fail("Failed to reserve the trace completion rewrite handle");
    }
    const std::string completionSlot(completionBlock.size(), ' ');
    constexpr std::string_view documentTerminator = "</body></html>\n";
    if (!writeAll(impl_->file, completionSlot) ||
        !writeAll(impl_->file, documentTerminator)) {
        std::fclose(completionFile);
        return impl_->fail("Failed to write the trace document terminator");
    }
    if (std::fflush(impl_->file) != 0) {
        std::fclose(completionFile);
        return impl_->fail("Failed to flush trace output");
    }
    std::FILE* file = impl_->file;
    impl_->file = nullptr;
    bool streamCloseOk = std::fclose(file) == 0;
#if defined(OPTIMIZER_TRACE_NATIVE_TEST_HOOKS)
    if (consumeTestFailure(failNextStreamFinishClose)) streamCloseOk = false;
#endif
    if (!streamCloseOk) {
        std::fclose(completionFile);
        return impl_->fail("Failed to close trace output");
    }

    const std::size_t tailBytes = completionBlock.size() + documentTerminator.size();
    if (tailBytes > static_cast<std::size_t>(std::numeric_limits<long>::max()) ||
        std::fseek(
            completionFile,
            -static_cast<long>(tailBytes),
            SEEK_END
        ) != 0) {
        std::fclose(completionFile);
        return impl_->fail("Failed to locate the trace completion slot");
    }
    if (!writeAll(completionFile, completionBlock)) {
        std::fclose(completionFile);
        return impl_->fail("Failed to write the trace completion record");
    }
    if (std::fflush(completionFile) != 0) {
        std::fclose(completionFile);
        return impl_->fail("Failed to flush the trace completion record");
    }
    if (std::fclose(completionFile) != 0) {
        return impl_->fail("Failed to close the trace completion record");
    }

    ++impl_->nextSequence;
    ++impl_->totalRecords;
    impl_->finished = true;
    return Result::success();
}

bool StreamWriter::failed() const noexcept { return !impl_ || impl_->failed; }
bool StreamWriter::finished() const noexcept { return impl_ && impl_->finished; }

Result writeHtml(const std::string& path, Document document, WriterOptions options) {
    if (!validOutputPath(path)) {
        return Result::failure("Trace output path must be non-empty and contain no NUL byte");
    }
    std::string temporary;
    Result result = reserveExclusiveSibling(path, "snapshot.tmp", temporary);
    if (!result) return result;
    std::unique_ptr<StreamWriter> writer;
    result = StreamWriter::open(temporary, writer, options);
    if (!result) {
        removeFile(temporary);
        return result;
    }

    for (Trace& trace : document.traces) {
        TraceHandle traceHandle;
        result = writer->declareTrace(std::move(trace.metadata), traceHandle);
        if (!result) break;
        for (Stage& stage : trace.stages) {
            StageHandle stageHandle;
            result = writer->declareStage(traceHandle, std::move(stage.name), stageHandle);
            if (!result) break;
            for (RuleGroup& group : stage.groups) {
                GroupHandle groupHandle;
                result = writer->declareGroup(stageHandle, std::move(group.name), groupHandle);
                if (!result) break;
                for (Tile& source : group.tiles) {
                    const Tile tile = std::move(source);
                    result = writer->append(groupHandle, tile);
                    if (!result) break;
                }
                if (!result) break;
            }
            if (!result) break;
        }
        if (!result) break;
    }
    if (result) result = writer->finish();
    writer.reset();
    if (!result) {
        removeFile(temporary);
        return result;
    }
    if (!replaceFile(temporary, path)) {
        removeFile(temporary);
        return Result::failure("Failed to publish trace snapshot: " + path);
    }
    return Result::success();
}

}  // namespace optimizer_trace
