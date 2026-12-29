#ifndef OPTIMIZER_TRACE_H
#define OPTIMIZER_TRACE_H

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace optimizer_trace {

struct Result {
    enum class Failure { Other, DocumentFull };

    bool ok = false;
    std::string error;
    Failure reason = Failure::Other;

    explicit operator bool() const noexcept { return ok; }

    static Result success() { return {true, {}}; }
    static Result failure(std::string message, Failure reason = Failure::Other) {
        return {false, std::move(message), reason};
    }
};

inline constexpr std::size_t kMaxDocumentRawPayloadBytes = 128 * 1024 * 1024;

struct WriterOptions {
    // Every schema-v3 tile payload uses Brotli. Link
    // libbrotlienc/libbrotlicommon; there is no uncompressed fallback.
    // Callers may lower the encoded-block cap but cannot raise the 48 MiB
    // protocol limit, the document-wide raw payload budget, or any
    // tree/widget/graph safety limit.
    std::size_t maxBlockBytes = 48 * 1024 * 1024;
    // The host already has the viewer shell and will embed this record stream.
    bool omitViewerShell = false;
    // Select a faster quality for latency-sensitive captures. Blocks remain
    // independent, so a reader can decode any tile without reading its peers.
    unsigned brotliQuality = 6;
};

struct Target {
    enum class Kind { Node, Subtree };

    Kind kind = Kind::Node;
    std::string nodeId;

    static Target node(std::string id) { return {Kind::Node, std::move(id)}; }
    static Target subtree(std::string id) { return {Kind::Subtree, std::move(id)}; }
};

struct GraphNode {
    // Required and unique within this graph.
    std::string id;
    std::string title;
    std::string text;
    std::vector<Target> targets;
    std::optional<Target> primaryTarget;
};

struct GraphEdge {
    // Required and unique within this graph, including parallel edges.
    std::string id;
    std::string from;
    std::string to;
    std::string label;
    std::string text;
    std::vector<Target> targets;
    std::optional<Target> primaryTarget;
};

struct GraphLayout {
    enum class Direction { TopToBottom, BottomToTop, LeftToRight, RightToLeft };

    Direction direction = Direction::LeftToRight;
    std::optional<double> rankSeparation;
    std::optional<double> nodeSeparation;
};

struct Graph {
    GraphLayout layout;
    bool directed = true;
    std::vector<GraphNode> nodes;
    std::vector<GraphEdge> edges;
    // Opt in from a plan tab. Nodes correspond by their bound operators.
    // Numeric node titles can change. Node text and edge labels/text are decisions.
    std::string comparisonKey;
};

struct TextWidget {
    std::string title;
    std::string text;
    bool wrap = true;
    bool lineNumbers = false;
};

struct TableWidget {
    std::string title;
    std::vector<std::pair<std::string, std::string>> rows;
    bool monospaceKeys = false;
    bool monospaceValues = false;
};

struct ListItem {
    std::string text;
    std::string detail;
};

struct ListWidget {
    std::string title;
    std::vector<ListItem> items;
    bool ordered = false;
    bool monospaceText = false;
    bool monospaceDetails = false;
};

enum class WarningSeverity { Warning, Error, Info };

struct WarningWidget {
    std::string title;
    std::string message;
    WarningSeverity severity = WarningSeverity::Warning;
    std::string details;
};

struct GraphWidget {
    std::string title;
    Graph graph;
    bool monospaceNodes = false;
    bool monospaceEdges = false;
};

// Each side is a nonempty set of node IDs. Keep repeated joins distinct by ID.
struct Hyperedge {
    std::string id;
    std::vector<std::string> left;
    std::vector<std::string> right;
    std::string label;
    std::string text;
    std::vector<Target> targets;
    std::optional<Target> primaryTarget;
};

struct HypergraphWidget {
    std::string title;
    std::vector<GraphNode> nodes;
    std::vector<Hyperedge> edges;
};

struct Widget;

struct SwitcherOption {
    std::string title;
    std::vector<Widget> widgets;
};

struct SwitcherWidget {
    std::string title;
    SwitcherOption firstOption;
    std::vector<SwitcherOption> additionalOptions;
};

struct Widget {
    using Body = std::variant<
        TextWidget,
        TableWidget,
        ListWidget,
        WarningWidget,
        GraphWidget,
        HypergraphWidget,
        SwitcherWidget>;

    Body body;
    std::vector<Target> targets;
    std::optional<Target> primaryTarget;

    explicit Widget(Body value) : body(std::move(value)) {}
};

struct Field {
    std::string key;
    std::string value;
    std::vector<Widget> details;
    // Alternative to value and details. Render the ordered binding names
    // as a list, with their optional descriptions in the field inspector.
    std::vector<std::size_t> members = {};
    // Reuse the same names without opening a second copy of the table.
    bool describeMembers = true;
    // Optional context for a scalar value in Details. Comparison uses the
    // value alone, even when the reason an optimizer chose it changes.
    std::string note = {};
};

// Optional, theme-aware presentation hint. It has no effect on plan identity
// or comparison. The emitter decides which operators share a color.
enum class OperatorColor { Default, Blue, Teal, Violet, Amber, Rose };

struct Node {
    // Nesting controls serialized trees. A path through already-defined
    // shared subplans can be much longer without increasing JSON nesting.
    static constexpr std::size_t MaxDepth = 256;
    static constexpr std::size_t MaxPathDepth = 2048;
    static constexpr std::size_t MaxRows = 100'000;

    // Optional producer identity. Nonempty IDs are unique within the tile and
    // anchor correspondence across snapshots. References/targets name this ID.
    // Empty IDs get viewer-local addresses and are matched structurally.
    std::string id;
    std::string op;
    std::string label;
    std::vector<Field> fields;
    std::vector<Node> children;
    // A reference has no definition fields. Forward references are supported;
    // the writer rejects missing targets and cycles before publishing the tile.
    std::optional<std::string> referenceId = std::nullopt;
    // Optional labels for this parent's child occurrences. A nonempty vector
    // must contain one nonempty label per child; omitted labels display 1, 2, ….
    std::vector<std::string> inputLabels = {};
    OperatorColor color = OperatorColor::Default;
    // Optional short heading for a zoomed-out graph. The original label
    // remains the source of truth for search, comparisons and copying.
    std::string overviewLabel = {};

    static Node ref(std::string id) {
        Node node;
        node.referenceId = std::move(id);
        return node;
    }
};

struct InfoTab {
    std::string title;
    std::vector<Widget> widgets;
    std::vector<Target> targets;
    std::optional<Target> primaryTarget;
};

struct InfoPanel {
    std::vector<InfoTab> tabs;
};

enum class TextLanguage { Plain, Sql };

// Optional plan-wide index of named values. A row reuses the stable ID and
// display spelling of a binding, even when other spellings are selected.
// An empty definition is a value supplied externally or of ambiguous origin.
struct SymbolTable {
    struct Entry {
        std::size_t binding;
        std::string definition;
        std::string detail;
    };
    std::string title;
    std::array<std::string, 3> headers;
    std::vector<Entry> rows;
};

// Producer-owned placeholders use prefix + decimal row index + ";". Only
// referenced rows enter the file. The wire representation contains literal
// string segments and integer references, never the temporary prefix.
struct TextBindings {
    std::string prefix;
    std::vector<std::array<std::string, 3>> rows; // debug, ID, display
    // Optional literal descriptions indexed by row. Two rows can use the
    // same name with different descriptions, e.g. before and after a cast.
    std::vector<std::string> descriptions = {};
    std::optional<SymbolTable> symbols = std::nullopt;
};

struct ColumnNameVariants;

struct Tile {
    using Body = std::variant<Node, std::string>;

    std::string title;
    Body body;
    std::optional<InfoPanel> info;
    // Producer source, e.g. a formatted AST. Enables a third representation
    // of this plan. Standalone SQL remains a separate Tile::text.
    std::optional<std::string> textRepresentation = std::nullopt;

    TextLanguage textLanguage = TextLanguage::Plain;

    std::shared_ptr<const ColumnNameVariants> columnNames = nullptr;

    std::shared_ptr<const TextBindings> bindings = nullptr;

    // Optional identity space for interleaved snapshots, e.g. an expression
    // tree among physical plans. Automatic deltas stay within a series.
    std::string series = {};

    Tile& withText(std::string text);

    static Tile tree(std::string title, Node root, std::optional<InfoPanel> info = std::nullopt) {
        return {std::move(title), std::move(root), std::move(info), std::nullopt};
    }

    static Tile text(std::string title, std::string body, std::optional<InfoPanel> info = std::nullopt,
                     TextLanguage language = TextLanguage::Plain) {
        return {std::move(title), std::move(body), std::move(info), std::nullopt, language};
    }
};

// Alternative presentations of the same logical plan. Stable node and field keys are shared.
struct ColumnNameVariants {
    Tile ids;
    Tile explain;
};

struct RuleGroup {
    std::string name;
    std::vector<Tile> tiles;
};

struct Stage {
    std::string name;
    std::vector<RuleGroup> groups;
};

struct FieldDefinition {
    std::string key;
    std::string label;
    // Give short, significant values priority in a collapsed comparison.
    bool inlineDiff = false;
};

struct FieldPreset {
    std::string label;
    std::vector<std::string> keys;
};

struct TraceMetadata {
    std::string title = "Trace";
    std::vector<FieldDefinition> fieldDefinitions;
    std::vector<std::string> pinnedFields;
    std::vector<FieldPreset> pinnedFieldPresets;
    std::vector<FieldPreset> diffFieldPresets;
    // When present the emitter owns the comparison policy. An empty list
    // compares just the operators and their ordered inputs.
    std::optional<std::vector<std::string>> comparisonFields = std::nullopt;
};

struct Trace {
    TraceMetadata metadata;
    std::vector<Stage> stages;
};

struct Document {
    std::vector<Trace> traces;
};

class TraceHandle {
public:
    TraceHandle() = default;

private:
    std::uint64_t owner_ = 0;
    std::uint64_t value_ = 0;
    friend class StreamWriter;
};

class StageHandle {
public:
    StageHandle() = default;

private:
    std::uint64_t owner_ = 0;
    std::uint64_t value_ = 0;
    friend class StreamWriter;
};

class GroupHandle {
public:
    GroupHandle() = default;

private:
    std::uint64_t owner_ = 0;
    std::uint64_t value_ = 0;
    friend class StreamWriter;
};

// Canonical schema-v3 output contract:
//
//   block   = {schemaVersion:3, sequence, record, payload?}
//   trace   = {type:"trace", trace:{id,name,fieldDefinitions,...}}
//   stage   = {type:"stage", traceId, stage:{id,name}}
//   group   = {type:"group", stageId, group:{id,name}}
//   tile    = {type:"tile", groupId, tile:{id,title,type,nodeCount?,series?,features}}
//   finish  = {type:"complete"}
//
// A tile block's Brotli envelope decodes directly to that tile's payload object.
// Declaration and completion blocks do not have a payload. Records never inherit
// context: each declaration has an ID and names only its immediate parent's ID.

class StreamWriter {
public:
    ~StreamWriter();
    StreamWriter(const StreamWriter&) = delete;
    StreamWriter& operator=(const StreamWriter&) = delete;
    StreamWriter(StreamWriter&&) noexcept;
    StreamWriter& operator=(StreamWriter&&) noexcept;

    // On failure, writer and any existing destination remain unchanged. On
    // success, the flushed HTML shell is published immediately for streaming.
    static Result open(const std::string& path,
                       std::unique_ptr<StreamWriter>& writer,
                       WriterOptions options = {});

    // For an embedding host that owns framing and durability. The callback
    // receives one complete, escaped script per record, including completion.
    // Consume the bytes synchronously and return false on a short write.
    using Sink = std::function<bool(std::string_view)>;
    static Result openRecords(Sink sink, std::unique_ptr<StreamWriter>& writer,
                              WriterOptions options = {});
    // Writes the HTML prologue, assets and empty viewer mount in chunks.
    static Result writeViewerShell(const Sink& sink);

    Result declareTrace(TraceMetadata metadata, TraceHandle& handle);
    Result declareStage(TraceHandle trace, std::string name, StageHandle& handle);
    Result declareGroup(StageHandle stage, std::string name, GroupHandle& handle);
    // DocumentFull writes nothing and leaves both the tile and writer usable.
    // Archive producers can finish this document and retry the same tile in the next.
    Result append(GroupHandle group, const Tile& tile);
    Result flush();
    // The completion record is exposed only after the HTML terminator has been
    // written and the streaming file has flushed and closed successfully.
    Result finish();

    bool failed() const noexcept;
    bool finished() const noexcept;

private:
    struct Impl;

    explicit StreamWriter(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

// The snapshot path releases each consumed tile as it streams the document.
Result writeHtml(const std::string& path,
                 Document document,
                 WriterOptions options = {});

}  // namespace optimizer_trace

#endif  // OPTIMIZER_TRACE_H
