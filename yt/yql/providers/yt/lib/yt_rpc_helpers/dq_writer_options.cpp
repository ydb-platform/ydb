#include "dq_writer_options.h"
#include "yt_rpc_writer.h"

#include <library/cpp/yson/node/node_io.h>

#include <util/generic/yexception.h>

namespace NYql::NDqs {

    NYT::TNode MakeDqWriterOptions(bool useRpcWriter, TMaybe<TDuration> writerTimeout) {
        auto options = NYT::TNode::CreateMap();
        options["use_rpc_writer"] = useRpcWriter;
        if (writerTimeout) {
            // Truncate to whole milliseconds, as for reads. A present zero leaves no client attachment write stall budget.
            options["writer_timeout_ms"] = writerTimeout->MilliSeconds();
        }
        return options;
    }

    NYT::TNode ParseDqWriterOptions(TStringBuf serialized) {
        auto node = NYT::NodeFromYsonString(serialized);
        Y_ENSURE(node.IsMap(), "DQ writer options must be a map");
        Y_ENSURE(node["use_rpc_writer"].IsBool(), "DQ writer options require boolean use_rpc_writer");
        if (auto* timeout = node.AsMap().FindPtr("writer_timeout_ms")) {
            const auto milliseconds = node.ChildIntCast<ui64>("writer_timeout_ms");
            Y_ENSURE(milliseconds <= TDuration::Max().MilliSeconds(), "writer_timeout_ms is out of range");
            *timeout = milliseconds;
        }
        return node;
    }

    NYT::TNode NDetail::GetFullResultWriterOptions(const NYT::TNode& params) {
        NYT::TNode options;
        if (params.HasKey("writer_options")) {
            Y_ENSURE(params["writer_options"].IsString(), "YT full-result writer_options must be a serialized string");
            options = ParseDqWriterOptions(params["writer_options"].AsString());
        } else {
            options = MakeDqWriterOptions(ResolveRpcWriterSetting(Nothing()));
        }
        options["full_result"] = true;
        return options;
    }

} // namespace NYql::NDqs
