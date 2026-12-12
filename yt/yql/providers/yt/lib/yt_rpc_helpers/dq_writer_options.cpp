#include "dq_writer_options.h"

#include <library/cpp/yson/node/node_io.h>

#include <util/generic/yexception.h>

namespace NYql::NDqs {

    TString SerializeDqWriterOptions(bool useRpcWriter) {
        auto options = NYT::TNode::CreateMap();
        options["use_rpc_writer"] = useRpcWriter;
        return NYT::NodeToYsonString(options);
    }

    bool ParseDqWriterOptions(TStringBuf serialized) {
        const auto node = NYT::NodeFromYsonString(TString(serialized));
        Y_ENSURE(node.IsMap(), "DQ writer options must be a map");
        Y_ENSURE(node.HasKey("use_rpc_writer") && node["use_rpc_writer"].IsBool(),
                 "DQ writer options require boolean use_rpc_writer");
        Y_ENSURE(node.AsMap().size() == 1,
                 "Unexpected fields in DQ writer options");

        return node["use_rpc_writer"].AsBool();
    }

} // namespace NYql::NDqs
