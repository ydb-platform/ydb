#include "yt_rpc_writer.h"

#include <yt/cpp/mapreduce/interface/raw_io_interface/io.h>

#include <util/generic/yexception.h>

namespace NYql::NDqs {

bool IsRpcWriterAvailable() {
    return false;
}

NYT::TRawTableWriterPtr CreateRpcTableWriter(
    const TString& /*clusterUrl*/,
    const TString& /*token*/,
    const NYT::TRichYPath& /*path*/,
    const NYT::TFormat& /*format*/,
    const NYT::TNode& /*writerOptions*/,
    const NYT::TNode& /*dqWriterOptions*/)
{
    ythrow yexception() << "DQ RPC writer is supported only on Linux";
}

} // namespace NYql::NDqs
