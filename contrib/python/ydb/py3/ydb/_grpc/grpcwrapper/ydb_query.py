from dataclasses import dataclass
import typing
from typing import Optional

try:
    from ydb.public.api.protos import ydb_query_pb2
except ImportError:
    from contrib.ydb.public.api.protos import ydb_query_pb2

from . import ydb_query_public_types as public_types

from .common_utils import (
    IFromProto,
    IFromPublic,
    IToProto,
    ServerStatus,
)

from ... import convert


@dataclass
class CreateSessionResponse(IFromProto["ydb_query_pb2.CreateSessionResponse", "CreateSessionResponse"]):
    status: ServerStatus
    session_id: str
    node_id: int

    @staticmethod
    def from_proto(msg: ydb_query_pb2.CreateSessionResponse) -> "CreateSessionResponse":
        return CreateSessionResponse(
            status=ServerStatus(msg.status, msg.issues),
            session_id=msg.session_id,
            node_id=msg.node_id,
        )


@dataclass
class DeleteSessionResponse(IFromProto["ydb_query_pb2.DeleteSessionResponse", "DeleteSessionResponse"]):
    status: ServerStatus

    @staticmethod
    def from_proto(msg: ydb_query_pb2.DeleteSessionResponse) -> "DeleteSessionResponse":
        return DeleteSessionResponse(status=ServerStatus(msg.status, msg.issues))


@dataclass
class AttachSessionRequest(IToProto):
    session_id: str

    def to_proto(self) -> ydb_query_pb2.AttachSessionRequest:
        return ydb_query_pb2.AttachSessionRequest(session_id=self.session_id)


@dataclass
class TransactionMeta(IFromProto["ydb_query_pb2.TransactionMeta", "TransactionMeta"]):
    tx_id: str

    @staticmethod
    def from_proto(msg: ydb_query_pb2.TransactionMeta) -> "TransactionMeta":
        return TransactionMeta(tx_id=msg.id)


@dataclass
class TransactionSettings(IFromPublic, IToProto):
    tx_mode: public_types.BaseQueryTxMode

    @staticmethod
    def from_public(tx_mode: public_types.BaseQueryTxMode) -> "TransactionSettings":
        return TransactionSettings(tx_mode=tx_mode)

    def to_proto(self) -> ydb_query_pb2.TransactionSettings:
        args = {self.tx_mode.name: self.tx_mode.to_proto()}
        return ydb_query_pb2.TransactionSettings(**args)  # type: ignore[arg-type]


@dataclass
class BeginTransactionRequest(IToProto):
    session_id: str
    tx_settings: TransactionSettings

    def to_proto(self) -> ydb_query_pb2.BeginTransactionRequest:
        return ydb_query_pb2.BeginTransactionRequest(
            session_id=self.session_id,
            tx_settings=self.tx_settings.to_proto(),
        )


@dataclass
class BeginTransactionResponse(IFromProto["ydb_query_pb2.BeginTransactionResponse", "BeginTransactionResponse"]):
    status: Optional[ServerStatus]
    tx_meta: TransactionMeta

    @staticmethod
    def from_proto(msg: ydb_query_pb2.BeginTransactionResponse) -> "BeginTransactionResponse":
        return BeginTransactionResponse(
            status=ServerStatus(msg.status, msg.issues),
            tx_meta=TransactionMeta.from_proto(msg.tx_meta),
        )


@dataclass
class CommitTransactionResponse(IFromProto["ydb_query_pb2.CommitTransactionResponse", "CommitTransactionResponse"]):
    status: Optional[ServerStatus]
    commit_timestamp: Optional[public_types.VirtualTimestamp] = None

    @staticmethod
    def from_proto(
        msg: ydb_query_pb2.CommitTransactionResponse,
        database: Optional[str] = None,
        endpoint: Optional[str] = None,
    ) -> "CommitTransactionResponse":
        return CommitTransactionResponse(
            status=ServerStatus(msg.status, msg.issues),
            commit_timestamp=(
                public_types.VirtualTimestamp(
                    msg.commit_timestamp.plan_step, msg.commit_timestamp.tx_id, database, endpoint
                )
                if msg.HasField("commit_timestamp")
                else None
            ),
        )


@dataclass
class RollbackTransactionResponse(
    IFromProto["ydb_query_pb2.RollbackTransactionResponse", "RollbackTransactionResponse"]
):
    status: Optional[ServerStatus]

    @staticmethod
    def from_proto(msg: ydb_query_pb2.RollbackTransactionResponse) -> "RollbackTransactionResponse":
        return RollbackTransactionResponse(
            status=ServerStatus(msg.status, msg.issues),
        )


@dataclass
class QueryContent(IToProto):
    text: str
    syntax: int

    @staticmethod
    def from_public(query: str, syntax: int) -> "QueryContent":
        return QueryContent(text=query, syntax=syntax)

    def to_proto(self) -> ydb_query_pb2.QueryContent:
        return ydb_query_pb2.QueryContent(text=self.text, syntax=self.syntax)  # type: ignore[arg-type]


@dataclass
class TransactionControl(IToProto):
    begin_tx: Optional[TransactionSettings]
    commit_tx: Optional[bool]
    tx_id: Optional[str]

    def to_proto(self) -> ydb_query_pb2.TransactionControl:
        commit_tx = self.commit_tx if self.commit_tx is not None else False
        if self.tx_id:
            return ydb_query_pb2.TransactionControl(
                tx_id=self.tx_id,
                commit_tx=commit_tx,
            )
        begin_tx = self.begin_tx.to_proto() if self.begin_tx else None
        return ydb_query_pb2.TransactionControl(
            begin_tx=begin_tx,
            commit_tx=commit_tx,
        )


@dataclass
class ExecuteQueryRequest(IToProto):
    session_id: str
    query_content: QueryContent
    tx_control: Optional[TransactionControl]
    concurrent_result_sets: bool
    exec_mode: int
    parameters: dict
    stats_mode: int
    schema_inclusion_mode: int
    result_set_format: int
    arrow_format_settings: Optional[public_types.ArrowFormatSettings]
    pool_id: Optional[str]
    type_mapping: Optional[typing.Mapping] = None

    def to_proto(self) -> ydb_query_pb2.ExecuteQueryRequest:
        tx_control = self.tx_control.to_proto() if self.tx_control is not None else self.tx_control
        arrow_format_settings = (
            self.arrow_format_settings.to_proto() if self.arrow_format_settings is not None else None
        )
        req = ydb_query_pb2.ExecuteQueryRequest(
            session_id=self.session_id,
            tx_control=tx_control,
            query_content=self.query_content.to_proto(),
            exec_mode=self.exec_mode,  # type: ignore[arg-type]
            stats_mode=self.stats_mode,  # type: ignore[arg-type]
            schema_inclusion_mode=self.schema_inclusion_mode,  # type: ignore[arg-type]
            result_set_format=self.result_set_format,
            arrow_format_settings=arrow_format_settings,
            concurrent_result_sets=self.concurrent_result_sets,
            parameters=convert.query_parameters_to_pb(self.parameters, self.type_mapping),
        )
        if self.pool_id is not None:
            req.pool_id = self.pool_id
        return req
