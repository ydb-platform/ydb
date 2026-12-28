import concurrent.futures
import datetime
import enum
import itertools
import uuid
from dataclasses import dataclass
from enum import Enum
from typing import List, Union, Optional, Any, Dict

import typing

import ydb.aio
from .._grpc.grpcwrapper.ydb_topic import StreamWriteMessage
from .._grpc.grpcwrapper.ydb_topic import TransactionIdentity
from .._grpc.grpcwrapper.common_utils import IToProto
from .._grpc.grpcwrapper.ydb_topic_public_types import PublicCodec
from .. import connection

try:
    from ydb.public.api.protos import ydb_topic_pb2
except ImportError:
    from contrib.ydb.public.api.protos import ydb_topic_pb2

Message = typing.Union["PublicMessage", "PublicMessage.SimpleSourceType"]


@dataclass
class PublicWriterSettings:
    """
    Settings for topic writer.

    order of fields IS NOT stable, use keywords only
    """

    topic: str
    producer_id: Optional[str] = None
    session_metadata: Optional[Dict[str, str]] = None
    partition_id: Optional[int] = None
    auto_seqno: bool = True
    auto_created_at: bool = True
    codec: Optional[PublicCodec] = None  # default mean auto-select
    encoder_executor: Optional[concurrent.futures.Executor] = None  # default shared client executor pool
    encoders: Optional[typing.Mapping[PublicCodec, typing.Callable[[bytes], bytes]]] = None
    update_token_interval: Union[int, float] = 3600
    max_buffer_size_bytes: Optional[int] = None  # None = no limit
    max_buffer_messages: Optional[int] = None  # None = no limit
    # Backpressure is enabled when at least one of the limits above is set.
    # None = wait indefinitely for buffer space; positive value = raise TopicWriterBufferFullError on timeout.
    buffer_wait_timeout_sec: Optional[float] = None
    writer_name: Optional[str] = None
    """Optional metric name, unique among active writers when non-empty."""
    # Internal hook used by the multi-partition writer. Called with a connection error
    # before the default retry classification; returning True force-stops the writer
    # (used to catch OVERLOADED on a split partition). Not part of the public writer() API.
    _on_check_retriable_error: Optional[typing.Callable[[BaseException], bool]] = None

    def __post_init__(self):
        if self.writer_name is not None and not isinstance(self.writer_name, str):
            raise TypeError("Unsupported type for writer_name field: '%s'" % type(self.writer_name))
        if self.producer_id is None:
            self.producer_id = uuid.uuid4().hex
        validate_buffer_limits(self.max_buffer_size_bytes, self.max_buffer_messages, self.buffer_wait_timeout_sec)


def validate_buffer_limits(
    max_buffer_size_bytes: Optional[int], max_buffer_messages: Optional[int], buffer_wait_timeout_sec: Optional[float]
) -> None:
    if max_buffer_size_bytes is not None and max_buffer_size_bytes <= 0:
        raise ValueError("max_buffer_size_bytes must be a positive integer, got %d" % max_buffer_size_bytes)
    if max_buffer_messages is not None and max_buffer_messages <= 0:
        raise ValueError("max_buffer_messages must be a positive integer, got %d" % max_buffer_messages)
    if buffer_wait_timeout_sec is not None and (
        buffer_wait_timeout_sec < 0 or buffer_wait_timeout_sec != buffer_wait_timeout_sec  # NaN check
    ):
        raise ValueError("buffer_wait_timeout_sec must be a non-negative number, got %r" % buffer_wait_timeout_sec)


@dataclass
class PublicWriteResult:
    @dataclass(eq=True)
    class Written:
        __slots__ = "offset"
        offset: int

    @dataclass(eq=True)
    class Skipped:
        pass

    @dataclass(eq=True)
    class WrittenInTx:
        pass


PublicWriteResultTypes = Union[PublicWriteResult.Written, PublicWriteResult.Skipped, PublicWriteResult.WrittenInTx]


class WriterSettings(PublicWriterSettings):
    def __init__(self, settings: PublicWriterSettings):
        self.__dict__ = settings.__dict__.copy()

    def create_init_request(self) -> StreamWriteMessage.InitRequest:
        # producer_id is guaranteed to be set in __post_init__
        producer_id = self.producer_id
        if producer_id is None:
            raise ValueError("producer_id must be set")
        return StreamWriteMessage.InitRequest(
            path=self.topic,
            producer_id=producer_id,
            write_session_meta=self.session_metadata if self.session_metadata else {},
            partitioning=self.get_partitioning(),
            get_last_seq_no=True,
        )

    def get_partitioning(self) -> StreamWriteMessage.PartitioningType:
        if self.partition_id is not None:
            return StreamWriteMessage.PartitioningPartitionID(self.partition_id)
        # producer_id is guaranteed to be set in __post_init__
        producer_id = self.producer_id
        if producer_id is None:
            raise ValueError("producer_id must be set")
        return StreamWriteMessage.PartitioningMessageGroupID(producer_id)


class SendMode(Enum):
    ASYNC = 1
    SYNC = 2


@dataclass
class PublicWriterInitInfo:
    __slots__ = ("last_seqno", "supported_codecs")
    last_seqno: Optional[int]
    supported_codecs: List[PublicCodec]


class PublicMessage:
    seqno: Optional[int]
    created_at: Optional[datetime.datetime]
    data: "PublicMessage.SimpleSourceType"
    metadata_items: Optional[Dict[str, "PublicMessage.SimpleSourceType"]]
    key: Optional[str] = None

    SimpleSourceType = Union[str, bytes]  # Will be extend

    def __init__(
        self,
        data: SimpleSourceType,
        *,
        metadata_items: Optional[Dict[str, "PublicMessage.SimpleSourceType"]] = None,
        seqno: Optional[int] = None,
        created_at: Optional[datetime.datetime] = None,
        key: Optional[str] = None,
    ):
        self.seqno = seqno
        self.created_at = created_at
        self.data = data
        self.metadata_items = metadata_items
        self.key = key

    @staticmethod
    def _create_message(data: Message) -> "PublicMessage":
        if isinstance(data, PublicMessage):
            return data
        return PublicMessage(data=data)


class InternalMessage(StreamWriteMessage.WriteRequest.MessageData, IToProto):
    codec: PublicCodec
    _accepted_at: Optional[typing.Tuple[Any, int, float]]
    _first_sent_at: Optional[typing.Tuple[Any, int, float]]

    def __init__(self, mess: PublicMessage):
        metadata_items: Dict[str, bytes] = {}
        if mess.metadata_items:
            for k, v in mess.metadata_items.items():
                if isinstance(v, bytes):
                    metadata_items[k] = v
                else:
                    metadata_items[k] = v.encode("utf-8")

        data_bytes: bytes
        if isinstance(mess.data, bytes):
            data_bytes = mess.data
        else:
            data_bytes = mess.data.encode("utf-8")

        # created_at will be set later in _prepare_internal_messages if auto_created_at is enabled
        super().__init__(
            seq_no=mess.seqno if mess.seqno is not None else 0,
            created_at=mess.created_at,  # type: ignore[arg-type]
            data=data_bytes,
            metadata_items=metadata_items,
            uncompressed_size=len(data_bytes),
            partitioning=None,
        )
        self.codec = PublicCodec(PublicCodec.RAW)
        self._accepted_at = None
        self._first_sent_at = None

    def _get_bytes(self, obj: Optional[PublicMessage.SimpleSourceType]) -> bytes:
        if obj is None:
            return bytes()
        if isinstance(obj, bytes):
            return obj
        if isinstance(obj, str):
            return obj.encode("utf-8")
        raise ValueError("Bad data type")

    def get_data_bytes(self) -> bytes:
        return self._get_bytes(self.data)

    def to_message_data(self) -> StreamWriteMessage.WriteRequest.MessageData:
        data = self.get_data_bytes()
        metadata_items = {key: self._get_bytes(value) for key, value in self.metadata_items.items()}
        return StreamWriteMessage.WriteRequest.MessageData(
            seq_no=self.seq_no,
            created_at=self.created_at,
            data=data,
            metadata_items=metadata_items,
            uncompressed_size=len(data),
            partitioning=None,  # unsupported by server now
        )


class MessageSendResult:
    offset: Optional[int]
    write_status: "MessageWriteStatus"


class MessageWriteStatus(enum.Enum):
    Written = 1
    AlreadyWritten = 2


class RetryPolicy:
    connection_timeout_sec: float
    overload_timeout_sec: float
    retry_access_denied: bool = False


class TopicWriterError(ydb.Error):
    def __init__(self, message: str):
        super(TopicWriterError, self).__init__(message)


class TopicWriterClosedError(ydb.Error):
    def __init__(self):
        super().__init__("Topic writer already closed")


class TopicWriterRepeatableError(TopicWriterError):
    pass


class TopicWriterStopped(TopicWriterError):
    def __init__(self):
        super(TopicWriterStopped, self).__init__("topic writer was stopped by call close")


class TopicWriterBufferFullError(TopicWriterError):
    """Raised when write cannot proceed: buffer is full and timeout expired waiting for free space."""

    pass


class TopicWriterPartitionSplitError(TopicWriterRepeatableError):
    """Raised internally when the partition targeted by the writer has split.

    Used by the multi-partition writer to stop a per-partition sub-writer so its
    messages can be re-routed to the child partitions.
    """

    def __init__(self):
        super().__init__("topic writer partition was split")


def default_serializer_message_content(data: Any) -> bytes:
    if data is None:
        return bytes()
    if isinstance(data, bytes):
        return data
    if isinstance(data, bytearray):
        return bytes(data)
    if isinstance(data, str):
        return data.encode(encoding="utf-8")
    raise ValueError("can't serialize type %s to bytes" % type(data))


def messages_to_proto_requests(
    messages: List[InternalMessage],
    tx_identity: Optional[TransactionIdentity],
) -> List[ydb_topic_pb2.StreamWriteMessage.FromClient]:
    tx_proto = tx_identity.to_proto() if tx_identity is not None else None

    def new_request(codec: int) -> ydb_topic_pb2.StreamWriteMessage.FromClient:
        request = ydb_topic_pb2.StreamWriteMessage.FromClient()
        request.write_request.codec = codec
        if tx_proto is not None:
            request.write_request.tx.CopyFrom(tx_proto)
        return request

    limit = connection._DEFAULT_MAX_GRPC_MESSAGE_SIZE
    res: List[ydb_topic_pb2.StreamWriteMessage.FromClient] = []
    for codec, codec_messages in itertools.groupby(messages, lambda msg: msg.codec):
        request = new_request(codec)
        base_size = request.write_request.ByteSize()
        group_size = base_size
        for msg in codec_messages:
            message_proto = msg.to_message_data().to_proto()
            message_size = _protobuf_field_size(message_proto.ByteSize())
            if request.write_request.messages and _protobuf_field_size(group_size + message_size) > limit:
                res.append(request)
                request = new_request(codec)
                group_size = base_size
            request.write_request.messages.append(message_proto)
            group_size += message_size
        res.append(request)
    return res


def _protobuf_field_size(size: int) -> int:
    """Size of a length-delimited protobuf field with a one-byte tag."""
    return 1 + max(1, (size.bit_length() + 6) // 7) + size


def internal_message_size_bytes(msg: InternalMessage) -> int:
    """Approximate size in bytes for buffer accounting (data + metadata + overhead).

    Uses uncompressed_size so the value stays consistent before and after encoding.
    """
    meta_len = sum(len(k) + len(v) for k, v in msg.metadata_items.items()) if msg.metadata_items else 0
    return msg.uncompressed_size + meta_len + 64  # 64 bytes overhead per message (seq_no, timestamps, etc.)
