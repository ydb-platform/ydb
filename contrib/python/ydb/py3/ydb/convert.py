# -*- coding: utf-8 -*-
import copy
import decimal
import typing
from google.protobuf import struct_pb2

from . import issues, models, types, _apis

_SHIFT_BIT_COUNT = 64
_SHIFT = 2**64
_SIGN_BIT = 2**63
_DecimalNanRepr = 10**35 + 1
_DecimalInfRepr = 10**35
_DecimalSignedInfRepr = -(10**35)
_primitive_type_by_id: dict[int, types.PrimitiveType] = {}
_default_allow_truncated_result = False


def _initialize():
    for pt in types.PrimitiveType:
        _primitive_type_by_id[pt._idn_] = pt


_initialize()


class _MissingItemError(AttributeError, KeyError):
    # Dotted access to a missing row/struct field used to leak KeyError; since
    # 3.29.5 it raises AttributeError (the correct protocol, e.g. for hasattr
    # and copy). This combined type is both, so callers that still catch
    # KeyError — as they had to before 3.29.5 — keep working alongside the new
    # AttributeError. Prefer catching AttributeError in new code.
    __slots__ = ()


class _DotDict(dict):
    # A lazy __dict__ is declared on purpose: it is not materialized until a row
    # is written to (or its __dict__ is introspected), so untouched read-only
    # rows avoid the per-instance dict overhead while callers can still attach
    # their own attributes (ORM-style row.extra = ...), which materializes the
    # dict for that row alone.
    __slots__ = ("__dict__",)

    def __init__(self, *args, **kwargs):
        super(_DotDict, self).__init__(*args, **kwargs)

    def __getattr__(self, item):
        try:
            return self[item]
        except KeyError:
            raise _MissingItemError(item) from None


def _is_decimal_signed(hi_value):
    return (hi_value & _SIGN_BIT) == _SIGN_BIT


def _pb_to_decimal(type_pb, value_pb, table_client_settings):
    hi = (value_pb.high_128 - (1 << _SHIFT_BIT_COUNT)) if _is_decimal_signed(value_pb.high_128) else value_pb.high_128
    int128_value = value_pb.low_128 + (hi << _SHIFT_BIT_COUNT)
    if int128_value == _DecimalNanRepr:
        return decimal.Decimal("Nan")
    elif int128_value == _DecimalInfRepr:
        return decimal.Decimal("Inf")
    elif int128_value == _DecimalSignedInfRepr:
        return decimal.Decimal("-Inf")

    scale = type_pb.decimal_type.scale
    if not scale or not int128_value:
        return decimal.Decimal(int128_value)

    # Trim only fractional zeros and construct the value without context-dependent division.
    while scale and int128_value % 10 == 0:
        int128_value //= 10
        scale -= 1
    return decimal.Decimal(f"{int128_value}e-{scale}")


def _pb_to_primitive(type_pb, value_pb, table_client_settings):
    return _primitive_type_by_id.get(type_pb.type_id).get_value(value_pb, table_client_settings)


def _pb_to_optional(type_pb, value_pb, table_client_settings):
    if value_pb.WhichOneof("value") == "null_flag_value":
        return None
    if value_pb.WhichOneof("value") == "nested_value":
        return _to_native_value(type_pb.optional_type.item, value_pb.nested_value, table_client_settings)
    return _to_native_value(type_pb.optional_type.item, value_pb, table_client_settings)


def _pb_to_list(type_pb, value_pb, table_client_settings):
    return [
        _to_native_value(type_pb.list_type.item, value_proto_item, table_client_settings)
        for value_proto_item in value_pb.items
    ]


def _pb_to_tuple(type_pb, value_pb, table_client_settings):
    return tuple(
        _to_native_value(item_type, item_value, table_client_settings)
        for item_type, item_value in zip(type_pb.tuple_type.elements, value_pb.items)
    )


def _pb_to_dict(type_pb, value_pb, table_client_settings):
    result = {}
    for kv_pair in value_pb.pairs:
        key = _to_native_value(type_pb.dict_type.key, kv_pair.key, table_client_settings)
        payload = _to_native_value(type_pb.dict_type.payload, kv_pair.payload, table_client_settings)
        result[key] = payload
    return result


class _Struct(_DotDict):
    __slots__ = ()


def _pb_to_struct(type_pb, value_pb, table_client_settings):
    result = _Struct()
    for member, item in zip(type_pb.struct_type.members, value_pb.items):
        result[member.name] = _to_native_value(member.type, item, table_client_settings)
    return result


def _pb_to_void(type_pb, value_pb, table_client_settings):
    return None


_to_native_map = {
    "type_id": _pb_to_primitive,
    "decimal_type": _pb_to_decimal,
    "optional_type": _pb_to_optional,
    "list_type": _pb_to_list,
    "tuple_type": _pb_to_tuple,
    "dict_type": _pb_to_dict,
    "struct_type": _pb_to_struct,
    "void_type": _pb_to_void,
    "empty_list_type": _pb_to_list,
    "empty_dict_type": _pb_to_dict,
}


def _to_native_value(type_pb, value_pb, table_client_settings=None):
    return _to_native_map.get(type_pb.WhichOneof("type"))(type_pb, value_pb, table_client_settings)


def _decimal_to_int128(value_type, value):
    if value.is_nan():
        return _DecimalNanRepr
    elif value.is_infinite():
        if value.is_signed():
            return _DecimalSignedInfRepr
        return _DecimalInfRepr

    sign, digits, exponent = value.as_tuple()
    int128_value = 0
    digits_count = 0
    for digit in digits:
        int128_value *= 10
        int128_value += digit
        digits_count += 1

    if value_type.decimal_type.scale + exponent < 0:
        raise issues.GenericError("Couldn't parse decimal value, exponent is too large")

    for _ in range(value_type.decimal_type.scale + exponent):
        int128_value *= 10
        digits_count += 1

    if digits_count > value_type.decimal_type.precision + value_type.decimal_type.scale:
        raise issues.GenericError("Couldn't parse decimal value, digits count > 35")

    if sign:
        int128_value *= -1

    return int128_value


_EXPLICIT_MODEL = object()


class _ModelSerializationError(models.ModelConversionError):
    """Collect path components as the serializer unwinds, without tracking successful values."""

    def __init__(self, path, type_pb, cause):
        self.path = path
        self.type_pb = type_pb
        self.cause = cause

    def __str__(self):
        type_pb = models._unwrap_optional_proto(self.type_pb)
        kind = type_pb.WhichOneof("type")
        if kind in ("type_id", "decimal_type"):
            target = str(type_to_native(type_pb))
        else:
            target = kind.removesuffix("_type").capitalize()
        return f"Failed to serialize {self.path.lstrip('.')} as {target}: {self.cause}"


def _reraise_serialization_error(error, model_context, path, type_pb):
    if isinstance(error, _ModelSerializationError):
        error.path = path + error.path
        raise
    if not model_context:
        raise
    raise _ModelSerializationError(path, type_pb, error) from error


def _decimal_to_pb(value_type, value, model_context=None):
    value_pb = _apis.ydb_value.Value()
    int128_value = _decimal_to_int128(value_type, value)
    if int128_value < 0:
        value_pb.high_128 = (int128_value >> _SHIFT_BIT_COUNT) + (1 << _SHIFT_BIT_COUNT)
        int128_value -= (int128_value >> _SHIFT_BIT_COUNT) << _SHIFT_BIT_COUNT
    else:
        value_pb.high_128 = int128_value >> _SHIFT_BIT_COUNT
        int128_value -= value_pb.high_128 << _SHIFT_BIT_COUNT
    value_pb.low_128 = int128_value
    return value_pb


def _primitive_to_pb(type_pb, value, model_context=None):
    value_pb = _apis.ydb_value.Value()
    data_type = _primitive_type_by_id.get(type_pb.type_id)
    data_type.set_value(value_pb, value)
    return value_pb


def _optional_to_pb(type_pb, value, model_context=None):
    if value is None:
        return _apis.ydb_value.Value(null_flag_value=struct_pb2.NULL_VALUE)
    return _from_native_value(type_pb.optional_type.item, value, model_context)


def _list_to_pb(type_pb, value, model_context=None):
    value_pb = _apis.ydb_value.Value()
    item_type = type_pb.list_type.item
    for element in value:
        value_item_proto = value_pb.items.add()
        try:
            value_item_proto.MergeFrom(_from_native_value(item_type, element, model_context))
        except Exception as error:
            _reraise_serialization_error(error, model_context, f"[{len(value_pb.items) - 1}]", item_type)
    return value_pb


def _tuple_to_pb(type_pb, value, model_context=None):
    value_pb = _apis.ydb_value.Value()
    for element_type, element_value in zip(type_pb.tuple_type.elements, value):
        value_item_proto = value_pb.items.add()
        try:
            value_item_proto.MergeFrom(_from_native_value(element_type, element_value, model_context))
        except Exception as error:
            _reraise_serialization_error(error, model_context, f"[{len(value_pb.items) - 1}]", element_type)
    return value_pb


def _dict_to_pb(type_pb, value, model_context=None):
    value_pb = _apis.ydb_value.Value()
    key_type = type_pb.dict_type.key
    payload_type = type_pb.dict_type.payload
    has_payload = payload_type.WhichOneof("type") != "void_type"
    for key, payload in value.items():
        kv_pair = value_pb.pairs.add()
        try:
            kv_pair.key.MergeFrom(_from_native_value(key_type, key, model_context))
        except Exception as error:
            _reraise_serialization_error(error, model_context, f"[{len(value_pb.pairs) - 1}].key", key_type)
        if has_payload:
            try:
                kv_pair.payload.MergeFrom(_from_native_value(payload_type, payload, model_context))
            except Exception as error:
                _reraise_serialization_error(error, model_context, f"[{len(value_pb.pairs) - 1}].value", payload_type)
    return value_pb


def _struct_to_pb(type_pb, value, model_context=None):
    value_pb = _apis.ydb_value.Value()
    if model_context is not None and model_context is not _EXPLICIT_MODEL:
        model_context.validate(value, type_pb)
    is_dict = isinstance(value, dict)
    aliases = None
    if not is_dict:
        aliases = models.get_model_field_names(type(value))
        if aliases is not None and model_context is None:
            model_context = _EXPLICIT_MODEL
    for member in type_pb.struct_type.members:
        value_item_proto = value_pb.items.add()
        name = member.name
        if aliases:
            name = aliases.get(name, name)
        try:
            value_item = value[name] if is_dict else getattr(value, name)
            value_item_proto.MergeFrom(_from_native_value(member.type, value_item, model_context))
        except Exception as error:
            _reraise_serialization_error(error, model_context, f".{member.name}", member.type)
    return value_pb


_from_native_map = {
    "type_id": _primitive_to_pb,
    "decimal_type": _decimal_to_pb,
    "optional_type": _optional_to_pb,
    "list_type": _list_to_pb,
    "tuple_type": _tuple_to_pb,
    "dict_type": _dict_to_pb,
    "struct_type": _struct_to_pb,
}


def _decimal_type_to_native(type_pb):
    return types.DecimalType(type_pb.decimal_type.precision, type_pb.decimal_type.scale)


def _optional_type_to_native(type_pb):
    return types.OptionalType(type_to_native(type_pb.optional_type.item))


def _list_type_to_native(type_pb):
    return types.ListType(type_to_native(type_pb.list_type.item))


def _primitive_type_to_native(type_pb):
    return _primitive_type_by_id.get(type_pb.type_id)


def _null_type_factory(type_pb):
    return types.NullType()


_type_to_native_map = {
    "optional_type": _optional_type_to_native,
    "type_id": _primitive_type_to_native,
    "decimal_type": _decimal_type_to_native,
    "null_type": _null_type_factory,
    "list_type": _list_type_to_native,
}


def type_to_native(type_pb):
    return _type_to_native_map.get(type_pb.WhichOneof("type"))(type_pb)


def _from_native_value(type_pb, value, model_context=None):
    return _from_native_map.get(type_pb.WhichOneof("type"))(type_pb, value, model_context)


def to_typed_value_from_native(type_pb, value, *, name="value", model_context=None):
    typed_value = _apis.ydb_value.TypedValue()
    typed_value.type.MergeFrom(type_pb)
    try:
        typed_value.value.MergeFrom(_from_native_value(type_pb, value, model_context))
    except Exception as error:
        if isinstance(error, _ModelSerializationError):
            error.path = name + error.path
            raise models.ModelConversionError(str(error)) from error.cause
        if model_context:
            failure = _ModelSerializationError(name, type_pb, error)
            raise models.ModelConversionError(str(failure)) from error
        raise
    return typed_value


def parameters_to_pb(parameters_types, parameters_values):
    if parameters_values is None or not parameters_values:
        return {}

    param_values_pb = {}
    for name, type_pb in parameters_types.items():
        result = _apis.ydb_value.TypedValue()
        ttype = type_pb
        if isinstance(type_pb, types.AbstractTypeBuilder):
            ttype = type_pb.proto
        elif isinstance(type_pb, types.PrimitiveType):
            ttype = type_pb.proto
        result.type.MergeFrom(ttype)
        result.value.MergeFrom(_from_native_value(ttype, parameters_values[name]))
        param_values_pb[name] = result
    return param_values_pb


def query_parameters_to_pb(parameters, type_mapping=None):
    if parameters is None or not parameters:
        return {}

    type_mapping = type_mapping or None
    result = {}
    for name, value in parameters.items():
        model_context = None
        if isinstance(value, models.ModelValue):
            model_context = _EXPLICIT_MODEL
            value = types.TypedValue(value.value, models.get_value_adapter(value.annotation, type_mapping).ydb_type)
        elif isinstance(value, types.TypedValue):
            if value.value_type is None:
                value.value_type = _type_from_python_native(value.value, type_mapping, copy_shared_types=True)
                if models.contains_model_type(value.value_type):
                    value._inferred_model_type = value.value_type
            if value.value_type is value._inferred_model_type:
                model_context = models.InferredModelSchema(type_mapping)
        elif isinstance(value, tuple):
            value = types.TypedValue(*value)
        else:
            inferred = _type_from_python_native(value, type_mapping)
            if not isinstance(inferred, types.PrimitiveType) and models.contains_model_type(inferred):
                model_context = models.InferredModelSchema(type_mapping)
            value = types.TypedValue(value, inferred)

        value_type = value.value_type
        if isinstance(value_type, (types.PrimitiveType, types.AbstractTypeBuilder)):
            value_type = value_type.proto
        result[name] = to_typed_value_from_native(value_type, value.value, name=name, model_context=model_context)
    return result


_from_python_type_map = {
    int: types.PrimitiveType.Int64,
    float: types.PrimitiveType.Double,
    bool: types.PrimitiveType.Bool,
    str: types.PrimitiveType.Utf8,
    bytes: types.PrimitiveType.String,
}


def _type_from_python_native(value, type_mapping=None, *, copy_shared_types=False):
    t = type(value)

    if type_mapping is not None and t in type_mapping:
        mapped = models.get_value_adapter(t, type_mapping).ydb_type
        return copy.deepcopy(mapped) if copy_shared_types else mapped

    if t in _from_python_type_map:
        return _from_python_type_map[t]

    if t == list:  # noqa: E721 - Preserve equality for types with custom metaclasses.
        if len(value) == 0:
            raise ValueError(
                "Could not map empty list to any type, please specify "
                "it manually by tuple(value, type) or ydb.TypedValue"
            )
        entry_type = _type_from_python_native(value[0], type_mapping, copy_shared_types=copy_shared_types)
        return types.ListType(entry_type)

    if t is dict:
        if len(value) == 0:
            raise ValueError(
                "Could not map empty dict to any type, please specify "
                "it manually by tuple(value, type) or ydb.TypedValue"
            )
        entry = next(iter(value.items()))
        key_type = _type_from_python_native(entry[0], type_mapping, copy_shared_types=copy_shared_types)
        value_type = _type_from_python_native(entry[1], type_mapping, copy_shared_types=copy_shared_types)
        return types.DictType(key_type, value_type)

    model_adapter = models.try_get_model_adapter(t, type_mapping)
    if model_adapter is not None:
        # A caller can mutate the inferred builder exposed by TypedValue.
        return copy.deepcopy(model_adapter.struct_type) if copy_shared_types else model_adapter.struct_type

    try:
        return models.get_value_adapter(t, type_mapping).ydb_type
    except models.ModelDefinitionError:
        pass

    raise ValueError(
        "Could not map value to any type, please specify it manually by tuple(value, type) or ydb.TypedValue"
    )


def _unwrap_optionality(column):
    c_type = column.type
    current_type = c_type.WhichOneof("type")
    while current_type == "optional_type":
        c_type = c_type.optional_type.item
        current_type = c_type.WhichOneof("type")
    return _to_native_map.get(current_type), c_type


def _detach_columns(columns):
    # The columns container references the source protobuf message, which keeps
    # the whole arena (including already-parsed message.rows) alive for as long
    # as the result set is held. Copy the schema into a standalone message so the
    # source arena can be released right after conversion.
    holder = _apis.ydb_value.ResultSet()
    holder.columns.extend(columns)
    return holder.columns


_ModelT = typing.TypeVar("_ModelT")


class _ResultSet(object):
    __slots__ = (
        "columns",
        "rows",
        "truncated",
        "snapshot",
        "index",
        "format",
        "arrow_format_meta",
        "data",
        "_model_type_mapping",
    )

    def __init__(
        self,
        columns,
        rows,
        truncated,
        snapshot=None,
        index=None,
        format=None,
        arrow_format_meta=None,
        data=None,
        type_mapping=None,
    ):
        self.columns = columns
        self.rows = rows
        self.truncated = truncated
        self.snapshot = snapshot
        self.index = index
        self.format = format
        self.arrow_format_meta = arrow_format_meta
        self.data = data
        self._model_type_mapping = type_mapping

    def iter_rows_as(
        self, model_type: typing.Type[_ModelT], *, strict_columns: bool = False
    ) -> typing.Iterator[_ModelT]:
        """Iterate over VALUE rows converted to dataclass or Pydantic instances."""
        from ydb.query import QueryResultSetFormat

        if self.format == QueryResultSetFormat.ARROW or self.data is not None:
            raise models.ModelConversionError("Arrow result sets cannot be converted to Python models")
        adapter = models.get_model_adapter(model_type, self._model_type_mapping)
        column_types = {column.name: column.type for column in self.columns}
        if strict_columns and column_types:
            adapter.validate_columns(column_types)
        # Results constructed without schema metadata can only be checked row by row.
        check_each_row = strict_columns and not column_types
        for row in self.rows:
            yield adapter.from_row(row, strict_columns=check_each_row, column_types=column_types)

    def rows_as(self, model_type: typing.Type[_ModelT], *, strict_columns: bool = False) -> typing.List[_ModelT]:
        """Return VALUE rows converted to dataclass or Pydantic instances."""
        return list(self.iter_rows_as(model_type, strict_columns=strict_columns))

    def _extend(self, other):
        """Merge another stream part of the same result set into this one.

        The query service streams one logical VALUE result set as several
        response parts sharing a ``result_set_index``; this concatenates
        ``other``'s rows onto ``self`` and carries the schema over from the
        first part that provides it.
        """
        self.rows.extend(other.rows)
        if other.truncated:
            self.truncated = True
        if not self.columns and other.columns:
            self.columns = other.columns

    @classmethod
    def from_message(cls, message, table_client_settings=None, snapshot=None, index=None, type_mapping=None):
        rows = []
        # prepare column parsers before actually parsing
        column_parsers = []
        if len(message.rows) > 0:
            for column in message.columns:
                column_parsers.append(_unwrap_optionality(column))

        # Names are the only per-row metadata we need. Storing this shared tuple
        # (instead of the proto columns) keeps rows detached from the source
        # protobuf arena, so it can be freed once conversion is done.
        column_names = tuple(column.name for column in message.columns)

        for row_proto in message.rows:
            row = _Row(column_names)
            for name, value, column_info in zip(column_names, row_proto.items, column_parsers):
                v_type = value.WhichOneof("value")
                if v_type == "null_flag_value":
                    row[name] = None
                    continue

                while v_type == "nested_value":
                    value = value.nested_value
                    v_type = value.WhichOneof("value")

                column_parser, unwrapped_type = column_info
                row[name] = column_parser(unwrapped_type, value, table_client_settings)
            rows.append(row)

        from ydb.query import QueryResultSetFormat, ArrowFormatMeta

        result_format = message.format if message.format else QueryResultSetFormat.VALUE

        arrow_meta = None
        if message.HasField("arrow_format_meta"):
            arrow_meta = ArrowFormatMeta.from_proto(message.arrow_format_meta)

        data = message.data if message.data else None

        return cls(
            _detach_columns(message.columns),
            rows,
            message.truncated,
            snapshot,
            index,
            result_format,
            arrow_meta,
            data,
            type_mapping,
        )

    @classmethod
    def lazy_from_message(cls, message, table_client_settings=None, snapshot=None, type_mapping=None):
        from ydb.query import QueryResultSetFormat, ArrowFormatMeta

        # No _detach_columns here on purpose: _LazyRows defers parsing and keeps
        # message.rows, so the source arena is pinned regardless — detaching the
        # schema would only add a copy without freeing anything.
        rows = _LazyRows(message.rows, table_client_settings, message.columns)
        result_format = message.format if message.format else QueryResultSetFormat.VALUE

        arrow_meta = None
        if message.HasField("arrow_format_meta"):
            arrow_meta = ArrowFormatMeta.from_proto(message.arrow_format_meta)

        data = message.data if message.data else None
        return cls(
            message.columns, rows, message.truncated, snapshot, None, result_format, arrow_meta, data, type_mapping
        )


ResultSet = _ResultSet


class _ResultSetsAccumulator:
    """Reassembles streamed result-set parts in a single pass.

    The query service streams one logical result set as several response parts
    that share a ``result_set_index``. Parts are fed one at a time via
    :meth:`add`: VALUE parts sharing an index are concatenated into a single
    result set, while ARROW parts — each already carrying its own schema and
    record-batch ``data`` — are kept as separate, independently decodable
    result sets.
    """

    __slots__ = ("result_sets", "_by_index")

    def __init__(self):
        self.result_sets = []
        self._by_index = {}

    def add(self, result_set):
        index = result_set.index
        if index is None or result_set.data is not None:
            self.result_sets.append(result_set)
            return

        target = self._by_index.get(index)
        if target is None:
            self._by_index[index] = result_set
            self.result_sets.append(result_set)
        else:
            target._extend(result_set)


def aggregate_result_sets_by_index(result_sets):
    """Merge a sync stream of result-set parts into one result set per index."""
    accumulator = _ResultSetsAccumulator()
    for result_set in result_sets:
        accumulator.add(result_set)
    return accumulator.result_sets


async def aggregate_result_sets_by_index_async(result_sets):
    """Merge an async stream of result-set parts into one result set per index."""
    accumulator = _ResultSetsAccumulator()
    async for result_set in result_sets:
        accumulator.add(result_set)
    return accumulator.result_sets


class _Row(_DotDict):
    __slots__ = ("_columns",)

    def __init__(self, columns):
        super(_Row, self).__init__()
        self._columns = columns

    def __getitem__(self, key):
        if isinstance(key, int):
            return self[self._columns[key]]
        elif isinstance(key, slice):
            return tuple(self[name] for name in self._columns[key])
        else:
            return super(_Row, self).__getitem__(key)


class _LazyRowItem:
    __slots__ = ["_item", "_type", "_table_client_settings", "_processed", "_parser"]

    def __init__(self, proto_item, proto_type, table_client_settings, parser):
        self._item = proto_item
        self._type = proto_type
        self._table_client_settings = table_client_settings
        self._processed = False
        self._parser = parser

    def get(self):
        if not self._processed:
            self._item = self._parser(self._type, self._item, self._table_client_settings)
            self._processed = True
        return self._item


class _LazyRow(_DotDict):
    __slots__ = ("_columns",)

    def __init__(self, columns, proto_row, table_client_settings, parsers):
        super(_LazyRow, self).__init__()
        self._columns = columns
        for i, (column, row_item) in enumerate(zip(self._columns, proto_row.items)):
            super(_LazyRow, self).__setitem__(
                column.name,
                _LazyRowItem(row_item, column.type, table_client_settings, parsers[i]),
            )

    def __setitem__(self, key, value):
        raise NotImplementedError("Cannot insert values into lazy row")

    def __getitem__(self, key):
        if isinstance(key, int):
            return self[self._columns[key].name]
        elif isinstance(key, slice):
            return tuple(map(lambda x: self[x.name], self._columns[key]))
        else:
            return super(_LazyRow, self).__getitem__(key).get()

    def __iter__(self):
        return super(_LazyRow, self).__iter__()

    def __next__(self):
        return super(_LazyRow, self).__next__().get()

    def next(self):
        return self.__next__()


def from_native_value(type_pb, value):
    return _from_native_value(type_pb, value)


def to_native_value(typed_value):
    return _to_native_value(typed_value.type, typed_value.value)


class _LazyRows:
    def __init__(self, rows, table_client_settings, columns):
        self._rows = rows
        self._parsers = [_LazyParser(columns, i) for i in range(len(columns))]
        self._table_client_settings = table_client_settings
        self._columns = columns

    def __len__(self):
        return len(self._rows)

    def fetchone(self):
        return _LazyRow(self._columns, self._rows[0], self._table_client_settings, self._parsers)

    def fetchmany(self, number):
        for index in range(min(len(self), number)):
            yield _LazyRow(
                self._columns,
                self._rows[index],
                self._table_client_settings,
                self._parsers,
            )

    def __iter__(self):
        for row in self.fetchmany(len(self)):
            yield row

    def fetchall(self):
        for row in self:
            yield row


class _LazyParser:
    __slots__ = ["_columns", "_column_index", "_prepared"]

    def __init__(self, columns, column_index):
        self._columns = columns
        self._column_index = column_index
        self._prepared = None

    def __call__(self, *args, **kwargs):
        if self._prepared is None:
            self._prepared = _to_native_map.get(self._columns[self._column_index].type.WhichOneof("type"))
        return self._prepared(*args, **kwargs)


class ResultSets(list):
    def __init__(self, result_sets_pb, table_client_settings=None, type_mapping=None):
        make_lazy = False if table_client_settings is None else table_client_settings._make_result_sets_lazy

        allow_truncated_result = _default_allow_truncated_result
        if table_client_settings:
            allow_truncated_result = table_client_settings._allow_truncated_result

        result_sets = []
        initializer = _ResultSet.from_message if not make_lazy else _ResultSet.lazy_from_message
        for result_set in result_sets_pb:
            result_set = initializer(result_set, table_client_settings, type_mapping=type_mapping)
            if result_set.truncated and not allow_truncated_result:
                raise issues.TruncatedResponseError("Response for the request was truncated by server")
            result_sets.append(result_set)
        super(ResultSets, self).__init__(result_sets)
