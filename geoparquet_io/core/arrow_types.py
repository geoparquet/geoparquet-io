"""Reconciling Arrow types across tables that should share one schema."""

from geoparquet_io.core.logging_config import warn


def _rebuild_array_with_type(
    chunked_array,
    new_type,
):
    """Rebuild a chunked array with a new extension type.

    Keeps the CRS and other type metadata, which cast() may reset.
    """
    import pyarrow as pa

    new_chunks = []
    for chunk in chunked_array.chunks:
        new_chunk = pa.ExtensionArray.from_storage(new_type, chunk.storage)
        new_chunks.append(new_chunk)

    return pa.chunked_array(new_chunks, type=new_type)


def _type_category(arrow_type) -> str:
    """Classify a PyArrow type into a single promotion category.

    Returns "other" for a type with no promotion rule; the caller falls back to the first type.
    """
    import pyarrow as pa

    if pa.types.is_null(arrow_type):
        return "null"
    if pa.types.is_boolean(arrow_type):
        return "bool"
    if pa.types.is_integer(arrow_type):
        return "int"
    if pa.types.is_floating(arrow_type):
        return "float"
    if pa.types.is_decimal(arrow_type):
        return "decimal"
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return "string"
    if pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type):
        return "binary"
    if pa.types.is_timestamp(arrow_type):
        return "timestamp"
    return "other"


def _promote_special(type_a, type_b, cat_a: str, cat_b: str):
    """Promote null / binary / string categories. Returns None if neither applies.

    Binary must be handled before string, so binary geometry is never coerced to string.
    """
    import pyarrow as pa

    if cat_a == "null":
        return type_b
    if cat_b == "null":
        return type_a

    # Binary types: don't promote to string (would corrupt geometry data)
    if cat_a == "binary" or cat_b == "binary":
        if cat_a == "binary" and cat_b == "binary":
            return pa.large_binary()  # Safest binary type
        return type_a  # Can't promote binary + non-binary safely

    # String wins over numeric (safest fallback for text data)
    if cat_a == "string" or cat_b == "string":
        return pa.string()

    return None


def _promote_int_pair(type_a, type_b):
    """Promote two integer types, guarding against uint64/signed overflow."""
    import pyarrow as pa

    a_unsigned = pa.types.is_unsigned_integer(type_a)
    b_unsigned = pa.types.is_unsigned_integer(type_b)
    # uint64 mixed with signed int → float64 (avoids overflow for large uint64)
    if (a_unsigned and type_a == pa.uint64() and not b_unsigned) or (
        b_unsigned and type_b == pa.uint64() and not a_unsigned
    ):
        return pa.float64()
    return pa.int64()


def _promote_numeric_pair(type_a, type_b, cat_a: str, cat_b: str):
    """Promote bool / int / float / decimal combinations. None if not numeric."""
    import pyarrow as pa

    cats = {cat_a, cat_b}

    # bool + int → int64 (bool can safely cast to int)
    if cats == {"bool", "int"}:
        return pa.int64()

    # bool + float → float64
    if cats == {"bool", "float"}:
        return pa.float64()

    # int + int → check for unsigned overflow risk
    if cat_a == "int" and cat_b == "int":
        return _promote_int_pair(type_a, type_b)

    # Any remaining int/float/decimal mix → float64 (safest common type)
    numeric = {"int", "float", "decimal"}
    if cat_a in numeric and cat_b in numeric:
        return pa.float64()

    return None


def _promote_timestamp_pair(type_a, type_b, cat_a: str, cat_b: str):
    """Promote two timestamps to the finer unit. None if not both timestamps."""
    if cat_a != "timestamp" or cat_b != "timestamp":
        return None

    # ns > us > ms > s — return the finer-grained unit (lower number = finer)
    unit_order = {"ns": 0, "us": 1, "ms": 2, "s": 3}
    if unit_order.get(type_a.unit, 99) <= unit_order.get(type_b.unit, 99):
        return type_a
    return type_b


def _promote_numeric_type(type_a, type_b):
    """Return a common type both inputs can cast to: mixed numerics become float64.

    Incompatible types return ``type_a``, and the caller handles the cast error.
    """
    if type_a == type_b:
        return type_a

    cat_a = _type_category(type_a)
    cat_b = _type_category(type_b)

    for handler in (_promote_special, _promote_numeric_pair, _promote_timestamp_pair):
        result = handler(type_a, type_b, cat_a, cat_b)
        if result is not None:
            return result

    # Fallback: return first type (caller handles cast errors with context)
    return type_a


def _compute_unified_schema(schemas: list):
    """Compute one schema, with type promotion, that all input schemas can cast to."""
    import pyarrow as pa

    if not schemas:
        return pa.schema([])

    if len(schemas) == 1:
        return schemas[0]

    # Build field name → list of types mapping
    field_types: dict[str, list] = {}
    field_order: list[str] = []

    for schema in schemas:
        for field in schema:
            if field.name not in field_types:
                field_types[field.name] = []
                field_order.append(field.name)
            field_types[field.name].append(field.type)

    # Compute unified type for each field
    unified_fields = []
    for name in field_order:
        types = field_types[name]
        unified_type = types[0]
        for t in types[1:]:
            unified_type = _promote_numeric_type(unified_type, t)
        unified_fields.append(pa.field(name, unified_type))

    return pa.schema(unified_fields)


def _parse_time_strings(col, target_type):
    """Parse HH:MM:SS[.fff] strings into a time32/time64 array.

    PyArrow has no string → time cast. Raises ValueError on a value that is not a time of day.
    """
    import datetime

    import pyarrow as pa
    import pyarrow.compute as pc

    parsed = pc.strptime(col, format="%H:%M:%S", unit="ms", error_is_null=True)
    unmatched = pc.and_(pc.is_valid(col), pc.is_null(parsed))
    if pc.any(unmatched).as_py():
        values: list[datetime.time | None] = []
        for value in col.to_pylist():
            if value is None:
                values.append(None)
                continue
            try:
                values.append(datetime.time.fromisoformat(value))
            except ValueError as e:
                raise ValueError(f"{value!r} is not a time of day: {e}") from e
        return pa.array(values, type=target_type)
    return parsed.cast(target_type)


def _cast_table_to_schema(table, target_schema, *, page_info: str | None = None):
    """Cast a table's columns to match target schema types.

    Raises ValueError, naming ``page_info``, if a column cannot be cast.
    """
    import pyarrow as pa

    if table.schema.equals(target_schema):
        return table

    new_columns = []
    for field in target_schema:
        if field.name in table.column_names:
            col = table.column(field.name)
            if col.type != field.type and col.null_count == len(col):
                # Arrow refuses some casts, such as string to list, even without a value.
                col = pa.nulls(len(col), type=field.type)
            if col.type != field.type:
                # Warn about precision loss for decimal → float64
                if pa.types.is_decimal(col.type) and pa.types.is_floating(field.type):
                    warn(
                        f"Column '{field.name}' cast from {col.type} to {field.type} "
                        f"may lose precision for large values"
                    )
                # PyArrow cannot cast int32 → timestamp directly, so upcast to int64 first. DuckDB
                # infers an epoch-zero or null date column as int32.
                if (
                    pa.types.is_timestamp(field.type)
                    and pa.types.is_integer(col.type)
                    and col.type.bit_width < 64
                ):
                    col = col.cast(pa.int64())
                # ArrowInvalid is a bad value, ArrowNotImplementedError an unsupported conversion;
                # they are siblings, so catch both. ValueError covers the time-string parse.
                try:
                    if pa.types.is_time(field.type) and (
                        pa.types.is_string(col.type) or pa.types.is_large_string(col.type)
                    ):
                        col = _parse_time_strings(col, field.type)
                    else:
                        col = col.cast(field.type, safe=True)
                except (pa.ArrowInvalid, pa.ArrowNotImplementedError, ValueError) as e:
                    context = f" ({page_info})" if page_info else ""
                    raise ValueError(
                        f"Failed to cast column '{field.name}' from {col.type} to "
                        f"{field.type}{context}: {e}"
                    ) from e
            new_columns.append(col)
        else:
            # Missing column - create null array
            null_array = pa.nulls(table.num_rows, type=field.type)
            new_columns.append(null_array)

    return pa.table(dict(zip([f.name for f in target_schema], new_columns, strict=True)))


def view_offset_type(typ):
    """The offset twin for view layouts lacking take/if_else kernels, else None."""
    import pyarrow as pa

    if pa.types.is_binary_view(typ):
        return pa.large_binary()
    if pa.types.is_string_view(typ):
        return pa.large_string()
    return None
