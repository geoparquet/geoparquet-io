#!/usr/bin/env python3
"""Arrow IPC streaming utilities for Unix-style piping between gpio commands."""

from __future__ import annotations

import sys
from contextlib import contextmanager, suppress

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as ipc

from geoparquet_io.core.edges import EDGES, geoarrow_edge_type

# Marker for stdin/stdout in CLI arguments
STREAM_MARKER = "-"

# Shared cap for IPC export and its sequential consumers.
STREAM_BATCH_ROWS = 4096

# geoarrow's ``as_wkb`` re-encodes each chunk with 32-bit offsets, so a chunk's WKB must stay
# below INT32_MAX bytes, but DuckDB's 64-bit batches can exceed it. Leaves headroom.
_MAX_WKB_CHUNK_BYTES = 1_500_000_000


def is_stdin(path: str | None) -> bool:
    """Check if path indicates stdin streaming."""
    return path == STREAM_MARKER


def should_stream_output(output_path: str | None) -> bool:
    """Determine if output should go to stdout: "-", or no path and stdout is a pipe."""
    if output_path == STREAM_MARKER:
        return True
    if output_path is None:
        # Auto-detect: stream if stdout is piped, not a terminal
        return not sys.stdout.isatty()
    return False


def validate_stdin() -> None:
    """Raise StreamingError if stdin is a terminal (no data piped)."""
    if sys.stdin.isatty():
        raise StreamingError(
            "No data on stdin. Pipe from another command or use a file path.\n\n"
            "Examples:\n"
            "  gpio add bbox input.parquet | gpio sort hilbert - output.parquet\n"
            "  gpio sort hilbert input.parquet output.parquet"
        )


def validate_output(output_path: str | None) -> None:
    """Raise StreamingError if there is no output path and stdout is a terminal.
    Warns if an explicit "-" would write binary to a terminal.
    """
    if output_path is None and sys.stdout.isatty():
        raise StreamingError(
            "Missing output. Pipe to another command or specify an output file.\n\n"
            "Examples:\n"
            "  gpio add bbox input.parquet output.parquet\n"
            "  gpio add bbox input.parquet | gpio sort hilbert - output.parquet"
        )
    if output_path == STREAM_MARKER and sys.stdout.isatty():
        from geoparquet_io.core.logging_config import warn

        warn("Writing binary Arrow IPC data to terminal...")


class _EndCheckedStream:
    """An input stream that warns when it ends where Arrow expects a message or the end mark.

    Arrow takes that as a complete stream, and so does a reader of a killed command's output.
    """

    def __init__(self, stream):
        self._stream = stream
        self._started = False

    def __getattr__(self, name):
        return getattr(self._stream, name)

    def read(self, size=-1):
        data = self._stream.read(size)
        # Four bytes open every message. An input with no bytes at all is refused elsewhere.
        if not data and size == 4 and self._started:
            from geoparquet_io.core.logging_config import warn

            warn(
                "The input stream has no end mark. The upstream command may have been cut off, "
                "and rows may be missing."
            )
        self._started = True
        return data


def read_arrow_stream() -> pa.RecordBatchReader:
    """Read an Arrow IPC stream from stdin as a single-use reader the caller drains and closes.
    Raises StreamingError if stdin is a terminal or the stream is invalid.
    """
    validate_stdin()
    with _arrow_stream_errors():
        return ipc.RecordBatchStreamReader(_EndCheckedStream(sys.stdin.buffer))


def _arrow_stream_batches(reader):
    with _arrow_stream_errors():
        yield from reader


@contextmanager
def _arrow_stream_errors():
    """Give header and deferred batch failures the same stdin diagnostic."""
    try:
        yield
    except (pa.ArrowInvalid, OSError) as e:
        error_msg = str(e)
        if "null or length 0" in error_msg:
            raise StreamingError(
                "No data received on stdin. This usually means the upstream command failed.\n\n"
                "Common causes:\n"
                "  - Upstream command encountered an error (check messages above)\n"
                "  - Input file doesn't exist or is invalid\n\n"
                "Example of correct piping syntax:\n"
                "  gpio extract input.parquet | gpio add bbox - | gpio sort hilbert - out.parquet\n"
                "                             ^               ^\n"
                "              (auto-streams when piped)  (read from stdin)"
            ) from e
        if "read 16 metadata bytes, but only read 0" in error_msg:  # _BROKEN_STREAM
            raise StreamingError(
                "Invalid Arrow IPC stream on stdin: the upstream command stopped before it "
                f"finished. Check its messages above.\n\nError: {e}"
            ) from e
        raise StreamingError(
            f"Invalid Arrow IPC stream on stdin. Ensure input is from a gpio command that finished.\n\nError: {e}"
        ) from e


# The header of a 16-byte message that never comes. Readers take a bare end of file, like the
# end-of-stream mark, as a complete stream; they refuse a message cut short.
_BROKEN_STREAM = b"\xff\xff\xff\xff\x10\x00\x00\x00"


def write_arrow_stream(table: pa.Table | pa.RecordBatchReader) -> None:
    """Write an Arrow IPC stream to stdout; if it fails part-way, no reader accepts the stream."""
    writer = ipc.RecordBatchStreamWriter(sys.stdout.buffer, table.schema)
    sending = None
    try:
        for batch in table.to_batches() if isinstance(table, pa.Table) else table:
            sending = batch
            writer.write_batch(batch)
            sending = None
        writer.close()
    except BaseException:
        cut_short = 0
        # Enough marks to outlast the message cut short: one could complete it instead. A batch
        # that Arrow cannot measure is one it refused before sending anything.
        with suppress(pa.ArrowException):
            if sending is not None:
                batch_size = sending.nbytes + ipc.get_record_batch_size(sending)
                cut_short = len(table.schema.serialize()) + batch_size
        # A reader that is already gone needs no mark, and must not hide the failure.
        with suppress(OSError):
            # In pieces: after a MemoryError there may be no room for one more batch-sized buffer.
            for left in range(cut_short // len(_BROKEN_STREAM) + 1, 0, -8192):
                sys.stdout.buffer.write(_BROKEN_STREAM * min(left, 8192))
            sys.stdout.buffer.flush()
        raise


def apply_metadata_to_table(table: pa.Table, metadata: dict | None) -> pa.Table:
    """Return the table with a raw metadata dict (bytes keys) applied to its schema."""
    if not metadata:
        return table
    return table.replace_schema_metadata(metadata)


def _wkb_chunk_data_nbytes(arr: pa.Array) -> int:
    """Return the total value bytes (excluding offsets/validity) of a binary array."""
    if len(arr) == 0:
        return 0
    total = pc.sum(pc.binary_length(arr)).as_py()
    return int(total or 0)


def byte_limited_spans(arr: pa.Array, max_bytes: int) -> list[tuple[int, int]]:
    """Return ``(offset, length)`` row spans whose cumulative value bytes stay under a limit.
    A single value larger than ``max_bytes`` gets its own span.
    """
    lengths = pc.binary_length(arr).to_pylist()
    spans: list[tuple[int, int]] = []
    start = 0
    running = 0
    for i, length in enumerate(lengths):
        length = length or 0  # null geometries contribute no value bytes
        if i > start and running + length > max_bytes:
            spans.append((start, i - start))
            start = i
            running = 0
        running += length
    spans.append((start, len(arr) - start))
    return spans


def _split_array_under_byte_limit(arr: pa.Array, max_bytes: int) -> list[pa.Array]:
    """Split a binary array into arrays whose cumulative value bytes stay under a limit."""
    # Copy each slice: it keeps the parent's 64-bit offsets, which a cast to 32-bit refuses.
    return [pa.concat_arrays([arr.slice(*span)]) for span in byte_limited_spans(arr, max_bytes)]


def _rebatch_wkb_under_byte_limit(
    geom_col: pa.ChunkedArray | pa.Array,
    max_bytes: int | None = None,
) -> pa.ChunkedArray | pa.Array:
    """Re-chunk a (chunked) binary array so no chunk exceeds the 32-bit offset ceiling.
    Returns the input unchanged when every chunk already fits.
    """
    if max_bytes is None:
        max_bytes = _MAX_WKB_CHUNK_BYTES

    chunks = geom_col.chunks if isinstance(geom_col, pa.ChunkedArray) else [geom_col]
    rebatched: list[pa.Array] = []
    needs_split = False
    for chunk in chunks:
        if _wkb_chunk_data_nbytes(chunk) > max_bytes:
            needs_split = True
            rebatched.extend(_split_array_under_byte_limit(chunk, max_bytes))
        else:
            rebatched.append(chunk)

    if not needs_split:
        return geom_col
    return pa.chunked_array(rebatched, type=geom_col.type)


def _ensure_at_least_one_chunk(
    geom_col: pa.ChunkedArray | pa.Array,
) -> pa.ChunkedArray | pa.Array:
    """Give a zero-chunk ChunkedArray a single empty chunk of its own type.
    geoarrow's ``as_wkb`` on zero chunks aborts the process (SIGABRT), which cannot be caught.
    """
    if isinstance(geom_col, pa.ChunkedArray) and geom_col.num_chunks == 0:
        return pa.chunked_array([pa.array([], type=geom_col.type)], type=geom_col.type)
    return geom_col


def apply_geoarrow_extension_type(
    table: pa.Table,
    geometry_column: str,
    crs: dict | str | None = None,
    edges: str | None = None,
    *,
    preserve_wkb: bool = False,
) -> pa.Table:
    """Convert geometry column to geoarrow extension type, which survives Arrow IPC.
    Raises StreamingError if WKB cannot be encoded; ``preserve_wkb`` wraps it without parsing.
    """
    import geoarrow.pyarrow as ga

    if geometry_column not in table.column_names:
        return table

    try:
        geom_col = table.column(geometry_column)

        # A zero-row result has zero chunks, which aborts the process inside geoarrow's conversion.
        geom_col = _ensure_at_least_one_chunk(geom_col)

        # Keep each chunk under the 32-bit offset ceiling: DuckDB exports 64-bit large_binary
        # batches that can exceed 2 GB, but ga.as_wkb produces 32-bit binary.
        geom_col = _rebatch_wkb_under_byte_limit(geom_col)

        # Convert to geoarrow WKB extension type
        if preserve_wkb and (
            pa.types.is_binary(geom_col.type) or pa.types.is_large_binary(geom_col.type)
        ):
            wkb_arr = ga.wkb().wrap_array(_ensure_at_least_one_chunk(geom_col.cast(pa.binary())))
        else:
            wkb_arr = ga.as_wkb(geom_col)

        # Keep both parts of the geometry model in the IPC field. The next
        # process may have no geo block to recover a lost declaration from.
        new_type = wkb_arr.type
        if crs:
            new_type = wkb_arr.type.with_crs(crs)
        if edges in EDGES:
            new_type = new_type.with_edge_type(geoarrow_edge_type(edges))
        # PyArrow extension equality ignores the serialized CRS and edges.
        # Rewrap whenever either was supplied, even when the types compare equal.
        if crs or edges in EDGES:
            # Use from_storage to preserve CRS (cast() resets it)
            new_chunks = []
            for chunk in wkb_arr.chunks:
                new_chunk = pa.ExtensionArray.from_storage(new_type, chunk.storage)
                new_chunks.append(new_chunk)
            wkb_arr = pa.chunked_array(new_chunks, type=new_type)

        # Replace geometry column in table
        col_index = table.schema.get_field_index(geometry_column)
        return table.set_column(col_index, geometry_column, wkb_arr)

    except (TypeError, ValueError, AttributeError):
        # The column isn't convertible WKB (e.g. already-native nested
        # geometry); pass it through unchanged rather than failing the stream.
        return table
    except Exception as e:
        # Surface the true cause (malformed WKB, or one value above 2 GB). Returning the table would
        # silently emit unconverted geometry, and a raw exception is masked downstream.
        raise StreamingError(
            f"Failed to convert geometry column '{geometry_column}' to GeoArrow "
            f"WKB for streaming: {e}\n\n"
            "If a single geometry's WKB exceeds 2 GB it cannot be encoded into "
            "Arrow's 32-bit binary layout; simplify very large geometries before "
            "streaming."
        ) from e


class StreamingError(Exception):
    """Error raised during Arrow IPC streaming operations."""

    pass
