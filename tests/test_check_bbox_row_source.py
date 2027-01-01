"""The checks number a file's rows whether or not it has a column called ``file_row_number``.
DuckDB refuses its reader option then, in any case, but accepts it beside a nested field of that name.
"""

import pyarrow as pa
import pytest

from geoparquet_io.core.check_bbox_values import check_bbox_covers_geometry
from geoparquet_io.core.validate import CheckStatus, validate_geoparquet
from tests.test_check_unreadable_geometry import _GEO_V11, _wkb_point, _write_wkb_file

NUMBERS = pa.array([7, 7, 7])


@pytest.mark.parametrize(
    "column",
    [
        ("file_row_number", NUMBERS),
        ("File_Row_Number", NUMBERS),
        ("s", pa.StructArray.from_arrays([NUMBERS], ["file_row_number"])),
    ],
    ids=["same-case", "other-case", "nested"],
)
def test_a_users_file_row_number_column_is_just_data(tmp_path, column):
    bounds = [{"xmin": x, "ymin": 0.0, "xmax": x, "ymax": 0.0} for x in (0.0, 1.0, 9.0)]
    values = [_wkb_point(0.0, 0.0), _wkb_point(1.0, 0.0), _wkb_point(2.0, 0.0)]
    extra = dict([column, ("bbox", pa.array(bounds))])

    valid = _write_wkb_file(tmp_path / "valid.parquet", values, _GEO_V11, extra=extra)
    result = validate_geoparquet(valid, validate_data=True, sample_size=0)
    assert [c.message for c in result.checks if c.status is CheckStatus.FAILED] == []
    report = check_bbox_covers_geometry(valid, bbox_column="bbox", quiet=True)
    assert [example["row"] for example in report["undersized_examples"]] == [2]

    broken = [*values[:2], b"not WKB"]
    path = _write_wkb_file(tmp_path / "broken.parquet", broken, _GEO_V11, extra=extra)
    result = validate_geoparquet(path, validate_data=True, sample_size=0)
    assert any("first at row 2 (counting" in check.message for check in result.checks)
