"""The base-against-head report of scripts/benchmark_compare.py."""

import json

import pytest

from scripts.benchmark_compare import compare


def _write(directory, side, seconds, **changes):
    row = {
        "workload": "W2",
        "size": "full",
        "peak_rss_bytes": 100 * 1024 * 1024,
        "output_sha256": {"result.parquet": "same"},
        "environment": {"geoparquet-io": side},
        "diagnostic": False,
        **changes,
    }
    (directory / side).mkdir(exist_ok=True)
    (directory / side / "sort-hilbert.json").write_text(
        json.dumps([dict(row, wall_seconds=value) for value in seconds])
    )


def test_compares_the_least_time_of_each_side(tmp_path):
    _write(tmp_path, "base", [1.0, 30.0, 2.0])
    for head, slower in [([9.0, 1.19, 5.0], []), ([1.26, 1.3, 1.25], ["sort-hilbert"])]:
        _write(tmp_path, "head", head)
        lines, found = compare(tmp_path, ["sort-hilbert"], threshold=20)
        assert found == slower
        assert (
            f"| sort-hilbert | W2/full | 1.000 to 30.000 | {min(head):.3f} to {max(head):.3f} |"
            in lines[-1]
        )
        assert lines[-1].endswith("| 100 | 100 | same |")
        assert "- Base: geoparquet-io base" in lines


def test_changed_output_is_marked_and_bad_measurements_are_refused(tmp_path):
    _write(tmp_path, "base", [1.0])
    _write(tmp_path, "head", [0.5], output_sha256={"result.parquet": "other"})
    lines, slower = compare(tmp_path, ["sort-hilbert"], threshold=20)
    assert lines[-1].endswith("| changed |")
    assert not slower
    head = tmp_path / "head" / "sort-hilbert.json"
    first = json.loads(head.read_text())[0]
    head.write_text(json.dumps([first, {**first, "output_sha256": {"result.parquet": "third"}}]))
    assert compare(tmp_path, ["sort-hilbert"], threshold=20)[0][-1].endswith("| varies |")
    _write(tmp_path, "head", [0.5], diagnostic=True)
    with pytest.raises(ValueError, match="uninstrumented"):
        compare(tmp_path, ["sort-hilbert"], threshold=20)
