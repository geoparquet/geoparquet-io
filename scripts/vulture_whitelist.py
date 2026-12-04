"""Vulture whitelist (package): the dead-code baseline for guard G4 of #1367.

vulture runs at ``min_confidence = 60`` (``[tool.vulture]`` in pyproject.toml), over the package
alone, so a name only a test calls is still reported. At 80 it reported only
unused imports and arguments, so a function with no caller passed.

Each line is a finding on the tree it was generated from, tagged
``dynamic: <how it is used>`` (a name used only by a framework, a decorator,
reflection or the public API). Reasons for the
baseline as a whole are in ``scripts/owner_exemptions.toml`` (``[G4]``);
``tests/test_owner_guards.py`` pins the entry count and fails on an entry whose
name no longer occurs in its file's AST. Delete a line with the code it names.
Never add a line to make a new finding go away.

This module is never imported; vulture only parses it.
"""

issue_severity  # unused variable (geoparquet_io/core/check_bbox_values.py:152) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
checked_rows  # unused variable (geoparquet_io/core/check_bbox_values.py:164) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
undersized_rows  # unused variable (geoparquet_io/core/check_bbox_values.py:167) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
oversized_rows  # unused variable (geoparquet_io/core/check_bbox_values.py:168) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
null_bbox_rows  # unused variable (geoparquet_io/core/check_bbox_values.py:169) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
nan_bbox_rows  # unused variable (geoparquet_io/core/check_bbox_values.py:170) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
unparsable_geometry_rows  # unused variable (geoparquet_io/core/check_bbox_values.py:172) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
absent_geometry_rows  # unused variable (geoparquet_io/core/check_bbox_values.py:174) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
bbox_without_geometry_rows  # unused variable (geoparquet_io/core/check_bbox_values.py:176) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
wrapped_rows  # unused variable (geoparquet_io/core/check_bbox_values.py:178) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
worst_shortfall  # unused variable (geoparquet_io/core/check_bbox_values.py:179) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
worst_excess  # unused variable (geoparquet_io/core/check_bbox_values.py:180) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
undersized_examples  # unused variable (geoparquet_io/core/check_bbox_values.py:181) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
oversized_examples  # unused variable (geoparquet_io/core/check_bbox_values.py:182) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
null_bbox_examples  # unused variable (geoparquet_io/core/check_bbox_values.py:183) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
unparsable_examples  # unused variable (geoparquet_io/core/check_bbox_values.py:184) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
has_estimate  # unused variable (geoparquet_io/core/preview.py:60) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
stats_source  # unused variable (geoparquet_io/core/preview.py:64) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
est_rows  # unused variable (geoparquet_io/core/preview.py:68) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
est_bytes  # unused variable (geoparquet_io/core/preview.py:70) -- dynamic: field of a dataclass/TypedDict, part of the result's public shape
_.maxstring  # unused attribute (geoparquet_io/core/geo_metadata.py:685) -- dynamic: reprlib.Repr setting, read by reprlib
_.maxdict  # unused attribute (geoparquet_io/core/geo_metadata.py:686) -- dynamic: reprlib.Repr setting, read by reprlib
_.maxlist  # unused attribute (geoparquet_io/core/geo_metadata.py:686) -- dynamic: reprlib.Repr setting, read by reprlib
_.maxother  # unused attribute (geoparquet_io/core/geo_metadata.py:687) -- dynamic: reprlib.Repr setting, read by reprlib
supports_streaming  # unused variable (geoparquet_io/core/write_strategies/arrow_memory.py:42) -- dynamic: write-strategy capability flag of the strategy protocol
supports_remote  # unused variable (geoparquet_io/core/write_strategies/arrow_memory.py:43) -- dynamic: write-strategy capability flag of the strategy protocol
supports_streaming  # unused variable (geoparquet_io/core/write_strategies/arrow_streaming.py:299) -- dynamic: write-strategy capability flag of the strategy protocol
supports_remote  # unused variable (geoparquet_io/core/write_strategies/arrow_streaming.py:300) -- dynamic: write-strategy capability flag of the strategy protocol
supports_streaming  # unused variable (geoparquet_io/core/write_strategies/base.py:399) -- dynamic: write-strategy capability flag of the strategy protocol
supports_remote  # unused variable (geoparquet_io/core/write_strategies/base.py:400) -- dynamic: write-strategy capability flag of the strategy protocol
supports_streaming  # unused variable (geoparquet_io/core/write_strategies/disk_rewrite.py:118) -- dynamic: write-strategy capability flag of the strategy protocol
supports_remote  # unused variable (geoparquet_io/core/write_strategies/disk_rewrite.py:119) -- dynamic: write-strategy capability flag of the strategy protocol
supports_streaming  # unused variable (geoparquet_io/core/write_strategies/duckdb_kv.py:232) -- dynamic: write-strategy capability flag of the strategy protocol
supports_remote  # unused variable (geoparquet_io/core/write_strategies/duckdb_kv.py:233) -- dynamic: write-strategy capability flag of the strategy protocol
__dir__  # unused function (geoparquet_io/__init__.py:90) -- dynamic: PEP 562 module hook / module class swap
reset_crs_disagreement_warnings  # unused function (geoparquet_io/core/crs_utils.py:1128) -- dynamic: test seam that resets module state between tests
reset_malformed_geo_warnings  # unused function (geoparquet_io/core/geo_metadata.py:217) -- dynamic: test seam that resets module state between tests
_clear_s3_cache  # unused function (geoparquet_io/core/duckdb_utils.py:247) -- dynamic: test seam that resets module state between tests
__getattr__  # unused function (geoparquet_io/core/duckdb_utils.py:1101) -- dynamic: PEP 562 module hook / module class swap
reset_null_crs_warnings  # unused function (geoparquet_io/core/crs_utils.py:604) -- dynamic: test seam that resets module state between tests
_.to_arrow  # unused method (geoparquet_io/api/table.py:1210) -- dynamic: public Python API (docs/api/python-api.md)
_.sort_hilbert  # unused method (geoparquet_io/api/table.py:1903) -- dynamic: public Python API (docs/api/python-api.md)
__getattr__  # unused function (geoparquet_io/__init__.py:72) -- dynamic: PEP 562 module hook / module class swap
sort_hilbert  # unused function (geoparquet_io/api/ops.py:293) -- dynamic: public Python API (docs/api/python-api.md)
sort_column  # unused function (geoparquet_io/api/ops.py:888) -- dynamic: public Python API (docs/api/python-api.md)
_.add_h3  # unused method (geoparquet_io/api/table.py:1994) -- dynamic: public Python API (docs/api/python-api.md)
_.add_a5  # unused method (geoparquet_io/api/table.py:2018) -- dynamic: public Python API (docs/api/python-api.md)
_.sort_column  # unused method (geoparquet_io/api/table.py:2362) -- dynamic: public Python API (docs/api/python-api.md)
add_h3  # unused function (geoparquet_io/api/ops.py:389) -- dynamic: public Python API (docs/api/python-api.md)
add_a5  # unused function (geoparquet_io/api/ops.py:415) -- dynamic: public Python API (docs/api/python-api.md)
sort_str  # unused function (geoparquet_io/api/ops.py:313) -- dynamic: public Python API (docs/api/python-api.md)
_.sort_str  # unused method (geoparquet_io/api/table.py:1918) -- dynamic: public Python API (docs/api/python-api.md)
add_quadkey  # unused function (geoparquet_io/api/ops.py:185) -- dynamic: public Python API (docs/api/python-api.md)
_.add_quadkey  # unused method (geoparquet_io/api/table.py:1875) -- dynamic: public Python API (docs/api/python-api.md)
sort_quadkey  # unused function (geoparquet_io/api/ops.py:911) -- dynamic: public Python API (docs/api/python-api.md)
_.check_spatial_pushdown  # unused method (geoparquet_io/api/table.py:3277) -- dynamic: public Python API (docs/api/python-api.md)
_.add_s2  # unused method (geoparquet_io/api/table.py:2254) -- dynamic: public Python API (docs/api/python-api.md)
add_bbox_metadata_cmd  # unused function (geoparquet_io/cli/commands/add.py:508) -- dynamic: Click command, registered by its decorator
_.sort_quadkey  # unused method (geoparquet_io/api/table.py:2386) -- dynamic: public Python API (docs/api/python-api.md)
add_s2  # unused function (geoparquet_io/api/ops.py:853) -- dynamic: public Python API (docs/api/python-api.md)
convert_to_shapefile  # unused function (geoparquet_io/api/ops.py:2409) -- dynamic: public Python API (docs/api/python-api.md)
check_stac_cmd  # unused function (geoparquet_io/cli/commands/check.py:1561) -- dynamic: Click command, registered by its decorator
convert_to_flatgeobuf  # unused function (geoparquet_io/api/ops.py:2322) -- dynamic: public Python API (docs/api/python-api.md)
_.overview  # unused method (geoparquet_io/api/table.py:2215) -- dynamic: public Python API (docs/api/python-api.md)
_.to_geojson  # unused method (geoparquet_io/api/table.py:3069) -- dynamic: public Python API (docs/api/python-api.md)
inspect_head  # unused function (geoparquet_io/cli/commands/inspect.py:243) -- dynamic: Click command, registered by its decorator
inspect_tail  # unused function (geoparquet_io/cli/commands/inspect.py:286) -- dynamic: Click command, registered by its decorator
convert_to_geopackage  # unused function (geoparquet_io/api/ops.py:2275) -- dynamic: public Python API (docs/api/python-api.md)
convert_to_csv  # unused function (geoparquet_io/api/ops.py:2362) -- dynamic: public Python API (docs/api/python-api.md)
get_row_group_geo_stats  # unused function (geoparquet_io/api/ops.py:2767) -- dynamic: public Python API (docs/api/python-api.md)
inspect_layers  # unused function (geoparquet_io/cli/commands/inspect.py:405) -- dynamic: Click command, registered by its decorator
add_admin_divisions  # unused function (geoparquet_io/api/ops.py:243) -- dynamic: public Python API (docs/api/python-api.md)
add_kdtree  # unused function (geoparquet_io/api/ops.py:803) -- dynamic: public Python API (docs/api/python-api.md)
contour  # unused function (geoparquet_io/api/ops.py:3240) -- dynamic: public Python API (docs/api/python-api.md)
_.polygonize  # unused method (geoparquet_io/api/table.py:811) -- dynamic: public Python API (docs/api/python-api.md)
_.add_kdtree  # unused method (geoparquet_io/api/table.py:2313) -- dynamic: public Python API (docs/api/python-api.md)
polygonize  # unused function (geoparquet_io/api/ops.py:3189) -- dynamic: public Python API (docs/api/python-api.md)
publish_stac  # unused function (geoparquet_io/cli/commands/publish.py:202) -- dynamic: Click command, registered by its decorator
add_stac_metadata_cmd  # unused function (geoparquet_io/cli/commands/add.py:540) -- dynamic: Click command, registered by its decorator
_.contour  # unused method (geoparquet_io/api/table.py:860) -- dynamic: public Python API (docs/api/python-api.md)
benchmark_report  # unused function (geoparquet_io/cli/commands/benchmark.py:314) -- dynamic: Click command, registered by its decorator
_.aggregate_a5  # unused method (geoparquet_io/api/table.py:2042) -- dynamic: public Python API (docs/api/python-api.md)
_.aggregate_h3  # unused method (geoparquet_io/api/table.py:2100) -- dynamic: public Python API (docs/api/python-api.md)
_.add_admin_divisions  # unused method (geoparquet_io/api/table.py:3514) -- dynamic: public Python API (docs/api/python-api.md)
skills  # unused function (geoparquet_io/cli/main.py:133) -- dynamic: Click command, registered by its decorator
partition_by_admin  # unused function (geoparquet_io/api/ops.py:1378) -- dynamic: public Python API (docs/api/python-api.md)
inspect_meta  # unused function (geoparquet_io/cli/commands/inspect.py:343) -- dynamic: Click command, registered by its decorator
aggregate_a5  # unused function (geoparquet_io/api/ops.py:441) -- dynamic: public Python API (docs/api/python-api.md)
aggregate_h3  # unused function (geoparquet_io/api/ops.py:504) -- dynamic: public Python API (docs/api/python-api.md)
convert_flatgeobuf  # unused function (geoparquet_io/cli/commands/convert.py:789) -- dynamic: Click command, registered by its decorator
benchmark_explain  # unused function (geoparquet_io/cli/commands/benchmark.py:246) -- dynamic: Click command, registered by its decorator
convert_shapefile  # unused function (geoparquet_io/cli/commands/convert.py:941) -- dynamic: Click command, registered by its decorator
str_order_command  # unused function (geoparquet_io/cli/commands/sort.py:108) -- dynamic: Click command, registered by its decorator
sort_column  # unused function (geoparquet_io/cli/commands/sort.py:177) -- dynamic: Click command, registered by its decorator
_.partition_by_admin  # unused method (geoparquet_io/api/table.py:3817) -- dynamic: public Python API (docs/api/python-api.md)
from_wfs  # unused function (geoparquet_io/api/ops.py:2527) -- dynamic: public Python API (docs/api/python-api.md)
add_h3  # unused function (geoparquet_io/cli/commands/add.py:594) -- dynamic: Click command, registered by its decorator
add_a5  # unused function (geoparquet_io/cli/commands/add.py:669) -- dynamic: Click command, registered by its decorator
add_s2  # unused function (geoparquet_io/cli/commands/add.py:744) -- dynamic: Click command, registered by its decorator
_.from_wfs  # unused method (geoparquet_io/api/table.py:914) -- dynamic: public Python API (docs/api/python-api.md)
from_arcgis  # unused function (geoparquet_io/api/ops.py:2445) -- dynamic: public Python API (docs/api/python-api.md)
from_carto  # unused function (geoparquet_io/api/ops.py:2685) -- dynamic: public Python API (docs/api/python-api.md)
add_quadkey  # unused function (geoparquet_io/cli/commands/add.py:932) -- dynamic: Click command, registered by its decorator
sub_partition_by_s2  # unused function (geoparquet_io/api/ops.py:1884) -- dynamic: public Python API (docs/api/python-api.md)
from_wfs_layers  # unused function (geoparquet_io/api/ops.py:2601) -- dynamic: public Python API (docs/api/python-api.md)
convert_geopackage  # unused function (geoparquet_io/cli/commands/convert.py:705) -- dynamic: Click command, registered by its decorator
check_optimization_cmd  # unused function (geoparquet_io/cli/commands/check.py:1703) -- dynamic: Click command, registered by its decorator
sub_partition_by_a5  # unused function (geoparquet_io/api/ops.py:1697) -- dynamic: public Python API (docs/api/python-api.md)
convert_csv  # unused function (geoparquet_io/cli/commands/convert.py:855) -- dynamic: Click command, registered by its decorator
process_polygonize  # unused function (geoparquet_io/cli/commands/process.py:666) -- dynamic: Click command, registered by its decorator
sub_partition_by_h3  # unused function (geoparquet_io/api/ops.py:1609) -- dynamic: public Python API (docs/api/python-api.md)
add_geometry_metrics_cmd  # unused function (geoparquet_io/cli/commands/add.py:316) -- dynamic: Click command, registered by its decorator
partition_string  # unused function (geoparquet_io/cli/commands/partition.py:190) -- dynamic: Click command, registered by its decorator
process_aggregate_a5  # unused function (geoparquet_io/cli/commands/process.py:234) -- dynamic: Click command, registered by its decorator
process_aggregate_h3  # unused function (geoparquet_io/cli/commands/process.py:324) -- dynamic: Click command, registered by its decorator
sort_quadkey  # unused function (geoparquet_io/cli/commands/sort.py:249) -- dynamic: Click command, registered by its decorator
benchmark_compare  # unused function (geoparquet_io/cli/commands/benchmark.py:30) -- dynamic: Click command, registered by its decorator
convert_reproject  # unused function (geoparquet_io/cli/commands/convert.py:453) -- dynamic: Click command, registered by its decorator
sub_partition_by_quadkey  # unused function (geoparquet_io/api/ops.py:1783) -- dynamic: public Python API (docs/api/python-api.md)
check_compression_cmd  # unused function (geoparquet_io/cli/commands/check.py:1159) -- dynamic: Click command, registered by its decorator
check_spec  # unused function (geoparquet_io/cli/commands/check.py:1598) -- dynamic: Click command, registered by its decorator
process_aggregate_admin  # unused function (geoparquet_io/cli/commands/process.py:414) -- dynamic: Click command, registered by its decorator
create_pmtiles  # unused function (geoparquet_io/api/ops.py:2930) -- dynamic: public Python API (docs/api/python-api.md)
check_row_group_cmd  # unused function (geoparquet_io/cli/commands/check.py:1451) -- dynamic: Click command, registered by its decorator
process_contour  # unused function (geoparquet_io/cli/commands/process.py:752) -- dynamic: Click command, registered by its decorator
add_kdtree  # unused function (geoparquet_io/cli/commands/add.py:819) -- dynamic: Click command, registered by its decorator
publish_upload  # unused function (geoparquet_io/cli/commands/publish.py:255) -- dynamic: Click command, registered by its decorator
benchmark_suite  # unused function (geoparquet_io/cli/commands/benchmark.py:123) -- dynamic: Click command, registered by its decorator
process_simplify  # unused function (geoparquet_io/cli/commands/process.py:522) -- dynamic: Click command, registered by its decorator
partition_kdtree  # unused function (geoparquet_io/cli/commands/partition.py:793) -- dynamic: Click command, registered by its decorator
partition_admin  # unused function (geoparquet_io/cli/commands/partition.py:49) -- dynamic: Click command, registered by its decorator
pmtiles_pyramid  # unused function (geoparquet_io/cli/commands/pmtiles.py:203) -- dynamic: Click command, registered by its decorator
_.from_bigquery  # unused method (geoparquet_io/api/table.py:666) -- dynamic: public Python API (docs/api/python-api.md)
process_overview  # unused function (geoparquet_io/cli/commands/process.py:69) -- dynamic: Click command, registered by its decorator
pmtiles_create  # unused function (geoparquet_io/cli/commands/pmtiles.py:49) -- dynamic: Click command, registered by its decorator
convert_geojson  # unused function (geoparquet_io/cli/commands/convert.py:550) -- dynamic: Click command, registered by its decorator
partition_a5  # unused function (geoparquet_io/cli/commands/partition.py:624) -- dynamic: Click command, registered by its decorator
partition_h3  # unused function (geoparquet_io/cli/commands/partition.py:280) -- dynamic: Click command, registered by its decorator
partition_s2  # unused function (geoparquet_io/cli/commands/partition.py:451) -- dynamic: Click command, registered by its decorator
extract_carto_cmd  # unused function (geoparquet_io/cli/commands/extract.py:1187) -- dynamic: Click command, registered by its decorator
check_bbox_cmd  # unused function (geoparquet_io/cli/commands/check.py:1269) -- dynamic: Click command, registered by its decorator
extract_geoparquet  # unused function (geoparquet_io/cli/commands/extract.py:72) -- dynamic: Click command, registered by its decorator
convert_to_geoparquet_cmd  # unused function (geoparquet_io/cli/commands/convert.py:127) -- dynamic: Click command, registered by its decorator
partition_quadkey  # unused function (geoparquet_io/cli/commands/partition.py:929) -- dynamic: Click command, registered by its decorator
extract_bigquery_cmd  # unused function (geoparquet_io/cli/commands/extract.py:590) -- dynamic: Click command, registered by its decorator
extract_wfs_cmd  # unused function (geoparquet_io/cli/commands/extract.py:851) -- dynamic: Click command, registered by its decorator
a5_from_query_farm  # unused variable (geoparquet_io/core/duckdb_utils.py:415) -- dynamic: field of the frozen DuckDBCapabilities, no reader yet by design (#1360 reads it)

_.format_commands  # unused method (geoparquet_io/cli/main.py:65) -- dynamic: Click invokes the LazyGroup help-rendering override
alias_target  # unused function (geoparquet_io/api/_deprecation.py:77) -- dynamic: read by the parity census in tests/parity_registry.py

duckdb_param  # unused variable (geoparquet_io/core/geo_metadata.py:66) -- dynamic: TypedDict registry key read by string lookup in write_funnels and version consumers
rewrite_metadata  # unused variable (geoparquet_io/core/geo_metadata.py:68) -- dynamic: TypedDict registry key read by string lookup in write_strategies.base

_axis_overlap_share  # unused function (geoparquet_io/core/check_spatial_order.py:644) -- dynamic: the scalar reference form of the vectorized axis overlap, cross-checked by tests/test_check_spatial_pushdown.py
convert_to_iceberg  # unused function (geoparquet_io/api/ops.py:3331) -- dynamic: public Python API (docs/api/python-api.md)
convert_iceberg  # unused function (geoparquet_io/cli/commands/convert.py:956) -- dynamic: Click command, registered by its decorator
ICEBERG_ZSTD_LEVEL  # unused variable (geoparquet_io/core/compression.py:108) -- dynamic: public constant, named by this path's --help and docs and asserted by tests/test_iceberg.py
