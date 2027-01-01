# Installation

## Quick Install

**CLI tool**:
```bash
uv tool install geoparquet-io
```

**Python library**:
```bash
uv add geoparquet-io
```

!!! tip "Using pip/pipx"
    If you prefer pip: `pip install geoparquet-io`
    If you prefer pipx: `pipx install geoparquet-io`

## PMTiles Support

PMTiles creation includes the pre-1.0 tylertoo tiler; no extra installation is
needed. It defaults to max zoom 14 and a 500 KiB compressed tile cap, with native
feature thinning. See [tylertoo issues](https://github.com/geoparquet-io/tylertoo/issues)
for tiler problems. Use `--backend tippecanoe` (Python: `backend="tippecanoe"`)
to retain the historical output defaults. Install tippecanoe for that backend
or `--chunks`:

```bash
# macOS
brew install tippecanoe

# Ubuntu
sudo apt install tippecanoe
```

Then use `gpio pmtiles create` or `gpio pmtiles pyramid` to generate PMTiles from GeoParquet files.
See the [GeoJSON guide](../guide/geojson.md#using-gpio-pmtiles-built-in) for usage.

## Plugins

gpio supports a plugin system for community extensions.
See the [Plugins Guide](../guide/plugins.md) for more information.

## From Source

```bash
git clone https://github.com/geoparquet/geoparquet-io.git
cd geoparquet-io
uv sync --all-extras
```

## Requirements

- **Python**: 3.11+
- **PyArrow**: >=23.0.1 (on Python 3.12+ the `raster` extra needs <27, because contourrs does)
- **DuckDB**: >=1.5.6,<1.6 (the range the `geography` extension is published for)

All dependencies are installed automatically.

## Optional Dependencies

### Development

```bash
uv sync --all-extras
```

### Documentation

```bash
uv sync --extra docs
uv run zensical serve
```

## Verifying Installation

```bash
gpio --version
gpio --help
gpio inspect your_file.parquet
```

## Shell Completion

=== "Bash"

    ```bash
    # Add to ~/.bashrc
    eval "$(_GPIO_COMPLETE=bash_source gpio)"
    ```

=== "Zsh"

    ```bash
    # Add to ~/.zshrc
    eval "$(_GPIO_COMPLETE=zsh_source gpio)"
    ```

=== "Fish"

    ```bash
    # Add to ~/.config/fish/config.fish
    eval (env _GPIO_COMPLETE=fish_source gpio)
    ```

## Upgrading

```bash
uv tool upgrade geoparquet-io     # CLI
uv add --upgrade geoparquet-io    # Library
```

## Uninstalling

```bash
uv tool uninstall geoparquet-io   # CLI
uv remove geoparquet-io           # Library
```

## Platform Support

- **OS**: Linux, macOS, Windows
- **Python**: 3.11, 3.12, 3.13
- **Arch**: x86_64, ARM64

## Troubleshooting

### DuckDB Issues

```bash
uv add --upgrade duckdb
```

### PyArrow Compatibility

```bash
uv add --upgrade "pyarrow>=23.0.1"
```

## Next Steps

Head to [Quick Start](quickstart.md) to learn the basics.
