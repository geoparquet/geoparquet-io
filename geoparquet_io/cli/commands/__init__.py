"""Per-group ``gpio`` command modules, one per top-level group, loaded by ``cli/main.py`` on use.
They must not import ``cli.main`` or each other; import-linter enforces both.
"""
