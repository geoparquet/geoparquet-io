"""LLM skills for geoparquet-io: markdown files that teach LLMs to use the gpio CLI."""

import re
from pathlib import Path

_SKILLS_DIR = Path(__file__).parent


def get_skill_content(name: str = "geoparquet") -> str:
    """Get a skill, named without its .md extension, with its tables built from the CLI.
    Raises ``FileNotFoundError`` if the skill doesn't exist.
    """
    template = _SKILLS_DIR / f"{name}.md"
    if not template.is_file():
        raise FileNotFoundError(f"Skill '{name}' not found")
    return re.sub(
        r"\{\{ ([\w-]+) \}\}",
        lambda match: _SECTIONS[match[1]](),
        template.read_text(encoding="utf-8"),
    )


def _command_table() -> str:
    """Every command, installed plugins included, with its subcommands and summary."""
    from geoparquet_io.cli.main import cli

    rows = ["| Command | Subcommands | Description |", "|---------|-------------|-------------|"]
    for name, command in sorted(cli.commands.items()):
        if command.hidden:
            continue
        summary = command.get_short_help_str(100).replace("|", "\\|")
        subcommands = ", ".join(sorted(getattr(command, "commands", ())))
        rows.append(f"| `gpio {name}` | {subcommands} | {summary} |")
    return "\n".join(rows)


def _group_examples(group: str) -> str:
    """One example line per subcommand of ``group``."""
    from geoparquet_io.cli.main import cli

    return "\n".join(
        f"gpio {group} {name} <file>  # {command.get_short_help_str(100)}"
        for name, command in sorted(cli.commands[group].commands.items())
    )


def _write_options() -> str:
    """The compression and row-group options of ``gpio convert geoparquet``."""
    from geoparquet_io.cli.main import cli

    options = {param.name: param for param in cli.commands["convert"].commands["geoparquet"].params}
    rows = ["| Option | Values | Description |", "|--------|--------|-------------|"]
    for name in ("compression", "compression_level", "row_group_size"):
        option = options[name]
        values = ", ".join(getattr(option.type, "choices", ())) or option.type.name
        rows.append(f"| `{option.opts[0]}` | {values} | {option.help} |")
    return "\n".join(rows)


_SECTIONS = {
    "commands": _command_table,
    "inspect-commands": lambda: _group_examples("inspect"),
    "check-commands": lambda: _group_examples("check"),
    "write-options": _write_options,
}


def list_skills() -> list[str]:
    """List all available skill names, without the .md extension."""
    return sorted(path.stem for path in _SKILLS_DIR.glob("*.md"))
