"""LLM skills for geoparquet-io: markdown files that teach LLMs to use the gpio CLI."""

import re
from importlib.resources import files
from pathlib import Path


def _template_path(name: str) -> Path:
    """Get the path to a bundled skill template, whose tables are still placeholders.
    Raises ``FileNotFoundError`` if the skill doesn't exist.
    """
    filename = f"{name}.md"

    # Try importlib.resources first (works for installed packages)
    try:
        skill_file = files(__package__) / filename
        if skill_file.is_file():
            return Path(str(skill_file))
    except (TypeError, AttributeError):
        pass

    # Fallback for development (running from source)
    fallback = Path(__file__).parent / filename
    if fallback.is_file():
        return fallback

    raise FileNotFoundError(f"Skill '{name}' not found")


def get_skill_content(name: str = "geoparquet") -> str:
    """Get a skill, named without its .md extension, with its tables built from the CLI."""
    template = _template_path(name).read_text(encoding="utf-8")
    return re.sub(r"\{\{ ([\w-]+) \}\}", lambda match: _SECTIONS[match[1]](), template)


def _command_table() -> str:
    """Every command, installed plugins included, with its subcommands and summary."""
    from geoparquet_io.cli.main import cli

    rows = ["| Command | Subcommands | Description |", "|---------|-------------|-------------|"]
    for name, command in sorted(cli.commands.items()):
        subcommands = ", ".join(sorted(getattr(command, "commands", ())))
        rows.append(f"| `gpio {name}` | {subcommands} | {command.get_short_help_str(100)} |")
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
    rows = ["| Option | Description |", "|--------|-------------|"]
    for name in ("compression", "compression_level", "row_group_size"):
        rows.append(f"| `{options[name].opts[0]}` | {options[name].help} |")
    return "\n".join(rows)


_SECTIONS = {
    "commands": _command_table,
    "inspect-commands": lambda: _group_examples("inspect"),
    "check-commands": lambda: _group_examples("check"),
    "write-options": _write_options,
}


def list_skills() -> list[str]:
    """List all available skill names, without the .md extension."""
    # Try importlib.resources first (works for installed packages)
    try:
        skills_dir = files(__package__)
        return sorted(
            p.name[:-3]  # Remove .md extension
            for p in skills_dir.iterdir()
            if p.name.endswith(".md")
        )
    except (TypeError, AttributeError):
        pass

    # Fallback for development (running from source)
    fallback_dir = Path(__file__).parent
    return sorted(p.stem for p in fallback_dir.glob("*.md"))
