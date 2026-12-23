"""Tests for the gpio skills command and skills package."""

import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.skills import SKILLS_DIR, get_skill_content, list_skills


class TestSkillsPackage:
    """Test the skills package functions."""

    def test_list_skills_returns_geoparquet(self):
        """list_skills() should include 'geoparquet' skill."""
        skills = list_skills()
        assert "geoparquet" in skills

    def test_list_skills_returns_sorted(self):
        """list_skills() should return sorted list."""
        skills = list_skills()
        assert skills == sorted(skills)

    def test_get_skill_content_raises_for_unknown(self):
        """get_skill_content() should raise for unknown skill."""
        with pytest.raises(FileNotFoundError, match="not found"):
            get_skill_content("nonexistent-skill")

    def test_every_command_is_in_the_skill(self):
        """The command table lists each command and subcommand of the installed CLI."""
        rows = {
            row.split("|")[1].strip(): row
            for row in get_skill_content().splitlines()
            if row.startswith("| `gpio ")
        }
        visible = {name: cmd for name, cmd in cli.commands.items() if not cmd.hidden}
        assert set(rows) == {f"`gpio {name}`" for name in visible}
        for name, command in visible.items():
            listed = rows[f"`gpio {name}`"].split("|")[2].strip()
            assert listed == ", ".join(sorted(getattr(command, "commands", ())))

    def test_examples_and_options_come_from_the_cli(self):
        """Each inspect and check subcommand has a line, and no placeholder is left."""
        content = get_skill_content()
        for group in ("inspect", "check"):
            for subcommand in cli.commands[group].commands:
                assert f"gpio {group} {subcommand} <file>" in content
        params = cli.commands["convert"].commands["geoparquet"].params
        compression = next(param for param in params if param.name == "compression")
        values = ", ".join(compression.type.choices)
        assert f"| `--compression` | {values} | {compression.help} |" in content
        assert "{{" not in content


class TestSkillsCLI:
    """Test the gpio skills CLI command."""

    @pytest.fixture
    def runner(self):
        return CliRunner()

    def test_skills_lists_available(self, runner):
        """gpio skills should list available skills."""
        result = runner.invoke(cli, ["skills"])
        assert result.exit_code == 0
        assert "geoparquet" in result.output
        assert "Available gpio skills" in result.output

    def test_skills_show_outputs_content(self, runner):
        """gpio skills --show should print skill content."""
        result = runner.invoke(cli, ["skills", "--show"])
        assert result.exit_code == 0
        # Should contain markdown content
        assert "gpio" in result.output
        # Should be substantial (the skill file is large)
        assert len(result.output) > 500

    def test_skills_show_with_name(self, runner):
        """gpio skills --show --name geoparquet should work."""
        result = runner.invoke(cli, ["skills", "--show", "--name", "geoparquet"])
        assert result.exit_code == 0
        assert "gpio" in result.output

    def test_skills_show_unknown_name_fails(self, runner):
        """gpio skills --show --name unknown should fail."""
        result = runner.invoke(cli, ["skills", "--show", "--name", "unknown"])
        assert result.exit_code != 0
        assert "not found" in result.output.lower()

    def test_skills_copy_creates_file(self, runner, tmp_path):
        """gpio skills --copy should copy skill to directory."""
        result = runner.invoke(cli, ["skills", "--copy", str(tmp_path)])
        assert result.exit_code == 0
        assert "Copied skill to" in result.output

        # Verify file was created
        copied_file = tmp_path / "geoparquet.md"
        assert copied_file.exists()
        assert copied_file.read_text(encoding="utf-8") == get_skill_content()

    def test_skills_copy_to_nonexistent_dir_fails(self, runner, tmp_path):
        """gpio skills --copy to nonexistent dir should fail."""
        nonexistent = tmp_path / "does-not-exist"
        result = runner.invoke(cli, ["skills", "--copy", str(nonexistent)])
        assert result.exit_code != 0
        assert "Not a directory" in result.output

    def test_skills_copy_does_not_overwrite_the_template(self, runner, tmp_path, monkeypatch):
        """gpio skills --copy into the package's own folder should fail and change nothing."""
        template = tmp_path / "geoparquet.md"
        template.write_bytes((SKILLS_DIR / "geoparquet.md").read_bytes())
        before = template.read_bytes()
        monkeypatch.setattr("geoparquet_io.skills.SKILLS_DIR", tmp_path)

        result = runner.invoke(cli, ["skills", "--copy", str(tmp_path)])

        assert result.exit_code != 0
        assert "Choose another directory" in result.output
        assert template.read_bytes() == before

    def test_skills_copy_with_name(self, runner, tmp_path):
        """gpio skills --copy --name should work."""
        result = runner.invoke(cli, ["skills", "--copy", str(tmp_path), "--name", "geoparquet"])
        assert result.exit_code == 0
        assert (tmp_path / "geoparquet.md").exists()
