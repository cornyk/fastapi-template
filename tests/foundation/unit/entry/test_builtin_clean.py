"""dev:clean deletes only Python bytecode caches, never dependencies, runtime files or outside directories."""

import argparse
import asyncio
import io
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from foundation.entry.cli.builtin.clean import clean_command
from foundation.entry.console import CommandError


def clean(root: Path) -> int:
    command = clean_command(root=root, source_dirs=("foundation", "src", "tests"))
    return asyncio.run(command.handler(argparse.Namespace()))


class CleanCommandTests(unittest.TestCase):
    def test_clean_removes_only_project_bytecode_and_is_repeatable(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cached = (
                "__pycache__/api.cpython-311.pyc",
                "src/services/__pycache__/model.cpython-311.pyc",
                "src/services/legacy.pyo",
                "foundation/helper.pyc",
                "tests/__pycache__/test_helper.pyc",
            )
            retained = (
                "src/services/model.py",
                ".env",
                "runtime/api.pid",
                "runtime/api.control.lock",
                "runtime/__pycache__/keep.pyc",
                ".venv/__pycache__/keep.pyc",
                ".git/keep.pyc",
                "src/.venv/keep.pyc",
                "src/runtime/keep.pyc",
                "src/.git/keep.pyc",
                "docs/keep.pyc",
            )
            for name in (*cached, *retained):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("fixture")
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(clean(root), 0)
                self.assertIn(
                    "Removed 5 bytecode files and 3 __pycache__ directories",
                    output.getvalue(),
                )
                self.assertEqual(clean(root), 0)
                self.assertIn(
                    "Removed 0 bytecode files and 0 __pycache__ directories",
                    output.getvalue(),
                )
            for name in cached:
                self.assertFalse((root / name).exists())
            for name in retained:
                self.assertEqual((root / name).read_text(), "fixture")
            self.assertFalse((root / "__pycache__").exists())
            self.assertFalse((root / "src/services/__pycache__").exists())
            self.assertFalse((root / "tests/__pycache__").exists())

    def test_clean_does_not_follow_symlinks_or_delete_other_cache_contents(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "backend"
            cache = root / "src/__pycache__"
            cache.mkdir(parents=True)
            outside = Path(directory) / "outside"
            outside.mkdir()
            target = outside / "keep.pyc"
            target.write_text("outside")
            (root / "foundation").symlink_to(outside, target_is_directory=True)
            (root / "src/linked").symlink_to(outside, target_is_directory=True)
            (cache / "linked.pyc").symlink_to(target)
            (cache / "note.txt").write_text("keep")
            (cache / "old.pyc").write_text("remove")
            with redirect_stdout(io.StringIO()):
                self.assertEqual(clean(root), 0)
            self.assertEqual(target.read_text(), "outside")
            self.assertTrue((cache / "linked.pyc").is_symlink())
            self.assertEqual((cache / "note.txt").read_text(), "keep")
            self.assertFalse((cache / "old.pyc").exists())

    def test_clean_reports_filesystem_failure_without_claiming_success(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            redirect_stdout(io.StringIO()) as output,
            self.assertRaisesRegex(CommandError, "Could not clean Python caches"),
        ):
            clean(Path(directory) / "missing")
        self.assertNotIn("Removed", output.getvalue())
