import os
import subprocess
import tempfile
import unittest
from pathlib import Path

UPDATE_SH = Path(__file__).resolve().parents[1] / "deploy" / "update.sh"


def git(cwd: Path, *args: str) -> str:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.com",
    }
    res = subprocess.run(["git", *args], cwd=cwd, env=env, check=True, capture_output=True, text=True)
    return res.stdout.strip()


class UpdateScriptTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def make_origin_and_clone(self) -> tuple[Path, Path]:
        origin = self.root / "origin.git"
        origin.mkdir()
        git(origin, "init", "--bare", "--initial-branch=main")

        seed = self.root / "seed"
        seed.mkdir()
        git(seed, "init", "--initial-branch=main")
        (seed / "keep.txt").write_text("v1\n")
        (seed / "drop.txt").write_text("old\n")
        git(seed, "add", ".")
        git(seed, "commit", "-m", "initial")
        git(seed, "remote", "add", "origin", str(origin))
        git(seed, "push", "-u", "origin", "main")

        clone = self.root / "clone"
        git(self.root, "clone", str(origin), str(clone))
        return seed, clone

    def run_update(self, repo: Path) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["/bin/sh", str(UPDATE_SH)],
            env={**os.environ, "REPO": str(repo)},
            capture_output=True,
            text=True,
        )

    def test_fast_forwards_and_removes_deleted_files(self):
        seed, clone = self.make_origin_and_clone()
        (seed / "keep.txt").write_text("v2\n")
        (seed / "drop.txt").unlink()
        git(seed, "add", "-A")
        git(seed, "commit", "-m", "update")
        git(seed, "push", "origin", "main")

        res = self.run_update(clone)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("updated", res.stdout)
        self.assertEqual((clone / "keep.txt").read_text(), "v2\n")
        self.assertFalse((clone / "drop.txt").exists())

    def test_non_git_directory_exits_zero(self):
        plain = self.root / "plain"
        plain.mkdir()
        res = self.run_update(plain)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(res.stdout, "")

    def test_diverged_local_commit_fails_without_discarding(self):
        seed, clone = self.make_origin_and_clone()
        (seed / "keep.txt").write_text("upstream\n")
        git(seed, "add", ".")
        git(seed, "commit", "-m", "upstream")
        git(seed, "push", "origin", "main")

        (clone / "local.txt").write_text("local\n")
        git(clone, "add", ".")
        git(clone, "commit", "-m", "local")

        res = self.run_update(clone)
        self.assertNotEqual(res.returncode, 0)
        self.assertTrue((clone / "local.txt").exists())


if __name__ == "__main__":
    unittest.main()
