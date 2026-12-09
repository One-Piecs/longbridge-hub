import importlib.util
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("builder", Path(__file__).with_name("build-live.py"))
b = importlib.util.module_from_spec(spec)
spec.loader.exec_module(b)


class BuildTests(unittest.TestCase):
    def test_output_requires_new_absolute_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            self.assertEqual(b.new_path(base / "new"), base / "new")
            for p in (base, Path("relative"), base / "missing" / "file"):
                with self.assertRaises(ValueError):
                    b.new_path(p)

    def test_build_no_fallback_or_partial_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "hub"
            def fake(*args, **kwargs):
                self.assertEqual(args[0:2], ("go", "build"))
                self.assertIn("-modfile=verified.mod", args)
                self.assertIn("-ldflags=-X github.com/One-Piecs/longbridge-hub/v3/live/runtime.profilePatchSHA256=" + "a"*64, args)
                self.assertEqual(kwargs["env"]["GOOS"], "linux")
                self.assertEqual(kwargs["env"]["CGO_ENABLED"], "0")
                Path(args[args.index("-o")+1]).write_bytes(b"fixture")
            with patch.object(b, "run", side_effect=fake) as run:
                b.build(Path("verified.mod"), "linux/amd64", out, "a"*64, "true")
                self.assertEqual(run.call_count, 1)
                self.assertEqual(out.read_bytes(), b"fixture")
            out.unlink()
            with patch.object(b, "run", side_effect=OSError("build failure")) as run:
                with self.assertRaises(OSError):
                    b.build(Path("verified.mod"), "linux/amd64", out, "a"*64, "true")
                self.assertEqual(run.call_count, 1)
                self.assertFalse(os.path.lexists(out))


if __name__ == "__main__":
    unittest.main()
