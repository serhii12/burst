from __future__ import annotations

import base64
import csv
import hashlib
import io
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import venv
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from support import ROOT, Case, executable

WHEELS = ROOT / "sdk" / "python" / "scripts" / "wheels.py"


def pack(binaries: Path, out: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, "-I", str(WHEELS), "--version", "1.2.3", "--binaries", str(binaries), "--out", str(out)], capture_output=True, text=True)


class Wheels(Case):
    dir: Path
    binaries: Path
    out: Path

    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = Path(tempfile.mkdtemp(prefix="burst-sdk-")).resolve()
        cls.addClassCleanup(shutil.rmtree, cls.dir)
        cls.binaries, cls.out = cls.dir / "binaries", cls.dir / "wheels"
        cls.binaries.mkdir()

        def go(target: tuple[str, str]) -> None:
            env = {**os.environ, "CGO_ENABLED": "0", "GOOS": target[0], "GOARCH": target[1]}
            subprocess.run(["go", "build", "-trimpath", "-ldflags", "-s -w", "-o", str(cls.binaries / f"burst-{target[0]}-{target[1]}"), "./cmd/burst"], cwd=ROOT, env=env, check=True)

        with ThreadPoolExecutor() as pool:
            list(pool.map(go, [(o, a) for o in ("darwin", "linux") for a in ("arm64", "amd64")]))
        made = pack(cls.binaries, cls.out)
        if made.returncode != 0:
            raise AssertionError(made.stderr)

    def mine(self) -> Path:
        arch = platform.machine().replace("aarch64", "arm64" if sys.platform == "darwin" else "aarch64")
        return next(p for p in self.out.iterdir() if ("macosx" in p.name) == (sys.platform == "darwin") and p.name.endswith(f"_{arch}.whl"))

    def test_the_tags_promise_what_the_binaries_keep(self) -> None:
        # Go decides which macOS it still supports, so a new Go can change these names.
        names = sorted(p.name for p in self.out.iterdir())
        self.assertEqual(
            names,
            [
                "burst_sandbox-1.2.3-py3-none-macosx_13_0_arm64.whl",
                "burst_sandbox-1.2.3-py3-none-macosx_13_0_x86_64.whl",
                "burst_sandbox-1.2.3-py3-none-manylinux_2_17_aarch64.manylinux2014_aarch64.musllinux_1_1_aarch64.whl",
                "burst_sandbox-1.2.3-py3-none-manylinux_2_17_x86_64.manylinux2014_x86_64.musllinux_1_1_x86_64.whl",
            ],
        )

    def test_each_wheel_is_whole(self) -> None:
        for path in self.out.iterdir():
            with zipfile.ZipFile(path) as z:
                info = "burst_sandbox-1.2.3.dist-info"
                rows = {row[0]: row[1:] for row in csv.reader(io.StringIO(z.read(f"{info}/RECORD").decode()))}
                self.assertEqual(set(rows), set(z.namelist()))
                for name, (digest, size) in rows.items():
                    if name != f"{info}/RECORD":
                        data = z.read(name)
                        self.assertEqual((digest, size), ("sha256=" + base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode(), str(len(data))))
                    self.assertEqual(z.getinfo(name).external_attr >> 16, 0o100755 if name == "burst_sandbox/bin/burst" else 0o100644)
                wheel = z.read(f"{info}/WHEEL").decode()
                self.assertIn("Root-Is-Purelib: false\n", wheel)
                self.assertEqual({line[len("Tag: py3-none-") :] for line in wheel.splitlines() if line.startswith("Tag")}, set(path.name[: -len(".whl")].split("-none-")[1].split(".")))
                self.assertNotIn("Requires-Dist", z.read(f"{info}/METADATA").decode())
                self.assertEqual(z.read(f"{info}/entry_points.txt").decode(), "[console_scripts]\nburst-sandbox = burst_sandbox.__main__:main\n")
                self.assertTrue({"burst_sandbox/py.typed", f"{info}/licenses/LICENSE"} <= set(rows))

    def test_the_same_input_gives_the_same_bytes(self) -> None:
        again = self.scratch()
        self.assertEqual(pack(self.binaries, again).returncode, 0)
        for path in self.out.iterdir():
            self.assertEqual(path.read_bytes(), (again / path.name).read_bytes())

    def test_it_installs_and_runs_without_go(self) -> None:
        home = self.scratch() / "an app with spaces"
        venv.create(home, with_pip=True, symlinks=True)
        env = {"PATH": "/usr/bin:/bin", "HOME": str(home)}
        python, command = home / "bin" / "python", home / "bin" / "burst-sandbox"

        def run(*args: Any) -> subprocess.CompletedProcess[str]:
            return subprocess.run([str(a) for a in args], env=env, capture_output=True, text=True)

        installed = run(python, "-m", "pip", "install", "--no-index", "--disable-pip-version-check", self.mine())
        self.assertEqual(installed.returncode, 0, installed.stderr)
        binary = next(home.glob("lib/python*/site-packages/burst_sandbox/bin/burst"))
        goarch = "arm64" if platform.machine() in ("arm64", "aarch64") else "amd64"
        self.assertEqual(binary.read_bytes(), (self.binaries / f"burst-{sys.platform}-{goarch}").read_bytes())
        self.assertEqual((run(command, "version").stdout, run(command, "help").returncode), (run(binary, "version").stdout, 0))
        self.assertFalse((home / "bin" / "burst").exists(), "a second burst in PATH")
        used = run(python, "-c", "from burst_sandbox import Burst; got = Burst().status(); print(got.exit, got.problem['next'])")
        self.assertEqual(used.stdout, "4 burst init\n", used.stderr)

    def test_a_missing_a_wrong_or_a_dynamic_binary_makes_no_wheel(self) -> None:
        bad, out = self.scratch(), self.scratch() / "none"
        for path in self.binaries.iterdir():
            shutil.copy(path, bad)
        (bad / "burst-linux-arm64").unlink()
        self.assertIn("burst-linux-arm64", pack(bad, out).stderr)
        shutil.copy(self.binaries / "burst-linux-amd64", bad / "burst-linux-arm64")
        self.assertIn("no ELF binary for aarch64", pack(bad, out).stderr)
        raw = bytearray((self.binaries / "burst-linux-arm64").read_bytes())
        at = int.from_bytes(raw[32:40], "little")
        raw[at : at + 4] = (3).to_bytes(4, "little")  # its first segment now names a dynamic linker
        (bad / "burst-linux-arm64").write_bytes(raw)
        self.assertIn("dynamic linker", pack(bad, out).stderr)
        shutil.copy(self.binaries / "burst-linux-arm64", bad)
        executable(bad / "burst-darwin-arm64", "#!/bin/sh\n")
        self.assertIn("burst-darwin-arm64", pack(bad, out).stderr)
        self.assertFalse(out.exists())
