"""Makes the four wheels of one release out of binaries that are built already.

    python scripts/wheels.py --version 1.2.3 --binaries DIR --out DIR

DIR has burst-darwin-arm64, burst-darwin-amd64, burst-linux-arm64 and burst-linux-amd64. The
same input always gives the same bytes. It needs nothing but the standard library.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import re
import struct
import tomllib
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
ROOT = HERE.parents[1]


def macos_tag(raw: bytes, cpu: int, arch: str) -> str:
    """Reads the oldest macOS that the binary runs on, so that the tag can't promise more."""
    magic, cputype, _, _, commands = struct.unpack_from("<5I", raw)
    if (magic, cputype) != (0xFEEDFACF, cpu):
        raise ValueError(f"no Mach-O binary for {arch}")
    at = 32
    for _ in range(commands):
        command, size = struct.unpack_from("<2I", raw, at)
        if command in (0x32, 0x24):  # LC_BUILD_VERSION has the platform in front, LC_VERSION_MIN_MACOSX hasn't
            version = struct.unpack_from("<I", raw, at + (12 if command == 0x32 else 8))[0]
            return f"macosx_{version >> 16}_{version >> 8 & 0xFF}_{arch}"
        at += size
    raise ValueError("the binary doesn't say which macOS it needs")


def linux_tag(raw: bytes, machine: int, arch: str) -> str:
    """Wants a static binary. Only that one runs with every libc that the tags name."""
    if raw[:6] != b"\x7fELF\x02\x01" or struct.unpack_from("<H", raw, 18)[0] != machine:
        raise ValueError(f"no ELF binary for {arch}")
    offset, size, count = struct.unpack_from("<Q", raw, 32)[0], *struct.unpack_from("<2H", raw, 54)
    if any(struct.unpack_from("<I", raw, offset + i * size)[0] == 3 for i in range(count)):  # PT_INTERP
        raise ValueError("the binary needs a dynamic linker, build it with CGO_ENABLED=0")
    return f"manylinux_2_17_{arch}.manylinux2014_{arch}.musllinux_1_1_{arch}"


def wheel(out: Path, version: str, tag: str, binary: bytes, project: dict[str, object]) -> Path:
    info = f"burst_sandbox-{version}.dist-info"
    urls = project["urls"]
    scripts = project["scripts"]
    assert isinstance(urls, dict) and isinstance(scripts, dict)
    tags = "".join(f"Tag: py3-none-{one}\n" for one in tag.split("."))
    files = {f"burst_sandbox/{p.name}": p.read_bytes() for p in sorted((HERE / "src" / "burst_sandbox").iterdir()) if p.suffix == ".py" or p.name == "py.typed"}
    files["burst_sandbox/bin/burst"] = binary
    files[f"{info}/METADATA"] = (
        f"Metadata-Version: 2.4\nName: {project['name']}\nVersion: {version}\nSummary: {project['description']}\n"
        f"License-Expression: {project['license']}\nLicense-File: LICENSE\nRequires-Python: {project['requires-python']}\n"
        + "".join(f"Project-URL: {name}, {url}\n" for name, url in urls.items())
        + "Description-Content-Type: text/markdown\n\n"
        + (HERE / "README.md").read_text(encoding="utf-8")
    ).encode()
    files[f"{info}/WHEEL"] = f"Wheel-Version: 1.0\nGenerator: burst wheels.py\nRoot-Is-Purelib: false\n{tags}".encode()
    files[f"{info}/entry_points.txt"] = ("[console_scripts]\n" + "".join(f"{name} = {target}\n" for name, target in scripts.items())).encode()
    files[f"{info}/licenses/LICENSE"] = (ROOT / "LICENSE").read_bytes()
    record = "".join(f"{name},sha256={base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b'=').decode()},{len(data)}\n" for name, data in files.items())
    files[f"{info}/RECORD"] = f"{record}{info}/RECORD,,\n".encode()
    path = out / f"burst_sandbox-{version}-py3-none-{tag}.whl"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        for name, data in files.items():
            entry = zipfile.ZipInfo(name, (1980, 1, 1, 0, 0, 0))
            entry.create_system = 3  # Unix, or the mode below means nothing
            entry.external_attr = (0o100755 if name.endswith("/bin/burst") else 0o100644) << 16
            entry.compress_type = zipfile.ZIP_DEFLATED
            z.writestr(entry, data)
    return path


def main() -> None:
    parser = argparse.ArgumentParser(description="Makes the four wheels of one release.")
    parser.add_argument("--version", required=True)
    parser.add_argument("--binaries", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"\d+\.\d+\.\d+", args.version):
        parser.error("--version must be like 1.2.3")
    project = tomllib.loads((HERE / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    if project["dependencies"]:
        parser.error("the package may not have a dependency")
    ready = []
    for name, tag_of, machine, arch in (
        ("burst-darwin-arm64", macos_tag, 0x0100000C, "arm64"),
        ("burst-darwin-amd64", macos_tag, 0x01000007, "x86_64"),
        ("burst-linux-arm64", linux_tag, 183, "aarch64"),
        ("burst-linux-amd64", linux_tag, 62, "x86_64"),
    ):
        raw = (args.binaries / name).read_bytes()
        try:
            ready.append((tag_of(raw, machine, arch), raw))
        except (ValueError, struct.error) as err:
            parser.error(f"{name}: {err}")
    args.out.mkdir(parents=True, exist_ok=True)
    for tag, raw in ready:
        print(wheel(args.out, args.version, tag, raw, project).name)


if __name__ == "__main__":
    main()
