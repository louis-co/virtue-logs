#!/usr/bin/env python3
"""Build or verify portable artifacts from the current Git commit.

Each archive includes the binary suite, its source, UI, deployment examples,
operator guides and runtime dependency notices. Does not create a release,
tag, container, key, or external upload. Python 3.9+ and Go are sufficient.
"""

import argparse
import gzip
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[1]
COMMANDS = (
    "open-vlogs",
    "ovagent",
    "ovbackup",
    "ovmcp",
    "ovmigrate",
    "ovtranslate",
    "vlogscli",
)
PLATFORMS = (
    "darwin-amd64",
    "darwin-arm64",
    "freebsd-amd64",
    "linux-386",
    "linux-amd64",
    "linux-arm",
    "linux-arm64",
    "linux-s390x",
    "openbsd-amd64",
)
CPU_SETTINGS = {
    "386": {"GO386": "sse2"},
    "amd64": {"GOAMD64": "v1"},
    "arm": {"GOARM": "5"},
    "arm64": {"GOARM64": "v8.0"},
    "s390x": {},
}
MODULE = "github.com/louis-co/open-vlogs"
TAGS = "netgo,osusergo,timetzdata"
BASE_ENV = dict(os.environ, GOWORK="off", GOFLAGS="", CGO_ENABLED="0", GOEXPERIMENT="")


def output(*args, cwd=ROOT, env=BASE_ENV):
    return subprocess.check_output(args, cwd=cwd, env=env, text=True).strip()


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as reader:
        for chunk in iter(lambda: reader.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def extract(archive, dest):
    """Extract a developer-built archive into an empty temporary directory."""
    dest.mkdir()
    with tarfile.open(archive, "r:*") as tar:
        for member in tar:
            key = PurePosixPath(member.name)
            require(
                key.parts and not key.is_absolute() and ".." not in key.parts,
                "invalid path",
            )
            path = dest / key
            if member.isdir():
                path.mkdir(parents=True, exist_ok=True)
                continue
            require(member.isfile(), f"not a regular file: {key}")
            path.parent.mkdir(parents=True, exist_ok=True)
            with tar.extractfile(member) as src, path.open("xb") as writer:
                shutil.copyfileobj(src, writer)
            path.chmod(0o755 if member.mode & 0o111 else 0o644)


def notices(src, env, goroot, go_version):
    template = "{{if and .Module (not .Module.Main)}}{{.Module.Path}} {{.Module.Version}} {{.Module.Dir}}{{end}}"
    raw = output(
        "go",
        "list",
        "-mod=readonly",
        "-tags=" + TAGS,
        "-deps",
        "-f",
        template,
        "./cmd/...",
        cwd=src,
        env=env,
    )
    dependencies = [("Go", go_version, goroot)]
    dependencies.extend(
        line.split(" ", 2) for line in sorted(set(raw.splitlines())) if line
    )
    entries = []
    for name, version, folder in dependencies:
        licenses = [
            p
            for p in sorted(Path(folder).iterdir())
            if p.is_file()
            and p.name.upper().startswith(("LICENSE", "NOTICE", "PATENTS", "COPYING"))
        ]
        require(licenses, f"missing dependency notice for {name}")
        for file in licenses:
            entries.append(
                f"{name} {version} / {file.name}\n\n"
                + file.read_text(encoding="utf-8").strip()
            )
    (src / "THIRD-PARTY.txt").write_text(
        "\n\n" + ("\n\n" + "=" * 72 + "\n\n").join(entries) + "\n"
    )


def files(root):
    return [p for p in sorted(root.rglob("*")) if p.is_file()]


def build_settings(target):
    goos, goarch = target.split("-")
    return dict(GOOS=goos, GOARCH=goarch, CGO_ENABLED="0", **CPU_SETTINGS[goarch])


def check_binary(binary, target):
    desc = output("go", "version", "-m", str(binary))
    # Compare whole settings so GOARCH=arm64 cannot pass for GOARCH=arm.
    settings = {
        line.removeprefix("\tbuild\t")
        for line in desc.splitlines()
        if line.startswith("\tbuild\t")
    }
    for key, value in build_settings(target).items():
        require(f"{key}={value}" in settings, f"{binary.name} expected {key}={value}")


def make_bundle(src, target, revision, timestamp, dest, goroot, go_version, cache=None):
    env = dict(BASE_ENV, GOPROXY="off", **build_settings(target))
    if cache is not None:
        env["GOCACHE"] = cache
    bindir = src / "bin"
    bindir.mkdir(exist_ok=True)
    print(f"Building {target} from {revision[:12]}", flush=True)
    subprocess.run(
        [
            "go",
            "build",
            "-mod=readonly",
            "-trimpath",
            "-buildvcs=false",
            "-tags=" + TAGS,
            "-ldflags",
            f"-s -w -buildid= -X {MODULE}/internal/buildinfo.revision={revision}",
            "-o",
            "./bin/",
            "./cmd/...",
        ],
        env=env,
        cwd=src,
        check=True,
    )
    require(
        {p.name for p in bindir.iterdir()} == set(COMMANDS), "unexpected binary set"
    )
    notices(src, env, goroot, go_version)
    contents = {
        str(p.relative_to(src)): digest(p) for p in files(src) if p.name != "BUILD.json"
    }
    info = {
        "revision": revision,
        "go": go_version,
        "platform": target,
        "files": contents,
    }
    (src / "BUILD.json").write_text(json.dumps(info, sort_keys=True, indent=2) + "\n")
    root = f"open-vlogs-{revision[:12]}-{target}"
    archive = dest / (root + ".tar.gz")
    with (
        archive.open("wb") as out,
        gzip.GzipFile(
            fileobj=out, mode="wb", filename="", mtime=0, compresslevel=6
        ) as gz,
        tarfile.open(fileobj=gz, mode="w|", format=tarfile.PAX_FORMAT) as tar,
    ):
        for file in files(src):
            info = tarfile.TarInfo(root + "/" + str(file.relative_to(src)))
            info.size = file.stat().st_size
            info.mode = 0o755 if file.stat().st_mode & 0o111 else 0o644
            info.mtime = timestamp
            with file.open("rb") as data:
                tar.addfile(info, data)


def verify(folder, revision, host):
    checks = {}
    for line in (folder / "SHA256SUMS").read_text().splitlines():
        sha, name = line.split("  ", 1)
        require(
            name not in checks and re.fullmatch("[0-9a-f]{64}", sha),
            "bad checksum list",
        )
        checks[name] = sha
    archives = sorted(folder.glob("*.tar.gz"))
    require(
        archives and set(checks) == {p.name for p in archives}, "archive list mismatch"
    )
    for archive in archives:
        require(
            digest(archive) == checks[archive.name],
            f"archive checksum failed for {archive.name}",
        )
        with tempfile.TemporaryDirectory() as temp:
            dest = Path(temp) / "unpacked"
            extract(archive, dest)
            (src,) = dest.iterdir()
            info = json.loads((src / "BUILD.json").read_text())
            target = info["platform"]
            require(
                target in PLATFORMS and revision == info["revision"], "unexpected build"
            )
            require(
                archive.name == f"open-vlogs-{revision[:12]}-{target}.tar.gz",
                "unexpected artifact name",
            )
            require(src.name + ".tar.gz" == archive.name, "wrong archive root")
            actual = {
                str(p.relative_to(src)): digest(p)
                for p in files(src)
                if p != src / "BUILD.json"
            }
            require(actual == info["files"], "contents differ from BUILD.json")
            for cmd in COMMANDS:
                binary = src / "bin" / cmd
                require(os.access(binary, os.X_OK), f"missing executable {cmd}")
                check_binary(binary, target)
                if target == host:
                    v = output(
                        str(binary),
                        "-version",
                        cwd=src,
                        env={"HOME": temp, "PATH": os.environ["PATH"]},
                    )
                    require(cmd in v and revision[:12] in v, f"{cmd} version mismatch")
            if host == target:
                for script in (
                    "tests/cluster/smoke.py",
                    "tests/cluster/rebalance.py",
                    "cmd/ovbackup/smoke.py",
                ):
                    subprocess.run(
                        [sys.executable, script],
                        check=True,
                        cwd=src,
                        env={
                            "HOME": temp,
                            "PATH": os.environ["PATH"],
                            "PYTHONDONTWRITEBYTECODE": "1",
                        },
                    )
            print(
                f"Verified {archive.name}, {len(actual)} files, "
                + (
                    "native execution passed"
                    if target == host
                    else "cross-build inspection only"
                ),
                flush=True,
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group()
    action.add_argument(
        "--all", action="store_true", help="build all supported Unix targets"
    )
    action.add_argument("--target", choices=PLATFORMS, help="build one release target")
    action.add_argument(
        "--verify", action="store_true", help="only verify a previously built directory"
    )
    parser.add_argument(
        "--out",
        type=Path,
        help="new output directory or an existing directory for --verify",
    )
    args = parser.parse_args()
    revision = output("git", "rev-parse", "HEAD")
    timestamp = int(output("git", "show", "-s", "--format=%ct", revision))
    goos, arch, goroot, go_version = output(
        "go", "env", "GOHOSTOS", "GOHOSTARCH", "GOROOT", "GOVERSION"
    ).splitlines()
    host = f"{goos}-{arch}"
    dest = (args.out or ROOT / "dist" / revision[:12]).resolve()
    if args.verify:
        verify(dest, revision, host)
        return
    require(
        not dest.exists(),
        f"output already exists: {dest}. Use --verify or choose a new --out directory",
    )
    target = args.target or host
    require(args.all or target in PLATFORMS, f"unsupported native platform {target}")
    targets = PLATFORMS if args.all else (target,)
    dest.parent.mkdir(parents=True, exist_ok=True)
    with (
        tempfile.TemporaryDirectory() as temp,
        tempfile.TemporaryDirectory(dir=dest.parent) as work,
    ):
        root = Path(temp)
        staged = Path(work) / "out"
        staged.mkdir()
        tree = root / "source.tar"
        subprocess.run(
            ["git", "archive", "--format=tar", "--output", str(tree), revision],
            cwd=ROOT,
            check=True,
        )
        src = root / "source"
        extract(tree, src)
        for action in ("download", "verify"):
            subprocess.run(["go", "mod", action], cwd=src, env=BASE_ENV, check=True)
        for target in targets:
            # Keep foreign object files out of the host cache and release
            # their space before starting the next architecture.
            with tempfile.TemporaryDirectory(dir=root) as cache:
                make_bundle(
                    src,
                    target,
                    revision,
                    timestamp,
                    staged,
                    goroot,
                    go_version,
                    cache=cache if target != host else None,
                )
        sums = [f"{digest(p)}  {p.name}\n" for p in sorted(staged.glob("*.tar.gz"))]
        (staged / "SHA256SUMS").write_text("".join(sums))
        verify(staged, revision, host)
        staged.rename(dest)
    print(f"Saved verified artifacts to {dest}")


if __name__ == "__main__":
    main()
