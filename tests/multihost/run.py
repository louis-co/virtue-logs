"""Offline vfkit crash drill. Supply a prepared guest SDK and private work directory."""
import argparse
import lzma
import os
from pathlib import Path
import re
import selectors
import shutil
import signal
import socket
import subprocess
import tempfile
import time

HERE = Path(__file__).resolve().parent
MODULES = ["virtio-rng", "virtio_blk", "failover", "net_failover", "virtio_net"]


def image(sdk, work):
    root = work / "root"
    for name in ("bin", "etc", "lib", "dev", "proc", "sys", "tmp", "data"):
        (root / name).mkdir(parents=True)
    base = sdk / "root/usr"
    shutil.copy(base / "bin/busybox", root / "bin")
    (root / "bin/sh").symlink_to("busybox")
    shutil.copy(base / "sbin/mke2fs", root / "bin")
    shutil.copy(sdk / "root/etc/mke2fs.conf", root / "etc")
    for name in ("ld-linux-aarch64.so.1", "libc.so.6", "libext2fs.so.2",
                 "libe2p.so.2", "libcom_err.so.2", "libuuid.so.1", "libblkid.so.1"):
        shutil.copy(base / "lib/aarch64-linux-gnu" / name, root / "lib")
    for name in MODULES:
        module, = (base / "lib/modules").rglob(name + ".ko.xz")
        (root / (name + ".ko")).write_bytes(lzma.decompress(module.read_bytes()))
    shutil.copy(HERE / "init", root / "init")
    (root / "init").chmod(0o755)
    env = dict(os.environ, GOOS="linux", GOARCH="arm64", CGO_ENABLED="0",
               GOPROXY="off", GOMAXPROCS="2", GOTOOLCHAIN="local", GOWORK="off",
               GOTMPDIR=str(work))
    subprocess.run(["go", "build", "-buildvcs=false", "-o", str(root / "bin"),
                    "./cmd/open-vlogs", "./cmd/ovagent", "./cmd/ovmigrate",
                    "./tests/multihost"],
                   cwd=HERE.parents[1], env=env, check=True)
    (root / "bin/multihost").rename(root / "bin/driver")
    with (work / "initrd").open("xb") as archive:
        subprocess.run(["cpio", "-o", "-H", "newc"], cwd=root, check=True,
                       input="".join(f"{p.relative_to(root)}\n" for p in root.rglob("*")).encode(),
                       stdout=archive)


class Lab:
    def __init__(self, sdk, work, logs):
        self.sdk, self.work, self.logs = sdk, work, logs
        self.epoch = int(time.time()) - 3600
        self.switch = selectors.DefaultSelector()
        self.guests = {}
        self.peers = {}
        self.cut_on_insert = False

    def record(self, *message):
        line = " ".join(map(str, message))
        with (self.logs / "timeline.txt").open("a") as f:
            print(f"{time.monotonic():.3f}", line, file=f)
        print(line, flush=True)

    def boot(self, node, phase, volume):
        if node not in (1, 2, 3) or node in self.guests:
            raise ValueError(node)
        name = f"{node}-{phase}"
        log = self.logs / f"{name}.log"
        port = self.work / name
        disk = self.work / f"{volume}.raw"
        if phase in ("new", "replacement"):
            with disk.open("xb") as f:
                f.truncate(128 << 20)
        elif not disk.is_file():
            raise FileNotFoundError(disk)
        addr = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        addr.bind(str(port))
        addr.setblocking(False)
        self.switch.register(addr, selectors.EVENT_READ, node)
        args = (f"console=hvc0 loglevel=3 panic=-1 reboot=t ipv6.disable=1 "
                f"node={node} phase={phase} epoch={self.epoch} volume={volume}")
        cmd = [self.sdk / "vfkit", "--cpus", "2", "--memory", "704",
               "--bootloader", f'linux,kernel={self.sdk}/kernel,initrd={self.work}/initrd,cmdline="{args}"',
               "--device", f"virtio-serial,logFilePath={log}", "--device", "virtio-rng",
               "--device", f"virtio-blk,path={disk}",
               "--device", f"virtio-net,unixSocketPath={port},mac=02:00:00:00:00:0{node}"]
        with (self.logs / f"{name}.vm").open("xb") as out:
            proc = subprocess.Popen(cmd, cwd=self.work, env=dict(os.environ, TMPDIR=str(self.work)),
                                    stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT)
            self.guests[node] = (proc, log, addr)
        self.record("Started", name, volume, proc.pid)

    def stop(self, node):
        proc, log, addr = self.guests[node]
        proc.kill()
        status = proc.wait(timeout=10)
        del self.guests[node]
        self.switch.unregister(addr)
        addr.close()
        self.peers.pop(node, None)
        self.record("Stopped", log.stem, status)
        if status != -signal.SIGKILL:
            raise RuntimeError(f"unexpected exit: {log}")

    def pump(self):
        # vfkit sends a registration datagram before the first Ethernet frame.
        for key, _ in self.switch.select(0.01):
            frame, peer = key.fileobj.recvfrom(65536)
            if frame == b"VFKT":
                if Path(peer).parent != self.work or key.data in self.peers:
                    raise ValueError(peer)
                self.peers[key.data] = peer
            elif self.peers.get(key.data) == peer and len(frame) >= 14:
                for node, remote in self.peers.items():
                    if node == key.data or not (frame[0] & 1 or frame[:6] == bytes([2, 0, 0, 0, 0, node])):
                        continue
                    # Withhold the first live POST after the drained prefix. The
                    # replica cannot commit this request and lose only its ACK.
                    if (self.cut_on_insert and key.data == 1 and node == 3
                            and b"POST /insert/jsonline " in frame):
                        self.record("Intercepted live relay POST to replica")
                        self.stop(3)
                        self.cut_on_insert = False
                        return
                    try:
                        self.guests[node][2].sendto(frame, remote)
                    except BlockingIOError:
                        pass  # A full datagram queue drops a frame.

    def wait(self, marker, timeout=60):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            self.pump()
            for node, (proc, log, _) in self.guests.items():
                data = log.read_text(errors="replace") if log.exists() else ""
                if proc.poll() is not None or "LAB_FAILED" in data:
                    raise RuntimeError(f"{log}\n{data[-1500:]}")
                if node == 1 and marker in data.splitlines():
                    self.record(marker)
                    return
        raise TimeoutError(marker)

    def run(self):
        self.boot(2, "new", "source")
        self.boot(3, "new", "replica")
        self.boot(1, "new", "relay")
        self.wait("ARM_REPLICA_CRASH")
        self.cut_on_insert = True
        self.wait("CUT_RELAY")
        if self.cut_on_insert:
            raise RuntimeError("no replica POST intercepted")
        self.stop(1)
        self.boot(1, "recover", "relay")
        self.wait("RESTORE_REPLICA")
        self.boot(3, "recover", "replica")
        self.wait("LAB_DONE")
        self.stop(1)
        self.stop(3)
        self.boot(3, "replacement", "spare")
        self.boot(1, "repair", "relay")
        self.wait("LAB_DONE")
        self.stop(1)
        self.stop(3)
        self.boot(3, "verify", "spare")
        self.boot(1, "verify", "relay")
        self.wait("LAB_DONE")
        for node in (1, 2, 3):
            self.stop(node)
        boots = set()
        for log in sorted(self.logs.glob("*.log")):
            data = log.read_text(errors="replace")
            boot, = re.findall(r"^BOOT .* ([0-9a-f-]{36})", data, re.M)
            if not re.search(r"^DISK \w+ /dev/vda /data ext4 rw", data, re.M):
                raise RuntimeError(f"missing ext4 mount: {log}")
            vm = log.with_suffix(".vm").read_text(errors="replace")
            if "nat: false" not in vm or "Using unix socket" not in vm:
                raise RuntimeError(f"unexpected network backend: {log}")
            boots.add(boot)
            print(data, flush=True)
        if len(boots) != 9:
            raise RuntimeError("expected nine independent Linux boots")
        self.record("Verified", len(boots), "distinct Linux boot IDs")


def terminate(signum, _frame):
    raise SystemExit(128 + signum)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    signal.signal(signal.SIGTERM, terminate)
    signal.signal(signal.SIGHUP, terminate)
    args.output.mkdir(exist_ok=True)
    if any(c in str(path.resolve()) for path in (args.output, args.sdk) for c in ',"\n'):
        parser.error("vfkit paths must not contain commas, quotes or newlines")
    if len(os.fsencode(args.output.resolve())) > 63:
        parser.error("use a short output path for Unix sockets (at most 63 bytes)")
    logs = Path(tempfile.mkdtemp(dir=args.output.resolve(), prefix="logs-"))
    print(logs, flush=True)
    with tempfile.TemporaryDirectory(dir=args.output.resolve(), prefix="vm-") as tmp:
        work = Path(tmp)
        image(args.sdk.resolve(), work)
        lab = Lab(args.sdk.resolve(), work, logs)
        try:
            lab.run()
        finally:
            for proc, _, addr in lab.guests.values():
                proc.kill()
                proc.wait(timeout=10)
                addr.close()
            lab.switch.close()
    lab.record("PASS")


if __name__ == "__main__":
    main()
