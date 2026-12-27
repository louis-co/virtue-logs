"""Exercise both CLIs through a controlling terminal with the Python stdlib."""

import fcntl
import os
import pty
import select
import signal
import struct
import sys
import termios
import time

pid, fd = pty.fork()
if pid == 0:
    os.execv(sys.argv[1], sys.argv[1:])

pending = bytearray()


def expect(marker):
    deadline = time.monotonic() + 5
    while marker not in pending:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([fd], [], [], remaining)[0]:
            raise AssertionError(f"waiting for {marker!r}, got {pending[-1500:]!r}")
        chunk = os.read(fd, 4096)
        if not chunk:
            raise EOFError(f"waiting for {marker!r}")
        pending.extend(chunk)
        # The released readline implementation requests a cursor position.
        if b"\x1b[6n" in pending:
            pending[:] = pending.replace(b"\x1b[6n", b"")
            os.write(fd, b"\x1b[1;1R")
    del pending[: pending.index(marker) + len(marker)]


def submit(command, result):
    os.write(fd, command + b"\r")
    expect(result)
    expect(b";> ")


try:
    fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", 40, 120, 0, 0))
    expect(b";> ")
    scenario = os.environ.get("OPEN_VLOGS_TEST_HISTORY")
    if scenario == "seed":
        submit(b"\\s", b"singleline")
        submit(b'app:="mail" | fields _msg\r', b"queued")
        submit(b"level:=error\r  | fields _msg;", b"payment failed")
        submit(b"* | stats count() as events;", b'{"events":"3"}')
    elif scenario == "recall":
        os.write(fd, b"\x1b[A")
        expect(b"stats count() as events;")
        os.write(fd, b"\x03")
        expect(b"^C")
        expect(b";> ")
        submit(b"level\x12", b"payment failed")
        submit(b"mail\x12", b"queued")
    elif scenario == "restart":
        submit(b"\x1b[A", b"queued")
        os.write(fd, b"\\clear_history\r")
        expect(b";> ")
    else:
        submit(b"?", b"\\tail")
        submit(b"\\h", b"\\logfmt")
        submit(b"\\wrap_long_lines", b"enabled")
        submit(b"\\enable_colors", b"enabled")
        submit(b"\\disable_colors", b"disabled")
        submit(b"\\s", b"singleline")
        submit(b"* | missing_pipe;", b"cannot parse")
        submit(b"* | stats count() as events;", b'{"events":"3"}')
        submit(b"\x1b[A", b'{"events":"3"}')
        submit(b"\\c", b"compact")
        os.write(fd, b"\\tail level:=error | fields _time,_msg;\r")
        expect(b"\tpayment failed")
        os.write(fd, b"\x03")
        expect(b";> ")
        submit(b"level:=error | fields _msg;", b"payment failed")
    os.write(fd, b"q\r")
    _, status = os.waitpid(pid, 0)
    pid = None
    if status != 0:
        raise AssertionError(f"CLI wait status {status}")
finally:
    if pid is not None:
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
    os.close(fd)
