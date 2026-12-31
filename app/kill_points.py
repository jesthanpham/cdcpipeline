"""Stops the consumer at an exact spot so a test can kill it there. Off unless KILL_AT is set.

The consumer prints a line and freezes. The test sees the line and sends a real
kill -9 from outside, so nothing in this process gets a chance to clean up.
"""
import os
import time

from pyiceberg.io.pyarrow import PyArrowFileIO

POINTS = ("mid_write", "after_commit", "schema_change", "schema_after_commit")

KILL_AT = os.environ.get("KILL_AT", "")
countdown = int(os.environ.get("KILL_ON_NTH") or "1")
if KILL_AT and KILL_AT not in POINTS:
    raise SystemExit(f"KILL_AT must be one of {POINTS}")


def reached(point: str, detail: str = "") -> None:
    global countdown
    if point != KILL_AT:
        return
    countdown -= 1
    if countdown == 0:
        print(f"KILL POINT {point} {detail}", flush=True)
        while True:
            time.sleep(60)


class _HalfWritten:
    """A data file being written. Freezes after a few columns are on disk, with the rest missing."""

    FREEZE_AT_WRITE = 10

    def __init__(self, stream, path):
        self._stream, self._path, self._writes = stream, path, 0

    def write(self, data):
        n = self._stream.write(data)
        self._writes += 1
        if self._writes == self.FREEZE_AT_WRITE:
            self._stream.flush()
            reached("mid_write", self._path)
        return n

    def __getattr__(self, name):
        return getattr(self._stream, name)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self._stream.close()


class _Output:
    def __init__(self, inner):
        self._inner = inner

    def create(self, overwrite=False):
        return _HalfWritten(self._inner.create(overwrite), self._inner.location)

    def __len__(self):
        return len(self._inner)

    def __getattr__(self, name):
        return getattr(self._inner, name)


class KillableFileIO(PyArrowFileIO):
    """Only used when KILL_AT=mid_write."""

    def new_output(self, location):
        output = super().new_output(location)
        return _Output(output) if location.endswith(".parquet") else output


def catalog_options() -> dict[str, str]:
    return {"py-io-impl": "kill_points.KillableFileIO"} if KILL_AT == "mid_write" else {}
