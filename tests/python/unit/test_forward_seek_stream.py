import io
import runpy
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import patch


def test_forward_reads_keep_bytes_across_short_reads():
    # The stream adapter only uses the Python standard library.
    path = Path(__file__).resolve().parents[3] / "python-formats/sas/format.py"
    modules = {
        "pandas": ModuleType("pandas"),
        "dataiku.customformat": SimpleNamespace(Formatter=object, FormatExtractor=object),
        "dataiku.base.utils": SimpleNamespace(TmpFolder=None),
    }
    with patch.dict(sys.modules, modules):
        stream_type = runpy.run_path(str(path))["ForwardSeekStream2"]

    class ShortStream(io.BytesIO):
        def readinto(self, buffer):
            return super().readinto(memoryview(buffer)[:3])

    stream = stream_type(ShortStream(b"0123456789"))
    assert stream.read(8) == b"01234567"
    assert stream.read(4) == b"89"
