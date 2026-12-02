"""Exercise the Pandas reader without requiring a running DSS instance."""
import importlib.util
import io
import json
import struct
import sys
import tempfile
from collections import OrderedDict
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[3]
RESOURCES = ROOT / "tests/python/resources"


@pytest.fixture
def formatter_module(monkeypatch):
    customformat = ModuleType("dataiku.customformat")

    class Formatter:
        def __init__(self, config, plugin_config):
            self.config = config
            self.plugin_config = plugin_config

    class FormatExtractor:
        def __init__(self, stream):
            self.stream = stream

    customformat.Formatter = Formatter
    customformat.FormatExtractor = FormatExtractor
    utils = ModuleType("dataiku.base.utils")
    utils.TmpFolder = lambda dirname: tempfile.TemporaryDirectory()
    for name, module in {
        "dataiku": ModuleType("dataiku"),
        "dataiku.customformat": customformat,
        "dataiku.base": ModuleType("dataiku.base"),
        "dataiku.base.utils": utils,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)
    spec = importlib.util.spec_from_file_location("sas_pandas_format", ROOT / "python-formats/sas/format.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def extract(module, filename, config, schema=None):
    with (RESOURCES / filename).open("rb") as stream:
        extractor = module.SASFormatter(config, {}).get_format_extractor(stream, schema)
        detected_schema = extractor.read_schema()
        rows = list(iter(extractor.read_row, None))
        extractor.iterator.close()
    return detected_schema, rows


@pytest.mark.parametrize("filename", ["cars.sas7bdat", "airline.sas7bdat", "datetime.sas7bdat", "highdate.sas7bdat"])
@pytest.mark.parametrize("option", [{}, {"use_original_schema": False}])
@pytest.mark.parametrize("schema", [None, {"columns": [{"name": "MPG", "type": "string"}]}])
def test_existing_sas7bdat_behavior(formatter_module, filename, option, schema):
    detected, rows = extract(formatter_module, filename, dict(option, chunksize=2), schema)
    # Pandas stores ctype as bytes: the existing implementation reports strings.
    frame = pd.read_sas(RESOURCES / filename, encoding="latin_1")
    assert detected == [{"name": name, "type": "STRING"} for name in frame.columns]
    assert rows == frame.to_dict("records")
    assert isinstance(rows[0], OrderedDict) == (schema is None)


@pytest.mark.parametrize("filename,count", [("cars.sas7bdat", 392), ("airline.sas7bdat", 32)])
@pytest.mark.parametrize("dump", [False, True])
@pytest.mark.parametrize("schema", [None, {"columns": [{"name": "MPG", "type": "double"}]}])
def test_original_numeric_schema(formatter_module, filename, count, dump, schema):
    detected, rows = extract(formatter_module, filename, {
        "use_original_schema": True, "chunksize": 2, "dump_to_file": dump,
    }, schema)
    frame = pd.read_sas(RESOURCES / filename, encoding="latin_1")
    assert detected == [{"name": name, "type": "DOUBLE"} for name in frame.columns]
    assert len(rows) == count
    assert rows == frame.to_dict("records")
    json.dumps(rows, allow_nan=False)


@pytest.mark.parametrize("filename", ["datetime.sas7bdat", "highdate.sas7bdat"])
@pytest.mark.parametrize("dump", [False, True])
@pytest.mark.parametrize("schema", [None, {"columns": [{"name": "Date1", "type": "date"}]}])
def test_original_dates(formatter_module, filename, dump, schema):
    detected, rows = extract(formatter_module, filename, {
        "use_original_schema": True, "chunksize": 1, "dump_to_file": dump,
    }, schema)
    frame = pd.read_sas(RESOURCES / filename, encoding="latin_1")
    expected_types = (["DOUBLE", "DATEONLY"] if filename == "highdate.sas7bdat"
                      else ["DATEONLY", "DATEONLY", "DATETIMENOTZ", "DATETIMENOTZ", "DATEONLY"])
    assert [column["type"] for column in detected] == expected_types
    expected = []
    for row in frame.to_dict("records"):
        expected.append({
            name: (value.date().isoformat() if column_type == "DATEONLY" else value.isoformat(sep=' '))
            if isinstance(value, datetime) else value
            for (name, value), column_type in zip(row.items(), expected_types)
        })
    assert rows == expected
    if filename == "highdate.sas7bdat":
        assert rows[0]["highDate_date"].startswith("9999-")
    json.dumps(rows, allow_nan=False)


@pytest.mark.parametrize("dump", [False, True])
@pytest.mark.parametrize("schema", [None, {"columns": [{"name": "NUMBER", "type": "double"}]}])
def test_original_xport_schema_and_values(formatter_module, dump, schema):
    detected, rows = extract(formatter_module, "mixed.xpt", {
        "sas_format": "xport", "use_original_schema": True, "chunksize": 1, "dump_to_file": dump,
    }, schema)
    assert detected == [
        {"name": "NUMBER", "type": "DOUBLE"},
        {"name": "TEXT", "type": "STRING"},
        {"name": "DATE", "type": "DATEONLY"},
        {"name": "DATETIME", "type": "DATETIMENOTZ"},
    ]
    assert rows == [
        {"NUMBER": 1.5, "TEXT": "caf\u00e9", "DATE": "1960-01-01", "DATETIME": "1960-01-01 00:00:00"},
        {"NUMBER": -2.0, "TEXT": "second", "DATE": "2020-01-01", "DATETIME": "1960-01-01 00:00:01.500000"},
        {"NUMBER": None, "TEXT": "missing", "DATE": None, "DATETIME": None},
    ]
    json.dumps(rows, allow_nan=False)


@pytest.mark.parametrize("dump", [False, True])
@pytest.mark.parametrize("schema", [None, {"columns": [{"name": "DATE", "type": "date"}]}])
@pytest.mark.parametrize("sas_format", ["sas7bdat", "xport"])
def test_original_out_of_range_dates(formatter_module, tmp_path, dump, schema, sas_format):
    # Simulate a datetime value accidentally stored with a date (days) format.
    if sas_format == "sas7bdat":
        filename = "highdate.sas7bdat"
        original = struct.pack("<d", 2936547.0)
        invalid = struct.pack("<d", 2026117800.0)
        date_column = "highDate_date"
    else:
        filename = "mixed.xpt"
        # XPORT stores numbers as IBM hexadecimal floats: 21915 -> 2026117800.
        original = bytes.fromhex("44559b0000000000")
        invalid = bytes.fromhex("4878c41aa8000000")
        date_column = "DATE"

    contents = (RESOURCES / filename).read_bytes()
    assert original in contents
    path = tmp_path / filename
    path.write_bytes(contents.replace(original, invalid))

    detected, rows = extract(formatter_module, path, {
        "sas_format": sas_format, "use_original_schema": True,
        "chunksize": 1, "dump_to_file": dump,
    }, schema)
    assert {"name": date_column, "type": "DATEONLY"} in detected
    assert rows[0 if sas_format == "sas7bdat" else 1][date_column] is None
    if sas_format == "xport":
        assert len(rows) == 3
        assert rows[0]["DATE"] == "1960-01-01"
        assert rows[1]["DATETIME"] == "1960-01-01 00:00:01.500000"
        assert rows[2]["TEXT"] == "missing"
    else:
        assert rows[0]["highDate_num"] == 2026117800.0
    json.dumps(rows, allow_nan=False)


@pytest.mark.parametrize("option", [{}, {"use_original_schema": False}])
@pytest.mark.parametrize("dump", [False, True])
def test_existing_xport_behavior(formatter_module, option, dump):
    detected, rows = extract(formatter_module, "mixed.xpt", dict(option, sas_format="xport", chunksize=1, dump_to_file=dump))
    assert detected == [{"name": name, "type": "STRING"} for name in ["NUMBER", "TEXT", "DATE", "DATETIME"]]
    frame = pd.read_sas(RESOURCES / "mixed.xpt", format="xport", encoding="latin_1")
    pd.testing.assert_frame_equal(pd.DataFrame(rows), frame)


@pytest.mark.parametrize("sas_format,numeric", [("sas7bdat", "d"), ("sas7bdat", b"d"), ("xport", 1), ("xport", "numeric")])
@pytest.mark.parametrize("empty", [False, True])
def test_schema_comes_from_metadata_not_sample(formatter_module, monkeypatch, sas_format, numeric, empty):
    frame = pd.DataFrame({"num": [float("nan")], "text": [None], "date": [pd.NaT], "datetime": [pd.NaT]})
    if sas_format == "sas7bdat":
        columns = [
            SimpleNamespace(name=b"num", ctype=numeric, format=""),
            SimpleNamespace(name="text", ctype=b"s", format="DATE"),
            SimpleNamespace(name="date", ctype=numeric, format=b"DATE"),
            SimpleNamespace(name="datetime", ctype=numeric, format=b"DATETIME"),
        ]
        fields = []
    else:
        columns = list(frame.columns)
        fields = [
            {"name": b"num", "ntype": numeric},
            {"name": "text", "ntype": "char", "nform": "DATE"},
            SimpleNamespace(name="date", ntype=numeric, nform=b"DATE"),
            SimpleNamespace(name="datetime", ntype=numeric, nform=b"DATETIME"),
        ]

    class Reader:
        def __init__(self):
            self.columns = columns
            self.fields = fields
            self.chunks = iter([] if empty else [frame])

        def __next__(self):
            return next(self.chunks)

    monkeypatch.setattr(formatter_module.pd, "read_sas", lambda *args, **kwargs: Reader())
    extractor = formatter_module.SASFormatExtractor(io.BytesIO(), None, {
        "sas_format": sas_format, "use_original_schema": True,
    })
    assert extractor.read_schema() == [
        {"name": "num", "type": "DOUBLE"},
        {"name": "text", "type": "STRING"},
        {"name": "date", "type": "DATEONLY"},
        {"name": "datetime", "type": "DATETIMENOTZ"},
    ]
    assert list(iter(extractor.read_row, None)) == ([] if empty else [{"num": None, "text": None, "date": None, "datetime": None}])


def test_option_is_disabled_by_default():
    descriptor = json.loads((ROOT / "python-formats/sas/format.json").read_text())
    option = next(param for param in descriptor["params"] if param["name"] == "use_original_schema")
    assert option["type"] == "BOOLEAN"
    assert option["defaultValue"] is False


@pytest.mark.parametrize("filename,sas_format", [
    ("cars.sas7bdat", "sas7bdat"), ("airline.sas7bdat", "sas7bdat"),
    ("mixed.xpt", "xport"), ("datetime.sas7bdat", "sas7bdat"),
    ("highdate.sas7bdat", "sas7bdat"),
])
@pytest.mark.parametrize("dump", [False, True])
@pytest.mark.parametrize("schema", [None, {"columns": []}])
def test_integer_detection_real_files(formatter_module, filename, sas_format, dump, schema):
    config = {"sas_format": sas_format, "chunksize": 1, "dump_to_file": dump}
    original, original_rows = extract(formatter_module, filename, dict(config, use_original_schema=True), schema)
    detected, rows = extract(formatter_module, filename, dict(config, detect_integers=True), schema)
    expected_types = {
        "cars.sas7bdat": ["DOUBLE", "INT", "DOUBLE", "INT"],
        "airline.sas7bdat": ["INT", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE"],
        "mixed.xpt": ["DOUBLE", "STRING", "DATEONLY", "DATETIMENOTZ"],
        "datetime.sas7bdat": ["DATEONLY", "DATEONLY", "DATETIMENOTZ", "DATETIMENOTZ", "DATEONLY"],
        "highdate.sas7bdat": ["INT", "DATEONLY"],
    }[filename]
    assert [c["type"] for c in detected] == expected_types
    assert [c["name"] for c in detected] == [c["name"] for c in original]
    assert rows == original_rows
    for column in detected:
        if column["type"] in ("INT", "BIGINT"):
            assert all(type(row[column["name"]]) is int for row in rows if row[column["name"]] is not None)
    json.dumps(rows, allow_nan=False)


@pytest.mark.parametrize("sas_format", ["sas7bdat", "xport"])
@pytest.mark.parametrize("values,expected", [
    ([None, None], "DOUBLE"),
    ([None, 0.0, 1.0, None], "BOOLEAN"),
    ([0.0, 0.0], "BOOLEAN"),
    ([1.0, None, 1.0], "BOOLEAN"),
    ([0.0, None, 1.0, 2.0], "INT"),
    ([2.0, 1.0, 0.0], "INT"),
    ([1.0, -1.0, 0.0], "INT"),
    ([None, 0.0, -1.0, 42.0], "INT"),
    ([float(-(2**31)), float(2**31 - 1)], "INT"),
    ([1.0, float(2**31)], "BIGINT"),
    ([float(-(2**31) - 1), 1.0], "BIGINT"),
    ([float(-(2**63)), float(2**63 - 1024)], "BIGINT"),
    ([1.0, float(2**63)], "DOUBLE"),
    ([float(-(2**63) - 2048)], "DOUBLE"),
    ([1.0, None, 2.5], "DOUBLE"),
    ([1.0, 1.0000000000000002], "DOUBLE"),
    ([1.0, float("inf")], "DOUBLE"),
    ([float("-inf"), 1.0], "DOUBLE"),
    ([], "DOUBLE"),
])
def test_integer_detection_all_chunks_and_bounds(formatter_module, monkeypatch, sas_format, values, expected):
    readers = []

    class Reader:
        columns = [SimpleNamespace(name="num", ctype=b"d", format="")]
        fields = [{"name": b"num", "ntype": 1}]

        def __init__(self):
            self.chunks = iter(pd.DataFrame({"num": [value]}, dtype=float) for value in values)
            self.closed = False

        def __iter__(self):
            return self

        def __next__(self):
            return next(self.chunks)

        def close(self):
            self.closed = True

    def read_sas(*args, **kwargs):
        reader = Reader()
        readers.append(reader)
        return reader

    monkeypatch.setattr(formatter_module.pd, "read_sas", read_sas)
    extractor = formatter_module.SASFormatExtractor(io.BytesIO(b"source"), None, {
        "sas_format": sas_format, "detect_integers": True,
    })
    assert extractor.read_schema() == [{"name": "num", "type": expected}]
    rows = list(iter(extractor.read_row, None))
    assert len(rows) == len(values)
    for row, value in zip(rows, values):
        assert row["num"] == value
        if value is not None:
            if expected == 'BOOLEAN':
                assert type(row["num"]) is bool
                assert row["num"] is bool(value)
            elif expected in ("INT", "BIGINT"):
                assert type(row["num"]) is int
            else:
                assert isinstance(row["num"], float)
    assert len(readers) == 2
    assert all(reader.closed for reader in readers)
    assert extractor._integer_source.closed


@pytest.mark.parametrize("detect", [None, False, True])
@pytest.mark.parametrize("original", [False, True])
@pytest.mark.parametrize("dump", [False, True])
@pytest.mark.parametrize("filename,sas_format", [("airline.sas7bdat", "sas7bdat"), ("mixed.xpt", "xport")])
def test_second_read_only_when_enabled(formatter_module, monkeypatch, detect, original, dump, filename, sas_format):
    read_sas = formatter_module.pd.read_sas
    calls = []
    temporary_file = formatter_module.tempfile.TemporaryFile
    copies = []

    def tracked_read(*args, **kwargs):
        calls.append(args[0])
        return read_sas(*args, **kwargs)

    def tracked_copy(*args, **kwargs):
        result = temporary_file(*args, **kwargs)
        copies.append(result)
        return result

    monkeypatch.setattr(formatter_module.pd, "read_sas", tracked_read)
    monkeypatch.setattr(formatter_module.tempfile, "TemporaryFile", tracked_copy)
    config = {"sas_format": sas_format, "use_original_schema": original, "dump_to_file": dump, "chunksize": 2}
    if detect is not None:
        config["detect_integers"] = detect
    extract(formatter_module, filename, config)
    assert len(calls) == (2 if detect else 1)
    assert len(copies) == (1 if detect else 0)
    assert all(copy.closed for copy in copies)


def test_full_schema_macro_proposes_then_applies_without_scanning_on_read(formatter_module, monkeypatch):
    source = RESOURCES / "airline.sas7bdat"
    raw = {
        "type": "FilesInFolder",
        "params": {"folderSmartId": "folder"},
        "formatType": "format_sas-format_sas",
        "formatParams": {"config": {"chunksize": 2, "detect_integers": True}},
        "schema": {"columns": []},
    }
    state = {"settings": raw, "opens": 0}

    def get_settings():
        snapshot = deepcopy(state["settings"])
        return SimpleNamespace(get_raw=lambda: snapshot, save=lambda: state.update(settings=snapshot))

    def open_file(path):
        assert path == "/airline.sas7bdat"
        state["opens"] += 1
        return source.open("rb")

    project = SimpleNamespace(get_dataset=lambda name: SimpleNamespace(get_settings=get_settings))
    dataiku = sys.modules["dataiku"]
    dataiku.api_client = lambda: SimpleNamespace(get_project=lambda key: project)
    dataiku.Dataset = lambda name, project_key: SimpleNamespace(
        get_files_info=lambda: {"globalPaths": [{"path": "/airline.sas7bdat"}]},
    )
    dataiku.Folder = lambda name, project_key: SimpleNamespace(get_download_stream=open_file)
    runnables = ModuleType("dataiku.runnables")
    runnables.Runnable = object
    monkeypatch.setitem(sys.modules, "dataiku.runnables", runnables)
    spec = importlib.util.spec_from_file_location(
        "infer_sas_schema", ROOT / "python-runnables/infer-sas-schema/runnable.py",
    )
    macro = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(macro)

    result = macro.InferSasSchema("SAS", {"dataset": "airline"}, {}).run(None)
    assert "Proposed schema." in result and "Scanned 32 rows" in result
    assert state["settings"] is raw

    result = macro.InferSasSchema("SAS", {"dataset": "airline", "apply_schema": True}, {}).run(None)
    assert "Schema applied." in result
    assert state["opens"] == 2
    saved = state["settings"]
    schema = saved["schema"]
    assert schema["userModified"] is True
    assert [column["type"] for column in schema["columns"]] == ["int"] + ["double"] * 5
    config = saved["formatParams"]["config"]
    assert config == {"chunksize": 2, "detect_integers": False, "use_original_schema": True}
    with source.open("rb") as stream:
        reader = formatter_module.SASFormatExtractor(stream, schema, config)
        first_row = reader.read_row()
        assert type(first_row[schema["columns"][0]["name"]]) is int
        assert reader._integer_source is None
        reader.iterator.close()


def test_integer_detection_cleans_up_on_error(formatter_module, monkeypatch):
    sources = []

    def read_sas(source, **kwargs):
        sources.append(source)
        raise ValueError("Invalid SAS file")

    monkeypatch.setattr(formatter_module.pd, "read_sas", read_sas)
    with pytest.raises(ValueError, match="Invalid SAS file"):
        formatter_module.SASFormatExtractor(io.BytesIO(b"invalid"), None, {"detect_integers": True})
    assert sources[0].closed


def test_integer_option_is_disabled_by_default():
    descriptor = json.loads((ROOT / "python-formats/sas/format.json").read_text())
    option = next(param for param in descriptor["params"] if param["name"] == "detect_integers")
    assert option["type"] == "BOOLEAN"
    assert option["defaultValue"] is False


@pytest.mark.parametrize("dump", [False, True])
@pytest.mark.parametrize("schema", [None, {"columns": []}])
def test_boolean_xport_values(formatter_module, tmp_path, dump, schema):
    contents = (RESOURCES / "mixed.xpt").read_bytes()
    # Replace NUMBER values 1.5 and -2 with IBM float 1, preserving DATETIME.
    for original, replacement in [
        ("4118000000000000", "4110000000000000"),
        ("c120000000000000", "4110000000000000"),
    ]:
        assert bytes.fromhex(original) in contents
        contents = contents.replace(bytes.fromhex(original), bytes.fromhex(replacement), 1)
    path = tmp_path / "booleans.xpt"
    path.write_bytes(contents)
    detected, rows = extract(formatter_module, path, {
        "sas_format": "xport", "detect_integers": True, "chunksize": 1, "dump_to_file": dump,
    }, schema)
    assert detected == [
        {"name": "NUMBER", "type": "BOOLEAN"},
        {"name": "TEXT", "type": "STRING"},
        {"name": "DATE", "type": "DATEONLY"},
        {"name": "DATETIME", "type": "DATETIMENOTZ"},
    ]
    assert rows[0]["NUMBER"] is True
    assert rows[1]["NUMBER"] is True
    assert rows[2]["NUMBER"] is None
    assert rows[0]["TEXT"] == "caf\u00e9"
    assert rows[1]["DATE"] == "2020-01-01"
    assert rows[1]["DATETIME"] == "1960-01-01 00:00:01.500000"
    json.dumps(rows, allow_nan=False)
