"""Exercise the Pandas reader without requiring a running DSS instance."""
import importlib.util
import io
import json
import struct
import sys
import tempfile
from collections import OrderedDict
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
@pytest.mark.parametrize("option", [{}, {"use_original_schema_and_infer_numeric": False}])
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
@pytest.mark.parametrize("schema", [{"columns": []}, {"columns": [{"name": "MPG", "type": "double"}]}])
def test_original_numeric_schema(formatter_module, filename, count, dump, schema):
    detected, rows = extract(formatter_module, filename, {
        "use_original_schema_and_infer_numeric": True, "chunksize": 2, "dump_to_file": dump,
    }, schema)
    frame = pd.read_sas(RESOURCES / filename, encoding="latin_1")
    assert detected == [{"name": name, "type": "DOUBLE"} for name in frame.columns]
    assert len(rows) == count
    assert rows == frame.to_dict("records")
    json.dumps(rows, allow_nan=False)


@pytest.mark.parametrize("filename", ["datetime.sas7bdat", "highdate.sas7bdat"])
@pytest.mark.parametrize("dump", [False, True])
@pytest.mark.parametrize("schema", [None, {"columns": [{"name": "Date1", "type": "dateonly"}]}])
def test_original_dates(formatter_module, filename, dump, schema):
    detected, rows = extract(formatter_module, filename, {
        "use_original_schema_and_infer_numeric": True, "chunksize": 1, "dump_to_file": dump,
    }, schema)
    frame = pd.read_sas(RESOURCES / filename, encoding="latin_1")
    expected_types = (["BIGINT" if schema is None else "DOUBLE", "DATEONLY"] if filename == "highdate.sas7bdat"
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
        "sas_format": "xport", "use_original_schema_and_infer_numeric": True,
        "chunksize": 1, "dump_to_file": dump,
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


@pytest.mark.parametrize("filename,sas_format,date_col,datetime_col,row_index,date,clock", [
    ("mixed.xpt", "xport", "DATE", "DATETIME", 1, "2020-01-01", "1960-01-01T00:00:01.500000"),
    ("datetime.sas7bdat", "sas7bdat", "Date1", "DateTimeHi", 2, "2016-02-29", "2016-02-29T23:59:59.123000"),
])
@pytest.mark.parametrize("date_target,datetime_target", [
    ("datetimenotz", "dateonly"), ("date", "datetimetz"),
])
def test_saved_temporal_schema(formatter_module, filename, sas_format, date_col, datetime_col,
                               row_index, date, clock, date_target, datetime_target):
    schema = {"columns": [{"name": date_col, "type": date_target},
                          {"name": datetime_col, "type": datetime_target}]}
    detected, rows = extract(formatter_module, filename, {
        "sas_format": sas_format, "use_original_schema_and_infer_numeric": True, "chunksize": 1,
    }, schema)
    assert {"name": date_col, "type": date_target.upper()} in detected
    assert {"name": datetime_col, "type": datetime_target.upper()} in detected
    assert rows[row_index][date_col] == date + (" 00:00:00" if date_target == "datetimenotz" else "T00:00:00Z")
    assert rows[row_index][datetime_col] == (clock[:10] if datetime_target == "dateonly" else clock + "Z")
    if sas_format == "xport":
        assert rows[-1][date_col] is None
        assert rows[-1][datetime_col] is None


def test_xport_ascii_formats_with_cp037_values(formatter_module, tmp_path):
    contents = (RESOURCES / "mixed.xpt").read_bytes()
    for text in ("café", "second", "missing"):
        contents = contents.replace(text.encode("latin_1"), text.encode("cp037"), 1)
    path = tmp_path / "cp037.xpt"
    path.write_bytes(contents)

    detected, rows = extract(formatter_module, path, {
        "sas_format": "xport", "encoding": "cp037", "use_original_schema_and_infer_numeric": True,
    })

    assert {"name": "DATE", "type": "DATEONLY"} in detected
    assert {"name": "DATETIME", "type": "DATETIMENOTZ"} in detected
    assert rows[0]["TEXT"] == "café"
    assert rows[1]["DATE"] == "2020-01-01"
    assert rows[1]["DATETIME"] == "1960-01-01 00:00:01.500000"


@pytest.mark.parametrize("dump", [False, True])
@pytest.mark.parametrize("date_type,expected_type", [("double", float), ("int", int)])
def test_xport_temporal_formats_respect_saved_non_temporal_types(formatter_module, dump, date_type, expected_type):
    schema = {"columns": [
        {"name": "DATE", "type": date_type},
        {"name": "DATETIME", "type": "string"},
    ]}
    _, rows = extract(formatter_module, "mixed.xpt", {
        "sas_format": "xport", "use_original_schema_and_infer_numeric": True,
        "chunksize": 1, "dump_to_file": dump,
    }, schema)

    assert rows[1]["DATE"] == 21915
    assert type(rows[1]["DATE"]) is expected_type
    # DSS writes the raw number as text for the STRING column.
    assert rows[1]["DATETIME"] == 1.5
    assert rows[2]["DATE"] is None
    assert rows[2]["DATETIME"] is None


@pytest.mark.parametrize("dump", [False, True])
@pytest.mark.parametrize("with_schema", [False, True])
def test_xport_uses_pandas_column_names_with_latin1_values(formatter_module, tmp_path, dump, with_schema):
    contents = (RESOURCES / "mixed.xpt").read_bytes()
    # XPORT field names are eight bytes wide. The text values remain Latin-1.
    for original, replacement in [(b"NUMBER  ", "ÉNUM"), (b"DATE    ", "ÉDATE")]:
        assert original in contents
        contents = contents.replace(original, replacement.encode("utf-8").ljust(8), 1)
    # Make the first NUMBER value integral so conversion to int is observable.
    contents = contents.replace(bytes.fromhex("4118000000000000"), bytes.fromhex("4120000000000000"), 1)
    path = tmp_path / "accented-columns.xpt"
    path.write_bytes(contents)

    schema = {"columns": [{"name": "ÉNUM", "type": "int"}]} if with_schema else None
    detected, rows = extract(formatter_module, path, {
        "sas_format": "xport", "encoding": "latin_1",
        "use_original_schema_and_infer_numeric": True, "chunksize": 1, "dump_to_file": dump,
    }, schema)

    assert detected == [
        {"name": "ÉNUM", "type": "INT" if with_schema else "BIGINT"},
        {"name": "TEXT", "type": "STRING"},
        {"name": "ÉDATE", "type": "DATEONLY"},
        {"name": "DATETIME", "type": "DATETIMENOTZ"},
    ]
    assert [row["ÉNUM"] for row in rows] == [2, -2, None]
    assert type(rows[0]["ÉNUM"]) is int
    assert rows[0]["TEXT"] == "café"
    assert [row["ÉDATE"] for row in rows] == ["1960-01-01", "2020-01-01", None]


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
        "sas_format": sas_format, "use_original_schema_and_infer_numeric": True,
        "chunksize": 1, "dump_to_file": dump,
    }, schema)
    saved_date = sas_format == "xport" and schema is not None
    assert {"name": date_column, "type": "DATE" if saved_date else "DATEONLY"} in detected
    assert rows[0 if sas_format == "sas7bdat" else 1][date_column] is None
    if sas_format == "xport":
        assert len(rows) == 3
        assert rows[0]["DATE"] == ("1960-01-01T00:00:00Z" if saved_date else "1960-01-01")
        assert rows[1]["DATETIME"] == "1960-01-01 00:00:01.500000"
        assert rows[2]["TEXT"] == "missing"
    else:
        assert rows[0]["highDate_num"] == 2026117800.0
    json.dumps(rows, allow_nan=False)


@pytest.mark.parametrize("option", [{}, {"use_original_schema_and_infer_numeric": False}])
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
        "sas_format": sas_format, "use_original_schema_and_infer_numeric": True,
    })
    assert extractor.read_schema() == [
        {"name": "num", "type": "DOUBLE"},
        {"name": "text", "type": "STRING"},
        {"name": "date", "type": "DATEONLY"},
        {"name": "datetime", "type": "DATETIMENOTZ"},
    ]
    assert list(iter(extractor.read_row, None)) == ([] if empty else [{"num": None, "text": None, "date": None, "datetime": None}])


@pytest.mark.parametrize("filename,sas_format", [
    ("cars.sas7bdat", "sas7bdat"), ("airline.sas7bdat", "sas7bdat"),
    ("mixed.xpt", "xport"), ("datetime.sas7bdat", "sas7bdat"),
    ("highdate.sas7bdat", "sas7bdat"),
])
@pytest.mark.parametrize("dump", [False, True])
def test_integer_detection_real_files(formatter_module, filename, sas_format, dump):
    config = {"sas_format": sas_format, "chunksize": 500, "dump_to_file": dump}
    config["use_original_schema_and_infer_numeric"] = True
    original, original_rows = extract(formatter_module, filename, config, {"columns": []})
    detected, rows = extract(formatter_module, filename, config)
    expected_types = {
        "cars.sas7bdat": ["DOUBLE", "BIGINT", "DOUBLE", "BIGINT"],
        "airline.sas7bdat": ["BIGINT", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE"],
        "mixed.xpt": ["DOUBLE", "STRING", "DATEONLY", "DATETIMENOTZ"],
        "datetime.sas7bdat": ["DATEONLY", "DATEONLY", "DATETIMENOTZ", "DATETIMENOTZ", "DATEONLY"],
        "highdate.sas7bdat": ["BIGINT", "DATEONLY"],
    }[filename]
    assert [c["type"] for c in detected] == expected_types
    assert [c["name"] for c in detected] == [c["name"] for c in original]
    assert rows == original_rows
    for column in detected:
        if column["type"] == "BIGINT":
            assert all(type(row[column["name"]]) is int for row in rows if row[column["name"]] is not None)
    json.dumps(rows, allow_nan=False)


@pytest.mark.parametrize("sas_format", ["sas7bdat", "xport"])
@pytest.mark.parametrize("values,expected", [
    ([None, None], "DOUBLE"),
    ([None, 0.0, 1.0, None], "BOOLEAN"),
    ([0.0, 0.0], "BOOLEAN"),
    ([1.0, None, 1.0], "BOOLEAN"),
    ([0.0, None, 1.0, 2.0], "BIGINT"),
    ([2.0, 1.0, 0.0], "BIGINT"),
    ([1.0, -1.0, 0.0], "BIGINT"),
    ([None, 0.0, -1.0, 42.0], "BIGINT"),
    ([float(-(2**31)), float(2**31 - 1)], "BIGINT"),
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
def test_integer_detection_first_chunk_bounds(formatter_module, monkeypatch, sas_format, values, expected):
    readers = []

    class Reader:
        columns = ["num"] if sas_format == "xport" else [SimpleNamespace(name="num", ctype=b"d", format="")]
        fields = [{"name": b"num", "ntype": 1}]

        def __init__(self):
            self.chunks = iter([pd.DataFrame({"num": values}, dtype=float)] if values else [])

        def __iter__(self):
            return self

        def __next__(self):
            return next(self.chunks)

    def read_sas(*args, **kwargs):
        reader = Reader()
        readers.append(reader)
        return reader

    monkeypatch.setattr(formatter_module.pd, "read_sas", read_sas)
    extractor = formatter_module.SASFormatExtractor(io.BytesIO(b"source"), None, {
        "sas_format": sas_format, "use_original_schema_and_infer_numeric": True,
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
            elif expected == "BIGINT":
                assert type(row["num"]) is int
            else:
                assert isinstance(row["num"], float)
    assert len(readers) == 1


@pytest.mark.parametrize("infer_schema", [False, True])
@pytest.mark.parametrize("dump", [False, True])
@pytest.mark.parametrize("filename,sas_format", [("airline.sas7bdat", "sas7bdat"), ("mixed.xpt", "xport")])
def test_single_pandas_reader(formatter_module, monkeypatch, infer_schema, dump, filename, sas_format):
    read_sas = formatter_module.pd.read_sas
    calls = []

    def tracked_read(*args, **kwargs):
        calls.append(args[0])
        return read_sas(*args, **kwargs)

    monkeypatch.setattr(formatter_module.pd, "read_sas", tracked_read)
    config = {
        "sas_format": sas_format, "use_original_schema_and_infer_numeric": infer_schema,
        "chunksize": 2, "dump_to_file": dump,
    }
    extract(formatter_module, filename, config)
    assert len(calls) == 1
    if sas_format == "sas7bdat" and not dump:
        assert isinstance(calls[0], formatter_module.ForwardSeekStream2)


@pytest.mark.parametrize("column_type,minimum,maximum", [
    ("tinyint", -128, 127),
    ("smallint", -32768, 32767),
])
def test_saved_narrow_integer_bounds(formatter_module, monkeypatch, column_type, minimum, maximum):
    values = [minimum, maximum, 8, minimum - 1, maximum + 1, 8.5, None]
    frame = pd.DataFrame({"num": values}, dtype=float)

    class Reader:
        columns = [SimpleNamespace(name="num", ctype=b"d", format="")]

        def __init__(self):
            self.chunks = iter([frame])

        def __next__(self):
            return next(self.chunks)

    monkeypatch.setattr(formatter_module.pd, "read_sas", lambda *args, **kwargs: Reader())
    schema = {"columns": [{"name": "num", "type": column_type}]}
    formatter = formatter_module.SASFormatter({"use_original_schema_and_infer_numeric": True}, {})
    extractor = formatter.get_format_extractor(io.BytesIO(), schema)

    assert extractor.read_schema() == [{"name": "num", "type": column_type.upper()}]
    result = [row["num"] for row in iter(extractor.read_row, None)]
    assert result == values
    assert [type(value) for value in result] == [int, int, int, float, float, float, type(None)]


@pytest.mark.parametrize("detect,provided", [(True, False), (True, True), (False, True)])
def test_sample_and_dss_types_preserve_later_incompatible_values(formatter_module, monkeypatch, detect, provided):
    records = [
        {"decimal": 2.0, "flag": 0.0, "wide": 2.0, "fixed_int": 1.0},
        {"decimal": 2.5, "flag": 2.0, "wide": float(2**31), "fixed_int": 1.0},
    ]
    chunks_read = []

    class Reader:
        columns = [SimpleNamespace(name=name, ctype=b"d", format="") for name in records[0]]

        def __next__(self):
            if len(chunks_read) == len(records):
                raise StopIteration
            row = records[len(chunks_read)]
            chunks_read.append(row)
            return pd.DataFrame([row])

    def read_sas(source, **kwargs):
        assert kwargs["chunksize"] == 1
        return Reader()

    monkeypatch.setattr(formatter_module.pd, "read_sas", read_sas)
    dss_types = {"decimal": "double", "flag": "boolean", "wide": "bigint", "fixed_int": "int"}
    schema = {"columns": [{"name": n, "type": t} for n, t in dss_types.items()]} if provided else None
    extractor = formatter_module.SASFormatExtractor(io.BytesIO(), schema, {
        "use_original_schema_and_infer_numeric": detect, "chunksize": 1,
    })
    expected_types = {
        (True, False): ["BIGINT", "BOOLEAN", "BIGINT", "BOOLEAN"],
        (True, True): ["DOUBLE", "BOOLEAN", "BIGINT", "INT"],
        (False, True): ["STRING"] * 4,
    }[detect, provided]
    assert [c["type"] for c in extractor.read_schema()] == expected_types
    assert len(chunks_read) == 1
    first = extractor.read_row()
    assert len(chunks_read) == 1
    assert type(first["flag"]) is (bool if detect else float)
    assert type(first["decimal"]) is (int if detect and not provided else float)
    assert type(first["fixed_int"]) is (int if detect and provided else bool if detect else float)
    later = extractor.read_row()
    assert later["decimal"] == 2.5
    assert later["flag"] == 2.0 and isinstance(later["flag"], float)
    assert later["wide"] == 2**31
    assert isinstance(later["wide"], int if detect else float)
    assert extractor.read_row() is None


def test_combined_option_is_disabled_by_default():
    descriptor = json.loads((ROOT / "python-formats/sas/format.json").read_text())
    params = {param["name"]: param for param in descriptor["params"]}
    option = params["use_original_schema_and_infer_numeric"]
    assert option["type"] == "BOOLEAN"
    assert option["defaultValue"] is False


@pytest.mark.parametrize("dump", [False, True])
def test_boolean_xport_values(formatter_module, tmp_path, dump):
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
        "sas_format": "xport", "use_original_schema_and_infer_numeric": True, "chunksize": 1, "dump_to_file": dump,
    })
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
