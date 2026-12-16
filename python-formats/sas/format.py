import logging
import os
import time
from collections import OrderedDict
import io
from datetime import datetime, timedelta
from numbers import Real
import pandas as pd
import numpy as np
from pandas.io.sas import sas_constants

from dataiku.customformat import Formatter, FormatExtractor
from dataiku.base.utils import TmpFolder

logger = logging.getLogger("sas-format")
INTEGER_BITS = {'TINYINT': 8, 'SMALLINT': 16, 'INT': 32, 'BIGINT': 64}
DSS_TEMPORAL_TYPES = {'DATE', 'DATETIMETZ', 'DATETIMENOTZ', 'DATEONLY'}


class SASFormatter(Formatter):
    def __init__(self, config, plugin_config):
        Formatter.__init__(self, config, plugin_config)

    def get_output_formatter(self, stream, schema):
        raise NotImplementedError

    def get_format_extractor(self, stream, schema=None):
        logger.debug("get_format_extractor: called with schema_provided=%s", schema is not None)
        return SASFormatExtractor(stream, schema, self.config)

 
class ForwardSeekStream2(io.RawIOBase):
    """A forward-seekable stream that properly keeps track of what it has already read"""
    def __init__(self, stream):
        self.stream = stream
        self.size_read = 0

    def read(self, size=-1):
        #print("FSS: Read sz=%s" % size)
        if size is None:
            size = -1
        if size < 0:
            return self.readall()
        b = bytearray(size.__index__())

        already_read = 0
        while True:
            #print("FSS: Calling readinto with already_read=%s" % already_read)

            if already_read == 0:
                n = self.readinto(b)
            else:
                    n = self.readinto(b[already_read:])
            #print("FSS: Now n=%s" % n)
            if n is None:
                return None

            if n <= 0:
                del b[already_read:]
                #print("FSS: Returning a buffer of length %s" % len(b))
                return bytes(b)

            already_read += n
            #print("FSS: now already_read=%s" % already_read)

            if already_read > size:
                raise Exception("Has read too much")
            elif already_read == size:
                return bytes(b)
    
    def readinto(self, b):
        #print("FSS: readinto: %s" % len(b))
        res = self.stream.readinto(b)
        #print("FSS: readinto did read: %s" % res)
        self.size_read += res
        return res

    def seek(self, seek, whence=0):
        #print("FSS: seek: %s %s" % (seek, whence))
        to_read = seek if whence == 1 else seek - self.size_read
        #print("FSS: seek: to_read=%s" % to_read)

        if to_read < 0:
            raise IOError("Only forward seeking is supported")
        elif to_read > 0:
            self.read(to_read)

class SASFormatExtractor(FormatExtractor):
    def __init__(self, stream, schema, config):
        FormatExtractor.__init__(self, stream)

        chunksize = int(config.get("chunksize", "10000"))
        sas_format = config.get("sas_format", "sas7bdat")
        encoding = config.get("encoding", "latin_1")
        dump_to_file = config.get("dump_to_file", False)

        self.sas_format = sas_format
        self.hasSchema = schema != None
        self.encoding = encoding
        self.use_original_schema_and_infer_numeric = config.get("use_original_schema_and_infer_numeric", False)
        self.original_schema = None
        self.temporal_columns = {}
        self.numeric_types = {}
        self._started_at = time.monotonic()
        self._first_row_returned = False

        logger.debug(
            "SASFormatExtractor: opening format=%s chunksize=%d "
            "use_original_schema_and_infer_numeric=%s dump_to_file=%s",
            sas_format, chunksize, self.use_original_schema_and_infer_numeric, dump_to_file,
        )

        if sas_format.lower() == 'xport' and not dump_to_file:
            logger.debug("SASFormatExtractor: buffering XPORT input in memory")
            buffer = io.BytesIO()
            for data in iter((lambda: stream.read(500000)), b''):
                buffer.write(data)
            buffer.seek(0)
            
            self.iterator = pd.read_sas(buffer,
                                        format=sas_format,
                                        iterator=True,
                                        encoding=encoding,
                                        chunksize=chunksize)
        elif dump_to_file:
            logger.debug("SASFormatExtractor: copying input to disk for dump_to_file")
            dirname, _ = os.path.split(os.path.abspath(__file__))
            with TmpFolder(dirname) as tmp_folder_path:
                extension = 'xpt' if sas_format.lower() == 'xport' else 'sas7bdat'
                fullpath = os.path.join(tmp_folder_path, 'dumped-%s.%s' % (time.time(), extension))
                with open(fullpath, 'wb') as of:
                    for data in iter((lambda: stream.read(500000)), b''):
                        of.write(data)
                # has to be within the with statements before the file is deleted
                self.iterator = pd.read_sas(fullpath,
                                            format=sas_format,
                                            iterator=True,
                                            encoding=encoding,
                                            chunksize=chunksize)
        else:
            logger.debug("SASFormatExtractor: opening forward-only input stream")
            read_from = ForwardSeekStream2(stream)
            
            self.iterator = pd.read_sas(read_from,
                                        format=sas_format,
                                        iterator=True,
                                        encoding=encoding,
                                        chunksize=chunksize)

        if self.use_original_schema_and_infer_numeric:
            schema_types = (
                {column['name']: column['type'].upper() for column in schema['columns']}
                if schema is not None else {}
            )
            self.original_schema = self.get_original_schema(schema_types)
            if schema is not None:
                self.apply_numeric_types(schema_types)
                logger.debug("SASFormatExtractor: using numeric types from the DSS schema")

        self.get_chunk(infer_schema=self.use_original_schema_and_infer_numeric and schema is None)
        logger.debug("SASFormatExtractor: ready after %.3f s, first chunk has %d rows",
                     time.monotonic() - self._started_at, len(self.chunk))

    def infer_integer_schema(self, frame):
        """Propose numeric types using only the first chunk."""
        types = {}
        for column in self.original_schema:
            if column['type'] != 'DOUBLE':
                continue
            name = column['name']
            values = frame[name].dropna()
            if values.empty or not np.isfinite(values).all() or not (values % 1 == 0).all():
                continue
            # Use Python ints for exact comparisons at the signed int64 boundary.
            minimum, maximum = int(values.min()), int(values.max())
            if minimum < -(2**63) or maximum >= 2**63:
                continue
            if minimum < -(2**31) or maximum >= 2**31:
                types[name] = 'BIGINT'
            elif minimum >= 0 and maximum <= 1:
                types[name] = 'BOOLEAN'
            else:
                types[name] = 'INT'
        self.apply_numeric_types(types)
        logger.debug("infer_integer_schema: sampled %d rows from the first chunk", len(frame))

    def apply_numeric_types(self, types):
        for column in self.original_schema:
            name = column['name']
            column_type = types.get(name)
            if column['type'] == 'DOUBLE' and (column_type == 'BOOLEAN' or column_type in INTEGER_BITS):
                column['type'] = column_type
                self.numeric_types[name] = column_type

    def get_original_schema(self, schema_types):
        """Map SAS metadata to DSS types, applying saved temporal types where available."""
        logger.debug("get_original_schema: reading column types from SAS metadata")
        schema = []
        is_xport = self.sas_format.lower() == 'xport'
        columns = self.iterator.fields if is_xport else self.iterator.columns

        for index, column in enumerate(columns):
            if is_xport:
                # Pandas uses these decoded names as the DataFrame column keys.
                name = self.iterator.columns[index]
                if isinstance(column, dict):
                    numeric_type = column['ntype']
                    sas_format = column.get('nform', '')
                else:
                    numeric_type = column.ntype
                    sas_format = getattr(column, 'nform', '')
                numeric = numeric_type in (1, 'numeric', b'numeric')
                if isinstance(sas_format, bytes):
                    # XPORT stores standard format names in ASCII regardless of the text encoding.
                    sas_format = sas_format.decode('ascii', errors='replace')
            else:
                name = column.name
                if isinstance(name, bytes):
                    name = name.decode(self.encoding)
                numeric = column.ctype in ('d', b'd')
                sas_format = column.format
                if isinstance(sas_format, bytes):
                    sas_format = sas_format.decode(self.encoding)

            column_type = "DOUBLE" if numeric else "STRING"
            dss_type = schema_types.get(name)
            # XPORT values are still numeric and can be kept for a saved non-temporal type.
            if numeric and (not is_xport or dss_type is None or dss_type in DSS_TEMPORAL_TYPES):
                if sas_format in sas_constants.sas_date_formats:
                    column_type = "DATEONLY"
                elif sas_format in sas_constants.sas_datetime_formats:
                    column_type = "DATETIMENOTZ"
                if column_type in DSS_TEMPORAL_TYPES:
                    unit = 'days' if column_type == 'DATEONLY' else 'seconds'
                    if dss_type in DSS_TEMPORAL_TYPES:
                        column_type = dss_type
                    self.temporal_columns[name] = (unit, column_type)
            schema.append({"name": name, "type": column_type})
        return schema

    def convert_original_row(self, row):
        # Normalize missing values, inferred booleans/integers and dates.
        for name, value in row.items():
            if pd.isna(value):
                row[name] = None
            elif name in self.numeric_types and isinstance(value, Real):
                column_type = self.numeric_types[name]
                # Preserve values that don't fit, including values outside the sample.
                if column_type == 'BOOLEAN':
                    if value in (0, 1):
                        row[name] = bool(value)
                else:
                    limit = 2 ** (INTEGER_BITS[column_type] - 1)
                    if -limit <= value < limit and value % 1 == 0:
                        row[name] = int(value)
            elif name in self.temporal_columns:
                unit, target_type = self.temporal_columns[name]
                try:
                    # Pandas converts SAS7BDAT dates, but leaves XPORT dates numeric.
                    if isinstance(value, Real):
                        delta = timedelta(**{unit: float(value)})
                        if unit == 'days':
                            delta = timedelta(days=delta.days)
                        value = datetime(1960, 1, 1) + delta
                    # Pandas timestamps can have years outside DSS's supported range.
                    if not 1 <= value.year <= 9999:
                        row[name] = None
                    elif target_type == 'DATEONLY':
                        row[name] = value.date().isoformat()
                    elif target_type == 'DATETIMENOTZ':
                        row[name] = value.isoformat(sep=' ')
                    else:
                        # SAS has no timezone. Interpret the clock time as UTC for a DSS instant.
                        row[name] = value.isoformat() + 'Z'
                except (OverflowError, ValueError):
                    row[name] = None
        return row

    def get_chunk(self, infer_schema=False):
        logger.debug("get_chunk: requesting the next pandas chunk")
        try:
            frame = next(self.iterator)
        except StopIteration:
            logger.debug("get_chunk: reached end of input")
            if not self.use_original_schema_and_infer_numeric:
                raise
            self.chunk = []
            self.chunk_nb = 0
            return

        if infer_schema:
            self.infer_integer_schema(frame)

        # Fix for previewing when using DSS < 4.1.X
        if self.hasSchema:
            self.chunk = frame.to_dict('records')
        else:
            self.chunk = [OrderedDict(row) for i, row in frame.iterrows()]

        if self.use_original_schema_and_infer_numeric:
            self.chunk = [self.convert_original_row(row) for row in self.chunk]

        self.chunk_nb = 0

    def read_schema(self):
        logger.debug("read_schema: called with use_original_schema_and_infer_numeric=%s",
                     self.use_original_schema_and_infer_numeric)
        if self.use_original_schema_and_infer_numeric:
            return self.original_schema

        # For XPORT format, we need to extract the schema from the fields
        if self.sas_format.lower() == 'xport':
            # checking if the iterator has fields or columns
            if hasattr(self.iterator, 'fields') and self.iterator.fields:
                schema = []
                for field in self.iterator.fields:
                    if isinstance(field, dict):
                        field_name = field.get('name', 'unknown')
                        field_type = "DOUBLE" if field.get('ntype') == 1 else "STRING"
                    else:
                        field_name = getattr(field, 'name', 'unknown')
                        field_type = "DOUBLE" if getattr(field, 'ntype', 2) == 1 else "STRING"

                    if isinstance(field_name, bytes):
                        field_name = field_name.decode(self.encoding)
                    
                    schema.append({"name": field_name, "type": field_type})
                return schema
            else:
                if hasattr(self.iterator, 'columns'):
                    schema = []
                    for col_name in self.iterator.columns:
                        if isinstance(col_name, bytes):
                            col_name = col_name.decode(self.encoding)
                        schema.append({"name": col_name, "type": "STRING"})
                    return schema
        else:
            # For SAS7BDAT
            # checking if the iterator has columns
            if hasattr(self.iterator, 'columns') and len(self.iterator.columns) > 0:
                if hasattr(self.iterator.columns[0], 'name'):
                    return [{"name": c.name, "type": "DOUBLE" if c.ctype == 'd' else "STRING"} for c in self.iterator.columns]
        
        return []

    def read_row(self):
        try:
            if self.chunk_nb >= len(self.chunk):
                self.get_chunk()
                if self.use_original_schema_and_infer_numeric and not self.chunk:
                    return None

            self.chunk_nb += 1
            if not self._first_row_returned:
                self._first_row_returned = True
                logger.debug("read_row: returning first row after %.3f s from extractor start",
                             time.monotonic() - self._started_at)
            return self.chunk[self.chunk_nb - 1]

        except StopIteration:
            return None
