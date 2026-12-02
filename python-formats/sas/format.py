import os
import time
import tempfile
from collections import OrderedDict
import io
from datetime import datetime, timedelta
from numbers import Real
import pandas as pd
import numpy as np
from pandas.io.sas import sas_constants

from dataiku.customformat import Formatter, FormatExtractor
from dataiku.base.utils import TmpFolder

class SASFormatter(Formatter):
    def __init__(self, config, plugin_config):
        Formatter.__init__(self, config, plugin_config)

    def get_output_formatter(self, stream, schema):
        raise NotImplementedError

    def get_format_extractor(self, stream, schema=None):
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
        self.detect_integers = config.get("detect_integers", False)
        self.use_original_schema = config.get("use_original_schema", False) or self.detect_integers
        self.original_schema = None
        self.date_units = {}
        self.integer_columns = set()
        self.boolean_columns = set()
        self._integer_source = None

        if self.detect_integers:
            # The input may only support forward reads. Keep a disk-backed copy
            # for the metadata/value scan and the subsequent row extraction.
            self._integer_source = tempfile.TemporaryFile(mode='w+b')
            try:
                for data in iter((lambda: stream.read(500000)), b''):
                    self._integer_source.write(data)
                self._integer_source.seek(0)
                self.iterator = pd.read_sas(self._integer_source, format=sas_format,
                                            iterator=True, encoding=encoding, chunksize=chunksize)
                try:
                    self.original_schema = self.get_original_schema()
                    self.infer_integer_schema()
                finally:
                    self.iterator.close()
                self._integer_source.seek(0)
                self.iterator = pd.read_sas(self._integer_source, format=sas_format,
                                            iterator=True, encoding=encoding, chunksize=chunksize)
            except Exception:
                self._integer_source.close()
                raise
        elif sas_format.lower() == 'xport' and not dump_to_file:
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
            read_from = ForwardSeekStream2(stream)
            
            self.iterator = pd.read_sas(read_from,
                                        format=sas_format,
                                        iterator=True,
                                        encoding=encoding,
                                        chunksize=chunksize)

        if self.use_original_schema and self.original_schema is None:
            self.original_schema = self.get_original_schema()

        self.get_chunk()

    def infer_integer_schema(self):
        """Inspect every chunk before committing to a numeric column type."""
        types = {c['name']: None for c in self.original_schema if c['type'] == 'DOUBLE'}
        for frame in self.iterator:
            for name, current_type in types.items():
                if current_type == 'DOUBLE':
                    continue
                values = frame[name].dropna()
                if values.empty:
                    continue
                if not np.isfinite(values).all() or not (values % 1 == 0).all():
                    types[name] = 'DOUBLE'
                    continue
                # Convert extrema to Python ints before comparing: float64
                # comparisons can round the signed int64 upper bound to 2**63.
                minimum, maximum = int(values.min()), int(values.max())
                if minimum < -(2**63) or maximum >= 2**63:
                    types[name] = 'DOUBLE'
                elif minimum < -(2**31) or maximum >= 2**31 or current_type == 'BIGINT':
                    types[name] = 'BIGINT'
                elif minimum >= 0 and maximum <= 1 and current_type in (None, 'BOOLEAN'):
                    types[name] = 'BOOLEAN'
                else:
                    types[name] = 'INT'
        for column in self.original_schema:
            inferred = types.get(column['name'])
            if inferred in ('INT', 'BIGINT'):
                column['type'] = inferred
                self.integer_columns.add(column['name'])
            elif inferred == 'BOOLEAN':
                column['type'] = inferred
                self.boolean_columns.add(column['name'])

    def get_original_schema(self):
        """Map SAS metadata to DSS types, independently of the sampled values."""
        schema = []
        if self.sas_format.lower() == 'xport':
            columns = self.iterator.fields
        else:
            columns = self.iterator.columns

        for column in columns:
            if self.sas_format.lower() == 'xport':
                if isinstance(column, dict):
                    name = column['name']
                    numeric_type = column['ntype']
                    sas_format = column.get('nform', '')
                else:
                    name = column.name
                    numeric_type = column.ntype
                    sas_format = getattr(column, 'nform', '')
                numeric = numeric_type in (1, 'numeric', b'numeric')
            else:
                name = column.name
                numeric = column.ctype in ('d', b'd')
                sas_format = column.format

            if isinstance(name, bytes):
                name = name.decode(self.encoding)
            if isinstance(sas_format, bytes):
                sas_format = sas_format.decode(self.encoding)

            column_type = "DOUBLE" if numeric else "STRING"
            if numeric:
                if sas_format in sas_constants.sas_date_formats:
                    self.date_units[name] = 'days'
                    column_type = "DATEONLY"
                elif sas_format in sas_constants.sas_datetime_formats:
                    self.date_units[name] = 'seconds'
                    column_type = "DATETIMENOTZ"
            schema.append({"name": name, "type": column_type})
        return schema

    def convert_original_row(self, row):
        # Normalize missing values, inferred booleans/integers and dates.
        for name, value in row.items():
            if pd.isna(value):
                row[name] = None
            elif name in self.boolean_columns:
                row[name] = bool(value)
            elif name in self.integer_columns:
                row[name] = int(value)
            elif name in self.date_units:
                try:
                    # Pandas converts SAS7BDAT dates, but leaves XPORT dates numeric.
                    if isinstance(value, Real):
                        value = datetime(1960, 1, 1) + timedelta(**{self.date_units[name]: float(value)})
                    # Pandas timestamps can have years outside DSS's supported range.
                    if not 1 <= value.year <= 9999:
                        row[name] = None
                    else:
                        # SAS dates and datetimes have no timezone.
                        if self.date_units[name] == 'days':
                            row[name] = value.date().isoformat()
                        else:
                            row[name] = value.isoformat(sep=' ')
                except (OverflowError, ValueError):
                    row[name] = None
        return row

    def get_chunk(self):
        try:
            frame = next(self.iterator)
        except StopIteration:
            if not self.use_original_schema:
                raise
            if self._integer_source is not None:
                self.iterator.close()
                self._integer_source.close()
            self.chunk = []
            self.chunk_nb = 0
            return

        # Fix for previewing when using DSS < 4.1.X
        if self.hasSchema:
            self.chunk = frame.to_dict('records')
        else:
            self.chunk = [OrderedDict(row) for i, row in frame.iterrows()]

        if self.use_original_schema:
            self.chunk = [self.convert_original_row(row) for row in self.chunk]

        self.chunk_nb = 0

    def read_schema(self):
        if self.use_original_schema:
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
                if self.use_original_schema and not self.chunk:
                    return None

            self.chunk_nb += 1
            return self.chunk[self.chunk_nb - 1]

        except StopIteration:
            return None
