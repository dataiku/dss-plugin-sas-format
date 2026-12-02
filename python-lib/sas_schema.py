import numpy as np
from pandas.io.sas import sas_constants


def get_sas_metadata_schema(reader, sas_format, encoding):
    """Return DSS columns and date units from the SAS metadata."""
    is_xport = sas_format.lower() == 'xport'
    columns = reader.fields if is_xport else reader.columns
    schema, date_units = [], {}
    for column in columns:
        if is_xport:
            if isinstance(column, dict):
                name, numeric_type = column['name'], column['ntype']
                display_format = column.get('nform', '')
            else:
                name, numeric_type = column.name, column.ntype
                display_format = getattr(column, 'nform', '')
            numeric = numeric_type in (1, 'numeric', b'numeric')
        else:
            name, display_format = column.name, column.format
            numeric = column.ctype in ('d', b'd')

        if isinstance(name, bytes):
            name = name.decode(encoding)
        if isinstance(display_format, bytes):
            display_format = display_format.decode(encoding)

        column_type = 'DOUBLE' if numeric else 'STRING'
        if numeric and display_format in sas_constants.sas_date_formats:
            date_units[name] = 'days'
            column_type = 'DATEONLY'
        elif numeric and display_format in sas_constants.sas_datetime_formats:
            date_units[name] = 'seconds'
            column_type = 'DATETIMENOTZ'
        schema.append({'name': name, 'type': column_type})
    return schema, date_units


def infer_numeric_types(reader, schema):
    """Scan all rows and return inferred numeric types and the row count."""
    types = {column['name']: None for column in schema if column['type'] == 'DOUBLE'}
    rows_scanned = 0
    for frame in reader:
        rows_scanned += len(frame)
        for name, current_type in types.items():
            if current_type == 'DOUBLE':
                continue
            values = frame[name].dropna()
            if values.empty:
                continue
            if not np.isfinite(values).all() or not (values % 1 == 0).all():
                types[name] = 'DOUBLE'
                continue
            # Compare Python ints to avoid rounding at the signed int64 boundary.
            minimum, maximum = int(values.min()), int(values.max())
            if minimum < -(2**63) or maximum >= 2**63:
                types[name] = 'DOUBLE'
            elif minimum < -(2**31) or maximum >= 2**31 or current_type == 'BIGINT':
                types[name] = 'BIGINT'
            elif minimum >= 0 and maximum <= 1 and current_type in (None, 'BOOLEAN'):
                types[name] = 'BOOLEAN'
            else:
                types[name] = 'INT'
    return types, rows_scanned
