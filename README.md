## Plugin information

This plugin provides a custom format reader to import the contents of a .sas7bdat or .xport data file into your DSS project.

This implementation will work with almost any SAS file but may be slower than the default one provided with DSS. It is provided by the Pandas library shipped with DSS, and may change when future Pandas versions are released.

## Original SAS schema

In **SAS using Pandas**, enable **Use original SAS schema** to extract column types from the file metadata for SAS7BDAT and XPORT files:

- SAS numeric columns become DSS `double` columns, even when all values are missing. SAS does not distinguish integer and floating-point storage types.
- SAS character columns become DSS `string` columns.
- Numeric columns with date formats recognized by Pandas become DSS `dateonly` columns. SAS dates count days from 1960-01-01.
- Numeric columns with datetime formats recognized by Pandas become DSS `datetimenotz` columns. SAS datetimes count seconds from 1960-01-01. Missing values remain empty.

SAS dates carry no timezone. They are imported without adding a timezone or shifting the recorded date or time, using DSS-compatible values (`YYYY-MM-DD` for dates and `YYYY-MM-DD HH:MM:SS` with optional fractional seconds for datetimes).

The option is disabled by default, including for existing datasets whose configuration does not contain it. With it disabled, schema detection and row values keep their previous behavior. The **SAS using sas7bdat** reader is unchanged.

For an existing dataset, enable the option and use DSS's schema detection again to update its stored schema. SAS display formats, value labels, and formats not recognized by Pandas are not reproduced.

## Integer and boolean detection

Enable **Detect integer and boolean columns** in **SAS using Pandas** to distinguish DSS `boolean`, `int`
(signed 32-bit), `bigint` (signed 64-bit) and `double` columns from their values.
This option includes original SAS schema handling for strings and recognized
dates/datetimes, even if **Use original SAS schema** is disabled.

Numeric columns whose non-missing values are exclusively 0 and/or 1 become
`boolean` columns, with 0 imported as `False` and 1 as `True`. This also applies
to columns containing only zeros or only ones. This is an inference from values,
so numeric identifiers containing only 0/1 will also become booleans. Strings
such as `"true"`, `"false"`, `"0"` and `"1"` remain strings. Missing values stay null.
Detection uses the values decoded by Pandas. In testing with Pandas 2.2.3,
XPORT zeros encoded as eight zero bytes were decoded as tiny nonzero floats;
columns containing these values remain `double`, rather than being rounded
and potentially changing legitimate small values.

All non-missing values in a column must be finite, exactly integral and within
the corresponding integer range. Fractional values are never rounded. Empty
columns and numeric columns containing only missing values remain `double`;
missing values are returned as null. Conversion uses the values decoded by
Pandas and cannot recover precision already lost in the SAS file.

The option is disabled by default. Only enabling it creates a temporary disk copy
and reads the entire file by chunks before extracting rows in a second pass.
This delays previews and uses temporary disk space proportional to the file size,
while keeping memory usage bounded by the chunk size. **Dump to file** does not
add another copy when integer detection is enabled. Re-run DSS schema detection
after enabling the option on an existing dataset.

## Infer the schema without scanning during preview

For a **SAS using Pandas** dataset that selects a single uncompressed
`.sas7bdat` file from a managed folder, run **Infer full SAS schema** from
the dataset actions or the project's Macros page. The first run displays the
inferred schema. Run it again with **Apply the schema to the dataset** selected
to save the types, enable **Use original SAS schema**, and turn off
**Detect integer and boolean columns** for subsequent reads. The macro uses the
dataset's configured encoding and chunk size.

## License

This library is distributed under the Apache License version 2.0
