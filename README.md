## Plugin information

This plugin provides a custom format reader to import the contents of a .sas7bdat or .xport data file into your DSS project.

This implementation will work with almost any SAS file but may be slower than the default one provided with DSS. It is provided by the Pandas library shipped with DSS, and may change when future Pandas versions are released.

## Original SAS schema and numeric type inference

In **SAS using Pandas**, enable **Use original SAS schema and infer numeric types**
for SAS7BDAT or XPORT files. The formatter uses the file metadata for strings
and for date and datetime formats recognized by Pandas. SAS dates and datetimes
are imported as `dateonly` and `datetimenotz` without a timezone shift. SAS
value labels and unrecognized display formats are not reproduced. When DSS
supplies a temporal type for a SAS date or datetime column, that type determines
the output. A date becomes midnight when a time is required. A `dateonly`
column keeps the calendar date. For `date` (also called `datetimetz`), the
reader interprets the SAS clock time as UTC.

When DSS does not supply a schema, the formatter suggests `boolean`, `int`
(signed 32-bit), `bigint` (signed 64-bit), and `double` types from the first
chunk. The chunk size is the one configured for the dataset.

A numeric column with only 0 and/or 1 among the sampled non-missing values
is suggested as `boolean`. A column with only missing sampled values is
suggested as `double`. Later rows can contain values that require a wider type.

Review and edit column types in the DSS **Schema** tab. With detection enabled,
a schema supplied by DSS takes precedence for numeric columns. Use `bigint`
for integers outside the signed 32-bit range and `double` for fractional values.
The formatter preserves values that do not fit the selected type so DSS can
validate them. Missing values stay null. For XPORT, a SAS date or datetime
column keeps its underlying numeric values when the DSS schema gives it a
non-temporal type, such as `double` or `string`.

The option is disabled by default. If you enabled schema detection in an
earlier beta, enable this option in the dataset's format settings.

When enabled in the SAS7BDAT streaming
mode, inference reuses the first chunk for row extraction. A large chunk can
still exceed DSS's preview read budget. XPORT buffering and **Dump to file**
follow their usual read paths.

## License

This library is distributed under the Apache License version 2.0
