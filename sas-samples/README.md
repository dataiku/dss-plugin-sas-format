The six files in sas-samples cover three groups of test cases.

### 1. General SAS data types and formats

all_types.sas7bdat and all_types.xport contain the same 32 rows and 19 columns. preview.csv shows the raw values, including dates and times as SAS numbers.

| Case | Examples in the files |
|---|---|
| Text | Accented and long strings, quotes, commas, tabs, line breaks, leading-zero codes such as 000001, and literal strings such as NULL and NaN. |
| Numeric values | Positive and negative integers, signed 32-bit limits, large exact integers up to 2^53 − 1, fractions, and very small or large values in scientific notation. |
| Boolean, currency, and percentage conventions | A numeric column containing 0, 1, and missing values, plus numeric columns with SAS currency and percentage display formats. |
| Dates and times | The same date with DATE9. and E8601DA10. formats, dates before 1960, leap day, datetimes with fractional seconds, and times of day close to midnight. |
| Missing values | All 28 SAS numeric missing codes (._, ., and .A through .Z), an entirely missing numeric column, an entirely blank text column, and a row where only the ID is populated. |

### 2. Schema inference and compatibility with saved DSS types

sas-format-review.sas7bdat and sas-format-review.xpt each contain 20,001 rows and 14 columns. With the default chunk size of 10,000, rows 10,001 and 20,001 exercise cases that a first-chunk preview misses.

| Case | What to look for |
|---|---|
| Boolean and integer inference | active contains 1, 0, and missing values. In the XPORT file, Pandas can read the stored zero as approximately 5.4 × 10⁻⁷⁹, which affects boolean inference. item_cnt contains signed integers including zero. |
| Values outside the inferred type | The first 10,000 values look like integers. On row 10,001, late_big reaches 2,147,483,648, just beyond the signed 32-bit maximum, and late_dbl contains its first fraction, 1,500,000.5. |
| Saved DSS temporal types | sas_date tests reading a SAS date into a DSS datetimenotz column. sas_dt tests reading a SAS datetime into a DSS dateonly or date column. Both also contain a missing value. |
| Saved DSS text and numeric types | as_txt and as_dbl both store the number 21915 with a SAS DATE format. They test what happens when the saved DSS type is string or double. tiny_n (8) and small_n (307) cover saved tinyint and smallint types. |
| Out-of-range datetime | On row 20,001, bad_dt changes from 100.25 to 10¹⁷ seconds since the SAS epoch, outside the supported datetime range. |
| Text and encoding | text contains café and a blank value. The XPORT file also has a UTF-8 column name, ÉNUM, alongside Latin-1 text values. The corresponding SAS7BDAT column is named acc_num. |

### 3. Minimal missing-value example

valeur-manquante.xpt contains just two rows. The temoin row has MONTANT = 1.5. The manquant row has a missing numeric MONTANT. This isolates the DSS display check: the second amount should appear as an empty cell.