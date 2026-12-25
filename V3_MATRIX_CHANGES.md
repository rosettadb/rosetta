# Rosetta V3: changes to the translation matrix

Every row of `translator/src/main/resources/translation_matrix/translation.csv` that was changed
or added in V3, and the rows that were looked at and left as they are.

A row was changed when the type in the target database could hold less than the type in the
source database, or meant something else. The audit compared what each type can hold
(integer width, single or double float, exact decimal, text, time, and so on) for all rows.

Where a new target type needs a size, the size is in `translation_attribute.csv` and shown
in brackets below.

## Rows changed (192, and six more after the audit)

The six later rows are in their own section at the end of this file.

### Decimal to float (9 rows)

| Row | Source | Type | Target | Was | Now |
|---|---|---|---|---|---|
| 394 | postgres | `money` | kinetica | `float` | `decimal` (19,2) |
| 405 | postgres | `money` | mysql | `float` | `decimal` (19,2) |
| 483 | postgres | `money` | bigquery | `float64` | `numeric` (19,2) |
| 1474 | postgres | `money` | spanner | `float64` | `numeric` (19,2) |
| 1834 | db2 | `decfloat` | kinetica | `float` | `double` |
| 2036 | postgres | `money` | db2 | `float` | `decimal` (19,2) |
| 2038 | postgres | `money` | sqlserver | `float` | `decimal` (19,2) |
| 2360 | db2 | `decfloat` | mysql | `float` | `double` |
| 2361 | db2 | `decfloat` | postgres | `real` | `double precision` |

### Decimal to integer (1 rows)

| Row | Source | Type | Target | Was | Now |
|---|---|---|---|---|---|
| 1798 | oracle | `number` | kinetica | `int` | `decimal` (first `double` (17), see "Six more rows") |

### Double to single float (18 rows)

| Row | Source | Type | Target | Was | Now |
|---|---|---|---|---|---|
| 305 | bigquery | `float64` | mysql | `float` | `double` |
| 401 | postgres | `float8` | kinetica | `float` | `double` |
| 406 | postgres | `float8` | mysql | `float` | `double` |
| 592 | snowflake | `float` | kinetica | `float` | `double` |
| 594 | snowflake | `float8` | kinetica | `float` | `double` |
| 620 | snowflake | `float` | mysql | `float` | `double` |
| 622 | snowflake | `float8` | mysql | `float` | `double` |
| 686 | snowflake | `float` | postgres | `real` | `double precision` |
| 688 | snowflake | `float8` | postgres | `real` | `double precision` |
| 1151 | db2 | `float` | mysql | `float` | `double` |
| 1504 | spanner | `float64` | mysql | `float` | `double` |
| 1677 | snowflake | `float` | db2 | `real` | `double` |
| 1799 | oracle | `float` | kinetica | `float` | `double` |
| 1849 | sqlserver | `float` | kinetica | `float` | `double` |
| 2182 | oracle | `float` | mysql | `float` | `double` |
| 2372 | db2 | `float` | kinetica | `float` | `double` |
| 2716 | snowflake | `float` | redshift | `real` | `float8` |
| 2863 | spanner | `float64` | redshift | `float4` | `float8` |

### Float to decimal (36 rows)

| Row | Source | Type | Target | Was | Now |
|---|---|---|---|---|---|
| 49 | kinetica | `double` | bigquery | `decimal` | `float64` |
| 50 | kinetica | `double precision` | bigquery | `decimal` | `float64` |
| 68 | kinetica | `double` | postgres | `decimal` | `double precision` |
| 187 | mysql | `double` | bigquery | `decimal` | `float64` |
| 188 | mysql | `double precision` | bigquery | `decimal` | `float64` |
| 216 | mysql | `double` | postgres | `decimal` | `double precision` |
| 218 | mysql | `double unsigned` | postgres | `decimal` | `double precision` |
| 340 | bigquery | `float64` | postgres | `numeric` | `double precision` |
| 581 | snowflake | `double` | kinetica | `decimal` | `double` |
| 582 | snowflake | `double precision` | kinetica | `decimal` | `double` |
| 583 | snowflake | `real` | kinetica | `decimal` | `float` |
| 645 | snowflake | `double` | bigquery | `decimal` | `float64` |
| 646 | snowflake | `double precision` | bigquery | `decimal` | `float64` |
| 647 | snowflake | `real` | bigquery | `decimal` | `float64` |
| 801 | db2 | `double` | sqlserver | `numeric` | `float` |
| 1409 | snowflake | `double` | spanner | `numeric` | `float64` |
| 1410 | snowflake | `double precision` | spanner | `numeric` | `float64` |
| 1411 | snowflake | `real` | spanner | `numeric` | `float64` |
| 1539 | spanner | `float64` | postgres | `numeric` | `double precision` |
| 1588 | mysql | `double` | spanner | `numeric` | `float64` |
| 1589 | mysql | `double precision` | spanner | `numeric` | `float64` |
| 1621 | kinetica | `double` | spanner | `numeric` | `float64` |
| 1622 | kinetica | `double precision` | spanner | `numeric` | `float64` |
| 1634 | snowflake | `float` | oracle | `number` | `binary_double` |
| 1635 | snowflake | `double precision` | oracle | `number` | `binary_double` |
| 1995 | postgres | `float4` | oracle | `number` | `binary_float` |
| 2183 | oracle | `float` | postgres | `numeric` | `double precision` |
| 2364 | db2 | `double precision` | bigquery | `decimal` | `float64` |
| 2368 | db2 | `double precision` | spanner | `numeric` | `float64` |
| 2401 | kinetica | `double precision` | db2 | `decimal` | `double` |
| 2402 | kinetica | `double precision` | mysql | `decimal` | `double` |
| 2403 | kinetica | `double precision` | oracle | `number` | `binary_double` |
| 2404 | kinetica | `double precision` | postgres | `decimal` | `double precision` |
| 2405 | kinetica | `double precision` | snowflake | `numeric` | `float` |
| 2406 | kinetica | `double precision` | sqlserver | `numeric` | `float` |
| 2462 | snowflake | `real` | oracle | `number` | `binary_float` |

### Integer narrowed (42 rows)

| Row | Source | Type | Target | Was | Now |
|---|---|---|---|---|---|
| 61 | kinetica | `ulong` | postgres | `bigint` | `numeric` (20) |
| 134 | mysql | `tinyint unsigned` | kinetica | `int8` | `int16` |
| 136 | mysql | `smallint unsigned` | kinetica | `int16` | `integer` |
| 138 | mysql | `int unsigned` | kinetica | `int` | `long` |
| 143 | mysql | `bigint unsigned` | kinetica | `long` | `UNSIGNED BIGINT` |
| 182 | mysql | `bigint unsigned` | bigquery | `int64` | `numeric` |
| 204 | mysql | `smallint unsigned` | postgres | `smallint` | `integer` |
| 207 | mysql | `bigint unsigned` | postgres | `bigint` | `numeric` (20) |
| 213 | mysql | `int unsigned` | postgres | `integer` | `bigint` |
| 292 | bigquery | `int64` | kinetica | `int` | `long` |
| 382 | postgres | `int8` | kinetica | `int8` | `long` |
| 425 | postgres | `int8` | mysql | `int` | `bigint` |
| 588 | snowflake | `bigint` | kinetica | `int` | `long` |
| 745 | mysql | `tinyint unsigned` | mysql | `tinyint` | `tinyint unsigned` |
| 746 | mysql | `smallint unsigned` | mysql | `smallint` | `smallint unsigned` |
| 747 | mysql | `int unsigned` | mysql | `int` | `int unsigned` |
| 748 | mysql | `mediumint unsigned` | mysql | `mediumint` | `mediumint unsigned` |
| 749 | mysql | `bigint unsigned` | mysql | `bigint` | `bigint unsigned` |
| 1043 | mysql | `tinyint` | sqlserver | `tinyint` | `smallint` |
| 1106 | sqlserver | `tinyint` | mysql | `tinyint` | `smallint` |
| 1299 | spanner | `int64` | sqlserver | `int` | `bigint` |
| 1491 | spanner | `int64` | kinetica | `int` | `long` |
| 1583 | mysql | `bigint unsigned` | spanner | `int64` | `numeric` |
| 1696 | snowflake | `tinyint` | sqlserver | `tinyint` | `smallint` |
| 1828 | db2 | `smallint` | kinetica | `int8` | `int16` |
| 1830 | db2 | `int` | kinetica | `int8` | `integer` |
| 1846 | sqlserver | `smallint` | kinetica | `int8` | `int16` |
| 1848 | sqlserver | `tinyint` | kinetica | `tinyint` | `int16` |
| 1869 | mysql | `bigint unsigned` | db2 | `bigint` | `decimal` (20) |
| 1871 | mysql | `bigint unsigned` | sqlserver | `bigint` | `decimal` (20) |
| 1903 | mysql | `int unsigned` | db2 | `int` | `bigint` |
| 1905 | mysql | `int unsigned` | sqlserver | `int` | `bigint` |
| 1940 | mysql | `smallint unsigned` | db2 | `smallint` | `integer` |
| 1942 | mysql | `smallint unsigned` | sqlserver | `smallint` | `int` |
| 2011 | postgres | `int8` | db2 | `int` | `bigint` |
| 2013 | postgres | `int8` | sqlserver | `int` | `bigint` |
| 2309 | bigquery | `tinyint` | sqlserver | `tinyint` | `smallint` |
| 2736 | kinetica | `ulong` | redshift | `int8` | `numeric` (20) |
| 2762 | redshift | `int8` | kinetica | `int8` | `long` |
| 2862 | spanner | `int64` | redshift | `int4` | `int8` |
| 2893 | sapiq | `unsigned bigint` | kinetica | `long` | `UNSIGNED BIGINT` |
| 2894 | sapiq | `unsigned int` | kinetica | `int` | `long` |

### Interval to date/time (20 rows)

| Row | Source | Type | Target | Was | Now |
|---|---|---|---|---|---|
| 313 | bigquery | `interval` | mysql | `timestamp` | `varchar` (100) |
| 420 | postgres | `interval` | mysql | `timestamp` | `varchar` (100) |
| 487 | postgres | `interval` | bigquery | `timestamp` | `interval` |
| 843 | oracle | `interval year to month` | db2 | `timestamp` | `varchar` (100) |
| 844 | oracle | `interval day to second` | db2 | `timestamp` | `varchar` (100) |
| 1348 | oracle | `interval year to month` | spanner | `timestamp` | `string` (100) |
| 1349 | oracle | `interval day to second` | spanner | `timestamp` | `string` (100) |
| 1478 | postgres | `interval` | spanner | `timestamp` | `string` (100) |
| 1813 | oracle | `interval year to month` | kinetica | `datetime` | `string` (100) |
| 1814 | oracle | `interval day to second` | kinetica | `datetime` | `string` (100) |
| 2022 | postgres | `interval` | db2 | `timestamp` | `varchar` (100) |
| 2023 | postgres | `interval` | sqlserver | `datetime2` | `varchar` (100) |
| 2185 | oracle | `interval day to second` | snowflake | `datetime` | `varchar` (100) |
| 2186 | oracle | `interval day to second` | sqlserver | `datetime` | `varchar` (100) |
| 2187 | oracle | `interval year to month` | sqlserver | `datetime` | `varchar` (100) |
| 2279 | bigquery | `interval` | db2 | `timestamp` | `varchar` (100) |
| 2280 | bigquery | `interval` | kinetica | `datetime` | `string` (100) |
| 2281 | bigquery | `interval` | snowflake | `timestamp` | `varchar` (100) |
| 2282 | bigquery | `interval` | spanner | `timestamp` | `string` (100) |
| 2283 | bigquery | `interval` | sqlserver | `datetime` | `varchar` (100) |

### Network address to number (6 rows)

| Row | Source | Type | Target | Was | Now |
|---|---|---|---|---|---|
| 408 | postgres | `inet` | mysql | `int unsigned` | `varchar` (43) |
| 428 | postgres | `cidr` | mysql | `bigint unsigned` | `varchar` (43) |
| 452 | postgres | `cidr` | bigquery | `int64` | `string` (43) |
| 453 | postgres | `inet` | bigquery | `int64` | `string` (43) |
| 1443 | postgres | `cidr` | spanner | `int64` | `string` (43) |
| 1444 | postgres | `inet` | spanner | `int64` | `string` (43) |

### Postgres geometric type (34 rows)

| Row | Source | Type | Target | Was | Now |
|---|---|---|---|---|---|
| 437 | postgres | `box` | mysql | `polygon` | `text` |
| 438 | postgres | `circle` | mysql | `polygon` | `text` |
| 439 | postgres | `polygon` | mysql | `polygon` | `text` |
| 440 | postgres | `path` | mysql | `linestring` | `text` |
| 441 | postgres | `line` | mysql | `linestring` | `text` |
| 442 | postgres | `lseg` | mysql | `linestring` | `text` |
| 535 | postgres | `box` | snowflake | `geography` | `varchar` |
| 536 | postgres | `circle` | snowflake | `geography` | `varchar` |
| 537 | postgres | `line` | snowflake | `geography` | `varchar` |
| 538 | postgres | `lseg` | snowflake | `geography` | `varchar` |
| 539 | postgres | `path` | snowflake | `geography` | `varchar` |
| 540 | postgres | `point` | snowflake | `geography` | `varchar` |
| 541 | postgres | `polygon` | snowflake | `geography` | `varchar` |
| 1966 | postgres | `box` | bigquery | `geography` | `string` |
| 1967 | postgres | `box` | kinetica | `geometry` | `string` |
| 1985 | postgres | `circle` | bigquery | `geography` | `string` |
| 1986 | postgres | `circle` | kinetica | `geometry` | `string` |
| 2026 | postgres | `line` | bigquery | `geography` | `string` |
| 2027 | postgres | `line` | kinetica | `geometry` | `string` |
| 2028 | postgres | `lseg` | bigquery | `geography` | `string` |
| 2029 | postgres | `lseg` | kinetica | `geometry` | `string` |
| 2043 | postgres | `path` | bigquery | `geography` | `string` |
| 2044 | postgres | `path` | kinetica | `geometry` | `string` |
| 2045 | postgres | `point` | bigquery | `geography` | `string` |
| 2046 | postgres | `polygon` | bigquery | `geography` | `string` |
| 2047 | postgres | `polygon` | kinetica | `geometry` | `string` |
| 2508 | postgres | `box` | sqlserver | `geography` | `varchar` |
| 2509 | postgres | `circle` | sqlserver | `geography` | `varchar` |
| 2510 | postgres | `line` | sqlserver | `geography` | `varchar` |
| 2511 | postgres | `lseg` | sqlserver | `geography` | `varchar` |
| 2512 | postgres | `path` | sqlserver | `geography` | `varchar` |
| 2514 | postgres | `point` | mysql | `geometry` | `text` |
| 2515 | postgres | `point` | sqlserver | `geography` | `varchar` |
| 2516 | postgres | `polygon` | sqlserver | `geography` | `varchar` |

### Text to non-text (3 rows)

| Row | Source | Type | Target | Was | Now |
|---|---|---|---|---|---|
| 829 | oracle | `long` | db2 | `bigint` | `clob` |
| 1802 | oracle | `long` | kinetica | `long` | `string` |
| 2197 | oracle | `long` | sqlserver | `numeric` | `varchar` |

### Time to date/timestamp (15 rows)

| Row | Source | Type | Target | Was | Now |
|---|---|---|---|---|---|
| 57 | kinetica | `time` | bigquery | `timestamp` | `time` |
| 86 | kinetica | `time` | postgres | `timestamp` | `time` |
| 197 | mysql | `time` | bigquery | `timestamp` | `time` |
| 241 | mysql | `time` | postgres | `timestamp` | `time` |
| 1286 | bigquery | `time` | spanner | `timestamp` | `string` (32) |
| 1337 | sqlserver | `time` | spanner | `timestamp` | `string` (32) |
| 1391 | db2 | `time` | spanner | `timestamp` | `string` (32) |
| 1432 | snowflake | `time` | spanner | `timestamp` | `string` (32) |
| 1481 | postgres | `timetz` | spanner | `timestamp` | `string` (32) |
| 1482 | postgres | `time` | spanner | `timestamp` | `string` (32) |
| 1598 | mysql | `time` | spanner | `timestamp` | `string` (32) |
| 1629 | kinetica | `time` | spanner | `timestamp` | `string` (32) |
| 1838 | db2 | `time` | kinetica | `datetime` | `time` |
| 2870 | redshift | `time` | spanner | `timestamp` | `string` (32) |
| 2871 | redshift | `timetz` | spanner | `timestamp` | `string` (32) |

### Timestamp to date (8 rows)

| Row | Source | Type | Target | Was | Now |
|---|---|---|---|---|---|
| 837 | oracle | `date` | db2 | `date` | `timestamp` |
| 1131 | oracle | `date` | mysql | `date` | `datetime` |
| 1214 | oracle | `date` | bigquery | `date` | `datetime` |
| 1526 | spanner | `timestamp` | postgres | `date` | `timestamp with time zone` |
| 1653 | oracle | `date` | snowflake | `date` | `timestamp_ntz` |
| 1811 | oracle | `date` | kinetica | `date` | `datetime` |
| 2181 | oracle | `date` | sqlserver | `date` | `datetime2` |
| 2834 | oracle | `date` | redshift | `date` | `timestamp` |

## Rows left as they are (16)

- **Decimal to float**: DB2 `decfloat` has no exact counterpart elsewhere and already goes to
  a double.
- **Float to decimal**: the target is DB2 `decfloat`, a floating decimal that holds the value as it is.
- **Time to date/timestamp**: Oracle has no type for a time of day.

### Decimal to float (5 rows)

| Row | Source | Type | Target | Stays |
|---|---|---|---|---|
| 799 | db2 | `decfloat` | sqlserver | `float` |
| 818 | db2 | `decfloat` | oracle | `binary_double` |
| 2359 | db2 | `decfloat` | bigquery | `float64` |
| 2362 | db2 | `decfloat` | snowflake | `float` |
| 2363 | db2 | `decfloat` | spanner | `float64` |

### Float to decimal (3 rows)

| Row | Source | Type | Target | Stays |
|---|---|---|---|---|
| 764 | sqlserver | `float` | db2 | `decfloat` |
| 826 | oracle | `float` | db2 | `decfloat` |
| 827 | oracle | `binary_float` | db2 | `decfloat` |

### Time to date/timestamp (8 rows)

| Row | Source | Type | Target | Stays |
|---|---|---|---|---|
| 822 | db2 | `time` | oracle | `date` |
| 902 | postgres | `time` | oracle | `date` |
| 1077 | mysql | `time` | oracle | `date` |
| 1639 | snowflake | `time` | oracle | `date` |
| 1731 | kinetica | `time` | oracle | `date` |
| 2058 | postgres | `timetz` | oracle | `timestamp` |
| 2146 | sqlserver | `time` | oracle | `timestamp` |
| 2301 | bigquery | `time` | oracle | `timestamp` |

## Rows added (35)

These type names are what the Postgres and MySQL drivers report; without a row the translation
stopped with "There is no match for column".
The Postgres geometric types go to text, like for the other targets.

| Row | Source | Type | Target | Type in the target |
|---|---|---|---|---|
| 2911 | postgres | `point` | spanner | `string` |
| 2912 | postgres | `point` | oracle | `varchar2` |
| 2913 | postgres | `point` | db2 | `clob` |
| 2914 | postgres | `line` | spanner | `string` |
| 2915 | postgres | `line` | oracle | `varchar2` |
| 2916 | postgres | `line` | db2 | `clob` |
| 2917 | postgres | `lseg` | spanner | `string` |
| 2918 | postgres | `lseg` | oracle | `varchar2` |
| 2919 | postgres | `lseg` | db2 | `clob` |
| 2920 | postgres | `box` | spanner | `string` |
| 2921 | postgres | `box` | oracle | `varchar2` |
| 2922 | postgres | `box` | db2 | `clob` |
| 2923 | postgres | `path` | spanner | `string` |
| 2924 | postgres | `path` | oracle | `varchar2` |
| 2925 | postgres | `path` | db2 | `clob` |
| 2926 | postgres | `polygon` | spanner | `string` |
| 2927 | postgres | `polygon` | oracle | `varchar2` |
| 2928 | postgres | `polygon` | db2 | `clob` |
| 2929 | postgres | `circle` | spanner | `string` |
| 2930 | postgres | `circle` | oracle | `varchar2` |
| 2931 | postgres | `circle` | db2 | `clob` |
| 2932 | postgres | `int2` | redshift | `int2` |
| 2933 | postgres | `int8` | redshift | `int8` |
| 2934 | postgres | `float4` | redshift | `float4` |
| 2935 | postgres | `float8` | redshift | `float8` |
| 2936 | postgres | `bpchar` | redshift | `char` |
| 2937 | postgres | `timestamptz` | redshift | `timestamptz` |
| 2938 | postgres | `timetz` | redshift | `timetz` |
| 2939 | postgres | `varbit` | redshift | `varchar` |
| 2940 | mysql | `bigint` | redshift | `int8` |
| 2941 | mysql | `bigint unsigned` | redshift | `numeric` (20) |
| 2942 | mysql | `int unsigned` | redshift | `int8` |
| 2943 | mysql | `enum` | redshift | `varchar` |
| 2944 | mysql | `set` | redshift | `varchar` |
| 2945 | mysql | `json` | redshift | `super` |

## Six more rows (after the audit)

Changed on the owner's decision after the audit above.

| Row | Source | Type | Target | Was | Now |
|---|---|---|---|---|---|
| 148 | mysql | `decimal` | kinetica | `double` | `decimal` |
| 397 | postgres | `numeric` | kinetica | `double` (17) | `decimal` |
| 1798 | oracle | `number` | kinetica | `double` (17) | `decimal` |
| 413 | postgres | `varchar` | mysql | `text` | `varchar` |
| 904 | postgres | `interval` | oracle | `interval day to second` | `varchar2` (100) |
| 1960 | postgres | `bit` | oracle | `raw` | `varchar2` |

What each of them needs from the generated DDL:

- **Kinetica `decimal`** keeps the precision and scale of the source up to Kinetica's 28 digits.
  A source decimal with more digits is written with 28. A source decimal without a limit
  (Oracle `NUMBER` without a size, Postgres `NUMERIC` without a size) is written as `double`,
  because a Kinetica `DECIMAL` always has a fixed number of digits. The fixed size of 17 the
  two rows carried in `translation_attribute.csv` is removed.
- **MySQL `varchar`** keeps the length of the source. Without a length, or with one longer than
  MySQL accepts (16383), the column is written as `text`. This applies to every source that
  goes to a MySQL `varchar`, not only to Postgres.
- **Oracle `varchar2`** for a Postgres `bit` has the number of bits as its length and holds
  the bits as text ("10110001"); for an `interval` it holds the interval as Postgres writes it.

Not changed, and worth knowing: a Postgres `bit` still goes to Kinetica `int8`, SQL Server `bit`,
BigQuery and Spanner `int64`, Snowflake `binary` and DB2 `blob`. A single bit fits those; a
field of several bits does not (see `V3_DECISIONS.md`, D68).

## Rows added for DuckDB and SQLite (1462, fourth round)

Rows 2946 to 4407. DuckDB and SQLite had no rows at all; they are now source and target
for every database that has rows to and from Postgres (all but `sapiq`).

The rows were not written one by one. DuckDB and SQLite are close to Postgres in their types,
and every other database already has audited rows to and from Postgres, so each new row goes
through Postgres:

- **other → DuckDB**: the Postgres type the other database's type goes to (its existing row),
  then that Postgres type in DuckDB (first table below). Sizes the existing row carries in
  `translation_attribute.csv` are carried over.
- **DuckDB → other**: the Postgres type of the DuckDB type (third table below), then the
  existing row from that Postgres type to the other database.
- **DuckDB ↔ SQLite**: the same, through Postgres on both sides.
- SQLite likewise (second and fourth table).

The four tables below are the hand-written part; they are also exactly the new rows between
Postgres and the two databases.

Not through Postgres, because no row to Postgres exists for them: BigQuery, Snowflake and
SQL Server `geography` / `geometry` (text, like the Postgres geometric types), Kinetica
`UNSIGNED_BIGINT` (a decimal of 20 digits), Redshift `super` (JSON), `bpchar`, `text`,
`varbinary` and `varchar(36)`, SQL Server `numeric(`. One row deliberately differs from the
way through Postgres: MySQL `bit` goes to `boolean` in both, because that is how MySQL's
driver reports `TINYINT(1)`, the usual true/false column (a `BIT` of several bits does not fit
and stops its table with a message).

Choices worth knowing:

- **Text where the value has no counterpart**: Postgres `bit`, `interval`, the geometric and
  network types, `xml` and arrays go to `varchar` (DuckDB) or `text` (SQLite), as they do for
  the other targets since the second round. DuckDB `interval`, `bit`, `struct`, `map`, lists,
  arrays and `union` leave DuckDB as text.
- **DuckDB `hugeint` and `uhugeint` → `numeric(39,0)`, `ubigint` → `numeric(20,0)`**: the full
  range of each. Targets that keep fewer digits (38 on several) cap the size; a value beyond
  that stops its table.
- **SQLite has no exact decimal** (`decimal` there is a floating point number of about 15
  digits), no time zone aware types, no uuid and no JSON type: `timestamptz`, `timetz`,
  `uuid`, `json` go to `text`.
- **SQLite as the source** has rows for the usual declared names; a column declared with any
  other name is translated as the type SQLite treats it as (see `SqliteTypeNames`).

Rows per pair: duckdb → sqlite: 35, sqlite → duckdb: 31; to DuckDB and to SQLite from each
other database as many rows as that database has source types; from DuckDB 35 and from SQLite 31 rows per target.

Checked by copying data: Postgres ↔ DuckDB, MySQL ↔ DuckDB, Postgres ↔ SQLite, MySQL ↔ SQLite,
DuckDB ↔ SQLite (`DuckDbTransferIntegrationTest`, `SqliteTransferIntegrationTest`). The rows
for the other databases come from the same construction and were not run.

### Postgres → DuckDB

| Type | Becomes |
|---|---|
| `character` | `varchar` |
| `character varying` | `varchar` |
| `cidr` | `varchar` |
| `inet` | `varchar` |
| `json` | `json` |
| `macaddr` | `varchar` |
| `macaddr8` | `varchar` |
| `text` | `varchar` |
| `uuid` | `uuid` |
| `varchar` | `varchar` |
| `boolean` | `boolean` |
| `bool` | `boolean` |
| `mpaa_rating` | `varchar` |
| `_text` | `varchar` |
| `tsvector` | `varchar` |
| `bpchar` | `varchar` |
| `interval` | `varchar` |
| `txid_snapshot` | `varchar` |
| `jsonb` | `json` |
| `_numeric` | `varchar` |
| `_interval` | `varchar` |
| `bytea` | `blob` |
| `bit` | `varchar` |
| `bit varying` | `varchar` |
| `int8` | `bigint` |
| `smallint` | `smallint` |
| `smallserial` | `smallint` |
| `serial` | `integer` |
| `integer` | `integer` |
| `int` | `integer` |
| `int4` | `integer` |
| `year` | `integer` |
| `int2` | `smallint` |
| `bigint` | `bigint` |
| `bigserial` | `bigint` |
| `real` | `float` |
| `money` | `decimal` |
| `double precision` | `double` |
| `numeric` | `decimal` |
| `decimal` | `decimal` |
| `date` | `date` |
| `time` | `time` |
| `float8` | `double` |
| `timestamp` | `timestamp` |
| `box` | `varchar` |
| `circle` | `varchar` |
| `polygon` | `varchar` |
| `path` | `varchar` |
| `line` | `varchar` |
| `lseg` | `varchar` |
| `xml` | `varchar` |
| `tsquery` | `varchar` |
| `timestamptz` | `timestamp with time zone` |
| `timetz` | `time with time zone` |
| `varbit` | `varchar` |
| `float4` | `float` |
| `point` | `varchar` |
| `_bool` | `varchar` |
| `_bit` | `varchar` |
| `_box` | `varchar` |
| `_bpchar` | `varchar` |
| `_bytea` | `varchar` |
| `_char` | `varchar` |
| `_cidr` | `varchar` |
| `_circle` | `varchar` |
| `_date` | `varchar` |
| `_float4` | `varchar` |
| `_float8` | `varchar` |
| `_int2` | `varchar` |
| `_int4` | `varchar` |
| `_int8` | `varchar` |
| `_json` | `varchar` |
| `_jsonb` | `varchar` |
| `_line` | `varchar` |
| `_lseg` | `varchar` |
| `_macaddr` | `varchar` |
| `_macaddr8` | `varchar` |
| `_money` | `varchar` |
| `_pg_lsn` | `varchar` |
| `_point` | `varchar` |
| `_polygon` | `varchar` |
| `_time` | `varchar` |
| `_uuid` | `varchar` |
| `_varbit` | `varchar` |
| `_varchar` | `varchar` |
| `_xml` | `varchar` |
| `_timestamp` | `varchar` |
| `_path` | `varchar` |
| `_tsquery` | `varchar` |
| `_tsvector` | `varchar` |
| `_txid_snapshot` | `varchar` |
| `char` | `varchar` |
| `timestamp with time zone` | `timestamp with time zone` |
| `time with time zone` | `time with time zone` |

### Postgres → SQLite

| Type | Becomes |
|---|---|
| `character` | `varchar` |
| `character varying` | `varchar` |
| `cidr` | `text` |
| `inet` | `text` |
| `json` | `text` |
| `macaddr` | `text` |
| `macaddr8` | `text` |
| `text` | `text` |
| `uuid` | `text` |
| `varchar` | `varchar` |
| `boolean` | `boolean` |
| `bool` | `boolean` |
| `mpaa_rating` | `text` |
| `_text` | `text` |
| `tsvector` | `text` |
| `bpchar` | `varchar` |
| `interval` | `text` |
| `txid_snapshot` | `text` |
| `jsonb` | `text` |
| `_numeric` | `text` |
| `_interval` | `text` |
| `bytea` | `blob` |
| `bit` | `text` |
| `bit varying` | `text` |
| `int8` | `bigint` |
| `smallint` | `smallint` |
| `smallserial` | `smallint` |
| `serial` | `integer` |
| `integer` | `integer` |
| `int` | `integer` |
| `int4` | `integer` |
| `year` | `integer` |
| `int2` | `smallint` |
| `bigint` | `bigint` |
| `bigserial` | `bigint` |
| `real` | `real` |
| `money` | `decimal` |
| `double precision` | `double` |
| `numeric` | `decimal` |
| `decimal` | `decimal` |
| `date` | `date` |
| `time` | `time` |
| `float8` | `double` |
| `timestamp` | `timestamp` |
| `box` | `text` |
| `circle` | `text` |
| `polygon` | `text` |
| `path` | `text` |
| `line` | `text` |
| `lseg` | `text` |
| `xml` | `text` |
| `tsquery` | `text` |
| `timestamptz` | `text` |
| `timetz` | `text` |
| `varbit` | `text` |
| `float4` | `real` |
| `point` | `text` |
| `_bool` | `text` |
| `_bit` | `text` |
| `_box` | `text` |
| `_bpchar` | `text` |
| `_bytea` | `text` |
| `_char` | `text` |
| `_cidr` | `text` |
| `_circle` | `text` |
| `_date` | `text` |
| `_float4` | `text` |
| `_float8` | `text` |
| `_int2` | `text` |
| `_int4` | `text` |
| `_int8` | `text` |
| `_json` | `text` |
| `_jsonb` | `text` |
| `_line` | `text` |
| `_lseg` | `text` |
| `_macaddr` | `text` |
| `_macaddr8` | `text` |
| `_money` | `text` |
| `_pg_lsn` | `text` |
| `_point` | `text` |
| `_polygon` | `text` |
| `_time` | `text` |
| `_uuid` | `text` |
| `_varbit` | `text` |
| `_varchar` | `text` |
| `_xml` | `text` |
| `_timestamp` | `text` |
| `_path` | `text` |
| `_tsquery` | `text` |
| `_tsvector` | `text` |
| `_txid_snapshot` | `text` |
| `char` | `varchar` |
| `timestamp with time zone` | `text` |
| `time with time zone` | `text` |

### DuckDB → Postgres

| Type | Becomes |
|---|---|
| `boolean` | `boolean` |
| `tinyint` | `smallint` |
| `smallint` | `smallint` |
| `integer` | `integer` |
| `bigint` | `bigint` |
| `hugeint` | `numeric` |
| `utinyint` | `smallint` |
| `usmallint` | `integer` |
| `uinteger` | `bigint` |
| `ubigint` | `numeric` |
| `uhugeint` | `numeric` |
| `float` | `real` |
| `double` | `double precision` |
| `decimal` | `numeric` |
| `bignum` | `numeric` |
| `varchar` | `varchar` |
| `blob` | `bytea` |
| `date` | `date` |
| `time` | `time` |
| `time with time zone` | `timetz` |
| `timestamp` | `timestamp` |
| `timestamp_s` | `timestamp` |
| `timestamp_ms` | `timestamp` |
| `timestamp_ns` | `timestamp` |
| `timestamp with time zone` | `timestamptz` |
| `interval` | `text` |
| `uuid` | `uuid` |
| `json` | `json` |
| `bit` | `text` |
| `enum` | `varchar` |
| `struct` | `text` |
| `map` | `text` |
| `list` | `text` |
| `array` | `text` |
| `union` | `text` |

### SQLite → Postgres

| Type | Becomes |
|---|---|
| `integer` | `bigint` |
| `int` | `bigint` |
| `bigint` | `bigint` |
| `smallint` | `smallint` |
| `tinyint` | `smallint` |
| `mediumint` | `integer` |
| `int2` | `smallint` |
| `int8` | `bigint` |
| `unsigned big int` | `numeric` |
| `boolean` | `boolean` |
| `text` | `text` |
| `clob` | `text` |
| `varchar` | `varchar` |
| `char` | `char` |
| `character` | `char` |
| `nvarchar` | `varchar` |
| `nchar` | `char` |
| `varying character` | `varchar` |
| `native character` | `char` |
| `real` | `double precision` |
| `double` | `double precision` |
| `double precision` | `double precision` |
| `float` | `double precision` |
| `numeric` | `numeric` |
| `decimal` | `numeric` |
| `date` | `date` |
| `datetime` | `timestamp` |
| `timestamp` | `timestamp` |
| `time` | `time` |
| `blob` | `bytea` |
| `json` | `json` |
