# Column ABI for host data frames

The Host Columns section of [`chdb.h`](../programs/local/chdb.h) lets a binding exchange table data with chDB as
plain column memory, without Arrow libraries and without Arrow structs. `chdb.h` holds the declarations and the
exact contract; this document explains the design and maps R and Julia onto it.

- **Input.** `chdb_register_table()` registers columns that live in the host's memory (an R `data.frame`, a Julia
  `DataFrame`) as a temporary table of the connection, which SQL reads by name: `SELECT ... FROM sales`. The host
  describes its memory as it is, in one `chdb_column_source` per column:
  - R's `NA_integer_` is a null sentinel;
  - R's `Date` is a double counting days;
  - a factor is 1-based codes into its levels;
  - a Julia `Date` counts days from year 0.

  chDB reads that memory straight into ClickHouse columns when a query scans the table.
- **Output.** `chdb_query_columns_n()` keeps a query's result in memory as ClickHouse columns. A `chdb_column` view
  exposes each column's buffers in a documented layout: values, offsets, a null map and child columns. The
  binding builds R vectors or Julia vectors from them.

The engine stays host-neutral: no R or Julia code or header enters libchdb. Host conventions are plain fields (a
sentinel value, an epoch offset, a code base), so the same ABI serves any language.

## Goals and non-goals

Goals:

- Query host data frames and read results as columns without an intermediate format.
- One ABI for every binding, callable from C glue (R), `ccall` (Julia), cgo, Rust, Node-API and P/Invoke.
- Stable: additive changes only, with ownership, lifetime and threading stated for every pointer.

Non-goals:

- **Replacing the Arrow C Data API.** It stays for Arrow producers and consumers (pyarrow, polars, Arrow.jl,
  nanoarrow).
- **Zero copies into the engine.** ClickHouse columns own their memory, so a scan copies the host's values into
  ClickHouse columns once. Output can be zero-copy where the host can wrap foreign memory (Julia), and is one copy
  where it cannot (R).
- **Calling host runtimes from the engine**, as the Python build does with the GIL. R's C API may only be called
  on R's main thread, and Julia's runtime does not mix well with engine threads. Every host-runtime call stays in
  the binding.

## Prior art

| Source | What this design takes from it |
| --- | --- |
| SQLite: `sqlite3_bind_*` with destructor arguments, `sqlite3_column_*` | Borrowed memory released through an explicit destructor; accessors that never allocate and never fail on valid handles |
| DuckDB C API: `duckdb_vector_get_data` / `_get_validity`, list and struct children, data chunks; `duckdb_register` | Column views with child columns, chunked results, registrations scoped to a connection and read by name |
| Arrow C Data Interface | The physical layouts: fixed-width values, offsets, validity bitmaps. Not its structs or type system |
| Win32 `cbSize`, Vulkan `sType`, chDB's `chdb_scalar_function_options` | Input structs versioned by size |
| chDB's `chdb_arrow_register_table`, `chdb_create_scalar_function` | `destroy(user_data)` called exactly once; a `chdb_result` that carries the error message |

## Design rules

1. **Host-neutral.** libchdb knows memory layouts, never host types. Host conventions become fields:
   - null sentinels and NaN-as-NULL;
   - time units with an epoch offset;
   - dictionary code bases.
2. **Describe, do not convert.** The host passes its memory as it is. Conversion happens once, in the engine,
   directly into ClickHouse columns.
3. **Opaque handles for what chDB owns, versioned structs for what the caller describes.** No engine internals
   cross the ABI. Output layouts are a contract: chDB hands out its own buffers when they already match it, and
   builds the documented layout when they do not.
4. **Every pointer has a stated owner and lifetime.** Input is borrowed until `destroy`. Output is valid until the
   result is destroyed.
5. **Fixed-width ABI types.** Enum values travel as `uint32_t` fields, as in `chdb_query_analysis_v1`. Enums are
   append-only and never renumbered; struct fields are only appended. `chdb_column_source` is 128 bytes without
   implicit padding, so a mirrored struct in another language lines up.
6. **Fail early, with a message.** A descriptor that does not add up fails registration with an error naming the
   column and the problem, never later in a scan thread. chDB never interprets a value under a NULL: any bits may
   be there, as the Date32 fix in chdb-core#360 showed is needed.
7. **Threads stated per function.** Callbacks may run on engine threads and must not call into chDB.
8. **Additive versioning.** New capabilities are new symbols, found with `dlsym`, recorded in the
   [`bindings.md`](../bindings.md) inventory.
9. **Consistent with `chdb.h`.** The same naming, `_n` variants with explicit lengths, and the same `chdb_result`
   error carrier.

## Input

### Registering

```c
int32_t ages[3] = {31, INT32_MIN, 45};            /* an R integer vector; INT32_MIN is NA */
chdb_column_source age = {0};
age.struct_size = sizeof(age);
age.name = "age";
age.layout = CHDB_LAYOUT_INT32;
age.values = ages;
age.null_encoding = CHDB_NULLS_SENTINEL;
age.null_sentinel = INT32_MIN;                     /* the column becomes Nullable(Int32) */

const chdb_column_source * columns[] = {&age};
chdb_result * r = chdb_register_table(conn, "people", columns, 1, 3, user_data, destroy);
/* chdb_result_error(r) is NULL on success; SELECT avg(age) FROM people */
chdb_destroy_query_result(r);
```

The array holds pointers to the descriptors rather than the descriptors themselves, so that versioning by size
works. In an array of structs, a newer engine would have to step by the caller's `struct_size`.

### Types and conversions

`type` names the ClickHouse type the column gets. Without it, chDB picks the layout's own:

| Layout | Default type |
| --- | --- |
| `INT8` … `UINT64`, `FLOAT32`, `FLOAT64` | the type of the same width: `Int8` … `UInt64`, `Float32`, `Float64` |
| `BOOL8`, `BITS` | `Bool` |
| `FIXED_BYTES` | `FixedString(value_width)` |
| `STRING_OFFSETS`, `STRING_VIEWS` | `String` |
| `DICTIONARY` | `LowCardinality(String)` |

With a null encoding other than `NONE`, the default becomes `Nullable(T)`, and `LowCardinality(Nullable(String))`
for a dictionary. An explicit `type` must then be `Nullable` too.

With an explicit `type`, values convert as `CAST` does, except that a value which does not fit is an error, not a
wrapped value. This is the rule `chdb_create_scalar_function` already uses for results. Four cases convert
differently:

- **Date and time types** (`Date`, `Date32`, `DateTime`, `DateTime64`, `Time`, `Time64`) need a `time_unit`.
  - A value counts `time_unit`s from `epoch_offset`, so `value - epoch_offset` units after 1970-01-01 00:00:00
    UTC. An R `Date` is days with offset 0; a Julia `Date` is days with offset `Dates.value(Date(1970))`.
  - A float value rounds to the nearest unit of the type, and down to the day for `Date` and `Date32`. An R
    `POSIXct` holding 1.2345678 seconds becomes `DateTime64(6)` 1.234568.
  - An integer in a finer unit than the type's rounds down.
  - The time zone comes from the type, e.g. `DateTime64(6, 'Asia/Shanghai')`.
- **`Bool`** takes any number: 0 is false, anything else true. R's logical is `INT32` with sentinel `INT32_MIN`.
- **`Nullable(Nothing)`** takes any layout whose rows are all NULL, such as Julia's `Vector{Missing}`.
- **`DICTIONARY`**: code `c` is dictionary entry `c - code_base`, and a code outside the dictionary is an error.
  With `SENTINEL`, the sentinel code is NULL. The column then converts from `String`; the default type is
  `LowCardinality(String)`.

Strings are bytes. ClickHouse functions expect UTF-8, so a binding passes UTF-8 and converts other encodings
itself. For R, that happens on the main thread, with `Rf_translateCharUTF8`.

### Checks

Registration fails with a message naming the column when:

- the connection is closed, or the name is empty or already a temporary table of the connection;
- there are no columns, column names repeat, `struct_size` is smaller than this version's, or `reserved` is not 0;
- the layout does not suit `type`:
  - a date or time type needs a `time_unit` and numbers;
  - a `time_unit` needs a date or time type;
  - every other conversion must exist (checked by casting no rows);
- the null encoding does not suit the layout:
  - `NAN` only for floats;
  - `SENTINEL` only for integers and dictionary codes;
  - `NULL_POINTER` only for string views;
  - `type` must be `Nullable` when the encoding is not `NONE`;
- a pointer the layout needs is NULL while `row_count` is above 0, or values, codes, offsets or lengths are not
  aligned for their width;
- a dictionary is missing, is not strings without NULLs, or its `code_layout` is not an integer layout.

What chDB cannot check without reading every row fails the query reading it, with the column's name, not the
process:

- decreasing offsets;
- a NULL pointer with a length;
- a dictionary code out of range;
- a date or time outside its type's range;
- a value that does not fit the type.

chDB never reads outside the ranges the descriptors define. Buffers smaller than they claim are the one error it
cannot detect.

### Scans

A scan converts the rows of each column it needs, block by block, into ClickHouse columns. Threads take ranges of
rows, because host memory is random access, so the caller does not split the table into batches. Conversion costs
one pass per column:

- a copy when the layout matches the type;
- a loop when it does not (a sentinel, NaN, a time unit, string views, dictionary codes, a cast).

`SELECT count()` answers from the row count without a scan. Rows come back in no particular order without
`ORDER BY`, as for any table.

### Lifetime

The table is a temporary table of the connection's session, so other connections do not see it. Like any
temporary table, it hides a table of the current database with the same name from unqualified references.

chDB borrows every buffer the descriptors point to until it calls `destroy(user_data)`: exactly once, after the
table is gone and every scan reading it has finished. The table goes with `chdb_unregister_table()`, `DROP TABLE`,
or the connection closing. `destroy` may run on an engine thread and must not call into chDB. A binding whose
queries on a connection run one at a time may pass NULL and free its data after unregistering. A failed
registration calls nothing and keeps nothing.

## Output

`chdb_query_columns_n()` returns a `chdb_result` without a buffer, whose result set comes in chunks of rows.
`chdb_result_column_count/name/type` describe the columns as for every result; `chdb_result_row_count()` gives the
rows of all chunks, so that a binding can allocate its vectors once. `chdb_result_column(result, chunk, col)` gives
a view, and child views reach nested types.

| ClickHouse type | Layout | Values |
| --- | --- | --- |
| `Int8` … `Int64`, `UInt8` … `UInt64` | `INT8` … `UINT64` | the integers |
| `Int128`, `UInt128`, `Int256`, `UInt256` | `FIXED_BYTES` (16 or 32) | little-endian two's complement |
| `Float32`, `Float64` | `FLOAT32`, `FLOAT64` | IEEE 754 |
| `BFloat16` | `FLOAT32` | widened |
| `Bool` | `BOOL8` | 0 or 1 |
| `Decimal(P, S)`, P up to 9 or 18 | `INT32`, `INT64` | the value times 10^S |
| `Decimal(P, S)`, P up to 38 or 76 | `FIXED_BYTES` (16 or 32) | the value times 10^S, little-endian |
| `Date` | `UINT16` | days since 1970-01-01 |
| `Date32` | `INT32` | days since 1970-01-01 |
| `DateTime` | `UINT32` | seconds since 1970-01-01 00:00:00 UTC; the time zone is in the type |
| `DateTime64(P)` | `INT64` | units of 10^-P seconds since 1970-01-01 00:00:00 UTC |
| `Time`, `Time64(P)` | `INT32`, `INT64` | seconds, or units of 10^-P seconds |
| `Interval*` | `INT64` | the count of the interval's unit |
| `Enum8`, `Enum16` | `INT8`, `INT16` | the codes; the labels are in the type |
| `UUID` | `FIXED_BYTES` (16) | the byte order of its text |
| `IPv4` | `UINT32` | the address as a number |
| `IPv6` | `FIXED_BYTES` (16) | network byte order |
| `String` | `STRING_OFFSETS` | bytes, not NUL-terminated |
| `FixedString(N)` | `FIXED_BYTES` (N) | N bytes per row, padded with NULs |
| `Nullable(T)` | as `T` | plus a null map of one byte per row, 1 for NULL |
| `LowCardinality(T)` | as `T` | materialized |
| `Array(T)` | `LIST` | offsets into child 0 |
| `Tuple(...)` | `STRUCT` | one child per element, named for a named Tuple |
| `Map(K, V)` | `LIST` | child 0 is a `STRUCT` of `keys` and `values` |
| `Nullable(Nothing)` | `UINT8` | zeros under a null map of ones |
| `JSON`, `Dynamic`, `Variant`, `AggregateFunction`, others | `STRING_OFFSETS` | each value's text, as `toString` gives it; `chdb_column_type` keeps the real type |

chDB hands out its own buffers where they have this layout already: numbers, dates, strings, null maps and
offsets. It builds the layout once per view, kept by the result, where its internal representation differs: UUID,
BFloat16, LowCardinality, `Nullable(Nothing)` and the text of other types. Values under a NULL are unspecified
but well-formed.

## Threads and errors

| Function | Thread safety | Errors |
| --- | --- | --- |
| `chdb_register_table`, `chdb_unregister_table` | any thread; serialized with the connection's queries | a message in the returned `chdb_result` |
| `destroy(user_data)` | any thread, an engine thread included; must not call into chDB | none |
| `chdb_query_columns_n` and `_with_params_n` | as `chdb_query_n` | `chdb_result_error` |
| `chdb_result_row_count`, `_chunk_count`, `_column`, `chdb_column_*` | any thread, concurrently, while the result lives | NULL or 0 for out-of-range indexes and NULL handles |

## Host mappings

### R, in the chdb-r C glue, on R's main thread

| R vector | Layout | NULLs | Type |
| --- | --- | --- | --- |
| integer | `INT32`, `INTEGER(x)` | `SENTINEL` `INT32_MIN` | `Nullable(Int32)` |
| double | `FLOAT64`, `REAL(x)` | `NAN` | `Nullable(Float64)` |
| logical | `INT32`, `LOGICAL(x)` | `SENTINEL` `INT32_MIN` | `Nullable(Bool)` |
| character | `STRING_VIEWS`: pointer and length arrays built from `CHAR(STRING_ELT(x, i))` | `NULL_POINTER` for `NA_STRING` | `Nullable(String)` |
| factor | `DICTIONARY`, codes `INT32`, `code_base` 1, levels as `STRING_VIEWS` | `SENTINEL` `INT32_MIN` | `LowCardinality(Nullable(String))` |
| Date | `FLOAT64`, or `INT32` when stored as integer; `DAYS`, offset 0 | `NAN`, or `SENTINEL` | `Nullable(Date32)` |
| POSIXct | `FLOAT64`, `SECONDS`, offset 0 | `NAN` | `Nullable(DateTime64(6, '<tzone>'))` |
| bit64::integer64 | `INT64` over the `REAL(x)` memory | `SENTINEL` `INT64_MIN` | `Nullable(Int64)` |

Notes:

- **Main thread.** The glue calls `DATAPTR` (which expands ALTREP vectors such as `1:n`), `STRING_ELT` and
  `Rf_translateCharUTF8` on the main thread before registering. No engine thread ever touches an R object.
- **Strings.** They cost a pointer and a length per row. The bytes themselves are not copied.
- **NaN versus NA.** `NAN` treats R's `NaN` as NULL as well as `NA`, which is what `is.na` does. To keep `NaN` as
  a float NaN, the glue builds a `NULL_BYTES` map from `R_IsNA` instead.
- **Results** are copied into R vectors: values; a null map turned into `NA`; strings through
  `mkCharLenCE(..., CE_UTF8)`. Date and time types are scaled to `Date` and `POSIXct` with the column's `tzone`.

### Julia, in ChDB.jl, through `ccall`

| Julia column | Layout | NULLs | Type |
| --- | --- | --- | --- |
| `Vector{T}`, T an integer or float type | the same width, `pointer(v)` | `NONE` | T |
| `Vector{Bool}` | `BOOL8` | `NONE` | `Bool` |
| `BitVector` | `BITS`, `pointer(v.chunks)` | `NONE` | `Bool` |
| strings (`String`, `SubString{String}`) | `STRING_VIEWS` from `pointer(s)` and `ncodeunits(s)` | `NULL_POINTER` for `missing` | `String` |
| `Vector{Date}` | `INT64`, `DAYS`, offset `Dates.value(Date(1970))` | | `Date32` |
| `Vector{DateTime}` | `INT64`, `MILLISECONDS`, offset `Dates.value(DateTime(1970))` | | `DateTime64(3, 'UTC')` |
| `Vector{Union{Missing, T}}` | as T | `NULL_BYTES` from `ismissing` | `Nullable(T)` |
| Pooled or categorical strings | `DICTIONARY` over `DataAPI.refarray` and `refpool` | `SENTINEL` for the missing ref | `LowCardinality(String)` |

Notes:

- **Missing values.** The memory layout of `Vector{Union{Missing, T}}` is not public Julia API, so the binding
  passes a plain copy of its values next to the null map.
- **Other string types.** Inline strings (InlineStrings.jl, which CSV.jl uses) have no pointer of their own, so the
  binding converts them to `String` first.
- **Vectors changed while registered.** A resized vector moves its memory, so the binding must keep registered
  vectors unchanged, or copy them.
- **Results.** A column without NULLs whose layout matches a Julia element type is wrapped without a copy, with
  `unsafe_wrap(Array, ptr, n)`; the binding keeps the result alive until every wrapped vector is collected. Other
  columns are built into Julia vectors.

## Relation to the Arrow API

| | Arrow C Data API | Host column ABI |
| --- | --- | --- |
| Binding needs | an Arrow library or its own Arrow structs | only `chdb.h` |
| Host memory passed | converted to Arrow layouts first (validity bitmaps, date32, offsets) | as it is: sentinels, NaN, epoch offsets, string views, 1-based codes |
| Input batching | the caller splits batches | the engine takes ranges of rows |
| SQL reference | `arrowstream('name')`, process-wide | `FROM name`, per connection |
| Result types | Arrow types, plus `chdb_result_column_type` to recover DateTime, Enum, UUID and others | ClickHouse types and layouts directly |
| Lifetime | `release` callbacks, `destroy` | `destroy`; results valid until destroyed |

Both stay. Arrow serves the Arrow ecosystem; this ABI serves host data frames.

## Alternatives considered

- **An R build and a Julia build of libchdb**, like the Python build. Rejected:
  - each one is another 700 MB engine build per platform;
  - R has no GIL, so engine threads could not call R anyway;
  - the work moves into the binding either way.
- **Callback table functions**, like DuckDB's `duckdb_create_table_function`. Rejected: engine threads would call
  the host to fill chunks, which R cannot serve and Julia only through thread adoption. Borrowing the memory up
  front gets the same result without callbacks into the host.
- **Builder functions instead of a descriptor struct**, SQLite and DuckDB style. Viable, but rejected to match
  `chdb_scalar_function_options` and to keep registration one atomic call.
- **A process-wide name read through a table function**, like `arrowstream('name')`. Rejected for a name the
  connection owns: it is what DuckDB's `duckdb_register`, Spark's temporary views and polars' `SQLContext` do,
  and closing the connection cleans up without bookkeeping in the binding.

## Implementation

- **Input** (`programs/local/HostColumns.{h,cpp}`).
  - `HostColumn` checks a descriptor and converts rows into a ClickHouse column. Casts use
    `castColumnAccurateSkipNulls`, so rows under NULLs never reach a conversion.
  - `HostTable` holds the columns and calls `destroy` when the last reference goes.
  - `StorageHostColumns` is a read-only storage whose sources read ranges of rows. `ChdbClient` adds it to the
    session context as a temporary table through `TemporaryTableHolder`.
- **The last query's context.** Every query context copies the session's temporary tables, and `LocalConnection`
  used to keep the last one until the next query, which kept a dropped table alive until then. The Python build
  already released it after every query with `resetQueryContext()`; libchdb builds now do too. Unregistering also
  releases a finished stream's context.
- **Output** (`programs/local/ColumnsResult.{h,cpp}`).
  - Runs the query in chunk-collect mode, like `chdb_query_arrow`, and keeps the chunks.
  - Builds the views when the query returns, so concurrent readers need no lock.
  - `ColumnString` keeps a 0 before its first offset (`offsets[-1]`), so string and array offsets need no copy.
- **C API** (`programs/local/chdb-columns.cpp`), exported by both export lists and kept linked by `chdb.cpp`.

## Tests

`examples/chdbHostColumnsTest.c`, run by `examples/runHostColumnsTest.sh` in the four wheel workflows, covers:

- **Input:**
  - R's and Julia's columns, every layout and null encoding;
  - time units with epoch offsets and float rounding;
  - dictionaries with code bases and sentinels;
  - garbage under NULLs (`INT32_MIN`, NaN, a dangling string pointer);
  - conversions to explicit types, and the errors found at query time;
  - 3 million rows read in parallel ranges, and an empty table;
  - every registration check with its message;
  - `destroy` on unregistering, on `DROP TABLE` and on closing the connection, and the connection scope.
- **Output:**
  - the layout of every type in the table above, nested types included;
  - several chunks, empty and DDL results, parameters, NULL handles;
  - a host table queried back as columns;
  - views read from four threads at once.
