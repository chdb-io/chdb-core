#include "HostColumns.h"

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/castColumn.h>
#include <Processors/ISource.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/StorageSnapshot.h>

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <type_traits>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}
}

namespace CHDB
{

using namespace DB;

namespace
{

bool isIntegerLayout(chdb_layout layout)
{
    return layout >= CHDB_LAYOUT_INT8 && layout <= CHDB_LAYOUT_UINT64;
}

bool isFloatLayout(chdb_layout layout)
{
    return layout == CHDB_LAYOUT_FLOAT32 || layout == CHDB_LAYOUT_FLOAT64;
}

bool isNumberLayout(chdb_layout layout)
{
    return isIntegerLayout(layout) || isFloatLayout(layout);
}

bool isStringLayout(chdb_layout layout)
{
    return layout == CHDB_LAYOUT_STRING_OFFSETS || layout == CHDB_LAYOUT_STRING_VIEWS;
}

const char * layoutName(chdb_layout layout)
{
    switch (layout)
    {
        case CHDB_LAYOUT_INT8: return "INT8";
        case CHDB_LAYOUT_INT16: return "INT16";
        case CHDB_LAYOUT_INT32: return "INT32";
        case CHDB_LAYOUT_INT64: return "INT64";
        case CHDB_LAYOUT_UINT8: return "UINT8";
        case CHDB_LAYOUT_UINT16: return "UINT16";
        case CHDB_LAYOUT_UINT32: return "UINT32";
        case CHDB_LAYOUT_UINT64: return "UINT64";
        case CHDB_LAYOUT_FLOAT32: return "FLOAT32";
        case CHDB_LAYOUT_FLOAT64: return "FLOAT64";
        case CHDB_LAYOUT_BOOL8: return "BOOL8";
        case CHDB_LAYOUT_BITS: return "BITS";
        case CHDB_LAYOUT_FIXED_BYTES: return "FIXED_BYTES";
        case CHDB_LAYOUT_STRING_OFFSETS: return "STRING_OFFSETS";
        case CHDB_LAYOUT_STRING_VIEWS: return "STRING_VIEWS";
        case CHDB_LAYOUT_DICTIONARY: return "DICTIONARY";
        case CHDB_LAYOUT_LIST: return "LIST";
        case CHDB_LAYOUT_STRUCT: return "STRUCT";
        case CHDB_LAYOUT_UNSUPPORTED: break;
    }
    return "UNSUPPORTED";
}

/// Calls f with a value of the C type of a number layout, for its type.
template <typename F>
decltype(auto) withNumberType(chdb_layout layout, F && f)
{
    switch (layout)
    {
        case CHDB_LAYOUT_INT8: return f(Int8{});
        case CHDB_LAYOUT_INT16: return f(Int16{});
        case CHDB_LAYOUT_INT32: return f(Int32{});
        case CHDB_LAYOUT_INT64: return f(Int64{});
        case CHDB_LAYOUT_UINT8: return f(UInt8{});
        case CHDB_LAYOUT_UINT16: return f(UInt16{});
        case CHDB_LAYOUT_UINT32: return f(UInt32{});
        case CHDB_LAYOUT_UINT64: return f(UInt64{});
        case CHDB_LAYOUT_FLOAT32: return f(Float32{});
        default: return f(Float64{});
    }
}

size_t numberWidth(chdb_layout layout)
{
    return withNumberType(layout, [](auto value) { return sizeof(value); });
}

/// What a layout reads as before any conversion.
DataTypePtr layoutDataType(chdb_layout layout, size_t value_width)
{
    switch (layout)
    {
        case CHDB_LAYOUT_INT8: return std::make_shared<DataTypeInt8>();
        case CHDB_LAYOUT_INT16: return std::make_shared<DataTypeInt16>();
        case CHDB_LAYOUT_INT32: return std::make_shared<DataTypeInt32>();
        case CHDB_LAYOUT_INT64: return std::make_shared<DataTypeInt64>();
        case CHDB_LAYOUT_UINT8: return std::make_shared<DataTypeUInt8>();
        case CHDB_LAYOUT_UINT16: return std::make_shared<DataTypeUInt16>();
        case CHDB_LAYOUT_UINT32: return std::make_shared<DataTypeUInt32>();
        case CHDB_LAYOUT_UINT64: return std::make_shared<DataTypeUInt64>();
        case CHDB_LAYOUT_FLOAT32: return std::make_shared<DataTypeFloat32>();
        case CHDB_LAYOUT_FLOAT64: return std::make_shared<DataTypeFloat64>();
        case CHDB_LAYOUT_BOOL8:
        case CHDB_LAYOUT_BITS: return DataTypeFactory::instance().get("Bool");
        case CHDB_LAYOUT_FIXED_BYTES: return std::make_shared<DataTypeFixedString>(value_width);
        default: return std::make_shared<DataTypeString>();
    }
}

bool isTimeType(const DataTypePtr & type)
{
    WhichDataType which(type);
    return which.isDate() || which.isDate32() || which.isDateTime() || which.isDateTime64() || which.isTime() || which.isTime64();
}

/// Nanoseconds in one time_unit.
Int64 unitNanoseconds(chdb_time_unit unit)
{
    switch (unit)
    {
        case CHDB_TIME_DAYS: return 86'400'000'000'000;
        case CHDB_TIME_SECONDS: return 1'000'000'000;
        case CHDB_TIME_MILLISECONDS: return 1'000'000;
        case CHDB_TIME_MICROSECONDS: return 1'000;
        default: return 1;
    }
}

bool isAligned(const void * pointer, size_t alignment)
{
    return reinterpret_cast<uintptr_t>(pointer) % alignment == 0;
}

__int128 floorDiv(__int128 a, __int128 b)
{
    __int128 q = a / b;
    if ((a % b != 0) && ((a < 0) != (b < 0)))
        --q;
    return q;
}

}

HostColumn::HostColumn(const chdb_column_source & source, uint64_t row_count)
    : name(source.name ? source.name : "")
    , layout(static_cast<chdb_layout>(source.layout))
    , value_width(source.value_width)
    , values(source.values)
    , offsets(source.offsets)
    , lengths(source.lengths)
    , null_encoding(static_cast<chdb_null_encoding>(source.null_encoding))
    , nulls(source.nulls)
    , null_bit_offset(source.null_bit_offset)
    , null_sentinel(source.null_sentinel)
    , time_unit(static_cast<chdb_time_unit>(source.time_unit))
    , epoch_offset(source.epoch_offset)
    , code_layout(static_cast<chdb_layout>(source.code_layout))
    , code_base(source.code_base)
{
    if (name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A column has no name");
    if (source.reserved != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': reserved is {}, not 0", name, source.reserved);
    if (source.layout < CHDB_LAYOUT_INT8 || source.layout > CHDB_LAYOUT_DICTIONARY)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': layout {} is not one a host column can have", name, source.layout);
    if (source.null_encoding > CHDB_NULLS_NULL_POINTER)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': null encoding {} is unknown", name, source.null_encoding);
    if (source.time_unit > CHDB_TIME_NANOSECONDS)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': time unit {} is unknown", name, source.time_unit);

    const bool has_rows = row_count > 0;
    const chdb_layout value_layout = layout == CHDB_LAYOUT_DICTIONARY ? code_layout : layout;

    /// The null encoding must suit the layout.
    switch (null_encoding)
    {
        case CHDB_NULLS_NONE:
            break;
        case CHDB_NULLS_NULL_BYTES:
        case CHDB_NULLS_VALIDITY_BITS:
            if (has_rows && !nulls)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': its null encoding needs nulls", name);
            if (null_bit_offset < 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': null_bit_offset is negative", name);
            break;
        case CHDB_NULLS_SENTINEL:
            if (!isIntegerLayout(value_layout))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Column '{}': a null sentinel needs integer values or dictionary codes, not {}", name, layoutName(layout));
            break;
        case CHDB_NULLS_NAN:
            if (!isFloatLayout(layout))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': NaN as NULL needs FLOAT32 or FLOAT64 values, not {}", name, layoutName(layout));
            break;
        case CHDB_NULLS_NULL_POINTER:
            if (layout != CHDB_LAYOUT_STRING_VIEWS)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': NULL pointers as NULL need STRING_VIEWS, not {}", name, layoutName(layout));
            break;
    }

    /// The pointers the layout reads, and their alignment.
    if (has_rows && !values)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': values is NULL", name);
    switch (layout)
    {
        case CHDB_LAYOUT_FIXED_BYTES:
            if (value_width == 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': FIXED_BYTES needs a value_width", name);
            break;
        case CHDB_LAYOUT_STRING_OFFSETS:
            if (has_rows && !offsets)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': STRING_OFFSETS needs offsets", name);
            if (!isAligned(offsets, alignof(int64_t)))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': offsets are not aligned to 8 bytes", name);
            if (offsets && (offsets[0] < 0 || offsets[row_count] < offsets[0]))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': offsets run from {} to {}", name, offsets[0], offsets[row_count]);
            break;
        case CHDB_LAYOUT_STRING_VIEWS:
            if (has_rows && !lengths)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': STRING_VIEWS needs lengths", name);
            if (!isAligned(values, alignof(const char *)) || !isAligned(lengths, alignof(int64_t)))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': string pointers or lengths are not aligned", name);
            break;
        case CHDB_LAYOUT_DICTIONARY:
            if (!isIntegerLayout(code_layout))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': dictionary codes need an integer code_layout, not {}", name, layoutName(code_layout));
            if (!isAligned(values, numberWidth(code_layout)))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': codes are not aligned to their width", name);
            break;
        default:
            if (isNumberLayout(layout) && !isAligned(values, numberWidth(layout)))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': values are not aligned to their width", name);
            break;
    }

    if (layout == CHDB_LAYOUT_DICTIONARY)
    {
        if (!source.dictionary)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': DICTIONARY needs a dictionary", name);
        if (source.dictionary->struct_size < sizeof(chdb_column_source))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': the dictionary's struct_size is {}, smaller than the {} of chdb_column_source",
                name, source.dictionary->struct_size, sizeof(chdb_column_source));
        /// A newer caller's struct may be larger: read the fields this engine knows.
        chdb_column_source entries;
        std::memcpy(&entries, source.dictionary, sizeof(entries));
        if (!isStringLayout(static_cast<chdb_layout>(entries.layout)) || entries.null_encoding != CHDB_NULLS_NONE
            || (entries.type && std::strcmp(entries.type, "String") != 0))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': the dictionary must be strings without NULLs", name);
        const String entries_name = name + ".dictionary";
        entries.name = entries_name.c_str();
        HostColumn dictionary_column(entries, source.dictionary_size);
        dictionary = dictionary_column.read(0, source.dictionary_size);
    }

    /// The type the column becomes.
    if (source.type)
    {
        try
        {
            type = DataTypeFactory::instance().get(source.type);
        }
        catch (const Exception & e)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': {}", name, e.message());
        }
    }
    else
    {
        type = layout == CHDB_LAYOUT_DICTIONARY ? std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeString>())
                                                : layoutDataType(layout, value_width);
        if (null_encoding != CHDB_NULLS_NONE)
            type = layout == CHDB_LAYOUT_DICTIONARY
                ? std::make_shared<DataTypeLowCardinality>(makeNullable(std::make_shared<DataTypeString>()))
                : makeNullable(type);
    }
    if (null_encoding != CHDB_NULLS_NONE && !isNullableOrLowCardinalityNullable(type))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Column '{}': type {} cannot hold the NULLs its null encoding marks; make it Nullable", name, type->getName());

    const DataTypePtr base = removeNullable(type);
    if (type->isNullable() && WhichDataType(base).isNothing())
    {
        /// A column of NULLs only, whatever the layout holds.
        if (null_encoding == CHDB_NULLS_NONE)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': Nullable(Nothing) needs a null encoding", name);
        conversion = Conversion::Nothing;
    }
    else if (time_unit != CHDB_TIME_NONE)
    {
        if (!isTimeType(base))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': a time unit needs a date or time type, not {}", name, type->getName());
        if (!isNumberLayout(layout))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': a date or time takes numbers, not {}", name, layoutName(layout));
        conversion = Conversion::Time;
    }
    else if (isTimeType(base) && isNumberLayout(layout))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': {} from {} needs a time unit", name, type->getName(), layoutName(layout));
    else if (isBool(base) && isNumberLayout(layout))
        conversion = Conversion::Bool;
    else
    {
        layout_type = layoutDataType(layout, value_width);
        if (null_encoding != CHDB_NULLS_NONE)
            layout_type = makeNullable(layout_type);
        /// Casting no rows checks the conversion exists.
        try
        {
            if (!layout_type->equals(*type))
                castColumnAccurate({layout_type->createColumn(), layout_type, name}, type);
        }
        catch (const Exception & e)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': {} does not convert to {}: {}",
                name, layoutName(layout), type->getName(), e.message());
        }
    }
}

bool HostColumn::isNull(size_t row) const
{
    switch (null_encoding)
    {
        case CHDB_NULLS_NONE:
            return false;
        case CHDB_NULLS_NULL_BYTES:
            return nulls[row] != 0;
        case CHDB_NULLS_VALIDITY_BITS:
        {
            const uint64_t bit = static_cast<uint64_t>(null_bit_offset) + row;
            return ((nulls[bit / 8] >> (bit % 8)) & 1) == 0;
        }
        case CHDB_NULLS_SENTINEL:
            return withNumberType(layout == CHDB_LAYOUT_DICTIONARY ? code_layout : layout, [&](auto tag)
            {
                using T = decltype(tag);
                if constexpr (std::is_integral_v<T>)
                    return static_cast<Int64>(static_cast<const T *>(values)[row]) == null_sentinel;
                else
                    return false;
            });
        case CHDB_NULLS_NAN:
            return layout == CHDB_LAYOUT_FLOAT32 ? std::isnan(static_cast<const Float32 *>(values)[row])
                                                 : std::isnan(static_cast<const Float64 *>(values)[row]);
        case CHDB_NULLS_NULL_POINTER:
            return static_cast<const char * const *>(values)[row] == nullptr;
    }
    return false;
}

ColumnPtr HostColumn::readNullMap(size_t begin, size_t end) const
{
    if (null_encoding == CHDB_NULLS_NONE)
        return nullptr;
    auto null_map = ColumnUInt8::create(end - begin);
    auto & data = null_map->getData();
    for (size_t row = begin; row < end; ++row)
        data[row - begin] = isNull(row);
    return null_map;
}

ColumnPtr HostColumn::read(size_t begin, size_t end) const
{
    try
    {
        return readRows(begin, end);
    }
    catch (Exception & e)
    {
        e.addMessage("while reading column '{}' of a registered table", name);
        throw;
    }
}

ColumnPtr HostColumn::readRows(size_t begin, size_t end) const
{
    ColumnPtr null_map = readNullMap(begin, end);
    switch (conversion)
    {
        case Conversion::Time:
            return readTimes(begin, end, null_map);
        case Conversion::Bool:
            return readBools(begin, end, null_map);
        case Conversion::Nothing:
            return readNothing(begin, end, null_map);
        case Conversion::Cast:
            break;
    }

    ColumnPtr column = readValues(begin, end, null_map);
    if (null_map)
        column = ColumnNullable::create(column, null_map);
    if (layout_type->equals(*type))
        return column;
    if (null_map && type->isNullable())
    {
        /// Convert the rows that are not NULL, and keep the null map.
        auto nested = castColumnAccurateSkipNulls({column, layout_type, name}, removeNullable(type));
        return ColumnNullable::create(nested, null_map);
    }
    return castColumnAccurate({column, layout_type, name}, type);
}

ColumnPtr HostColumn::readValues(size_t begin, size_t end, const ColumnPtr & null_map) const
{
    const size_t rows = end - begin;
    const UInt8 * is_null = null_map ? assert_cast<const ColumnUInt8 &>(*null_map).getData().data() : nullptr;

    if (isNumberLayout(layout))
    {
        return withNumberType(layout, [&](auto tag) -> ColumnPtr
        {
            using T = decltype(tag);
            auto column = ColumnVector<T>::create(rows);
            auto & data = column->getData();
            if (rows)
                std::memcpy(data.data(), static_cast<const T *>(values) + begin, rows * sizeof(T));
            /// Zero the slots under NULLs, so that no conversion sees what they held.
            if (is_null)
                for (size_t i = 0; i < rows; ++i)
                    if (is_null[i])
                        data[i] = T{};
            return column;
        });
    }

    switch (layout)
    {
        case CHDB_LAYOUT_BOOL8:
        case CHDB_LAYOUT_BITS:
        {
            auto column = ColumnUInt8::create(rows);
            auto & data = column->getData();
            const auto * bytes = static_cast<const UInt8 *>(values);
            for (size_t i = 0; i < rows; ++i)
            {
                const size_t row = begin + i;
                const bool value = layout == CHDB_LAYOUT_BOOL8 ? bytes[row] != 0 : ((bytes[row / 8] >> (row % 8)) & 1) != 0;
                data[i] = (is_null && is_null[i]) ? 0 : value;
            }
            return column;
        }
        case CHDB_LAYOUT_FIXED_BYTES:
        {
            auto column = ColumnFixedString::create(value_width);
            auto & chars = column->getChars();
            chars.resize(rows * value_width);
            if (rows)
                std::memcpy(chars.data(), static_cast<const UInt8 *>(values) + begin * value_width, rows * value_width);
            if (is_null)
                for (size_t i = 0; i < rows; ++i)
                    if (is_null[i])
                        std::memset(chars.data() + i * value_width, 0, value_width);
            return column;
        }
        case CHDB_LAYOUT_STRING_OFFSETS:
        case CHDB_LAYOUT_STRING_VIEWS:
        case CHDB_LAYOUT_DICTIONARY:
            break;
        default:
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': layout {} cannot be read", name, layoutName(layout));
    }

    /// Strings: the bytes of each row that is not NULL; a NULL row is empty.
    auto column = ColumnString::create();
    auto & chars = column->getChars();
    auto & column_offsets = column->getOffsets();
    column_offsets.resize(rows);

    const auto * dictionary_strings = dictionary ? &assert_cast<const ColumnString &>(*dictionary) : nullptr;
    auto string_at = [&](size_t i) -> std::string_view
    {
        if (is_null && is_null[i])
            return {};
        const size_t row = begin + i;
        if (layout == CHDB_LAYOUT_STRING_OFFSETS)
        {
            const Int64 start = offsets[row];
            const Int64 stop = offsets[row + 1];
            if (stop < start)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Column '{}': offsets decrease at row {}", name, row);
            return {static_cast<const char *>(values) + start, static_cast<size_t>(stop - start)};
        }
        if (layout == CHDB_LAYOUT_STRING_VIEWS)
        {
            const char * pointer = static_cast<const char * const *>(values)[row];
            const Int64 length = lengths[row];
            if (length < 0 || (!pointer && length > 0))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Column '{}': row {} has a NULL pointer or a negative length", name, row);
            return {pointer, static_cast<size_t>(length)};
        }
        const Int64 code = withNumberType(code_layout, [&](auto tag) -> Int64
        {
            using T = decltype(tag);
            return static_cast<Int64>(static_cast<const T *>(values)[row]);
        });
        const Int64 entry = code - code_base;
        if (entry < 0 || static_cast<UInt64>(entry) >= dictionary_strings->size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Column '{}': code {} at row {} is outside the dictionary's {} entries",
                name, code, row, dictionary_strings->size());
        return dictionary_strings->getDataAt(static_cast<size_t>(entry));
    };

    size_t bytes = 0;
    for (size_t i = 0; i < rows; ++i)
        bytes += string_at(i).size();
    chars.resize(bytes);
    size_t position = 0;
    for (size_t i = 0; i < rows; ++i)
    {
        const auto value = string_at(i);
        if (!value.empty())
            std::memcpy(chars.data() + position, value.data(), value.size());
        position += value.size();
        column_offsets[i] = position;
    }
    return column;
}

ColumnPtr HostColumn::readTimes(size_t begin, size_t end, const ColumnPtr & null_map) const
{
    const size_t rows = end - begin;
    const UInt8 * is_null = null_map ? assert_cast<const ColumnUInt8 &>(*null_map).getData().data() : nullptr;
    const DataTypePtr base = removeNullable(type);
    const WhichDataType which(base);

    /// The type's unit in nanoseconds, and its range in that unit.
    Int64 tick = 1'000'000'000;
    bool floor_floats = false;
    __int128 min_value = std::numeric_limits<Int64>::min();
    __int128 max_value = std::numeric_limits<Int64>::max();
    if (which.isDate() || which.isDate32())
    {
        tick = unitNanoseconds(CHDB_TIME_DAYS);
        floor_floats = true;
        min_value = which.isDate() ? 0 : DATE_LUT_MIN_EXTEND_DAY_NUM;
        max_value = which.isDate() ? DATE_LUT_MAX_DAY_NUM : DATE_LUT_MAX_EXTEND_DAY_NUM;
    }
    else if (which.isDateTime())
    {
        min_value = 0;
        max_value = std::numeric_limits<UInt32>::max();
    }
    else if (which.isTime())
    {
        min_value = std::numeric_limits<Int32>::min();
        max_value = std::numeric_limits<Int32>::max();
    }
    else
    {
        const UInt32 scale = which.isDateTime64() ? assert_cast<const DataTypeDateTime64 &>(*base).getScale()
                                                  : assert_cast<const DataTypeTime64 &>(*base).getScale();
        tick = 1;
        for (UInt32 i = scale; i < 9; ++i)
            tick *= 10;
        if (scale > 9)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column '{}': {} is finer than a nanosecond", name, base->getName());
    }
    const Int64 unit = unitNanoseconds(time_unit);

    std::vector<Int64> ticks(rows);
    for (size_t i = 0; i < rows; ++i)
    {
        if (is_null && is_null[i])
            continue;
        const size_t row = begin + i;
        __int128 value = 0;
        const bool in_range = withNumberType(layout, [&](auto tag)
        {
            using T = decltype(tag);
            const T raw = static_cast<const T *>(values)[row];
            if constexpr (std::is_floating_point_v<T>)
            {
                const double units = static_cast<double>(raw) - static_cast<double>(epoch_offset);
                const double scaled = units * (static_cast<double>(unit) / static_cast<double>(tick));
                const double rounded = floor_floats ? std::floor(scaled) : std::nearbyint(scaled);
                if (!(rounded >= static_cast<double>(min_value) && rounded <= static_cast<double>(max_value)))
                    return false;
                value = static_cast<__int128>(rounded);
                return true;
            }
            else
            {
                const __int128 units = static_cast<__int128>(raw) - epoch_offset;
                value = floorDiv(units * unit, tick);
                return value >= min_value && value <= max_value;
            }
        });
        if (!in_range)
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                "Column '{}': the value at row {} is outside the range of {}", name, row, base->getName());
        ticks[i] = static_cast<Int64>(value);
    }

    MutableColumnPtr column = base->createColumn();
    auto fill = [&](auto & data)
    {
        data.resize(rows);
        for (size_t i = 0; i < rows; ++i)
            data[i] = static_cast<std::decay_t<decltype(data[i])>>(ticks[i]);
    };
    if (which.isDate())
        fill(assert_cast<ColumnUInt16 &>(*column).getData());
    else if (which.isDate32() || which.isTime())
        fill(assert_cast<ColumnInt32 &>(*column).getData());
    else if (which.isDateTime())
        fill(assert_cast<ColumnUInt32 &>(*column).getData());
    else if (which.isDateTime64())
        fill(assert_cast<ColumnDecimal<DateTime64> &>(*column).getData());
    else
        fill(assert_cast<ColumnDecimal<Time64> &>(*column).getData());

    if (!null_map)
        return column;
    return ColumnNullable::create(std::move(column), null_map);
}

ColumnPtr HostColumn::readBools(size_t begin, size_t end, const ColumnPtr & null_map) const
{
    const size_t rows = end - begin;
    const UInt8 * is_null = null_map ? assert_cast<const ColumnUInt8 &>(*null_map).getData().data() : nullptr;
    auto column = ColumnUInt8::create(rows);
    auto & data = column->getData();
    withNumberType(layout, [&](auto tag)
    {
        using T = decltype(tag);
        const T * source = static_cast<const T *>(values) + begin;
        for (size_t i = 0; i < rows; ++i)
            data[i] = (is_null && is_null[i]) ? 0 : source[i] != T{};
        return 0;
    });
    if (!null_map)
        return column;
    return ColumnNullable::create(std::move(column), null_map);
}

ColumnPtr HostColumn::readNothing(size_t begin, size_t end, const ColumnPtr & null_map) const
{
    const auto & is_null = assert_cast<const ColumnUInt8 &>(*null_map).getData();
    for (size_t i = 0; i < is_null.size(); ++i)
        if (!is_null[i])
            throw Exception(ErrorCodes::INCORRECT_DATA, "Column '{}': row {} is not NULL, but Nullable(Nothing) holds only NULLs", name, begin + i);
    return ColumnNullable::create(ColumnNothing::create(end - begin), null_map);
}

HostTable::HostTable(std::vector<HostColumn> columns_, uint64_t row_count_, void * user_data_, void (*destroy_)(void *))
    : columns(std::move(columns_))
    , row_count(row_count_)
    , user_data(user_data_)
    , destroy(destroy_)
{
}

HostTable::~HostTable()
{
    if (destroy)
        destroy(user_data);
}

}

namespace DB
{

namespace
{

/// Reads rows [begin, end) of a registered table, block by block.
class HostColumnsSource final : public ISource
{
public:
    HostColumnsSource(
        SharedHeader header, CHDB::HostTablePtr table_, std::vector<size_t> indexes_, size_t begin, size_t end_, size_t max_block_size_)
        : ISource(std::move(header))
        , table(std::move(table_))
        , indexes(std::move(indexes_))
        , position(begin)
        , end(end_)
        , max_block_size(max_block_size_)
    {
    }

    String getName() const override { return "HostColumns"; }

protected:
    Chunk generate() override
    {
        if (position >= end)
            return {};
        const size_t stop = std::min(end, position + max_block_size);
        Columns columns;
        columns.reserve(indexes.size());
        for (size_t index : indexes)
            columns.push_back(table->getColumns()[index].read(position, stop));
        const size_t rows = stop - position;
        position = stop;
        return Chunk(std::move(columns), rows);
    }

private:
    CHDB::HostTablePtr table;
    std::vector<size_t> indexes;
    size_t position;
    size_t end;
    size_t max_block_size;
};

}

StorageHostColumns::StorageHostColumns(const StorageID & table_id, CHDB::HostTablePtr table_)
    : IStorage(table_id)
    , table(std::move(table_))
{
    NamesAndTypesList columns;
    for (const auto & column : table->getColumns())
        columns.emplace_back(column.getName(), column.getType());
    StorageInMemoryMetadata metadata;
    metadata.setColumns(ColumnsDescription(columns));
    setInMemoryMetadata(metadata);
}

Pipe StorageHostColumns::read(
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & /*query_info*/,
    ContextPtr /*context*/,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t num_streams)
{
    storage_snapshot->check(column_names);
    auto header = std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(column_names));

    const auto & columns = table->getColumns();
    std::vector<size_t> indexes;
    indexes.reserve(column_names.size());
    for (const auto & column_name : column_names)
        for (size_t i = 0; i < columns.size(); ++i)
            if (columns[i].getName() == column_name)
                indexes.push_back(i);

    /// Threads take ranges of rows, as many as there are blocks to read and streams to read them.
    const size_t rows = table->getRowCount();
    max_block_size = std::max<size_t>(max_block_size, 1);
    const size_t streams = std::clamp<size_t>((rows + max_block_size - 1) / max_block_size, 1, std::max<size_t>(num_streams, 1));
    Pipes pipes;
    for (size_t stream = 0; stream < streams; ++stream)
        pipes.emplace_back(std::make_shared<HostColumnsSource>(
            header, table, indexes, rows * stream / streams, rows * (stream + 1) / streams, max_block_size));
    return Pipe::unitePipes(std::move(pipes));
}

}
