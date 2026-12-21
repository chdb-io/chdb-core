#include "ColumnsResult.h"

#include <Columns/ColumnArray.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/castColumn.h>

namespace CHDB
{

using namespace DB;

namespace
{

void setFixed(ColumnView & view, const ColumnPtr & column, chdb_layout layout, size_t width)
{
    view.layout = layout;
    view.value_width = static_cast<uint32_t>(width);
    view.values = column->getRawData().data();
}

void setStrings(ColumnView & view, const ColumnPtr & column)
{
    const auto & strings = assert_cast<const ColumnString &>(*column);
    view.layout = CHDB_LAYOUT_STRING_OFFSETS;
    view.values = strings.getChars().data();
    /// ClickHouse keeps a 0 before the first offset, so the offsets start at 0 as documented.
    view.offsets = strings.getOffsets().data() - 1;
}

/// The text of each value, for a type without a layout of its own.
ColumnPtr textOf(const IColumn & column, const DataTypePtr & type)
{
    const auto serialization = type->getDefaultSerialization();
    const FormatSettings settings;
    auto text = ColumnString::create();
    for (size_t row = 0; row < column.size(); ++row)
    {
        WriteBufferFromOwnString out;
        serialization->serializeText(column, row, out, settings);
        out.finalize();
        text->insertData(out.str().data(), out.str().size());
    }
    return text;
}

/// UUIDs as 16 bytes in the byte order of their text.
ColumnPtr uuidBytes(const IColumn & column)
{
    const auto & uuids = assert_cast<const ColumnUUID &>(column).getData();
    auto bytes = ColumnFixedString::create(16);
    auto & chars = bytes->getChars();
    chars.resize(uuids.size() * 16);
    for (size_t row = 0; row < uuids.size(); ++row)
    {
        const UInt64 high = UUIDHelpers::getHighBytes(uuids[row]);
        const UInt64 low = UUIDHelpers::getLowBytes(uuids[row]);
        for (size_t i = 0; i < 8; ++i)
        {
            chars[row * 16 + i] = static_cast<UInt8>(high >> (56 - 8 * i));
            chars[row * 16 + 8 + i] = static_cast<UInt8>(low >> (56 - 8 * i));
        }
    }
    return bytes;
}

}

std::unique_ptr<ColumnView> ColumnView::build(ColumnPtr column, DataTypePtr type)
{
    auto view = std::make_unique<ColumnView>();
    view->type_name = type->getName();
    column = column->convertToFullIfWrapped();
    view->row_count = column->size();
    view->keep.push_back(column);

    if (type->lowCardinality())
    {
        column = column->convertToFullColumnIfLowCardinality();
        type = removeLowCardinality(type);
        view->keep.push_back(column);
    }
    if (type->isNullable())
    {
        const auto & nullable = assert_cast<const ColumnNullable &>(*column);
        /// The C API promises a byte per row for every Nullable type, so a column without a null map
        /// (which has no NULLs) gets zeros that live as long as the process.
        view->null_map = reinterpret_cast<const uint8_t *>(nullable.getNullMapRawDataOrZeros());
        column = nullable.getNestedColumnPtr();
        type = removeNullable(type);
    }

    if (isBool(type))
    {
        setFixed(*view, column, CHDB_LAYOUT_BOOL8, 1);
        return view;
    }

    switch (WhichDataType(type).idx)
    {
        case TypeIndex::Int8:
        case TypeIndex::Enum8:
            setFixed(*view, column, CHDB_LAYOUT_INT8, 1);
            break;
        case TypeIndex::Int16:
        case TypeIndex::Enum16:
            setFixed(*view, column, CHDB_LAYOUT_INT16, 2);
            break;
        case TypeIndex::Int32:
        case TypeIndex::Date32:
        case TypeIndex::Time:
        case TypeIndex::Decimal32:
            setFixed(*view, column, CHDB_LAYOUT_INT32, 4);
            break;
        case TypeIndex::Int64:
        case TypeIndex::DateTime64:
        case TypeIndex::Time64:
        case TypeIndex::Decimal64:
        case TypeIndex::Interval:
            setFixed(*view, column, CHDB_LAYOUT_INT64, 8);
            break;
        case TypeIndex::UInt8:
            setFixed(*view, column, CHDB_LAYOUT_UINT8, 1);
            break;
        case TypeIndex::UInt16:
        case TypeIndex::Date:
            setFixed(*view, column, CHDB_LAYOUT_UINT16, 2);
            break;
        case TypeIndex::UInt32:
        case TypeIndex::DateTime:
        case TypeIndex::IPv4:
            setFixed(*view, column, CHDB_LAYOUT_UINT32, 4);
            break;
        case TypeIndex::UInt64:
            setFixed(*view, column, CHDB_LAYOUT_UINT64, 8);
            break;
        case TypeIndex::Float32:
            setFixed(*view, column, CHDB_LAYOUT_FLOAT32, 4);
            break;
        case TypeIndex::Float64:
            setFixed(*view, column, CHDB_LAYOUT_FLOAT64, 8);
            break;
        case TypeIndex::Int128:
        case TypeIndex::UInt128:
        case TypeIndex::Decimal128:
        case TypeIndex::IPv6:
            setFixed(*view, column, CHDB_LAYOUT_FIXED_BYTES, 16);
            break;
        case TypeIndex::Int256:
        case TypeIndex::UInt256:
        case TypeIndex::Decimal256:
            setFixed(*view, column, CHDB_LAYOUT_FIXED_BYTES, 32);
            break;
        case TypeIndex::BFloat16:
        {
            auto widened = castColumn({column, type, ""}, make_intrusive<DataTypeFloat32>());
            view->keep.push_back(widened);
            setFixed(*view, widened, CHDB_LAYOUT_FLOAT32, 4);
            break;
        }
        case TypeIndex::UUID:
        {
            auto bytes = uuidBytes(*column);
            view->keep.push_back(bytes);
            setFixed(*view, bytes, CHDB_LAYOUT_FIXED_BYTES, 16);
            break;
        }
        case TypeIndex::FixedString:
            setFixed(*view, column, CHDB_LAYOUT_FIXED_BYTES, assert_cast<const DataTypeFixedString &>(*type).getN());
            break;
        case TypeIndex::String:
            setStrings(*view, column);
            break;
        case TypeIndex::Array:
        {
            const auto & array = assert_cast<const ColumnArray &>(*column);
            view->layout = CHDB_LAYOUT_LIST;
            view->offsets = array.getOffsets().data() - 1;
            view->children.push_back(build(array.getDataPtr(), assert_cast<const DataTypeArray &>(*type).getNestedType()));
            break;
        }
        case TypeIndex::Map:
        {
            /// An Array(Tuple(keys K, values V)) underneath.
            const auto & array = assert_cast<const ColumnMap &>(*column).getNestedColumn();
            const auto & entries_type = assert_cast<const DataTypeArray &>(*assert_cast<const DataTypeMap &>(*type).getNestedType());
            view->layout = CHDB_LAYOUT_LIST;
            view->offsets = array.getOffsets().data() - 1;
            view->children.push_back(build(array.getDataPtr(), entries_type.getNestedType()));
            break;
        }
        case TypeIndex::Tuple:
        {
            const auto & tuple = assert_cast<const ColumnTuple &>(*column);
            const auto & tuple_type = assert_cast<const DataTypeTuple &>(*type);
            view->layout = CHDB_LAYOUT_STRUCT;
            for (size_t i = 0; i < tuple.tupleSize(); ++i)
                view->children.push_back(build(tuple.getColumnPtr(i), tuple_type.getElement(i)));
            if (tuple_type.hasExplicitNames())
                view->child_names = tuple_type.getElementNames();
            break;
        }
        case TypeIndex::Nothing:
        {
            /// Nullable(Nothing): NULLs only.
            auto zeros = ColumnUInt8::create(column->size(), static_cast<UInt8>(0));
            view->keep.push_back(std::move(zeros));
            setFixed(*view, view->keep.back(), CHDB_LAYOUT_UINT8, 1);
            break;
        }
        default:
        {
            auto text = textOf(*column, type);
            view->keep.push_back(text);
            setStrings(*view, text);
            break;
        }
    }
    return view;
}

ColumnsQueryResult::ColumnsQueryResult(ChunkQueryResult & chunk_result)
    : MaterializedQueryResult(
        ResultBuffer(),
        chunk_result.elapsed,
        chunk_result.rows_read,
        chunk_result.bytes_read,
        chunk_result.storage_rows_read,
        chunk_result.storage_bytes_read,
        chunk_result.rows_written,
        chunk_result.bytes_written)
{
    if (!chunk_result.header)
        return;

    const auto & header = chunk_result.header->getColumnsWithTypeAndName();
    for (const auto & column : header)
    {
        column_names.push_back(column.name);
        column_types.push_back(column.type->getName());
    }

    chunks = std::move(chunk_result.chunks);
    for (const auto & chunk : chunks)
    {
        if (chunk.getNumRows() == 0)
            continue;
        std::vector<std::unique_ptr<ColumnView>> views;
        const auto & columns = chunk.getColumns();
        for (size_t i = 0; i < columns.size() && i < header.size(); ++i)
            views.push_back(ColumnView::build(columns[i], header[i].type));
        row_count += chunk.getNumRows();
        chunk_views.push_back(std::move(views));
    }
}

}
