#include "TableFunctionPython.h"
#include "StoragePython.h"
#include "PandasDataFrame.h"
#include "PyArrowTable.h"
#include "PythonArrowStream.h"
#include "PythonDict.h"
#include "PythonImporter.h"
#include "PythonReader.h"
#include "PythonTableCache.h"
#include "PythonUtils.h"

#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <pybind11/gil.h>
#include <pybind11/pybind11.h>
#include <pybind11/numpy.h>
#include <pybind11/pytypes.h>
#include <Poco/Logger.h>
#include <Common/Exception.h>
#include <Common/FunctionDocumentation.h>
#include <Common/logger_useful.h>

namespace py = pybind11;

using namespace CHDB;

namespace
{

/// The lists of a dict become object arrays holding the same Python objects, without pandas' own inference
/// (which turns bytes into their repr and rounds integers beyond 64 bits), so the analyzer decides every type as it
/// does for an object column. Arrays and Series are kept as they are. The lists holding a str go to `string_columns`.
pybind11::dict listsToObjectArrays(
    const pybind11::dict & columns, std::vector<std::pair<pybind11::object, pybind11::array>> & string_columns)
{
    pybind11::dict result;
    for (auto item : columns)
    {
        if (!PyList_Check(item.second.ptr()))
        {
            result[item.first] = item.second;
            continue;
        }

        auto values = pybind11::reinterpret_borrow<pybind11::list>(item.second);
        const auto rows = static_cast<pybind11::ssize_t>(values.size());
        pybind11::array array(pybind11::dtype("O"), std::vector<pybind11::ssize_t>{rows});
        auto ** data = static_cast<PyObject **>(array.mutable_data());
        bool has_string = false;
        for (pybind11::ssize_t i = 0; i < rows; ++i)
        {
#ifdef Py_GIL_DISABLED
            /// Another thread can change the list while it is copied without the GIL.
            PyObject * value = PyList_GetItemRef(values.ptr(), i);
            if (!value)
                throw pybind11::error_already_set();
#else
            PyObject * value = PyList_GetItem(values.ptr(), i);
            Py_INCREF(value);
#endif
            Py_XDECREF(data[i]);
            data[i] = value;
            has_string = has_string || PyUnicode_Check(value);
        }
        if (has_string)
            string_columns.emplace_back(pybind11::reinterpret_borrow<pybind11::object>(item.first), array);
        result[item.first] = std::move(array);
    }
    return result;
}

}

namespace DB
{

namespace Setting
{
extern const SettingsBool allow_python_table_function;
}

namespace ErrorCodes
{
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int PY_OBJECT_NOT_FOUND;
extern const int PY_EXCEPTION_OCCURED;
extern const int BAD_ARGUMENTS;
extern const int UNKNOWN_FORMAT;
extern const int FUNCTION_NOT_ALLOWED;
}

void TableFunctionPython::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    if (!context->getSettingsRef()[Setting::allow_python_table_function])
        throw Exception(
            ErrorCodes::FUNCTION_NOT_ALLOWED, "Python table function is disabled, because setting 'allow_python_table_function' is set to 0");

    const auto & func_args = ast_function->as<ASTFunction &>();

    if (!func_args.arguments)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Table function 'python' must have arguments.");

    ASTs & args = func_args.arguments->children;

    if (args.size() != 1)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Python table requires 1 argument: PyReader object");

    auto py_reader_arg = evaluateConstantExpressionOrIdentifierAsLiteral(args[0], context);

    try
    {
        // get the py_reader_arg without quotes
        auto py_reader_arg_str = py_reader_arg->as<ASTLiteral &>().value.safeGet<String>();
        LOG_DEBUG(logger, "Python object name: {}", py_reader_arg_str);

        // strip all quotes like '"` if any. eg. 'PyReader' -> PyReader, "PyReader" -> PyReader
        py_reader_arg_str.erase(
            std::remove_if(py_reader_arg_str.begin(), py_reader_arg_str.end(), [](char c) { return c == '\'' || c == '\"' || c == '`'; }),
            py_reader_arg_str.end());

        py::gil_scoped_acquire acquire;
        /// A query context made outside LocalConnection has no cache: report the object as missing instead of crashing.
        auto * table_cache = context->getQueryContext()->getPythonTableCache();
        auto instance = table_cache ? table_cache->getQueryableObj(py_reader_arg_str) : py::none();
        if (instance == nullptr || instance.is_none())
            throw Exception(ErrorCodes::PY_OBJECT_NOT_FOUND,
                            "Python object not found in the Python environment\n"
                            "Ensure that the object is type of PyReader, pandas DataFrame, PyArrow Table/RecordBatch/Dataset,\n"
                            "Polars DataFrame/LazyFrame/Series, or any object exposing __arrow_c_stream__, and is in the "
                            "global or local scope");

        LOG_DEBUG(
            logger,
            "Python object found in Python environment with name: {} type: {}",
            py_reader_arg_str,
            py::str(instance.attr("__class__")).cast<std::string>());

        auto reader = instance.cast<py::object>();
        /// A dict of columns is read as a DataFrame of the same values, so the two inputs follow one set of type
        /// rules. Without pandas it keeps its own, narrower path.
        if (PythonDict::isPythonDict(reader))
        {
            auto & pandas = PythonImporter::ImportCache().pandas;
            auto data_frame = pandas.DataFrame();
            if (data_frame)
            {
                std::vector<std::pair<py::object, py::array>> string_columns;
                reader = data_frame(listsToObjectArrays(reader.cast<py::dict>(), string_columns), py::arg("copy") = false);
                /// pandas 3 turns an object array of strings into its str dtype; such a list stays an object column.
                for (const auto & [name, array] : string_columns)
                {
                    if (py::str(reader[name].attr("dtype")).cast<std::string>() != "object")
                        reader[name] = pandas.Series()(
                            array, py::arg("index") = reader.attr("index"), py::arg("dtype") = "object", py::arg("copy") = false);
                }
            }
        }
        data_source_wrapper = std::make_shared<DataSourceWrapper>(reader);
        is_pandas_df = PandasDataFrame::isPandasDataframe(reader);
    }
    catch (py::error_already_set & e)
    {
        throw Exception(ErrorCodes::PY_EXCEPTION_OCCURED, "Python exception occurred: {}", e.what());
    }
}

StoragePtr TableFunctionPython::executeImpl(
    const ASTPtr & /*ast_function*/,
    ContextPtr context,
    const String & table_name,
    ColumnsDescription /*cached_columns*/,
    bool is_insert_query) const
{
    if (!data_source_wrapper)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Python data source not initialized");

    auto columns = getActualTableStructure(context, is_insert_query);

    std::shared_ptr<StoragePython> storage;
    {
        py::gil_scoped_acquire acquire;
        storage = std::make_shared<StoragePython>(
            StorageID(getDatabaseName(), table_name), columns,
            ConstraintsDescription{}, context, is_pandas_df, std::move(data_source_wrapper));
    }
    storage->startup();
    return storage;
}

ColumnsDescription TableFunctionPython::getActualTableStructure(ContextPtr context, bool /*is_insert_query*/) const
{
    py::gil_scoped_acquire acquire;

    if (!data_source_wrapper)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Python data source not initialized");

    const auto & reader = data_source_wrapper->getDataSource();

    if (is_pandas_df)
    {
        auto * table_cache = context->getQueryContext() ? context->getQueryContext()->getPythonTableCache() : nullptr;
        if (table_cache)
        {
            if (auto meta = table_cache->findValidatedPandasMeta(reader))
            {
                static const bool strict = []
                {
                    const char * env = getenv("CHDB_PANDAS_META_CACHE_STRICT"); // NOLINT(concurrency-mt-unsafe)
                    return env && env[0] == '1';
                }();
                if (strict)
                {
                    auto fresh = PandasDataFrame::getActualTableStructure(*data_source_wrapper, context);
                    if (fresh.toString(false) != meta->schema.toString(false))
                    {
                        LOG_ERROR(
                            logger,
                            "Pandas metadata cache strict check failed, cached schema differs from fresh inference:\n{}\nvs\n{}",
                            meta->schema.toString(false),
                            fresh.toString(false));
                        table_cache->invalidatePandasMeta(reader.ptr());
                        return fresh;
                    }
                }
                return meta->schema;
            }
        }
        auto columns = PandasDataFrame::getActualTableStructure(*data_source_wrapper, context);
        if (table_cache)
            table_cache->storePandasMeta(reader, columns);
        return columns;
    }

    if (PyArrowTable::isPyArrowObject(reader))
        return PyArrowTable::getActualTableStructure(reader, context);

    if (PythonDict::isPythonDict(reader))
        return PythonDict::getActualTableStructure(reader, context);

    if (PythonReader::isPythonReader(reader))
        return PythonReader::getActualTableStructure(reader, context);

    /// Generic Arrow PyCapsule stream protocol (polars DataFrame,
    /// pyarrow.RecordBatchReader, chdb/duckdb results, ...). Checked after the
    /// specialized paths above so pandas / pyarrow.Table keep their optimized
    /// scans (projection & predicate pushdown). The imported stream is parked
    /// on the wrapper and reused by the scan, so the producer's
    /// __arrow_c_stream__ is called only once per query lifecycle -- one-shot
    /// producers cannot export a second stream.
    if (hasArrowCStreamMethod(reader))
    {
        if (!data_source_wrapper->peekCachedArrowStream())
            data_source_wrapper->cacheArrowStream(importArrowCStream(reader));
        return tableStructureFromArrowStream(*data_source_wrapper->peekCachedArrowStream(), context);
    }

    auto schema = PyReader::getSchemaFromPyObj(reader);
    return StoragePython::getTableStructureFromData(schema, context);
}

void registerTableFunctionPython(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionPython>(
        {
            .description = R"(
Passing Pandas DataFrame, Pyarrow Table, Pyarrow RecordBatch, Pyarrow Dataset, Polars DataFrame/LazyFrame/Series,
or any object implementing the Arrow PyCapsule stream protocol (__arrow_c_stream__) to ClickHouse engine.
For any other data structure, you can also create a table interface to a Python data source and reads data
from a PyReader object.
This table function requires a single argument which is the name of the Python object to read from.
)",
            .examples = {{"python", "SELECT * FROM Python(PyReader)", ""}},
            .category = FunctionDocumentation::Category::TableFunction,
        },
        SecretArgumentsSpec{},
        {},
        TableFunctionFactory::Case::Insensitive);
}

}
