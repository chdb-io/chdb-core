#pragma once

#include "PyBorrowGuard.h"

#include "chdb.h"
#include "ChdbPyType.h"
#include "PybindWrapper.h"
#include "PythonMessage.h"
#include "config.h"

#include <filesystem>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>
#include <IO/Progress.h>

#if USE_CLIENT_AI
#    include <Client/AI/AIConfiguration.h>
namespace DB
{
class AISQLGenerator;
struct AIConfiguration;
}
class AIQueryProcessor;
#endif

namespace py = pybind11;

class __attribute__((visibility("default"))) local_result_wrapper;
class __attribute__((visibility("default"))) database_wrapper;
class __attribute__((visibility("default"))) connection_wrapper;
class __attribute__((visibility("default"))) cursor_wrapper;
class __attribute__((visibility("default"))) memoryview_wrapper;
class __attribute__((visibility("default"))) query_result;
class __attribute__((visibility("default"))) streaming_query_result;
class __attribute__((visibility("default"))) streaming_insert_result;

class database_wrapper : public std::enable_shared_from_this<database_wrapper>
{
private:
    chdb_database db = nullptr;
    mutable std::mutex lifecycle_mutex;
    bool closed = false;
    std::string db_path;
    bool is_memory_db = true;
    bool is_readonly = false;
    std::map<std::string, std::string> default_conn_params;
#if USE_CLIENT_AI
    std::optional<DB::AIConfiguration> ai_config;
#endif

public:
    database_wrapper(const std::string & conn_str, bool read_only);
    ~database_wrapper();

    static std::shared_ptr<database_wrapper> createPython(const std::string & conn_str = ":memory:", bool read_only = false);
    std::shared_ptr<connection_wrapper> connect(const std::string & options_str = "", bool read_only = false);
    void close();
    bool isOpen() const;
    bool needsExitClose() const;
    const std::string & path() const noexcept { return db_path; }
    const std::map<std::string, std::string> & defaultConnectionParams() const noexcept { return default_conn_params; }
    chdb_database snapshotHandle() const;
#if USE_CLIENT_AI
    const std::optional<DB::AIConfiguration> & getAIConfig() const noexcept { return ai_config; }
#endif
};

class connection_wrapper : public std::enable_shared_from_this<connection_wrapper>
{
private:
    chdb_connection * conn = nullptr;
    mutable std::mutex lifecycle_mutex;
    std::condition_variable lifecycle_changed;
    size_t active_operations = 0;
    bool closing = false;
    bool closed = false;
    void finishOperation();
    std::string db_path;
    bool is_memory_db;
    bool is_readonly;
#if USE_PYTHON
    mutable std::mutex callback_mutex;
    py::object progress_callback;
#endif
#if USE_CLIENT_AI
    mutable std::mutex ai_mutex;
    std::unique_ptr<AIQueryProcessor> ai_processor;
    std::optional<DB::AIConfiguration> ai_config;
#endif

public:
    class Operation
    {
    public:
        Operation(const Operation &) = delete;
        Operation & operator=(const Operation &) = delete;
        Operation(Operation &&) = delete;
        ~Operation();

        chdb_connection * cell() const { return cell_; }

    private:
        friend class connection_wrapper;
        Operation(std::shared_ptr<connection_wrapper> owner_, chdb_connection * cell_);
        std::shared_ptr<connection_wrapper> owner;
        chdb_connection * cell_;
        Operation * previous = nullptr;
    };

    explicit connection_wrapper(const std::string & conn_str);
    connection_wrapper(const database_wrapper & db_owner, const std::string & options_str, bool read_only);
    ~connection_wrapper();
    static std::shared_ptr<connection_wrapper> createPython(const std::string & conn_str);
    static std::shared_ptr<connection_wrapper> createFromDatabase(
        const database_wrapper & db_owner, const std::string & options_str, bool read_only);
    static bool closePythonConnectionsAtExit();
    Operation startOperation();
    size_t activeOperationCount() const;
    bool needsExitClose() const;
    bool isOpen() const;
    cursor_wrapper * cursor();
    void commit();
    void close(bool interrupt = false);
    void interrupt() noexcept;
    void register_table(const std::string & name, const py::object & obj);
    void unregister_table(const std::string & name);
    void set_progress_callback(const py::object & callback);
    query_result * query(
        const std::string & query_str,
        const std::string & format = "CSV",
        const py::object & params = py::none(),
        const py::object & tables = py::none());
    py::object query_df(
        const std::string & query_str,
        const py::object & params = py::none(),
        const py::object & tables = py::none());
    py::object query_arrow_reader(
        const std::string & query_str,
        const py::object & params = py::none(),
        const py::object & options = py::none(),
        const py::object & tables = py::none());
    streaming_query_result * send_query_arrow(
        const std::string & query_str,
        const py::object & params = py::none(),
        const py::object & options = py::none(),
        const py::object & tables = py::none());
    py::object streaming_fetch_arrow(streaming_query_result * streaming_result);
    streaming_query_result * send_query(
        const std::string & query_str,
        const std::string & format = "CSV",
        const py::object & params = py::none(),
        const py::object & tables = py::none());
    query_result * streaming_fetch_result(streaming_query_result * streaming_result);
    py::object streaming_fetch_df(streaming_query_result * streaming_result);
    void streaming_cancel_query(streaming_query_result * streaming_result);
    void tryCancelAbandonedStream(chdb_result * stream_result) noexcept;
    /// Streaming INSERT (write side).
    streaming_insert_result * send_insert(const std::string & query_str, const std::string & format = "CSV");
    void insert_append(streaming_insert_result * ins, const py::bytes & data);
    query_result * insert_done(streaming_insert_result * ins);
    void insert_cancel(streaming_insert_result * ins);
    /// Durable-object primitives: the engine builds the BACKUP/RESTORE
    /// statement from the parts, and classifies SQL without running it.
    void backup_database(const std::string & database, const std::string & file_path, const std::string & base_file_path);
    void restore_database(const std::string & database, const std::string & file_path);
    py::dict classify_query(const std::string & sql, const std::string & target_database);
    std::string generate_sql(const std::string & prompt);

    // Move the private methods declarations here
    void requireOpen() const;
    static std::pair<std::string, std::map<std::string, std::string>> parse_connection_string(const std::string & conn_str);
    std::vector<std::string> build_clickhouse_args(const std::string & path, const std::map<std::string, std::string> & params);

#if USE_CLIENT_AI
    static std::optional<DB::AIConfiguration> extractAIParams(std::map<std::string, std::string> & params);
private:
    void applyAIParams(std::map<std::string, std::string> & params);
#endif
};

class local_result_wrapper
{
private:
    chdb_result * result;
    bool keep_buf; // background server mode will handle buf in ClickHouse engine

public:
    local_result_wrapper(chdb_result * result) : result(result), keep_buf(false) { }
    local_result_wrapper(chdb_result * result, bool keep_buf) : result(result), keep_buf(keep_buf) { }
    ~local_result_wrapper()
    {
        /// keep_buf is always false
        chdb_destroy_query_result(result);
    }
    char * data()
    {
        return chdb_result_buffer(result);
    }
    size_t size()
    {
        return chdb_result_length(result);
    }
    py::bytes bytes()
    {
        if (result == nullptr)
        {
            return py::bytes();
        }
        return py::bytes(chdb_result_buffer(result), chdb_result_length(result));
    }
    py::str str()
    {
        if (result == nullptr)
        {
            return py::str();
        }
        return py::str(chdb_result_buffer(result), chdb_result_length(result));
    }
    // Query statistics
    size_t rows_read()
    {
        return chdb_result_rows_read(result);
    }
    size_t bytes_read()
    {
        return chdb_result_bytes_read(result);
    }
    size_t storage_rows_read()
    {
        return chdb_result_storage_rows_read(result);
    }
    size_t storage_bytes_read()
    {
        return chdb_result_storage_bytes_read(result);
    }
    size_t rows_written()
    {
        return chdb_result_rows_written(result);
    }
    size_t bytes_written()
    {
        return chdb_result_bytes_written(result);
    }
    double elapsed()
    {
        return chdb_result_elapsed(result);
    }
    bool has_error()
    {
        return chdb_result_error(result) != nullptr;
    }
    int error_code()
    {
        return chdb_result_error_code(result);
    }
    py::str error_message()
    {
        auto error_message = chdb_result_error(result);
        if (error_message)
        {
            return py::str(CHDB::messageForPython(error_message));
        }
        return py::str();
    }
};

class query_result
{
private:
    std::shared_ptr<local_result_wrapper> result_wrapper;

public:
    query_result(chdb_result * result) : result_wrapper(std::make_shared<local_result_wrapper>(result)) { }
    query_result(chdb_result * result, bool keep_buf) : result_wrapper(std::make_shared<local_result_wrapper>(result, keep_buf)) { }
    ~query_result() = default;
    /// NOT NUL-terminated, and only chdb_result_length() bytes long. Callers must carry
    /// the size: do not hand this pointer to anything that looks for a terminator.
    char * data() { return result_wrapper->data(); }
    py::bytes bytes() { return result_wrapper->bytes(); }
    py::str str() { return result_wrapper->str(); }
    size_t size() { return result_wrapper->size(); }
    size_t rows_read() { return result_wrapper->rows_read(); }
    size_t bytes_read() { return result_wrapper->bytes_read(); }
    size_t storage_rows_read() { return result_wrapper->storage_rows_read(); }
    size_t storage_bytes_read() { return result_wrapper->storage_bytes_read(); }
    size_t rows_written() { return result_wrapper->rows_written(); }
    size_t bytes_written() { return result_wrapper->bytes_written(); }
    double elapsed() { return result_wrapper->elapsed(); }
    bool has_error() { return result_wrapper->has_error(); }
    int error_code() { return result_wrapper->error_code(); }
    py::str error_message() { return result_wrapper->error_message(); }
    memoryview_wrapper * get_memview();
    std::shared_ptr<local_result_wrapper> get_result_wrapper() { return result_wrapper; }
};

class streaming_query_result
{
private:
    chdb_result * result;
    std::weak_ptr<connection_wrapper> owner;

public:
    explicit streaming_query_result(chdb_result * result_) : result(result_) {}
    streaming_query_result(chdb_result * result_, std::weak_ptr<connection_wrapper> owner_)
        : result(result_), owner(std::move(owner_))
    {}
    ~streaming_query_result();
    bool has_error() { return chdb_result_error(result) != nullptr; }
    int error_code() { return chdb_result_error_code(result); }
    py::str error_message()
    {
        auto error_message = chdb_result_error(result);
        if (error_message)
        {
            return py::str(CHDB::messageForPython(error_message));
        }
        return py::str();
    }
    chdb_result * get_result() { return result; }
};

/// Python-side handle for a streaming INSERT (write-side dual of
/// streaming_query_result). Owns the chdb_insert_stream and destroys it on GC.
class streaming_insert_result
{
private:
    chdb_insert_stream stream;

public:
    streaming_insert_result(chdb_insert_stream stream_) : stream(stream_) {}
    ~streaming_insert_result()
    {
        chdb_destroy_insert_stream(stream);
    }
    bool has_error() { return chdb_stream_insert_error(stream) != nullptr; }
    py::str error_message()
    {
        auto msg = chdb_stream_insert_error(stream);
        if (msg)
        {
            return py::str(CHDB::messageForPython(msg));
        }
        return py::str();
    }
    chdb_insert_stream get_stream() { return stream; }
};

class memoryview_wrapper
{
private:
    std::shared_ptr<local_result_wrapper> result_wrapper;

public:
    explicit memoryview_wrapper(std::shared_ptr<local_result_wrapper> result) : result_wrapper(result)
    {
        // std::cerr << "memoryview_wrapper::memoryview_wrapper" << this->result->bytes() << std::endl;
    }
    ~memoryview_wrapper() = default;

    size_t size()
    {
        if (result_wrapper == nullptr)
        {
            return 0;
        }
        return result_wrapper->size();
    }

    py::bytes bytes() { return result_wrapper->bytes(); }

    void release() { }

    py::memoryview view()
    {
        if (result_wrapper != nullptr)
        {
            return py::memoryview(py::memoryview::from_memory(result_wrapper->data(), result_wrapper->size(), true));
        }
        else
        {
            return py::memoryview(py::memoryview::from_memory(nullptr, 0, true));
        }
    }
};

class cursor_wrapper
{
private:
    std::shared_ptr<connection_wrapper> conn;
    mutable std::mutex cursor_mutex;
    std::shared_ptr<local_result_wrapper> current_result;

    std::shared_ptr<local_result_wrapper> snapshot_result() const
    {
        std::lock_guard<std::mutex> lock(cursor_mutex);
        return current_result;
    }

    void release_result()
    {
        std::shared_ptr<local_result_wrapper> old_result;
        {
            std::lock_guard<std::mutex> lock(cursor_mutex);
            old_result = std::move(current_result);
        }
        old_result.reset();
    }

public:
    explicit cursor_wrapper(std::shared_ptr<connection_wrapper> connection) : conn(std::move(connection)), current_result(nullptr) { }

    ~cursor_wrapper() { release_result(); }

    void execute(const std::string & query_str);

    void commit()
    {
        // do nothing
    }

    void close() { release_result(); }

    void interrupt() { conn->interrupt(); }

    py::memoryview get_memview()
    {
        conn->requireOpen();
        auto res = snapshot_result();
        if (res == nullptr)
        {
            return py::memoryview(py::memoryview::from_memory(nullptr, 0, true));
        }
        return py::memoryview(py::memoryview::from_memory(res->data(), res->size(), true));
    }

    size_t data_size()
    {
        conn->requireOpen();
        auto res = snapshot_result();
        return res ? res->size() : 0;
    }

    size_t rows_read()
    {
        conn->requireOpen();
        auto res = snapshot_result();
        return res ? res->rows_read() : 0;
    }

    size_t bytes_read()
    {
        conn->requireOpen();
        auto res = snapshot_result();
        return res ? res->bytes_read() : 0;
    }

    size_t storage_rows_read()
    {
        conn->requireOpen();
        auto res = snapshot_result();
        return res ? res->storage_rows_read() : 0;
    }

    size_t storage_bytes_read()
    {
        conn->requireOpen();
        auto res = snapshot_result();
        return res ? res->storage_bytes_read() : 0;
    }

    double elapsed()
    {
        conn->requireOpen();
        auto res = snapshot_result();
        return res ? res->elapsed() : 0.0;
    }

    bool has_error()
    {
        conn->requireOpen();
        auto res = snapshot_result();
        return res ? res->has_error() : false;
    }

    int error_code()
    {
        conn->requireOpen();
        auto res = snapshot_result();
        return res ? res->error_code() : 0;
    }

    py::str error_message()
    {
        conn->requireOpen();
        auto res = snapshot_result();
        return res ? res->error_message() : py::str();
    }
};
