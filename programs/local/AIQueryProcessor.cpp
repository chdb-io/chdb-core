#include "AIQueryProcessor.h"

#include <stdexcept>

AIQueryProcessor::AIQueryProcessor(chdb_connection * connection_, const DB::AIConfiguration & config_)
    : connection(connection_), ai_config(config_)
{
}

AIQueryProcessor::~AIQueryProcessor() = default;

std::string AIQueryProcessor::generateSQL(const std::string &)
{
    /// chdb: TODO(sync) natural language to SQL is lost with upstream's AISQLGenerator (ClickHouse#114043): port it to
    /// AIAgent (src/Client/AI/AIAgent.h), whose tools need the hooks of AIAgentHooks on this connection.
    throw std::runtime_error(
        "AI SQL generation is not available in this build: the SQL generator of ClickHouse it used was replaced by the "
        "interactive AI agent of clickhouse-client");
}
