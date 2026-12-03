#include "rtsp/db.hpp"
namespace rtsp {
Result::Result(PGresult *r) : result_(r, PQclear) {
    if (!r || (PQresultStatus(r) != PGRES_TUPLES_OK && PQresultStatus(r) != PGRES_COMMAND_OK)) {
        const char *code = r ? PQresultErrorField(r, PG_DIAG_SQLSTATE) : nullptr;
        throw DbError(code ? code : "");
    }
}
int Result::rows() const {
    return PQntuples(result_.get());
}
std::string Result::affected() const {
    const char *count = PQcmdTuples(result_.get());
    return count && *count ? count : "0";
}
std::string Result::get(int row, const char *column) const {
    const int field = PQfnumber(result_.get(), column);
    if (row < 0 || row >= rows() || field < 0)
        throw std::out_of_range("invalid result field");
    return PQgetvalue(result_.get(), row, field);
}
bool Result::null(int row, const char *column) const {
    const int field = PQfnumber(result_.get(), column);
    if (row < 0 || row >= rows() || field < 0)
        throw std::out_of_range("invalid result field");
    return PQgetisnull(result_.get(), row, field);
}
bool Result::boolean(int row, const char *column) const {
    return get(row, column) == "t";
}
Db::Db(const std::string &dsn) : connection_(PQconnectdb(dsn.c_str()), PQfinish) {
    if (!connection_ || PQstatus(connection_.get()) != CONNECTION_OK)
        throw DbError();
    exec("SET TIME ZONE 'UTC'");
    exec("SET statement_timeout = '15s'");
    exec("SET lock_timeout = '10s'");
}
Result Db::exec(const std::string &sql, const std::vector<std::string> &values) {
    debug("db query");
    auto found = statements_.find(sql);
    if (found == statements_.end()) {
        const auto name = "q" + std::to_string(statements_.size());
        Result prepared(PQprepare(connection_.get(), name.c_str(), sql.c_str(),
                                  static_cast<int>(values.size()), nullptr));
        found = statements_.emplace(sql, name).first;
    }
    std::vector<const char *> args;
    for (const auto &value : values)
        args.push_back(value.c_str());
    Result result(PQexecPrepared(connection_.get(), found->second.c_str(),
                                 static_cast<int>(args.size()), args.data(), nullptr, nullptr, 0));
    info("Выполнен запрос к БД: количество_полученных_записей=" + std::to_string(result.rows()) +
         ", количество_обработанных_записей=" + result.affected());
    return result;
}
Transaction::Transaction(Db &db) : db_(db) {
    db_.exec("BEGIN");
}
Transaction::~Transaction() {
    if (!committed_) {
        try {
            db_.exec("ROLLBACK");
        } catch (...) {
        }
    }
}
void Transaction::commit() {
    db_.exec("COMMIT");
    committed_ = true;
}
std::string dsn(const char *role) {
    const auto key = std::string(role) + "_DB_DSN";
    const auto value = env(key.c_str());
    if (value.empty())
        throw std::invalid_argument("missing database setting: " + key);
    return value;
}
std::string utc_sql(const std::string &column) {
    return "to_char(" + column + " AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')";
}
void heartbeat(Db &data, const std::string &source, const std::string &stream_id) {
    data.exec("INSERT INTO heartbeat_outbox(source,stream_id) VALUES($1,$2)", {source, stream_id});
}
bool accept_event(Db &db, const Event &event) {
    return db.exec("INSERT INTO event_inbox(event_id) VALUES($1) ON CONFLICT DO NOTHING RETURNING "
                   "event_id",
                   {event.id})
               .rows() != 0;
}
}
