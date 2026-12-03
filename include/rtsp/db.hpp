#pragma once
#include "rtsp/common.hpp"
#include <libpq-fe.h>
#include <map>
#include <memory>
#include <stdexcept>

namespace rtsp {
class DbError : public std::runtime_error {
  public:
    std::string code;
    explicit DbError(std::string code = {})
        : std::runtime_error("database operation failed: " + code), code(std::move(code)) {}
};
class Result {
    std::unique_ptr<PGresult, decltype(&PQclear)> result_;

  public:
    explicit Result(PGresult *result);
    int rows() const;
    std::string affected() const;
    std::string get(int row, const char *column) const;
    bool null(int row, const char *column) const;
    bool boolean(int row, const char *column) const;
};
class Db {
    std::unique_ptr<PGconn, decltype(&PQfinish)> connection_;
    std::map<std::string, std::string> statements_;

  public:
    explicit Db(const std::string &dsn);
    Db(const Db &) = delete;
    Result exec(const std::string &sql, const std::vector<std::string> &values = {});
};
class Transaction {
    Db &db_;
    bool committed_ = false;

  public:
    explicit Transaction(Db &db);
    ~Transaction();
    void commit();
};
std::string dsn(const char *role);
std::string utc_sql(const std::string &column);
void heartbeat(Db &data, const std::string &source, const std::string &stream_id);
bool accept_event(Db &db, const Event &event);
}
