#pragma once
#include "rtsp/db.hpp"
#include <hiredis/hiredis.h>
#include <memory>
#include <stop_token>
namespace rtsp {
void worker_event(Db &db, const Event &event);
class StatusCache {
    redisContext *redis_ = nullptr;
    std::string prefix_;
    void connect();

  public:
    explicit StatusCache(std::string prefix);
    ~StatusCache();
    std::string get(Db &service, const std::string &id);
    void invalidate(const std::string &id);
};
using StreamJob = std::function<void(const std::string &, const std::string &, const std::string &,
                                     const std::string &, std::stop_token)>;
void run_worker(const std::string &role, const StreamJob &job);
bool worker_active(Db &service, StatusCache &cache, const std::string &id,
                   const std::string &generation, std::stop_token stop);
}
