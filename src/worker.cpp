#include "rtsp/worker.hpp"
#include "rtsp/kafka.hpp"
#include <map>
#include <thread>
namespace rtsp {
void worker_event(Db &db, const Event &event) {
    Transaction tx(db);
    if (!accept_event(db, event)) {
        tx.commit();
        return;
    }
    // Stop creates a tombstone, preventing an older delayed startup from resurrecting a stream.
    if (event.type == "init_shutdown") {
        db.exec("INSERT INTO stream(id,name,url,status,last_event_at) "
                "VALUES($1::uuid,$1::text,'','inactive',$2) ON CONFLICT(id) DO UPDATE SET "
                "status='inactive',last_event_at=excluded.last_event_at,updated_at=now() WHERE "
                "stream.last_event_at<=excluded.last_event_at",
                {event.stream_id, timestamp(event.created_at)});
    } else {
        db.exec(
            "INSERT INTO stream(id,name,url,status,last_event_at) VALUES($1,$2,$3,'active',$4) ON "
            "CONFLICT(id) DO UPDATE SET name=CASE WHEN stream.status='inactive' THEN excluded.name "
            "ELSE stream.name END,url=CASE WHEN stream.status='inactive' THEN excluded.url ELSE "
            "stream.url END,generation=stream.generation+CASE WHEN stream.status='inactive' THEN 1 "
            "ELSE 0 END,status='active',last_event_at=excluded.last_event_at,updated_at=now() "
            "WHERE stream.last_event_at<excluded.last_event_at",
            {event.stream_id, event.name, event.url, timestamp(event.created_at)});
    }
    tx.commit();
}
StatusCache::StatusCache(std::string prefix) : prefix_(std::move(prefix)) {
}
StatusCache::~StatusCache() {
    if (redis_)
        redisFree(redis_);
}
void StatusCache::connect() {
    if (redis_ && !redis_->err)
        return;
    if (redis_)
        redisFree(redis_);
    timeval timeout{1, 0};
    redis_ = redisConnectWithTimeout(env("REDIS_HOST", "redis").c_str(),
                                     env_int("REDIS_PORT", 6379, 1, 65535), timeout);
    if (redis_ && !redis_->err)
        redisSetTimeout(redis_, timeout);
}
std::string StatusCache::get(Db &db, const std::string &id) {
    connect();
    const auto key = prefix_ + ":" + id;
    if (redis_ && !redis_->err) {
        auto *result = static_cast<redisReply *>(redisCommand(redis_, "GET %s", key.c_str()));
        std::unique_ptr<redisReply, decltype(&freeReplyObject)> holder(result, freeReplyObject);
        if (result && result->type == REDIS_REPLY_STRING)
            return std::string(result->str, result->len);
    }
    auto rows =
        db.exec("SELECT status || ':' || generation::text AS state FROM stream WHERE id=$1", {id});
    auto state = rows.rows() ? rows.get(0, "state") : "inactive:0";
    if (redis_ && !redis_->err) {
        auto *result = redisCommand(redis_, "SETEX %s %d %s", key.c_str(),
                                    env_int("STATUS_CACHE_TTL_SECONDS", 30), state.c_str());
        if (result)
            freeReplyObject(result);
    }
    return state;
}
void StatusCache::invalidate(const std::string &id) {
    connect();
    if (redis_ && !redis_->err) {
        auto *reply = redisCommand(redis_, "DEL %s", (prefix_ + ":" + id).c_str());
        if (reply)
            freeReplyObject(reply);
    }
}
bool worker_active(Db &db, StatusCache &cache, const std::string &id, const std::string &generation,
                   std::stop_token stop) {
    return !stop.stop_requested() && running && cache.get(db, id) == "active:" + generation;
}
void run_worker(const std::string &role, const StreamJob &job) {
    auto service_dsn = dsn("SERVICE");
    Db service(service_dsn);
    Consumer events(role, {"event"});
    StatusCache cache(role);
    struct Job {
        std::shared_ptr<std::atomic_bool> finished;
        std::jthread thread;
        std::string generation;
    };
    std::map<std::string, Job> jobs;
    auto next_sync = std::chrono::steady_clock::now();
    while (pause_for(std::chrono::milliseconds(1))) {
        if (auto message = events.poll())
            events.process(message.get(), [&](const auto &, const Json &body) {
                auto event = Event::parse(body);
                worker_event(service, event);
                cache.invalidate(event.stream_id);
            });
        if (std::chrono::steady_clock::now() < next_sync)
            continue;
        next_sync = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        auto rows = service.exec("SELECT id,url,generation FROM stream WHERE status='active'");
        std::map<std::string, std::pair<std::string, std::string>> active;
        for (int i = 0; i < rows.rows(); ++i)
            active.emplace(rows.get(i, "id"),
                           std::make_pair(rows.get(i, "url"), rows.get(i, "generation")));
        for (auto it = jobs.begin(); it != jobs.end();) {
            if (!active.contains(it->first) || active.at(it->first).second != it->second.generation)
                it->second.thread.request_stop();
            if (*it->second.finished)
                it = jobs.erase(it);
            else
                ++it;
        }
        for (const auto &[id, settings] : active) {
            if (jobs.contains(id))
                continue;
            auto finished = std::make_shared<std::atomic_bool>(false);
            std::jthread thread([=](std::stop_token stop) {
                try {
                    Db lease(service_dsn);
                    if (lease
                            .exec("SELECT pg_try_advisory_lock(hashtextextended($1,0)) AS locked",
                                  {id})
                            .boolean(0, "locked")) {
                        debug("stream job started");
                        // Hold lease connection for the entire job; competing replicas cannot own
                        // this stream.
                        job(service_dsn, id, settings.first, settings.second, stop);
                    }
                } catch (const std::exception &) {
                    error("Завершена задача потока из-за ошибки: количество_задач=1");
                }
                *finished = true;
            });
            jobs.emplace(id, Job{finished, std::move(thread), settings.second});
        }
    }
    for (auto &[id, job] : jobs)
        job.thread.request_stop();
}
}
