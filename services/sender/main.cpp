#include "rtsp/db.hpp"
#include "rtsp/kafka.hpp"
#include <thread>
using namespace rtsp;
namespace {
void dispatch(const std::string &source, const std::string &kind) {
    while (running) {
        try {
            Db db(dsn(source == "api"            ? "API"
                      : source == "orchestrator" ? "ORCHESTRATOR"
                                                 : "DATA"));
            Producer producer;
            while (running) {
                Transaction tx(db);
                const bool frames = kind == "frame", events = kind == "event";
                const std::string table = frames   ? "frame_outbox"
                                          : events ? "event_outbox"
                                                   : "heartbeat_outbox";
                const std::string flag = frames ? "is_sent_inference" : "is_sent";
                const std::string query =
                    frames
                        ? "SELECT o.id,f.id AS "
                          "frame_id,f.stream_id,encode(f.preprocessed_data,'base64') AS data," +
                              utc_sql("o.created_at") +
                              " AS time FROM frame_outbox o JOIN frame f ON f.id=o.frame_id WHERE "
                              "NOT o.is_sent_inference ORDER BY o.id LIMIT 50 FOR UPDATE OF o SKIP "
                              "LOCKED"
                        : "SELECT *," + utc_sql("created_at") + " AS time FROM " + table +
                              " WHERE NOT " + flag + " ORDER BY id LIMIT 50 FOR UPDATE SKIP LOCKED";
                if (!db.exec("SELECT pg_try_advisory_xact_lock(hashtextextended($1,0)) AS locked",
                             {table})
                         .boolean(0, "locked")) {
                    tx.commit();
                    pause_for(std::chrono::milliseconds(250));
                    continue;
                }
                auto rows = db.exec(query);
                for (int i = 0; i < rows.rows() && running; ++i) {
                    Json body;
                    std::string topic, key;
                    if (events) {
                        topic = "event";
                        key = rows.get(i, "stream_id");
                        body = {{"event_id", rows.get(i, "event_id")},
                                {"source", source},
                                {"type", rows.get(i, "type")},
                                {"stream_id", key},
                                {"created_at", rows.get(i, "time")}};
                        if (rows.get(i, "type") == "init_startup")
                            body["details"] = {{"rtsp_url", rows.get(i, "rtsp_url")},
                                               {"name", rows.get(i, "name")}};
                    } else if (frames) {
                        topic = "frame-inference";
                        key = rows.get(i, "frame_id");
                        auto encoded = rows.get(i, "data");
                        encoded.erase(std::remove(encoded.begin(), encoded.end(), '\n'),
                                      encoded.end());
                        body = {{"source", "rtsp-analytics-system"},
                                {"request_id", key},
                                {"frame_base64", encoded},
                                {"created_at", rows.get(i, "time")}};
                    } else {
                        topic = "heartbeat";
                        key = rows.get(i, "stream_id");
                        body = {{"source", rows.get(i, "source")},
                                {"stream_id", key},
                                {"created_at", rows.get(i, "time")}};
                    }
                    bool sent = false;
                    for (int attempt = 0; attempt < 4 && running; ++attempt) {
                        try {
                            producer.send(topic, key, body);
                            sent = true;
                            break;
                        } catch (const KafkaError &) {
                            error("Ошибка отправки Kafka: номер_попытки=" +
                                  std::to_string(attempt + 1));
                            if (attempt < 3 &&
                                !pause_for(std::chrono::seconds(env_int("SEND_RETRY_SECONDS", 10))))
                                break;
                        }
                    }
                    // Preserve per-source event order: retry a failed head before publishing later
                    // events.
                    if (!sent)
                        break;
                    db.exec("UPDATE " + table + " SET " + flag +
                                "=true,updated_at=now() WHERE id=$1",
                            {rows.get(i, "id")});
                }
                tx.commit();
                if (!pause_for(std::chrono::seconds(env_int("SEND_INTERVAL_SECONDS", 10))))
                    return;
            }
        } catch (const std::exception &) {
            error("Ошибка задачи outbox: количество_задач=1");
            if (!pause_for(std::chrono::seconds(env_int("SEND_RETRY_SECONDS", 10))))
                return;
        }
    }
}
}
int main() {
    return guarded([] {
        std::vector<std::jthread> jobs;
        for (const auto &spec :
             std::vector<std::pair<std::string, std::string>>{{"api", "event"},
                                                              {"orchestrator", "event"},
                                                              {"data", "frame"},
                                                              {"data", "heartbeat"}})
            jobs.emplace_back([spec] { dispatch(spec.first, spec.second); });
        while (pause_for(std::chrono::milliseconds(100))) {
        }
    });
}
