#include "rtsp/kafka.hpp"
#include "rtsp/orchestrator.hpp"
using namespace rtsp;
int main() {
    return guarded([] {
        Db db(dsn("ORCHESTRATOR"));
        Consumer consumer("orchestrator", {"event", "heartbeat"});
        auto next_scan = std::chrono::steady_clock::now();
        while (pause_for(std::chrono::milliseconds(1))) {
            if (auto message = consumer.poll())
                consumer.process(message.get(), [&](const auto &topic, const auto &body) {
                    if (topic == "event")
                        orchestrate_event(db, Event::parse(body));
                    else
                        orchestrate_heartbeat(db, body);
                });
            if (std::chrono::steady_clock::now() >= next_scan) {
                scan_streams(db);
                next_scan = std::chrono::steady_clock::now() +
                            std::chrono::seconds(env_int("SCAN_INTERVAL_SECONDS", 60));
            }
        }
    });
}
