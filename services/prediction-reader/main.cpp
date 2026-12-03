#include "rtsp/kafka.hpp"
#include "rtsp/pipeline.hpp"
using namespace rtsp;
int main() {
    return guarded([] {
        Db service(dsn("SERVICE")), data(dsn("DATA"));
        StatusCache cache("prediction-reader");
        // One group routes predictions by frame_id; a consumer per stream would steal other
        // streams' predictions.
        Consumer consumer("prediction-reader", {"event", "prediction-inference"});
        auto next_heartbeat = std::chrono::steady_clock::now();
        while (pause_for(std::chrono::milliseconds(1))) {
            if (auto message = consumer.poll())
                consumer.process(message.get(), [&](const auto &topic, const Json &body) {
                    if (topic == "event") {
                        auto event = Event::parse(body);
                        worker_event(service, event);
                        cache.invalidate(event.stream_id);
                    } else
                        queue_prediction(data, body);
                });
            drain_predictions(data, service, cache);
            if (std::chrono::steady_clock::now() >= next_heartbeat) {
                prediction_heartbeats(data, service, cache);
                next_heartbeat = std::chrono::steady_clock::now() +
                                 std::chrono::seconds(env_int("WORKER_HEARTBEAT_SECONDS", 10));
            }
        }
    });
}
