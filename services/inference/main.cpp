#include "rtsp/domain.hpp"
#include "rtsp/kafka.hpp"
using namespace rtsp;
int main() {
    return guarded([] {
        Consumer consumer("inference", {"frame-inference"});
        Producer producer;
        while (pause_for(std::chrono::milliseconds(1))) {
            if (auto message = consumer.poll())
                consumer.process(message.get(), [&](const auto &, const Json &body) {
                    if (body.at("source").template get<std::string>() != "rtsp-analytics-system")
                        return;
                    auto id = normalize_uuid(body.at("request_id").template get<std::string>());
                    if (!valid_uuid(id))
                        throw std::invalid_argument("invalid request id");
                    const auto encoded = body.contains("frame_base64")
                                             ? body.at("frame_base64").template get<std::string>()
                                             : body.at("data_base64").template get<std::string>();
                    if (unbase64(encoded).empty())
                        throw std::invalid_argument("empty frame");
                    const auto now = Clock::now();
                    producer.send("prediction-inference", id,
                                  {{"source", "rtsp-analytics-system"},
                                   {"request_id", id},
                                   {"prediction", {{"is_human_in_frame", mock_prediction(now)}}},
                                   {"created_at", timestamp(now)}});
                });
        }
    });
}
