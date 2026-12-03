#pragma once
#include "rtsp/common.hpp"
#include <librdkafka/rdkafka.h>
#include <memory>
namespace rtsp {
struct KafkaError : std::runtime_error {
    using std::runtime_error::runtime_error;
};
class Producer {
    rd_kafka_t *client_ = nullptr;

  public:
    Producer();
    ~Producer();
    Producer(const Producer &) = delete;
    void send(const std::string &topic, const std::string &key, const Json &value);
};
class Consumer {
    rd_kafka_t *client_ = nullptr;

  public:
    using Message = std::unique_ptr<rd_kafka_message_t, decltype(&rd_kafka_message_destroy)>;
    Consumer(const std::string &group, const std::vector<std::string> &topics);
    ~Consumer();
    Consumer(const Consumer &) = delete;
    Message poll(int timeout_ms = 250);
    void commit(const rd_kafka_message_t *message);
    void process(const rd_kafka_message_t *message,
                 const std::function<void(const std::string &, const Json &)> &handler);
};
}
