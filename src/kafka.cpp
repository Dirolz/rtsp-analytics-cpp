#include "rtsp/kafka.hpp"
#include <stdexcept>
namespace rtsp {
namespace {
void set(rd_kafka_conf_t *config, const char *key, const std::string &value) {
    char error[512];
    if (rd_kafka_conf_set(config, key, value.c_str(), error, sizeof(error)) != RD_KAFKA_CONF_OK)
        throw KafkaError(std::string("invalid kafka setting: ") + key);
}
rd_kafka_conf_t *config() {
    auto *c = rd_kafka_conf_new();
    set(c, "bootstrap.servers", env("KAFKA_BROKERS", "kafka:9092"));
    set(c, "log_level", "0");
    set(c, "message.max.bytes", "12000000");
    set(c, "socket.timeout.ms", "10000");
    return c;
}
struct Delivery {
    bool done = false;
    rd_kafka_resp_err_t error = RD_KAFKA_RESP_ERR_NO_ERROR;
};
void delivered(rd_kafka_t *, const rd_kafka_message_t *message, void *) {
    auto *result = static_cast<Delivery *>(message->_private);
    if (result) {
        result->error = message->err;
        result->done = true;
    }
}
}
Producer::Producer() {
    auto *c = config();
    set(c, "enable.idempotence", "true");
    set(c, "message.timeout.ms", "10000");
    rd_kafka_conf_set_dr_msg_cb(c, delivered);
    char error[512];
    client_ = rd_kafka_new(RD_KAFKA_PRODUCER, c, error, sizeof(error));
    if (!client_)
        throw KafkaError("producer initialization failed");
}
Producer::~Producer() {
    if (client_) {
        rd_kafka_flush(client_, 12000);
        rd_kafka_destroy(client_);
    }
}
void Producer::send(const std::string &topic, const std::string &key, const Json &value) {
    debug("kafka produce");
    auto payload = value.dump();
    Delivery result;
    auto error = rd_kafka_producev(client_, RD_KAFKA_V_TOPIC(topic.c_str()),
                                   RD_KAFKA_V_KEY(const_cast<char *>(key.data()), key.size()),
                                   RD_KAFKA_V_VALUE(payload.data(), payload.size()),
                                   RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
                                   RD_KAFKA_V_OPAQUE(&result), RD_KAFKA_V_END);
    if (error)
        throw KafkaError("kafka enqueue failed");
    // Keep Delivery alive until librdkafka invokes the delivery callback, even on shutdown.
    while (!result.done)
        rd_kafka_poll(client_, 100);
    if (result.error)
        throw KafkaError("kafka delivery failed");
}
Consumer::Consumer(const std::string &group, const std::vector<std::string> &topics) {
    auto *c = config();
    set(c, "group.id", group);
    set(c, "auto.offset.reset", "earliest");
    set(c, "enable.auto.commit", "false");
    set(c, "enable.auto.offset.store", "false");
    set(c, "max.poll.interval.ms", "300000");
    set(c, "session.timeout.ms", "10000");
    set(c, "fetch.message.max.bytes", "12000000");
    char error[512];
    client_ = rd_kafka_new(RD_KAFKA_CONSUMER, c, error, sizeof(error));
    if (!client_)
        throw KafkaError("consumer initialization failed");
    rd_kafka_poll_set_consumer(client_);
    auto *list = rd_kafka_topic_partition_list_new(static_cast<int>(topics.size()));
    for (const auto &topic : topics)
        rd_kafka_topic_partition_list_add(list, topic.c_str(), RD_KAFKA_PARTITION_UA);
    auto status = rd_kafka_subscribe(client_, list);
    rd_kafka_topic_partition_list_destroy(list);
    if (status) {
        rd_kafka_destroy(client_);
        client_ = nullptr;
        throw KafkaError("kafka subscription failed");
    }
}
Consumer::~Consumer() {
    if (client_) {
        rd_kafka_consumer_close(client_);
        rd_kafka_destroy(client_);
    }
}
Consumer::Message Consumer::poll(int timeout) {
    auto *msg = rd_kafka_consumer_poll(client_, timeout);
    if (msg && msg->err) {
        rd_kafka_message_destroy(msg);
        throw KafkaError("kafka poll failed");
    }
    return Message(msg, rd_kafka_message_destroy);
}
void Consumer::commit(const rd_kafka_message_t *message) {
    if (rd_kafka_commit_message(client_, message, 0))
        throw KafkaError("kafka commit failed");
}
void Consumer::process(const rd_kafka_message_t *message,
                       const std::function<void(const std::string &, const Json &)> &handler) {
    info("Получено сообщение Kafka: количество_сообщений=1");
    try {
        if (!message->payload || message->len == 0)
            throw std::invalid_argument("empty kafka message");
        Json payload = Json::parse(static_cast<const char *>(message->payload),
                                   static_cast<const char *>(message->payload) + message->len);
        handler(rd_kafka_topic_name(message->rkt), payload);
    } catch (const Json::exception &) {
        error("Отклонено некорректное сообщение Kafka: количество_сообщений=1");
    } catch (const std::invalid_argument &) {
        error("Отклонено невалидное сообщение Kafka: количество_сообщений=1");
    }
    // Infrastructure failures propagate; the process restarts without advancing the offset.
    commit(message);
}
}
