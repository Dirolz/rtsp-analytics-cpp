#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <librdkafka/rdkafka.h>
#include <librdkafka/rdkafka_mock.h>
#include <thread>
namespace {
volatile std::sig_atomic_t stopped = 0;
void stop(int) {
    stopped = 1;
}
}
int main() {
    std::signal(SIGINT, stop);
    std::signal(SIGTERM, stop);
    char error[512];
    auto *conf = rd_kafka_conf_new();
    rd_kafka_conf_set(conf, "log_level", "0", error, sizeof(error));
    auto *client = rd_kafka_new(RD_KAFKA_PRODUCER, conf, error, sizeof(error));
    if (!client)
        return 1;
    auto *cluster = rd_kafka_mock_cluster_new(client, 1);
    if (!cluster)
        return 2;
    for (auto *topic : {"event", "heartbeat", "frame-inference", "prediction-inference"})
        rd_kafka_mock_topic_create(cluster, topic, 1, 1);
    std::cout << rd_kafka_mock_cluster_bootstraps(cluster) << std::endl;
    while (!stopped)
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    rd_kafka_mock_cluster_destroy(cluster);
    rd_kafka_destroy(client);
}
