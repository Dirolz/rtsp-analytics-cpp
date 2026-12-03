#pragma once
#include "rtsp/worker.hpp"
namespace rtsp {
void read_frames(const std::string &service_dsn, const std::string &id, const std::string &url,
                 const std::string &generation, std::stop_token stop);
void preprocess_frames(const std::string &service_dsn, const std::string &id,
                       const std::string &url, const std::string &generation, std::stop_token stop);
void queue_prediction(Db &data, const Json &message);
void drain_predictions(Db &data, Db &service, StatusCache &cache);
void save_prediction(Db &data, Db &service, StatusCache &cache, const Json &message);
void prediction_heartbeats(Db &data, Db &service, StatusCache &cache);
}
