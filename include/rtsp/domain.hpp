#pragma once
#include "rtsp/common.hpp"
#include <array>
namespace rtsp {
struct StreamHealth {
    std::string status;
    bool can_restart = true;
    Time startup;
    std::array<std::optional<Time>, 3> heartbeats;
};
bool fresh(const std::optional<Time> &time, Time now, std::chrono::seconds ttl);
std::string after_heartbeat(const StreamHealth &stream, Time now, std::chrono::seconds ttl);
std::string scan_action(const StreamHealth &stream, Time now, std::chrono::seconds ttl);
bool mock_prediction(Time time);
}
