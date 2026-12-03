#include "rtsp/domain.hpp"
#include <algorithm>
namespace rtsp {
bool fresh(const std::optional<Time> &time, Time now, std::chrono::seconds ttl) {
    return time && *time <= now && now - *time <= ttl;
}
std::string after_heartbeat(const StreamHealth &s, Time now, std::chrono::seconds ttl) {
    bool all = std::all_of(s.heartbeats.begin(), s.heartbeats.end(),
                           [&](const auto &t) { return fresh(t, now, ttl); });
    if (all && (s.status == "init_startup" || s.status == "in_startup_processing"))
        return "active";
    if (!all && s.status == "init_startup")
        return "in_startup_processing";
    return s.status;
}
std::string scan_action(const StreamHealth &s, Time now, std::chrono::seconds ttl) {
    const auto count = std::count_if(s.heartbeats.begin(), s.heartbeats.end(),
                                     [&](const auto &t) { return fresh(t, now, ttl); });
    if ((s.status == "init_startup" && count == 0 && !fresh(s.startup, now, ttl)) ||
        (s.status == "in_startup_processing" && count < 3 && !fresh(s.startup, now, ttl)) ||
        (s.status == "active" && count < 3))
        return "init_shutdown";
    if (s.status == "init_shutdown" && count < 3)
        return "in_shutdown_processing";
    if (s.status == "in_shutdown_processing" && count == 0)
        return "inactive";
    if (s.status == "inactive" && count == 0 && s.can_restart)
        return "init_startup";
    return {};
}
bool mock_prediction(Time time) {
    return std::chrono::duration_cast<std::chrono::seconds>(time.time_since_epoch()).count() % 2 ==
           0;
}
}
