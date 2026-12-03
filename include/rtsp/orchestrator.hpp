#pragma once
#include "rtsp/db.hpp"
#include "rtsp/domain.hpp"
namespace rtsp {
void orchestrate_event(Db &db, const Event &event);
void orchestrate_heartbeat(Db &db, const Json &message, Time now = Clock::now());
void scan_streams(Db &db, Time now = Clock::now());
}
