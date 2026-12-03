#pragma once
#include <atomic>
#include <chrono>
#include <functional>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace rtsp {
using Json = nlohmann::json;
using Clock = std::chrono::system_clock;
using Time = Clock::time_point;
extern std::atomic_bool running;
void install_signals();
bool pause_for(std::chrono::milliseconds duration);
std::string env(const char *key, std::string fallback = {});
int env_int(const char *key, int fallback, int minimum = 1, int maximum = 86400000);
void info(const std::string &message);
void debug(const std::string &message);
void error(const std::string &message);
std::string uuid();
bool valid_uuid(std::string_view value);
std::string normalize_uuid(std::string value);
bool valid_rtsp(std::string_view value);
std::string timestamp(Time time = Clock::now());
Time parse_time(const std::string &text);
std::string base64(const std::vector<unsigned char> &bytes);
std::vector<unsigned char> unbase64(const std::string &text);
std::string sha256(const std::vector<unsigned char> &bytes);
int guarded(const std::function<void()> &main);
struct Event {
    std::string id, type, source, stream_id, name, url;
    Time created_at;
    static Event parse(const Json &message);
};
}
