#pragma once
#include "rtsp/common.hpp"
namespace rtsp {
struct Response {
    int code;
    Json body;
};
Response reply(int code, const std::string &message);
Response command(const std::string &action, const std::string &stream_id, const Json &body);
Response query(const std::string &action, const std::string &stream_id);
}
