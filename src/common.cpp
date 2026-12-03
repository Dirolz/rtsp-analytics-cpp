#include "rtsp/common.hpp"
#include <algorithm>
#include <arpa/inet.h>
#include <array>
#include <cctype>
#include <charconv>
#include <csignal>
#include <cstdlib>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <openssl/evp.h>
#include <openssl/rand.h>
#include <sstream>
#include <stdexcept>
#include <thread>

namespace rtsp {
std::atomic_bool running{true};
namespace {
volatile std::sig_atomic_t interrupted = 0;
std::mutex log_mutex;
void on_signal(int) {
    interrupted = 1;
}
void log(const char *level, const std::string &message) {
    std::lock_guard lock(log_mutex);
    std::cerr << timestamp() << " [" << level << "] " << message << '\n';
}
}
void install_signals() {
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
}
bool pause_for(std::chrono::milliseconds duration) {
    const auto end = std::chrono::steady_clock::now() + duration;
    while (running && !interrupted && std::chrono::steady_clock::now() < end)
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
    if (interrupted)
        running = false;
    return running;
}
std::string env(const char *key, std::string fallback) {
    const char *value = std::getenv(key);
    return value && *value ? value : std::move(fallback);
}
int env_int(const char *key, int fallback, int minimum, int maximum) {
    const auto text = env(key, std::to_string(fallback));
    size_t end = 0;
    const int value = std::stoi(text, &end);
    if (end != text.size() || value < minimum || value > maximum)
        throw std::invalid_argument(std::string("invalid setting: ") + key);
    return value;
}
void info(const std::string &message) {
    log("INFO", message);
}
void debug(const std::string &message) {
    if (env("LOG_LEVEL", "INFO") == "DEBUG")
        log("DEBUG", message);
}
void error(const std::string &message) {
    log("ERROR", message);
}
std::string uuid() {
    std::array<unsigned char, 16> b{};
    if (RAND_bytes(b.data(), b.size()) != 1)
        throw std::runtime_error("random generator failed");
    b[6] = (b[6] & 15) | 64;
    b[8] = (b[8] & 63) | 128;
    std::ostringstream s;
    for (size_t i = 0; i < b.size(); ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10)
            s << '-';
        s << std::hex << std::setw(2) << std::setfill('0') << unsigned(b[i]);
    }
    return s.str();
}
bool valid_uuid(std::string_view s) {
    if (s.size() != 36)
        return false;
    for (size_t i = 0; i < s.size(); ++i) {
        if (i == 8 || i == 13 || i == 18 || i == 23) {
            if (s[i] != '-')
                return false;
        } else if (!std::isxdigit(static_cast<unsigned char>(s[i])))
            return false;
    }
    return true;
}
std::string normalize_uuid(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return std::tolower(c); });
    return s;
}
bool valid_rtsp(std::string_view s) {
    size_t prefix = s.starts_with("rtsp://") ? 7 : s.starts_with("rtsps://") ? 8 : 0;
    if (!prefix || s.size() <= prefix || s.size() > 4096)
        return false;
    if (std::any_of(s.begin(), s.end(), [](unsigned char c) { return c <= 32 || c == 127; }))
        return false;
    auto authority = s.substr(prefix, s.find('/', prefix) == std::string_view::npos
                                          ? s.size() - prefix
                                          : s.find('/', prefix) - prefix);
    auto at = authority.rfind('@');
    if (at != std::string_view::npos) {
        if (at == 0)
            return false;
        authority.remove_prefix(at + 1);
    }
    if (authority.empty() || authority.find_first_of("?#@") != std::string_view::npos)
        return false;
    std::string_view host, port;
    if (authority.front() == '[') {
        const auto close = authority.find(']');
        if (close == std::string_view::npos)
            return false;
        host = authority.substr(1, close - 1);
        std::array<unsigned char, 16> address{};
        if (inet_pton(AF_INET6, std::string(host).c_str(), address.data()) != 1)
            return false;
        const auto rest = authority.substr(close + 1);
        if (!rest.empty()) {
            if (rest.front() != ':' || rest.size() == 1)
                return false;
            port = rest.substr(1);
        }
    } else {
        const auto colon = authority.find(':');
        host = authority.substr(0, colon);
        if (host.empty() ||
            !std::any_of(host.begin(), host.end(),
                         [](unsigned char c) { return std::isalnum(c); }) ||
            !std::all_of(host.begin(), host.end(), [](unsigned char c) {
                return std::isalnum(c) || c == '.' || c == '-' || c == '_';
            }))
            return false;
        if (colon != std::string_view::npos) {
            port = authority.substr(colon + 1);
            if (port.empty())
                return false;
        }
    }
    if (!port.empty()) {
        unsigned number = 0;
        auto parsed = std::from_chars(port.data(), port.data() + port.size(), number);
        if (parsed.ec != std::errc{} || parsed.ptr != port.data() + port.size() || number == 0 ||
            number > 65535)
            return false;
    }
    return true;
}
std::string timestamp(Time time) {
    auto seconds = std::chrono::time_point_cast<std::chrono::seconds>(time);
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(time - seconds).count();
    std::time_t t = Clock::to_time_t(seconds);
    std::tm tm{};
    gmtime_r(&t, &tm);
    std::ostringstream s;
    s << std::put_time(&tm, "%Y-%m-%dT%H:%M:%S") << '.' << std::setw(6) << std::setfill('0') << us
      << 'Z';
    return s.str();
}
Time parse_time(const std::string &value) {
    if (value.size() < 19 || (value[10] != 'T' && value[10] != ' '))
        throw std::invalid_argument("invalid timestamp");
    std::string text = value;
    text[10] = 'T';
    std::tm tm{};
    std::istringstream input(text.substr(0, 19));
    input >> std::get_time(&tm, "%Y-%m-%dT%H:%M:%S");
    if (input.fail())
        throw std::invalid_argument("invalid timestamp");
    const auto epoch = timegm(&tm);
    std::tm checked{};
    gmtime_r(&epoch, &checked);
    std::ostringstream canonical;
    canonical << std::put_time(&checked, "%Y-%m-%dT%H:%M:%S");
    if (canonical.str() != text.substr(0, 19))
        throw std::invalid_argument("invalid timestamp");
    size_t pos = 19;
    int micros = 0;
    if (pos < text.size() && text[pos] == '.') {
        ++pos;
        size_t start = pos;
        while (pos < text.size() && std::isdigit(static_cast<unsigned char>(text[pos])))
            ++pos;
        if (pos == start || pos - start > 6)
            throw std::invalid_argument("invalid timestamp");
        auto fraction = text.substr(start, pos - start);
        fraction.append(6 - fraction.size(), '0');
        micros = std::stoi(fraction);
    }
    if (text.substr(pos) != "Z" && pos != text.size())
        throw std::invalid_argument("timestamp must be UTC");
    return Clock::from_time_t(epoch) + std::chrono::microseconds(micros);
}
std::string base64(const std::vector<unsigned char> &b) {
    if (b.empty())
        return {};
    std::string out(4 * ((b.size() + 2) / 3), '\0');
    EVP_EncodeBlock(reinterpret_cast<unsigned char *>(out.data()), b.data(),
                    static_cast<int>(b.size()));
    return out;
}
std::vector<unsigned char> unbase64(const std::string &text) {
    if (text.empty())
        return {};
    if (text.size() % 4)
        throw std::invalid_argument("invalid base64");
    std::vector<unsigned char> out(text.size() / 4 * 3);
    const int size =
        EVP_DecodeBlock(out.data(), reinterpret_cast<const unsigned char *>(text.data()),
                        static_cast<int>(text.size()));
    if (size < 0)
        throw std::invalid_argument("invalid base64");
    size_t padding = text.back() == '=' ? 1 : 0;
    if (text.size() > 1 && text[text.size() - 2] == '=')
        ++padding;
    out.resize(static_cast<size_t>(size) - padding);
    if (base64(out) != text)
        throw std::invalid_argument("invalid base64");
    return out;
}
std::string sha256(const std::vector<unsigned char> &bytes) {
    std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
    unsigned size = 0;
    if (EVP_Digest(bytes.data(), bytes.size(), digest.data(), &size, EVP_sha256(), nullptr) != 1)
        throw std::runtime_error("hash failed");
    std::ostringstream s;
    for (unsigned i = 0; i < size; ++i)
        s << std::hex << std::setw(2) << std::setfill('0') << unsigned(digest[i]);
    return s.str();
}
Event Event::parse(const Json &j) {
    Event e;
    if (j.contains("event_id"))
        e.id = j.at("event_id").get<std::string>();
    else {
        auto text = j.dump();
        auto hash = sha256(std::vector<unsigned char>(text.begin(), text.end()));
        e.id = hash.substr(0, 8) + "-" + hash.substr(8, 4) + "-" + hash.substr(12, 4) + "-" +
               hash.substr(16, 4) + "-" + hash.substr(20, 12);
    }
    e.type = j.at("type").get<std::string>();
    e.source = j.at("source").get<std::string>();
    e.stream_id = normalize_uuid(j.contains("stream_id") ? j.at("stream_id").get<std::string>()
                                                         : j.at("stream_uuid").get<std::string>());
    e.created_at = parse_time(j.at("created_at").get<std::string>());
    if (!valid_uuid(e.id) || !valid_uuid(e.stream_id) ||
        (e.type != "init_startup" && e.type != "init_shutdown") ||
        (e.source != "api" && e.source != "orchestrator"))
        throw std::invalid_argument("invalid event");
    if (e.type == "init_startup") {
        e.url = j.at("details").at("rtsp_url").get<std::string>();
        e.name = j.at("details").value("name", e.stream_id);
        if (!valid_rtsp(e.url) || e.name.empty() || e.name.size() > 256 ||
            e.name.find('\0') != std::string::npos)
            throw std::invalid_argument("invalid event details");
    }
    return e;
}
int guarded(const std::function<void()> &main) {
    install_signals();
    try {
        main();
        return 0;
    } catch (const std::exception &) {
        error("Сервис завершён из-за ошибки; подробности доступны через проверки конфигурации и "
              "инфраструктуры");
        return 1;
    }
}
}
