#include "rtsp/domain.hpp"
#include <iostream>
#include <set>
#include <stdexcept>
using namespace rtsp;
namespace {
int checks = 0;
void expect(bool value, const char *message) {
    ++checks;
    if (!value)
        throw std::runtime_error(message);
}
void rejects(const std::function<void()> &test) {
    bool rejected = false;
    try {
        test();
    } catch (const std::exception &) {
        rejected = true;
    }
    expect(rejected, "expected rejection");
}
}
int main() {
    try {
        std::set<std::string> ids;
        for (int i = 0; i < 100; ++i) {
            auto id = uuid();
            expect(valid_uuid(id), "generated uuid");
            ids.insert(id);
        }
        expect(ids.size() == 100, "uuid uniqueness");
        expect(!valid_uuid("31e3d8b2-5361-4c66-a99d-0bad07f3e0cx"), "invalid hex");
        expect(!valid_uuid(""), "missing uuid");
        expect(valid_uuid("31E3D8B2-5361-4C66-A99D-0BAD07F3E0C0"), "uppercase uuid");
        for (auto url :
             {"rtsp://camera:554/path", "rtsps://user:pass@camera/live", "rtsp://[::1]:8554/test"})
            expect(valid_rtsp(url), "valid rtsp");
        for (auto url : {"file:///tmp/test", "http://example.org", "rtsp://", "rtsp://@/live",
                         "rtsp://:554/path", "rtsp://cam\n/live", "rtsp://host:abc/live",
                         "rtsp://host:65536/live", "rtsp://[broken]/live", "rtsp://host:/live"})
            expect(!valid_rtsp(url), "invalid rtsp");
        for (const auto &bytes : std::vector<std::vector<unsigned char>>{
                 {}, {0}, {0, 1}, {0, 1, 255}, {0, 1, 2, 255}, {'a', 'b', 'c'}})
            expect(unbase64(base64(bytes)) == bytes, "binary roundtrip");
        expect(sha256({'a', 'b', 'c'}) ==
                   "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
               "sha256 reference");
        rejects([] { unbase64("ab@"); });
        rejects([] { unbase64("a==="); });
        rejects([] { unbase64("AB=="); });
        auto now = parse_time("2026-01-08T12:30:10.123456Z");
        expect(timestamp(now) == "2026-01-08T12:30:10.123456Z", "timestamp precision");
        expect(timestamp(parse_time("2026-01-08 12:30:10")) == "2026-01-08T12:30:10.000000Z",
               "legacy timestamp");
        rejects([] { parse_time("bad"); });
        rejects([] { parse_time("2026-01-08x12:00:00Z"); });
        rejects([] { parse_time("2026-02-31T12:00:00Z"); });
        rejects([] { parse_time("2026-01-08T12:00:00+03:00"); });
        expect(mock_prediction(now), "even second inference");
        expect(!mock_prediction(now + std::chrono::seconds(1)), "odd second inference");
        const auto ttl = std::chrono::seconds(60);
        StreamHealth s{"init_startup", true, now, {now, std::nullopt, std::nullopt}};
        expect(after_heartbeat(s, now, ttl) == "in_startup_processing", "partial startup");
        s.heartbeats = {now, now, now};
        expect(after_heartbeat(s, now, ttl) == "active", "complete startup");
        s.status = "in_startup_processing";
        expect(after_heartbeat(s, now, ttl) == "active", "startup ready");
        s.status = "init_shutdown";
        expect(after_heartbeat(s, now, ttl) == "init_shutdown", "heartbeat cannot undo shutdown");
        expect(fresh(now - ttl, now, ttl), "ttl boundary");
        expect(!fresh(now - ttl - std::chrono::microseconds(1), now, ttl), "stale boundary");
        expect(!fresh(std::nullopt, now, ttl), "null heartbeat");
        expect(!fresh(now + ttl, now, ttl), "future heartbeat");
        s.status = "active";
        s.heartbeats[1] = std::nullopt;
        expect(scan_action(s, now, ttl) == "init_shutdown", "failed stage shutdown");
        s.status = "init_startup";
        s.heartbeats = {};
        expect(scan_action(s, now, ttl).empty(), "startup grace period");
        s.startup = now - ttl - std::chrono::seconds(1);
        expect(scan_action(s, now, ttl) == "init_shutdown", "startup timeout");
        s.status = "in_startup_processing";
        expect(scan_action(s, now, ttl) == "init_shutdown", "partial startup timeout");
        s.status = "init_shutdown";
        expect(scan_action(s, now, ttl) == "in_shutdown_processing", "shutdown progress");
        s.status = "in_shutdown_processing";
        expect(scan_action(s, now, ttl) == "inactive", "shutdown completed");
        s.status = "inactive";
        expect(scan_action(s, now, ttl) == "init_startup", "automatic restart");
        s.can_restart = false;
        expect(scan_action(s, now, ttl).empty(), "manual shutdown cannot restart");
        Json event = {{"type", "init_startup"},
                      {"source", "api"},
                      {"stream_id", uuid()},
                      {"details", {{"rtsp_url", "rtsp://camera/live"}, {"name", "Камера"}}},
                      {"created_at", timestamp(now)}};
        auto first = Event::parse(event), second = Event::parse(event);
        expect(first.id == second.id && valid_uuid(first.id), "stable identity for legacy events");
        event["stream_uuid"] = event["stream_id"];
        event.erase("stream_id");
        expect(Event::parse(event).stream_id == first.stream_id, "legacy stream_uuid");
        event["source"] = "unexpected";
        rejects([&] { Event::parse(event); });
        std::cout << checks << " checks passed\n";
    } catch (const std::exception &e) {
        std::cerr << "FAIL: " << e.what() << '\n';
        return 1;
    }
}
