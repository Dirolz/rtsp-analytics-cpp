#include "rtsp/api.hpp"
#include "rtsp/orchestrator.hpp"
#include "rtsp/pipeline.hpp"
#include <iostream>
#include <opencv2/imgcodecs.hpp>
#include <thread>
using namespace rtsp;
namespace {
int checks = 0;
void expect(bool value, const char *message) {
    ++checks;
    if (!value)
        throw std::runtime_error(message);
}
std::string status(Db &db, const std::string &id) {
    return db.exec("SELECT status FROM stream WHERE id=$1", {id}).get(0, "status");
}
}
int main() {
    if (env("TEST_DATABASES_READY") != "1") {
        std::cout << "Set TEST_DATABASES_READY=1 for disposable test databases\n";
        return 77;
    }
    try {
        Db api(dsn("API")), orch(dsn("ORCHESTRATOR")), service(dsn("SERVICE")), data(dsn("DATA"));
        const auto id = uuid(), request_id = uuid();
        Json body = {{"request_id", request_id},
                     {"rtsp_url", "rtsp://camera/live"},
                     {"name", "Тестовая камера"}};
        std::vector<std::jthread> requests;
        std::atomic_int successes = 0;
        for (int i = 0; i < 8; ++i)
            requests.emplace_back([&] {
                if (command("startup", id, body).code == 200)
                    ++successes;
            });
        requests.clear();
        expect(successes == 8, "concurrent idempotent API");
        expect(
            api.exec("SELECT id FROM event_outbox WHERE stream_id=$1 AND type='init_startup'", {id})
                    .rows() == 1,
            "one startup outbox event");
        body["rtsp_url"] = "invalid";
        expect(command("startup", uuid(), body).code == 200, "replay exact original response");
        expect(command("shutdown", id, body).code == 200, "request id allowed on different paths");
        Json bad = {{"request_id", uuid()}, {"rtsp_url", "bad"}, {"name", "test"}};
        expect(command("startup", id, bad).code == 400, "invalid url rejected");
        bad["rtsp_url"] = "rtsp://camera/live";
        expect(command("startup", id, bad).code == 400, "validation errors replayed");
        const auto failure_id = uuid(), failure_request = uuid();
        api.exec(
            "ALTER TABLE event_outbox ADD CONSTRAINT test_outbox_failure CHECK(stream_id <> '" +
            failure_id + "'::uuid)");
        Json failing = {{"request_id", failure_request},
                        {"rtsp_url", "rtsp://camera/live"},
                        {"name", "failure"}};
        expect(command("startup", failure_id, failing).code == 500, "atomic command failure");
        api.exec("ALTER TABLE event_outbox DROP CONSTRAINT test_outbox_failure");
        expect(command("startup", failure_id, failing).code == 500, "500 response replayed");
        expect(api.exec("SELECT id FROM event_outbox WHERE stream_id=$1", {failure_id}).rows() == 0,
               "failed command has no outbox");
        expect(query("status", "bad").code == 400, "invalid stream id query");
        expect(query("status", uuid()).code == 404, "unknown stream status");
        const auto now = Clock::now();
        Event start{uuid(), "init_startup", "api", id, "Камера", "rtsp://camera/live", now};
        orchestrate_event(orch, start);
        orchestrate_event(orch, start);
        expect(status(orch, id) == "init_startup", "orchestrator startup");
        expect(orch.exec("SELECT id FROM status_history WHERE stream_id=$1", {id}).rows() == 1,
               "duplicate event history");
        for (auto source : {"frame_reader", "frame_preprocessor", "prediction_reader"})
            orchestrate_heartbeat(
                orch, {{"source", source}, {"stream_id", id}, {"created_at", timestamp(now)}}, now);
        expect(status(orch, id) == "active", "all heartbeat stages active");
        scan_streams(orch, now + std::chrono::seconds(61));
        expect(orch.exec("SELECT id FROM event_outbox WHERE stream_id=$1 AND type='init_shutdown'",
                         {id})
                       .rows() == 1,
               "stale heartbeat schedules stop");
        Event stop{
            uuid(), "init_shutdown", "orchestrator", id, "", "", now + std::chrono::seconds(62)};
        orchestrate_event(orch, stop);
        scan_streams(orch, now + std::chrono::seconds(63));
        scan_streams(orch, now + std::chrono::seconds(64));
        expect(status(orch, id) == "inactive", "shutdown completion");
        scan_streams(orch, now + std::chrono::seconds(65));
        expect(orch.exec("SELECT id FROM event_outbox WHERE stream_id=$1 AND type='init_startup'",
                         {id})
                       .rows() == 1,
               "restart scheduled");
        stop.id = uuid();
        stop.source = "api";
        stop.created_at = now + std::chrono::seconds(66);
        orchestrate_event(orch, stop);
        expect(!orch.exec("SELECT can_restart FROM stream WHERE id=$1", {id})
                    .boolean(0, "can_restart"),
               "user stop disables restart");
        worker_event(service, start);
        worker_event(service, start);
        expect(
            service.exec("SELECT generation FROM stream WHERE id=$1", {id}).get(0, "generation") ==
                "1",
            "duplicate start has one generation");
        worker_event(service, stop);
        worker_event(service, start);
        expect(status(service, id) == "inactive", "late startup cannot undo stop");
        start.id = uuid();
        start.created_at = now + std::chrono::seconds(70);
        worker_event(service, start);
        expect(
            service.exec("SELECT generation FROM stream WHERE id=$1", {id}).get(0, "generation") ==
                "2",
            "restart advances generation");
        if (!env("TEST_VIDEO").empty()) {
            try {
                read_frames(dsn("SERVICE"), id, env("TEST_VIDEO"), "2", std::stop_token{});
            } catch (const std::runtime_error &) {
            }
            auto frames = data.exec("SELECT id FROM frame WHERE stream_id=$1", {id});
            expect(frames.rows() == 10, "reader removes batch and persisted duplicates");
            std::exception_ptr failure;
            std::jthread preprocessor([&](std::stop_token token) {
                try {
                    preprocess_frames(dsn("SERVICE"), id, "", "2", token);
                } catch (...) {
                    failure = std::current_exception();
                }
            });
            auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
            while (std::chrono::steady_clock::now() < deadline) {
                if (data.exec("SELECT id FROM frame WHERE stream_id=$1 AND status='preprocessed'",
                              {id})
                        .rows() == 10)
                    break;
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
            preprocessor.request_stop();
            preprocessor.join();
            if (failure)
                std::rethrow_exception(failure);
            auto prepared = data.exec("SELECT id,encode(preprocessed_data,'base64') AS data FROM "
                                      "frame WHERE stream_id=$1 AND status='preprocessed'",
                                      {id});
            expect(prepared.rows() == 10, "preprocess all frames");
            auto encoded = prepared.get(0, "data");
            encoded.erase(std::remove(encoded.begin(), encoded.end(), '\n'), encoded.end());
            auto resized = cv::imdecode(unbase64(encoded), cv::IMREAD_COLOR);
            expect(resized.cols == 1280 && resized.rows == 720, "preprocessed dimensions");
            expect(data.exec("SELECT o.id FROM frame_outbox o JOIN frame f ON f.id=o.frame_id "
                             "WHERE f.stream_id=$1",
                             {id})
                           .rows() == 10,
                   "atomic frame outbox");
            const auto frame_id = prepared.get(0, "id");
            Json prediction = {{"source", "rtsp-analytics-system"},
                               {"request_id", frame_id},
                               {"prediction", {{"is_human_in_frame", true}}},
                               {"created_at", timestamp(now)}};
            StatusCache cache("database-test");
            queue_prediction(data, prediction);
            queue_prediction(data, prediction);
            drain_predictions(data, service, cache);
            save_prediction(data, service, cache, prediction);
            expect(data.exec("SELECT id FROM prediction WHERE frame_id=$1", {frame_id}).rows() == 1,
                   "duplicate predictions idempotent");
            expect(data.exec("SELECT status FROM frame WHERE id=$1", {frame_id}).get(0, "status") ==
                       "processed",
                   "frame processed atomically");
            expect(query("prediction", id).body["details"]["timestamps"].size() == 1,
                   "API returns positive timestamps");
        }
        std::cout << checks << " database checks passed\n";
    } catch (const std::exception &e) {
        std::cerr << "FAIL: " << e.what() << '\n';
        return 1;
    }
}
