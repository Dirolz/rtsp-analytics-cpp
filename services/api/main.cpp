#include "rtsp/api.hpp"
#include "rtsp/db.hpp"
#include <httplib.h>
#include <thread>
using namespace rtsp;
int main() {
    return guarded([] {
        httplib::Server server;
        server.set_payload_max_length(64 * 1024);
        server.set_read_timeout(10, 0);
        server.set_write_timeout(10, 0);
        server.new_task_queue = [] { return new httplib::ThreadPool(8); };
        auto emit = [](httplib::Response &out, const Response &result) {
            out.status = result.code;
            out.set_content(result.body.dump(), "application/json; charset=utf-8");
        };
        auto handler = [&](const httplib::Request &request, httplib::Response &out) {
            try {
                const std::string action = request.matches[1], id = request.matches[2];
                if (request.method == "POST")
                    emit(out, command(action, id, Json::parse(request.body)));
                else
                    emit(out, query(action, id));
            } catch (const Json::exception &) {
                emit(out, reply(400, "Некорректный JSON запроса"));
            } catch (const std::exception &) {
                emit(out, reply(500, "Внутренняя ошибка сервиса"));
            }
        };
        server.Post(R"(/v1/stream/(startup|shutdown)/(.*))", handler);
        server.Post(R"(/v1/stream/(startup|shutdown))", [&](const auto &, auto &out) {
            emit(out, reply(400, "streamId отсутствует или не валиден"));
        });
        server.Get(R"(/v1/stream/(status|prediction)/(.*))", handler);
        server.Get(R"(/v1/stream/(status|prediction))", [&](const auto &, auto &out) {
            emit(out, reply(400, "streamId отсутствует или не валиден"));
        });
        server.Get("/health", [&](const auto &, auto &out) {
            try {
                for (const auto *role : {"API", "ORCHESTRATOR", "DATA"}) {
                    Db db(dsn(role));
                    db.exec("SELECT 1");
                }
                emit(out, reply(200, "Сервис готов"));
            } catch (const std::exception &) {
                emit(out, reply(503, "База данных недоступна"));
            }
        });
        server.set_error_handler([&](const auto &, auto &out) {
            if (out.get_header_value("Content-Type").find("application/json") == std::string::npos)
                emit(out, reply(out.status, "Ошибка HTTP-запроса"));
        });
        if (!server.bind_to_port("0.0.0.0", env_int("API_PORT", 8080, 1, 65535)))
            throw std::runtime_error("http bind failed");
        std::jthread stop([&](std::stop_token token) {
            while (!token.stop_requested() && pause_for(std::chrono::milliseconds(100))) {
            }
            server.stop();
        });
        info("Запущен HTTP API: количество_обработчиков=8");
        server.listen_after_bind();
        running = false;
        stop.request_stop();
    });
}
