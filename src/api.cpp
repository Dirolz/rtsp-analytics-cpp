#include "rtsp/api.hpp"
#include "rtsp/db.hpp"
namespace rtsp {
Response reply(int code, const std::string &message) {
    return {code, {{"status", code}, {"details", {{"message", message}}}}};
}
namespace {
Response cached(const Result &result) {
    return {std::stoi(result.get(0, "code")), Json::parse(result.get(0, "response"))};
}
std::string field(const Json &body, const char *key) {
    return body.contains(key) && body.at(key).is_string() ? body.at(key).get<std::string>() : "";
}
void complete(Db &db, const std::string &path, const std::string &id, const Response &response) {
    db.exec("UPDATE request SET "
            "is_processed=true,is_success=$3::boolean,code=$4::integer,error=NULLIF($5,''),"
            "response=$6::jsonb,updated_at=now() WHERE path=$1 AND request_id=$2",
            {path, id, response.code < 400 ? "true" : "false", std::to_string(response.code),
             response.code >= 400 ? std::to_string(response.code) : "", response.body.dump()});
}
}
Response command(const std::string &action, const std::string &input_id, const Json &body) {
    const auto request_id = normalize_uuid(field(body, "request_id"));
    if (request_id.empty() || request_id.size() > 256 || request_id.find('\0') != std::string::npos)
        return reply(400, "request_id отсутствует или не валиден");
    const std::string path = "/v1/stream/" + action;
    try {
        Db db(dsn("API"));
        Transaction tx(db);
        db.exec("INSERT INTO request(path,request_id) VALUES($1,$2) ON CONFLICT DO NOTHING",
                {path, request_id});
        auto existing = db.exec("SELECT code,response,is_processed FROM request WHERE path=$1 AND "
                                "request_id=$2 FOR UPDATE",
                                {path, request_id});
        if (existing.boolean(0, "is_processed")) {
            auto result = cached(existing);
            tx.commit();
            return result;
        }
        auto stream_id = normalize_uuid(input_id);
        auto url = field(body, "rtsp_url"), name = field(body, "name");
        Response response =
            reply(400, "streamId / request_id / rtsp_url / name отсутствует или не валиден");
        if (valid_uuid(stream_id) && valid_uuid(request_id) &&
            (action == "shutdown" || (valid_rtsp(url) && !name.empty() && name.size() <= 256 &&
                                      name.find('\0') == std::string::npos &&
                                      name.find_first_not_of(" \t\r\n") != std::string::npos))) {
            db.exec("INSERT INTO event_outbox(event_id,type,stream_id,rtsp_url,name) "
                    "VALUES($1,$2,$3,NULLIF($4,''),NULLIF($5,''))",
                    {uuid(), "init_" + action, stream_id, url, name});
            response = reply(200, action == "startup" ? "Инициализируем обработку видео-потока"
                                                      : "Останавливаем обработку видео-потока");
        }
        complete(db, path, request_id, response);
        tx.commit();
        return response;
    } catch (const DbError &) {
        error("Ошибка БД при обработке HTTP-запроса: количество_запросов=1");
        auto response = reply(500, "Внутренняя ошибка сервиса");
        try {
            Db db(dsn("API"));
            Transaction tx(db);
            db.exec("INSERT INTO request(path,request_id) VALUES($1,$2) ON CONFLICT DO NOTHING",
                    {path, request_id});
            auto row = db.exec("SELECT code,response,is_processed FROM request WHERE path=$1 AND "
                               "request_id=$2 FOR UPDATE",
                               {path, request_id});
            if (row.boolean(0, "is_processed"))
                response = cached(row);
            else
                complete(db, path, request_id, response);
            tx.commit();
        } catch (const DbError &) { /* A database outage cannot itself be persisted. */
        }
        return response;
    }
}
Response query(const std::string &action, const std::string &input_id) {
    auto id = normalize_uuid(input_id);
    if (!valid_uuid(id))
        return reply(400, "streamId отсутствует или не валиден");
    if (action == "status") {
        Db db(dsn("ORCHESTRATOR"));
        auto row = db.exec("SELECT status FROM stream WHERE id=$1", {id});
        if (!row.rows())
            return reply(404, "Поток не найден");
        auto response = reply(200, "Статус потока успешно получен");
        response.body["details"]["status"] = row.get(0, "status");
        return response;
    }
    Db db(dsn("DATA"));
    auto rows = db.exec("SELECT " + utc_sql("created_at") +
                            " AS time FROM prediction WHERE stream_id=$1 AND is_human_in_frame "
                            "ORDER BY created_at,id",
                        {id});
    auto response =
        reply(200, "Список временных меток, в кадрах которых замечен человек, успешно получен");
    response.body["details"]["timestamps"] = Json::array();
    for (int i = 0; i < rows.rows(); ++i)
        response.body["details"]["timestamps"].push_back(rows.get(i, "time"));
    return response;
}
}
