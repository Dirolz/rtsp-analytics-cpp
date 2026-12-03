#include "rtsp/pipeline.hpp"
#include <opencv2/imgcodecs.hpp>
#include <opencv2/imgproc.hpp>
#include <opencv2/videoio.hpp>
#include <set>
namespace rtsp {
namespace {
using Steady = std::chrono::steady_clock;
bool due(Steady::time_point &last) {
    if (Steady::now() - last < std::chrono::seconds(env_int("WORKER_HEARTBEAT_SECONDS", 10)))
        return false;
    last = Steady::now();
    return true;
}
}
void read_frames(const std::string &service_dsn, const std::string &id, const std::string &url,
                 const std::string &generation, std::stop_token stop) {
    Db service(service_dsn), data(dsn("DATA"));
    StatusCache cache("frame-reader");
    const auto timeout = env_int("VIDEO_TIMEOUT_MS", 5000, 100, 30000);
    cv::VideoCapture capture;
    if (!capture.open(
            url, cv::CAP_FFMPEG,
            {cv::CAP_PROP_OPEN_TIMEOUT_MSEC, timeout, cv::CAP_PROP_READ_TIMEOUT_MSEC, timeout}))
        throw std::runtime_error("rtsp connection failed");
    auto last_heartbeat = Steady::now() - std::chrono::hours(24);
    while (worker_active(service, cache, id, generation, stop)) {
        Json batch = Json::array();
        std::set<std::string> seen;
        bool disconnected = false;
        for (int i = 0; i < 10 && !stop.stop_requested() && running; ++i) {
            cv::Mat frame;
            if (!capture.read(frame) || frame.empty()) {
                disconnected = true;
                break;
            }
            std::vector<unsigned char> bytes;
            if (!cv::imencode(".jpg", frame, bytes))
                throw std::runtime_error("frame encode failed");
            auto hash = sha256(bytes);
            if (seen.insert(hash).second)
                batch.push_back({{"id", uuid()}, {"data", base64(bytes)}, {"hashsum", hash}});
        }
        if (stop.stop_requested() || !running)
            break;
        if (!batch.empty()) {
            Transaction tx(data);
            data.exec("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", {id});
            data.exec(R"SQL(
                WITH input AS (
                  SELECT item->>'id' AS id,item->>'data' AS data,item->>'hashsum' AS hashsum,ordinality FROM jsonb_array_elements($2::jsonb) WITH ORDINALITY AS x(item,ordinality)
                ), maximum AS (SELECT COALESCE(MAX(order_id),0) AS n FROM frame WHERE stream_id=$1::uuid)
                INSERT INTO frame(id,order_id,stream_id,status,data,hashsum)
                SELECT input.id::uuid,maximum.n+input.ordinality,$1::uuid,'new',decode(input.data,'base64'),input.hashsum
                FROM input CROSS JOIN maximum
                ON CONFLICT(stream_id,hashsum) DO NOTHING
            )SQL",
                      {id, batch.dump()});
            if (due(last_heartbeat))
                heartbeat(data, "frame_reader", id);
            tx.commit();
        } else if (!disconnected && due(last_heartbeat))
            heartbeat(data, "frame_reader", id);
        if (disconnected)
            throw std::runtime_error("rtsp read failed");
        if (!pause_for(std::chrono::milliseconds(10)))
            break;
    }
}
void preprocess_frames(const std::string &service_dsn, const std::string &id, const std::string &,
                       const std::string &generation, std::stop_token stop) {
    Db service(service_dsn), data(dsn("DATA"));
    StatusCache cache("frame-preprocessor");
    auto last_heartbeat = Steady::now() - std::chrono::hours(24);
    while (worker_active(service, cache, id, generation, stop)) {
        bool empty = false;
        {
            Transaction tx(data);
            auto frames =
                data.exec("SELECT id,encode(data,'base64') AS data FROM frame WHERE stream_id=$1 "
                          "AND status='new' ORDER BY order_id LIMIT 10 FOR UPDATE SKIP LOCKED",
                          {id});
            Json updates = Json::array();
            for (int i = 0; i < frames.rows(); ++i) {
                auto encoded = frames.get(i, "data");
                // PostgreSQL's base64 encoder adds line breaks every 76 columns.
                encoded.erase(std::remove(encoded.begin(), encoded.end(), '\n'), encoded.end());
                auto raw = unbase64(encoded);
                auto image = cv::imdecode(raw, cv::IMREAD_COLOR);
                if (image.empty())
                    throw std::runtime_error("frame decode failed");
                cv::Mat resized;
                cv::resize(image, resized, cv::Size(1280, 720));
                std::vector<unsigned char> result;
                if (!cv::imencode(".jpg", resized, result))
                    throw std::runtime_error("frame encode failed");
                updates.push_back({{"id", frames.get(i, "id")}, {"data", base64(result)}});
            }
            if (!updates.empty()) {
                data.exec(R"SQL(
                    WITH input AS (SELECT * FROM jsonb_to_recordset($1::jsonb) AS x(id text,data text)),
                    changed AS (
                      UPDATE frame SET preprocessed_data=decode(input.data,'base64'),status='preprocessed',updated_at=now()
                      FROM input WHERE frame.id=input.id::uuid RETURNING frame.id
                    )
                    INSERT INTO frame_outbox(frame_id) SELECT id FROM changed ON CONFLICT DO NOTHING
                )SQL",
                          {updates.dump()});
            }
            if (due(last_heartbeat))
                heartbeat(data, "frame_preprocessor", id);
            empty = frames.rows() == 0;
            tx.commit();
        }
        if (empty && !pause_for(std::chrono::milliseconds(200)))
            break;
    }
}
void queue_prediction(Db &data, const Json &message) {
    if (message.at("source").get<std::string>() != "rtsp-analytics-system")
        return;
    auto id = normalize_uuid(message.at("request_id").get<std::string>());
    if (!valid_uuid(id))
        throw std::invalid_argument("invalid frame id");
    (void)message.at("prediction").at("is_human_in_frame").get<bool>();
    (void)parse_time(message.at("created_at").get<std::string>());
    data.exec("INSERT INTO prediction_inbox(frame_id,payload) SELECT id,$2::jsonb FROM frame WHERE "
              "id=$1 AND status!='processed' ON CONFLICT DO NOTHING",
              {id, message.dump()});
}
void drain_predictions(Db &data, Db &service, StatusCache &cache) {
    auto streams = service.exec("SELECT id FROM stream WHERE status='active'");
    for (int i = 0; i < streams.rows(); ++i) {
        auto rows =
            data.exec("SELECT p.frame_id,p.payload FROM prediction_inbox p JOIN frame f ON "
                      "f.id=p.frame_id WHERE f.stream_id=$1 ORDER BY p.received_at LIMIT 100",
                      {streams.get(i, "id")});
        for (int j = 0; j < rows.rows(); ++j) {
            save_prediction(data, service, cache, Json::parse(rows.get(j, "payload")));
            data.exec("DELETE FROM prediction_inbox p USING frame f WHERE p.frame_id=f.id AND "
                      "f.id=$1 AND f.status='processed'",
                      {rows.get(j, "frame_id")});
        }
    }
}
void save_prediction(Db &data, Db &service, StatusCache &cache, const Json &message) {
    if (message.at("source").get<std::string>() != "rtsp-analytics-system")
        return;
    const auto frame_id = normalize_uuid(message.at("request_id").get<std::string>());
    if (!valid_uuid(frame_id))
        throw std::invalid_argument("invalid frame id");
    const auto value = message.at("prediction").at("is_human_in_frame").get<bool>();
    const auto created = parse_time(message.at("created_at").get<std::string>());
    Transaction tx(data);
    auto rows = data.exec("SELECT stream_id,status FROM frame WHERE id=$1 FOR UPDATE", {frame_id});
    if (!rows.rows() || rows.get(0, "status") == "new") {
        tx.commit();
        return;
    }
    auto id = rows.get(0, "stream_id");
    if (!cache.get(service, id).starts_with("active:")) {
        tx.commit();
        return;
    }
    data.exec("INSERT INTO prediction(frame_id,stream_id,is_human_in_frame,created_at) "
              "VALUES($1,$2,$3::boolean,$4) ON CONFLICT(frame_id) DO NOTHING",
              {frame_id, id, value ? "true" : "false", timestamp(created)});
    data.exec("UPDATE frame SET status='processed',updated_at=now() WHERE id=$1", {frame_id});
    heartbeat(data, "prediction_reader", id);
    tx.commit();
}
void prediction_heartbeats(Db &data, Db &service, StatusCache &cache) {
    auto streams = service.exec("SELECT id FROM stream WHERE status='active'");
    Transaction tx(data);
    for (int i = 0; i < streams.rows(); ++i) {
        auto id = streams.get(i, "id");
        if (cache.get(service, id).starts_with("active:"))
            heartbeat(data, "prediction_reader", id);
    }
    tx.commit();
}
}
