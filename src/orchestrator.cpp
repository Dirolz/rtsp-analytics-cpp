#include "rtsp/orchestrator.hpp"
#include <array>
namespace rtsp {
namespace {
constexpr std::array<const char *, 3> columns = {
    "heartbeat_frame_reader", "heartbeat_frame_preprocessor", "heartbeat_prediction_reader"};
std::chrono::seconds ttl() {
    return std::chrono::seconds(env_int("HEARTBEAT_TTL_SECONDS", 60));
}
std::string projection() {
    std::string sql = "id,status,can_restart,name,url," + utc_sql("last_startup_at") +
                      " AS startup," + utc_sql("last_event_at") + " AS last_event";
    for (const auto *c : columns)
        sql += "," + utc_sql(c) + " AS " + c;
    return sql;
}
StreamHealth health(const Result &r, int row) {
    StreamHealth h;
    h.status = r.get(row, "status");
    h.can_restart = r.boolean(row, "can_restart");
    h.startup = parse_time(r.get(row, "startup"));
    for (size_t i = 0; i < columns.size(); ++i)
        if (!r.null(row, columns[i]))
            h.heartbeats[i] = parse_time(r.get(row, columns[i]));
    return h;
}
void transition(Db &db, const std::string &id, const std::string &status) {
    db.exec("UPDATE stream SET status=$2,updated_at=now() WHERE id=$1", {id, status});
    db.exec("INSERT INTO status_history(stream_id,status) VALUES($1,$2)", {id, status});
    debug("stream state changed");
}
}
void orchestrate_event(Db &db, const Event &event) {
    Transaction tx(db);
    if (!accept_event(db, event)) {
        tx.commit();
        return;
    }
    db.exec("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", {event.stream_id});
    auto rows = db.exec("SELECT " + projection() + " FROM stream WHERE id=$1 FOR UPDATE",
                        {event.stream_id});
    if (rows.rows() && parse_time(rows.get(0, "last_event")) > event.created_at) {
        tx.commit();
        return;
    }
    if (event.type == "init_startup") {
        if (!rows.rows()) {
            db.exec("INSERT INTO stream(id,name,url,status,last_startup_at,last_event_at) "
                    "VALUES($1,$2,$3,'init_startup',$4,$4)",
                    {event.stream_id, event.name, event.url, timestamp(event.created_at)});
            db.exec("INSERT INTO status_history(stream_id,status) VALUES($1,'init_startup')",
                    {event.stream_id});
        } else if (rows.get(0, "status") == "inactive" ||
                   (event.source == "api" && (rows.get(0, "status") == "init_shutdown" ||
                                              rows.get(0, "status") == "in_shutdown_processing"))) {
            db.exec("UPDATE stream SET "
                    "name=$2,url=$3,last_startup_at=$4,last_event_at=$4,heartbeat_frame_reader="
                    "NULL,heartbeat_frame_preprocessor=NULL,heartbeat_prediction_reader=NULL,can_"
                    "restart=CASE WHEN $5='api' THEN true ELSE can_restart END WHERE id=$1",
                    {event.stream_id, event.name, event.url, timestamp(event.created_at),
                     event.source});
            transition(db, event.stream_id, "init_startup");
        }
    } else if (rows.rows()) {
        db.exec("UPDATE stream SET last_event_at=$2,can_restart=CASE WHEN $3='api' THEN false ELSE "
                "can_restart END WHERE id=$1",
                {event.stream_id, timestamp(event.created_at), event.source});
        if (rows.get(0, "status") != "inactive" && rows.get(0, "status") != "init_shutdown" &&
            rows.get(0, "status") != "in_shutdown_processing")
            transition(db, event.stream_id, "init_shutdown");
    }
    tx.commit();
}
void orchestrate_heartbeat(Db &db, const Json &message, Time now) {
    auto source = message.at("source").get<std::string>();
    std::string column;
    if (source == "frame_reader")
        column = columns[0];
    else if (source == "frame_preprocessor")
        column = columns[1];
    else if (source == "prediction_reader")
        column = columns[2];
    else
        throw std::invalid_argument("invalid heartbeat source");
    auto id = normalize_uuid(message.at("stream_id").get<std::string>());
    auto created = parse_time(message.at("created_at").get<std::string>());
    if (!valid_uuid(id) || created > now + std::chrono::seconds(5))
        throw std::invalid_argument("invalid heartbeat");
    Transaction tx(db);
    auto exists = db.exec("SELECT id FROM stream WHERE id=$1 FOR UPDATE", {id});
    if (!exists.rows()) {
        tx.commit();
        return;
    }
    db.exec(
        "UPDATE stream SET " + column + "=GREATEST(" + column +
            ",$2::timestamptz),updated_at=now() WHERE id=$1 AND $2::timestamptz>=last_startup_at",
        {id, timestamp(created)});
    auto rows = db.exec("SELECT " + projection() + " FROM stream WHERE id=$1", {id});
    auto h = health(rows, 0);
    auto next = after_heartbeat(h, now, ttl());
    if (next != h.status)
        transition(db, id, next);
    tx.commit();
}
void scan_streams(Db &db, Time now) {
    // Row locks serialize scanners across replicas; outbox uniqueness prevents pending duplicates.
    Transaction tx(db);
    auto rows =
        db.exec("SELECT " + projection() + " FROM stream ORDER BY id FOR UPDATE SKIP LOCKED");
    for (int i = 0; i < rows.rows(); ++i) {
        auto h = health(rows, i);
        auto action = scan_action(h, now, ttl());
        if (action.empty())
            continue;
        auto id = rows.get(i, "id");
        if (action == "init_startup" || action == "init_shutdown") {
            db.exec("INSERT INTO event_outbox(event_id,type,stream_id,rtsp_url,name) "
                    "VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
                    {uuid(), action, id, rows.get(i, "url"), rows.get(i, "name")});
        } else
            transition(db, id, action);
    }
    tx.commit();
}
}
