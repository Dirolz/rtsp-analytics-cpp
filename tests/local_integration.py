#!/usr/bin/env python3
"""Disposable PostgreSQL + Redis + librdkafka mock cluster; never touches existing DBs."""
import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import pwd
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]

def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]

def wait_for(test, seconds=30):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if test():
            return
        time.sleep(0.1)
    raise AssertionError("Timed out waiting for integration condition")

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, default=ROOT / "build")
    args = parser.parse_args()
    build = args.build_dir.resolve()
    pg_bin = Path(os.environ.get("PG_BIN", "/usr/lib/postgresql/14/bin"))
    if not (pg_bin / "initdb").exists():
        candidates = sorted(Path("/usr/lib/postgresql").glob("*/bin/initdb"))
        if not candidates:
            raise SystemExit("PostgreSQL server binaries required; set PG_BIN")
        pg_bin = candidates[-1].parent
    if not shutil.which("redis-server"):
        raise SystemExit("redis-server required in PATH")
    temp = Path(tempfile.mkdtemp(prefix="rtsp-integration-"))
    temp.chmod(0o755)
    processes = []
    handles = []
    pg_started = False
    pg_data = temp / "postgres"
    pg_data.mkdir()
    prefix = []
    if os.geteuid() == 0:
        owner = pwd.getpwnam("postgres")
        os.chown(pg_data, owner.pw_uid, owner.pw_gid)
        prefix = ["runuser", "-u", "postgres", "--"]
    pg_port, redis_port, api_port = free_port(), free_port(), free_port()
    print(f"Integration artifacts: {temp}", flush=True)
    def run(command, **kwargs):
        return subprocess.run(command, check=True, cwd=temp, **kwargs)
    def start(name, command, env):
        log = open(temp / f"{name}.log", "w")
        handles.append(log)
        process = subprocess.Popen(command, env=env, stdout=log, stderr=subprocess.STDOUT)
        processes.append(process)
        return process
    psql = [str(pg_bin / "psql"), "-h", "127.0.0.1", "-p", str(pg_port), "-U", "postgres", "-v", "ON_ERROR_STOP=1"]
    def sql(database, statement):
        return subprocess.check_output(psql + ["-d", database, "-At", "-c", statement], text=True).strip()
    try:
        run(prefix + [str(pg_bin / "initdb"), "-D", str(pg_data), "-U", "postgres", "-A", "trust", "--no-locale", "--encoding=UTF8"], stdout=subprocess.DEVNULL)
        run(prefix + [str(pg_bin / "pg_ctl"), "-D", str(pg_data), "-l", str(pg_data / "server.log"), "-o", f"-h 127.0.0.1 -p {pg_port} -k {pg_data}", "-w", "start"], stdout=subprocess.DEVNULL)
        pg_started = True
        schemas = {"api": "api", "orchestrator": "orchestrator", "data": "data", "reader": "worker", "preprocessor": "worker", "prediction": "worker"}
        env = os.environ.copy()
        for database, schema in schemas.items():
            sql("postgres", f"CREATE DATABASE {database}")
            run(psql + ["-d", database, "-f", str(ROOT / "sql" / f"{schema}.sql")], stdout=subprocess.DEVNULL)
        def dsn(database):
            return f"postgresql://postgres@127.0.0.1:{pg_port}/{database}?connect_timeout=3"
        env.update(API_DB_DSN=dsn("api"), ORCHESTRATOR_DB_DSN=dsn("orchestrator"), DATA_DB_DSN=dsn("data"), SERVICE_DB_DSN=dsn("reader"), REDIS_HOST="127.0.0.1", REDIS_PORT=str(redis_port), API_PORT=str(api_port), LOG_LEVEL="INFO", TEST_DATABASES_READY="1", SEND_INTERVAL_SECONDS="1", SEND_RETRY_SECONDS="1", WORKER_HEARTBEAT_SECONDS="1")
        start("redis", ["redis-server", "--bind", "127.0.0.1", "--port", str(redis_port), "--save", "", "--appendonly", "no"], env)
        video = temp / "fixture.avi"
        run([str(build / "video-fixture"), str(video)], env=env)
        env["TEST_VIDEO"] = str(video)
        with open(temp / "database-tests.log", "w") as log:
            run([str(build / "database-tests")], env=env, stdout=log, stderr=subprocess.STDOUT)
        print("Database, reader, preprocessor and prediction integration checks passed", flush=True)
        # Clean test rows in these disposable databases before testing the actual processes.
        for database in schemas:
            tables = sql(database, "SELECT string_agg(quote_ident(tablename),',') FROM pg_tables WHERE schemaname='public'")
            sql(database, f"TRUNCATE {tables} RESTART IDENTITY CASCADE")
        broker_log = open(temp / "broker.log", "w")
        handles.append(broker_log)
        broker = subprocess.Popen([str(build / "mock-broker")], stdout=subprocess.PIPE, stderr=broker_log, env=env, text=True)
        processes.append(broker)
        env["KAFKA_BROKERS"] = broker.stdout.readline().strip()
        assert env["KAFKA_BROKERS"], "mock broker did not start"
        for name in ["api", "orchestrator", "sender", "inference"]:
            start(name, [str(build / name)], env)
        for name, database in [("frame-preprocessor", "preprocessor"), ("prediction-reader", "prediction")]:
            worker_env = dict(env, SERVICE_DB_DSN=dsn(database))
            start(name, [str(build / name)], worker_env)
        def http(path, body=None):
            request = urllib.request.Request(f"http://127.0.0.1:{api_port}{path}", data=json.dumps(body).encode() if body is not None else None, headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(request, timeout=15) as response:
                    return response.status, json.load(response)
            except urllib.error.HTTPError as error:
                return error.code, json.load(error)
        def healthy():
            try:
                return http("/health")[0] == 200
            except OSError:
                return False
        wait_for(healthy)
        import uuid
        stream_id, request_id = str(uuid.uuid4()), str(uuid.uuid4())
        body = {"request_id": request_id, "rtsp_url": "rtsp://127.0.0.1:8554/test", "name": "Integration"}
        path = f"/v1/stream/startup/{stream_id}"
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            responses = list(pool.map(lambda _: http(path, body), range(8)))
        assert all(response == responses[0] and response[0] == 200 for response in responses), responses
        assert sql("api", f"SELECT count(*) FROM event_outbox WHERE stream_id='{stream_id}'") == "1"
        wait_for(lambda: sql("preprocessor", f"SELECT count(*) FROM stream WHERE id='{stream_id}' AND status='active'") == "1")
        wait_for(lambda: sql("prediction", f"SELECT count(*) FROM stream WHERE id='{stream_id}' AND status='active'") == "1")
        # Recorded JPEGs enter data-db exactly where the separately tested frame-reader writes them.
        frame_id = str(uuid.uuid4())
        raw = Path(str(video) + ".jpg").read_bytes().hex()
        sql("data", f"INSERT INTO frame(id,order_id,stream_id,status,data,hashsum) VALUES('{frame_id}',1,'{stream_id}','new',decode('{raw}','hex'),'{frame_id}')")
        wait_for(lambda: sql("data", f"SELECT count(*) FROM prediction WHERE frame_id='{frame_id}'") == "1", 45)
        assert sql("data", f"SELECT status FROM frame WHERE id='{frame_id}'") == "processed"
        assert sql("data", "SELECT count(*) FROM frame_outbox WHERE is_sent_inference") == "1"
        assert http(f"/v1/stream/prediction/{stream_id}")[0] == 200
        assert http("/v1/stream/status/not-uuid")[0] == 400
        stop = {"request_id": str(uuid.uuid4())}
        assert http(f"/v1/stream/shutdown/{stream_id}", stop)[0] == 200
        wait_for(lambda: sql("orchestrator", f"SELECT can_restart FROM stream WHERE id='{stream_id}'") == "f")
        wait_for(lambda: sql("preprocessor", f"SELECT status FROM stream WHERE id='{stream_id}'") == "inactive")
        wait_for(lambda: sql("prediction", f"SELECT status FROM stream WHERE id='{stream_id}'") == "inactive")
        assert all(process.poll() is None for process in processes), "a service exited unexpectedly"
        print("Cross-process API -> outbox -> Kafka -> OpenCV -> inference -> prediction checks passed", flush=True)
        print("The Kafka mock is not a real broker; Docker Compose and live RTSP need a separate smoke test.", flush=True)
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
        for process in reversed(processes):
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        for handle in handles:
            handle.close()
        if pg_started:
            subprocess.run(prefix + [str(pg_bin / "pg_ctl"), "-D", str(pg_data), "-m", "fast", "-w", "stop"], stdout=subprocess.DEVNULL, check=False, cwd=temp)
        print(f"Logs retained at {temp}", flush=True)

if __name__ == "__main__":
    main()
