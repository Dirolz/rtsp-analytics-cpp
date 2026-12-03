#!/usr/bin/env python3
"""Exercise a running Compose stack against a real RTSP source."""
import argparse
import json
import time
import urllib.error
import urllib.request
import uuid

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("rtsp_url")
    parser.add_argument("--api", default="http://localhost:8080")
    parser.add_argument("--timeout", type=int, default=180)
    args = parser.parse_args()
    stream_id = str(uuid.uuid4())
    def call(action, body=None):
        url = f"{args.api}/v1/stream/{action}/{stream_id}"
        request = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else None, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=20) as response:
            return json.load(response)
    started = False
    try:
        body = {"request_id": str(uuid.uuid4()), "rtsp_url": args.rtsp_url, "name": "Smoke test"}
        first = call("startup", body)
        started = True
        assert call("startup", body) == first, "Idempotency response differs"
        deadline = time.monotonic() + args.timeout
        while time.monotonic() < deadline:
            try:
                result = call("status")
                if result["details"]["status"] == "active":
                    break
            except urllib.error.HTTPError as error:
                if error.code != 404:
                    raise
            time.sleep(2)
        else:
            raise SystemExit("Stream did not reach active state")
        print(json.dumps(call("prediction"), ensure_ascii=False, indent=2))
        print("Smoke test passed")
    finally:
        if started:
            print(json.dumps(call("shutdown", {"request_id": str(uuid.uuid4())}), ensure_ascii=False))

if __name__ == "__main__":
    main()
