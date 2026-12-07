#!/usr/bin/env python3
"""Check the deployed Jar over HTTP using the documented demo seed."""
import argparse
from contextlib import closing
from http.client import HTTPConnection
import json
import os
import time
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=9199)
    parser.add_argument("--phase", choices=["cycle", "before-restart", "after-restart"], default="cycle")
    parser.add_argument("--cookie-file", type=Path, help="private file to save or reuse both sessions across restart")
    parser.add_argument("--settle-timeout", type=float, default=25)
    args = parser.parse_args()
    if args.phase != "cycle" and args.cookie_file is None:
        parser.error("restart phases require --cookie-file")
    with closing(HTTPConnection("127.0.0.1", args.port, timeout=10)) as connection:
        def call(path, *, cookie=None, blog=None, status=200, code=0):
            headers = {"Cookie": cookie} if cookie else {}
            method, payload = "GET", None
            if blog is not None:
                method, payload = "POST", json.dumps({"blogId": blog})
                headers["Content-Type"] = "application/json"
            connection.request(method, "/api" + path, payload, headers)
            response = connection.getresponse()
            body = response.read()
            assert response.status == status, (path, response.status, body)
            if path == "/index":
                assert body == b"hello world"
                return None, None
            envelope = json.loads(body)
            assert envelope["code"] == code, (path, envelope)
            return envelope["data"], response.getheader("Set-Cookie")

        def login(user):
            data, cookie = call(f"/user/login?userId={user}")
            assert data["id"] == str(user)
            return cookie.split(";", 1)[0]

        def state(cookie, liked, count):
            detail, _ = call("/blog/get?blogId=201", cookie=cookie)
            blogs, _ = call("/blog/list", cookie=cookie)
            listing = next(row for row in blogs if row["id"] == detail["id"])
            assert detail["hasThumb"] is liked and listing["hasThumb"] is liked
            deadline = time.monotonic() + args.settle_timeout
            while detail["thumbCount"] != count:
                assert time.monotonic() < deadline, (detail, count)
                time.sleep(.1)
                detail, _ = call("/blog/get?blogId=201", cookie=cookie)
                assert detail["hasThumb"] is liked

        call("/index")
        assert call("/user/get/login")[0] is None
        count = 1 if args.phase == "after-restart" else 0
        state(None, None, count)
        if args.phase == "after-restart":
            first, second = json.loads(args.cookie_file.read_text())
        else:
            first, second = login(101), login(102)
        assert first.startswith("SESSION=") and second.startswith("SESSION=")
        assert call("/user/get/login", cookie=first)[0]["id"] == "101"
        assert call("/user/get/login", cookie=second)[0]["id"] == "102"
        state(first, bool(count), count)
        if args.phase != "after-restart":
            assert call("/thumb/do", cookie=first, blog="201")[0] is True
        state(first, True, 1)
        state(second, False, 1)
        call("/thumb/do", cookie=first, blog="201", status=409, code=40900)
        if args.phase == "before-restart":
            with os.fdopen(os.open(args.cookie_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
                json.dump([first, second], output)
        else:
            assert call("/thumb/undo", cookie=first, blog="201")[0] is True
            state(first, False, 0)
            call("/thumb/undo", cookie=first, blog="201", status=409, code=40900)
    print("HTTP smoke passed:", args.phase)


if __name__ == "__main__":
    main()
