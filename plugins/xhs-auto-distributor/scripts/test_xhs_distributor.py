import importlib.util
import json
import sqlite3
import sys
import tempfile
import threading
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


MODULE_PATH = Path(__file__).with_name("xhs_distributor.py")
SPEC = importlib.util.spec_from_file_location("xhs_distributor", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
distributor = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = distributor
SPEC.loader.exec_module(distributor)


class FakeLocalSend:
    def __init__(self):
        self.messages = []
        self.uploads = {}
        self.prepared_media = {}
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):  # noqa: N802
                parsed = urllib.parse.urlparse(self.path)
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)
                if parsed.path == "/api/localsend/v2/prepare-upload":
                    payload = json.loads(body.decode("utf-8"))
                    files = payload["files"]
                    only_file = next(iter(files.values())) if len(files) == 1 else None
                    if only_file and only_file.get("fileType") == "text/plain" and only_file.get("preview") is not None:
                        owner.messages.append(only_file["preview"])
                        self.send_response(204)
                        self.end_headers()
                        return
                    session = "test-session"
                    tokens = {}
                    for file_id, value in files.items():
                        tokens[file_id] = "token-" + file_id
                        owner.prepared_media[file_id] = value
                    response = json.dumps({"sessionId": session, "files": tokens}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(response)))
                    self.end_headers()
                    self.wfile.write(response)
                    return
                if parsed.path == "/api/localsend/v2/upload":
                    query = urllib.parse.parse_qs(parsed.query)
                    owner.uploads[query["fileId"][0]] = body
                    self.send_response(200)
                    self.end_headers()
                    return
                self.send_error(404)

            def log_message(self, format_string, *args):
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def port(self):
        return self.server.server_address[1]

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


class DistributorTests(unittest.TestCase):
    def test_scan_unified_and_legacy_text(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            unified = root / "家居" / "W0001"
            unified.mkdir(parents=True)
            (unified / "10.jpg").write_bytes(b"ten")
            (unified / "02.jpg").write_bytes(b"two")
            (unified / "文案.txt").write_text("整段文案", encoding="utf-8")
            legacy = root / "美妆" / "M0001"
            legacy.mkdir(parents=True)
            (legacy / "01.png").write_bytes(b"image")
            (legacy / "标题.txt").write_text("标题", encoding="utf-8")
            (legacy / "正文和话题.txt").write_text("正文 #话题", encoding="utf-8")

            packages, issues = distributor.scan_packages(root)

            self.assertEqual([], issues)
            self.assertEqual(2, len(packages))
            by_key = {package.key: package for package in packages}
            self.assertEqual(["02.jpg", "10.jpg"], [item.name for item in by_key[("家居", "W0001")].media])
            self.assertEqual("标题\n\n正文 #话题", by_key[("美妆", "M0001")].text)

    def test_plan_keeps_one_active_work_per_device(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for work_id in ("W0001", "W0002", "W0003"):
                work = root / "家居" / work_id
                work.mkdir(parents=True)
                (work / "01.jpg").write_bytes(work_id.encode("utf-8"))
                (work / "文案.txt").write_text(work_id, encoding="utf-8")
            packages, issues = distributor.scan_packages(root)
            devices = [
                distributor.Device(alias="家居-A01", business="家居"),
                distributor.Device(alias="家居-A02", business="家居"),
            ]
            connection = sqlite3.connect(":memory:")
            connection.row_factory = sqlite3.Row
            connection.execute(
                """
                CREATE TABLE deliveries (
                    business TEXT, work_id TEXT, device_alias TEXT, status TEXT,
                    content_digest TEXT, media_count INTEGER, attempts INTEGER,
                    last_error TEXT, updated_at TEXT, PRIMARY KEY (business, work_id)
                )
                """
            )
            first = next(item for item in packages if item.work_id == "W0001")
            connection.execute(
                "INSERT INTO deliveries VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                ("家居", "W0001", "家居-A01", "delivered", first.digest, 1, 1, None, distributor.utc_now()),
            )

            plan = distributor.build_plan(connection, packages, devices, issues)

            self.assertEqual([("W0002", "家居-A02")], [(item.package.work_id, item.device.alias) for item in plan.assignments])
            self.assertEqual(["W0003"], [item.work_id for item in plan.waiting])
            self.assertEqual("家居-A01", plan.busy[0]["device_alias"])

    def test_protocol_sends_media_then_message(self):
        receiver = FakeLocalSend()
        try:
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                media = root / "01.jpg"
                media.write_bytes(b"image-payload")
                package = distributor.WorkPackage(
                    business="家居",
                    work_id="W0001",
                    directory=root,
                    media=(media,),
                    text="发布文案 #测试",
                    digest="digest",
                )
                config = distributor.initial_config(root)
                config["delivery"]["message_delay_seconds"] = 0
                target = distributor.DiscoveredDevice(
                    alias="家居-A01",
                    ip="127.0.0.1",
                    port=receiver.port,
                    protocol="http",
                    fingerprint="test",
                )

                distributor.LocalSendClient(config).send_work(target, package)

                self.assertEqual(["发布文案 #测试"], receiver.messages)
                self.assertEqual([b"image-payload"], list(receiver.uploads.values()))
                prepared = next(iter(receiver.prepared_media.values()))
                self.assertEqual("01.jpg", prepared["fileName"])
                self.assertEqual("image/jpeg", prepared["fileType"])
        finally:
            receiver.close()

    def test_dispatch_requires_explicit_confirmation(self):
        args = type("Args", (), {"confirm": False})()
        with tempfile.TemporaryDirectory() as directory:
            result = distributor.command_dispatch(args, Path(directory) / "missing.json")
        self.assertEqual(2, result)


if __name__ == "__main__":
    unittest.main()
