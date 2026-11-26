#!/usr/bin/env python3
"""Plan and send Xiaohongshu work packages to LocalSend receivers.

The implementation intentionally uses only the Python standard library so the
plugin can run on a stock Mac without a package installation step.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import http.client
import json
import mimetypes
import os
import re
import socket
import sqlite3
import ssl
import sys
import threading
import time
import urllib.parse
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple


APP_NAME = "xhs-auto-distributor"
DEFAULT_CONFIG = Path.home() / ".config" / APP_NAME / "config.json"
MEDIA_EXTENSIONS = {
    ".jpg",
    ".jpeg",
    ".png",
    ".webp",
    ".heic",
    ".heif",
    ".mp4",
    ".mov",
    ".m4v",
}
ACTIVE_STATUSES = {"sending", "delivered", "failed"}
MULTICAST_ADDRESS = "224.0.0.167"
MULTICAST_PORT = 53317


class ConfigError(RuntimeError):
    pass


class ProtocolError(RuntimeError):
    def __init__(self, message: str, status: Optional[int] = None) -> None:
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class WorkPackage:
    business: str
    work_id: str
    directory: Path
    media: Tuple[Path, ...]
    text: str
    digest: str

    @property
    def key(self) -> Tuple[str, str]:
        return self.business, self.work_id


@dataclass(frozen=True)
class Device:
    alias: str
    business: str
    enabled: bool = True
    ip: Optional[str] = None
    port: int = MULTICAST_PORT
    protocol: str = "http"
    fingerprint: Optional[str] = None


@dataclass(frozen=True)
class DiscoveredDevice:
    alias: str
    ip: str
    port: int
    protocol: str
    fingerprint: str
    device_model: Optional[str] = None
    device_type: Optional[str] = None


@dataclass(frozen=True)
class Assignment:
    package: WorkPackage
    device: Device
    action: str


@dataclass
class Plan:
    assignments: List[Assignment]
    waiting: List[WorkPackage]
    busy: List[sqlite3.Row]
    issues: List[str]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def natural_key(value: str) -> List[Tuple[int, Any]]:
    return [(1, int(part)) if part.isdigit() else (0, part.casefold()) for part in re.split(r"(\d+)", value)]


def stable_sender_fingerprint() -> str:
    return hashlib.sha256(uuid.uuid4().bytes).hexdigest()


def atomic_write_json(file_path: Path, value: Dict[str, Any]) -> None:
    file_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = file_path.with_name(file_path.name + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(str(temporary), str(file_path))


def initial_config(workspace: Path) -> Dict[str, Any]:
    return {
        "workspace": str(workspace.resolve()),
        "sender": {
            "alias": "小红书分发电脑",
            "fingerprint": stable_sender_fingerprint(),
            "discovery_port": 53318,
        },
        "devices": [],
        "delivery": {
            "parallel_devices": 4,
            "request_timeout_seconds": 300,
            "discovery_seconds": 5,
            "message_delay_seconds": 1.0,
        },
    }


def load_config(config_path: Path) -> Dict[str, Any]:
    if not config_path.is_file():
        raise ConfigError("配置不存在：{}。请先运行 init。".format(config_path))
    try:
        config = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ConfigError("无法读取配置 {}：{}".format(config_path, exc)) from exc

    if not isinstance(config, dict):
        raise ConfigError("配置根节点必须是 JSON 对象。")
    workspace = config.get("workspace")
    sender = config.get("sender")
    devices = config.get("devices")
    if not isinstance(workspace, str) or not workspace:
        raise ConfigError("配置缺少 workspace。")
    if not isinstance(sender, dict) or not sender.get("alias") or not sender.get("fingerprint"):
        raise ConfigError("配置缺少稳定的 sender.alias 或 sender.fingerprint。")
    if not isinstance(devices, list):
        raise ConfigError("配置 devices 必须是数组。")
    aliases = [item.get("alias") for item in devices if isinstance(item, dict)]
    if len(aliases) != len(set(aliases)):
        raise ConfigError("设备别名不能重复。")
    return config


def parse_devices(config: Dict[str, Any]) -> List[Device]:
    result: List[Device] = []
    for raw in config.get("devices", []):
        if not isinstance(raw, dict):
            raise ConfigError("devices 中存在非对象条目。")
        alias = str(raw.get("alias", "")).strip()
        business = str(raw.get("business", "")).strip()
        if not alias or not business:
            raise ConfigError("每个设备都必须配置 alias 和 business。")
        protocol = str(raw.get("protocol", "http")).lower()
        if protocol not in {"http", "https"}:
            raise ConfigError("设备 {} 的 protocol 只能是 http 或 https。".format(alias))
        result.append(
            Device(
                alias=alias,
                business=business,
                enabled=bool(raw.get("enabled", True)),
                ip=raw.get("ip") or None,
                port=int(raw.get("port", MULTICAST_PORT)),
                protocol=protocol,
                fingerprint=raw.get("fingerprint") or None,
            )
        )
    return result


def read_text_file(file_path: Path) -> str:
    try:
        return file_path.read_text(encoding="utf-8-sig").strip()
    except UnicodeDecodeError as exc:
        raise ValueError("{} 不是 UTF-8 文本".format(file_path.name)) from exc


def package_digest(media: Sequence[Path], text: str) -> str:
    digest = hashlib.sha256()
    for media_path in media:
        digest.update(media_path.name.encode("utf-8"))
        with media_path.open("rb") as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(chunk)
    digest.update(b"\0text\0")
    digest.update(text.encode("utf-8"))
    return digest.hexdigest()


def scan_packages(workspace: Path) -> Tuple[List[WorkPackage], List[str]]:
    packages: List[WorkPackage] = []
    issues: List[str] = []
    if not workspace.is_dir():
        return packages, ["作品目录不存在：{}".format(workspace)]

    businesses = sorted(
        (item for item in workspace.iterdir() if item.is_dir() and not item.name.startswith(".")),
        key=lambda item: natural_key(item.name),
    )
    for business_dir in businesses:
        work_dirs = sorted(
            (item for item in business_dir.iterdir() if item.is_dir() and not item.name.startswith(".")),
            key=lambda item: natural_key(item.name),
        )
        for work_dir in work_dirs:
            label = "{}/{}".format(business_dir.name, work_dir.name)
            media = tuple(
                sorted(
                    (
                        item
                        for item in work_dir.iterdir()
                        if item.is_file() and item.suffix.casefold() in MEDIA_EXTENSIONS
                    ),
                    key=lambda item: natural_key(item.name),
                )
            )
            if not media:
                issues.append("{}：没有支持的图片或视频".format(label))
                continue
            try:
                preferred = work_dir / "文案.txt"
                if preferred.is_file():
                    text_value = read_text_file(preferred)
                else:
                    title_file = work_dir / "标题.txt"
                    body_file = work_dir / "正文和话题.txt"
                    if not title_file.is_file() or not body_file.is_file():
                        issues.append("{}：缺少 文案.txt，或缺少标题/正文兼容文件".format(label))
                        continue
                    parts = [read_text_file(title_file), read_text_file(body_file)]
                    text_value = "\n\n".join(part for part in parts if part)
                if not text_value:
                    issues.append("{}：文案为空".format(label))
                    continue
                packages.append(
                    WorkPackage(
                        business=business_dir.name,
                        work_id=work_dir.name,
                        directory=work_dir,
                        media=media,
                        text=text_value,
                        digest=package_digest(media, text_value),
                    )
                )
            except (OSError, ValueError) as exc:
                issues.append("{}：{}".format(label, exc))
    return packages, issues


def state_path(config_path: Path) -> Path:
    return config_path.with_name("state.sqlite3")


def open_state(config_path: Path) -> sqlite3.Connection:
    database_path = state_path(config_path)
    database_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(database_path))
    connection.row_factory = sqlite3.Row
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS deliveries (
            business TEXT NOT NULL,
            work_id TEXT NOT NULL,
            device_alias TEXT NOT NULL,
            status TEXT NOT NULL,
            content_digest TEXT NOT NULL,
            media_count INTEGER NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (business, work_id)
        )
        """
    )
    connection.execute("CREATE INDEX IF NOT EXISTS deliveries_device_status ON deliveries(device_alias, status)")
    connection.commit()
    return connection


def build_plan(
    connection: sqlite3.Connection,
    packages: Sequence[WorkPackage],
    devices: Sequence[Device],
    scan_issues: Sequence[str],
) -> Plan:
    assignments: List[Assignment] = []
    waiting: List[WorkPackage] = []
    busy: List[sqlite3.Row] = []
    issues = list(scan_issues)
    rows = list(connection.execute("SELECT * FROM deliveries ORDER BY business, work_id"))
    row_by_key = {(row["business"], row["work_id"]): row for row in rows}
    package_by_key = {package.key: package for package in packages}
    device_by_alias = {device.alias: device for device in devices if device.enabled}

    occupied: Dict[str, sqlite3.Row] = {}
    for row in rows:
        if row["status"] in ACTIVE_STATUSES:
            occupied[row["device_alias"]] = row

    for row in rows:
        if row["status"] != "failed":
            continue
        package = package_by_key.get((row["business"], row["work_id"]))
        device = device_by_alias.get(row["device_alias"])
        if package is None:
            issues.append("失败任务 {}/{} 的作品目录已不存在".format(row["business"], row["work_id"]))
            busy.append(row)
            continue
        if device is None:
            issues.append("失败任务 {}/{} 的设备 {} 已停用或不存在".format(row["business"], row["work_id"], row["device_alias"]))
            busy.append(row)
            continue
        if package.digest != row["content_digest"]:
            issues.append("失败任务 {}/{} 的内容已变化，必须先人工核对并释放".format(row["business"], row["work_id"]))
            busy.append(row)
            continue
        assignments.append(Assignment(package=package, device=device, action="retry"))

    for row in rows:
        if row["status"] in {"sending", "delivered"}:
            busy.append(row)
        package = package_by_key.get((row["business"], row["work_id"]))
        if package is not None and row["status"] != "released" and package.digest != row["content_digest"]:
            issues.append("已记录任务 {}/{} 的内容已变化，不会自动重发".format(row["business"], row["work_id"]))

    devices_by_business: Dict[str, List[Device]] = {}
    retry_aliases = {assignment.device.alias for assignment in assignments}
    for device in devices:
        if not device.enabled or device.alias in occupied or device.alias in retry_aliases:
            continue
        devices_by_business.setdefault(device.business, []).append(device)
    for values in devices_by_business.values():
        values.sort(key=lambda item: natural_key(item.alias))

    new_by_business: Dict[str, List[WorkPackage]] = {}
    for package in packages:
        existing = row_by_key.get(package.key)
        if existing is not None and existing["status"] != "released":
            continue
        new_by_business.setdefault(package.business, []).append(package)
    for values in new_by_business.values():
        values.sort(key=lambda item: natural_key(item.work_id))

    for business in sorted(new_by_business, key=natural_key):
        candidates = new_by_business[business]
        available = devices_by_business.get(business, [])
        for package, device in zip(candidates, available):
            assignments.append(Assignment(package=package, device=device, action="new"))
        waiting.extend(candidates[len(available) :])

    assignments.sort(key=lambda item: (natural_key(item.package.business), natural_key(item.device.alias)))
    return Plan(assignments=assignments, waiting=waiting, busy=busy, issues=list(dict.fromkeys(issues)))


class DiscoveryRegistry:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._by_alias: Dict[str, List[DiscoveredDevice]] = {}

    def add(self, payload: Dict[str, Any], ip: str) -> None:
        alias = str(payload.get("alias", "")).strip()
        if not alias:
            return
        try:
            device = DiscoveredDevice(
                alias=alias,
                ip=ip,
                port=int(payload.get("port", MULTICAST_PORT)),
                protocol=str(payload.get("protocol", "https")).lower(),
                fingerprint=str(payload.get("fingerprint", "")),
                device_model=payload.get("deviceModel"),
                device_type=payload.get("deviceType"),
            )
        except (TypeError, ValueError):
            return
        with self._lock:
            items = self._by_alias.setdefault(alias, [])
            if not any(item.ip == device.ip and item.port == device.port for item in items):
                items.append(device)

    def all(self) -> List[DiscoveredDevice]:
        with self._lock:
            return [item for values in self._by_alias.values() for item in values]

    def unique(self, alias: str) -> Optional[DiscoveredDevice]:
        with self._lock:
            values = self._by_alias.get(alias, [])
            return values[0] if len(values) == 1 else None

    def duplicates(self) -> List[str]:
        with self._lock:
            return [alias for alias, values in self._by_alias.items() if len(values) > 1]


def sender_info(config: Dict[str, Any], port: Optional[int] = None, announce: Optional[bool] = None) -> Dict[str, Any]:
    sender = config["sender"]
    value: Dict[str, Any] = {
        "alias": sender["alias"],
        "version": "2.2",
        "deviceModel": "Codex auto distributor",
        "deviceType": "desktop",
        "fingerprint": sender["fingerprint"],
        "port": int(port if port is not None else sender.get("discovery_port", 53318)),
        "protocol": "http",
        "download": False,
    }
    if announce is not None:
        value["announce"] = announce
    return value


def discover_devices(config: Dict[str, Any], seconds: float) -> DiscoveryRegistry:
    registry = DiscoveryRegistry()
    response_info: Dict[str, Any] = {}

    class RegisterHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            if urllib.parse.urlparse(self.path).path != "/api/localsend/v2/register":
                self.send_error(404)
                return
            try:
                content_length = int(self.headers.get("Content-Length", "0"))
                payload = json.loads(self.rfile.read(content_length).decode("utf-8"))
                if isinstance(payload, dict):
                    registry.add(payload, self.client_address[0])
                body = json.dumps(response_info, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except Exception:
                self.send_error(400)

        def log_message(self, format_string: str, *args: Any) -> None:
            return

    requested_port = int(config["sender"].get("discovery_port", 53318))
    server = ThreadingHTTPServer(("0.0.0.0", requested_port), RegisterHandler)
    actual_port = int(server.server_address[1])
    response_info.update(sender_info(config, port=actual_port, announce=False))
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    stop_event = threading.Event()

    def listen_udp() -> None:
        listener: Optional[socket.socket] = None
        try:
            listener = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if hasattr(socket, "SO_REUSEPORT"):
                try:
                    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
                except OSError:
                    pass
            listener.bind(("", MULTICAST_PORT))
            membership = socket.inet_aton(MULTICAST_ADDRESS) + socket.inet_aton("0.0.0.0")
            listener.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, membership)
            listener.settimeout(0.25)
            while not stop_event.is_set():
                try:
                    data, origin = listener.recvfrom(65535)
                    payload = json.loads(data.decode("utf-8"))
                    if isinstance(payload, dict) and payload.get("fingerprint") != config["sender"]["fingerprint"]:
                        registry.add(payload, origin[0])
                except socket.timeout:
                    continue
                except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                    continue
        finally:
            if listener is not None:
                listener.close()

    listener_thread = threading.Thread(target=listen_udp, daemon=True)
    listener_thread.start()
    announcement = json.dumps(sender_info(config, port=actual_port, announce=True), ensure_ascii=False).encode("utf-8")
    sender_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    sender_socket.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 2)
    sender_socket.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    deadline = time.monotonic() + max(0.5, seconds)
    try:
        while time.monotonic() < deadline:
            for destination in ((MULTICAST_ADDRESS, MULTICAST_PORT), ("255.255.255.255", MULTICAST_PORT)):
                try:
                    sender_socket.sendto(announcement, destination)
                except OSError:
                    pass
            time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
    finally:
        sender_socket.close()
        stop_event.set()
        listener_thread.join(timeout=1)
        server.shutdown()
        server.server_close()
        server_thread.join(timeout=1)
    return registry


class LocalSendClient:
    def __init__(self, config: Dict[str, Any]) -> None:
        self.info = sender_info(config)
        delivery = config.get("delivery", {})
        self.timeout = float(delivery.get("request_timeout_seconds", 90))
        self.message_delay = float(delivery.get("message_delay_seconds", 1.0))

    def _connection(self, target: DiscoveredDevice) -> http.client.HTTPConnection:
        if target.protocol == "https":
            context = ssl.create_default_context()
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
            connection: http.client.HTTPConnection = http.client.HTTPSConnection(
                target.ip, target.port, timeout=self.timeout, context=context
            )
            connection.connect()
            if target.fingerprint:
                peer_certificate = connection.sock.getpeercert(binary_form=True)  # type: ignore[union-attr]
                actual = hashlib.sha256(peer_certificate).hexdigest().lower()
                expected = re.sub(r"[^0-9a-f]", "", target.fingerprint.lower())
                if expected and actual != expected:
                    connection.close()
                    raise ProtocolError("HTTPS 证书指纹与发现结果不一致")
            return connection
        return http.client.HTTPConnection(target.ip, target.port, timeout=self.timeout)

    def _json_post(self, target: DiscoveredDevice, route: str, payload: Dict[str, Any]) -> Tuple[int, bytes]:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        connection = self._connection(target)
        try:
            connection.request("POST", route, body=body, headers={"Content-Type": "application/json", "Content-Length": str(len(body))})
            response = connection.getresponse()
            response_body = response.read()
            return response.status, response_body
        finally:
            connection.close()

    def _upload(self, target: DiscoveredDevice, route: str, file_path: Path) -> None:
        connection = self._connection(target)
        try:
            connection.putrequest("POST", route)
            connection.putheader("Content-Type", "application/octet-stream")
            connection.putheader("Content-Length", str(file_path.stat().st_size))
            connection.endheaders()
            with file_path.open("rb") as source:
                for chunk in iter(lambda: source.read(1024 * 1024), b""):
                    connection.send(chunk)
            response = connection.getresponse()
            response_body = response.read()
            if response.status < 200 or response.status >= 300:
                raise ProtocolError("上传 {} 失败：HTTP {} {}".format(file_path.name, response.status, response_body.decode("utf-8", "replace")), response.status)
        finally:
            connection.close()

    @staticmethod
    def _hash_file(file_path: Path) -> str:
        digest = hashlib.sha256()
        with file_path.open("rb") as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    def send_media(self, target: DiscoveredDevice, media: Sequence[Path]) -> None:
        file_entries: Dict[str, Dict[str, Any]] = {}
        paths_by_id: Dict[str, Path] = {}
        for file_path in media:
            file_id = str(uuid.uuid4())
            paths_by_id[file_id] = file_path
            media_type = mimetypes.guess_type(file_path.name)[0] or "application/octet-stream"
            file_entries[file_id] = {
                "id": file_id,
                "fileName": file_path.name,
                "size": file_path.stat().st_size,
                "fileType": media_type,
                "sha256": self._hash_file(file_path),
                "preview": None,
                "metadata": None,
            }
        status, body = self._json_post(target, "/api/localsend/v2/prepare-upload", {"info": self.info, "files": file_entries})
        if status == 204:
            return
        if status != 200:
            raise self._prepare_error(status, body)
        try:
            response = json.loads(body.decode("utf-8"))
            session_id = str(response["sessionId"])
            tokens = response["files"]
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise ProtocolError("LocalSend prepare-upload 返回格式无效") from exc
        for file_id, file_path in paths_by_id.items():
            token = tokens.get(file_id)
            if token is None:
                continue
            query = urllib.parse.urlencode({"sessionId": session_id, "fileId": file_id, "token": token})
            self._upload(target, "/api/localsend/v2/upload?" + query, file_path)

    def send_message(self, target: DiscoveredDevice, message: str) -> None:
        encoded = message.encode("utf-8")
        file_id = str(uuid.uuid4())
        payload = {
            "info": self.info,
            "files": {
                file_id: {
                    "id": file_id,
                    "fileName": "message.txt",
                    "size": len(encoded),
                    "fileType": "text/plain",
                    "sha256": hashlib.sha256(encoded).hexdigest(),
                    "preview": message,
                    "metadata": None,
                }
            },
        }
        status, body = self._json_post(target, "/api/localsend/v2/prepare-upload", payload)
        if status not in {200, 204}:
            raise self._prepare_error(status, body)

    @staticmethod
    def _prepare_error(status: int, body: bytes) -> ProtocolError:
        labels = {
            401: "需要 PIN 或 PIN 错误",
            403: "接收端拒绝",
            409: "接收端正忙",
            429: "请求过多",
        }
        detail = labels.get(status, body.decode("utf-8", "replace") or "未知错误")
        return ProtocolError("LocalSend 准备发送失败：HTTP {} {}".format(status, detail), status)

    def send_work(self, target: DiscoveredDevice, package: WorkPackage) -> None:
        self.send_media(target, package.media)
        if self.message_delay > 0:
            time.sleep(self.message_delay)
        self.send_message(target, package.text)


def configured_target(device: Device, registry: DiscoveryRegistry) -> Optional[DiscoveredDevice]:
    if device.ip:
        return DiscoveredDevice(
            alias=device.alias,
            ip=device.ip,
            port=device.port,
            protocol=device.protocol,
            fingerprint=device.fingerprint or "",
        )
    return registry.unique(device.alias)


def print_plan(plan: Plan) -> None:
    print("分配预览")
    if plan.assignments:
        for assignment in plan.assignments:
            print(
                "  {}  {}/{} -> {}  媒体{}个".format(
                    "重试" if assignment.action == "retry" else "新任务",
                    assignment.package.business,
                    assignment.package.work_id,
                    assignment.device.alias,
                    len(assignment.package.media),
                )
            )
    else:
        print("  无可分发任务")
    if plan.waiting:
        print("等待空闲槽位")
        for package in plan.waiting:
            print("  {}/{}".format(package.business, package.work_id))
    if plan.busy:
        print("占用中的槽位")
        for row in plan.busy:
            print("  {} <- {}/{} ({})".format(row["device_alias"], row["business"], row["work_id"], row["status"]))
    if plan.issues:
        print("需要处理")
        for issue in plan.issues:
            print("  - {}".format(issue))


def load_plan(config_path: Path, config: Dict[str, Any]) -> Tuple[sqlite3.Connection, Plan]:
    workspace = Path(config["workspace"]).expanduser()
    packages, issues = scan_packages(workspace)
    devices = parse_devices(config)
    connection = open_state(config_path)
    return connection, build_plan(connection, packages, devices, issues)


def command_init(args: argparse.Namespace, config_path: Path) -> int:
    if config_path.exists() and not args.force:
        print("配置已存在：{}；如需替换请显式使用 --force。".format(config_path), file=sys.stderr)
        return 2
    workspace = Path(args.workspace).expanduser().resolve()
    workspace.mkdir(parents=True, exist_ok=True)
    atomic_write_json(config_path, initial_config(workspace))
    print("已创建配置：{}".format(config_path))
    print("作品目录：{}".format(workspace))
    return 0


def command_device(args: argparse.Namespace, config_path: Path) -> int:
    config = load_config(config_path)
    devices = config["devices"]
    if args.device_command == "list":
        if not devices:
            print("尚未配置设备。")
        for raw in devices:
            print(
                "{}  业务={}  {}  地址={}".format(
                    raw["alias"],
                    raw["business"],
                    "启用" if raw.get("enabled", True) else "停用",
                    raw.get("ip") or "自动发现",
                )
            )
        return 0

    if args.device_command == "add":
        new_value = {
            "alias": args.alias,
            "business": args.business,
            "enabled": not args.disabled,
            "ip": args.ip,
            "port": args.port,
            "protocol": args.protocol,
            "fingerprint": args.fingerprint,
        }
        existing_index = next((index for index, item in enumerate(devices) if item.get("alias") == args.alias), None)
        if existing_index is None:
            devices.append(new_value)
            action = "新增"
        else:
            devices[existing_index] = new_value
            action = "更新"
        atomic_write_json(config_path, config)
        print("已{}设备 {}（业务：{}）。".format(action, args.alias, args.business))
        return 0

    alias = args.alias
    match = next((item for item in devices if item.get("alias") == alias), None)
    if match is None:
        print("设备不存在：{}".format(alias), file=sys.stderr)
        return 2
    match["enabled"] = args.device_command == "enable"
    atomic_write_json(config_path, config)
    print("已{}设备 {}。".format("启用" if match["enabled"] else "停用", alias))
    return 0


def command_discover(args: argparse.Namespace, config_path: Path) -> int:
    config = load_config(config_path)
    seconds = float(args.seconds if args.seconds is not None else config.get("delivery", {}).get("discovery_seconds", 5))
    try:
        registry = discover_devices(config, seconds)
    except OSError as exc:
        print("发现服务启动失败：{}".format(exc), file=sys.stderr)
        return 2
    devices = sorted(registry.all(), key=lambda item: natural_key(item.alias))
    if not devices:
        print("没有发现 LocalSend 设备。请保持手机解锁并让 LocalSend 停留在前台。")
        return 1
    for device in devices:
        print("{}  {}://{}:{}  {}".format(device.alias, device.protocol, device.ip, device.port, device.device_model or ""))
    duplicates = registry.duplicates()
    if duplicates:
        print("重复别名：{}。请先改成唯一名称。".format("、".join(duplicates)), file=sys.stderr)
        return 2
    return 0


def command_doctor(args: argparse.Namespace, config_path: Path) -> int:
    failures = 0
    try:
        config = load_config(config_path)
        print("OK  配置：{}".format(config_path))
    except ConfigError as exc:
        print("FAIL  {}".format(exc))
        return 2
    workspace = Path(config["workspace"]).expanduser()
    if workspace.is_dir():
        print("OK  作品目录：{}".format(workspace))
    else:
        print("FAIL  作品目录不存在：{}".format(workspace))
        failures += 1
    try:
        devices = parse_devices(config)
        print("OK  已配置设备：{} 台（启用 {} 台）".format(len(devices), sum(1 for item in devices if item.enabled)))
    except ConfigError as exc:
        print("FAIL  {}".format(exc))
        failures += 1
        devices = []
    packages, issues = scan_packages(workspace)
    print("OK  有效作品：{} 篇".format(len(packages)))
    for issue in issues:
        print("FAIL  {}".format(issue))
        failures += 1
    if not args.skip_network:
        try:
            registry = discover_devices(config, float(args.seconds))
            online = {item.alias for item in registry.all()}
            print("OK  在线 LocalSend 别名：{}".format("、".join(sorted(online, key=natural_key)) or "无"))
            for alias in registry.duplicates():
                print("FAIL  LocalSend 别名重复：{}".format(alias))
                failures += 1
            for device in devices:
                if device.enabled and not device.ip and device.alias not in online:
                    print("WARN  未发现配置设备：{}".format(device.alias))
        except OSError as exc:
            print("FAIL  设备发现失败：{}".format(exc))
            failures += 1
    return 2 if failures else 0


def command_plan(args: argparse.Namespace, config_path: Path) -> int:
    config = load_config(config_path)
    connection, plan = load_plan(config_path, config)
    try:
        print_plan(plan)
    finally:
        connection.close()
    return 2 if plan.issues else 0


def command_dispatch(args: argparse.Namespace, config_path: Path) -> int:
    if not args.confirm:
        print("拒绝发送：请先运行 plan，并在用户确认具体分配后使用 dispatch --confirm。", file=sys.stderr)
        return 2
    config = load_config(config_path)
    connection, plan = load_plan(config_path, config)
    try:
        print_plan(plan)
        if plan.issues:
            print("存在需要处理的问题，本次未发送。", file=sys.stderr)
            return 2
        if not plan.assignments:
            return 0
        discovery_seconds = float(config.get("delivery", {}).get("discovery_seconds", 5))
        try:
            registry = discover_devices(config, discovery_seconds)
        except OSError as exc:
            print("设备发现失败：{}".format(exc), file=sys.stderr)
            return 2
        duplicates = registry.duplicates()
        if duplicates:
            print("发现重复设备别名：{}，为防止错发已停止。".format("、".join(duplicates)), file=sys.stderr)
            return 2

        runnable: List[Tuple[Assignment, DiscoveredDevice]] = []
        immediate_failures: List[Tuple[Assignment, str]] = []
        for assignment in plan.assignments:
            target = configured_target(assignment.device, registry)
            if target is None:
                immediate_failures.append((assignment, "设备离线或未唯一发现"))
            else:
                runnable.append((assignment, target))

        for assignment, _target in runnable:
            connection.execute(
                """
                INSERT INTO deliveries
                    (business, work_id, device_alias, status, content_digest, media_count, attempts, last_error, updated_at)
                VALUES (?, ?, ?, 'sending', ?, ?, 1, NULL, ?)
                ON CONFLICT(business, work_id) DO UPDATE SET
                    device_alias=excluded.device_alias,
                    status='sending',
                    content_digest=excluded.content_digest,
                    media_count=excluded.media_count,
                    attempts=deliveries.attempts + 1,
                    last_error=NULL,
                    updated_at=excluded.updated_at
                """,
                (
                    assignment.package.business,
                    assignment.package.work_id,
                    assignment.device.alias,
                    assignment.package.digest,
                    len(assignment.package.media),
                    utc_now(),
                ),
            )
        for assignment, error in immediate_failures:
            connection.execute(
                """
                INSERT INTO deliveries
                    (business, work_id, device_alias, status, content_digest, media_count, attempts, last_error, updated_at)
                VALUES (?, ?, ?, 'failed', ?, ?, 1, ?, ?)
                ON CONFLICT(business, work_id) DO UPDATE SET
                    device_alias=excluded.device_alias,
                    status='failed',
                    content_digest=excluded.content_digest,
                    media_count=excluded.media_count,
                    attempts=deliveries.attempts + 1,
                    last_error=excluded.last_error,
                    updated_at=excluded.updated_at
                """,
                (
                    assignment.package.business,
                    assignment.package.work_id,
                    assignment.device.alias,
                    assignment.package.digest,
                    len(assignment.package.media),
                    error,
                    utc_now(),
                ),
            )
        connection.commit()

        client = LocalSendClient(config)

        def perform(item: Tuple[Assignment, DiscoveredDevice]) -> Tuple[Assignment, Optional[str]]:
            assignment, target = item
            try:
                client.send_work(target, assignment.package)
                return assignment, None
            except Exception as exc:
                return assignment, str(exc)

        maximum_workers = max(1, int(config.get("delivery", {}).get("parallel_devices", 4)))
        results: List[Tuple[Assignment, Optional[str]]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=maximum_workers) as executor:
            for result in executor.map(perform, runnable):
                results.append(result)

        failed_count = len(immediate_failures)
        for assignment, error in results:
            status = "delivered" if error is None else "failed"
            if error is not None:
                failed_count += 1
            connection.execute(
                "UPDATE deliveries SET status=?, last_error=?, updated_at=? WHERE business=? AND work_id=?",
                (status, error, utc_now(), assignment.package.business, assignment.package.work_id),
            )
            print("{}  {}/{} -> {}{}".format("成功" if error is None else "失败", assignment.package.business, assignment.package.work_id, assignment.device.alias, "" if error is None else "：" + error))
        for assignment, error in immediate_failures:
            print("失败  {}/{} -> {}：{}".format(assignment.package.business, assignment.package.work_id, assignment.device.alias, error))
        connection.commit()
        return 1 if failed_count else 0
    finally:
        connection.close()


def command_status(args: argparse.Namespace, config_path: Path) -> int:
    load_config(config_path)
    connection = open_state(config_path)
    try:
        rows = list(connection.execute("SELECT * FROM deliveries ORDER BY updated_at DESC, business, work_id"))
        if not rows:
            print("尚无分发记录。")
            return 0
        for row in rows:
            suffix = "  错误={}".format(row["last_error"]) if row["last_error"] else ""
            print("{}  {}/{} -> {}  尝试{}次{}".format(row["status"], row["business"], row["work_id"], row["device_alias"], row["attempts"], suffix))
        return 0
    finally:
        connection.close()


def command_complete(args: argparse.Namespace, config_path: Path) -> int:
    if not args.confirm_published:
        print("拒绝更改：只有确认小红书已发布后才能使用 --confirm-published。", file=sys.stderr)
        return 2
    load_config(config_path)
    connection = open_state(config_path)
    try:
        if args.all_delivered:
            cursor = connection.execute("UPDATE deliveries SET status='completed', updated_at=? WHERE status='delivered'", (utc_now(),))
        else:
            cursor = connection.execute(
                "UPDATE deliveries SET status='completed', updated_at=? WHERE device_alias=? AND status='delivered'",
                (utc_now(), args.device),
            )
        connection.commit()
        print("已完成 {} 个槽位任务。".format(cursor.rowcount))
        return 0 if cursor.rowcount else 1
    finally:
        connection.close()


def command_release(args: argparse.Namespace, config_path: Path) -> int:
    if not args.confirm_not_published:
        print("拒绝释放：必须确认该作品没有发布，并使用 --confirm-not-published。", file=sys.stderr)
        return 2
    load_config(config_path)
    connection = open_state(config_path)
    try:
        cursor = connection.execute(
            """
            UPDATE deliveries
            SET status='released', last_error='用户确认未发布并释放', updated_at=?
            WHERE device_alias=? AND status IN ('sending', 'delivered', 'failed')
            """,
            (utc_now(), args.device),
        )
        connection.commit()
        print("已释放 {} 个任务。".format(cursor.rowcount))
        return 0 if cursor.rowcount else 1
    finally:
        connection.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="小红书 LocalSend 自动分发器")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG), help="配置文件路径")
    commands = parser.add_subparsers(dest="command", required=True)

    init_parser = commands.add_parser("init", help="初始化配置和作品目录")
    init_parser.add_argument("--workspace", required=True, help="作品根目录")
    init_parser.add_argument("--force", action="store_true", help="明确替换已有配置")

    device_parser = commands.add_parser("device", help="管理手机槽位")
    device_commands = device_parser.add_subparsers(dest="device_command", required=True)
    device_commands.add_parser("list", help="列出手机槽位")
    add_parser = device_commands.add_parser("add", help="新增或更新手机槽位")
    add_parser.add_argument("--alias", required=True)
    add_parser.add_argument("--business", required=True)
    add_parser.add_argument("--ip")
    add_parser.add_argument("--port", type=int, default=MULTICAST_PORT)
    add_parser.add_argument("--protocol", choices=("http", "https"), default="http")
    add_parser.add_argument("--fingerprint")
    add_parser.add_argument("--disabled", action="store_true")
    for command_name in ("enable", "disable"):
        toggle = device_commands.add_parser(command_name, help="{}手机槽位".format("启用" if command_name == "enable" else "停用"))
        toggle.add_argument("--alias", required=True)

    discover_parser = commands.add_parser("discover", help="发现局域网 LocalSend 设备")
    discover_parser.add_argument("--seconds", type=float)

    doctor_parser = commands.add_parser("doctor", help="检查配置、作品和在线设备")
    doctor_parser.add_argument("--seconds", type=float, default=3)
    doctor_parser.add_argument("--skip-network", action="store_true")

    commands.add_parser("plan", help="只读预览分配计划")
    dispatch_parser = commands.add_parser("dispatch", help="执行已经确认的发送计划")
    dispatch_parser.add_argument("--confirm", action="store_true", help="确认向预览中的手机发送文件")
    commands.add_parser("status", help="显示分发状态")

    complete_parser = commands.add_parser("complete", help="确认已经发布并释放槽位")
    complete_target = complete_parser.add_mutually_exclusive_group(required=True)
    complete_target.add_argument("--device")
    complete_target.add_argument("--all-delivered", action="store_true")
    complete_parser.add_argument("--confirm-published", action="store_true")

    release_parser = commands.add_parser("release", help="确认未发布并允许重新分配")
    release_parser.add_argument("--device", required=True)
    release_parser.add_argument("--confirm-not-published", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    config_path = Path(args.config).expanduser().resolve()
    try:
        handlers = {
            "init": command_init,
            "device": command_device,
            "discover": command_discover,
            "doctor": command_doctor,
            "plan": command_plan,
            "dispatch": command_dispatch,
            "status": command_status,
            "complete": command_complete,
            "release": command_release,
        }
        return handlers[args.command](args, config_path)
    except ConfigError as exc:
        print("配置错误：{}".format(exc), file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("已取消。", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
