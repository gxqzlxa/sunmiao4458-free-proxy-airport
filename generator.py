#!/usr/bin/env python3
"""
Free proxy airport aggregator.

Fetches public proxy subscriptions, validates nodes with Mihomo, and writes a
Mihomo-compatible configuration file.

Two-stage latency testing:
- A: fast test for all candidates.
- B: retest all A-failed nodes with different targets, longer timeout,
  more retries, and lower concurrency.

Final retention rules:
- A success: keep.
- A failure, including HTTP 503: enter B.
- B success: keep.
- B HTTP 503: keep.
- B other failures: discard.

Download speed test:
- Enabled by default.
- Only nodes that pass A/B latency testing are tested.
- Each node downloads 1 MB.
- Speed is written to state.json and displayed in the node name.

Source prefix:
- The subscription source name is added before the node name.
- Example: [ripaojiedian] A#日本节点 ↓8.23MB/s
"""

from __future__ import annotations

import base64
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import requests
import yaml


# ---------------------------------------------------------------------------
# Subscription sources
# ---------------------------------------------------------------------------

# 这一段保持原样，后续可直接手动增删、修改。
SOURCE_GROUPS = [
    {
        "name": "ripaojiedian",
        "enabled": True,
        "primary": "https://raw.githubusercontent.com/ripaojiedian/freenode/main/clash",
        "fallbacks": [
            "https://raw.githubusercontent.com/ripaojiedian/freenode/main/sub",
        ],
    },
    {
        "name": "shaoyouvip",
        "enabled": True,
        "primary": "https://raw.githubusercontent.com/shaoyouvip/free/refs/heads/main/all.yaml",
        "fallbacks": [
            "https://d.zrfme.com/vless-all",
        ],
    },
    {
        "name": "Barabama-datiya",
        "enabled": True,
        "primary": "https://raw.githubusercontent.com/Barabama/FreeNodes/refs/heads/main/nodes/datiya.yaml",
        "fallbacks": [
            "https://gh-proxy.com/raw.githubusercontent.com/Barabama/FreeNodes/refs/heads/main/nodes/datiya.yaml",
        ],
    },
    {
        "name": "zhuhaiuk",
        "enabled": True,
        "primary": "https://raw.githubusercontent.com/zhuhaiuk/free-nodes/main/clash_config.yaml",
        "fallbacks": [
            "https://raw.githubusercontent.com/zhuhaiuk/free-nodes/main/nodes.txt",
        ],
    },
    {
        "name": "snakem982",
        "enabled": True,
        "primary": "https://raw.githubusercontent.com/snakem982/proxypool/main/source/clash-meta-2.yaml",
        "fallbacks": [
            "https://raw.githubusercontent.com/snakem982/proxypool/main/source/sing-box-2.json",
        ],
    },
    {
        "name": "Barabama-yudou",
        "enabled": False,
        "primary": "https://raw.githubusercontent.com/Barabama/FreeNodes/refs/heads/main/nodes/yudou.yaml",
        "fallbacks": [
            "https://gh-proxy.com/raw.githubusercontent.com/Barabama/FreeNodes/refs/heads/main/nodes/yudou.yaml",
        ],
    },
    {
        "name": "Barabama-freeclashnode",
        "enabled": False,
        "primary": "https://raw.githubusercontent.com/Barabama/FreeNodes/refs/heads/main/nodes/freeclashnode.yaml",
        "fallbacks": [
            "https://gh-proxy.com/raw.githubusercontent.com/Barabama/FreeNodes/refs/heads/main/nodes/freeclashnode.yaml",
        ],
   },
]


OUTPUT_PATH = Path(
    os.getenv(
        "FREE_PROXY_AIRPORT_OUTPUT",
        "public/proxy-airport.yaml",
    )
)
STATE_PATH = Path(
    os.getenv(
        "FREE_PROXY_AIRPORT_STATE",
        "public/proxy-airport.state.json",
    )
)


SOURCE_TIMEOUT = 25

# A 方案：快速测试。
A_TEST_URLS = [
    "https://cp.cloudflare.com/generate_204",
]

# B 方案：A 失败后换目标复测。
B_TEST_URLS = [
    "http://cp.cloudflare.com/generate_204",
]

LATENCY_TIMEOUT_MS = 5000
B_LATENCY_TIMEOUT_MS = 8000

MAX_WORKERS = int(os.getenv("FREE_PROXY_AIRPORT_MAX_WORKERS", "24"))
B_MAX_WORKERS = int(os.getenv("FREE_PROXY_AIRPORT_B_MAX_WORKERS", "6"))

A_URL_ATTEMPTS = 2
B_URL_ATTEMPTS = 1

MAX_CANDIDATES = int(os.getenv("FREE_PROXY_AIRPORT_MAX_CANDIDATES", "0"))
MAX_US_OUTPUT_NODES = int(
    os.getenv("FREE_PROXY_AIRPORT_MAX_US_OUTPUT_NODES", "24")
)

# 下载测速默认开启；设置为 0/false/no/off 可关闭。
DOWNLOAD_TEST_ENABLED = os.getenv(
    "FREE_PROXY_AIRPORT_DOWNLOAD_TEST",
    "0",
).strip().lower() not in {"0", "false", "no", "off", "disable", "disabled"}
DOWNLOAD_TEST_BYTES = int(
    os.getenv("FREE_PROXY_AIRPORT_DOWNLOAD_TEST_BYTES", str(1024 * 1024))
)
DOWNLOAD_TEST_TIMEOUT = float(
    os.getenv("FREE_PROXY_AIRPORT_DOWNLOAD_TEST_TIMEOUT", "20")
)
DOWNLOAD_TEST_WORKERS = max(
    1,
    int(os.getenv("FREE_PROXY_AIRPORT_DOWNLOAD_TEST_WORKERS", "4")),
)
DOWNLOAD_TEST_URLS = [
    "http://cachefly.cachefly.net/5mb.test",
    "https://cachefly.cachefly.net/1mb.test",
]

# 两个地址各测一遍；某个地址失败后自动切换到下一个。
DOWNLOAD_URL_ATTEMPTS = int(
    os.getenv("FREE_PROXY_AIRPORT_DOWNLOAD_URL_ATTEMPTS", "1")
)
DOWNLOAD_RETRY_DELAY = float(
    os.getenv("FREE_PROXY_AIRPORT_DOWNLOAD_RETRY_DELAY", "0.5")
)

# C 阶段：仅对 B 阶段因 HTTP 503 暂存的节点做真实下载验证。
C_VERIFY_BYTES = int(os.getenv("FREE_PROXY_AIRPORT_C_VERIFY_BYTES", str(256 * 1024)))
C_VERIFY_TIMEOUT = float(os.getenv("FREE_PROXY_AIRPORT_C_VERIFY_TIMEOUT", "15"))
C_VERIFY_ATTEMPTS = max(1, int(os.getenv("FREE_PROXY_AIRPORT_C_VERIFY_ATTEMPTS", "2")))
C_VERIFY_WORKERS = max(1, int(os.getenv("FREE_PROXY_AIRPORT_C_VERIFY_WORKERS", "4")))

# 美国节点只允许 Hysteria / Hysteria2。
US_ALLOWED_TYPES = {"hysteria", "hysteria2"}

# 只保留以下地区。
ALLOWED_REGIONS = {
    "美国",
    "日本",
    "新加坡",
    "香港",
    "台湾",
    "韩国",
}

REGION_KEYWORDS = {
    "美国": ["美国", "美", "us", "usa", "united states", "america"],
    "日本": ["日本", "日", "jp", "japan", "tokyo", "东京"],
    "新加坡": ["新加坡", "狮城", "sg", "singapore"],
    "香港": ["香港", "港", "hk", "hong kong"],
    "台湾": ["台湾", "台", "tw", "taiwan"],
    "韩国": ["韩国", "韩", "kr", "korea", "seoul", "首尔"],
}

PROXY_TYPE_ALIASES = {
    "ss": "ss",
    "shadowsocks": "ss",
    "vmess": "vmess",
    "vless": "vless",
    "trojan": "trojan",
    "hysteria": "hysteria",
    "hy2": "hysteria2",
    "hysteria2": "hysteria2",
    "tuic": "tuic",
    "wireguard": "wireguard",
    "http": "http",
    "https": "http",
    "socks5": "socks5",
}

# Mihomo 支持的常见 Shadowsocks 加密方式。
# 不在此列表中的 cipher 不直接写入配置，避免再次触发
# “unknown method” 导致整个 Mihomo 启动失败。
SUPPORTED_SS_CIPHERS = {
    "aes-128-gcm",
    "aes-256-gcm",
    "chacha20-ietf-poly1305",
    "xchacha20-ietf-poly1305",
    "aes-128-cfb",
    "aes-192-cfb",
    "aes-256-cfb",
    "aes-128-ctr",
    "aes-192-ctr",
    "aes-256-ctr",
    "chacha20",
    "chacha20-ietf",
    "rc4-md5",
    "bf-cfb",
    "salsa20",
    "camellia-128-cfb",
    "camellia-192-cfb",
    "camellia-256-cfb",
}


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------

@dataclass
class ProxyMetric:
    proxy: dict[str, Any]
    latency: int
    region: str
    health_score: float
    test_stage: str = "A"
    download_speed_mbps: float | None = None
    download_bytes: int = 0
    download_seconds: float | None = None
    download_error: str = ""
    download_status: str = "pending"
    display_name: str = ""


# ---------------------------------------------------------------------------
# Subscription parsing
# ---------------------------------------------------------------------------

def normalize_type(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    return PROXY_TYPE_ALIASES.get(value.strip().lower())


def detect_region(name: str) -> str:
    text = name.lower()
    for region, keywords in REGION_KEYWORDS.items():
        for keyword in keywords:
            if keyword.lower() in text:
                return region
    return "未知"


def normalize_ss_cipher(cipher: Any) -> str:
    """
    规范化 SS cipher。

    Mihomo 不支持 cipher: auto。
    无法确认是真实加密方式时返回空字符串，由上层丢弃该节点。
    """
    if not isinstance(cipher, str):
        return ""

    cipher = cipher.strip().lower()

    if not cipher or cipher == "auto":
        return ""

    if cipher in SUPPORTED_SS_CIPHERS:
        return cipher

    aliases = {
        "chacha20-poly1305": "chacha20-ietf-poly1305",
    }

    return aliases.get(cipher, "")


# 节点测试结果标签。
# 前六个是旧版本前缀，用于兼容清除；后三个是当前使用的短前缀。
TAG_LABELS = {
    "A": "A#",
    "B": "B#",
    "B503": "B503#",
}
NODE_TAG_PREFIXES = (
    "A-Pass｜",
    "B-Pass｜",
    "B-503｜",
    "A｜",
    "B｜",
    "B503｜",
    "A#",
    "B#",
    "B503#",
)


def strip_source_prefix(name: str) -> str:
    """去掉节点名前面的来源标记，例如 [ripaojiedian]。"""
    text = str(name or "").strip()
    match = re.match(r"^\[[^\]]+\]\s*", text)
    if match:
        return text[match.end():].strip()
    return text


def add_source_prefix(name: str, source_name: str) -> str:
    """给节点名添加来源标记。"""
    base = strip_source_prefix(name)
    source = str(source_name or "").strip()

    if not source:
        return base

    return f"[{source}] {base}"


def strip_node_tag(name: str) -> str:
    """去掉来源标记和上一次运行添加的测试标记，避免重复叠加。"""
    text = str(name or "").strip()
    text = strip_source_prefix(text)

    for prefix in NODE_TAG_PREFIXES:
        if text.startswith(prefix):
            return text[len(prefix):].strip()

    return text


def strip_download_suffix(name: str) -> str:
    """去掉节点名末尾已有的下载速度后缀，兼容旧版 | 分隔写法。"""
    return re.sub(
        r"\s*(?:↓|\|)\s*[0-9]+(?:\.[0-9]+)?\s*MB/s\s*$",
        "",
        str(name or ""),
        flags=re.IGNORECASE,
    ).strip()


def split_node_name(name: str) -> tuple[str, str]:
    """拆分为测试前缀和原始节点名。"""
    text = strip_source_prefix(str(name or "").strip())

    for prefix in NODE_TAG_PREFIXES:
        if text.startswith(prefix):
            return prefix, text[len(prefix):].strip()

    return "", text


def split_source_and_tag(name: str) -> tuple[str, str, str]:
    """拆分为来源、测试前缀、原始节点名。"""
    text = str(name or "").strip()

    source = ""
    source_match = re.match(r"^\[([^\]]+)\]\s*", text)
    if source_match:
        source = source_match.group(1).strip()
        text = text[source_match.end():].strip()

    tag = ""
    for prefix in NODE_TAG_PREFIXES:
        if text.startswith(prefix):
            tag = prefix
            text = text[len(prefix):].strip()
            break

    return source, tag, text


def stable_node_name(name: str) -> str:
    """返回用于 Mihomo 延迟/下载测速的稳定节点名。"""
    return strip_download_suffix(
        strip_node_tag(strip_source_prefix(str(name or "")))
    ).strip()


def format_download_speed(speed_mbps: float | None) -> str:
    if speed_mbps is None or speed_mbps <= 0:
        return ""
    return f"{speed_mbps:.2f}"


def download_url_label(url: str) -> str:
    """生成日志/错误信息里可读的测速地址标识。"""
    parsed = urllib.parse.urlparse(url)
    return f"{parsed.scheme}://{parsed.netloc}{parsed.path}"


def build_display_name(
    original_name: str,
    speed_mbps: float | None,
) -> str:
    """保留来源和 A/B/B503 前缀，并在末尾追加下载速度。"""
    source, tag, base_name = split_source_and_tag(original_name)
    base_name = strip_download_suffix(base_name).strip()

    result = base_name

    if tag:
        result = f"{tag}{result}"

    if source:
        result = f"[{source}] {result}"

    speed_text = format_download_speed(speed_mbps)
    if speed_text:
        result = f"{result} ↓{speed_text}MB/s"

    return result


def annotate_proxy_name(
    proxy: dict[str, Any],
    tag: str,
) -> dict[str, Any]:
    """生成展示名，但不改变测速使用的稳定节点名。"""
    annotated = dict(proxy)
    source = str(annotated.get("_source_name", "")).strip()
    original_name = strip_download_suffix(
        str(
            annotated.get("original_name")
            or stable_node_name(annotated.get("name", ""))
        ).strip()
    )

    label = TAG_LABELS.get(tag, tag)
    annotated["original_name"] = original_name
    annotated["_test_tag"] = label
    tagged_name = f"{label}{original_name}"

    if source:
        annotated["name"] = f"[{source}] {tagged_name}"
    else:
        annotated["name"] = tagged_name

    return annotated


def normalize_proxy(proxy: dict[str, Any]) -> dict[str, Any] | None:
    if not isinstance(proxy, dict):
        return None

    proxy_type = normalize_type(proxy.get("type"))
    if not proxy_type:
        return None

    server = str(proxy.get("server", "")).strip()
    port = proxy.get("port")

    if not server or not port:
        return None

    try:
        port = int(port)
    except (TypeError, ValueError):
        return None

    if not 1 <= port <= 65535:
        return None

    raw_name = str(proxy.get("name", "")).strip() or f"{server}:{port}"
    source_name, _, base_name = split_source_and_tag(raw_name)
    name = strip_download_suffix(base_name).strip()

    result = dict(proxy)
    result["type"] = proxy_type
    result["server"] = server
    result["port"] = port
    result["name"] = name

    # 来源只作为展示元数据；测速配置和接口使用 original_name。
    if source_name:
        result["_source_name"] = source_name
    result["original_name"] = name

    # 修复 Shadowsocks 的 cipher: auto。
    if proxy_type == "ss":
        cipher = normalize_ss_cipher(result.get("cipher"))
        password = str(result.get("password", "")).strip()

        if not cipher or not password:
            return None

        result["cipher"] = cipher
        result["password"] = password

        if "method" in result:
            result.pop("method", None)

    return result


def parse_clash_yaml(content: str) -> list[dict[str, Any]]:
    try:
        data = yaml.safe_load(content)
    except yaml.YAMLError:
        return []

    if not isinstance(data, dict):
        return []

    proxies = data.get("proxies", [])
    if not isinstance(proxies, list):
        return []

    return [
        normalized
        for item in proxies
        if (normalized := normalize_proxy(item)) is not None
    ]


def parse_singbox_json(content: str) -> list[dict[str, Any]]:
    """
    解析常见 sing-box 配置中的 outbounds。

    只提取可转换为 Mihomo 格式的基础字段。
    """
    try:
        data = json.loads(content)
    except json.JSONDecodeError:
        return []

    if not isinstance(data, dict):
        return []

    outbounds = data.get("outbounds", [])
    if not isinstance(outbounds, list):
        return []

    result: list[dict[str, Any]] = []

    for item in outbounds:
        if not isinstance(item, dict):
            continue

        proxy_type = normalize_type(item.get("type"))
        if not proxy_type:
            continue

        server = str(item.get("server", "")).strip()
        port = item.get("server_port")

        if not server or not port:
            continue

        try:
            port = int(port)
        except (TypeError, ValueError):
            continue

        name = str(item.get("tag", "")).strip() or f"{server}:{port}"

        proxy: dict[str, Any] = {
            "name": name,
            "type": proxy_type,
            "server": server,
            "port": port,
        }

        if proxy_type == "ss":
            cipher = normalize_ss_cipher(item.get("method"))
            password = str(item.get("password", "")).strip()

            if not cipher or not password:
                continue

            proxy["cipher"] = cipher
            proxy["password"] = password
            proxy["udp"] = True

        elif proxy_type == "vmess":
            proxy["uuid"] = str(item.get("uuid", ""))
            proxy["alterId"] = int(item.get("alter_id", 0) or 0)
            proxy["cipher"] = item.get("cipher", "auto")
            proxy["network"] = item.get("network", "tcp")
            proxy["tls"] = bool(item.get("tls"))
            proxy["servername"] = str(
                item.get("tls", {}).get("server_name", "")
                if isinstance(item.get("tls"), dict)
                else ""
            )
            proxy["udp"] = True

        elif proxy_type == "vless":
            proxy["uuid"] = str(item.get("uuid", ""))
            proxy["network"] = item.get("network", "tcp")
            proxy["flow"] = str(item.get("flow", ""))

            tls = item.get("tls")
            if isinstance(tls, dict):
                proxy["tls"] = tls.get("enabled", False)
                proxy["servername"] = str(tls.get("server_name", ""))
            else:
                proxy["tls"] = bool(tls)

            proxy["udp"] = True

        elif proxy_type == "trojan":
            proxy["password"] = str(item.get("password", ""))
            proxy["network"] = item.get("network", "tcp")

            tls = item.get("tls")
            if isinstance(tls, dict):
                proxy["sni"] = str(tls.get("server_name", ""))
            else:
                proxy["sni"] = ""

            proxy["udp"] = True

        elif proxy_type in {"hysteria2", "hy2"}:
            proxy["password"] = str(item.get("password", ""))

            tls = item.get("tls")
            if isinstance(tls, dict):
                proxy["sni"] = str(tls.get("server_name", ""))
                proxy["skip-cert-verify"] = bool(
                    tls.get("insecure", False)
                )

            proxy["udp"] = True

        elif proxy_type == "tuic":
            proxy["uuid"] = str(item.get("uuid", ""))
            proxy["password"] = str(item.get("password", ""))

            tls = item.get("tls")
            if isinstance(tls, dict):
                proxy["sni"] = str(tls.get("server_name", ""))

            proxy["udp"] = True

        normalized = normalize_proxy(proxy)
        if normalized:
            result.append(normalized)

    return result


def parse_base64_subscription(content: str) -> list[dict[str, Any]]:
    cleaned = re.sub(r"\s+", "", content)

    try:
        decoded = base64.b64decode(cleaned, validate=True).decode(
            "utf-8",
            errors="replace",
        )
    except Exception:
        return []

    proxies: list[dict[str, Any]] = []

    for line in decoded.splitlines():
        line = line.strip()
        if not line or "://" not in line:
            continue

        parsed = urllib.parse.urlparse(line)
        scheme = parsed.scheme.lower()

        if scheme in {"ss", "vmess", "vless", "trojan", "hysteria2", "hy2", "tuic"}:
            item = parse_uri_proxy(line, scheme, parsed)
            if item:
                proxies.append(item)

    return proxies


def parse_uri_proxy(
    uri: str,
    scheme: str,
    parsed: urllib.parse.ParseResult,
) -> dict[str, Any] | None:
    name = urllib.parse.unquote(parsed.fragment or "")
    server = parsed.hostname or ""
    port = parsed.port

    if not server or not port:
        return None

    if scheme == "ss":
        cipher = ""
        password = ""

        user_info = parsed.username or ""

        try:
            decoded_user_info = base64.b64decode(
                user_info,
                validate=False,
            ).decode("utf-8", errors="replace")
        except Exception:
            decoded_user_info = user_info

        if ":" in decoded_user_info:
            cipher, password = decoded_user_info.split(":", 1)
        elif ":" in user_info:
            cipher, password = user_info.split(":", 1)

        query = urllib.parse.parse_qs(parsed.query)
        cipher = cipher or query.get("cipher", [""])[0]
        password = password or query.get("password", [""])[0]

        cipher = normalize_ss_cipher(cipher)
        password = password.strip()

        if not cipher or not password:
            return None

        return {
            "name": name or f"{server}:{port}",
            "type": "ss",
            "server": server,
            "port": port,
            "cipher": cipher,
            "password": password,
            "udp": True,
        }

    if scheme == "vmess":
        try:
            raw = base64.b64decode(
                parsed.path.lstrip("/"),
                validate=False,
            ).decode("utf-8", errors="replace")
            data = json.loads(raw)
        except Exception:
            return None

        return {
            "name": data.get("ps") or name or f"{server}:{port}",
            "type": "vmess",
            "server": data.get("add", server),
            "port": int(data.get("port", port)),
            "uuid": data.get("id", ""),
            "alterId": int(data.get("aid", 0)),
            "cipher": data.get("scy", "auto"),
            "network": data.get("net", "tcp"),
            "tls": data.get("tls") == "tls",
            "servername": data.get("sni", ""),
            "udp": True,
        }

    if scheme == "vless":
        query = urllib.parse.parse_qs(parsed.query)
        return {
            "name": name or f"{server}:{port}",
            "type": "vless",
            "server": server,
            "port": port,
            "uuid": parsed.username or "",
            "network": query.get("type", ["tcp"])[0],
            "tls": query.get("security", [""])[0] in {"tls", "reality"},
            "servername": query.get("sni", [""])[0],
            "flow": query.get("flow", [""])[0],
            "udp": True,
        }

    if scheme == "trojan":
        query = urllib.parse.parse_qs(parsed.query)
        return {
            "name": name or f"{server}:{port}",
            "type": "trojan",
            "server": server,
            "port": port,
            "password": parsed.username or "",
            "network": query.get("type", ["tcp"])[0],
            "sni": query.get("sni", [""])[0],
            "udp": True,
        }

    if scheme in {"hysteria2", "hy2"}:
        query = urllib.parse.parse_qs(parsed.query)
        return {
            "name": name or f"{server}:{port}",
            "type": "hysteria2",
            "server": server,
            "port": port,
            "password": parsed.username or "",
            "sni": query.get("sni", [""])[0],
            "skip-cert-verify": query.get("insecure", ["0"])[0] == "1",
            "udp": True,
        }

    if scheme == "tuic":
        query = urllib.parse.parse_qs(parsed.query)
        return {
            "name": name or f"{server}:{port}",
            "type": "tuic",
            "server": server,
            "port": port,
            "uuid": parsed.username or "",
            "password": parsed.password or "",
            "sni": query.get("sni", [""])[0],
            "udp": True,
        }

    return None


def fetch_url(url: str) -> str | None:
    try:
        response = requests.get(
            url,
            timeout=SOURCE_TIMEOUT,
            headers={
                "User-Agent": "clash-verge/v2.0.0",
                "Accept": "*/*",
            },
        )
        response.raise_for_status()
        return response.text
    except Exception as exc:
        print(f"[WARN] subscription failed: {url} -> {exc}")
        return None


def parse_subscription_content(content: str) -> list[dict[str, Any]]:
    proxies = parse_clash_yaml(content)
    if proxies:
        return proxies

    proxies = parse_singbox_json(content)
    if proxies:
        return proxies

    proxies = parse_base64_subscription(content)
    if proxies:
        return proxies

    return []


def fetch_source_group(
    group: dict[str, Any],
) -> list[tuple[dict[str, Any], str]]:
    group_name = str(group.get("name", "unknown"))
    urls: list[str] = []

    primary = group.get("primary")
    if primary:
        urls.append(str(primary))

    fallbacks = group.get("fallbacks", [])
    if isinstance(fallbacks, list):
        urls.extend(str(url) for url in fallbacks if url)

    for url in urls:
        content = fetch_url(url)
        if content is None:
            continue

        proxies = parse_subscription_content(content)
        if proxies:
            print(
                f"[INFO] source={group_name} "
                f"fetched={len(proxies)} from {url}"
            )
            return [(proxy, group_name) for proxy in proxies]

        print(f"[WARN] no parseable proxies from: {url}")

    print(f"[WARN] source group failed: {group_name}")
    return []


def deduplicate_proxies(proxies: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen: set[tuple[str, str, int, str]] = set()
    result: list[dict[str, Any]] = []

    for proxy in proxies:
        key = (
            proxy.get("type", ""),
            proxy.get("server", ""),
            int(proxy.get("port", 0)),
            proxy.get("name", ""),
        )
        if key in seen:
            continue
        seen.add(key)
        result.append(proxy)

    return result


def filter_allowed_regions(
    proxies: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []

    for proxy in proxies:
        region = detect_region(proxy.get("name", ""))
        if region in ALLOWED_REGIONS:
            result.append(proxy)

    return result


def filter_allowed_types(
    proxies: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []

    for proxy in proxies:
        region = detect_region(proxy.get("name", ""))
        proxy_type = str(proxy.get("type", "")).lower()

        if region == "美国" and proxy_type not in US_ALLOWED_TYPES:
            continue

        result.append(proxy)

    return result


def filter_allowed_metrics(
    metrics: list[ProxyMetric],
) -> list[ProxyMetric]:
    result: list[ProxyMetric] = []

    for metric in metrics:
        proxy = metric.proxy
        region = metric.region
        proxy_type = str(proxy.get("type", "")).lower()

        if region not in ALLOWED_REGIONS:
            continue

        if region == "美国" and proxy_type not in US_ALLOWED_TYPES:
            continue

        result.append(metric)

    return result


def limit_us_metrics(
    metrics: list[ProxyMetric],
) -> list[ProxyMetric]:
    if MAX_US_OUTPUT_NODES <= 0:
        return metrics

    us_metrics: list[ProxyMetric] = []
    other_metrics: list[ProxyMetric] = []

    for metric in metrics:
        if metric.region == "美国":
            us_metrics.append(metric)
        else:
            other_metrics.append(metric)

    us_metrics.sort(key=lambda item: item.health_score, reverse=True)
    us_metrics = us_metrics[:MAX_US_OUTPUT_NODES]

    return us_metrics + other_metrics


def find_or_install_mihomo() -> str:
    candidates = [
        os.getenv("MIHOMO_BIN", ""),
        shutil.which("mihomo") or "",
        shutil.which("clash") or "",
        "/usr/local/bin/mihomo",
        "/usr/bin/mihomo",
    ]

    for candidate in candidates:
        if candidate and Path(candidate).is_file() and os.access(candidate, os.X_OK):
            return candidate

    print("[INFO] mihomo not found; attempting local install")

    install_dir = Path(os.getenv("MIHOMO_INSTALL_DIR", "/tmp/mihomo"))
    install_dir.mkdir(parents=True, exist_ok=True)

    arch = os.uname().machine.lower()
    arch_map = {
        "x86_64": "amd64",
        "amd64": "amd64",
        "aarch64": "arm64",
        "arm64": "arm64",
    }
    cpu_arch = arch_map.get(arch, "amd64")

    asset_name = f"mihomo-linux-{cpu_arch}-v1.19.11.gz"
    download_url = (
        "https://github.com/MetaCubeX/mihomo/releases/download/"
        f"v1.19.11/{asset_name}"
    )

    gz_path = install_dir / asset_name
    binary_path = install_dir / "mihomo"

    response = requests.get(download_url, timeout=60)
    response.raise_for_status()
    gz_path.write_bytes(response.content)

    import gzip

    with gzip.open(gz_path, "rb") as source, binary_path.open("wb") as target:
        shutil.copyfileobj(source, target)

    binary_path.chmod(0o755)
    return str(binary_path)


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def is_valid_mihomo_proxy(proxy: dict[str, Any]) -> bool:
    proxy_type = str(proxy.get("type", "")).lower()

    if proxy_type == "ss":
        cipher = normalize_ss_cipher(proxy.get("cipher"))
        password = str(proxy.get("password", "")).strip()

        if not cipher or not password:
            return False

        proxy["cipher"] = cipher
        proxy["password"] = password

    elif proxy_type == "vmess":
        if not str(proxy.get("uuid", "")).strip():
            return False

    elif proxy_type == "vless":
        if not str(proxy.get("uuid", "")).strip():
            return False

    elif proxy_type == "trojan":
        if not str(proxy.get("password", "")).strip():
            return False

    elif proxy_type == "hysteria2":
        if not str(proxy.get("password", "")).strip():
            return False

    elif proxy_type == "tuic":
        if not str(proxy.get("uuid", "")).strip():
            return False

    return True


def write_benchmark_config(
    path: Path,
    proxies: list[dict[str, Any]],
    controller_port: int,
    mixed_port: int,
) -> None:
    # 下载测速组只保留当前候选节点。
    # 这里显式使用 select，避免被 Mihomo 识别成其他类型。
    # 注意：benchmark 阶段的 proxy["name"] 必须始终是稳定节点名，
    # 不能提前写入 [来源] 或 A/B/B503 展示前缀。
    benchmark_proxies = []
    group_names: list[str] = []

    for proxy in proxies:
        stable_name = str(
            proxy.get("original_name")
            or stable_node_name(proxy.get("name", ""))
        ).strip()
        if not stable_name:
            continue

        item = dict(proxy)
        item["name"] = stable_name
        item.pop("_source_name", None)
        item.pop("original_name", None)
        item.pop("_test_tag", None)
        benchmark_proxies.append(item)
        group_names.append(stable_name)

    config = {
        "mixed-port": mixed_port,
        "allow-lan": False,
        "mode": "rule",
        "log-level": "error",
        "external-controller": f"127.0.0.1:{controller_port}",
        "proxies": benchmark_proxies,
        "proxy-groups": [
            {
                "name": "DOWNLOAD-SELECT",
                "type": "select",
                "proxies": group_names,
            }
        ],
        "rules": [
            "MATCH,DOWNLOAD-SELECT",
        ],
    }

    path.write_text(
        yaml.safe_dump(config, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )


def wait_for_controller(
    controller_url: str,
    process: subprocess.Popen,
    timeout: int = 20,
) -> None:
    deadline = time.time() + timeout

    while time.time() < deadline:
        if process.poll() is not None:
            raise RuntimeError("mihomo exited before controller became ready")

        try:
            response = requests.get(
                f"{controller_url}/version",
                timeout=2,
            )
            if response.status_code == 200:
                return
        except Exception:
            pass

        time.sleep(0.5)

    raise TimeoutError("mihomo controller did not become ready")


def benchmark_proxies(
    proxies: list[dict[str, Any]],
) -> list[ProxyMetric]:
    if not proxies:
        return []

    valid_proxies: list[dict[str, Any]] = []

    for proxy in proxies:
        if is_valid_mihomo_proxy(proxy):
            valid_proxies.append(proxy)

    invalid_count = len(proxies) - len(valid_proxies)
    if invalid_count:
        print(
            f"[WARN] skipped {invalid_count} invalid proxies "
            "before Mihomo startup"
        )

    if not valid_proxies:
        return []

    proxies = valid_proxies

    engine = find_or_install_mihomo()

    with tempfile.TemporaryDirectory(prefix="free-proxy-airport-") as temp_name:
        temp_dir = Path(temp_name)
        config_path = temp_dir / "benchmark.yaml"
        log_path = temp_dir / "mihomo.log"
        controller_port = find_free_port()
        mixed_port = find_free_port()
        controller_url = f"http://127.0.0.1:{controller_port}"

        write_benchmark_config(
            config_path,
            proxies,
            controller_port,
            mixed_port,
        )

        with log_path.open("w", encoding="utf-8") as log_file:
            process = subprocess.Popen(
                [
                    str(engine),
                    "-d",
                    str(temp_dir),
                    "-f",
                    str(config_path),
                ],
                stdout=log_file,
                stderr=subprocess.STDOUT,
            )

            try:
                try:
                    wait_for_controller(controller_url, process)
                    metrics = run_two_stage_tests(
                        controller_url,
                        proxies,
                        mixed_port,
                    )
                except Exception:
                    if log_path.exists():
                        print(
                            "[WARN] Mihomo log:\n"
                            + log_path.read_text(
                                encoding="utf-8",
                                errors="replace",
                            )
                        )
                    raise
            finally:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)

        return metrics


def apply_display_names(metrics: list[ProxyMetric]) -> None:
    for metric in metrics:
        source_name = str(metric.proxy.get("_source_name", "")).strip()
        original_name = strip_download_suffix(
            str(
                metric.proxy.get("original_name")
                or stable_node_name(metric.proxy.get("name", ""))
            ).strip()
        )
        tag = str(metric.proxy.get("_test_tag", "")).strip()

        display_base = original_name
        if tag:
            display_base = f"{tag}{original_name}"
        if source_name:
            display_base = f"[{source_name}] {display_base}"

        metric.display_name = build_display_name(
            display_base,
            metric.download_speed_mbps,
        )
        metric.proxy["name"] = metric.display_name
        metric.proxy["original_name"] = original_name


def measure_download_speed(
    controller_url: str,
    proxy: dict[str, Any],
    mixed_port: int,
    select_lock: threading.Lock,
    test_bytes: int | None = None,
    attempts: int | None = None,
    timeout: float | None = None,
) -> tuple[float | None, int, float | None, str, str]:
    """通过 Mihomo 本地混合端口下载指定字节数。

    测速组是共享的，因此切换节点和发起请求必须在同一把锁内完成，
    避免并发测速时请求走到其他节点。下载失败不影响延迟测试结果，
    也不删除节点。
    """
    name = str(proxy.get("name", ""))
    target_bytes = max(1, int(test_bytes if test_bytes is not None else DOWNLOAD_TEST_BYTES))
    retry_count = max(1, int(attempts if attempts is not None else DOWNLOAD_URL_ATTEMPTS))
    request_timeout = float(timeout if timeout is not None else DOWNLOAD_TEST_TIMEOUT)
    if not name:
        return None, 0, None, "missing proxy name", "download_failed"

    proxy_url = f"http://127.0.0.1:{mixed_port}"
    last_error = "download failed"
    group_name = "DOWNLOAD-SELECT"

    with select_lock:
        # 先确认策略组存在、类型是 Selector，并且当前节点在组内。
        group_url = (
            f"{controller_url}/proxies/"
            f"{urllib.parse.quote(group_name, safe='')}"
        )

        try:
            group_response = requests.get(group_url, timeout=5)
            if group_response.status_code != 200:
                return (
                    None,
                    0,
                    None,
                    f"group HTTP {group_response.status_code}: "
                    f"{group_response.text[:300]}",
                    "download_failed",
                )

            group_data = group_response.json()
            group_type = str(group_data.get("type", ""))
            members = group_data.get("all", []) or []

            if group_type != "Selector":
                return None, 0, None, f"group type is {group_type}", "download_failed"

            if name not in members:
                return None, 0, None, "node not in DOWNLOAD-SELECT", "download_failed"

        except Exception as exc:
            return None, 0, None, f"group check failed: {exc}", "download_failed"

        # 切换到当前节点。
        try:
            response = requests.put(
                group_url,
                json={"name": name},
                timeout=5,
            )

            if response.status_code not in (200, 204):
                return (
                    None,
                    0,
                    None,
                    f"select HTTP {response.status_code}: "
                    f"{response.text[:300]}",
                    "download_failed",
                )

        except Exception as exc:
            return None, 0, None, f"select failed: {exc}", "download_failed"

        # 再确认 Mihomo 实际选中的节点。
        try:
            verify_response = requests.get(group_url, timeout=5)
            if verify_response.status_code == 200:
                current = verify_response.json().get("now")
                if current != name:
                    return (
                        None,
                        0,
                        None,
                        f"select not applied, now={current}",
                        "download_failed",
                    )
        except Exception:
            # 校验失败不直接中断，继续尝试下载。
            pass

        url_errors: list[str] = []

        for url_index, url_template in enumerate(DOWNLOAD_TEST_URLS):
            url = url_template.format(bytes=target_bytes)
            url_label = download_url_label(url)
            url_error = ""

            for attempt in range(retry_count):
                try:
                    started = time.monotonic()
                    with requests.get(
                        url,
                        timeout=(5, request_timeout),
                        stream=True,
                        proxies={"http": proxy_url, "https": proxy_url},
                        headers={
                            "User-Agent": "free-proxy-airport-download-test/1.0",
                            "Cache-Control": "no-cache",
                        },
                    ) as response:
                        if response.status_code != 200:
                            url_error = f"HTTP {response.status_code}"
                            continue

                        downloaded = 0
                        for chunk in response.iter_content(chunk_size=64 * 1024):
                            if not chunk:
                                continue
                            downloaded += len(chunk)
                            if downloaded >= target_bytes:
                                break

                    elapsed = time.monotonic() - started
                    if downloaded <= 0 or elapsed <= 0:
                        url_error = "downloaded 0 bytes"
                        continue

                    measured_bytes = min(downloaded, target_bytes)
                    speed_mbps = (measured_bytes * 8 / 1_000_000) / elapsed
                    return speed_mbps, measured_bytes, elapsed, "", "download_ok"

                except Exception as exc:
                    url_error = str(exc)

                if attempt + 1 < retry_count:
                    time.sleep(DOWNLOAD_RETRY_DELAY)

            url_errors.append(
                f"{url_label}: {url_error}"
                if url_error
                else f"{url_label}: download failed"
            )

            if url_index + 1 < len(DOWNLOAD_TEST_URLS):
                print(
                    f"[DOWNLOAD-FALLBACK] {name} "
                    f"failed on {url_label}, trying next URL"
                )

        last_error = " | ".join(url_errors) if url_errors else "download failed"

    return None, 0, None, last_error, "download_failed"


def clear_download_results(
    metrics: list[ProxyMetric],
    status: str = "download_skipped",
) -> None:
    for metric in metrics:
        metric.download_speed_mbps = None
        metric.download_bytes = 0
        metric.download_seconds = None
        metric.download_error = ""
        metric.download_status = status


def run_download_tests(
    controller_url: str,
    metrics: list[ProxyMetric],
    mixed_port: int,
) -> None:
    if not DOWNLOAD_TEST_ENABLED:
        print("[DOWNLOAD] disabled by FREE_PROXY_AIRPORT_DOWNLOAD_TEST")
        clear_download_results(metrics)
        for metric in metrics:
            metric.display_name = build_display_name(
                str(metric.proxy.get("name", "")),
                None,
            )
        return

    if not metrics:
        return

    print(
        f"[DOWNLOAD] start 1MB test, candidates={len(metrics)}, "
        f"workers={DOWNLOAD_TEST_WORKERS}"
    )

    workers = max(1, min(DOWNLOAD_TEST_WORKERS, len(metrics)))
    select_lock = threading.Lock()

    # A/B 测试完成后，metric.proxy["name"] 可能已经带有：
    # [来源] A#、[来源] B#、[来源] B503# 前缀。
    # 但 DOWNLOAD-SELECT 里的成员仍是原始节点名，
    # 所以测速切换必须去掉来源、测试前缀和速度后缀。
    download_jobs: list[tuple[ProxyMetric, str]] = []

    for metric in metrics:
        # 优先使用归一化阶段保存的稳定名称；兼容旧状态时再剥离展示前缀。
        base_name = str(metric.proxy.get("original_name", "")).strip()
        if not base_name:
            base_name = stable_node_name(metric.proxy.get("name", ""))

        if base_name:
            download_jobs.append((metric, base_name))

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(
                measure_download_speed,
                controller_url,
                {"name": base_name},
                mixed_port,
                select_lock,
            ): metric
            for metric, base_name in download_jobs
        }

        for completed, future in enumerate(as_completed(futures), start=1):
            metric = futures[future]

            try:
                speed, downloaded, elapsed, error, status = future.result()
            except Exception as exc:
                speed, downloaded, elapsed, error, status = (
                    None,
                    0,
                    None,
                    str(exc),
                    "download_failed",
                )

            metric.download_speed_mbps = speed
            metric.download_bytes = downloaded
            metric.download_seconds = elapsed
            metric.download_error = error
            metric.download_status = status

            if speed is not None:
                print(
                    f"[DOWNLOAD-PASS] {metric.proxy.get('name')} "
                    f"↓{format_download_speed(speed)}MB/s "
                    f"({downloaded} bytes, {elapsed:.2f}s)"
                )
            else:
                print(
                    f"[DOWNLOAD-FAIL] {metric.proxy.get('name')}: {error}"
                )

            if completed % 25 == 0 or completed == len(futures):
                passed = sum(
                    1 for item in metrics if item.download_speed_mbps is not None
                )
                print(
                    f"[DOWNLOAD-INFO] tested={completed}/{len(futures)} "
                    f"passed={passed}"
                )

    apply_display_names(metrics)


def run_c_503_download_verification(
    controller_url: str,
    metrics: list[ProxyMetric],
    mixed_port: int,
) -> list[ProxyMetric]:
    """只对 B503 节点做小文件真实下载验证；下载失败则淘汰。"""
    candidates = [
        item for item in metrics
        if str(item.proxy.get("_test_tag", "")).strip() == TAG_LABELS["B503"]
    ]
    if not candidates:
        print("[STAGE-C] skipped: no B503 nodes")
        return metrics

    print(
        f"[STAGE-C] real-download verify B503 nodes={len(candidates)} "
        f"bytes={C_VERIFY_BYTES} attempts={C_VERIFY_ATTEMPTS}"
    )
    select_lock = threading.Lock()
    passed_ids: set[int] = set()

    def verify(metric: ProxyMetric):
        name = str(metric.proxy.get("original_name", "")).strip()
        return measure_download_speed(
            controller_url,
            {"name": name},
            mixed_port,
            select_lock,
            test_bytes=C_VERIFY_BYTES,
            attempts=C_VERIFY_ATTEMPTS,
            timeout=C_VERIFY_TIMEOUT,
        )

    workers = max(1, min(C_VERIFY_WORKERS, len(candidates)))
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {executor.submit(verify, metric): metric for metric in candidates}
        for future in as_completed(futures):
            metric = futures[future]
            try:
                speed, downloaded, elapsed, error, status = future.result()
            except Exception as exc:
                speed, downloaded, elapsed, error, status = (None, 0, None, str(exc), "download_failed")

            if speed is not None and downloaded >= C_VERIFY_BYTES:
                passed_ids.add(id(metric))
                metric.test_stage = "C-VERIFIED"
                metric.download_speed_mbps = speed
                metric.download_bytes = downloaded
                metric.download_seconds = elapsed
                metric.download_error = ""
                metric.download_status = "c_verified"
                print(
                    f"[STAGE-C-PASS] {metric.proxy.get('name')} "
                    f"bytes={downloaded} speed={format_download_speed(speed)}MB/s "
                    f"time={elapsed:.2f}s"
                )
            else:
                metric.download_speed_mbps = None
                metric.download_bytes = downloaded
                metric.download_seconds = elapsed
                metric.download_error = error or "download incomplete"
                metric.download_status = "c_rejected"
                print(f"[STAGE-C-FAIL] {metric.proxy.get('name')}: {metric.download_error}")

    kept = [
        item for item in metrics
        if str(item.proxy.get("_test_tag", "")).strip() != TAG_LABELS["B503"]
        or id(item) in passed_ids
    ]
    print(
        f"[STAGE-C-RESULT] B503={len(candidates)} "
        f"verified={len(passed_ids)} rejected={len(candidates)-len(passed_ids)} "
        f"final={len(kept)}"
    )
    return kept


def run_two_stage_tests(
    controller_url: str,
    proxies: list[dict[str, Any]],
    mixed_port: int,
) -> list[ProxyMetric]:
    print(f"[STAGE-A] start fast test, candidates={len(proxies)}")

    # A 阶段：只有真实测试成功才保留。
    # 503、超时、其他错误全部进入 B 阶段。
    a_metrics, a_failed = run_delay_round(
        controller_url=controller_url,
        proxies=proxies,
        urls=A_TEST_URLS,
        timeout_ms=LATENCY_TIMEOUT_MS,
        attempts=A_URL_ATTEMPTS,
        workers=MAX_WORKERS,
        stage="A",
        keep_503=False,
    )

    print(
        f"[STAGE-A] passed={len(a_metrics)} "
        f"failed={len(a_failed)}"
    )

    b_metrics: list[ProxyMetric] = []

    if a_failed:
        print(f"[STAGE-B] start fallback test, candidates={len(a_failed)}")

        # B 阶段：成功保留，503 保留，其他失败丢弃。
        b_metrics, b_failed = run_delay_round(
            controller_url=controller_url,
            proxies=a_failed,
            urls=B_TEST_URLS,
            timeout_ms=B_LATENCY_TIMEOUT_MS,
            attempts=B_URL_ATTEMPTS,
            workers=B_MAX_WORKERS,
            stage="B",
            keep_503=True,
        )

        print(
            f"[STAGE-B] passed={len(b_metrics)} "
            f"failed={len(b_failed)}"
        )
    else:
        print("[STAGE-B] skipped: no A-failed nodes")

    metrics = a_metrics + b_metrics
    metrics.sort(key=lambda item: item.health_score, reverse=True)

    print(
        f"[STAGE-RESULT] total_passed={len(metrics)} "
        f"A={len(a_metrics)} B={len(b_metrics)}"
    )

    # 原有常规 1MB 下载测速逻辑保持不变（由 DOWNLOAD_TEST_ENABLED 控制）。
    run_download_tests(controller_url, metrics, mixed_port)

    # C 阶段放在常规测速之后，避免常规测速关闭时清空 C 的验证记录。
    # C 只验证 B503；成功者保留，失败者从最终候选中剔除。
    metrics = run_c_503_download_verification(controller_url, metrics, mixed_port)
    apply_display_names(metrics)

    return metrics


def run_delay_round(
    controller_url: str,
    proxies: list[dict[str, Any]],
    urls: list[str],
    timeout_ms: int,
    attempts: int,
    workers: int,
    stage: str,
    keep_503: bool,
) -> tuple[list[ProxyMetric], list[dict[str, Any]]]:
    if not proxies:
        return [], []

    workers = max(1, min(workers, len(proxies)))
    metrics: list[ProxyMetric] = []
    failed: list[dict[str, Any]] = []

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(
                test_single_proxy,
                controller_url,
                proxy,
                urls,
                timeout_ms,
                attempts,
                stage,
                keep_503,
            ): proxy
            for proxy in proxies
        }

        for completed, future in enumerate(as_completed(futures), start=1):
            proxy = futures[future]

            try:
                metric = future.result()
            except Exception as exc:
                print(f"[DROP-{stage}] {proxy.get('name')} failed: {exc}")
                failed.append(proxy)
                continue

            if metric:
                metrics.append(metric)
            else:
                failed.append(proxy)

            if completed % 25 == 0 or completed == len(futures):
                print(
                    f"[INFO-{stage}] tested={completed}/{len(futures)} "
                    f"kept={len(metrics)}"
                )

    return metrics, failed


def test_single_proxy(
    controller_url: str,
    proxy: dict[str, Any],
    urls: list[str],
    timeout_ms: int,
    attempts: int,
    stage: str,
    keep_503: bool,
) -> ProxyMetric | None:
    name = str(
        proxy.get("original_name")
        or stable_node_name(proxy.get("name", ""))
    ).strip()
    if not name:
        name = str(proxy.get("name", ""))

    best_latency: int | None = None
    last_error = "unknown error"
    saw_503 = False

    for test_url in urls:
        encoded_url = urllib.parse.quote(test_url, safe="")
        delay_url = (
            f"{controller_url}/proxies/"
            f"{urllib.parse.quote(name, safe='')}/delay"
            f"?timeout={timeout_ms}&url={encoded_url}"
        )

        for attempt in range(1, attempts + 1):
            try:
                response = requests.get(
                    delay_url,
                    timeout=(3, timeout_ms / 1000 + 2),
                )

                if response.status_code != 200:
                    if response.status_code == 503:
                        saw_503 = True

                    try:
                        detail = response.text[:300]
                    except Exception:
                        detail = ""

                    last_error = f"HTTP {response.status_code}: {detail}"
                    continue

                data = response.json()
                latency = int(data.get("delay", 0))

                if latency <= 0:
                    last_error = "delay <= 0"
                    continue

                if latency > timeout_ms:
                    last_error = f"delay {latency} > {timeout_ms}"
                    continue

                if best_latency is None or latency < best_latency:
                    best_latency = latency

                break

            except Exception as exc:
                last_error = str(exc)

        if best_latency is not None:
            break

    if best_latency is not None:
        region = detect_region(name)
        score = health_score(name, best_latency, region)

        tag = "A" if stage == "A" else "B"
        annotated_proxy = annotate_proxy_name(proxy, tag)
        annotated_name = annotated_proxy["name"]

        print(
            f"[PASS-{stage}] {annotated_name} "
            f"latency={best_latency}ms region={region}"
        )

        return ProxyMetric(
            proxy=annotated_proxy,
            latency=best_latency,
            region=region,
            health_score=score,
            test_stage=stage,
        )

    # 只有 B 阶段允许保留 503。
    # A 阶段的 503 不在这里保留，而是进入 B 阶段复测。
    if keep_503 and saw_503:
        region = detect_region(name)
        score = health_score(name, timeout_ms, region)

        tag = "B503"
        annotated_proxy = annotate_proxy_name(proxy, tag)
        annotated_name = annotated_proxy["name"]

        print(
            f"[FORCE-PASS-503-{stage}] {annotated_name}: {last_error}"
        )

        return ProxyMetric(
            proxy=annotated_proxy,
            latency=timeout_ms,
            region=region,
            health_score=score,
            test_stage=stage,
        )

    print(f"[FAIL-{stage}] {name}: {last_error}")
    return None


def health_score(
    name: str,
    latency: int,
    region: str,
) -> float:
    latency_score = max(0.0, 1000.0 - latency)

    region_bonus = {
        "香港": 120,
        "台湾": 100,
        "日本": 90,
        "新加坡": 85,
        "韩国": 75,
        "美国": 60,
    }.get(region, 0)

    protocol_bonus = 0
    lower_name = name.lower()

    if "hysteria2" in lower_name or "hy2" in lower_name:
        protocol_bonus = 20
    elif "trojan" in lower_name:
        protocol_bonus = 12
    elif "vless" in lower_name:
        protocol_bonus = 10
    elif "vmess" in lower_name:
        protocol_bonus = 8

    return latency_score + region_bonus + protocol_bonus


def build_proxy_group(metrics: list[ProxyMetric]) -> dict[str, Any]:
    names = [metric.proxy["name"] for metric in metrics]

    return {
        "name": "Proxy",
        "type": "select",
        "proxies": ["AUTO", "DIRECT"] + names,
    }


def build_auto_group(metrics: list[ProxyMetric]) -> dict[str, Any]:
    names = [metric.proxy["name"] for metric in metrics]

    return {
        "name": "AUTO",
        "type": "url-test",
        "url": "http://www.gstatic.com/generate_204",
        "interval": 300,
        "tolerance": 100,
        "proxies": names,
    }


def build_output_config(
    metrics: list[ProxyMetric],
) -> dict[str, Any]:
    proxies = [metric.proxy for metric in metrics]

    return {
        "mixed-port": 7890,
        "allow-lan": True,
        "bind-address": "*",
        "mode": "rule",
        "log-level": "info",
        "ipv6": False,
        "external-controller": "0.0.0.0:9090",
        "proxies": proxies,
        "proxy-groups": [
            build_auto_group(metrics),
            build_proxy_group(metrics),
        ],
        "rules": [
            "DOMAIN-SUFFIX,local,DIRECT",
            "IP-CIDR,127.0.0.0/8,DIRECT,no-resolve",
            "IP-CIDR,192.168.0.0/16,DIRECT,no-resolve",
            "IP-CIDR,10.0.0.0/8,DIRECT,no-resolve",
            "IP-CIDR,172.16.0.0/12,DIRECT,no-resolve",
            "GEOIP,CN,DIRECT,no-resolve",
            "MATCH,Proxy",
        ],
    }


def build_direct_fallback_metric() -> ProxyMetric:
    proxy = {
        "name": "DIRECT-FALLBACK",
        "type": "direct",
    }

    return ProxyMetric(
        proxy=proxy,
        latency=0,
        region="未知",
        health_score=0,
        test_stage="FALLBACK",
        display_name="DIRECT-FALLBACK",
    )


def save_state(metrics: list[ProxyMetric]) -> None:
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)

    payload = {
        "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "count": len(metrics),
        "download_test_enabled": DOWNLOAD_TEST_ENABLED,
        "download_test_bytes": DOWNLOAD_TEST_BYTES,
        "c_verify_bytes": C_VERIFY_BYTES,
        "c_verify_timeout": C_VERIFY_TIMEOUT,
        "c_verify_attempts": C_VERIFY_ATTEMPTS,
        "proxies": [
            {
                "name": metric.proxy.get("name"),
                "display_name": metric.display_name or metric.proxy.get("name"),
                "source_name": metric.proxy.get("_source_name", ""),
                "original_name": metric.proxy.get("original_name", ""),
                "test_tag": metric.proxy.get("_test_tag", ""),
                "type": metric.proxy.get("type"),
                "server": metric.proxy.get("server"),
                "port": metric.proxy.get("port"),
                "latency": metric.latency,
                "download_speed_mbps": metric.download_speed_mbps,
                "download_bytes": metric.download_bytes,
                "download_seconds": metric.download_seconds,
                "download_error": metric.download_error,
                "download_status": metric.download_status,
                "region": metric.region,
                "health_score": metric.health_score,
                "test_stage": metric.test_stage,
            }
            for metric in metrics
        ],
    }

    STATE_PATH.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def load_existing_metrics() -> list[ProxyMetric]:
    if not OUTPUT_PATH.exists():
        return []

    try:
        data = yaml.safe_load(OUTPUT_PATH.read_text(encoding="utf-8"))
    except Exception:
        return []

    if not isinstance(data, dict):
        return []

    proxies = data.get("proxies", [])
    if not isinstance(proxies, list):
        return []

    metrics: list[ProxyMetric] = []

    for proxy in proxies:
        normalized = normalize_proxy(proxy)
        if not normalized:
            continue

        region = detect_region(normalized["name"])
        latency = int(proxy.get("latency", 0) or 0)
        score = health_score(normalized["name"], latency, region)

        speed = proxy.get("download_speed_mbps")
        try:
            speed = float(speed) if speed is not None else None
        except (TypeError, ValueError):
            speed = None

        source_name, tag, base_name = split_source_and_tag(normalized["name"])
        original_name = strip_download_suffix(base_name).strip()
        normalized["_source_name"] = source_name
        normalized["original_name"] = original_name
        normalized["_test_tag"] = tag

        display_name = str(
            proxy.get("display_name")
            or build_display_name(normalized["name"], speed)
        )
        normalized["name"] = display_name

        metrics.append(
            ProxyMetric(
                proxy=normalized,
                latency=latency,
                region=region,
                health_score=score,
                test_stage="CACHED",
                download_speed_mbps=speed,
                download_bytes=int(proxy.get("download_bytes", 0) or 0),
                download_seconds=proxy.get("download_seconds"),
                download_error=str(proxy.get("download_error", "") or ""),
                download_status=str(
                    proxy.get("download_status")
                    or ("download_ok" if speed is not None else "download_failed")
                ),
                display_name=display_name,
            )
        )

    return metrics


def write_output(metrics: list[ProxyMetric]) -> None:
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    config = build_output_config(metrics)
    OUTPUT_PATH.write_text(
        yaml.safe_dump(
            config,
            allow_unicode=True,
            sort_keys=False,
            width=10000,
        ),
        encoding="utf-8",
    )

    save_state(metrics)


def main() -> int:
    enabled_groups = [
        group
        for group in SOURCE_GROUPS
        if isinstance(group, dict) and group.get("enabled", True)
    ]

    print(f"[INFO] source groups={len(enabled_groups)}")
    print(
        "[INFO] download test="
        f"{'enabled' if DOWNLOAD_TEST_ENABLED else 'disabled'}"
    )

    all_proxies: list[dict[str, Any]] = []

    for group in enabled_groups:
        fetched = fetch_source_group(group)

        for proxy, source_name in fetched:
            # 来源只保存为元数据。测速配置、延迟接口和下载切换均使用
            # original_name；最终展示名在输出前统一生成。
            proxy["_source_name"] = source_name
            proxy["original_name"] = str(proxy.get("name", "")).strip()
            all_proxies.append(proxy)

    all_proxies = deduplicate_proxies(all_proxies)
    all_proxies = filter_allowed_regions(all_proxies)
    all_proxies = filter_allowed_types(all_proxies)

    print(f"[INFO] after region/type filter={len(all_proxies)}")

    if MAX_CANDIDATES > 0:
        all_proxies = all_proxies[:MAX_CANDIDATES]
        print(f"[INFO] candidate limit applied={len(all_proxies)}")

    metrics = benchmark_proxies(all_proxies)
    metrics = filter_allowed_metrics(metrics)

    if not metrics:
        metrics = load_existing_metrics()
        metrics = filter_allowed_metrics(metrics)

        if metrics:
            print(
                "[WARN] no live nodes passed; "
                "reusing previous non-empty output as degraded fallback"
            )

    if not metrics:
        metrics = [build_direct_fallback_metric()]
        print(
            "[WARN] no live or previous nodes; "
            "using DIRECT-FALLBACK degraded config"
        )

    metrics = limit_us_metrics(metrics)
    metrics.sort(key=lambda item: item.health_score, reverse=True)

    if not DOWNLOAD_TEST_ENABLED:
        clear_download_results(metrics)

    # 兜底：缓存节点或未执行测速的节点也要统一显示名。
    for metric in metrics:
        source_name = str(metric.proxy.get("_source_name", "")).strip()
        original_name = strip_download_suffix(
            str(
                metric.proxy.get("original_name")
                or stable_node_name(metric.proxy.get("name", ""))
            ).strip()
        )

        tag = str(metric.proxy.get("_test_tag", "")).strip()
        if not tag:
            _, parsed_tag, _ = split_source_and_tag(metric.proxy.get("name", ""))
            tag = parsed_tag

        display_base = original_name
        if tag:
            display_base = f"{tag}{original_name}"
        if source_name:
            display_base = f"[{source_name}] {display_base}"

        metric.display_name = build_display_name(
            display_base,
            metric.download_speed_mbps,
        )
        metric.proxy["name"] = metric.display_name
        metric.proxy["original_name"] = original_name

    write_output(metrics)

    print(f"[DONE] output={OUTPUT_PATH}")
    print(f"[DONE] kept={len(metrics)}")

    for metric in metrics[:20]:
        speed_text = format_download_speed(metric.download_speed_mbps)
        speed_display = f"{speed_text}MB/s" if speed_text else "-"

        print(
            f"[NODE] {metric.region} | {metric.test_stage} | "
            f"{metric.latency}ms | {speed_display} | "
            f"{metric.proxy.get('type')} | "
            f"{metric.proxy.get('name')}"
        )

    return 0


if __name__ == "__main__":
    sys.exit(main())
