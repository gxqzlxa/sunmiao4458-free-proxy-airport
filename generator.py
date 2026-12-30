#!/usr/bin/env python3
"""
Free proxy airport aggregator.

Fetches public proxy subscriptions, validates nodes with Mihomo, and writes a
Mihomo-compatible configuration file.

Three-stage latency testing:
- A: fast test for all candidates.
- B: retest only A-failed nodes with different targets, longer timeout,
  more retries, and lower concurrency.
- C: retest all B-failed nodes, regardless of protocol, with the longest
  timeout and lowest concurrency.
- A node is discarded only after A, B, and C all fail.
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
        "name": "shaoyouvip free",
        "enabled": True,
        "primary": "https://raw.githubusercontent.com/shaoyouvip/free/refs/heads/main/all.yaml",
        "fallbacks": [
            "https://d.zrfme.com/vless-all",
        ],
    },
    {
        "name": "Barabama FreeNodes-datiya",
        "enabled": True,
        "primary": "https://raw.githubusercontent.com/Barabama/FreeNodes/refs/heads/main/nodes/datiya.yaml",
        "fallbacks": [
            "https://gh-proxy.com/raw.githubusercontent.com/Barabama/FreeNodes/refs/heads/main/nodes/datiya.yaml",
        ],
    },
    {
        "name": "zhuhaiuk free-nodes",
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
        "name": "Au1rxx / free-vpn-subscriptions",
        "enabled": True,
        "primary": "https://github.com/Au1rxx/free-vpn-subscriptions/raw/main/output/clash.yaml",
        "fallbacks": [
            "https://github.com/Au1rxx/free-vpn-subscriptions/raw/main/output/v2ray-base64.txt",
        ],
    },
]


OUTPUT_PATH = Path(
    os.getenv(
        "FREE_PROXY_AIRPORT_OUTPUT",
        "/workspace/configs/proxy-airport.yaml",
    )
)
STATE_PATH = Path(
    os.getenv(
        "FREE_PROXY_AIRPORT_STATE",
        "/workspace/configs/proxy-airport.state.json",
    )
)

SOURCE_TIMEOUT = 25

# A 方案：快速测试。
A_TEST_URLS = [
    "http://www.gstatic.com/generate_204",
    "https://www.gstatic.com/generate_204",
    "https://www.google.com/generate_204",
]

# B 方案：A 失败后换目标复测。
B_TEST_URLS = [
    "https://cp.cloudflare.com/generate_204",
    "https://www.cloudflare.com/cdn-cgi/trace",
    "https://www.microsoft.com/",
    "https://www.baidu.com/",
]

# C 方案：B 仍失败的所有节点都进入，不再限制协议。
C_TEST_URLS = [
    "https://www.gstatic.com/generate_204",
    "https://cp.cloudflare.com/generate_204",
    "https://www.cloudflare.com/cdn-cgi/trace",
    "https://www.microsoft.com/",
]

LATENCY_TIMEOUT_MS = 8000
B_LATENCY_TIMEOUT_MS = 10000
C_LATENCY_TIMEOUT_MS = 12000

MAX_WORKERS = int(os.getenv("FREE_PROXY_AIRPORT_MAX_WORKERS", "10"))
B_MAX_WORKERS = int(os.getenv("FREE_PROXY_AIRPORT_B_MAX_WORKERS", "6"))
C_MAX_WORKERS = int(os.getenv("FREE_PROXY_AIRPORT_C_MAX_WORKERS", "4"))

A_URL_ATTEMPTS = 2
B_URL_ATTEMPTS = 3
C_URL_ATTEMPTS = 3

MAX_CANDIDATES = int(os.getenv("FREE_PROXY_AIRPORT_MAX_CANDIDATES", "0"))
MAX_US_OUTPUT_NODES = int(
    os.getenv("FREE_PROXY_AIRPORT_MAX_US_OUTPUT_NODES", "10")
)

# 美国节点只允许 Hysteria / Hysteria2。
US_ALLOWED_TYPES = {"hysteria", "hysteria2"}

# 保留原有地区过滤规则。
ALLOWED_REGIONS = {
    "美国",
    "日本",
    "新加坡",
    "香港",
    "台湾",
    "韩国",
    "英国",
    "德国",
    "法国",
    "加拿大",
    "澳大利亚",
}

REGION_KEYWORDS = {
    "美国": ["美国", "美", "us", "usa", "united states", "america"],
    "日本": ["日本", "日", "jp", "japan", "tokyo", "东京"],
    "新加坡": ["新加坡", "狮城", "sg", "singapore"],
    "香港": ["香港", "港", "hk", "hong kong"],
    "台湾": ["台湾", "台", "tw", "taiwan"],
    "韩国": ["韩国", "韩", "kr", "korea", "seoul", "首尔"],
    "英国": ["英国", "英", "uk", "britain", "london", "伦敦"],
    "德国": ["德国", "德", "de", "germany", "frankfurt", "法兰克福"],
    "法国": ["法国", "法", "fr", "france", "paris", "巴黎"],
    "加拿大": ["加拿大", "加", "ca", "canada"],
    "澳大利亚": ["澳大利亚", "澳洲", "au", "australia", "sydney", "悉尼"],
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

    name = str(proxy.get("name", "")).strip() or f"{server}:{port}"

    result = dict(proxy)
    result["type"] = proxy_type
    result["server"] = server
    result["port"] = port
    result["name"] = name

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
        # SS URI 常见格式：
        # ss://base64(cipher:password)@host:port#name
        # ss://base64(cipher:password@host:port)#name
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

        # 无法确认 cipher 或密码时，不写入 Mihomo。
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
    # 优先按 Clash YAML 解析。
    proxies = parse_clash_yaml(content)
    if proxies:
        return proxies

    # 再尝试 sing-box JSON。
    proxies = parse_singbox_json(content)
    if proxies:
        return proxies

    # 最后尝试 Base64 / URI 列表。
    proxies = parse_base64_subscription(content)
    if proxies:
        return proxies

    return []


def fetch_source_group(group: dict[str, Any]) -> list[dict[str, Any]]:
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
            return proxies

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
    """
    美国节点只允许 Hysteria / Hysteria2。
    其他地区保留原有协议。
    """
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
    """
    美国节点最多保留 MAX_US_OUTPUT_NODES 个。
    其他地区不限制数量。
    """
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


# ---------------------------------------------------------------------------
# Mihomo benchmark
# ---------------------------------------------------------------------------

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
    """
    启动 Mihomo 前做最后一道配置校验。

    任何可能导致整个配置解析失败的节点都在这里剔除。
    """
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
) -> None:
    config = {
        "mixed-port": 0,
        "allow-lan": False,
        "mode": "rule",
        "log-level": "error",
        "external-controller": f"127.0.0.1:{controller_port}",
        "proxies": proxies,
        "proxy-groups": [
            {
                "name": "SELECT",
                "type": "select",
                "proxies": [proxy["name"] for proxy in proxies],
            }
        ],
        "rules": [
            "MATCH,SELECT",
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

    # 启动 Mihomo 前过滤无效节点，避免一个坏节点导致整个配置解析失败。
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
        controller_url = f"http://127.0.0.1:{controller_port}"

        write_benchmark_config(config_path, proxies, controller_port)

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
                    metrics = run_three_stage_tests(
                        controller_url,
                        proxies,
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


def run_three_stage_tests(
    controller_url: str,
    proxies: list[dict[str, Any]],
) -> list[ProxyMetric]:
    """
    A：全部节点快速测试。
    B：只复测 A 失败的节点。
    C：复测 B 仍失败的全部节点，不限制协议。
    只有 A、B、C 三轮全部失败才丢弃。
    """
    print(f"[STAGE-A] start fast test, candidates={len(proxies)}")

    a_metrics, a_failed = run_delay_round(
        controller_url=controller_url,
        proxies=proxies,
        urls=A_TEST_URLS,
        timeout_ms=LATENCY_TIMEOUT_MS,
        attempts=A_URL_ATTEMPTS,
        workers=MAX_WORKERS,
        stage="A",
    )

    print(
        f"[STAGE-A] passed={len(a_metrics)} "
        f"failed={len(a_failed)}"
    )

    b_metrics: list[ProxyMetric] = []
    b_failed: list[dict[str, Any]] = []

    if a_failed:
        print(f"[STAGE-B] start fallback test, candidates={len(a_failed)}")

        b_metrics, b_failed = run_delay_round(
            controller_url=controller_url,
            proxies=a_failed,
            urls=B_TEST_URLS,
            timeout_ms=B_LATENCY_TIMEOUT_MS,
            attempts=B_URL_ATTEMPTS,
            workers=B_MAX_WORKERS,
            stage="B",
        )

        print(
            f"[STAGE-B] passed={len(b_metrics)} "
            f"failed={len(b_failed)}"
        )
    else:
        print("[STAGE-B] skipped: no A-failed nodes")

    c_metrics: list[ProxyMetric] = []

    # 注意：这里不再过滤 Hysteria / Hysteria2。
    # B 失败的所有协议都进入 C。
    if b_failed:
        print(f"[STAGE-C] start final retest, candidates={len(b_failed)}")

        c_metrics, c_failed = run_delay_round(
            controller_url=controller_url,
            proxies=b_failed,
            urls=C_TEST_URLS,
            timeout_ms=C_LATENCY_TIMEOUT_MS,
            attempts=C_URL_ATTEMPTS,
            workers=C_MAX_WORKERS,
            stage="C",
        )

        print(
            f"[STAGE-C] passed={len(c_metrics)} "
            f"failed={len(c_failed)}"
        )
    else:
        print("[STAGE-C] skipped: no B-failed nodes")

    metrics = a_metrics + b_metrics + c_metrics
    metrics.sort(key=lambda item: item.health_score, reverse=True)

    print(
        f"[STAGE-RESULT] total_passed={len(metrics)} "
        f"A={len(a_metrics)} B={len(b_metrics)} C={len(c_metrics)}"
    )

    return metrics


def run_delay_round(
    controller_url: str,
    proxies: list[dict[str, Any]],
    urls: list[str],
    timeout_ms: int,
    attempts: int,
    workers: int,
    stage: str,
) -> tuple[list[ProxyMetric], list[dict[str, Any]]]:
    """
    并发执行一轮测试。

    任意 URL、任意尝试成功，即判定本轮通过。
    本轮所有 URL 都失败，才进入下一轮。
    """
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
) -> ProxyMetric | None:
    name = str(proxy["name"])
    best_latency: int | None = None
    last_error = "unknown error"
    saw_503 = False

    # 每个 URL 都尝试；任意一次成功即通过本轮。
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

                # 当前 URL 已成功，无需继续测试其他 URL。
                break

            except Exception as exc:
                last_error = str(exc)

        if best_latency is not None:
            break

    if best_latency is not None:
        region = detect_region(name)
        score = health_score(name, best_latency, region)

        print(
            f"[PASS-{stage}] {name} latency={best_latency}ms "
            f"region={region}"
        )

        return ProxyMetric(
            proxy=proxy,
            latency=best_latency,
            region=region,
            health_score=score,
            test_stage=stage,
        )

    # 保留原来的 503 强制保留逻辑。
    # 503 表示没有拿到真实延迟，但代理内核仍识别该节点。
    if saw_503:
        region = detect_region(name)
        score = health_score(name, timeout_ms, region)

        print(
            f"[FORCE-PASS-503-{stage}] {name}: {last_error}"
        )

        return ProxyMetric(
            proxy=proxy,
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
    """
    分数越高越优先。
    延迟越低分数越高，地区和协议只做轻微加权。
    """
    latency_score = max(0.0, 1000.0 - latency)

    region_bonus = {
        "香港": 120,
        "台湾": 100,
        "日本": 90,
        "新加坡": 85,
        "韩国": 75,
        "美国": 60,
        "英国": 45,
        "德国": 40,
        "法国": 35,
        "加拿大": 35,
        "澳大利亚": 30,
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


# ---------------------------------------------------------------------------
# Output and state
# ---------------------------------------------------------------------------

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
    )


def save_state(metrics: list[ProxyMetric]) -> None:
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)

    payload = {
        "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "count": len(metrics),
        "proxies": [
            {
                "name": metric.proxy.get("name"),
                "type": metric.proxy.get("type"),
                "server": metric.proxy.get("server"),
                "port": metric.proxy.get("port"),
                "latency": metric.latency,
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

        metrics.append(
            ProxyMetric(
                proxy=normalized,
                latency=latency,
                region=region,
                health_score=score,
                test_stage="CACHED",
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


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    enabled_groups = [
        group
        for group in SOURCE_GROUPS
        if isinstance(group, dict) and group.get("enabled", True)
    ]

    print(f"[INFO] source groups={len(enabled_groups)}")

    all_proxies: list[dict[str, Any]] = []

    for group in enabled_groups:
        proxies = fetch_source_group(group)
        all_proxies.extend(proxies)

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

    write_output(metrics)

    print(f"[DONE] output={OUTPUT_PATH}")
    print(f"[DONE] kept={len(metrics)}")

    for metric in metrics[:20]:
        print(
            f"[NODE] {metric.region} | {metric.test_stage} | "
            f"{metric.latency}ms | {metric.proxy.get('type')} | "
            f"{metric.proxy.get('name')}"
        )

    return 0


if __name__ == "__main__":
    sys.exit(main())
