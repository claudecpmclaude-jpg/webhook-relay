"""SSRF protection. A webhook sender makes HTTP requests to URLs its customers choose, so
without these checks anyone could point an endpoint at internal services or the cloud
metadata endpoint (169.254.169.254) and read the responses through the attempt logs."""

from __future__ import annotations

import ipaddress
import socket
from collections.abc import Callable
from urllib.parse import urlsplit

Resolver = Callable[[str, int], list[str]]


class UnsafeURL(ValueError):
    pass


def system_resolver(host: str, port: int) -> list[str]:
    return [info[4][0] for info in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)]


def check_syntax(url: str) -> tuple[str, int]:
    parts = urlsplit(url)
    if parts.scheme != "https":
        raise UnsafeURL("endpoint URLs must use https")
    if not parts.hostname:
        raise UnsafeURL("endpoint URL has no host")
    if parts.username or parts.password:
        raise UnsafeURL("credentials in the URL are not allowed")
    host = parts.hostname.rstrip(".").lower()
    if host == "localhost" or host.endswith((".localhost", ".internal", ".local")):
        raise UnsafeURL("internal host names are not allowed")
    try:
        literal = ipaddress.ip_address(host)
    except ValueError:
        literal = None
    if literal is not None:
        _check_ip(literal)
    return host, parts.port or 443


def _check_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> None:
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped:
        ip = ip.ipv4_mapped
    if not ip.is_global:
        raise UnsafeURL(f"address {ip} is not publicly routable")


def check_resolved(url: str, resolver: Resolver = system_resolver) -> None:
    """Run at delivery time, because DNS can change after the endpoint was created."""
    host, port = check_syntax(url)
    try:
        addresses = resolver(host, port)
    except OSError as exc:
        raise UnsafeURL(f"cannot resolve {host}") from exc
    if not addresses:
        raise UnsafeURL(f"cannot resolve {host}")
    for addr in addresses:
        _check_ip(ipaddress.ip_address(addr.split("%")[0]))
