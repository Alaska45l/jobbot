"""Acceptance-only network guard: Python code may connect only to loopback."""

from __future__ import annotations

import ipaddress
import socket


_getaddrinfo = socket.getaddrinfo
_connect = socket.socket.connect


def _loopback_host(host: object) -> bool:
    if isinstance(host, bytes):
        try:
            host = host.decode("ascii")
        except UnicodeDecodeError:
            return False
    if not isinstance(host, str):
        return False
    if host.casefold().rstrip(".") == "localhost":
        return True
    try:
        return ipaddress.ip_address(host.split("%", 1)[0]).is_loopback
    except ValueError:
        return False


def _guarded_getaddrinfo(host, *args, **kwargs):
    if not _loopback_host(host):
        raise OSError("acceptance31: resolución externa bloqueada")
    return _getaddrinfo(host, *args, **kwargs)


def _guarded_connect(sock, address):
    host = address[0] if isinstance(address, tuple) and address else None
    if not _loopback_host(host):
        raise OSError("acceptance31: conexión externa bloqueada")
    return _connect(sock, address)


socket.getaddrinfo = _guarded_getaddrinfo
socket.socket.connect = _guarded_connect
