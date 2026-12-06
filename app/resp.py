"""Minimal RESP2 client plus Redis Cluster slot helpers.

Only the commands used by this demo are needed: GET, SET, DEL, CLUSTER *,
MIGRATE, ASKING and CLIENT PAUSE (tests).
"""

from __future__ import annotations

import socket
import time


# ---------------------------------------------------------------------------
# Cluster slot calculation (CRC16/XMODEM as used by Redis)
# ---------------------------------------------------------------------------

_CRC16_TABLE = (
    0x0000, 0x1021, 0x2042, 0x3063, 0x4084, 0x50A5, 0x60C6, 0x70E7,
    0x8108, 0x9129, 0xA14A, 0xB16B, 0xC18C, 0xD1AD, 0xE1CE, 0xF1EF,
    0x1231, 0x0210, 0x3273, 0x2252, 0x52B5, 0x4294, 0x72F7, 0x62D6,
    0x9339, 0x8318, 0xB37B, 0xA35A, 0xD3BD, 0xC39C, 0xF3FF, 0xE3DE,
    0x2462, 0x3443, 0x0420, 0x1401, 0x64E6, 0x74C7, 0x44A4, 0x5485,
    0xA56A, 0xB54B, 0x8528, 0x9509, 0xE5EE, 0xF5CF, 0xC5AC, 0xD58D,
    0x3653, 0x2672, 0x1611, 0x0630, 0x76D7, 0x66F6, 0x5695, 0x46B4,
    0xB75B, 0xA77A, 0x9719, 0x8738, 0xF7DF, 0xE7FE, 0xD79D, 0xC7BC,
    0x48C4, 0x58E5, 0x6886, 0x78A7, 0x0840, 0x1861, 0x2802, 0x3823,
    0xC9CC, 0xD9ED, 0xE98E, 0xF9AF, 0x8948, 0x9969, 0xA90A, 0xB92B,
    0x5AF5, 0x4AD4, 0x7AB7, 0x6A96, 0x1A71, 0x0A50, 0x3A33, 0x2A12,
    0xDBFD, 0xCBDC, 0xFBBF, 0xEB9E, 0x9B79, 0x8B58, 0xBB3B, 0xAB1A,
    0x6CA6, 0x7C87, 0x4CE4, 0x5CC5, 0x2C22, 0x3C03, 0x0C60, 0x1C41,
    0xEDAE, 0xFD8F, 0xCDEC, 0xDDCD, 0xAD2A, 0xBD0B, 0x8D68, 0x9D49,
    0x7E97, 0x6EB6, 0x5ED5, 0x4EF4, 0x3E13, 0x2E32, 0x1E51, 0x0E70,
    0xFF9F, 0xEFBE, 0xDFDD, 0xCFFC, 0xBF1B, 0xAF3A, 0x9F59, 0x8F78,
    0x9188, 0x81A9, 0xB1CA, 0xA1EB, 0xD10C, 0xC12D, 0xF14E, 0xE16F,
    0x1080, 0x00A1, 0x30C2, 0x20E3, 0x5004, 0x4025, 0x7046, 0x6067,
    0x83B9, 0x9398, 0xA3FB, 0xB3DA, 0xC33D, 0xD31C, 0xE37F, 0xF35E,
    0x02B1, 0x1290, 0x22F3, 0x32D2, 0x4235, 0x5214, 0x6277, 0x7256,
    0xB5EA, 0xA5CB, 0x95A8, 0x8589, 0xF56E, 0xE54F, 0xD52C, 0xC50D,
    0x34E2, 0x24C3, 0x14A0, 0x0481, 0x7466, 0x6447, 0x5424, 0x4405,
    0xA7DB, 0xB7FA, 0x8799, 0x97B8, 0xE75F, 0xF77E, 0xC71D, 0xD73C,
    0x26D3, 0x36F2, 0x0691, 0x16B0, 0x6657, 0x7676, 0x4615, 0x5634,
    0xD94C, 0xC96D, 0xF90E, 0xE92F, 0x99C8, 0x89E9, 0xB98A, 0xA9AB,
    0x5844, 0x4865, 0x7806, 0x6827, 0x18C0, 0x08E1, 0x3882, 0x28A3,
    0xCB7D, 0xDB5C, 0xEB3F, 0xFB1E, 0x8BF9, 0x9BD8, 0xABBB, 0xBB9A,
    0x4A75, 0x5A54, 0x6A37, 0x7A16, 0x0AF1, 0x1AD0, 0x2AB3, 0x3A92,
    0xFD2E, 0xED0F, 0xDD6C, 0xCD4D, 0xBDAA, 0xAD8B, 0x9DE8, 0x8DC9,
    0x7C26, 0x6C07, 0x5C64, 0x4C45, 0x3CA2, 0x2C83, 0x1CE0, 0x0CC1,
    0xEF1F, 0xFF3E, 0xCF5D, 0xDF7C, 0xAF9B, 0xBFBA, 0x8FD9, 0x9FF8,
    0x6E17, 0x7E36, 0x4E55, 0x5E74, 0x2E93, 0x3EB2, 0x0ED1, 0x1EF0,
)


def crc16(data: bytes) -> int:
    crc = 0
    for byte in data:
        crc = ((crc << 8) & 0xFF00) ^ _CRC16_TABLE[((crc >> 8) ^ byte) & 0xFF]
    return crc


def hash_tag(key: str) -> str:
    """Return the part Redis hashes (inside the first non-empty {...})."""
    start = key.find("{")
    if start == -1:
        return key
    end = key.find("}", start + 1)
    if end == -1 or end == start + 1:
        return key
    return key[start + 1:end]


def key_slot(key: str) -> int:
    return crc16(hash_tag(key).encode("utf-8")) % 16384


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------

class ReadTimedOut(Exception):
    """The per-read deadline (covering every redirect) was exceeded."""


class ProtocolError(Exception):
    pass


class RespError:
    """An error reply from Redis ('-...')."""

    __slots__ = ("message",)

    def __init__(self, message: str):
        self.message = message

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"RespError({self.message!r})"


# ---------------------------------------------------------------------------
# Node connection
# ---------------------------------------------------------------------------

def encode_command(*args) -> bytes:
    out = [b"*%d\r\n" % len(args)]
    for arg in args:
        if isinstance(arg, bytes):
            data = arg
        else:
            data = str(arg).encode("utf-8")
        out.append(b"$%d\r\n%s\r\n" % (len(data), data))
    return b"".join(out)


def _read_reply(stream) -> object:
    line = stream.readline()
    if not line:
        raise ProtocolError("connection closed by Redis")
    kind, payload = line[:1], line[1:-2]
    if kind == b"+":
        return payload.decode("utf-8")
    if kind == b"-":
        return RespError(payload.decode("utf-8", "replace"))
    if kind == b":":
        return int(payload)
    if kind == b"$":
        length = int(payload)
        if length == -1:
            return None
        data = stream.read(length)
        tail = stream.read(2)
        if len(data) != length or tail != b"\r\n":
            raise ProtocolError("truncated bulk reply")
        return data
    if kind == b"*":
        count = int(payload)
        if count == -1:
            return None
        return [_read_reply(stream) for _ in range(count)]
    raise ProtocolError(f"unexpected RESP byte {kind!r}")


class NodeConnection:
    """A single TCP connection to one cluster node.

    Every send/read is bounded by the caller-supplied deadline so redirects
    cannot reset the clock.
    """

    def __init__(self, host: str, port: int, deadline: float):
        self.host = host
        self.port = port
        self.deadline = deadline
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ReadTimedOut()
        try:
            self._sock = socket.create_connection((host, port), timeout=remaining)
        except socket.timeout as exc:
            raise ReadTimedOut() from exc
        self._stream = self._sock.makefile("rb")

    def _remaining(self) -> float:
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise ReadTimedOut()
        return remaining

    def command(self, *args) -> object:
        payload = encode_command(*args)
        try:
            self._sock.settimeout(self._remaining())
            self._sock.sendall(payload)
            self._sock.settimeout(self._remaining())
            return _read_reply(self._stream)
        except socket.timeout as exc:
            raise ReadTimedOut() from exc
        except OSError as exc:
            raise ProtocolError(f"connection to {self.host}:{self.port} failed: {exc}") from exc

    def commands(self, *command_args) -> list:
        """Send several commands in one write, then read every reply.

        Used to put `ASKING` and the original `GET` on the wire back to back
        on the same connection.
        """
        payload = b"".join(encode_command(*args) for args in command_args)
        try:
            self._sock.settimeout(self._remaining())
            self._sock.sendall(payload)
            replies = []
            for _ in command_args:
                self._sock.settimeout(self._remaining())
                replies.append(_read_reply(self._stream))
            return replies
        except socket.timeout as exc:
            raise ReadTimedOut() from exc
        except OSError as exc:
            raise ProtocolError(f"connection to {self.host}:{self.port} failed: {exc}") from exc

    def close(self) -> None:
        try:
            self._stream.close()
        finally:
            self._sock.close()
