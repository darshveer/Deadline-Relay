"""Binary wire framing protocol (28-byte frame header, 16-byte ACK)."""

import struct
from collections import namedtuple

MAGIC_BYTES = 0xD058

MSG_TYPE_ALERT = 0x01
MSG_TYPE_TELEMETRY = 0x02
MSG_TYPE_BULK = 0x03
MSG_TYPE_ACK = 0x0A
MSG_TYPE_PROBE = 0x0B

TIER_NONE = 0
TIER_CRITICAL = 1  # 100 ms relative TTL budget
TIER_WARNING = 2   # 500 ms relative TTL budget
TIER_NOTICE = 3    # 2000 ms relative TTL budget

TIER_TTL_MS = {
    TIER_CRITICAL: 100,
    TIER_WARNING: 500,
    TIER_NOTICE: 2000,
}
# Backwards-compatible alias for tests/importers
TIER_DEADLINE_MS = TIER_TTL_MS

MAX_PAYLOAD_LEN = 16 * 1024 * 1024  # Sanity cap against corrupted length fields

# Big-Endian network byte order:
# 28B header: magic(H), type(B), tier(B), id(I), ts_ms(Q), ttl_ms(I), offset(I), len(I)
# Note: ttl_ms is a relative budget in ms (0 for non-deadline traffic) to avoid 32-bit uptime overflow (>49.7 days).
HEADER_FMT = ">HBBIQIII"
FRAME_HEADER_SIZE = struct.calcsize(HEADER_FMT)

# 16B ACK: magic(H), type(B), traffic_class(B), ack_seq(I), recv_ts_ms(Q)
ACK_FMT = ">HBBIQ"
ACK_SIZE = struct.calcsize(ACK_FMT)

FrameHeader = namedtuple(
    "FrameHeader",
    "magic_bytes msg_type severity_tier msg_id timestamp_ms ttl_ms chunk_offset payload_len",
)
AckPacket = namedtuple(
    "AckPacket",
    "magic_bytes msg_type traffic_class ack_seq recv_timestamp_ms",
)


def pack_frame(msg_type, msg_id, timestamp_ms, payload, severity_tier=TIER_NONE, ttl_ms=0, chunk_offset=0):
    hdr = struct.pack(
        HEADER_FMT,
        MAGIC_BYTES,
        msg_type,
        severity_tier,
        msg_id,
        timestamp_ms,
        ttl_ms,
        chunk_offset,
        len(payload),
    )
    return hdr + payload


def unpack_header(buf):
    if len(buf) < FRAME_HEADER_SIZE:
        raise ValueError(f"Short header: {len(buf)} < {FRAME_HEADER_SIZE}")
    return FrameHeader(*struct.unpack_from(HEADER_FMT, buf, 0))


def pack_ack(ack_seq, recv_timestamp_ms, traffic_class=0):
    return struct.pack(ACK_FMT, MAGIC_BYTES, MSG_TYPE_ACK, traffic_class, ack_seq, recv_timestamp_ms)


def unpack_ack(buf):
    if len(buf) < ACK_SIZE:
        raise ValueError(f"Short ACK: {len(buf)} < {ACK_SIZE}")
    return AckPacket(*struct.unpack_from(ACK_FMT, buf, 0))


class StreamParser:
    """Reassembles partial TCP reads into complete frames or ACK packets."""

    def __init__(self, is_ack_stream=False):
        self.buf = bytearray()
        self.is_ack_stream = is_ack_stream
        self.bytes_corrupted = 0
        self.frames_parsed = 0
        self._magic = bytes([(MAGIC_BYTES >> 8) & 0xFF, MAGIC_BYTES & 0xFF])

    def feed(self, data):
        if not data:
            return []
        self.buf.extend(data)
        out = []
        min_len = ACK_SIZE if self.is_ack_stream else FRAME_HEADER_SIZE

        while len(self.buf) >= min_len:
            # Resync to 0xD058 preamble if stream has noise
            if self.buf[:2] != self._magic:
                idx = self.buf.find(self._magic, 1)
                if idx == -1:
                    self.bytes_corrupted += len(self.buf) - 1
                    del self.buf[:-1]
                    break
                self.bytes_corrupted += idx
                del self.buf[:idx]
                continue

            msg_type = self.buf[2]
            if self.is_ack_stream or msg_type == MSG_TYPE_ACK:
                if self.is_ack_stream and msg_type != MSG_TYPE_ACK:
                    self.bytes_corrupted += 2
                    del self.buf[:2]
                    continue
                if len(self.buf) < ACK_SIZE:
                    break
                out.append(unpack_ack(self.buf[:ACK_SIZE]))
                del self.buf[:ACK_SIZE]
                self.frames_parsed += 1
            else:
                if len(self.buf) < FRAME_HEADER_SIZE:
                    break
                hdr = unpack_header(self.buf[:FRAME_HEADER_SIZE])
                if hdr.payload_len > MAX_PAYLOAD_LEN:
                    self.bytes_corrupted += 2
                    del self.buf[:2]
                    continue
                total = FRAME_HEADER_SIZE + hdr.payload_len
                if len(self.buf) < total:
                    break
                payload = bytes(self.buf[FRAME_HEADER_SIZE:total])
                del self.buf[:total]
                self.frames_parsed += 1
                out.append((hdr, payload))

        return out
