import 'dart:typed_data';

import '../frame/frame_codec.dart';
import '../errors/framer_exceptions.dart';
import '../buffer/ring_buffer.dart';
import '../util/empty_bytes.dart';

/// A parsed WebSocket frame (RFC 6455 framing layer).
///
/// This is a *frame* parser (not a full WebSocket implementation/handshake).
final class WebSocketFrame {
  WebSocketFrame({
    required this.fin,
    required this.opcode,
    required this.masked,
    required this.payload,
  });

  final bool fin;
  final int opcode;
  final bool masked;
  final Uint8List payload;

  // Common opcodes (RFC 6455).
  static const int opcodeContinuation = 0x0;
  static const int opcodeText = 0x1;
  static const int opcodeBinary = 0x2;
  static const int opcodeClose = 0x8;
  static const int opcodePing = 0x9;
  static const int opcodePong = 0xA;

  bool get isControl => opcode >= 0x8;
  bool get isData => opcode < 0x8;

  @override
  String toString() =>
      'WebSocketFrame(fin=$fin, opcode=0x${opcode.toRadixString(16)}, '
      'masked=$masked, payloadLen=${payload.length})';
}

final class WebSocketFrameCodec implements FrameCodec<WebSocketFrame> {
  WebSocketFrameCodec({
    this.maxFrameSize = 1 << 20,
    this.requireMask = false,
    this.allowFragmented = true,
  }) {
    if (maxFrameSize <= 0) {
      throw ArgumentError.value(maxFrameSize, 'maxFrameSize', 'Must be > 0.');
    }
  }

  final int maxFrameSize;
  final bool requireMask;
  final bool allowFragmented;

  bool _inProgress = false;

  bool _fin = false;
  int _opcode = 0;
  bool _masked = false;

  int _payloadLen = 0;
  int _mask0 = 0, _mask1 = 0, _mask2 = 0, _mask3 = 0;

  Uint8List? _payload;
  int _off = 0;

  @override
  bool get hasPending => _inProgress;

  @override
  WebSocketFrame? tryDecode(RingBuffer rb) {
    if (!_inProgress) {
      final header = _tryParseHeader(rb);
      if (header == null) return null;

      final (
        fin,
        opcode,
        masked,
        payloadLen,
        mask0,
        mask1,
        mask2,
        mask3,
        headerLen,
      ) = header;

      rb.advanceRead(headerLen);

      _fin = fin;
      _opcode = opcode;
      _masked = masked;

      if (payloadLen == 0) {
        return WebSocketFrame(
          fin: fin,
          opcode: opcode,
          masked: masked,
          payload: emptyBytes,
        );
      }

      _payloadLen = payloadLen;
      _mask0 = mask0;
      _mask1 = mask1;
      _mask2 = mask2;
      _mask3 = mask3;

      _payload = Uint8List(payloadLen);
      _off = 0;
      _inProgress = true;
    }

    final payload = _payload!;
    if (_off < _payloadLen) {
      final available = rb.length;
      if (available == 0) return null;

      final toCopy =
          available < (_payloadLen - _off) ? available : (_payloadLen - _off);

      final start = _off;
      final got = rb.read(payload, _off, toCopy);
      assert(got == toCopy);
      _off += toCopy;

      if (_masked) {
        _unmaskRange(payload, start, toCopy);
      }

      if (_off < _payloadLen) return null;
    }

    final out = WebSocketFrame(
      fin: _fin,
      opcode: _opcode,
      masked: _masked,
      payload: payload,
    );
    _reset();
    return out;
  }

  void _reset() {
    _inProgress = false;
    _fin = false;
    _opcode = 0;
    _masked = false;
    _payloadLen = 0;
    _mask0 = 0;
    _mask1 = 0;
    _mask2 = 0;
    _mask3 = 0;
    _payload = null;
    _off = 0;
  }

  void _unmaskRange(Uint8List payload, int start, int count) {
    for (int i = 0; i < count; i++) {
      final p = start + i;
      final k = (p & 3);
      final mask = switch (k) {
        0 => _mask0,
        1 => _mask1,
        2 => _mask2,
        _ => _mask3,
      };
      payload[p] ^= mask;
    }
  }

  (
    bool fin,
    int opcode,
    bool masked,
    int payloadLen,
    int mask0,
    int mask1,
    int mask2,
    int mask3,
    int headerLen,
  )? _tryParseHeader(RingBuffer rb) {
    if (rb.length < 2) return null;

    final b0 = rb.peekAt(0);
    final b1 = rb.peekAt(1);

    final fin = (b0 & 0x80) != 0;
    final rsv = b0 & 0x70;
    final opcode = b0 & 0x0F;

    // Reject reserved/unknown opcodes early.
    final bool isKnownOpcode = opcode == WebSocketFrame.opcodeContinuation ||
        opcode == WebSocketFrame.opcodeText ||
        opcode == WebSocketFrame.opcodeBinary ||
        opcode == WebSocketFrame.opcodeClose ||
        opcode == WebSocketFrame.opcodePing ||
        opcode == WebSocketFrame.opcodePong;
    if (!isKnownOpcode) {
      throw MalformedFrameException(
        'WebSocket reserved/unknown opcode 0x${opcode.toRadixString(16)}.',
      );
    }

    if (rsv != 0) {
      throw const MalformedFrameException(
        'WebSocket RSV bits set (extensions not supported).',
      );
    }
    if (!allowFragmented) {
      if (!fin || opcode == WebSocketFrame.opcodeContinuation) {
        throw const MalformedFrameException(
          'Fragmented frames not allowed by codec configuration.',
        );
      }
    }

    final masked = (b1 & 0x80) != 0;
    if (requireMask && !masked) {
      throw const MalformedFrameException(
          'Expected masked frame but mask bit was not set.');
    }

    final len7 = b1 & 0x7F;

    final extLenBytes = switch (len7) { 126 => 2, 127 => 8, _ => 0 };
    final maskBytes = masked ? 4 : 0;
    final headerLen = 2 + extLenBytes + maskBytes;

    if (rb.length < headerLen) return null;

    int payloadLen;
    var cursor = 2;

    if (len7 <= 125) {
      payloadLen = len7;
    } else if (len7 == 126) {
      final hi = rb.peekAt(cursor);
      final lo = rb.peekAt(cursor + 1);
      payloadLen = (hi << 8) | lo;
      cursor += 2;
    } else {
      final b2 = rb.peekAt(cursor);
      if ((b2 & 0x80) != 0) {
        throw const MalformedFrameException(
          'Invalid 64-bit payload length (MSB set).',
        );
      }
      int v = 0;
      for (int i = 0; i < 8; i++) {
        v = (v << 8) | rb.peekAt(cursor + i);
      }
      cursor += 8;
      payloadLen = v;
    }

    if (payloadLen > maxFrameSize) {
      throw FrameTooLargeException(
        'WebSocket payloadLen $payloadLen exceeds maxFrameSize ($maxFrameSize).',
      );
    }

    final isControl = opcode >= 0x8;
    if (isControl) {
      if (!fin) {
        throw const MalformedFrameException(
            'Control frames must not be fragmented (FIN=1).');
      }
      if (payloadLen > 125) {
        throw const MalformedFrameException(
          'Control frame payload must be <= 125.',
        );
      }
    }

    // Close frames: payload must be empty or at least 2 bytes (status code).
    if (opcode == WebSocketFrame.opcodeClose && payloadLen == 1) {
      throw const MalformedFrameException(
        'Invalid close frame: payload length 1 is not allowed.',
      );
    }

    int mask0 = 0, mask1 = 0, mask2 = 0, mask3 = 0;
    if (masked) {
      mask0 = rb.peekAt(cursor);
      mask1 = rb.peekAt(cursor + 1);
      mask2 = rb.peekAt(cursor + 2);
      mask3 = rb.peekAt(cursor + 3);
    }

    return (
      fin,
      opcode,
      masked,
      payloadLen,
      mask0,
      mask1,
      mask2,
      mask3,
      headerLen,
    );
  }
}
