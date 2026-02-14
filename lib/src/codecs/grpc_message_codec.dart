import 'dart:typed_data';

import '../frame/frame_codec.dart';
import '../errors/framer_exceptions.dart';
import '../buffer/ring_buffer.dart';
import '../util/empty_bytes.dart';

/// A decoded gRPC message from the transport framing layer.
///
/// gRPC uses a 5-byte header per message:
/// - 1 byte: compression flag (0 or 1)
/// - 4 bytes: big-endian message length
final class GrpcMessage {
  GrpcMessage({
    required this.compressed,
    required this.payload,
  });

  final bool compressed;
  final Uint8List payload;

  @override
  String toString() =>
      'GrpcMessage(compressed=$compressed, payloadLen=${payload.length})';
}

/// Decodes gRPC message framing (5-byte header + payload).
///
/// This codec only parses the framing layer. It does not decompress payloads
/// and does not implement HTTP/2.
final class GrpcMessageCodec implements FrameCodec<GrpcMessage> {
  GrpcMessageCodec({
    this.maxMessageSize = 4 << 20,
  }) {
    if (maxMessageSize <= 0) {
      throw ArgumentError.value(
        maxMessageSize,
        'maxMessageSize',
        'Must be > 0.',
      );
    }
  }

  final int maxMessageSize;

  bool _inProgress = false;
  bool _compressed = false;
  int _length = 0;

  Uint8List? _payload;
  int _off = 0;

  @override
  bool get hasPending => _inProgress;

  @override
  GrpcMessage? tryDecode(RingBuffer rb) {
    if (!_inProgress) {
      if (rb.length < 5) return null;

      final flag = rb.peekAt(0);
      if (flag != 0 && flag != 1) {
        throw MalformedFrameException('Invalid gRPC compression flag: $flag.');
      }

      final b1 = rb.peekAt(1);
      final b2 = rb.peekAt(2);
      final b3 = rb.peekAt(3);
      final b4 = rb.peekAt(4);

      final len = (b1 << 24) | (b2 << 16) | (b3 << 8) | b4;
      if (len < 0) {
        throw const MalformedFrameException('Invalid gRPC message length.');
      }
      if (len > maxMessageSize) {
        throw FrameTooLargeException(
          'gRPC message length $len exceeds maxMessageSize ($maxMessageSize).',
        );
      }

      rb.advanceRead(5);

      _compressed = flag == 1;

      if (len == 0) {
        return GrpcMessage(compressed: _compressed, payload: emptyBytes);
      }

      _length = len;
      _payload = Uint8List(len);
      _off = 0;
      _inProgress = true;
    }

    final payload = _payload!;
    final remaining = _length - _off;
    if (remaining != 0) {
      final available = rb.length;
      if (available == 0) return null;

      final toCopy = available < remaining ? available : remaining;
      final got = rb.read(payload, _off, toCopy);
      assert(got == toCopy);
      _off += toCopy;
      if (_off < _length) return null;
    }

    final out = GrpcMessage(compressed: _compressed, payload: payload);
    _reset();
    return out;
  }

  void _reset() {
    _inProgress = false;
    _compressed = false;
    _length = 0;
    _payload = null;
    _off = 0;
  }
}
