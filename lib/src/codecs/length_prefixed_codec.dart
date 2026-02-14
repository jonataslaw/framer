import 'dart:typed_data';

import '../buffer/ring_buffer.dart';
import '../errors/framer_exceptions.dart';
import '../frame/frame_borrowed_view.dart';
import '../frame/frame_codec.dart';
import '../util/empty_bytes.dart';

/// Decodes length-prefixed frames.
///
/// Supported prefix formats:
/// - [LengthPrefixKind.u32be]: 4-byte big-endian unsigned length.
/// - [LengthPrefixKind.varint32]: protobuf-style unsigned varint32.
///
/// The returned frame is exactly [length] bytes (the prefix is consumed).
/// Use [maxFrameSize] as a DoS guard.
enum LengthPrefixKind { u32be, varint32 }

final class LengthPrefixedCodec implements BorrowedBytesCodec {
  LengthPrefixedCodec.u32be({
    this.maxFrameSize = 1 << 20,
  }) : kind = LengthPrefixKind.u32be {
    _validate();
  }

  LengthPrefixedCodec.varint32({
    this.maxFrameSize = 1 << 20,
  }) : kind = LengthPrefixKind.varint32 {
    _validate();
  }

  final LengthPrefixKind kind;
  final int maxFrameSize;

  bool _haveLength = false;
  int _length = 0;

  Uint8List? _payload;
  int _off = 0;

  @override
  bool get hasPending => _haveLength;

  void _validate() {
    if (maxFrameSize <= 0) {
      throw ArgumentError.value(maxFrameSize, 'maxFrameSize', 'Must be > 0.');
    }
  }

  @override
  Uint8List? tryDecode(RingBuffer rb) {
    if (!_haveLength) {
      final parsed = _tryParseLength(rb);
      if (parsed == null) return null;

      final (len, prefixBytes) = parsed;

      if (len > maxFrameSize) {
        throw FrameTooLargeException(
          'Frame length $len exceeds maxFrameSize ($maxFrameSize).',
        );
      }

      rb.advanceRead(prefixBytes);

      if (len == 0) {
        return emptyBytes;
      }

      _length = len;
      _payload = Uint8List(len);
      _off = 0;
      _haveLength = true;
    }

    final payload = _payload!;
    if (_off < _length) {
      final available = rb.length;
      if (available == 0) return null;

      final toCopy =
          available < (_length - _off) ? available : (_length - _off);
      final got = rb.read(payload, _off, toCopy);
      assert(got == toCopy);
      _off += toCopy;

      if (_off < _length) return null;
    }

    final out = _payload!;
    _reset();
    return out;
  }

  @override
  FrameBorrowedView? tryDecodeBorrowed(RingBuffer rb) {
    if (!_haveLength) {
      final parsed = _tryParseLength(rb);
      if (parsed == null) return null;

      final (len, prefixBytes) = parsed;

      if (len > maxFrameSize) {
        throw FrameTooLargeException(
          'Frame length $len exceeds maxFrameSize ($maxFrameSize).',
        );
      }

      rb.advanceRead(prefixBytes);

      if (len == 0) {
        return FrameBorrowedView.owned(emptyBytes);
      }

      _length = len;
      _off = 0;
      _payload = null;
      _haveLength = true;
    }

    final remaining = _length - _off;
    assert(remaining > 0);

    // Fast path: if we haven't started copying and the whole payload is in the
    // ring, return a borrowed view (possibly split across two spans).
    if (_payload == null && _off == 0 && rb.length >= _length) {
      final buf = rb.storageUnsafe;
      final head = rb.headIndex;
      final span1Len = rb.readableContiguousLength;

      FrameBorrowedView out;
      if (_length <= span1Len) {
        out = FrameBorrowedView.borrowedSegments(buf, head, _length);
      } else {
        final n2 = _length - span1Len;
        out = FrameBorrowedView.borrowedSegments(
          buf,
          head,
          span1Len,
          buf,
          0,
          n2,
        );
      }

      rb.advanceRead(_length);
      _reset();
      return out;
    }

    // Otherwise we must materialize an owned payload (partial reads, or payload
    // larger than what we can keep in the ring without spilling).
    _payload ??= Uint8List(_length);

    final payload = _payload!;
    final available = rb.length;
    if (available == 0) return null;

    final toCopy = available < remaining ? available : remaining;
    final got = rb.read(payload, _off, toCopy);
    assert(got == toCopy);
    _off += toCopy;

    if (_off < _length) return null;

    final out = payload;
    _reset();
    return FrameBorrowedView.owned(out);
  }

  void _reset() {
    _haveLength = false;
    _length = 0;
    _payload = null;
    _off = 0;
  }

  (int length, int prefixBytes)? _tryParseLength(RingBuffer rb) {
    switch (kind) {
      case LengthPrefixKind.u32be:
        if (rb.length < 4) return null;
        final b0 = rb.peekAt(0);
        final b1 = rb.peekAt(1);
        final b2 = rb.peekAt(2);
        final b3 = rb.peekAt(3);
        final len = (b0 << 24) | (b1 << 16) | (b2 << 8) | b3;
        return (len, 4);

      case LengthPrefixKind.varint32:
        final n = rb.length;
        if (n == 0) return null;

        int value = 0;
        int shift = 0;

        for (int i = 0; i < 5; i++) {
          if (i >= n) return null;
          final b = rb.peekAt(i);
          // For a uint32 varint, the 5th byte may only carry 4 bits of payload.
          if (i == 4 && (b & 0xF0) != 0) {
            throw const MalformedFrameException(
              'Invalid varint32 length: exceeds 32 bits.',
            );
          }
          value |= (b & 0x7F) << shift;
          if ((b & 0x80) == 0) {
            return (value, i + 1);
          }
          shift += 7;
        }
        throw const MalformedFrameException(
          'Invalid varint32 length: too long.',
        );
    }
  }
}
