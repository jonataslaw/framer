import 'dart:math' as math;
import 'dart:typed_data';

import '../errors/framer_exceptions.dart';
import '../buffer/ring_buffer.dart';
import 'empty_bytes.dart';

final class ByteAccumulator {
  ByteAccumulator({required this.maxLength, int initialCapacity = 256})
      : _buf = Uint8List(initialCapacity < 1 ? 1 : initialCapacity);

  final int maxLength;

  Uint8List _buf;
  int _len = 0;

  int get length => _len;
  bool get isEmpty => _len == 0;

  void clear() => _len = 0;

  void addByte(int byte) {
    _ensureCapacity(_len + 1);
    _buf[_len++] = byte;
  }

  void addFromRing(RingBuffer rb, int count) {
    if (count < 0) throw RangeError.value(count, 'count', 'Must be >= 0.');
    if (count == 0) return;
    _ensureCapacity(_len + count);
    final got = rb.read(_buf, _len, count);
    assert(got == count);
    _len += count;
  }

  Uint8List takeBytes() {
    final int n = _len;
    if (n == 0) return emptyBytes;

    // If the internal buffer is fully utilized and large, detach it to avoid a
    // copy (best-effort move semantics).
    if (n == _buf.length && n >= 4096) {
      final out = _buf;
      _buf = Uint8List(math.min(256, maxLength));
      _len = 0;
      return out;
    }

    final out = Uint8List(n);
    out.setRange(0, n, _buf, 0);
    _len = 0;
    return out;
  }

  void _ensureCapacity(int needed) {
    if (needed > maxLength) {
      throw FrameTooLargeException(
          'Frame exceeds max allowed length ($maxLength).');
    }
    if (needed <= _buf.length) return;

    var cap = _buf.length;
    while (cap < needed) {
      cap <<= 1;
    }
    if (cap > maxLength) cap = maxLength;

    final next = Uint8List(cap);
    next.setRange(0, _len, _buf, 0);
    _buf = next;
  }
}
