import 'dart:async';
import 'dart:math' as math;
import 'dart:typed_data';

import '../util/empty_bytes.dart';
import 'ring_buffer.dart';

final class ByteStreamReader {
  ByteStreamReader(
    Stream<List<int>> source, {
    int capacity = 64 * 1024,
    int maxBuffered = 1 << 20, // DoS guard for convenience reads
  })  : _maxBuffered = maxBuffered,
        _rb = RingBuffer(capacity),
        _it = StreamIterator<List<int>>(source) {
    if (maxBuffered <= 0) {
      throw ArgumentError.value(maxBuffered, 'maxBuffered', 'Must be > 0.');
    }
  }

  final int _maxBuffered;
  final RingBuffer _rb;
  final StreamIterator<List<int>> _it;

  bool _eof = false;

  Uint8List? _pending;
  int _pendingOffset = 0;

  /// Actual ring capacity (may be larger than the requested value due to
  /// [RingBuffer] normalization to a power-of-two minimum).
  int get capacity => _rb.capacity;
  int get maxBuffered => _maxBuffered;

  /// The underlying ring buffer (advanced use).
  ///
  /// Most users should prefer [Stream.decodeFrames], [Stream.decodeFramesPush],
  /// [Stream.decodeFramesInto], or [Framer].
  RingBuffer get buffer => _rb;

  // Sync parse surface (thin wrappers)
  Uint8List get span1 => _rb.readableSpan;
  Uint8List get span2 => _rb.readableSpan2;
  int get length => _rb.length;

  @pragma('vm:prefer-inline')
  void advance(int n) => _rb.advanceRead(n);

  /// Cancel the underlying stream subscription.
  Future<void> cancel() => _it.cancel();

  /// Ensure at least [minBytes] are readable, or return false on EOF.
  ///
  /// Contract:
  /// - Throws if [minBytes] > [capacity].
  /// - Returns `false` only when the stream has ended and the buffer has fewer
  ///   than [minBytes] bytes available.
  Future<bool> fill(int minBytes) async {
    if (minBytes < 0) {
      throw RangeError.value(minBytes, 'minBytes', 'Must be >= 0.');
    }
    if (minBytes == 0) return true;
    final int cap = _rb.capacity;
    if (minBytes > cap) {
      throw RangeError.range(minBytes, 0, cap, 'minBytes');
    }
    if (_rb.length >= minBytes) return true;
    if (_eof) return false;

    while (_rb.length < minBytes) {
      // 1) Flush pending remainder first (no await).
      if (_pending != null) {
        _flushPendingIntoRing();
        if (_rb.length >= minBytes) break;
      }

      if (_eof) break;

      // 2) Pull next chunk.
      final bool hasNext = await _it.moveNext();
      if (!hasNext) {
        _eof = true;
        break;
      }

      final chunk = _it.current;
      final Uint8List bytes =
          chunk is Uint8List ? chunk : Uint8List.fromList(chunk);

      if (bytes.isEmpty) continue;

      _pending = bytes;
      _pendingOffset = 0;
      _flushPendingIntoRing();
    }

    return _rb.length >= minBytes;
  }

  @pragma('vm:prefer-inline')
  void _flushPendingIntoRing() {
    final pending = _pending;
    if (pending == null) return;

    final int remaining = pending.length - _pendingOffset;
    assert(remaining > 0);

    final int wrote = _rb.write(
      pending,
      _pendingOffset,
      remaining,
    );
    _pendingOffset += wrote;

    if (_pendingOffset >= pending.length) {
      _pending = null;
      _pendingOffset = 0;
    }
  }

  // ---------------------------
  // Sync try-reads (no allocation, no await)
  // ---------------------------

  int? tryReadUint8() {
    if (_rb.length < 1) return null;
    final s1 = _rb.readableSpan;
    final v = s1[0];
    _rb.advanceRead(1);
    return v;
  }

  int? tryReadUint16BE() {
    if (_rb.length < 2) return null;
    final s1 = _rb.readableSpan;
    if (s1.length >= 2) {
      final v = (s1[0] << 8) | s1[1];
      _rb.advanceRead(2);
      return v;
    }
    final s2 = _rb.readableSpan2;
    final b0 = s1[0];
    final b1 = s2[0];
    _rb.advanceRead(2);
    return (b0 << 8) | b1;
  }

  int? tryReadUint32BE() {
    if (_rb.length < 4) return null;
    final s1 = _rb.readableSpan;
    if (s1.length >= 4) {
      final v = (s1[0] << 24) | (s1[1] << 16) | (s1[2] << 8) | (s1[3]);
      _rb.advanceRead(4);
      return v;
    }
    final s2 = _rb.readableSpan2;
    final int a = s1.length;
    int b0, b1, b2, b3;
    if (a == 1) {
      b0 = s1[0];
      b1 = s2[0];
      b2 = s2[1];
      b3 = s2[2];
    } else if (a == 2) {
      b0 = s1[0];
      b1 = s1[1];
      b2 = s2[0];
      b3 = s2[1];
    } else {
      b0 = s1[0];
      b1 = s1[1];
      b2 = s1[2];
      b3 = s2[0];
    }
    _rb.advanceRead(4);
    return (b0 << 24) | (b1 << 16) | (b2 << 8) | b3;
  }

  /// Protobuf-style unsigned varint32.
  /// Returns null if incomplete; throws FormatException if malformed/too long.
  int? tryReadVarint32() {
    final int n = _rb.length;
    if (n == 0) return null;

    int value = 0;
    int shift = 0;

    for (int i = 0; i < 5; i++) {
      if (i >= n) return null;
      final int b = _rb.peekAt(i);
      // For a uint32 varint, the 5th byte may only carry 4 bits of payload.
      if (i == 4 && (b & 0xF0) != 0) {
        throw const FormatException('Invalid varint32: exceeds 32 bits.');
      }
      value |= (b & 0x7F) << shift;
      if ((b & 0x80) == 0) {
        _rb.advanceRead(i + 1);
        return value;
      }
      shift += 7;
    }
    throw const FormatException('Invalid varint32: more than 5 bytes.');
  }

  // ---------------------------
  // Convenience reads (allocate owned output)
  // ---------------------------

  /// Reads exactly [n] bytes or throws StateError on EOF.
  Future<Uint8List> readExact(int n) async {
    if (n < 0) throw RangeError.value(n, 'n', 'Must be >= 0.');
    if (n > _maxBuffered) {
      throw StateError(
        'readExact($n) exceeds maxBuffered ($_maxBuffered). '
        'Increase maxBuffered or enforce a maxFrameSize in your codec.',
      );
    }
    if (n == 0) return emptyBytes;

    final out = Uint8List(n);
    int off = 0;

    while (off < n) {
      if (_rb.isEmpty) {
        final ok = await fill(1);
        if (!ok) {
          throw StateError('EOF while reading $n bytes (got $off).');
        }
      }
      final got = _rb.read(out, off, n - off);
      off += got;
    }
    return out;
  }

  /// Reads bytes up to (but not including) [delimiter], consuming the delimiter.
  ///
  /// - If delimiter is found: returns the bytes before it.
  /// - If EOF occurs before delimiter:
  ///   - returns remaining buffered bytes (consuming them) if any,
  ///   - otherwise returns null.
  ///
  /// This is a convenience API; for high-performance framing prefer a codec.
  Future<Uint8List?> readUntilByte(int delimiter) async {
    if (delimiter < 0 || delimiter > 255) {
      throw RangeError.range(delimiter, 0, 255, 'delimiter');
    }

    final chunks = <Uint8List>[];
    var total = 0;

    while (true) {
      final idx = _rb.indexOf(delimiter);
      if (idx >= 0) {
        final int before = idx;

        // Enforce maxBuffered even when the delimiter is found before the ring
        // buffer ever becomes full (capacity may be > maxBuffered).
        if (total + before > _maxBuffered) {
          throw StateError(
            'readUntilByte found delimiter after ${total + before} bytes, '
            'which exceeds maxBuffered ($_maxBuffered).',
          );
        }

        if (before != 0) {
          final part = Uint8List(before);
          _rb.read(part, 0, before);
          chunks.add(part);
          total += before;
        }
        _rb.advanceRead(1); // consume delimiter

        if (chunks.isEmpty) return emptyBytes;
        if (chunks.length == 1) return chunks[0];

        final out = Uint8List(total);
        var off = 0;
        for (final c in chunks) {
          out.setRange(off, off + c.length, c);
          off += c.length;
        }
        return out;
      }

      if (_eof) {
        if (_rb.isEmpty && chunks.isEmpty) return null;

        final remaining = _rb.length;
        if (remaining != 0) {
          if (total + remaining > _maxBuffered) {
            throw StateError(
              'readUntilByte exceeded maxBuffered ($_maxBuffered) at EOF.',
            );
          }
          final part = Uint8List(remaining);
          _rb.read(part, 0, remaining);
          chunks.add(part);
          total += remaining;
        }

        if (chunks.isEmpty) return null;
        if (chunks.length == 1) return chunks[0];

        final out = Uint8List(total);
        var off = 0;
        for (final c in chunks) {
          out.setRange(off, off + c.length, c);
          off += c.length;
        }
        return out;
      }

      if (_rb.isFull) {
        final n = _rb.length;
        if (total + n > _maxBuffered) {
          throw StateError(
            'readUntilByte exceeded maxBuffered ($_maxBuffered) '
            'without finding delimiter.',
          );
        }
        final part = Uint8List(n);
        _rb.read(part, 0, n);
        chunks.add(part);
        total += n;
        continue;
      }

      final desired = math.min(_rb.capacity, _rb.length + 1);
      final ok = await fill(desired);
      if (!ok) {
        continue;
      }
    }
  }
}
