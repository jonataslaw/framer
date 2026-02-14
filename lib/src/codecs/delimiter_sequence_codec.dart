import 'dart:typed_data';

import '../buffer/ring_buffer.dart';
import '../errors/framer_exceptions.dart';
import '../frame/frame_codec.dart';
import '../util/byte_accumulator.dart';
import '../util/empty_bytes.dart';

/// Frames bytes separated by a delimiter byte sequence.
///
/// The delimiter is consumed but not included in the returned frame.
///
/// This is useful for multi-byte sentinels like `\r\n\r\n` (header blocks),
/// multipart boundaries, or custom protocol markers.
///
/// Notes:
/// - [delimiter] must be non-empty.
/// - For best results, ensure `capacity >= delimiter.length`.
/// - [maxFrameSize] is a DoS guard (excludes the delimiter).
final class DelimiterSequenceCodec implements FrameCodec<Uint8List> {
  DelimiterSequenceCodec(
    List<int> delimiter, {
    this.maxFrameSize = 1 << 20,
  })  : _delimiter = Uint8List.fromList(delimiter),
        _acc = ByteAccumulator(maxLength: maxFrameSize) {
    if (_delimiter.isEmpty) {
      throw ArgumentError.value(delimiter, 'delimiter', 'Must not be empty.');
    }
    if (maxFrameSize <= 0) {
      throw ArgumentError.value(maxFrameSize, 'maxFrameSize', 'Must be > 0.');
    }
  }

  final Uint8List _delimiter;
  final int maxFrameSize;
  final ByteAccumulator _acc;

  bool _checkedCapacity = false;
  int _scanOffset = 0;

  @override
  bool get hasPending => !_acc.isEmpty;

  @override
  Uint8List? tryDecode(RingBuffer rb) {
    if (!_checkedCapacity) {
      _checkedCapacity = true;
      if (_delimiter.length > rb.capacity) {
        throw StateError(
          'DelimiterSequenceCodec delimiter length (${_delimiter.length}) '
          'exceeds RingBuffer capacity (${rb.capacity}). '
          'Increase capacity to at least ${_delimiter.length}.',
        );
      }
    }

    final idx = _indexOfDelimiterFrom(rb, _scanOffset);
    if (idx >= 0) {
      _scanOffset = 0;

      final int totalLen = _acc.length + idx;
      if (totalLen > maxFrameSize) {
        throw FrameTooLargeException(
          'Delimiter-sequence framed message exceeded maxFrameSize '
          '($maxFrameSize): found delimiter after $totalLen bytes.',
        );
      }

      if (_acc.isEmpty) {
        if (idx == 0) {
          rb.advanceRead(_delimiter.length);
          return emptyBytes;
        }
        final out = Uint8List(idx);
        final got = rb.read(out, 0, idx);
        assert(got == idx);
        rb.advanceRead(_delimiter.length);
        return out;
      } else {
        if (idx != 0) _acc.addFromRing(rb, idx);
        rb.advanceRead(_delimiter.length);
        return _acc.takeBytes();
      }
    }

    final int buffered = rb.length;
    if (buffered == 0) return null;

    // Keep the final delimiter.length-1 bytes eligible for re-scan on the next
    // call, to detect delimiters split across chunks.
    final keepForNextScan = _delimiter.length - 1;
    _scanOffset = buffered > keepForNextScan ? buffered - keepForNextScan : 0;

    final potential = _trailingPotentialDelimiterPrefix(rb);
    final effectiveBuffered = buffered - potential;

    if (_acc.length + effectiveBuffered > maxFrameSize) {
      throw FrameTooLargeException(
        'Delimiter-sequence framed message exceeded maxFrameSize ($maxFrameSize) '
        'without finding the delimiter.',
      );
    }

    if (rb.isFull) {
      // Make progress by draining buffered bytes into the accumulator, but keep
      // a potential delimiter prefix in the ring so it can be completed later.
      final n = buffered - potential;
      if (n != 0) {
        _acc.addFromRing(rb, n);
      }
      _scanOffset = 0;
    }

    return null;
  }

  int _indexOfDelimiterFrom(RingBuffer rb, int start) {
    final int size = rb.length;
    if (start < 0 || start > size) return -1;
    if (start == size) return -1;

    final int m = _delimiter.length;
    if (m > size - start) return -1;

    final int firstByte = _delimiter[0];
    var i = rb.indexOfFrom(firstByte, start);
    while (i >= 0) {
      if (i + m > size) return -1;
      var ok = true;
      for (var j = 1; j < m; j++) {
        if (rb.peekAt(i + j) != _delimiter[j]) {
          ok = false;
          break;
        }
      }
      if (ok) return i;
      i = rb.indexOfFrom(firstByte, i + 1);
    }
    return -1;
  }

  int _trailingPotentialDelimiterPrefix(RingBuffer rb) {
    final int n = rb.length;
    final int m = _delimiter.length;
    final int maxK = n < (m - 1) ? n : (m - 1);
    for (var k = maxK; k >= 1; k--) {
      var ok = true;
      final start = n - k;
      for (var i = 0; i < k; i++) {
        if (rb.peekAt(start + i) != _delimiter[i]) {
          ok = false;
          break;
        }
      }
      if (ok) return k;
    }
    return 0;
  }
}
