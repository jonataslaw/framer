import 'dart:typed_data';

import '../buffer/ring_buffer.dart';
import '../errors/framer_exceptions.dart';
import '../frame/frame_borrowed_view.dart';
import '../frame/frame_codec.dart';
import '../util/byte_accumulator.dart';
import '../util/empty_bytes.dart';

/// Frames bytes separated by a single delimiter byte.
///
/// The delimiter is consumed but not included in the returned frame.
///
/// Use [maxFrameSize] as a DoS guard.
final class DelimiterCodec implements BorrowedBytesCodec {
  DelimiterCodec(
    this.delimiter, {
    this.maxFrameSize = 1 << 20,
  }) : _acc = ByteAccumulator(maxLength: maxFrameSize) {
    if (delimiter < 0 || delimiter > 255) {
      throw RangeError.range(delimiter, 0, 255, 'delimiter');
    }
    if (maxFrameSize <= 0) {
      throw ArgumentError.value(maxFrameSize, 'maxFrameSize', 'Must be > 0.');
    }
  }

  final int delimiter;
  final int maxFrameSize;

  final ByteAccumulator _acc;

  int _scanOffset = 0;

  @override
  bool get hasPending => !_acc.isEmpty;

  @override
  Uint8List? tryDecode(RingBuffer rb) {
    final idx = rb.indexOfFrom(delimiter, _scanOffset);
    if (idx >= 0) {
      _scanOffset = 0;
      // NOTE: enforce maxFrameSize even when we never spilled into _acc.
      final int totalLen = _acc.length + idx;
      if (totalLen > maxFrameSize) {
        final hex = delimiter.toRadixString(16).padLeft(2, '0');
        throw FrameTooLargeException(
          'Delimiter-framed message exceeded maxFrameSize ($maxFrameSize): '
          'found delimiter 0x$hex after $totalLen bytes.',
        );
      }
      if (_acc.isEmpty) {
        if (idx == 0) {
          rb.advanceRead(1);
          return emptyBytes;
        }
        final out = Uint8List(idx);
        if (idx != 0) {
          final got = rb.read(out, 0, idx);
          assert(got == idx);
        }
        rb.advanceRead(1);
        return out;
      } else {
        if (idx != 0) _acc.addFromRing(rb, idx);
        rb.advanceRead(1);
        return _acc.takeBytes();
      }
    }

    final int buffered = rb.length;
    if (buffered == 0) return null;

    // We scanned all currently buffered bytes and found no delimiter.
    _scanOffset = buffered;

    if (_acc.length + buffered > maxFrameSize) {
      final hex = delimiter.toRadixString(16).padLeft(2, '0');
      throw FrameTooLargeException(
        'Delimiter-framed message exceeded maxFrameSize ($maxFrameSize) '
        'without finding delimiter 0x$hex.',
      );
    }

    if (rb.isFull) {
      _acc.addFromRing(rb, buffered);
      _scanOffset = 0;
    }

    return null;
  }

  @override
  FrameBorrowedView? tryDecodeBorrowed(RingBuffer rb) {
    final idx = rb.indexOfFrom(delimiter, _scanOffset);
    if (idx >= 0) {
      _scanOffset = 0;
      // NOTE: enforce maxFrameSize even when we never spilled into _acc.
      final int totalLen = _acc.length + idx;
      if (totalLen > maxFrameSize) {
        final hex = delimiter.toRadixString(16).padLeft(2, '0');
        throw FrameTooLargeException(
          'Delimiter-framed message exceeded maxFrameSize ($maxFrameSize): '
          'found delimiter 0x$hex after $totalLen bytes.',
        );
      }

      if (_acc.isEmpty) {
        if (idx == 0) {
          rb.advanceRead(1);
          return FrameBorrowedView.owned(emptyBytes);
        }

        // Zero-copy: build a view from ring internals without allocating
        // typed-data sublist views on the hot path.
        final buf = rb.storageUnsafe;
        final head = rb.headIndex;
        final span1Len = rb.readableContiguousLength;

        FrameBorrowedView out;
        if (idx <= span1Len) {
          out = FrameBorrowedView.borrowedSegments(buf, head, idx);
        } else {
          final n2 = idx - span1Len;
          out = FrameBorrowedView.borrowedSegments(
            buf,
            head,
            span1Len,
            buf,
            0,
            n2,
          );
        }

        rb.advanceRead(idx + 1); // consume frame + delimiter
        return out;
      }

      // We already spilled into the accumulator => materialize owned bytes.
      if (idx != 0) _acc.addFromRing(rb, idx);
      rb.advanceRead(1);
      return FrameBorrowedView.owned(_acc.takeBytes());
    }

    final int buffered = rb.length;
    if (buffered == 0) return null;

    // We scanned all currently buffered bytes and found no delimiter.
    _scanOffset = buffered;

    if (_acc.length + buffered > maxFrameSize) {
      final hex = delimiter.toRadixString(16).padLeft(2, '0');
      throw FrameTooLargeException(
        'Delimiter-framed message exceeded maxFrameSize ($maxFrameSize) '
        'without finding delimiter 0x$hex.',
      );
    }

    if (rb.isFull) {
      _acc.addFromRing(rb, buffered);
      _scanOffset = 0;
    }

    return null;
  }
}
