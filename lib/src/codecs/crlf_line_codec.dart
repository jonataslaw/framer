import 'dart:typed_data';

import '../frame/frame_codec.dart';
import '../errors/framer_exceptions.dart';
import '../buffer/ring_buffer.dart';
import '../util/byte_accumulator.dart';
import '../util/empty_bytes.dart';

/// Decodes CRLF-terminated lines (`\r\n`), returning the line body bytes.
///
/// Behavior:
/// - Strict about line endings: rejects a lone `\n` not preceded by `\r`.
/// - Tolerates stray `\r` bytes by treating them as data when they are not
///   part of a `\r\n` sequence.
/// - If [strict] is `false`, accepts a lone `\n` as a line terminator.
///
/// Security:
/// - [maxLineLength] limits the line body length (excludes the CRLF).
final class CrlfLineCodec implements FrameCodec<Uint8List> {
  CrlfLineCodec({
    this.maxLineLength = 1 << 20,
    this.strict = true,
  }) : _acc = ByteAccumulator(maxLength: maxLineLength) {
    if (maxLineLength <= 0) {
      throw ArgumentError.value(maxLineLength, 'maxLineLength', 'Must be > 0.');
    }
  }

  final int maxLineLength;
  final bool strict;

  final ByteAccumulator _acc;

  bool _pendingCR = false;

  int _scanOffset = 0;

  static const int _cr = 0x0D;
  static const int _lf = 0x0A;

  @override
  bool get hasPending => _pendingCR || !_acc.isEmpty;

  @override
  Uint8List? tryDecode(RingBuffer rb) {
    if (_pendingCR) {
      if (rb.length == 0) return null;
      final b0 = rb.peekAt(0);
      if (b0 == _lf) {
        rb.advanceRead(1);
        _pendingCR = false;
        _scanOffset = 0;
        return _acc.takeBytes();
      } else {
        if (_acc.length + 1 > maxLineLength) {
          throw FrameTooLargeException(
            'Line exceeded maxLineLength ($maxLineLength).',
          );
        }
        _acc.addByte(_cr);
        _pendingCR = false;
        _scanOffset = 0;
      }
    }

    final idxLf = rb.indexOfFrom(_lf, _scanOffset);
    if (idxLf >= 0) {
      _scanOffset = 0;
      int bodyLen;
      int terminatorLen;

      if (idxLf == 0) {
        if (strict) {
          throw const MalformedFrameException(
            'Invalid line: LF without preceding CR.',
          );
        }
        bodyLen = 0;
        terminatorLen = 1;
      } else {
        final prev = rb.peekAt(idxLf - 1);
        if (prev == _cr) {
          bodyLen = idxLf - 1;
          terminatorLen = 2;
        } else {
          if (strict) {
            throw const MalformedFrameException(
              'Invalid line: LF not preceded by CR.',
            );
          }
          bodyLen = idxLf;
          terminatorLen = 1;
        }
      }

      // NOTE: enforce maxLineLength even when we never spilled into _acc.
      if (_acc.length + bodyLen > maxLineLength) {
        throw FrameTooLargeException(
            'Line exceeded maxLineLength ($maxLineLength).');
      }
      if (_acc.isEmpty) {
        if (bodyLen == 0) {
          rb.advanceRead(terminatorLen);
          return emptyBytes;
        }
        final out = Uint8List(bodyLen);
        if (bodyLen != 0) {
          final got = rb.read(out, 0, bodyLen);
          assert(got == bodyLen);
        }
        rb.advanceRead(terminatorLen);
        return out;
      } else {
        if (bodyLen != 0) _acc.addFromRing(rb, bodyLen);
        rb.advanceRead(terminatorLen);
        return _acc.takeBytes();
      }
    }

    final buffered = rb.length;
    if (buffered == 0) return null;

    // We scanned all currently buffered bytes and found no LF.
    _scanOffset = buffered;

    // NOTE: if the currently buffered data ends in a CR, it *may* be the
    // first byte of the CRLF terminator (split across chunks). Do not count
    // that trailing CR against maxLineLength yet, otherwise a perfectly valid
    // max-length line can be rejected when the '\n' arrives later.
    var effectiveBuffered = buffered;
    if (effectiveBuffered != 0 && rb.peekAt(effectiveBuffered - 1) == _cr) {
      effectiveBuffered -= 1;
    }

    if (_acc.length + effectiveBuffered > maxLineLength) {
      throw FrameTooLargeException(
          'Line exceeded maxLineLength ($maxLineLength).');
    }

    if (rb.isFull) {
      final last = rb.peekAt(buffered - 1);
      if (last == _cr) {
        final int n = buffered - 1;
        if (n != 0) _acc.addFromRing(rb, n);
        rb.advanceRead(1);
        _pendingCR = true;
        _scanOffset = 0;
      } else {
        _acc.addFromRing(rb, buffered);
        _scanOffset = 0;
      }
    }

    return null;
  }
}
