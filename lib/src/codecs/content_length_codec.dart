import 'dart:convert';
import 'dart:typed_data';

import '../buffer/ring_buffer.dart';
import '../errors/framer_exceptions.dart';
import '../frame/frame_codec.dart';
import '../util/empty_bytes.dart';
import 'crlf_line_codec.dart';

/// Decodes `Content-Length` framed messages (LSP / stdio JSON-RPC style).
///
/// Wire format:
/// - ASCII header lines terminated by `\r\n`
/// - Empty line (`\r\n`) ends headers
/// - Exactly N bytes of body, where N comes from `Content-Length`
///
/// This codec yields the raw body bytes as an owned [Uint8List].
final class ContentLengthCodec implements FrameCodec<Uint8List> {
  ContentLengthCodec({
    this.maxBodySize = 1 << 20,
    int maxHeaderLineLength = 8 * 1024,
    this.maxHeaderLines = 64,
    this.maxHeaderBytes = 64 * 1024,
  }) : _lineCodec = CrlfLineCodec(
          maxLineLength: _validatedMaxHeaderLineLength(maxHeaderLineLength),
        ) {
    if (maxBodySize <= 0) {
      throw ArgumentError.value(maxBodySize, 'maxBodySize', 'Must be > 0.');
    }
    if (maxHeaderLines <= 0) {
      throw ArgumentError.value(
        maxHeaderLines,
        'maxHeaderLines',
        'Must be > 0.',
      );
    }
    if (maxHeaderBytes <= 0) {
      throw ArgumentError.value(
        maxHeaderBytes,
        'maxHeaderBytes',
        'Must be > 0.',
      );
    }
  }

  /// Maximum allowed body length.
  final int maxBodySize;

  /// Maximum number of non-empty header lines allowed.
  final int maxHeaderLines;

  /// Maximum total bytes allowed for the header block (including CRLF).
  final int maxHeaderBytes;

  final CrlfLineCodec _lineCodec;

  _State _state = _State.headers;
  bool _started = false;

  int _headerLines = 0;
  int _headerBytes = 0;

  int? _contentLength;

  Uint8List? _body;
  int _off = 0;

  @override
  bool get hasPending {
    if (_state == _State.body) return true;
    return _started || _lineCodec.hasPending;
  }

  @override
  Uint8List? tryDecode(RingBuffer rb) {
    while (true) {
      switch (_state) {
        case _State.headers:
          final line = _lineCodec.tryDecode(rb);
          if (line == null) return null;

          if (!_started) _started = true;

          // Count header size defensively to avoid DoS via many small headers.
          _headerBytes += line.length + 2; // + CRLF
          if (_headerBytes > maxHeaderBytes) {
            throw FrameTooLargeException(
              'Header block exceeds maxHeaderBytes ($maxHeaderBytes).',
            );
          }

          if (line.isNotEmpty) {
            _headerLines++;
            if (_headerLines > maxHeaderLines) {
              throw FrameTooLargeException(
                'Header block exceeds maxHeaderLines ($maxHeaderLines).',
              );
            }
          }

          if (line.isEmpty) {
            if (_contentLength == null) {
              throw const MalformedFrameException(
                'Missing Content-Length header.',
              );
            }

            final len = _contentLength!;
            if (len == 0) {
              _resetForNextMessage();
              return emptyBytes;
            }

            _body = Uint8List(len);
            _off = 0;
            _state = _State.body;
            continue;
          }

          _parseHeaderLine(line);
          continue;

        case _State.body:
          final body = _body!;
          final remaining = body.length - _off;
          assert(remaining > 0);

          final available = rb.length;
          if (available == 0) return null;

          final toCopy = available < remaining ? available : remaining;
          final got = rb.read(body, _off, toCopy);
          assert(got == toCopy);
          _off += toCopy;
          if (_off < body.length) return null;

          final out = body;
          _resetForNextMessage();
          return out;
      }
    }
  }

  void _resetForNextMessage() {
    _state = _State.headers;
    _started = false;
    _headerLines = 0;
    _headerBytes = 0;
    _contentLength = null;
    _body = null;
    _off = 0;
  }

  void _parseHeaderLine(Uint8List bytes) {
    final s = ascii.decode(bytes, allowInvalid: true);
    final colon = s.indexOf(':');
    if (colon <= 0) {
      throw MalformedFrameException(
        'Invalid header line (missing colon): "$s"',
      );
    }

    final name = s.substring(0, colon).trim().toLowerCase();
    final value = s.substring(colon + 1).trim();

    if (name != 'content-length') return;

    final len = int.tryParse(value);
    if (len == null || len < 0) {
      throw MalformedFrameException('Invalid Content-Length value: "$value"');
    }
    if (len > maxBodySize) {
      throw FrameTooLargeException(
        'Content-Length $len exceeds maxBodySize ($maxBodySize).',
      );
    }

    final prev = _contentLength;
    if (prev != null && prev != len) {
      throw MalformedFrameException(
        'Conflicting Content-Length headers: $prev vs $len.',
      );
    }
    _contentLength = len;
  }
}

int _validatedMaxHeaderLineLength(int value) {
  if (value <= 0) {
    throw ArgumentError.value(
      value,
      'maxHeaderLineLength',
      'Must be > 0.',
    );
  }
  return value;
}

enum _State { headers, body }
