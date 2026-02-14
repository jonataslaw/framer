import 'dart:convert';
import 'dart:typed_data';

import '../buffer/ring_buffer.dart';
import '../errors/framer_exceptions.dart';
import '../frame/frame_codec.dart';
import 'delimiter_codec.dart';

/// A parsed Server-Sent Events (SSE) event.
///
/// This is compatible with the `text/event-stream` format used by `EventSource`.
///
/// Notes:
/// - [type] defaults to `'message'` when not provided by the stream.
/// - [data] joins multiple `data:` lines with `\n`.
final class SseEvent {
  const SseEvent({
    required this.data,
    this.type = 'message',
    this.id,
    this.retry,
  });

  final String data;
  final String type;
  final String? id;
  final int? retry;

  @override
  String toString() =>
      'SseEvent(type: $type, id: $id, retry: $retry, data: $data)';
}

/// Incremental SSE parser.
///
/// The codec consumes newline-delimited UTF-8 text. It tolerates both `\n` and
/// `\r\n` line endings.
///
/// Security knobs:
/// - [maxLineLength] limits a single line length.
/// - [maxEventSize] limits total bytes consumed for one event (across lines).
///
/// By default, events with no `data:` lines are ignored (matching the web
/// platform behavior). Set [emitEmptyEvents] to `true` to still emit an event
/// for blocks that only set metadata like `event:`/`id:`.
final class SseCodec implements FrameCodec<SseEvent> {
  SseCodec({
    this.maxLineLength = 1 << 20,
    this.maxEventSize = 1 << 20,
    this.emitEmptyEvents = false,
    this.allowMalformedUtf8 = true,
    this.carryIdAcrossEvents = false,
  }) : _lineCodec = DelimiterCodec(
          0x0A,
          maxFrameSize: _validatedMaxLineLength(maxLineLength),
        ) {
    if (maxEventSize <= 0) {
      throw ArgumentError.value(maxEventSize, 'maxEventSize', 'Must be > 0.');
    }
  }

  final int maxLineLength;
  final int maxEventSize;
  final bool emitEmptyEvents;
  final bool allowMalformedUtf8;

  /// When `true`, the `id` from the most recent event that set one is carried
  /// forward to subsequent events, matching browser `EventSource` semantics.
  ///
  /// When `false` (default), each event's [SseEvent.id] is `null` unless
  /// explicitly set by an `id:` line in that event block.
  final bool carryIdAcrossEvents;

  final DelimiterCodec _lineCodec;

  final List<String> _dataLines = <String>[];
  String? _eventType;
  String? _id;
  int? _retry;

  var _eventBytes = 0;
  var _isFirstLine = true;

  @override
  bool get hasPending =>
      _lineCodec.hasPending ||
      _eventBytes != 0 ||
      _dataLines.isNotEmpty ||
      _eventType != null ||
      (!carryIdAcrossEvents && _id != null) ||
      _retry != null;

  @override
  SseEvent? tryDecode(RingBuffer rb) {
    while (true) {
      final Uint8List? lineBytes = _lineCodec.tryDecode(rb);
      if (lineBytes == null) return null;

      // Count bytes in this event (including the consumed '\n').
      _eventBytes += lineBytes.length + 1;
      if (_eventBytes > maxEventSize) {
        throw FrameTooLargeException(
          'SSE event exceeded maxEventSize ($maxEventSize) bytes.',
        );
      }

      // RFC 8259-ish robustness: drop an optional UTF-8 BOM on the first line.
      // Note: Dart's UTF-8 decoder may already strip a leading BOM, so we do
      // the check at the byte level to be explicit and testable.
      var start = 0;
      if (_isFirstLine) {
        _isFirstLine = false;
        if (lineBytes.length >= 3 &&
            lineBytes[0] == 0xEF &&
            lineBytes[1] == 0xBB &&
            lineBytes[2] == 0xBF) {
          start = 3;
        }
      }

      var line = Utf8Decoder(allowMalformed: allowMalformedUtf8).convert(
        lineBytes,
        start,
      );

      // Handle CRLF.
      if (line.isNotEmpty && line.codeUnitAt(line.length - 1) == 0x0D) {
        line = line.substring(0, line.length - 1);
      }

      // Blank line => dispatch current event.
      if (line.isEmpty) {
        if (_dataLines.isEmpty && !emitEmptyEvents) {
          _resetEvent();
          continue;
        }

        final out = SseEvent(
          data: _dataLines.join('\n'),
          type: _eventType ?? 'message',
          id: _id,
          retry: _retry,
        );
        _resetEvent();
        return out;
      }

      // Comment line.
      if (line.codeUnitAt(0) == 0x3A /* ':' */) {
        continue;
      }

      final int colon = line.indexOf(':');
      late final String field;
      var value = '';

      if (colon < 0) {
        field = line;
      } else {
        field = line.substring(0, colon);
        value = line.substring(colon + 1);
        if (value.isNotEmpty && value.codeUnitAt(0) == 0x20 /* ' ' */) {
          value = value.substring(1);
        }
      }

      switch (field) {
        case 'data':
          _dataLines.add(value);
          break;
        case 'event':
          _eventType = value;
          break;
        case 'id':
          // Spec: ignore id if it contains U+0000.
          if (!value.contains('\u0000')) {
            _id = value;
          }
          break;
        case 'retry':
          final parsed = int.tryParse(value);
          if (parsed != null && parsed >= 0) {
            _retry = parsed;
          }
          break;
        default:
          // Ignore unknown fields.
          break;
      }
    }
  }

  void _resetEvent() {
    _dataLines.clear();
    _eventType = null;
    if (!carryIdAcrossEvents) {
      _id = null;
    }
    _retry = null;
    _eventBytes = 0;
  }
}

int _validatedMaxLineLength(int value) {
  if (value <= 0) {
    throw ArgumentError.value(value, 'maxLineLength', 'Must be > 0.');
  }
  return value;
}
