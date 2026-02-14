import 'dart:convert';
import 'dart:typed_data';

import '../frame/frame_codec.dart';
import '../errors/framer_exceptions.dart';
import '../buffer/ring_buffer.dart';
import 'content_length_codec.dart';

/// Decodes LSP/stdio JSON-RPC messages framed with `Content-Length`.
///
/// This is a convenience codec that composes:
/// - [ContentLengthCodec] for wire framing
/// - UTF-8 decode + JSON parse for payloads
///
/// It yields the decoded JSON value (typically a `Map<String, Object?>`).
final class LspJsonRpcCodec implements FrameCodec<Object?> {
  LspJsonRpcCodec({
    int maxBodySize = 1 << 20,
    int maxHeaderLineLength = 8 * 1024,
  }) : _wire = ContentLengthCodec(
          maxBodySize: maxBodySize,
          maxHeaderLineLength: maxHeaderLineLength,
        );

  final ContentLengthCodec _wire;

  @override
  bool get hasPending => _wire.hasPending;

  @override
  Object? tryDecode(RingBuffer rb) {
    final Uint8List? body = _wire.tryDecode(rb);
    if (body == null) return null;

    try {
      final text = utf8.decode(body);
      return json.decode(text);
    } on FormatException catch (e) {
      throw MalformedFrameException(
        'Invalid JSON-RPC payload: ${e.message}',
      );
    }
  }
}
