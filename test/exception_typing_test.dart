import 'dart:convert';
import 'dart:typed_data';

import 'package:framer/framer.dart';
import 'package:test/test.dart';

Uint8List _ascii(String s) => Uint8List.fromList(s.codeUnits);

void main() {
  group('exception typing', () {
    group('ContentLengthCodec', () {
      test('missing Content-Length throws MalformedFrameException', () async {
        // Header block with no Content-Length, just a blank line.
        final wire = _ascii('X-Custom: foo\r\n\r\n');

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(ContentLengthCodec())
              .toList(),
          throwsA(isA<MalformedFrameException>()),
        );
      });

      test('invalid header line throws MalformedFrameException', () async {
        // No colon in header line.
        final wire = _ascii('garbage-no-colon\r\n\r\n');

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(ContentLengthCodec())
              .toList(),
          throwsA(isA<MalformedFrameException>()),
        );
      });

      test('invalid Content-Length value throws MalformedFrameException',
          () async {
        final wire = _ascii('Content-Length: abc\r\n\r\n');

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(ContentLengthCodec())
              .toList(),
          throwsA(isA<MalformedFrameException>()),
        );
      });

      test('conflicting Content-Length throws MalformedFrameException',
          () async {
        final wire = _ascii(
          'Content-Length: 10\r\nContent-Length: 20\r\n\r\n',
        );

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(ContentLengthCodec())
              .toList(),
          throwsA(isA<MalformedFrameException>()),
        );
      });

      test('maxHeaderLines exceeded throws FrameTooLargeException', () async {
        final wire = _ascii(
          'Content-Length: 2\r\nX-A: 1\r\nX-B: 2\r\n\r\nok',
        );

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(ContentLengthCodec(maxHeaderLines: 2))
              .toList(),
          throwsA(isA<FrameTooLargeException>()),
        );
      });

      test('maxHeaderBytes exceeded throws FrameTooLargeException', () async {
        final wire = _ascii('Content-Length: 2\r\n\r\nok');

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(ContentLengthCodec(maxHeaderBytes: 5))
              .toList(),
          throwsA(isA<FrameTooLargeException>()),
        );
      });

      test('maxBodySize exceeded throws FrameTooLargeException', () async {
        final wire = _ascii('Content-Length: 1000\r\n\r\n');

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(ContentLengthCodec(maxBodySize: 100))
              .toList(),
          throwsA(isA<FrameTooLargeException>()),
        );
      });
    });

    group('SseCodec', () {
      test('maxEventSize exceeded throws FrameTooLargeException', () async {
        final long = 'a' * 200;
        final wire = _ascii('data: $long\n\n');

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(SseCodec(maxEventSize: 50))
              .toList(),
          throwsA(isA<FrameTooLargeException>()),
        );
      });
    });

    group('LspJsonRpcCodec', () {
      test('invalid JSON payload throws MalformedFrameException', () async {
        final body = utf8.encode('not valid json{{{');
        final header = 'Content-Length: ${body.length}\r\n\r\n';
        final wire = Uint8List.fromList([
          ...ascii.encode(header),
          ...body,
        ]);

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(LspJsonRpcCodec())
              .toList(),
          throwsA(isA<MalformedFrameException>()),
        );
      });
    });

    group('LengthPrefixedCodec', () {
      test('invalid varint32 throws MalformedFrameException', () async {
        // 5 continuation bytes — exceeds 32 bits.
        final wire = Uint8List.fromList([0x80, 0x80, 0x80, 0x80, 0x80]);

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(LengthPrefixedCodec.varint32(maxFrameSize: 1024))
              .toList(),
          throwsA(isA<MalformedFrameException>()),
        );
      });

      test('frame too large throws FrameTooLargeException', () async {
        // u32be length of 1000, but maxFrameSize is 100.
        final wire = Uint8List.fromList([
          0, 0, 3, 232, // 1000 in big-endian
        ]);

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(LengthPrefixedCodec.u32be(maxFrameSize: 100))
              .toList(),
          throwsA(isA<FrameTooLargeException>()),
        );
      });
    });

    group('GrpcMessageCodec', () {
      test('invalid compression flag throws MalformedFrameException', () async {
        // Compression flag = 2 (invalid, should be 0 or 1).
        final wire = Uint8List.fromList([2, 0, 0, 0, 0]);

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(GrpcMessageCodec())
              .toList(),
          throwsA(isA<MalformedFrameException>()),
        );
      });

      test('message too large throws FrameTooLargeException', () async {
        // Length = 1000, maxMessageSize = 100.
        final wire = Uint8List.fromList([0, 0, 0, 3, 232]);

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(GrpcMessageCodec(maxMessageSize: 100))
              .toList(),
          throwsA(isA<FrameTooLargeException>()),
        );
      });
    });

    group('WebSocketFrameCodec', () {
      test('unknown opcode throws MalformedFrameException', () async {
        // FIN=1, opcode=0x3 (reserved).
        final wire = Uint8List.fromList([0x83, 0x00]);

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(WebSocketFrameCodec())
              .toList(),
          throwsA(isA<MalformedFrameException>()),
        );
      });

      test('RSV bits set throws MalformedFrameException', () async {
        // FIN=1, RSV1=1, opcode=text.
        final wire = Uint8List.fromList([0xC1, 0x00]);

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(WebSocketFrameCodec())
              .toList(),
          throwsA(isA<MalformedFrameException>()),
        );
      });

      test('frame too large throws FrameTooLargeException', () async {
        // FIN=1, opcode=binary, 2-byte length=1000.
        final wire = Uint8List.fromList([0x82, 126, 3, 232]);

        await expectLater(
          Stream<Uint8List>.fromIterable([wire])
              .decodeFrames(WebSocketFrameCodec(maxFrameSize: 100))
              .toList(),
          throwsA(isA<FrameTooLargeException>()),
        );
      });
    });

    group('exception hierarchy', () {
      test('MalformedFrameException is FormatException and FramerException',
          () {
        const e = MalformedFrameException('test');
        expect(e, isA<FormatException>());
        expect(e, isA<FramerException>());
      });

      test('FrameTooLargeException is FormatException and FramerException', () {
        const e = FrameTooLargeException('test');
        expect(e, isA<FormatException>());
        expect(e, isA<FramerException>());
      });

      test('CodecStalledError is StateError and FramerError', () {
        final e = CodecStalledError();
        expect(e, isA<StateError>());
        expect(e, isA<FramerError>());
      });
    });
  });
}
