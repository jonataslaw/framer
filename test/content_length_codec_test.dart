import 'dart:convert';
import 'dart:math' as math;
import 'dart:typed_data';

import 'package:framer/framer.dart';
import 'package:test/test.dart';

Uint8List encode(Uint8List body) {
  final header = 'Content-Length: ${body.length}\r\n\r\n';
  return Uint8List.fromList([...ascii.encode(header), ...body]);
}

List<Uint8List> chunk(Uint8List bytes, {int maxChunk = 5, int seed = 1}) {
  final rng = math.Random(seed);
  final out = <Uint8List>[];
  var off = 0;
  while (off < bytes.length) {
    final n = math.min(bytes.length - off, 1 + rng.nextInt(maxChunk));
    out.add(Uint8List.sublistView(bytes, off, off + n));
    off += n;
  }
  return out;
}

void main() {
  test('ContentLengthCodec decodes one message', () async {
    final body = Uint8List.fromList(utf8.encode('{"ok":true}'));
    final wire = encode(body);

    final frames = await Stream<Uint8List>.fromIterable(chunk(wire))
        .decodeFrames(ContentLengthCodec())
        .toList();

    expect(frames, hasLength(1));
    expect(frames.single, body);
  });

  test('ContentLengthCodec accepts header casing and whitespace variations',
      () async {
    final body = Uint8List.fromList(utf8.encode('hello'));

    final variants = <String>[
      'Content-length: ${body.length}\r\n\r\n',
      'CONTENT-LENGTH:${body.length}\r\n\r\n',
      'Content-Length:\t${body.length}\r\n\r\n',
      'Content-Length : ${body.length}  \r\n\r\n',
    ];

    for (final header in variants) {
      final wire = Uint8List.fromList([...ascii.encode(header), ...body]);
      final frames = await Stream<Uint8List>.fromIterable(chunk(wire, seed: 7))
          .decodeFrames(ContentLengthCodec())
          .toList();

      expect(frames, hasLength(1));
      expect(frames.single, body);
    }
  });

  test('ContentLengthCodec throws on truncated body (decodeFrames)', () async {
    final body = Uint8List.fromList(utf8.encode('hello'));
    final wire = encode(body);

    // Drop last 2 bytes.
    final truncated = Uint8List.sublistView(wire, 0, wire.length - 2);

    expect(
      () async => Stream<Uint8List>.fromIterable(chunk(truncated))
          .decodeFrames(ContentLengthCodec())
          .toList(),
      throwsFormatException,
    );
  });

  test('ContentLengthCodec throws on truncated body (fast + into)', () async {
    final body = Uint8List.fromList(utf8.encode('hello'));
    final wire = encode(body);
    final truncated = Uint8List.sublistView(wire, 0, wire.length - 1);

    final stream = Stream<Uint8List>.fromIterable(chunk(truncated));

    expect(
      () async => stream.decodeFramesPush(ContentLengthCodec()).toList(),
      throwsFormatException,
    );

    final stream2 = Stream<Uint8List>.fromIterable(chunk(truncated));
    expect(
      () async => stream2.decodeFramesInto(ContentLengthCodec(), (_) {}),
      throwsFormatException,
    );
  });

  test('ContentLengthCodec enforces maxHeaderLines', () async {
    final body = Uint8List.fromList(utf8.encode('ok'));
    // Valid message but with 3 non-empty header lines.
    final header = 'X-A: 1\r\nX-B: 2\r\nContent-Length: ${body.length}\r\n\r\n';
    final wire = Uint8List.fromList([...ascii.encode(header), ...body]);

    expect(
      () async => Stream<Uint8List>.fromIterable(chunk(wire))
          .decodeFrames(ContentLengthCodec(maxHeaderLines: 2))
          .toList(),
      throwsA(isA<FormatException>()),
    );
  });

  test('ContentLengthCodec enforces maxHeaderBytes', () async {
    final body = Uint8List.fromList(utf8.encode('ok'));
    final header = 'Content-Length: ${body.length}\r\nX: 1\r\n\r\n';
    final wire = Uint8List.fromList([...ascii.encode(header), ...body]);

    expect(
      () async => Stream<Uint8List>.fromIterable(chunk(wire))
          .decodeFrames(ContentLengthCodec(maxHeaderBytes: 10))
          .toList(),
      throwsA(isA<FormatException>()),
    );
  });
}
