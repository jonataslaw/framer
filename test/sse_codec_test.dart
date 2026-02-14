import 'dart:typed_data';

import 'package:framer/framer.dart';
import 'package:test/test.dart';

import 'codec_test_harness.dart';

Uint8List _ascii(String s) => Uint8List.fromList(s.codeUnits);

void main() {
  test('SseCodec parses a basic event', () async {
    final harness = CodecTestHarness<SseEvent>(
      codec: SseCodec(),
      capacity: 16,
    );

    final frames = await harness.decodeFromBytes(
      _ascii('data: hello\n\n'),
      chunkMax: 3,
      seed: 1,
    );

    expect(frames, hasLength(1));
    expect(frames.single.type, 'message');
    expect(frames.single.data, 'hello');
  });

  test('SseCodec strips an optional UTF-8 BOM on the first line', () async {
    final harness = CodecTestHarness<SseEvent>(
      codec: SseCodec(),
      capacity: 16,
    );

    final bytes = Uint8List.fromList([
      0xEF,
      0xBB,
      0xBF,
      ..._ascii('data: hi\n\n'),
    ]);

    final frames = await harness.decodeFromBytes(bytes, chunkMax: 2, seed: 7);

    expect(frames, hasLength(1));
    expect(frames.single.data, 'hi');
  });

  test('SseCodec joins multiple data lines with newline', () async {
    final harness = CodecTestHarness<SseEvent>(
      codec: SseCodec(),
      capacity: 16,
    );

    final frames = await harness.decodeFromBytes(
      _ascii('data: a\ndata: b\n\n'),
      chunkMax: 2,
      seed: 2,
    );

    expect(frames.single.data, 'a\nb');
  });

  test('SseCodec parses event/id/retry and supports CRLF', () async {
    final harness = CodecTestHarness<SseEvent>(
      codec: SseCodec(),
      capacity: 16,
    );

    final frames = await harness.decodeFromBytes(
      _ascii('event: add\r\nid: 123\r\nretry: 5000\r\ndata: x\r\n\r\n'),
      chunkMax: 4,
      seed: 3,
    );

    final e = frames.single;
    expect(e.type, 'add');
    expect(e.id, '123');
    expect(e.retry, 5000);
    expect(e.data, 'x');
  });

  test('SseCodec ignores comment-only blocks by default', () async {
    final harness = CodecTestHarness<SseEvent>(
      codec: SseCodec(),
      capacity: 16,
    );

    final frames = await harness.decodeFromBytes(
      _ascii(': ping\n\n:data line? nope\n\n' 'data: ok\n\n'),
      chunkMax: 3,
      seed: 4,
    );

    expect(frames, hasLength(1));
    expect(frames.single.data, 'ok');
  });

  test('SseCodec can parse very long lines with tiny ring capacity', () async {
    final long = List<int>.generate(400, (i) => 0x61 /* a */);
    final bytes = Uint8List.fromList([
      ..._ascii('data: '),
      ...long,
      ..._ascii('\n\n'),
    ]);

    final harness = CodecTestHarness<SseEvent>(
      codec: SseCodec(maxLineLength: 4096, maxEventSize: 8192),
      capacity: 16,
    );

    final frames = await harness.decodeFromBytes(bytes, chunkMax: 5, seed: 9);
    expect(frames, hasLength(1));
    expect(frames.single.data.length, 400);
  });

  test('SseCodec default does not carry id across events', () async {
    final harness = CodecTestHarness<SseEvent>(
      codec: SseCodec(),
      capacity: 64,
    );

    final frames = await harness.decodeFromBytes(
      _ascii('id: 1\ndata: first\n\ndata: second\n\n'),
      chunkMax: 4,
      seed: 5,
    );

    expect(frames, hasLength(2));
    expect(frames[0].id, '1');
    expect(frames[1].id, isNull);
  });

  test('SseCodec carryIdAcrossEvents=true carries id to next event', () async {
    final harness = CodecTestHarness<SseEvent>(
      codec: SseCodec(carryIdAcrossEvents: true),
      capacity: 64,
    );

    final frames = await harness.decodeFromBytes(
      _ascii('id: 42\ndata: a\n\ndata: b\n\nid: 99\ndata: c\n\ndata: d\n\n'),
      chunkMax: 3,
      seed: 6,
    );

    expect(frames, hasLength(4));
    expect(frames[0].id, '42');
    expect(frames[0].data, 'a');
    expect(frames[1].id, '42'); // carried from event 0
    expect(frames[1].data, 'b');
    expect(frames[2].id, '99'); // new id
    expect(frames[2].data, 'c');
    expect(frames[3].id, '99'); // carried from event 2
    expect(frames[3].data, 'd');
  });
}
