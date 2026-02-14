import 'dart:math' as math;
import 'dart:typed_data';

import 'package:framer/framer.dart';
import 'package:test/test.dart';

Uint8List encodeGrpc(Uint8List payload, {bool compressed = false}) {
  final len = payload.length;
  final header = <int>[
    compressed ? 1 : 0,
    (len >> 24) & 0xFF,
    (len >> 16) & 0xFF,
    (len >> 8) & 0xFF,
    len & 0xFF,
  ];
  return Uint8List.fromList([...header, ...payload]);
}

List<Uint8List> chunk(Uint8List bytes, {int maxChunk = 6, int seed = 1}) {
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
  test('GrpcMessageCodec decodes a message', () async {
    final payload = Uint8List.fromList([1, 2, 3, 4, 5]);
    final wire = encodeGrpc(payload, compressed: true);

    final frames = await Stream<Uint8List>.fromIterable(chunk(wire))
        .decodeFrames(GrpcMessageCodec())
        .toList();

    expect(frames, hasLength(1));
    expect(frames.single.compressed, isTrue);
    expect(frames.single.payload, payload);
  });

  test('GrpcMessageCodec throws on truncated payload', () async {
    final payload = Uint8List.fromList([1, 2, 3, 4, 5]);
    final wire = encodeGrpc(payload);

    final truncated = Uint8List.sublistView(wire, 0, wire.length - 2);

    expect(
      () async => Stream<Uint8List>.fromIterable(chunk(truncated))
          .decodeFrames(GrpcMessageCodec())
          .toList(),
      throwsFormatException,
    );
  });
}
