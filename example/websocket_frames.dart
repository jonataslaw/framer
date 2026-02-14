import 'dart:math' as math;
import 'dart:typed_data';

import 'package:framer/framer.dart';

Uint8List buildWsFrame({
  required Uint8List payload,
  int opcode = WebSocketFrame.opcodeBinary,
  bool fin = true,
  bool masked = false,
  int mask0 = 1,
  int mask1 = 2,
  int mask2 = 3,
  int mask3 = 4,
}) {
  final len = payload.length;
  final bytes = <int>[];

  bytes.add((fin ? 0x80 : 0x00) | (opcode & 0x0F));

  if (len <= 125) {
    bytes.add((masked ? 0x80 : 0x00) | len);
  } else if (len <= 0xFFFF) {
    bytes.add((masked ? 0x80 : 0x00) | 126);
    bytes.add((len >> 8) & 0xFF);
    bytes.add(len & 0xFF);
  } else {
    bytes.add((masked ? 0x80 : 0x00) | 127);
    // 8-byte length
    final v = len;
    for (int i = 7; i >= 0; i--) {
      bytes.add((v >> (8 * i)) & 0xFF);
    }
  }

  if (masked) {
    bytes.addAll([mask0, mask1, mask2, mask3]);
    for (int i = 0; i < payload.length; i++) {
      final m = switch (i & 3) {
        0 => mask0,
        1 => mask1,
        2 => mask2,
        _ => mask3,
      };
      bytes.add(payload[i] ^ m);
    }
  } else {
    bytes.addAll(payload);
  }

  return Uint8List.fromList(bytes);
}

Stream<Uint8List> chunk(Uint8List bytes,
    {int maxChunk = 13, int seed = 1}) async* {
  final rng = math.Random(seed);
  var off = 0;
  while (off < bytes.length) {
    final n = math.min(bytes.length - off, 1 + rng.nextInt(maxChunk));
    yield Uint8List.sublistView(bytes, off, off + n);
    off += n;
  }
}

Future<void> main() async {
  final frames = <Uint8List>[
    buildWsFrame(payload: Uint8List.fromList([1, 2, 3, 4])),
    buildWsFrame(payload: Uint8List.fromList([5, 6, 7])),
    buildWsFrame(payload: Uint8List(0)),
  ];

  final wire = Uint8List.fromList(frames.expand((f) => f).toList());

  final codec = WebSocketFrameCodec(requireMask: false);
  await for (final f in chunk(wire).decodeFrames(codec)) {
    print(f);
  }
}
