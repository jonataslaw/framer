import 'dart:math' as math;
import 'dart:typed_data';

import 'package:framer/framer.dart';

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

Stream<Uint8List> chunk(Uint8List bytes,
    {int maxChunk = 9, int seed = 3}) async* {
  final rng = math.Random(seed);
  var off = 0;
  while (off < bytes.length) {
    final n = math.min(bytes.length - off, 1 + rng.nextInt(maxChunk));
    yield Uint8List.sublistView(bytes, off, off + n);
    off += n;
  }
}

Future<void> main() async {
  final m1 = encodeGrpc(Uint8List.fromList([1, 2, 3]), compressed: false);
  final m2 = encodeGrpc(Uint8List.fromList([4, 5]), compressed: true);
  final wire = Uint8List.fromList([...m1, ...m2]);

  await for (final msg in chunk(wire).decodeFrames(GrpcMessageCodec())) {
    print(msg);
  }
}
