import 'dart:convert';
import 'dart:math' as math;
import 'dart:typed_data';

import 'package:framer/framer.dart';

Stream<Uint8List> chunk(Uint8List bytes,
    {int maxChunk = 7, int seed = 1}) async* {
  final rng = math.Random(seed);
  var off = 0;
  while (off < bytes.length) {
    final n = math.min(bytes.length - off, 1 + rng.nextInt(maxChunk));
    yield Uint8List.sublistView(bytes, off, off + n);
    off += n;
  }
}

Future<void> main() async {
  final sse = [
    'event: greeting\n',
    'data: hello\n',
    '\n',
    'data: multi\n',
    'data: line\n',
    '\n',
  ].join();

  final bytes = Uint8List.fromList(utf8.encode(sse));

  await for (final e in chunk(bytes).decodeFrames(SseCodec())) {
    print('type=${e.type} data=${e.data} id=${e.id}');
  }
}
