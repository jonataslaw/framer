import 'dart:convert';
import 'dart:math' as math;
import 'dart:typed_data';

import 'package:framer/framer.dart';

Uint8List encodeLsp(Uint8List bodyBytes) {
  final header = 'Content-Length: ${bodyBytes.length}\r\n\r\n';
  final headerBytes = ascii.encode(header);
  return Uint8List.fromList([...headerBytes, ...bodyBytes]);
}

Stream<Uint8List> chunk(Uint8List bytes,
    {int maxChunk = 11, int seed = 2}) async* {
  final rng = math.Random(seed);
  var off = 0;
  while (off < bytes.length) {
    final n = math.min(bytes.length - off, 1 + rng.nextInt(maxChunk));
    yield Uint8List.sublistView(bytes, off, off + n);
    off += n;
  }
}

Future<void> main() async {
  final msg = {
    'jsonrpc': '2.0',
    'id': 1,
    'method': 'initialize',
    'params': {
      'capabilities': {},
    },
  };

  final body = Uint8List.fromList(utf8.encode(json.encode(msg)));
  final wire = encodeLsp(body);

  await for (final payload in chunk(wire).decodeFrames(ContentLengthCodec())) {
    final text = utf8.decode(payload);
    print(text);
  }
}
