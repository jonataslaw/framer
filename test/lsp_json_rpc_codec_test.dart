import 'dart:convert';
import 'dart:math' as math;
import 'dart:typed_data';

import 'package:framer/framer.dart';
import 'package:test/test.dart';

Uint8List encodeLsp(Uint8List bodyBytes) {
  final header = 'Content-Length: ${bodyBytes.length}\r\n\r\n';
  return Uint8List.fromList([...ascii.encode(header), ...bodyBytes]);
}

List<Uint8List> chunk(Uint8List bytes, {int maxChunk = 7, int seed = 2}) {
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
  test('LspJsonRpcCodec decodes JSON payload', () async {
    final msg = {
      'jsonrpc': '2.0',
      'id': 1,
      'method': 'initialize',
    };

    final body = Uint8List.fromList(utf8.encode(json.encode(msg)));
    final wire = encodeLsp(body);

    final frames = await Stream<Uint8List>.fromIterable(chunk(wire))
        .decodeFrames(LspJsonRpcCodec())
        .toList();

    expect(frames, hasLength(1));
    expect(frames.single, isA<Map>());
    expect((frames.single as Map)['method'], 'initialize');
  });
}
