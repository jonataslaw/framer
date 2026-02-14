import 'dart:typed_data';

import 'package:framer/framer.dart';
import 'package:test/test.dart';

void main() {
  test('FramerTransformer decodes frames', () async {
    final bytes = Uint8List.fromList('a|bb|ccc|'.codeUnits);
    final stream = Stream<List<int>>.fromIterable([bytes]);

    final out = await stream
        .transform(FramerTransformer(() => DelimiterCodec('|'.codeUnitAt(0))))
        .toList();

    expect(
        out.map((b) => String.fromCharCodes(b)).toList(), ['a', 'bb', 'ccc']);
  });

  test('FramerTransformer can be reused (fresh codec per bind)', () async {
    final t = FramerTransformer(() => DelimiterCodec('|'.codeUnitAt(0)));

    final s1 = Stream<List<int>>.fromIterable([
      Uint8List.fromList('x|y|'.codeUnits),
    ]);
    final s2 = Stream<List<int>>.fromIterable([
      Uint8List.fromList('p|q|'.codeUnits),
    ]);

    final out1 = await s1.transform(t).toList();
    final out2 = await s2.transform(t).toList();

    expect(out1.map((b) => String.fromCharCodes(b)).toList(), ['x', 'y']);
    expect(out2.map((b) => String.fromCharCodes(b)).toList(), ['p', 'q']);
  });
}
