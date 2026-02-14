import 'dart:typed_data';

/// Shared immutable empty byte buffer.
///
/// Safe to share because it has length 0.
final Uint8List emptyBytes = Uint8List(0);
