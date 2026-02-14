import 'frame_codec.dart';
import '../buffer/ring_buffer.dart';

/// Convenience extensions for composing codecs.
extension FrameCodecX<A> on FrameCodec<A> {
  /// Maps decoded frames to a new type.
  ///
  /// This is useful for building small pipelines:
  ///
  /// - bytes → UTF-8 string
  /// - bytes → JSON decode
  /// - bytes → protobuf parse
  ///
  /// The returned codec inherits pending-state semantics from the source codec.
  FrameCodec<B> map<B>(B Function(A frame) f) {
    if (this is FinalizableCodec<A>) {
      return _FinalizableMapCodec<A, B>(this, f);
    }
    return _MapCodec<A, B>(this, f);
  }
}

class _MapCodec<A, B> implements FrameCodec<B> {
  _MapCodec(this._source, this._map);

  final FrameCodec<A> _source;
  final B Function(A frame) _map;

  @override
  bool get hasPending => _source.hasPending;

  @override
  B? tryDecode(RingBuffer rb) {
    final a = _source.tryDecode(rb);
    if (a == null) return null;
    return _map(a);
  }
}

final class _FinalizableMapCodec<A, B> extends _MapCodec<A, B>
    with FinalizableCodec<B> {
  _FinalizableMapCodec(super._source, super._map);

  @override
  B? tryFinalize(RingBuffer rb) {
    final a = (_source as FinalizableCodec<A>).tryFinalize(rb);
    if (a == null) return null;
    return _map(a);
  }
}
