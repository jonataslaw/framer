# Changelog

## 1.0.1

- Add example file to pub.dev.

## 1.0.0

- Stable public API.

## 0.2.0

- Add optional borrowed/zero-copy decoding path: `FrameBorrowedView`, `BorrowedBytesCodec`, `FramerBorrowedBytes`, and `Stream.decodeFramesIntoBorrowed`.
- Expose borrowed APIs via `package:framer/unsafe.dart` (safe-by-default import remains `package:framer/framer.dart`).
- Expose pooling APIs via `package:framer/extra.dart`.
- `DelimiterCodec` and `LengthPrefixedCodec` now support borrowed decoding via `tryDecodeBorrowed` (default `tryDecode` still returns owned copies).

## 0.1.2

- Add `GrpcMessageCodec` (gRPC 5-byte message framing) and `GrpcMessage`.
- Add `LspJsonRpcCodec` (Content-Length framing + JSON decode convenience).
- Add `FrameCodecX.map` for composing codecs.
- Add examples for gRPC and JSON-RPC.

## 0.1.1

- Add `ContentLengthCodec` for LSP / `Content-Length` framing.
- Add runnable examples in `example/` (SSE, WebSocket frames, LSP framing).
- Add `lib/framer.dart` alias entrypoint and update docs/README imports.
- Replace publishing placeholders and set repository metadata.

## 0.1.0

- Initial release.
