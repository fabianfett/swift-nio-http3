//===----------------------------------------------------------------------===//
//
// This source file is part of the SwiftNIO open source project
//
// Copyright (c) 2026 Apple Inc. and the SwiftNIO project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of SwiftNIO project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import HTTPTypes
import NIOCore
import NIOQUIC
import NIOQUICHelpers
@_spi(PackageInternal) import QPACK
import Testing

@_spi(PackageInternal) @testable import HTTP3
@testable import NIOHTTP3

@available(anyAppleOS 27, *)
extension ContextHarness {
    /// The `index`th unidirectional stream the peer may open.
    func peerUnidirectionalStreamID(_ index: UInt64) -> QUICStreamID {
        .contextStream(self.context.isServer ? .clientInitiatedUnidirectional : .serverInitiatedUnidirectional, index)
    }

    /// A unidirectional stream the peer opened, whose type hasn't been read yet.
    func peerUnidirectionalStream(_ index: UInt64 = 0) -> ContextUnidirectionalStream {
        ContextUnidirectionalStream(id: self.peerUnidirectionalStreamID(index), context: self.context)
    }

    /// Receives the peer's control stream, up to and including its SETTINGS.
    func receiveControlStream(
        settings: HTTP3Settings = HTTP3Settings(),
        index: UInt64 = 0
    ) -> ContextUnidirectionalStream {
        var stream = self.peerUnidirectionalStream(index)
        stream.receive(ContextBytes.streamType(.control) + ContextBytes.settingsFrame(settings))
        #expect(stream.core.kind == .inboundControl)
        #expect(self.context.peerSettings == settings)
        return stream
    }
}

/// The bytes the stack holds for a stream, handed over like `QUICStream.read(minContiguousBytes:_:)` does.
struct ContextReceiveBuffer {
    /// The chunks the bytes arrived in.
    private var chunks: [[UInt8]] = []
    private(set) var finReceived: Bool = false

    var isEmpty: Bool { self.chunks.isEmpty }

    mutating func append(_ bytes: [UInt8], fin: Bool) {
        if !bytes.isEmpty {
            self.chunks.append(bytes)
        }
        self.finReceived = self.finReceived || fin
    }

    /// Hands chunks to `body` like the stack does: a chunk at a time, coalescing chunks only while the first is shorter
    /// than `minContiguousBytes`. Fewer bytes than that are only handed over once the peer finished the stream.
    @available(anyAppleOS 27, *)
    mutating func read(minContiguousBytes: Int, _ body: (_ bytes: borrowing RawSpan) -> Int) -> QUICStreamReadOutcome {
        let contiguous = max(minContiguousBytes, 1)
        var delivered = 0

        while let first = self.chunks.first {
            let available = self.chunks.reduce(0) { $0 + $1.count }
            if available < contiguous && !self.finReceived {
                break
            }
            let wanted = min(contiguous, available)
            let consumed: Int
            if first.count >= wanted {
                consumed = body(first.span.bytes)
            } else {
                let coalesced = Array(self.chunks.joined().prefix(wanted))
                consumed = body(coalesced.span.bytes)
            }
            #expect((0...available).contains(consumed))
            if consumed <= 0 {
                break
            }
            self.claim(consumed)
            delivered += consumed
        }

        if self.chunks.isEmpty && self.finReceived {
            return .endOfStream(delivered)
        }
        return delivered > 0 ? .read(delivered) : .nothingAvailable
    }

    private mutating func claim(_ count: Int) {
        var left = count
        while left > 0 {
            if self.chunks[0].count <= left {
                left -= self.chunks[0].count
                self.chunks.removeFirst()
            } else {
                self.chunks[0].removeFirst(left)
                left = 0
            }
        }
    }
}

/// A unidirectional stream the peer opened, visited the way `HTTP3Consumer._processInternalStream` does.
@available(anyAppleOS 27, *)
struct ContextUnidirectionalStream: ~Copyable {
    let id: QUICStreamID
    var core: HTTP3StreamCore
    private var buffer: ContextReceiveBuffer
    /// The codes this endpoint sent STOP\_SENDING with.
    private(set) var stopSendingCodes: [QUICApplicationErrorCode]

    init(id: QUICStreamID, context: HTTP3ConnectionContext) {
        self.id = id
        self.core = HTTP3StreamCore(kind: .inboundUnidirectional, context: context)
        self.buffer = ContextReceiveBuffer()
        self.stopSendingCodes = []
    }

    /// Whether every byte received so far was read.
    var isDrained: Bool { self.buffer.isEmpty }

    /// Receives `bytes` in one chunk (and the FIN, if `fin`), then visits the stream.
    mutating func receive(_ bytes: [UInt8], fin: Bool = false) {
        self.buffer.append(bytes, fin: fin)
        self.visit(reset: false)
    }

    /// Receives `bytes` one chunk at a time, visiting the stream after each.
    mutating func receive(chunks: [[UInt8]], fin: Bool = false) {
        for (index, chunk) in chunks.enumerated() {
            self.receive(chunk, fin: fin && index == chunks.count - 1)
        }
    }

    /// The peer reset the stream.
    mutating func reset() {
        self.visit(reset: true)
    }

    private mutating func visit(reset: Bool) {
        let context = self.core.context
        let id = self.id
        // The closures can't capture `self` while its buffer is being read, so the buffer is read from a copy.
        var buffer = self.buffer
        defer {
            self.buffer = buffer
        }

        switch self.core.kind {
        case .inboundUnidirectional, .inboundControl, .inboundQPACKEncoder, .inboundQPACKDecoder:
            if reset {
                context.unidirectionalStreamReset(self.core, streamID: id)
            }

            var minimum = context.unidirectionalReadMinimum(self.core)
            reading: while true {
                let kindBefore = self.core.kind
                let needBefore = self.core.streamTypeNeed
                let outcome = buffer.read(minContiguousBytes: minimum) { bytes in
                    context.consumeUnidirectional(&self.core, bytes, streamID: id)
                }
                let typeProgressed = kindBefore != self.core.kind || needBefore != self.core.streamTypeNeed

                switch context.unidirectionalReadCompleted(
                    &self.core,
                    outcome,
                    consumedType: typeProgressed,
                    streamID: id
                ) {
                case .readAgain:
                    minimum = context.unidirectionalReadMinimum(self.core)
                case .done:
                    break reading
                case .stopSending(let code):
                    self.stopSendingCodes.append(code)
                    _ = buffer.read(minContiguousBytes: 1) { bytes in bytes.byteCount }
                    break reading
                }
            }

        case .rejected, .discarded:
            _ = buffer.read(minContiguousBytes: 1) { bytes in bytes.byteCount }

        case .request, .outboundControl:
            Issue.record("\(self.core.kind) isn't an inbound unidirectional stream")
        }
    }
}

@available(anyAppleOS 27, *)
extension ContextBytes {
    static func streamType(_ type: HTTP3StreamType.Unidirectional) -> [UInt8] {
        self.varint(type.rawValue)
    }

    static func settingsFrame(_ settings: HTTP3Settings) -> [UInt8] {
        contextEncodeWithExactRoom(HTTP3FrameEncoder.Length.settingsFrame(settings)) {
            HTTP3FrameEncoder.encodeSettingsFrame(settings, into: &$0)
        }
    }

    static func goawayFrame(_ id: HTTP3GoawayID) -> [UInt8] {
        contextEncodeWithExactRoom(HTTP3FrameEncoder.Length.goawayFrame(id)) {
            HTTP3FrameEncoder.encodeGoawayFrame(id, into: &$0)
        }
    }
}

/// A decoded frame, with the pieces of a DATA frame joined up.
@available(anyAppleOS 27, *)
enum ContextDecodedFrame: Equatable {
    case headers([HTTPField])
    case data([UInt8])
    case other(HTTP3PartialFrameOrUnknown)
}

/// Decodes all of `bytes` with the channel based stack's decoders: ``HTTP3FrameDecoder``, and the
/// ``StaticQPACKDecoder`` for field sections.
@available(anyAppleOS 27, *)
func contextDecodeFrames(
    _ bytes: [UInt8],
    sourceLocation: SourceLocation = #_sourceLocation
) throws
    -> [ContextDecodedFrame]
{
    var decoder = HTTP3FrameDecoder()
    var buffer = ByteBuffer(bytes: bytes)
    var frames: [ContextDecodedFrame] = []
    while let frame = try decoder.decode(buffer: &buffer) {
        switch frame {
        case .known(.headers(let headers)):
            frames.append(.headers(try StaticQPACKDecoder().decodeFieldSection(headers.fieldSection.readableBytesSpan)))
        case .known(.data(let data)):
            if case .data(let previous) = frames.last {
                frames[frames.count - 1] = .data(previous + Array(data.payload.readableBytesView))
            } else {
                frames.append(.data(Array(data.payload.readableBytesView)))
            }
        default:
            frames.append(.other(frame))
        }
    }
    #expect(buffer.readableBytes == 0, sourceLocation: sourceLocation)
    #expect(!decoder.hasPartialFrame, sourceLocation: sourceLocation)
    return frames
}
