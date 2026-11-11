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
import Logging
import NIOCore
import NIOEmbedded
import NIOQUICHelpers
@_spi(PackageInternal) import QPACK
// Public, for the conformance of the `@usableFromInline` HTTP3ConnectionContext to CustomTestReflectable.
public import Testing

@_spi(PackageInternal) @testable import HTTP3
@testable import NIOHTTP3

/// Records the user outbound events sent down the connection channel, which is how the context closes the
/// connection.
final class ContextCloseEventRecorder: ChannelOutboundHandler {
    typealias OutboundIn = ByteBuffer

    private(set) var closeEvents: [QUICCloseConnectionEvent] = []
    private(set) var otherEvents: Int = 0

    func triggerUserOutboundEvent(context: ChannelHandlerContext, event: Any, promise: EventLoopPromise<Void>?) {
        if let event = event as? QUICCloseConnectionEvent {
            self.closeEvents.append(event)
        } else {
            self.otherEvents += 1
        }
        promise?.succeed()
    }
}

/// Reflecting an `EmbeddedChannel` traps, which a failed expectation does to describe what it captured. The types
/// which reach one only show what the tests look at.
@available(anyAppleOS 27, *)
extension HTTP3ConnectionContext: CustomTestReflectable {
    var customTestMirror: Mirror {
        Mirror(
            self,
            children: [
                "isServer": self.isServer,
                "isClosing": self.isClosing,
                "connectionError": self.connectionError as Any,
            ]
        )
    }
}

@available(anyAppleOS 27, *)
extension ContextHarness: CustomTestReflectable {
    var customTestMirror: Mirror {
        Mirror(self, children: ["context": self.context, "closeEvents": self.recorder.closeEvents.count])
    }
}

/// A connection context on an `EmbeddedChannel`, which records how the context closes the connection.
@available(anyAppleOS 27, *)
struct ContextHarness {
    let channel: EmbeddedChannel
    let recorder: ContextCloseEventRecorder
    let context: HTTP3ConnectionContext

    init(
        isServer: Bool,
        settings: HTTP3Settings = HTTP3Settings(),
        configuration: HTTP3StreamsConfiguration = HTTP3StreamsConfiguration()
    ) throws {
        self.channel = EmbeddedChannel()
        self.recorder = ContextCloseEventRecorder()
        try self.channel.pipeline.syncOperations.addHandler(self.recorder)
        self.context = HTTP3ConnectionContext(
            isServer: isServer,
            settings: settings,
            configuration: configuration,
            channel: self.channel,
            logger: Logger(label: "HTTP3ConnectionContextTests", factory: { _ in SwiftLogNoOpLogHandler() })
        )
    }

    static func server(
        settings: HTTP3Settings = HTTP3Settings(),
        configuration: HTTP3StreamsConfiguration = HTTP3StreamsConfiguration()
    ) throws -> Self {
        try Self(isServer: true, settings: settings, configuration: configuration)
    }

    static func client(
        settings: HTTP3Settings = HTTP3Settings(),
        configuration: HTTP3StreamsConfiguration = HTTP3StreamsConfiguration()
    ) throws -> Self {
        try Self(isServer: false, settings: settings, configuration: configuration)
    }

    /// The close events sent so far. The context sends them on the next loop tick, so the loop is run first.
    func closeEvents() -> [QUICCloseConnectionEvent] {
        self.channel.embeddedEventLoop.run()
        #expect(self.recorder.otherEvents == 0)
        return self.recorder.closeEvents
    }

    /// The H3 error codes of the close events sent so far.
    func closeCodes() -> [HTTP3ErrorCode] {
        self.closeEvents().map { HTTP3ErrorCode(rawValue: $0.code.rawValue) }
    }

}

extension QUICStreamID {
    /// The `index`th stream of `type`: RFC 9000 § 2.1, the two lowest bits of the ID are its type.
    static func contextStream(_ type: QUICStreamType, _ index: UInt64) -> QUICStreamID {
        let typeBits: UInt64
        switch type {
        case .clientInitiatedBidirectional: typeBits = 0
        case .serverInitiatedBidirectional: typeBits = 1
        case .clientInitiatedUnidirectional: typeBits = 2
        case .serverInitiatedUnidirectional: typeBits = 3
        }
        return QUICStreamID(rawValue: index << 2 | typeBits)
    }
}

/// The bytes of the frames and stream types the peer sends.
@available(anyAppleOS 27, *)
enum ContextBytes {
    static func varint(_ value: UInt64) -> [UInt8] {
        var buffer = ByteBuffer()
        buffer.writeEncodedInteger(value, strategy: .quic)
        return Array(buffer.readableBytesView)
    }

    static func frame(type: UInt64, payload: [UInt8]) -> [UInt8] {
        self.varint(type) + self.varint(UInt64(payload.count)) + payload
    }

    static func headersFrame(request: HTTPRequest) -> [UInt8] {
        let maxFieldSectionLength = HTTP3MessageEncoding.maxFieldSectionLength(of: request)
        return contextEncodeWithExactRoom(
            HTTP3FrameEncoder.Length.headersFrame(maxPayloadLength: maxFieldSectionLength)
        ) {
            HTTP3MessageEncoding.appendHeadersFrame(
                request: request,
                maxFieldSectionLength: maxFieldSectionLength,
                into: &$0,
                preferHuffmanEncoding: false
            )
        }
    }

    static func headersFrame(response: HTTPResponse) -> [UInt8] {
        let maxFieldSectionLength = HTTP3MessageEncoding.maxFieldSectionLength(of: response)
        return contextEncodeWithExactRoom(
            HTTP3FrameEncoder.Length.headersFrame(maxPayloadLength: maxFieldSectionLength)
        ) {
            HTTP3MessageEncoding.appendHeadersFrame(
                response: response,
                maxFieldSectionLength: maxFieldSectionLength,
                into: &$0,
                preferHuffmanEncoding: false
            )
        }
    }
}

/// Runs `encode` on a span of exactly `length` bytes, and returns the bytes it wrote.
///
/// Writing more than `length` bytes traps, so a length which is too small fails the test.
@available(anyAppleOS 27, *)
func contextEncodeWithExactRoom(_ length: Int, _ encode: (inout OutputRawSpan) -> Void) -> [UInt8] {
    var bytes = [UInt8](repeating: 0, count: length)
    let written = bytes.withUnsafeMutableBytes { buffer in
        var output = OutputRawSpan(buffer: buffer, initializedCount: 0)
        encode(&output)
        return output.finalize(for: buffer)
    }
    bytes.removeLast(length - written)
    return bytes
}
