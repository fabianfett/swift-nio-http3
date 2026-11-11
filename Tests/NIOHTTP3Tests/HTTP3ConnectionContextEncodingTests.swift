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
import Testing

@_spi(PackageInternal) @testable import HTTP3
@testable import NIOHTTP3

struct HTTP3ConnectionContextEncodingTests {
    @available(anyAppleOS 27, *)
    static var request: HTTPRequest {
        var request = HTTPRequest(method: .post, scheme: "https", authority: "example.com", path: "/upload")
        request.headerFields[.contentType] = "application/json"
        request.headerFields[HTTPField.Name("x-custom")!] = "a value which huffman coding makes shorter"
        return request
    }

    @available(anyAppleOS 27, *)
    static var response: HTTPResponse {
        var response = HTTPResponse(status: .created)
        response.headerFields[.server] = "swift-nio-http3"
        return response
    }

    @available(anyAppleOS 27, *)
    static var trailers: HTTPFields {
        [HTTPField.Name("x-checksum")!: "0123456789abcdef", HTTPField.Name("x-status")!: "done"]
    }

    /// The body of a message, if it has one.
    enum Body: CaseIterable {
        case none
        case empty
        case short
        // Long enough for the DATA frame's length to take four bytes.
        case long

        var buffer: ByteBuffer? {
            switch self {
            case .none: nil
            case .empty: ByteBuffer()
            case .short: ByteBuffer(string: "Hello")
            case .long: ByteBuffer(repeating: 0x2A, count: 16384)
            }
        }
    }

    /// The frames a message with `body` and `trailers` decodes to, after its head.
    @available(anyAppleOS 27, *)
    static func expectBodyAndTrailers(
        _ frames: ArraySlice<ContextDecodedFrame>,
        body: Body,
        trailers: HTTPFields?,
        sourceLocation: SourceLocation = #_sourceLocation
    ) throws {
        var frames = frames
        // An empty body is no DATA frame at all.
        if let body = body.buffer, body.readableBytes > 0 {
            #expect(frames.popFirst() == .data(Array(body.readableBytesView)), sourceLocation: sourceLocation)
        }
        if let trailers {
            guard case .headers(let fields) = frames.popFirst() else {
                Issue.record("Expected the trailers", sourceLocation: sourceLocation)
                return
            }
            #expect(try HTTP3MessageDecoding.trailers(fields: fields) == trailers, sourceLocation: sourceLocation)
        }
        #expect(frames.isEmpty, sourceLocation: sourceLocation)
    }

    // MARK: Messages

    @available(anyAppleOS 27, *)
    @Test(arguments: Body.allCases, [true, false])
    func requestRoundTrips(body: Body, withTrailers: Bool) throws {
        let harness = try ContextHarness.client()
        let context = harness.context
        let trailers = withTrailers ? Self.trailers : nil

        let length = context.messageLength(Self.request, body: body.buffer, trailers: trailers)
        let bytes = contextEncodeWithExactRoom(length.maxLength) {
            context.appendMessage(Self.request, body: body.buffer, trailers: trailers, length: length, into: &$0)
        }

        let frames = try contextDecodeFrames(bytes)
        guard case .headers(let fields) = frames.first else {
            Issue.record("Expected the head, got \(frames)")
            return
        }
        #expect(try HTTP3MessageDecoding.request(fields: fields, extendedConnectSupported: false) == Self.request)
        try Self.expectBodyAndTrailers(frames.dropFirst(), body: body, trailers: trailers)
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: Body.allCases, [true, false])
    func responseRoundTrips(body: Body, withTrailers: Bool) throws {
        let harness = try ContextHarness.server()
        let context = harness.context
        let trailers = withTrailers ? Self.trailers : nil

        let length = context.messageLength(Self.response, body: body.buffer, trailers: trailers)
        let bytes = contextEncodeWithExactRoom(length.maxLength) {
            context.appendMessage(Self.response, body: body.buffer, trailers: trailers, length: length, into: &$0)
        }

        let frames = try contextDecodeFrames(bytes)
        guard case .headers(let fields) = frames.first else {
            Issue.record("Expected the head, got \(frames)")
            return
        }
        #expect(try HTTP3MessageDecoding.response(fields: fields) == Self.response)
        try Self.expectBodyAndTrailers(frames.dropFirst(), body: body, trailers: trailers)
    }

    @available(anyAppleOS 27, *)
    @Test func messageLengthAddsUpItsFrames() throws {
        let harness = try ContextHarness.client()
        let context = harness.context
        let body = ByteBuffer(string: "Hello")

        let head = context.messageLength(Self.request, body: nil, trailers: nil).maxLength
        let trailers = context.trailersLength(Self.trailers).maxLength

        #expect(
            head
                == HTTP3FrameEncoder.Length.headersFrame(
                    maxPayloadLength: HTTP3MessageEncoding.maxFieldSectionLength(of: Self.request)
                )
        )
        #expect(context.messageLength(Self.request, body: ByteBuffer(), trailers: nil).maxLength == head)
        #expect(
            context.messageLength(Self.request, body: body, trailers: Self.trailers).maxLength
                == head + HTTP3ConnectionContext.dataFrameLength(copying: body) + trailers
        )
    }

    @available(anyAppleOS 27, *)
    @Test func trailersRoundTrip() throws {
        let harness = try ContextHarness.server()
        let context = harness.context

        let length = context.trailersLength(Self.trailers)
        let bytes = contextEncodeWithExactRoom(length.maxLength) {
            context.appendTrailers(Self.trailers, length: length, into: &$0)
        }

        let frames = try contextDecodeFrames(bytes)
        try Self.expectBodyAndTrailers(frames[...], body: .none, trailers: Self.trailers)
    }

    @available(anyAppleOS 27, *)
    @Test func messageAppendsAfterWhatIsAlreadyThere() throws {
        let harness = try ContextHarness.server()
        let context = harness.context
        let body = ByteBuffer(string: "Hello")

        let length = context.messageLength(Self.response, body: body, trailers: nil)
        let bytes = contextEncodeWithExactRoom(2 + length.maxLength) { output in
            output.append(0xAA)
            output.append(0xBB)
            context.appendMessage(Self.response, body: body, trailers: nil, length: length, into: &output)
        }

        #expect(bytes.prefix(2) == [0xAA, 0xBB])
        let frames = try contextDecodeFrames(Array(bytes.dropFirst(2)))
        #expect(frames.count == 2)
        #expect(frames.last == .data(Array("Hello".utf8)))
    }

    /// The parts of a message which are field sections.
    enum FieldSection: CaseIterable {
        case requestHead
        case responseHead
        case trailers
    }

    /// Encodes `section` as `context` does, checks it round trips, and returns the number of bytes it took.
    @available(anyAppleOS 27, *)
    static func encodedLength(of section: FieldSection, context: HTTP3ConnectionContext) throws -> Int {
        let bytes: [UInt8]
        switch section {
        case .requestHead:
            let length = context.messageLength(Self.request, body: nil, trailers: nil)
            bytes = contextEncodeWithExactRoom(length.maxLength) {
                context.appendMessage(Self.request, body: nil, trailers: nil, length: length, into: &$0)
            }
        case .responseHead:
            let length = context.messageLength(Self.response, body: nil, trailers: nil)
            bytes = contextEncodeWithExactRoom(length.maxLength) {
                context.appendMessage(Self.response, body: nil, trailers: nil, length: length, into: &$0)
            }
        case .trailers:
            let length = context.trailersLength(Self.trailers)
            bytes = contextEncodeWithExactRoom(length.maxLength) {
                context.appendTrailers(Self.trailers, length: length, into: &$0)
            }
        }

        guard case .headers(let fields) = try contextDecodeFrames(bytes).first else {
            Issue.record("Expected a HEADERS frame")
            return bytes.count
        }
        switch section {
        case .requestHead:
            #expect(try HTTP3MessageDecoding.request(fields: fields, extendedConnectSupported: false) == Self.request)
        case .responseHead:
            #expect(try HTTP3MessageDecoding.response(fields: fields) == Self.response)
        case .trailers:
            #expect(try HTTP3MessageDecoding.trailers(fields: fields) == Self.trailers)
        }
        return bytes.count
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: FieldSection.allCases)
    func preferHuffmanEncodingIsHonoured(section: FieldSection) throws {
        var lengths: [Int] = []
        for preferHuffmanEncoding in [true, false] {
            var configuration = HTTP3StreamsConfiguration()
            configuration.preferHuffmanEncoding = preferHuffmanEncoding
            let harness = try ContextHarness(isServer: section != .requestHead, configuration: configuration)
            lengths.append(try Self.encodedLength(of: section, context: harness.context))
        }
        // The values are all shorter with Huffman coding.
        #expect(lengths[0] < lengths[1])
    }

    // MARK: DATA frames

    /// Payload lengths either side of where the frame's length takes another byte.
    static let payloadLengths = [1, 63, 64, 16383, 16384]

    @available(anyAppleOS 27, *)
    @Test(arguments: Self.payloadLengths)
    func dataFrameCopyingTheBody(payloadLength: Int) throws {
        // Only the readable bytes are copied.
        var body = ByteBuffer(repeating: 0xFF, count: 3)
        body.writeRepeatingByte(0x2A, count: payloadLength)
        body.moveReaderIndex(forwardBy: 3)

        let length = HTTP3ConnectionContext.dataFrameLength(copying: body)
        let bytes = contextEncodeWithExactRoom(length) {
            HTTP3ConnectionContext.appendDataFrame(copying: body, into: &$0)
        }

        #expect(bytes.count == length)
        #expect(try contextDecodeFrames(bytes) == [.data(Array(body.readableBytesView))])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [0] + Self.payloadLengths)
    func dataFrameHeader(payloadLength: Int) throws {
        let length = HTTP3ConnectionContext.dataFrameHeaderLength(payloadLength: payloadLength)
        let header = contextEncodeWithExactRoom(length) {
            HTTP3ConnectionContext.appendDataFrameHeader(payloadLength: payloadLength, into: &$0)
        }
        #expect(header.count == length)

        let payload = [UInt8](repeating: 0x2A, count: payloadLength)
        let frames = try contextDecodeFrames(header + payload)
        #expect(frames == [.data(payload)])
    }
}
