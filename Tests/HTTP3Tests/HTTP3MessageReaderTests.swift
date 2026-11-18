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
import NIOQUICHelpers
import Testing

@_spi(PackageInternal) @testable import HTTP3

/// The receive side of a QUIC stream, as `QUICStream.read(minContiguousBytes:_:)` hands it over.
struct FakeQUICStream {
    /// The bytes the stack holds for the stream, in the discontiguous buffers they arrived in.
    private(set) var buffers: [[UInt8]] = []
    /// Whether the peer finished the stream.
    private(set) var finReceived = false
    /// The `minContiguousBytes` of every read.
    private(set) var reads: [Int] = []

    var heldBytes: Int {
        self.buffers.reduce(0) { $0 + $1.count }
    }

    mutating func receive(_ bytes: [UInt8], fin: Bool = false) {
        if !bytes.isEmpty {
            self.buffers.append(bytes)
        }
        self.finReceived = self.finReceived || fin
    }

    /// Hands the bytes to `body` until it takes none: a buffer as it is if it's long enough, otherwise exactly
    /// `minContiguousBytes` coalesced out of several. Fewer bytes are only handed over once the stream has ended.
    ///
    /// - Returns: Whether the read reached the end of the stream.
    @available(anyAppleOS 27, *)
    mutating func read(minContiguousBytes: Int, _ body: (borrowing RawSpan) -> Int) -> Bool {
        self.reads.append(minContiguousBytes)
        let minimum = max(minContiguousBytes, 1)
        while !self.buffers.isEmpty {
            let available = self.heldBytes
            if available < minimum && !self.finReceived {
                break
            }
            let wanted = min(minimum, available)
            let chunk = self.buffers[0].count >= wanted ? self.buffers[0] : Array(self.buffers.joined().prefix(wanted))
            let consumed = body(chunk.span.bytes)
            precondition((0...chunk.count).contains(consumed), "Consumed \(consumed) of \(chunk.count) bytes")
            if consumed == 0 {
                break
            }
            self.removeFirst(consumed)
        }

        return self.buffers.isEmpty && self.finReceived
    }

    private mutating func removeFirst(_ count: Int) {
        var remaining = count
        while remaining > 0 {
            if self.buffers[0].count <= remaining {
                remaining -= self.buffers.removeFirst().count
            } else {
                self.buffers[0].removeFirst(remaining)
                remaining = 0
            }
        }
    }
}

/// Drives an ``HTTP3MessageReader`` and its validator like `HTTP3StreamState._readPart` does.
@available(anyAppleOS 27, *)
struct MessageReaderDriver: ~Copyable {
    enum Event: Equatable {
        case requestHead(HTTPRequest)
        case responseHead(HTTPResponse)
        /// The body bytes the body closure took since the last `.body` part.
        case body([UInt8])
        case end(HTTPFields?)
        case streamError(
            HTTP3Error.Code,
            HTTP3ErrorCode?,
            stopSending: QUICApplicationErrorCode?,
            reset: QUICApplicationErrorCode?
        )
        case connectionError(HTTP3Error.Code, HTTP3ErrorCode?)
        case error(HTTP3Error.Code, HTTP3ErrorCode?)

        /// A stream error which sends STOP_SENDING and RESET_STREAM with the error's code.
        static func streamError(_ code: HTTP3Error.Code, _ errorCode: HTTP3ErrorCode) -> Self {
            .streamError(
                code,
                errorCode,
                stopSending: QUICApplicationErrorCode(errorCode),
                reset: QUICApplicationErrorCode(errorCode)
            )
        }

        var isError: Bool {
            switch self {
            case .requestHead, .responseHead, .body, .end: false
            case .streamError, .connectionError, .error: true
            }
        }
    }

    var reader: HTTP3MessageReader
    var validator: HTTP3RequestStreamValidator
    var stream = FakeQUICStream()
    /// The most body bytes the body closure takes of those it's offered.
    var bodyLimit = Int.max
    private var body: [UInt8] = []

    /// A client has written its request head, unless `requestWritten` is false, so that it may read a response.
    init(
        isServer: Bool,
        requestWritten: Bool = true,
        extendedConnectSupported: Bool = false,
        maximumHeadersLength: Int = 16_384
    ) throws {
        self.reader = HTTP3MessageReader(
            extendedConnectSupported: extendedConnectSupported,
            maximumHeadersLength: maximumHeadersLength
        )
        self.validator = HTTP3RequestStreamValidator(connectionType: isServer ? .server : .client)
        if !isServer && requestWritten {
            try self.validator.willWriteHead(isInformational: false)
            self.reader.requestMethod = .get
        }
    }

    /// One `_readPart` call: the next part, or `nil` if there's none right now.
    mutating func readPart() -> Event? {
        var afterRead = false
        var reads = 0
        while true {
            switch self.reader.nextAction(afterRead: afterRead, validator: &self.validator) {
            case .read(let minimum):
                // A part never takes more than a few reads: fail rather than spin.
                reads += 1
                if reads > 100 {
                    Issue.record("The reader keeps asking to read")
                    return nil
                }
                // The closures can't capture `self` while its stream is being read, so the stream is read from a copy.
                var stream = self.stream
                var body = self.body
                let limit = self.bodyLimit
                let endOfStream = stream.read(minContiguousBytes: minimum) { bytes in
                    self.reader.consume(bytes, validator: &self.validator) { payload in
                        let taken = min(limit, payload.byteCount)
                        payload.extracting(0..<taken).withUnsafeBytes { body.append(contentsOf: $0) }
                        return taken
                    }
                }
                if endOfStream {
                    self.reader.peerFinished()
                }
                self.stream = stream
                self.body = body
                afterRead = true

            case .part(.requestHead(let head)):
                return .requestHead(head)
            case .part(.responseHead(let head)):
                return .responseHead(head)
            case .part(.body):
                defer { self.body = [] }
                return .body(self.body)
            case .part(.end(let trailers)):
                return .end(trailers)
            case .finished:
                return nil
            case .streamError(let error, let stopSending, let reset):
                return .streamError(error.code, error.h3ErrorCode, stopSending: stopSending, reset: reset)
            case .connectionError(let error):
                return .connectionError(error.code, error.h3ErrorCode)
            case .error(let error):
                return .error(error.code, error.h3ErrorCode)
            }
        }
    }

    /// Reads parts until there are none right now, like a visit of the stream. An error ends the visit, as it's
    /// thrown.
    mutating func visit() -> [Event] {
        var events: [Event] = []
        while let event = self.readPart() {
            events.append(event)
            if event.isError {
                break
            }
        }
        return events
    }

    /// Receives `bytes` as one buffer, then visits the stream.
    mutating func visit(receiving bytes: [UInt8], fin: Bool = false) -> [Event] {
        self.stream.receive(bytes, fin: fin)
        return self.visit()
    }
}

/// A message whose bytes are split at every position.
enum SplitMessage: CaseIterable, Sendable {
    /// A request with a body made of several DATA frames, an empty one and an unknown frame.
    case request
    /// A request with trailers and no body.
    case requestWithTrailers
    /// An interim response, then the final one with a body whose DATA frame has a two byte length.
    case response
}

struct HTTP3MessageReaderTests {
    @available(anyAppleOS 27, *)
    typealias Event = MessageReaderDriver.Event

    // MARK: Messages

    static var request: HTTPRequest {
        var request = HTTPRequest(method: .post, scheme: "https", authority: "example.com", path: "/upload")
        request.headerFields[.contentType] = "text/plain"
        request.headerFields[HTTPField.Name("x-padding")!] = String(repeating: "p", count: 80)
        return request
    }

    static var trailers: HTTPFields {
        [HTTPField.Name("x-checksum")!: "1234"]
    }

    /// The type of a frame which is reserved for greasing (RFC 9114 § 7.2.8), so of an unknown type.
    static let unknownFrameType: UInt64 = 0x21

    @available(anyAppleOS 27, *)
    static func headersFrame(_ request: HTTPRequest) -> [UInt8] {
        let maxLength = HTTP3MessageEncoding.maxFieldSectionLength(of: request)
        return Self.encode(HTTP3FrameEncoder.Length.headersFrame(maxPayloadLength: maxLength)) {
            HTTP3MessageEncoding.appendHeadersFrame(
                request: request,
                maxFieldSectionLength: maxLength,
                into: &$0,
                preferHuffmanEncoding: true
            )
        }
    }

    @available(anyAppleOS 27, *)
    static func headersFrame(_ response: HTTPResponse) -> [UInt8] {
        let maxLength = HTTP3MessageEncoding.maxFieldSectionLength(of: response)
        return Self.encode(HTTP3FrameEncoder.Length.headersFrame(maxPayloadLength: maxLength)) {
            HTTP3MessageEncoding.appendHeadersFrame(
                response: response,
                maxFieldSectionLength: maxLength,
                into: &$0,
                preferHuffmanEncoding: true
            )
        }
    }

    @available(anyAppleOS 27, *)
    static func headersFrame(trailers: HTTPFields) -> [UInt8] {
        let maxLength = HTTP3MessageEncoding.maxFieldSectionLength(of: trailers)
        return Self.encode(HTTP3FrameEncoder.Length.headersFrame(maxPayloadLength: maxLength)) {
            HTTP3MessageEncoding.appendHeadersFrame(
                trailers: trailers,
                maxFieldSectionLength: maxLength,
                into: &$0,
                preferHuffmanEncoding: true
            )
        }
    }

    @available(anyAppleOS 27, *)
    static func dataFrame(_ payload: [UInt8]) -> [UInt8] {
        let header = Self.encode(HTTP3FrameEncoder.Length.dataFrameHeader(payloadLength: payload.count)) {
            HTTP3FrameEncoder.encodeDataFrameHeader(payloadLength: payload.count, into: &$0)
        }
        return header + payload
    }

    /// A frame of any type, with a raw payload.
    static func frame(type: UInt64, payload: [UInt8]) -> [UInt8] {
        Self.varint(type) + Self.varint(UInt64(payload.count)) + payload
    }

    /// A HEADERS frame carrying a field section with the encoded field `lines`, behind a prefix which references no
    /// dynamic table entries.
    static func headersFrame(fieldLines lines: [UInt8]) -> [UInt8] {
        Self.frame(type: 0x01, payload: [0x00, 0x00] + lines)
    }

    /// `value` as a QUIC variable-length integer in as few bytes as possible.
    static func varint(_ value: UInt64) -> [UInt8] {
        let length =
            switch value {
            case 0..<(1 << 6): 1
            case 0..<(1 << 14): 2
            case 0..<(1 << 30): 4
            default: 8
            }
        let tag = UInt64(length.trailingZeroBitCount) << (length * 8 - 2)
        let encoded = value | tag
        return (0..<length).reversed().map { UInt8(truncatingIfNeeded: encoded >> ($0 * 8)) }
    }

    @available(anyAppleOS 27, *)
    static func encode(_ maxLength: Int, _ append: (inout OutputRawSpan) -> Void) -> [UInt8] {
        var bytes = [UInt8](repeating: 0, count: maxLength)
        let length = bytes.withUnsafeMutableBytes { buffer in
            var output = OutputRawSpan(buffer: buffer, initializedCount: 0)
            append(&output)
            return output.finalize(for: buffer)
        }
        return Array(bytes.prefix(length))
    }

    /// The payload length of the frame starting at `bytes`.
    @available(anyAppleOS 27, *)
    static func payloadLength(ofFrame bytes: [UInt8]) throws -> Int {
        guard case .value(_, let typeLength) = QUICVarint.read(bytes.span.bytes, at: 0),
            case .value(let length, _) = QUICVarint.read(bytes.span.bytes, at: typeLength)
        else {
            throw TestError("Not a frame")
        }
        return Int(length)
    }

    /// Merges consecutive `.body` events, whose boundaries depend on how the bytes arrived.
    @available(anyAppleOS 27, *)
    static func mergingBodies(_ events: [Event]) -> [Event] {
        var merged: [Event] = []
        for event in events {
            if case .body(let next) = event, case .body(let previous) = merged.last {
                merged[merged.count - 1] = .body(previous + next)
            } else {
                merged.append(event)
            }
        }
        return merged
    }

    @available(anyAppleOS 27, *)
    static func message(_ message: SplitMessage) -> (isServer: Bool, bytes: [UInt8], events: [Event]) {
        switch message {
        case .request:
            let bytes =
                Self.headersFrame(Self.request) + Self.dataFrame(Array("hello".utf8))
                + Self.frame(type: Self.unknownFrameType, payload: [1, 2, 3]) + Self.dataFrame([])
                + Self.dataFrame(Array(" world".utf8))
            return (true, bytes, [.requestHead(Self.request), .body(Array("hello world".utf8)), .end(nil)])

        case .requestWithTrailers:
            let bytes = Self.headersFrame(Self.request) + Self.headersFrame(trailers: Self.trailers)
            return (true, bytes, [.requestHead(Self.request), .end(Self.trailers)])

        case .response:
            let body = [UInt8](repeating: 0x42, count: 100)
            let bytes =
                Self.headersFrame(HTTPResponse(status: .earlyHints)) + Self.headersFrame(HTTPResponse(status: .ok))
                + Self.dataFrame(body)
            return (
                false, bytes,
                [
                    .responseHead(HTTPResponse(status: .earlyHints)), .responseHead(HTTPResponse(status: .ok)),
                    .body(body), .end(nil),
                ]
            )
        }
    }

    // MARK: Reading messages

    @available(anyAppleOS 27, *)
    @Test func serverReadsRequest() throws {
        var driver = try MessageReaderDriver(isServer: true)
        #expect(!driver.reader.isComplete)

        let bytes = Self.headersFrame(Self.request) + Self.dataFrame(Array("hello".utf8))
        #expect(driver.visit(receiving: bytes) == [.requestHead(Self.request), .body(Array("hello".utf8))])
        #expect(!driver.reader.isComplete)

        #expect(driver.visit(receiving: Self.dataFrame(Array(" world".utf8))) == [.body(Array(" world".utf8))])
        #expect(driver.visit(receiving: [], fin: true) == [.end(nil)])
        #expect(driver.reader.isComplete)
        #expect(driver.visit() == [])
    }

    @available(anyAppleOS 27, *)
    @Test func serverReadsRequestWithTrailers() throws {
        var driver = try MessageReaderDriver(isServer: true)

        #expect(driver.visit(receiving: Self.headersFrame(Self.request)) == [.requestHead(Self.request)])
        #expect(driver.visit(receiving: Self.dataFrame([1, 2, 3])) == [.body([1, 2, 3])])
        #expect(driver.visit(receiving: Self.headersFrame(trailers: Self.trailers)) == [.end(Self.trailers)])
        // Trailers end the message, but it's only complete with the FIN.
        #expect(!driver.reader.isComplete)
        #expect(driver.visit(receiving: [], fin: true) == [])
        #expect(driver.reader.isComplete)
    }

    @available(anyAppleOS 27, *)
    @Test func emptyTrailersEndTheMessageWithoutFields() throws {
        var driver = try MessageReaderDriver(isServer: true)

        let bytes = Self.headersFrame(Self.request) + Self.headersFrame(fieldLines: [])
        #expect(driver.visit(receiving: bytes, fin: true) == [.requestHead(Self.request), .end(nil)])
        #expect(driver.reader.isComplete)
    }

    @available(anyAppleOS 27, *)
    @Test func bodyIsReportedBeforeTrailersInTheSameRead() throws {
        var driver = try MessageReaderDriver(isServer: true)
        #expect(driver.visit(receiving: Self.headersFrame(Self.request)) == [.requestHead(Self.request)])

        let bytes = Self.dataFrame([1, 2, 3]) + Self.headersFrame(trailers: Self.trailers)
        let events = driver.visit(receiving: bytes, fin: true)
        #expect(events == [.body([1, 2, 3]), .end(Self.trailers)])
        #expect(driver.reader.isComplete)
    }

    @available(anyAppleOS 27, *)
    @Test func clientReadsInterimAndFinalResponses() throws {
        var driver = try MessageReaderDriver(isServer: false)

        let bytes =
            Self.headersFrame(HTTPResponse(status: .continue)) + Self.headersFrame(HTTPResponse(status: .earlyHints))
            + Self.headersFrame(HTTPResponse(status: .ok)) + Self.dataFrame([7])
        let events = driver.visit(receiving: bytes, fin: true)
        #expect(
            events == [
                .responseHead(HTTPResponse(status: .continue)), .responseHead(HTTPResponse(status: .earlyHints)),
                .responseHead(HTTPResponse(status: .ok)), .body([7]), .end(nil),
            ]
        )
        #expect(driver.reader.isComplete)
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func extendedConnect(supported: Bool) throws {
        var request = HTTPRequest(method: .connect, scheme: "https", authority: "example.com", path: "/chat")
        request.extendedConnectProtocol = "websocket"
        var driver = try MessageReaderDriver(isServer: true, extendedConnectSupported: supported)

        let events = driver.visit(receiving: Self.headersFrame(request))
        if supported {
            #expect(events == [.requestHead(request)])
        } else {
            // RFC 8441 § 3: only after SETTINGS_ENABLE_CONNECT_PROTOCOL. A malformed request (RFC 9114 § 4.1.2).
            #expect(events == [.streamError(.extendedConnectNotEnabled, .messageError)])
        }
    }

    @available(anyAppleOS 27, *)
    @Test func zeroLengthDataIsNoBody() throws {
        var driver = try MessageReaderDriver(isServer: true)

        let bytes = Self.headersFrame(Self.request) + Self.dataFrame([]) + Self.dataFrame([])
        #expect(driver.visit(receiving: bytes, fin: true) == [.requestHead(Self.request), .end(nil)])
    }

    // MARK: Splitting

    @available(anyAppleOS 27, *)
    @Test(arguments: SplitMessage.allCases)
    func splitAtEveryPosition(_ message: SplitMessage) throws {
        let (isServer, bytes, expected) = Self.message(message)
        for split in 1..<bytes.count {
            var driver = try MessageReaderDriver(isServer: isServer)
            var events = driver.visit(receiving: Array(bytes[..<split]))
            events += driver.visit(receiving: Array(bytes[split...]), fin: true)
            #expect(Self.mergingBodies(events) == expected, "split at \(split)")
            #expect(driver.reader.isComplete)
        }
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: SplitMessage.allCases)
    func everyByteInItsOwnBuffer(_ message: SplitMessage) throws {
        // The stack holds the bytes in discontiguous buffers, which a read coalesces where the reader needs it.
        let (isServer, bytes, expected) = Self.message(message)
        var driver = try MessageReaderDriver(isServer: isServer)
        for byte in bytes {
            driver.stream.receive([byte])
        }
        driver.stream.receive([], fin: true)

        #expect(Self.mergingBodies(driver.visit()) == expected)
        #expect(driver.reader.isComplete)
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: SplitMessage.allCases)
    func everyByteInItsOwnVisit(_ message: SplitMessage) throws {
        let (isServer, bytes, expected) = Self.message(message)
        var driver = try MessageReaderDriver(isServer: isServer)
        var events: [Event] = []
        for (index, byte) in bytes.enumerated() {
            events += driver.visit(receiving: [byte], fin: index == bytes.count - 1)
        }

        #expect(Self.mergingBodies(events) == expected)
        #expect(driver.reader.isComplete)
    }

    @available(anyAppleOS 27, *)
    @Test func headersPayloadStraddlingReadsIsCoalesced() throws {
        let frame = Self.headersFrame(Self.request)
        let payloadLength = try Self.payloadLength(ofFrame: frame)
        let headerLength = frame.count - payloadLength
        var driver = try MessageReaderDriver(isServer: true)

        #expect(driver.visit(receiving: Array(frame[..<(headerLength + 1)])) == [])
        // The reader asks for the whole payload in one piece, and the stack holds on to the byte it has.
        #expect(driver.stream.reads.last == payloadLength)
        #expect(driver.stream.heldBytes == 1)

        #expect(driver.visit(receiving: Array(frame[(headerLength + 1)...])) == [.requestHead(Self.request)])
        #expect(driver.stream.heldBytes == 0)
    }

    @available(anyAppleOS 27, *)
    @Test func frameHeaderStraddlingReadsIsCoalesced() throws {
        // A DATA frame whose length takes two bytes.
        let frame = Self.dataFrame([UInt8](repeating: 1, count: 1000))
        var driver = try MessageReaderDriver(isServer: true)
        #expect(driver.visit(receiving: Self.headersFrame(Self.request)) == [.requestHead(Self.request)])

        #expect(driver.visit(receiving: Array(frame[..<2])) == [])
        // The type and the two bytes of the length.
        #expect(driver.stream.reads.last == 3)

        let events = driver.visit(receiving: Array(frame[2...]))
        #expect(Self.mergingBodies(events) == [.body([UInt8](repeating: 1, count: 1000))])
    }

    // MARK: Unknown frames

    @available(anyAppleOS 27, *)
    @Test(arguments: [0x21, 0x2f, 0x1f * 1000 + 0x21, 0x1f * 100_000 + 0x21, (1 << 62) - 1] as [UInt64])
    func unknownFramesAreIgnored(type: UInt64) throws {
        // RFC 9114 § 9: frames of unknown types MUST be ignored, wherever they appear.
        let unknown = Self.frame(type: type, payload: [9, 9, 9])
        let empty = Self.frame(type: type, payload: [])
        var driver = try MessageReaderDriver(isServer: true)

        var bytes = unknown + Self.headersFrame(Self.request) + unknown + Self.dataFrame([1]) + empty + unknown
        #expect(driver.visit(receiving: bytes) == [.requestHead(Self.request), .body([1])])
        bytes = Self.headersFrame(trailers: Self.trailers) + unknown
        #expect(driver.visit(receiving: bytes, fin: true) == [.end(Self.trailers)])
        #expect(driver.reader.isComplete)
    }

    @available(anyAppleOS 27, *)
    @Test func longUnknownFrameIsSkippedAcrossReads() throws {
        let unknown = Self.frame(type: Self.unknownFrameType, payload: [UInt8](repeating: 0xaa, count: 5000))
        let bytes = Self.headersFrame(Self.request) + unknown + Self.dataFrame([1, 2])
        var driver = try MessageReaderDriver(isServer: true)

        var events: [Event] = []
        var start = 0
        while start < bytes.count {
            let end = min(start + 97, bytes.count)
            events += driver.visit(receiving: Array(bytes[start..<end]), fin: end == bytes.count)
            start = end
        }

        #expect(Self.mergingBodies(events) == [.requestHead(Self.request), .body([1, 2]), .end(nil)])
        // The payload is skipped as it arrives, never coalesced.
        let headersPayloadLength = try Self.payloadLength(ofFrame: bytes)
        #expect(driver.stream.reads.allSatisfy { $0 <= 3 || $0 == headersPayloadLength })
    }

    // MARK: Frames which aren't allowed

    @available(anyAppleOS 27, *)
    @Test(arguments: [0x02, 0x06, 0x08, 0x09] as [UInt64], [true, false])
    func reservedHTTP2FrameTypesAreConnectionErrors(type: UInt64, isServer: Bool) throws {
        // RFC 9114 § 7.2.8: their receipt MUST be treated as a connection error of type H3_FRAME_UNEXPECTED.
        var driver = try MessageReaderDriver(isServer: isServer)
        let events = driver.visit(receiving: Self.frame(type: type, payload: [0]))
        #expect(events == [.connectionError(.forbiddenFrameType, .frameUnexpected)])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [0x03, 0x04, 0x07, 0x0d] as [UInt64], [true, false])
    func controlFramesAreConnectionErrors(type: UInt64, isServer: Bool) throws {
        // RFC 9114 § 7.2: CANCEL_PUSH, SETTINGS, GOAWAY and MAX_PUSH_ID are only allowed on the control stream.
        var driver = try MessageReaderDriver(isServer: isServer)
        let head = isServer ? Self.headersFrame(Self.request) : Self.headersFrame(HTTPResponse(status: .ok))
        let events = driver.visit(receiving: head + Self.frame(type: type, payload: [0]))
        #expect(events.last == .connectionError(.unexpectedFrame, .frameUnexpected))
        #expect(events.count == 2)
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func pushPromiseIsConnectionError(isServer: Bool) throws {
        // RFC 9114 § 7.2.5: a client must not send one, and a server can't send one we didn't allow.
        var driver = try MessageReaderDriver(isServer: isServer)
        let events = driver.visit(receiving: Self.frame(type: 0x05, payload: [0, 0]))
        #expect(events == [.connectionError(.unexpectedFrame, isServer ? .frameUnexpected : .idError)])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func dataBeforeHeadersIsConnectionError(isServer: Bool) throws {
        // RFC 9114 § 4.1: an invalid sequence of frames is a connection error of type H3_FRAME_UNEXPECTED.
        var driver = try MessageReaderDriver(isServer: isServer)
        let events = driver.visit(receiving: Self.dataFrame([1, 2, 3]))
        #expect(events == [.connectionError(.unexpectedFrame, .frameUnexpected)])
    }

    @available(anyAppleOS 27, *)
    @Test func dataAfterInterimResponseIsConnectionError() throws {
        var driver = try MessageReaderDriver(isServer: false)
        let bytes = Self.headersFrame(HTTPResponse(status: .continue)) + Self.dataFrame([1])
        let events = driver.visit(receiving: bytes)
        #expect(
            events == [
                .responseHead(HTTPResponse(status: .continue)), .connectionError(.unexpectedFrame, .frameUnexpected),
            ]
        )
    }

    @available(anyAppleOS 27, *)
    @Test func responseBeforeRequestIsStreamError() throws {
        var driver = try MessageReaderDriver(isServer: false, requestWritten: false)
        let events = driver.visit(receiving: Self.headersFrame(HTTPResponse(status: .ok)))
        #expect(events == [.streamError(.malformedMessage, .messageError)])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func framesAfterTrailersAreConnectionErrors(data: Bool) throws {
        var driver = try MessageReaderDriver(isServer: true)
        let bytes = Self.headersFrame(Self.request) + Self.headersFrame(trailers: Self.trailers)
        #expect(driver.visit(receiving: bytes) == [.requestHead(Self.request), .end(Self.trailers)])

        // An unknown frame is still ignored.
        #expect(driver.visit(receiving: Self.frame(type: Self.unknownFrameType, payload: [1])) == [])

        let frame = data ? Self.dataFrame([1]) : Self.headersFrame(trailers: Self.trailers)
        #expect(driver.visit(receiving: frame) == [.connectionError(.unexpectedFrame, .frameUnexpected)])
    }

    // MARK: Malformed HEADERS

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func headersLongerThanTheMaximumAreExcessiveLoad(trailers: Bool) throws {
        // The trailers are longer than the head.
        let head = Self.headersFrame(Self.request)
        let longTrailers: HTTPFields = [HTTPField.Name("x-checksum")!: String(repeating: "c", count: 200)]
        let frame = trailers ? Self.headersFrame(trailers: longTrailers) : head
        let payloadLength = try Self.payloadLength(ofFrame: frame)

        // Exactly the maximum is fine.
        var driver = try MessageReaderDriver(isServer: true, maximumHeadersLength: payloadLength)
        var events = driver.visit(receiving: (trailers ? head : []) + frame)
        #expect(events.last == (trailers ? .end(longTrailers) : .requestHead(Self.request)))

        // RFC 9114 § 10.5: refused as soon as the frame's length is known, without waiting for the payload.
        driver = try MessageReaderDriver(isServer: true, maximumHeadersLength: payloadLength - 1)
        let headerLength = frame.count - payloadLength
        events = driver.visit(receiving: (trailers ? head : []) + Array(frame[..<headerLength]))
        #expect(events.last == .connectionError(.invalidFramePayload, .excessiveLoad))
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [[0x00], [0x01, 0x00], [0x00, 0x00, 0x80], [0x00, 0x00, 0xff]] as [[UInt8]])
    func invalidFieldSectionIsConnectionError(payload: [UInt8]) throws {
        // A missing Base, a Required Insert Count without a dynamic table, a dynamic table reference
        // and a truncated field line: RFC 9204 § 2.2.3 and § 6 make these QPACK_DECOMPRESSION_FAILED.
        var driver = try MessageReaderDriver(isServer: true)
        let events = driver.visit(receiving: Self.frame(type: 0x01, payload: payload))
        #expect(events == [.connectionError(.qpackDecoderError, .qpackDecompressionFailed)])
    }

    @available(anyAppleOS 27, *)
    @Test func emptyHeadersFrameIsConnectionError() throws {
        // There's no field section prefix (RFC 9204 § 4.5.1).
        var driver = try MessageReaderDriver(isServer: true)
        let events = driver.visit(receiving: Self.frame(type: 0x01, payload: []))
        #expect(events == [.connectionError(.qpackDecoderError, .qpackDecompressionFailed)])
        #expect(driver.visit(receiving: Self.dataFrame([1])) == [])
    }

    @available(anyAppleOS 27, *)
    @Test func invalidFieldNameIsStreamError() throws {
        // A literal field line with a literal name which isn't lower case: a malformed message (RFC 9114 § 4.2).
        let line = [0b0010_0111, 10 - 7] + Array("Upper-Case".utf8) + [5] + Array("value".utf8)
        var driver = try MessageReaderDriver(isServer: true)
        let events = driver.visit(receiving: Self.headersFrame(fieldLines: line))
        #expect(events == [.streamError(.qpackDecoderError, .messageError)])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func malformedRequestIsStreamError(rawFields: Bool) throws {
        let frame: [UInt8]
        if rawFields {
            // `:scheme https` and `:path /` from the static table: there's no `:method`.
            frame = Self.headersFrame(fieldLines: [0xc0 | 23, 0xc0 | 1])
        } else {
            // RFC 9114 § 4.2: transfer-encoding MUST NOT be used.
            var request = Self.request
            request.headerFields[.transferEncoding] = "chunked"
            frame = Self.headersFrame(request)
        }
        var driver = try MessageReaderDriver(isServer: true)

        // RFC 9114 § 4.1.2: a malformed message is a stream error of type H3_MESSAGE_ERROR.
        #expect(driver.visit(receiving: frame) == [.streamError(.malformedMessage, .messageError)])
        #expect(driver.visit(receiving: Self.dataFrame([1]), fin: true) == [])
    }

    @available(anyAppleOS 27, *)
    @Test func malformedResponseIsStreamError() throws {
        // `:path /` in a response, which has no `:status`.
        var driver = try MessageReaderDriver(isServer: false)
        let events = driver.visit(receiving: Self.headersFrame(fieldLines: [0xc0 | 1]))
        #expect(events == [.streamError(.malformedMessage, .messageError)])
    }

    @available(anyAppleOS 27, *)
    @Test func malformedTrailersAreStreamError() throws {
        // A pseudo-header in the trailers (RFC 9114 § 4.3).
        var driver = try MessageReaderDriver(isServer: true)
        let bytes = Self.headersFrame(Self.request) + Self.headersFrame(fieldLines: [0xc0 | 1])
        let events = driver.visit(receiving: bytes)
        #expect(events == [.requestHead(Self.request), .streamError(.malformedMessage, .messageError)])
    }

    // MARK: The end of the stream

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func finMidFrameIsFrameError(finInSameVisit: Bool) throws {
        let frames = [
            Self.headersFrame(Self.request), Self.dataFrame([UInt8](repeating: 1, count: 100)),
            Self.frame(type: Self.unknownFrameType, payload: [1, 2, 3]), Self.headersFrame(trailers: Self.trailers),
        ]
        let bytes = frames.flatMap { $0 }
        let boundaries = Set(frames.indices.map { frames[...$0].reduce(0) { $0 + $1.count } })

        for cut in 1..<bytes.count where !boundaries.contains(cut) {
            var driver = try MessageReaderDriver(isServer: true)
            var events = driver.visit(receiving: Array(bytes[..<cut]), fin: finInSameVisit)
            if !finInSameVisit {
                events += driver.visit(receiving: [], fin: true)
            }

            // RFC 9114 § 7.1: a frame truncated by the end of the stream is a connection error of type H3_FRAME_ERROR.
            #expect(events.last == .connectionError(.leftoverBytes, .frameError), "cut at \(cut)")
            #expect(events.filter(\.isError).count == 1)
            #expect(driver.visit() == [])
        }
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [[], HTTP3MessageReaderTests.frame(type: HTTP3MessageReaderTests.unknownFrameType, payload: [1])])
    func serverFINBeforeHeadIsRequestIncomplete(bytes: [UInt8]) throws {
        // RFC 9114 § 4.1: the server SHOULD abort its response stream with H3_REQUEST_INCOMPLETE.
        var driver = try MessageReaderDriver(isServer: true)
        let events = driver.visit(receiving: bytes, fin: true)
        #expect(
            events == [
                .streamError(
                    .peerTerminatedInboundStream,
                    .requestIncomplete,
                    stopSending: nil,
                    reset: QUICApplicationErrorCode(.requestIncomplete)
                )
            ]
        )
        #expect(driver.reader.isComplete)
        #expect(driver.visit() == [])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [false, true])
    func clientFINBeforeFinalHeadIsReported(interim: Bool) throws {
        // RFC 9114 § 4.1.1: a partial response SHOULD NOT be used. That's for the user to decide.
        var driver = try MessageReaderDriver(isServer: false)
        let bytes = interim ? Self.headersFrame(HTTPResponse(status: .continue)) : []
        let events = driver.visit(receiving: bytes, fin: true)
        #expect(events.last == .error(.peerTerminatedInboundStream, nil))
        #expect(events.count == (interim ? 2 : 1))
        #expect(driver.visit() == [])
    }

    // MARK: Content-length

    static func request(contentLength: String) -> HTTPRequest {
        var request = Self.request
        request.headerFields[.contentLength] = contentLength
        return request
    }

    static func response(contentLength: String) -> HTTPResponse {
        HTTPResponse(status: .ok, headerFields: [.contentLength: contentLength])
    }

    /// RFC 9114 § 4.1.2: a DATA frame beyond the content-length makes the message malformed. It's rejected at its
    /// header, so none of its payload is handed over.
    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func dataBeyondTheContentLengthIsStreamError(isServer: Bool) throws {
        var driver = try MessageReaderDriver(isServer: isServer)
        let head =
            isServer
            ? Self.headersFrame(Self.request(contentLength: "8"))
            : Self.headersFrame(Self.response(contentLength: "8"))
        #expect(driver.visit(receiving: head + Self.dataFrame(Array("hello".utf8))).last == .body(Array("hello".utf8)))
        #expect(
            driver.visit(receiving: Self.dataFrame(Array("hello".utf8))) == [
                .streamError(.malformedMessage, .messageError)
            ]
        )
        #expect(driver.visit() == [])
    }

    /// RFC 9114 § 4.1.2: a body shorter than the content-length makes the message malformed, whether trailers or the
    /// FIN end it. After the FIN, only our side is left to reset.
    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func bodyShorterThanTheContentLengthIsStreamError(endsWithTrailers: Bool) throws {
        var driver = try MessageReaderDriver(isServer: true)
        let request = Self.request(contentLength: "5")
        let bytes = Self.headersFrame(request) + Self.dataFrame(Array("abc".utf8))
        #expect(driver.visit(receiving: bytes) == [.requestHead(request), .body(Array("abc".utf8))])

        if endsWithTrailers {
            let events = driver.visit(receiving: Self.headersFrame(trailers: Self.trailers))
            #expect(events == [.streamError(.malformedMessage, .messageError)])
        } else {
            let events = driver.visit(receiving: [], fin: true)
            #expect(
                events == [
                    .streamError(
                        .malformedMessage,
                        .messageError,
                        stopSending: nil,
                        reset: QUICApplicationErrorCode(.messageError)
                    )
                ]
            )
        }
        #expect(driver.visit() == [])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func malformedContentLengthIsStreamError(isServer: Bool) throws {
        var driver = try MessageReaderDriver(isServer: isServer)
        let head =
            isServer
            ? Self.headersFrame(Self.request(contentLength: "ten"))
            : Self.headersFrame(Self.response(contentLength: "ten"))
        #expect(driver.visit(receiving: head) == [.streamError(.malformedMessage, .messageError)])
    }

    /// A response to HEAD has no content, whatever its content-length says. A client tells the reader the method it
    /// wrote.
    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func responseToHEADHasNoContent(withBody: Bool) throws {
        var driver = try MessageReaderDriver(isServer: false)
        driver.reader.requestMethod = .head
        let response = Self.response(contentLength: "10")
        if withBody {
            let events = driver.visit(receiving: Self.headersFrame(response) + Self.dataFrame([1]))
            #expect(events == [.responseHead(response), .streamError(.malformedMessage, .messageError)])
        } else {
            #expect(
                driver.visit(receiving: Self.headersFrame(response), fin: true) == [.responseHead(response), .end(nil)]
            )
        }
    }

    // MARK: Back pressure

    @available(anyAppleOS 27, *)
    @Test func bodyClosureTakingFewerBytesPauses() throws {
        let payload = Array(0..<20) as [UInt8]
        var driver = try MessageReaderDriver(isServer: true)
        #expect(driver.visit(receiving: Self.headersFrame(Self.request)) == [.requestHead(Self.request)])

        driver.bodyLimit = 8
        #expect(
            driver.visit(receiving: Self.dataFrame(Array(payload[..<10])) + Self.dataFrame(Array(payload[10...]))) == [
                .body(Array(payload[..<8]))
            ]
        )
        #expect(driver.reader.isPaused)

        // Paused, the stream isn't even read, so the bytes it holds stay there.
        let reads = driver.stream.reads.count
        #expect(driver.visit(receiving: [], fin: true) == [])
        #expect(driver.stream.reads.count == reads)
        #expect(driver.stream.heldBytes == 2 + 2 + 10)

        // Resuming offers the bytes it left again: the rest of the first frame, then the second.
        driver.reader.resume()
        #expect(!driver.reader.isPaused)
        #expect(driver.visit() == [.body(Array(payload[8..<18]))])
        #expect(driver.reader.isPaused)

        driver.bodyLimit = .max
        driver.reader.resume()
        #expect(driver.visit() == [.body(Array(payload[18...])), .end(nil)])
        #expect(driver.reader.isComplete)
    }

    @available(anyAppleOS 27, *)
    @Test func bodyClosureTakingNothingPauses() throws {
        var driver = try MessageReaderDriver(isServer: true)
        driver.bodyLimit = 0
        let bytes = Self.headersFrame(Self.request) + Self.dataFrame([1, 2, 3])
        #expect(driver.visit(receiving: bytes, fin: true) == [.requestHead(Self.request)])
        #expect(driver.reader.isPaused)
        #expect(driver.visit() == [])
        #expect(driver.stream.heldBytes == 3)

        driver.bodyLimit = .max
        driver.reader.resume()
        #expect(driver.visit() == [.body([1, 2, 3]), .end(nil)])
    }

    // MARK: Errors from outside the stream

    @available(anyAppleOS 27, *)
    @Test(arguments: [HTTP3ErrorCode.requestCancelled, .noError, HTTP3ErrorCode(rawValue: 0x1234_5678)])
    func peerResetIsReportedOnce(code: HTTP3ErrorCode) throws {
        var driver = try MessageReaderDriver(isServer: true)
        #expect(driver.visit(receiving: Self.headersFrame(Self.request)) == [.requestHead(Self.request)])

        // The peer's code is preserved, even if it's unknown (RFC 9114 § 8).
        driver.reader.peerReset(code: QUICApplicationErrorCode(code))
        driver.reader.peerReset(code: QUICApplicationErrorCode(.internalError))
        #expect(driver.visit(receiving: Self.dataFrame([1])) == [.error(.remoteStreamError, code)])
        #expect(driver.visit(receiving: [], fin: true) == [])
    }

    @available(anyAppleOS 27, *)
    @Test func peerResetAfterTheMessageIsIgnored() throws {
        var driver = try MessageReaderDriver(isServer: true)
        #expect(
            driver.visit(receiving: Self.headersFrame(Self.request), fin: true) == [
                .requestHead(Self.request), .end(nil),
            ]
        )

        driver.reader.peerReset(code: QUICApplicationErrorCode(.requestCancelled))
        #expect(driver.visit() == [])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func cancelledIsReportedOnce(withError: Bool) throws {
        var driver = try MessageReaderDriver(isServer: true)
        #expect(driver.visit(receiving: Self.headersFrame(Self.request)) == [.requestHead(Self.request)])

        let error = HTTP3Error(code: .connectionClosed, message: "", cause: nil, errorCode: nil, location: .here())
        let code = driver.reader.cancelled(code: .requestRejected, error: withError ? error : nil)
        #expect(code == QUICApplicationErrorCode(.requestRejected))
        #expect(driver.reader.isComplete)
        // Cancelling again keeps the first error.
        #expect(driver.reader.cancelled(code: .internalError, error: nil) == QUICApplicationErrorCode(.internalError))

        let expected: Event = withError ? .error(.connectionClosed, nil) : .error(.rejected, .requestRejected)
        #expect(driver.visit(receiving: Self.dataFrame([1])) == [expected])
        #expect(driver.visit() == [])
    }

    @available(anyAppleOS 27, *)
    @Test func flushFailedIsReportedOnce() throws {
        var driver = try MessageReaderDriver(isServer: false)
        driver.reader.flushFailed(TestError("No stream ID"))
        #expect(driver.reader.isComplete)

        #expect(
            driver.visit(receiving: Self.headersFrame(HTTPResponse(status: .ok))) == [.error(.streamCreationError, nil)]
        )
        #expect(driver.visit() == [])
    }

    @available(anyAppleOS 27, *)
    @Test func errorIsReportedOnce() throws {
        var driver = try MessageReaderDriver(isServer: true)
        #expect(driver.visit(receiving: Self.dataFrame([1])) == [.connectionError(.unexpectedFrame, .frameUnexpected)])

        // Nothing is read any more.
        let reads = driver.stream.reads.count
        #expect(driver.visit(receiving: Self.headersFrame(Self.request), fin: true) == [])
        #expect(driver.stream.reads.count == reads)
        driver.reader.peerReset(code: QUICApplicationErrorCode(.requestCancelled))
        driver.reader.flushFailed(TestError("No stream ID"))
        #expect(driver.visit() == [])
    }
}

struct TestError: Error {
    var message: String

    init(_ message: String) {
        self.message = message
    }
}
