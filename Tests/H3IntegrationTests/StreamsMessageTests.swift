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

import HTTP3
import HTTPTypes
import NIOConcurrencyHelpers
import NIOCore
import NIOHTTP3
import NIOPosix
import NIOQUIC
import NIOQUICHelpers
import Testing

/// Tests that HTTP messages are read from and written to lightweight HTTP/3 streams, and that what mustn't be
/// read or written is refused as RFC 9114 requires.
@Suite(.timeLimit(.minutes(2)))
struct StreamsMessageTests {
    // MARK: Messages

    @Test
    @available(anyAppleOS 27, *)
    func lightweightServerReadsRequestsFromChannelClient() async throws {
        try await self.withRequestReadingServer { address, credentials, recorder in
            let client = try await ChannelClient.connect(to: address, credentials: credentials)
            defer { Task { try? await client.close() } }

            // A head only.
            let get = try await client.request(.get("/get"))
            #expect(get.head.status == .ok)
            #expect(get.body.readableBytes == 0)
            #expect(get.trailers == nil)

            // A body.
            let post = try await client.request(.post("/body"), body: ByteBuffer(string: "Hello, HTTP/3!"))
            #expect(post.body == ByteBuffer(string: "Hello, HTTP/3!"))

            // A body and trailers.
            let trailers: HTTPFields = [HTTPField.Name("x-checksum")!: "1234"]
            let withTrailers = try await client.request(
                .post("/trailers"),
                body: ByteBuffer(string: "abc"),
                trailers: trailers
            )
            #expect(withTrailers.body == ByteBuffer(string: "abc"))
            #expect(withTrailers.trailers == trailers)

            // Several times the stream's flow control window (1 MB), so it can only get through if reading gives
            // the client more credit.
            let body = ByteBuffer.pattern(count: 6 * 1024 * 1024)
            let large = try await client.request(.post("/large"), body: body)
            #expect(large.body == body)

            let requests = recorder.requests
            try #require(requests.count == 4)
            #expect(requests.map(\.head.path) == ["/get", "/body", "/trailers", "/large"])
            #expect(requests[0].body.readableBytes == 0)
            #expect(requests[0].trailers == nil)
            #expect(requests[1].body == ByteBuffer(string: "Hello, HTTP/3!"))
            #expect(requests[2].trailers == trailers)
            #expect(requests[3].body == body)
            #expect(recorder.errors.isEmpty)
        }
    }

    @Test
    @available(anyAppleOS 27, *)
    func lightweightClientWritesRequestsAndReadsResponses() async throws {
        try await self.withRequestReadingServer { address, credentials, recorder in
            let client = try await StreamsClient.connect(to: address, credentials: credentials)
            defer { Task { try? await client.close() } }

            let get = try await client.request(.get("/get"))
            #expect(get.head.status == .ok)
            #expect(get.body.readableBytes == 0)
            #expect(get.trailers == nil)

            let post = try await client.request(.post("/body"), body: ByteBuffer(string: "Hello, HTTP/3!"))
            #expect(post.body == ByteBuffer(string: "Hello, HTTP/3!"))

            let trailers: HTTPFields = [HTTPField.Name("x-checksum")!: "5678"]
            let withTrailers = try await client.request(
                .post("/trailers"),
                body: ByteBuffer(string: "xyz"),
                trailers: trailers
            )
            #expect(withTrailers.body == ByteBuffer(string: "xyz"))
            #expect(withTrailers.trailers == trailers)

            // Interim responses precede the final one.
            let interim = try await client.request(.get(RequestReadingServer.interimResponsePath))
            #expect(interim.interimResponses.map(\.status) == [.earlyHints])
            #expect(interim.head.status == .ok)

            // Several times the stream's flow control window, in both directions.
            let body = ByteBuffer.pattern(count: 4 * 1024 * 1024 + 17)
            let large = try await client.request(.post("/large"), body: body)
            #expect(large.body == body)

            #expect(recorder.requests.map(\.head.path).count == 5)
            #expect(recorder.requests.last?.body == body)
            #expect(recorder.errors.isEmpty)
        }
    }

    // MARK: Errors

    /// RFC 9114 § 4.1: a request stream which ends before a complete request is aborted with
    /// H3_REQUEST_INCOMPLETE.
    @Test
    @available(anyAppleOS 27, *)
    func requestStreamEndingBeforeHeadIsReset() async throws {
        try await self.withRequestReadingServer { address, credentials, _ in
            let client = try await StreamsClient.connect(to: address, credentials: credentials)
            defer { Task { try? await client.close() } }

            // FIN without a HEADERS frame.
            let (_, response) = try await client.start(rawFrames: ByteBuffer())

            let error = await #expect(throws: (any Error).self) { try await response.get(timeout: .seconds(30)) }
            #expect(h3ErrorCode(of: error) == .requestIncomplete)

            // The connection is fine.
            let get = try await client.request(.get())
            #expect(get.head.status == .ok)
        }
    }

    /// RFC 9114 § 4.1.2: a malformed request is a stream error of type H3_MESSAGE_ERROR.
    @Test
    @available(anyAppleOS 27, *)
    func malformedRequestIsAStreamError() async throws {
        try await self.withRequestReadingServer { address, credentials, recorder in
            let client = try await StreamsClient.connect(to: address, credentials: credentials)
            defer { Task { try? await client.close() } }

            // An https request without a path.
            let malformed = HTTPRequest(method: .get, scheme: "https", authority: "localhost", path: nil)
            let error = await #expect(throws: (any Error).self) { try await client.request(malformed) }
            #expect(h3ErrorCode(of: error) == .messageError)
            let serverError = try await waitFor { recorder.errors.first }
            #expect(serverError.code == .malformedMessage)

            let get = try await client.request(.get())
            #expect(get.head.status == .ok)
        }
    }

    /// RFC 9114 § 4.1: a DATA frame before the HEADERS frame is an invalid sequence of frames, a connection error
    /// of type H3_FRAME_UNEXPECTED.
    @Test
    @available(anyAppleOS 27, *)
    func dataBeforeTheRequestHeadClosesTheConnection() async throws {
        try await self.withRequestReadingServer { address, credentials, _ in
            let client = try await StreamsClient.connect(to: address, credentials: credentials)
            defer { Task { try? await client.close() } }

            // A DATA frame without a payload: the server rejects it from its type, and nothing is left unread (see
            // `RawEarlyResponseServer`).
            let (_, response) = try await client.start(rawFrames: ByteBuffer(bytes: [0x00, 0x00]))

            await #expect(throws: (any Error).self) { try await response.get(timeout: .seconds(30)) }
            try await client.closeFuture.get(timeout: .seconds(30))
        }
    }

    /// RFC 9114 § 7.2.8: frame types which were used by HTTP/2 are a connection error of type
    /// H3_FRAME_UNEXPECTED.
    @Test
    @available(anyAppleOS 27, *)
    func reservedFrameTypeClosesTheConnection() async throws {
        try await self.withRequestReadingServer { address, credentials, _ in
            let client = try await StreamsClient.connect(to: address, credentials: credentials)
            defer { Task { try? await client.close() } }

            // A PING frame (0x06) of length 0.
            let (_, response) = try await client.start(rawFrames: ByteBuffer(bytes: [0x06, 0x00]))

            await #expect(throws: (any Error).self) { try await response.get(timeout: .seconds(30)) }
            try await client.closeFuture.get(timeout: .seconds(30))
        }
    }

    /// RFC 9114 § 4.1: a response follows its request. A server which writes a response head, interim or final,
    /// before it read the request head is refused, and nothing is sent.
    @Test
    @available(anyAppleOS 27, *)
    func lightweightServerCannotRespondBeforeTheRequestHead() async throws {
        let credentials = try TestCertificates.makeCredentials(for: .keys)
        let earlyWriteErrors = NIOLockedValueBox<[HTTP3Error]>([])
        let recorder = RequestRecorder()
        let server = try await LightweightServer<EarlyResponseServer>.bind(credentials: credentials) { connection in
            EarlyResponseServer(http3Connection: connection, earlyWriteErrors: earlyWriteErrors, recorder: recorder)
        }
        defer { Task { try? await server.close() } }

        let client = try await StreamsClient.connect(to: server.address, credentials: credentials)
        defer { Task { try? await client.close() } }

        // The server responds once it read the request, as the refused writes left the stream as it was.
        let response = try await client.request(.get())
        #expect(response.head.status == .ok)
        #expect(response.body == ByteBuffer(string: "late"))

        // The interim and the final head are refused as there is no request yet, the body and the end as there
        // is no head.
        let errors = earlyWriteErrors.withLockedValue { $0 }
        try #require(errors.count == 4)
        for error in errors[0..<2] {
            expectH3ErrorEqual(
                error: error,
                expectedCode: .malformedMessage,
                expectedH3ErrorCode: nil,
                expectedMessage: "A HTTP response was sent before a request"
            )
        }
        expectH3ErrorEqual(
            error: errors[2],
            expectedCode: .unexpectedFrame,
            expectedH3ErrorCode: nil,
            expectedMessage: "The head must be written before the body"
        )
        expectH3ErrorEqual(
            error: errors[3],
            expectedCode: .unexpectedFrame,
            expectedH3ErrorCode: nil,
            expectedMessage: "The head must be written before the end"
        )
        #expect(recorder.errors.isEmpty)
    }

    /// RFC 9114 § 4.1.2: a response which arrives before the client wrote its request is malformed, a stream
    /// error of type H3_MESSAGE_ERROR.
    @Test
    @available(anyAppleOS 27, *)
    func lightweightClientReceivingAResponseBeforeItsRequestIsAStreamError() async throws {
        let credentials = try TestCertificates.makeCredentials(for: .keys)
        let recorder = RequestRecorder()
        let server = try await LightweightServer<RawEarlyResponseServer>.bind(credentials: credentials) {
            connection in
            RawEarlyResponseServer(http3Connection: connection, recorder: recorder)
        }
        defer { Task { try? await server.close() } }

        let client = try await StreamsClient.connect(to: server.address, credentials: credentials)
        defer { Task { try? await client.close() } }

        // Opens the stream without a request head: a frame of a reserved type, which is ignored.
        let (_, response) = try await client.start(rawFrames: ByteBuffer(bytes: [0x21, 0x00]), fin: false)

        let error = await #expect(throws: (any Error).self) { try await response.get(timeout: .seconds(30)) }
        expectH3ErrorEqual(error: error, expectedCode: .malformedMessage, expectedH3ErrorCode: .messageError)

        // The client aborted the stream with H3_MESSAGE_ERROR, rather than closing the connection.
        let serverError = try await waitFor { recorder.errors.first }
        expectH3ErrorEqual(error: serverError, expectedCode: .remoteStreamError, expectedH3ErrorCode: .messageError)
    }

    // MARK: Back pressure

    /// A server which stops reading a request body holds the client to the stream's flow control window: the
    /// bytes it doesn't take stay in the QUIC stream, which doesn't give the client more credit. Once it reads
    /// again, the rest of the body arrives.
    @Test(arguments: [false, true])
    @available(anyAppleOS 27, *)
    func readBackPressureHoldsTheClientToTheFlowControlWindow(lightweightClient: Bool) async throws {
        let credentials = try TestCertificates.makeCredentials(for: .keys)
        let paused = NIOLockedValueBox(true)
        let pausedRequests = NIOLockedValueBox<[QUICStreamHandle]>([])
        let receivedBytes = NIOLockedValueBox(0)

        let server = try await LightweightServer<PausingServer>.bind(
            credentials: credentials,
            handlers: [DatagramByteCounter(count: receivedBytes)]
        ) { connection in
            PausingServer(http3Connection: connection, paused: paused, pausedRequests: pausedRequests)
        }
        defer { Task { try? await server.close() } }

        // Eight times the stream's flow control window of 1 MB.
        let bodyLength = 8 * 1_000_000
        let body = ByteBuffer.pattern(count: bodyLength)
        let response: EventLoopFuture<CollectedResponse>
        let closeClient: @Sendable () async throws -> Void
        if lightweightClient {
            let client = try await StreamsClient.connect(to: server.address, credentials: credentials)
            response = try await client.start(.post(), body: body).1
            closeClient = { try await client.close() }
        } else {
            let client = try await ChannelClient.connect(to: server.address, credentials: credentials)
            let promise = MultiThreadedEventLoopGroup.singleton.any().makePromise(of: CollectedResponse.self)
            promise.completeWithTask { try await client.request(.post(), body: body) }
            response = promise.futureResult
            closeClient = { try await client.close() }
        }

        // While the server doesn't read, the client can't send much more than the stream's window: wait until
        // it has sent all it's allowed to.
        var plateau = -1
        for _ in 0..<50 {
            try await Task.sleep(for: .milliseconds(100))
            let now = receivedBytes.withLockedValue { $0 }
            if now == plateau { break }
            plateau = now
        }
        #expect(plateau > 0)
        #expect(plateau < 2 * 1_000_000, "The server received \(plateau) bytes without reading them")

        // Resume out of band: the rest of the body follows.
        let handle = try #require(pausedRequests.withLockedValue { $0.first })
        paused.withLockedValue { $0 = false }
        try await server.withConnection { connection in
            _ = try connection.withRequest(handle) { request, stream in
                PausingServer.drive(&request, stream: &stream)
            }
        }

        let collected = try await response.get(timeout: .seconds(30))
        #expect(collected.body == ByteBuffer(string: "\(bodyLength)"))
        #expect(receivedBytes.withLockedValue { $0 } > bodyLength)
        try await closeClient()
    }

    // MARK: Helpers

    /// Runs `body` with a ``RequestReadingServer``.
    @available(anyAppleOS 27, *)
    private func withRequestReadingServer(
        _ body: (_ address: SocketAddress, _ credentials: Credentials, _ recorder: RequestRecorder) async throws -> Void
    ) async throws {
        let credentials = try TestCertificates.makeCredentials(for: .keys)
        let recorder = RequestRecorder()
        let server = try await LightweightServer<RequestReadingServer>.bind(credentials: credentials) { connection in
            RequestReadingServer(http3Connection: connection, recorder: recorder)
        }
        defer { Task { try? await server.close() } }

        try await body(server.address, credentials, recorder)
    }
}

// MARK: - Servers

/// A request, as a server read it.
struct RecordedRequest: Sendable {
    var head: HTTPRequest
    var body: ByteBuffer
    var trailers: HTTPFields?
}

/// Records the requests a server read, and the errors reading them failed with.
@available(anyAppleOS 27, *)
final class RequestRecorder: Sendable {
    private let recordedRequests = NIOLockedValueBox<[RecordedRequest]>([])
    private let recordedErrors = NIOLockedValueBox<[HTTP3Error]>([])

    var requests: [RecordedRequest] {
        self.recordedRequests.withLockedValue { $0 }
    }

    var errors: [HTTP3Error] {
        self.recordedErrors.withLockedValue { $0 }
    }

    func record(_ request: RecordedRequest) {
        self.recordedRequests.withLockedValue { $0.append(request) }
    }

    func record(_ error: HTTP3Error) {
        self.recordedErrors.withLockedValue { $0.append(error) }
    }
}

/// A server which reads each request whole and records it, then responds 200 with the request's body and
/// trailers.
@available(anyAppleOS 27, *)
struct RequestReadingServer: HTTP3ServerConsumer {
    /// A request for this path is answered with an interim response first.
    static var interimResponsePath: String { "/interim" }

    struct RequestState {
        var head: HTTPRequest?
        var body: ByteBuffer
    }

    let http3Connection: HTTP3Connection<Self>
    let recorder: RequestRecorder

    func makeRequestState() -> RequestState {
        RequestState(head: nil, body: ByteBuffer())
    }

    func processRequest(_ request: inout HTTP3StreamState<RequestState>, stream: inout QUICStream<Self>) {
        do {
            while let part = try request.readRequestPart(
                from: &stream,
                body: { bytes, state in
                    bytes.withUnsafeBytes { _ = state.body.writeBytes($0) }
                    return bytes.byteCount
                }
            ) {
                switch part {
                case .head(let head):
                    request.state.head = head
                    if head.path == Self.interimResponsePath {
                        try request.writeResponseHead(HTTPResponse(status: .earlyHints), to: &stream)
                    }
                case .body:
                    ()
                case .end(let trailers):
                    self.recorder.record(
                        RecordedRequest(head: request.state.head!, body: request.state.body, trailers: trailers)
                    )
                    try request.writeResponse(
                        HTTPResponse(status: .ok),
                        body: request.state.body,
                        trailers: trailers,
                        to: &stream
                    )
                }
            }
        } catch let error as HTTP3Error {
            // Reading has already aborted the stream, or closed the connection, as RFC 9114 requires.
            self.recorder.record(error)
        } catch {
            request.cancel(stream: &stream)
        }
    }
}

/// A server which doesn't read request bodies while it's paused, and responds with the number of body bytes it
/// read.
@available(anyAppleOS 27, *)
struct PausingServer: HTTP3ServerConsumer {
    struct RequestState {
        var consumed: Int
        var isPaused: NIOLockedValueBox<Bool>
    }

    let http3Connection: HTTP3Connection<Self>
    let paused: NIOLockedValueBox<Bool>
    let pausedRequests: NIOLockedValueBox<[QUICStreamHandle]>

    func makeRequestState() -> RequestState {
        RequestState(consumed: 0, isPaused: self.paused)
    }

    func processRequest(_ request: inout HTTP3StreamState<RequestState>, stream: inout QUICStream<Self>) {
        if self.paused.withLockedValue({ $0 }) {
            let handle = stream.handle
            self.pausedRequests.withLockedValue { requests in
                if !requests.contains(handle) {
                    requests.append(handle)
                }
            }
        }
        Self.drive(&request, stream: &stream)
    }

    static func drive(_ request: inout HTTP3StreamState<RequestState>, stream: inout QUICStream<Self>) {
        if !request.state.isPaused.withLockedValue({ $0 }) {
            request.resumeReading()
        }
        do {
            while let part = try request.readRequestPart(
                from: &stream,
                body: { bytes, state in
                    if state.isPaused.withLockedValue({ $0 }) {
                        return 0
                    }
                    state.consumed += bytes.byteCount
                    return bytes.byteCount
                }
            ) {
                switch part {
                case .head, .body:
                    ()
                case .end:
                    try request.writeResponse(
                        HTTPResponse(status: .ok),
                        body: ByteBuffer(string: "\(request.state.consumed)"),
                        to: &stream
                    )
                }
            }
        } catch {
            request.cancel(stream: &stream)
        }
    }
}

/// A server which writes a response through the HTTP/3 layer before it read the request head, recording the
/// errors, then responds normally once the request was read.
@available(anyAppleOS 27, *)
struct EarlyResponseServer: HTTP3ServerConsumer {
    struct RequestState {
        var wroteEarly: Bool
    }

    let http3Connection: HTTP3Connection<Self>
    /// The errors of the writes made before the request head was read.
    let earlyWriteErrors: NIOLockedValueBox<[HTTP3Error]>
    /// Records the errors reading the request failed with.
    let recorder: RequestRecorder

    func makeRequestState() -> RequestState {
        RequestState(wroteEarly: false)
    }

    func processRequest(_ request: inout HTTP3StreamState<RequestState>, stream: inout QUICStream<Self>) {
        if !request.state.wroteEarly {
            request.state.wroteEarly = true
            // An interim and a final response head.
            for head in [HTTPResponse(status: .earlyHints), HTTPResponse(status: .ok)] {
                do {
                    try request.writeResponseHead(head, to: &stream)
                } catch {
                    self.earlyWriteErrors.withLockedValue { $0.append(error) }
                }
            }
            // Neither the body nor the end may come before the head.
            do {
                try request.writeBody(ByteBuffer(string: "early"), to: &stream)
            } catch {
                self.earlyWriteErrors.withLockedValue { $0.append(error) }
            }
            do {
                try request.writeEnd(to: &stream)
            } catch {
                if let error = error as? HTTP3Error {
                    self.earlyWriteErrors.withLockedValue { $0.append(error) }
                }
            }
        }

        Self.respondOnceRead(&request, stream: &stream, recorder: self.recorder)
    }

    /// Reads the request, and responds with "late" once it was read.
    static func respondOnceRead<Consumer: HTTP3ServerConsumer>(
        _ request: inout HTTP3StreamState<Consumer.RequestState>,
        stream: inout QUICStream<Consumer>,
        recorder: RequestRecorder
    ) {
        do {
            while let part = try request.readRequestPart(from: &stream, body: { bytes, _ in bytes.byteCount }) {
                if case .end = part {
                    try request.writeResponse(HTTPResponse(status: .ok), body: ByteBuffer(string: "late"), to: &stream)
                }
            }
        } catch {
            if let error = error as? HTTP3Error {
                recorder.record(error)
            }
            request.cancel(stream: &stream)
        }
    }
}

/// A server which writes a HEADERS frame before it read the request head, then responds normally once the
/// request was read.
///
/// It writes the frame straight to the QUIC stream, past the HTTP/3 layer, which would refuse it.
@available(anyAppleOS 27, *)
struct RawEarlyResponseServer: HTTP3ServerConsumer {
    struct RequestState {
        var wroteEarly: Bool
    }

    let http3Connection: HTTP3Connection<Self>
    /// Records the errors reading the request failed with.
    let recorder: RequestRecorder

    func makeRequestState() -> RequestState {
        RequestState(wroteEarly: false)
    }

    func processRequest(_ request: inout HTTP3StreamState<RequestState>, stream: inout QUICStream<Self>) {
        if !request.state.wroteEarly {
            request.state.wroteEarly = true
            // A HEADERS frame without a payload. The client rejects it from its type, before decoding it, so
            // nothing is left unread: a stream which aborts its reading with bytes left in the QUIC stream is
            // visited again and again, which would starve the event loop.
            stream.write(ByteBuffer(bytes: [0x01, 0x00]))
            try? stream.flush(fin: false)
        }

        EarlyResponseServer.respondOnceRead(&request, stream: &stream, recorder: self.recorder)
    }
}

/// Counts the bytes of the datagrams a UDP channel receives.
final class DatagramByteCounter: ChannelInboundHandler, Sendable {
    typealias InboundIn = AddressedEnvelope<ByteBuffer>
    typealias InboundOut = AddressedEnvelope<ByteBuffer>

    let count: NIOLockedValueBox<Int>

    init(count: NIOLockedValueBox<Int>) {
        self.count = count
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        let length = self.unwrapInboundIn(data).data.readableBytes
        self.count.withLockedValue { $0 += length }
        context.fireChannelRead(data)
    }
}
