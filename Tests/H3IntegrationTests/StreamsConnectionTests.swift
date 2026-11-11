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
import NIOQUIC
import NIOQUICHelpers
import Testing

/// Tests that a lightweight HTTP/3 connection sets itself up, and hands its request streams to the consumer.
@Suite(.timeLimit(.minutes(2)))
struct StreamsConnectionTests {
    /// RFC 9114 § 6.2.1: each side opens a control stream, and sends its SETTINGS on it first.
    @Test
    @available(anyAppleOS 27, *)
    func lightweightEndpointsExchangeSettings() async throws {
        let credentials = try TestCertificates.makeCredentials(for: .keys)
        let recorder = StreamRecorder()
        let server = try await LightweightServer<StreamRecordingServer>.bind(
            credentials: credentials,
            settings: HTTP3Settings(maximumFieldSectionSize: 1000)
        ) { connection in
            StreamRecordingServer(http3Connection: connection, recorder: recorder)
        }
        defer { Task { try? await server.close() } }

        let client = try await LightweightClient<StreamRecordingClient>.connect(
            to: server.address,
            credentials: credentials,
            settings: HTTP3Settings(maximumFieldSectionSize: 2000)
        ) { connection in
            StreamRecordingClient(http3Connection: connection, recorder: recorder)
        }
        defer { Task { try? await client.close() } }

        let serverSettings = try await waitFor { try await client.withConnection { $0.peerSettings } }
        #expect(serverSettings.maximumFieldSectionSize == 1000)
        let clientSettings = try await waitFor { try await server.withConnection { $0.peerSettings } }
        #expect(clientSettings.maximumFieldSectionSize == 2000)

        // The control streams aren't handed to the consumers.
        #expect(recorder.streams.isEmpty)
    }

    /// The request streams a client opens are handed to the server's consumer, which can reach them outside of a
    /// visit too.
    @Test
    @available(anyAppleOS 27, *)
    func requestStreamsReachTheServerConsumer() async throws {
        let credentials = try TestCertificates.makeCredentials(for: .keys)
        let recorder = StreamRecorder()
        let server = try await LightweightServer<StreamRecordingServer>.bind(credentials: credentials) { connection in
            StreamRecordingServer(http3Connection: connection, recorder: recorder)
        }
        defer { Task { try? await server.close() } }

        let client = try await ChannelClient.connect(to: server.address, credentials: credentials)
        defer { Task { try? await client.close() } }

        let response = Task { try await client.request(.get()) }
        let stream = try await waitFor { recorder.streams.first }
        #expect(stream.events.contains(.readable))

        // The server cancels the request out of band.
        let found = try await server.withConnection { connection in
            try connection.withRequest(stream.handle) { request, stream in
                request.cancel(stream: &stream)
            } != nil
        }
        #expect(found)

        let error = await #expect(throws: (any Error).self) { try await response.value }
        #expect(h3ErrorCode(of: error) == .requestCancelled)

        // The consumer is told the stream closed, after which it's gone.
        _ = try await waitFor { recorder.streams.first(where: \.closed) }
        let foundAfterClose = try await server.withConnection { connection in
            try connection.withRequest(stream.handle) { _, _ in } != nil
        }
        #expect(!foundAfterClose)
        #expect(recorder.streams.count == 1)
    }

    /// A client opens request streams with `openRequest`, and its consumer is handed them like a server's is.
    @Test
    @available(anyAppleOS 27, *)
    func clientsOpenRequestStreams() async throws {
        let credentials = try TestCertificates.makeCredentials(for: .keys)
        let serverRecorder = StreamRecorder()
        let server = try await LightweightServer<StreamRecordingServer>.bind(credentials: credentials) { connection in
            StreamRecordingServer(http3Connection: connection, recorder: serverRecorder)
        }
        defer { Task { try? await server.close() } }

        let clientRecorder = StreamRecorder()
        let client = try await LightweightClient<StreamRecordingClient>.connect(
            to: server.address,
            credentials: credentials
        ) { connection in
            StreamRecordingClient(http3Connection: connection, recorder: clientRecorder)
        }
        defer { Task { try? await client.close() } }

        let clientHandle = try await client.withConnection { connection in
            try connection.openRequest(state: RecordedRequestState()) { request, stream in
                // This is about the stream, not the request: write a HEADERS frame straight to the QUIC stream.
                request.state.handle = stream.handle
                stream.write(RawFrames.headers(.get()))
                try stream.flush()
            }.handle
        }

        // The server is handed the stream, and cancels it.
        let serverStream = try await waitFor { serverRecorder.streams.first }
        try await server.withConnection { connection in
            _ = try connection.withRequest(serverStream.handle) { request, stream in
                request.cancel(stream: &stream)
            }
        }

        // The client's consumer is handed the stream when the server resets it, and told when it closed.
        let clientStream = try await waitFor { clientRecorder.streams.first(where: \.closed) }
        #expect(clientStream.handle == clientHandle)
        #expect(clientStream.events.contains(.reset))
    }

    /// Closing the connection closes the QUIC connection, after which requests can't be opened.
    @Test
    @available(anyAppleOS 27, *)
    func closingTheConnection() async throws {
        let credentials = try TestCertificates.makeCredentials(for: .keys)
        let recorder = StreamRecorder()
        let server = try await LightweightServer<StreamRecordingServer>.bind(credentials: credentials) { connection in
            StreamRecordingServer(http3Connection: connection, recorder: recorder)
        }
        defer { Task { try? await server.close() } }

        let client = try await LightweightClient<StreamRecordingClient>.connect(
            to: server.address,
            credentials: credentials
        ) { connection in
            StreamRecordingClient(http3Connection: connection, recorder: recorder)
        }
        defer { Task { try? await client.close() } }

        try await client.withConnection { connection in
            _ = connection.close()
        }
        try await client.closeFuture.get(timeout: .seconds(30))

        await #expect(throws: (any Error).self) {
            try await client.withConnection { connection in
                _ = try connection.openRequest(state: RecordedRequestState()) { _, _ in }
            }
        }
    }
}

// MARK: - Recording consumers

/// The state of a request stream whose events are recorded.
struct RecordedRequestState {
    var handle: QUICStreamHandle?
}

/// Records what happens to the request streams a consumer is handed.
@available(anyAppleOS 27, *)
final class StreamRecorder: Sendable {
    struct Stream: Sendable {
        var handle: QUICStreamHandle
        /// The events of all its visits.
        var events: QUICStreamEvents
        var closed: Bool
    }

    private let recorded = NIOLockedValueBox<[Stream]>([])

    var streams: [Stream] {
        self.recorded.withLockedValue { $0 }
    }

    /// Records a visit of a request stream.
    ///
    /// The bytes which arrived are discarded: a consumer which leaves them unread is handed the stream again on
    /// every visit.
    func visited<Consumer: HTTP3Consumer>(
        _ request: inout HTTP3StreamState<RecordedRequestState>,
        stream: inout QUICStream<Consumer>
    ) where Consumer.RequestState == RecordedRequestState {
        let handle = stream.handle
        request.state.handle = handle
        let events = request.events
        self.recorded.withLockedValue { streams in
            if let index = streams.firstIndex(where: { $0.handle == handle }) {
                streams[index].events.formUnion(events)
            } else {
                streams.append(Stream(handle: handle, events: events, closed: false))
            }
        }
        if stream.isReceiveOpen {
            _ = stream.read { bytes in bytes.byteCount }
        }
    }

    /// Records that a request stream closed.
    func closed(_ request: inout HTTP3StreamState<RecordedRequestState>) {
        guard let handle = request.state.handle else { return }
        self.recorded.withLockedValue { streams in
            if let index = streams.firstIndex(where: { $0.handle == handle }) {
                streams[index].closed = true
            }
        }
    }
}

/// A server which records the request streams it's handed, and leaves them to the test.
@available(anyAppleOS 27, *)
struct StreamRecordingServer: HTTP3ServerConsumer {
    let http3Connection: HTTP3Connection<Self>
    let recorder: StreamRecorder

    func makeRequestState() -> RecordedRequestState {
        RecordedRequestState()
    }

    func processRequest(_ request: inout HTTP3StreamState<RecordedRequestState>, stream: inout QUICStream<Self>) {
        self.recorder.visited(&request, stream: &stream)
    }

    func requestStreamClosed(_ request: inout HTTP3StreamState<RecordedRequestState>, error: (any Error)?) {
        self.recorder.closed(&request)
    }
}

/// A client which records the request streams it opened, and leaves them to the test.
@available(anyAppleOS 27, *)
struct StreamRecordingClient: HTTP3ClientConsumer {
    let http3Connection: HTTP3Connection<Self>
    let recorder: StreamRecorder

    func processRequest(_ request: inout HTTP3StreamState<RecordedRequestState>, stream: inout QUICStream<Self>) {
        self.recorder.visited(&request, stream: &stream)
    }

    func requestStreamClosed(_ request: inout HTTP3StreamState<RecordedRequestState>, error: (any Error)?) {
        self.recorder.closed(&request)
    }
}
