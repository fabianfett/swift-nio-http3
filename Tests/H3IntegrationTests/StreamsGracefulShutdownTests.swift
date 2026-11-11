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
import Testing

@Suite(.timeLimit(.minutes(2)))
struct StreamsGracefulShutdownTests {
    /// The server sends GOAWAY while a request is in flight: that request completes, the client can't open new
    /// ones, and the connection closes once it's idle.
    @Test
    @available(anyAppleOS 27, *)
    func gracefulShutdownFinishesRequestsInFlight() async throws {
        let credentials = try TestCertificates.makeCredentials(for: .keys)
        let recorder = RequestRecorder()
        let server = try await LightweightServer<RequestReadingServer>.bind(credentials: credentials) { connection in
            RequestReadingServer(http3Connection: connection, recorder: recorder)
        }
        defer { Task { try? await server.close() } }

        let client = try await StreamsClient.connect(to: server.address, credentials: credentials)
        defer { Task { try? await client.close() } }

        // Complete one request so each side has the other's SETTINGS.
        _ = try await client.request(.get())
        let serverSawSettings = try await server.withConnection { $0.peerSettings != nil }
        #expect(serverSawSettings)

        // A request whose body is still being written when the server shuts down.
        let body = ByteBuffer.pattern(count: 3 * 1024 * 1024)
        let (_, inFlight) = try await client.start(.post(), body: body)

        try await server.withConnection { connection in
            connection.initiateGracefulShutdown()
        }

        let response = try await inFlight.get(timeout: .seconds(30))
        #expect(response.body == body)

        // The connection closes once the in-flight request is done and the final GOAWAY was sent.
        try await client.closeFuture.get(timeout: .seconds(30))

        let afterGoaway = await #expect(throws: (any Error).self) { try await client.request(.get()) }
        #expect(afterGoaway != nil)
    }
}
