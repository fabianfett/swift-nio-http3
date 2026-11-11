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

import H3EchoServer
import HTTP3
import HTTPTypes
import Logging
import NIOConcurrencyHelpers
import NIOCore
import NIOHTTP3
import NIOPosix
import NIOQUIC
import NIOQUICHelpers
import Testing

@Suite(.timeLimit(.minutes(2)))
struct StreamsEchoServerTests {
    private static let authenticationConfigurations: [AuthenticationConfiguration] = [.keys, .certs]

    // MARK: Lightweight server, channel client

    @Test(arguments: Self.authenticationConfigurations)
    @available(anyAppleOS 27, *)
    func lightweightServerEchoesToChannelClient(authenticationConfiguration: AuthenticationConfiguration) async throws {
        try await withEchoServer(.lightweight, authenticationConfiguration) { address, credentials in
            let client = try await ChannelClient.connect(to: address, credentials: credentials)
            defer { Task { try? await client.close() } }

            // No body: the response is a head only.
            let get = try await client.request(.get())
            #expect(get.head.status == .ok)
            #expect(get.body.readableBytes == 0)
            #expect(get.trailers == nil)

            // A body is echoed.
            let post = try await client.request(.post(), body: ByteBuffer(string: "Hello, HTTP/3!"))
            #expect(post.head.status == .ok)
            #expect(post.body == ByteBuffer(string: "Hello, HTTP/3!"))

            // So are trailers.
            let trailers: HTTPFields = [HTTPField.Name("x-checksum")!: "1234"]
            let withTrailers = try await client.request(.post(), body: ByteBuffer(string: "abc"), trailers: trailers)
            #expect(withTrailers.body == ByteBuffer(string: "abc"))
            #expect(withTrailers.trailers == trailers)
        }
    }

    @Test
    @available(anyAppleOS 27, *)
    func lightweightServerEchoesLargeBodyToChannelClient() async throws {
        try await withEchoServer(.lightweight, .keys) { address, credentials in
            let client = try await ChannelClient.connect(to: address, credentials: credentials)
            defer { Task { try? await client.close() } }

            // Several times the stream's flow control window (1 MB), so it can only get through if the server
            // keeps reading as the client's credit is replenished.
            let body = ByteBuffer.pattern(count: 6 * 1024 * 1024)
            let response = try await client.request(.post(), body: body)
            #expect(response.head.status == .ok)
            #expect(response.body.readableBytes == body.readableBytes)
            #expect(response.body == body)
        }
    }

    @Test
    @available(anyAppleOS 27, *)
    func lightweightServerHandlesConcurrentChannelClientRequests() async throws {
        try await withEchoServer(.lightweight, .keys) { address, credentials in
            let client = try await ChannelClient.connect(to: address, credentials: credentials)
            defer { Task { try? await client.close() } }

            // More requests than the server allows streams (100): the later ones wait for credit.
            try await withThrowingTaskGroup(of: Void.self) { group in
                for index in 0..<250 {
                    group.addTask {
                        let body = ByteBuffer.pattern(count: 100 + index * 37, seed: UInt8(truncatingIfNeeded: index))
                        let response = try await client.request(.post("/\(index)"), body: body)
                        #expect(response.head.status == .ok)
                        #expect(response.body == body)
                    }
                }
                try await group.waitForAll()
            }
        }
    }

    // MARK: Lightweight client, channel server

    @Test(arguments: Self.authenticationConfigurations)
    @available(anyAppleOS 27, *)
    func lightweightClientTalksToChannelServer(authenticationConfiguration: AuthenticationConfiguration) async throws {
        try await withEchoServer(.channel, authenticationConfiguration) { address, credentials in
            let client = try await StreamsClient.connect(to: address, credentials: credentials)
            defer { Task { try? await client.close() } }

            let get = try await client.request(.get())
            #expect(get.head.status == .ok)
            #expect(get.body.readableBytes == 0)

            let post = try await client.request(.post(), body: ByteBuffer(string: "Hello from the lightweight client"))
            #expect(post.body == ByteBuffer(string: "Hello from the lightweight client"))

            let trailers: HTTPFields = [HTTPField.Name("x-checksum")!: "5678"]
            let withTrailers = try await client.request(.post(), body: ByteBuffer(string: "xyz"), trailers: trailers)
            #expect(withTrailers.body == ByteBuffer(string: "xyz"))
            #expect(withTrailers.trailers == trailers)

            let body = ByteBuffer.pattern(count: 4 * 1024 * 1024)
            let large = try await client.request(.post(), body: body)
            #expect(large.body == body)

            try await withThrowingTaskGroup(of: Void.self) { group in
                for index in 0..<250 {
                    group.addTask {
                        let body = ByteBuffer.pattern(count: 50 + index * 13, seed: UInt8(truncatingIfNeeded: index))
                        let response = try await client.request(.post("/\(index)"), body: body)
                        #expect(response.body == body)
                    }
                }
                try await group.waitForAll()
            }
        }
    }

    // MARK: Lightweight client, lightweight server

    @Test
    @available(anyAppleOS 27, *)
    func lightweightClientTalksToLightweightServer() async throws {
        try await withEchoServer(.lightweight, .keys) { address, credentials in
            let client = try await StreamsClient.connect(to: address, credentials: credentials)
            defer { Task { try? await client.close() } }

            let get = try await client.request(.get())
            #expect(get.head.status == .ok)

            let body = ByteBuffer.pattern(count: 4 * 1024 * 1024 + 17)
            let large = try await client.request(.post(), body: body)
            #expect(large.body == body)

            try await withThrowingTaskGroup(of: Void.self) { group in
                for index in 0..<250 {
                    group.addTask {
                        let body = ByteBuffer.pattern(count: index * 101, seed: UInt8(truncatingIfNeeded: index))
                        let response = try await client.request(.post("/\(index)"), body: body)
                        #expect(response.body == body)
                    }
                }
                try await group.waitForAll()
            }
        }
    }

    // MARK: Back pressure

    /// The client stops reading the response: the echo server should stop reading the request, as it can't
    /// send it back, which should then stop the client sending.
    @Test
    @available(anyAppleOS 27, *)
    func writeBackPressurePropagatesThroughTheEchoServer() async throws {
        try await withEchoServer(.lightweight, .keys) { address, credentials in
            let client = try await StreamsClient.connect(to: address, credentials: credentials)
            defer { Task { try? await client.close() } }

            let body = ByteBuffer.pattern(count: 16 * 1024 * 1024)
            let readGate = NIOLockedValueBox(true)
            let written = NIOLockedValueBox(0)
            let (handle, response) = try await client.start(.post(), body: body, readGate: readGate, written: written)

            // Wait until the client can't write any more.
            var stalledAt = -1
            for _ in 0..<100 {
                try await Task.sleep(for: .milliseconds(50))
                let now = written.withLockedValue { $0 }
                if now == stalledAt { break }
                stalledAt = now
            }

            #expect(stalledAt < body.readableBytes / 2, "The client wrote \(stalledAt) bytes without being read")

            // Once the client reads, the whole body makes it through.
            readGate.withLockedValue { $0 = false }
            try await client.resume(handle)

            let collected = try await response.get(timeout: .seconds(30))
            #expect(written.withLockedValue { $0 } == body.readableBytes)
            #expect(collected.body == body)
        }
    }
}

/// Runs `body` with an echo server on localhost.
@available(anyAppleOS 27, *)
private func withEchoServer(
    _ api: EchoServerAPI,
    _ authenticationConfiguration: AuthenticationConfiguration,
    _ body: (_ address: SocketAddress, _ credentials: Credentials) async throws -> Void
) async throws {
    let credentials = try TestCertificates.makeCredentials(for: authenticationConfiguration)
    let server = try await EchoServer.bind(
        api: api,
        host: "127.0.0.1",
        port: 0,
        quicConfiguration: credentials.serverConfiguration,
        logger: Logger(label: "EchoServer")
    )

    do {
        try await body(server.localAddress!, credentials)
    } catch {
        try? await server.close()
        throw error
    }
    try await server.close()
}
