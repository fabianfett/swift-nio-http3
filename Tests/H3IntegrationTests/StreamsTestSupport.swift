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

@_spi(PackageInternal) import HTTP3
import HTTPTypes
import Logging
import NIOConcurrencyHelpers
import NIOCore
import NIOHTTPTypes
import NIOPosix
import NIOQUIC
import NIOQUICHelpers

@testable import NIOHTTP3

// MARK: - Lightweight endpoints

/// A UDP channel serving lightweight HTTP/3 connections, and the HTTP/3 connections it accepted.
@available(anyAppleOS 27, *)
struct LightweightServer<Consumer: HTTP3ServerConsumer>: Sendable {
    let channel: any Channel
    /// Only used on their event loop: `HTTP3Connection` isn't `Sendable`.
    let connections: NIOLockedValueBox<[NIOLoopBound<HTTP3Connection<Consumer>>]>

    var address: SocketAddress {
        self.channel.localAddress!
    }

    /// Binds a server on localhost.
    ///
    /// - Parameters:
    ///   - credentials: The server's credentials.
    ///   - settings: The SETTINGS the server sends.
    ///   - handlers: Added to the UDP channel's pipeline before the QUIC handler.
    ///   - makeConsumer: Makes the consumer of each connection the server accepts.
    /// - Returns: The server.
    /// - Throws: If the server can't be bound.
    static func bind(
        credentials: Credentials,
        settings: HTTP3Settings = HTTP3Settings(),
        handlers: [any ChannelHandler & Sendable] = [],
        _ makeConsumer: @escaping @Sendable (_ connection: HTTP3Connection<Consumer>) -> Consumer
    ) async throws -> Self {
        let connections = NIOLockedValueBox<[NIOLoopBound<HTTP3Connection<Consumer>>]>([])
        let channel = try await DatagramBootstrap(group: MultiThreadedEventLoopGroup.singleton)
            .bind(host: "127.0.0.1", port: 0)
            .flatMapThrowing { channel in
                try channel.pipeline.syncOperations.addHandlers(handlers)
                let handler = QUICHandler<Consumer>(
                    channel: channel,
                    quicConfiguration: credentials.serverConfiguration,
                    asyncVerifier: nil,
                    authenticator: nil,
                    logger: Logger(label: "LightweightServer")
                ) { connection in
                    let http3 = HTTP3Connection<Consumer>.server(connection, settings: settings)
                    connections.withLockedValue { $0.append(NIOLoopBound(http3, eventLoop: connection.eventLoop)) }
                    return makeConsumer(http3)
                }
                try channel.pipeline.syncOperations.addHandler(handler)
                return channel
            }
            .get()
        return Self(channel: channel, connections: connections)
    }

    /// Runs `body` on the event loop of the first connection the server accepted, once it has.
    func withConnection<Result: Sendable>(
        _ body: @escaping @Sendable (_ connection: HTTP3Connection<Consumer>) throws -> Result
    ) async throws -> Result {
        let connection = try await waitFor { self.connections.withLockedValue { $0.first } }
        return try await connection.eventLoop.submit { try body(connection.value) }.get()
    }

    func close() async throws {
        try await self.channel.close()
    }
}

/// A lightweight HTTP/3 client, connected to a server.
@available(anyAppleOS 27, *)
struct LightweightClient<Consumer: HTTP3ClientConsumer>: Sendable {
    let udpChannel: any Channel
    /// Only used on its event loop: `HTTP3Connection` isn't `Sendable`.
    let connection: NIOLoopBound<HTTP3Connection<Consumer>>
    let closeFuture: EventLoopFuture<Void>

    /// Connects to the server at `address`.
    ///
    /// - Parameters:
    ///   - address: The server's address.
    ///   - credentials: The credentials to check the server's against.
    ///   - settings: The SETTINGS the client sends.
    ///   - group: The event loops to use.
    ///   - makeConsumer: Makes the consumer of the connection.
    /// - Returns: The client.
    /// - Throws: If the client can't connect.
    static func connect(
        to address: SocketAddress,
        credentials: Credentials,
        settings: HTTP3Settings = HTTP3Settings(),
        group: any EventLoopGroup = MultiThreadedEventLoopGroup.singleton,
        _ makeConsumer: @escaping @Sendable (_ connection: HTTP3Connection<Consumer>) -> Consumer
    ) async throws -> Self {
        let (quicConfiguration, serverName) = credentials.clientConfiguration

        let udpChannel = try await DatagramBootstrap(group: group)
            .channelOption(ChannelOptions.socketOption(.so_reuseaddr), value: 1)
            .bind(host: "127.0.0.1", port: 0)
            .flatMapThrowing { channel in
                let asyncVerifier: AsyncVerifier? =
                    switch credentials {
                    case .certificates(_, _, _, let trustRootsPath):
                        try AsyncVerifier(trustRootsPath: trustRootsPath, eventLoop: channel.eventLoop)
                    case .rawKeys:
                        nil
                    }
                let handler = QUICHandler<Consumer>(
                    channel: channel,
                    quicConfiguration: quicConfiguration,
                    asyncVerifier: asyncVerifier,
                    authenticator: nil,
                    logger: Logger(label: "LightweightClient")
                ) { connection in
                    makeConsumer(.client(connection, settings: settings))
                }
                try channel.pipeline.syncOperations.addHandler(handler)
                return channel
            }
            .get()

        let connection = try await udpChannel.pipeline.handler(type: QUICHandler<Consumer>.self)
            .flatMap { handler in
                handler.createOutboundConnection(serverName: serverName, remoteAddress: address)
            }
            .flatMapThrowing { quicConnection in
                guard let connection = HTTP3Connection(configuredOn: quicConnection) else {
                    throw ChannelError.inappropriateOperationForState
                }
                return NIOLoopBound(connection, eventLoop: quicConnection.eventLoop)
            }
            .get()

        return Self(
            udpChannel: udpChannel,
            connection: connection,
            closeFuture: try await connection.eventLoop.submit { connection.value.closeFuture }.get()
        )
    }

    /// Runs `body` on the connection's event loop.
    func withConnection<Result: Sendable>(
        _ body: @escaping @Sendable (_ connection: HTTP3Connection<Consumer>) throws -> Result
    ) async throws -> Result {
        let connection = self.connection
        return try await connection.eventLoop.submit { try body(connection.value) }.get()
    }

    func close() async throws {
        try await self.udpChannel.close()
    }
}

// MARK: - Raw frames

/// HTTP/3 frames to write straight to a QUIC stream, past the HTTP/3 layer.
@available(anyAppleOS 27, *)
enum RawFrames {
    /// The HEADERS frame of `request`.
    static func headers(_ request: HTTPRequest) -> ByteBuffer {
        let maxFieldSectionLength = HTTP3MessageEncoding.maxFieldSectionLength(of: request)
        return ByteBuffer(
            initialCapacity: HTTP3FrameEncoder.Length.headersFrame(maxPayloadLength: maxFieldSectionLength)
        ) {
            HTTP3MessageEncoding.appendHeadersFrame(
                request: request,
                maxFieldSectionLength: maxFieldSectionLength,
                into: &$0,
                preferHuffmanEncoding: true
            )
        }
    }
}

// MARK: - Responses

/// A response as a client saw it.
struct CollectedResponse: Sendable {
    var interimResponses: [HTTPResponse] = []
    var head: HTTPResponse
    var body: ByteBuffer
    var trailers: HTTPFields?
}

/// A request stream closed before its response was complete.
struct IncompleteResponse: Error {
    var cause: (any Error)?
}

// MARK: - Channel client

/// Collects the response on a request stream channel.
final class ResponseCollector: ChannelInboundHandler {
    typealias InboundIn = HTTPResponsePart

    private let promise: EventLoopPromise<CollectedResponse>
    private var head: HTTPResponse?
    private var body = ByteBuffer()

    init(promise: EventLoopPromise<CollectedResponse>) {
        self.promise = promise
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        switch self.unwrapInboundIn(data) {
        case .head(let head):
            if head.status.kind != .informational {
                self.head = head
            }
        case .body(let body):
            self.body.writeImmutableBuffer(body)
        case .end(let trailers):
            if let head = self.head {
                self.promise.succeed(CollectedResponse(head: head, body: self.body, trailers: trailers))
            } else {
                self.promise.fail(IncompleteResponse(cause: nil))
            }
        }
    }

    func errorCaught(context: ChannelHandlerContext, error: any Error) {
        self.promise.fail(error)
    }

    func channelInactive(context: ChannelHandlerContext) {
        self.promise.fail(IncompleteResponse(cause: nil))
        context.fireChannelInactive()
    }
}

/// A client on the `Channel` based API of `NIOHTTP3`, connected to a server.
@available(anyAppleOS 27, *)
struct ChannelClient: Sendable {
    let udpChannel: any Channel
    let connectionChannel: any Channel

    static func connect(
        to address: SocketAddress,
        credentials: Credentials,
        group: any EventLoopGroup = MultiThreadedEventLoopGroup.singleton
    ) async throws -> ChannelClient {
        let (quicConfiguration, serverName) = credentials.clientConfiguration
        let udpChannel = try await DatagramBootstrap(group: group)
            .channelOption(ChannelOptions.socketOption(.so_reuseaddr), value: 1)
            .bind(host: "127.0.0.1", port: 0)
            .get()
        let multiplexer = try await udpChannel.eventLoop.submit {
            try udpChannel.pipeline.syncOperations.configureHTTP3Client(
                channel: udpChannel,
                quicConfiguration: quicConfiguration,
                logger: Logger(label: "ChannelClient")
            )
        }.get()
        let connectionChannel = try await multiplexer.createConnectionChannel(
            serverName: serverName,
            remoteAddress: address,
            connectionInitializer: nil
        ).get()
        return ChannelClient(udpChannel: udpChannel, connectionChannel: connectionChannel)
    }

    func request(
        _ head: HTTPRequest,
        body: ByteBuffer = ByteBuffer(),
        trailers: HTTPFields? = nil
    ) async throws -> CollectedResponse {
        let promise = self.connectionChannel.eventLoop.makePromise(of: CollectedResponse.self)
        let streamChannel = try await self.connectionChannel.pipeline.handler(type: QUICHTTP3ConnectionHandler.self)
            .flatMap { handler in
                handler.createRequestStream { parameters in
                    parameters.channel.eventLoop.makeCompletedFuture {
                        try parameters.channel.pipeline.syncOperations.addHandler(ResponseCollector(promise: promise))
                        return parameters.channel
                    }
                }
            }
            .get()

        streamChannel.write(HTTPRequestPart.head(head), promise: nil)
        var body = body
        while let chunk = body.readSlice(length: min(body.readableBytes, 64 * 1024)), chunk.readableBytes > 0 {
            streamChannel.write(HTTPRequestPart.body(chunk), promise: nil)
        }
        streamChannel.writeAndFlush(HTTPRequestPart.end(trailers), promise: nil)
        return try await promise.futureResult.get(timeout: .seconds(30))
    }

    func close() async throws {
        try? await self.connectionChannel.close()
        try await self.udpChannel.close()
    }
}

// MARK: - Configuration

@available(anyAppleOS 27, *)
extension Credentials {
    var serverConfiguration: QUICConfiguration {
        switch self {
        case .rawKeys(let serverName, let publicKeyPath, let privateKeyPath, _):
            .makeH3ServerConfig(serverName: serverName, publicKeyPath: publicKeyPath, privateKeyPath: privateKeyPath)
        case .certificates(_, let certPath, let keyPath, _):
            .makeH3ServerConfig(certPath: certPath, keyPath: keyPath)
        }
    }

    var clientConfiguration: (QUICConfiguration, serverName: String) {
        switch self {
        case .rawKeys(let serverName, let publicKeyPath, _, _):
            (.makeH3ClientConfig(publicKeyPath: publicKeyPath), serverName)
        case .certificates(let serverName, _, _, let trustRootsPath):
            (.makeH3ClientConfig(trustedRootsPath: trustRootsPath), serverName)
        }
    }
}

extension HTTPRequest {
    static func post(_ path: String = "/echo") -> HTTPRequest {
        HTTPRequest(method: .post, scheme: "https", authority: "localhost", path: path)
    }

    static func get(_ path: String = "/") -> HTTPRequest {
        HTTPRequest(method: .get, scheme: "https", authority: "localhost", path: path)
    }
}

// MARK: - Waiting

extension EventLoopFuture where Value: Sendable {
    /// Waits for the future, failing if it doesn't complete within `timeout`: futures aren't cancelled with the
    /// task waiting for them, so a test which hangs would never reach its time limit.
    func get(timeout: TimeAmount) async throws -> Value {
        let promise = self.eventLoop.makePromise(of: Value.self)
        let timeoutTask = self.eventLoop.scheduleTask(in: timeout) {
            promise.fail(TimedOut())
        }
        self.cascade(to: promise)
        promise.futureResult.whenComplete { _ in timeoutTask.cancel() }
        return try await promise.futureResult.get()
    }
}

struct TimedOut: Error {}

/// Waits until `value` returns something, failing after `timeout`.
@available(anyAppleOS 27, *)
func waitFor<Value>(
    timeout: Duration = .seconds(30),
    _ value: () async throws -> Value?
) async throws -> Value {
    let deadline = ContinuousClock.now + timeout
    while ContinuousClock.now < deadline {
        if let value = try await value() {
            return value
        }
        try await Task.sleep(for: .milliseconds(10))
    }
    throw TimedOut()
}

/// The HTTP/3 error code of the error a request failed with.
@available(anyAppleOS 27, *)
func h3ErrorCode(of error: (any Error)?) -> HTTP3ErrorCode? {
    switch error {
    case let error as HTTP3Error:
        return error.h3ErrorCode
    case let error as IncompleteResponse:
        return h3ErrorCode(of: error.cause)
    default:
        return nil
    }
}
