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

@_spi(PackageInternal) public import HTTP3
import HTTPTypes
import Logging
public import NIOCore
public import NIOQUICHelpers

/// The connection-wide HTTP/3 state.
///
/// This is shared by every stream on the connection and deliberately not generic: only the thin layer which
/// touches `QUICStream` is, so that it can be specialized for the user's consumer.
@usableFromInline
@available(anyAppleOS 27, *)
final class HTTP3ConnectionContext {
    @usableFromInline
    let isServer: Bool

    @usableFromInline
    let configuration: HTTP3StreamsConfiguration

    @usableFromInline
    let eventLoop: any EventLoop

    private var stateMachine: HTTP3ConnectionStateMachine
    private let logger: Logger

    /// Whether Extended CONNECT requests may be used on this connection (RFC 9220 § 3).
    @usableFromInline
    var extendedConnectSupported: Bool {
        self.stateMachine.extendedConnectSupported
    }

    /// The connection channel, to close the connection with.
    ///
    /// The channel owns the consumer, which owns this: the reference is dropped in ``connectionClosed()`` to
    /// break the cycle.
    private var channel: (any Channel)?

    /// Set once the connection is closing, so that streams closing as a consequence aren't treated as errors.
    @usableFromInline
    private(set) var isClosing: Bool

    /// The error the connection closed with, reported to streams which close because of it.
    @usableFromInline
    private(set) var connectionError: HTTP3Error?

    init(
        isServer: Bool,
        settings: HTTP3Settings,
        configuration: HTTP3StreamsConfiguration,
        channel: any Channel,
        logger: Logger
    ) {
        precondition(
            settings.qpackMaximumTableCapacity == 0 && settings.qpackBlockedStreams == 0,
            "The QPACK dynamic table is not supported"
        )
        self.isServer = isServer
        self.configuration = configuration
        self.eventLoop = channel.eventLoop
        self.stateMachine = HTTP3ConnectionStateMachine(settings: settings, type: isServer ? .server : .client)
        self.logger = logger
        self.channel = channel
        self.isClosing = false
        self.connectionError = nil

        switch self.stateMachine.initialize() {
        case .createControlStream:
            ()  // Opened once the connection is active.
        case .createControlAndDecoderStreams:
            preconditionFailure("A QPACK decoder stream is only needed for a dynamic table")
        case .none:
            ()
        }
    }

    // MARK: Closing

    /// Closes the connection because of `error`.
    ///
    /// The close happens on the next loop tick: this is usually called while the stream table is being drained,
    /// which a close must not re-enter.
    @usableFromInline
    func closeConnection(_ error: HTTP3Error) {
        switch self.stateMachine.emitConnectionErrorFromStream(error: error, allowNotStarted: true) {
        case .emitConnectionError(let error):
            self.close(error)
        case .none:
            ()
        }
    }

    /// Closes the connection with H3\_NO\_ERROR.
    private func closeGracefully() {
        switch self.stateMachine.shutdownConnectionImmediately() {
        case .shutdown:
            self.close(
                HTTP3Error(code: .none, message: "", cause: nil, errorCode: .noError, location: .here())
            )
        }
    }

    private func close(_ error: HTTP3Error) {
        guard !self.isClosing else { return }
        self.isClosing = true
        self.logger.debug(
            "Closing connection",
            metadata: [
                "h3.error": "\(error.h3ErrorCode ?? .noError)", "h3.reason": "\(error.message)",
            ]
        )
        if error.h3ErrorCode != HTTP3ErrorCode.noError {
            self.connectionError = error
        }

        let event = QUICCloseConnectionEvent(
            code: QUICApplicationErrorCode(error.h3ErrorCode ?? .noError),
            reasonPhrase: error.message
        )
        guard let channel = self.channel else { return }
        self.eventLoop.assumeIsolated().execute {
            channel.triggerUserOutboundEvent(event, promise: nil)
        }
    }

    /// The peer closed the connection.
    func peerClosedConnection(_ error: QUICConnectionError) {
        let h3Error = HTTP3Error(
            code: .remoteConnectionError,
            message: error.reason,
            cause: error,
            errorCode: error.isApplication ? HTTP3ErrorCode(rawValue: error.code) : nil,
            location: .here()
        )
        self.isClosing = true
        if self.connectionError == nil {
            self.connectionError = h3Error
        }
        _ = self.stateMachine.caughtRemoteError(h3Error)
    }

    /// The connection is gone.
    func connectionClosed() {
        self.isClosing = true
        self.channel = nil
        _ = self.stateMachine.shutdownConnectionImmediately()
    }

    // MARK: Request streams

    /// Decides whether to accept a request stream the peer opened.
    ///
    /// A server reports the stream closed with ``requestStreamClosed(id:)``, whether it accepted it or not.
    ///
    /// - Returns: `nil` if it's accepted, otherwise the code to reject it with.
    @usableFromInline
    func inboundRequestStreamReceived(id: QUICStreamID) -> QUICApplicationErrorCode? {
        switch self.stateMachine.inboundRequestStreamReceived(streamID: id) {
        case .addHandlers:
            return nil
        case .emitStreamError(let error):
            self.logger.trace("Rejecting inbound request stream", metadata: ["quic.stream.id": "\(id)"])
            return QUICApplicationErrorCode(error.h3ErrorCode ?? .requestRejected)
        case .emitConnectionError(let error):
            self.close(error)
            return QUICApplicationErrorCode(error.h3ErrorCode ?? .streamCreationError)
        }
    }

    /// Checks a request stream may be opened (a client may not, once the server sent GOAWAY).
    @usableFromInline
    func outboundRequestStreamRequested() throws(HTTP3Error) {
        switch self.stateMachine.outboundRequestStreamRequested() {
        case .create:
            ()
        case .failedToCreateStream(let error):
            throw error
        }
    }

    /// The stack assigned an ID to a request stream this endpoint opened.
    @usableFromInline
    func outboundRequestStreamOpened(id: QUICStreamID) {
        self.stateMachine.outboundRequestStreamReady(streamID: id)
    }

    /// A request stream which was accepted, rejected or opened has closed.
    @usableFromInline
    func requestStreamClosed(id: QUICStreamID) {
        switch self.stateMachine.streamClosed(streamID: id, streamType: .request) {
        case .closeConnection:
            self.logger.trace("Closing the connection: GOAWAY was exchanged and no request streams are open")
            self.closeGracefully()
        case .emitConnectionError(let error):
            self.close(error)
        case .none:
            ()
        }
    }
}

@available(*, unavailable)
extension HTTP3ConnectionContext: Sendable {}
