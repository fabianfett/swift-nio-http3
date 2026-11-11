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
public import HTTPTypes
public import NIOQUIC
public import NIOQUICHelpers

/// The HTTP/3 layer's own state for a stream.
///
/// It's noncopyable, like the ``HTTP3RequestStreamValidator`` it owns.
@usableFromInline
@available(anyAppleOS 27, *)
struct HTTP3StreamCore: ~Copyable {
    @usableFromInline
    enum Kind: UInt8 {
        /// A request stream the user sees.
        case request
        /// A request stream the peer opened, which this endpoint refused. Its bytes are discarded.
        case rejected
        /// This endpoint's control stream.
        case outboundControl
        /// A unidirectional stream the peer opened, whose type hasn't been read yet.
        case inboundUnidirectional
        case inboundControl
        case inboundQPACKEncoder
        case inboundQPACKDecoder
        /// A stream whose bytes are discarded.
        case discarded
    }

    @usableFromInline
    var kind: Kind

    @usableFromInline
    let context: HTTP3ConnectionContext

    @usableFromInline
    var reader: HTTP3MessageReader

    @usableFromInline
    var writer: HTTP3MessageWriter

    /// Checks the order of the messages in both directions of a request stream. The reader and the writer use it
    /// through the core, as the generic code can't see it.
    var validator: HTTP3RequestStreamValidator

    /// The events of the current visit.
    @usableFromInline
    var events: QUICStreamEvents

    /// Whether the stream was counted as an open request stream by the connection.
    @usableFromInline
    var isTracked: Bool

    /// The shortest run of contiguous bytes a unidirectional stream's type needs.
    @usableFromInline
    var streamTypeNeed: UInt8

    /// A STOP\_SENDING to send once the current read is over.
    @usableFromInline
    var pendingStopSending: QUICApplicationErrorCode?

    @usableFromInline
    init(kind: Kind, context: HTTP3ConnectionContext) {
        self.kind = kind
        self.context = context
        self.reader = HTTP3MessageReader(
            extendedConnectSupported: context.extendedConnectSupported,
            maximumHeadersLength: context.configuration.maximumHeadersFrameLength
        )
        self.writer = HTTP3MessageWriter()
        self.validator = HTTP3RequestStreamValidator(connectionType: context.isServer ? .server : .client)
        self.events = []
        self.isTracked = false
        self.streamTypeNeed = 1
        self.pendingStopSending = nil
    }
}

// MARK: - Validated reads and writes

@available(anyAppleOS 27, *)
extension HTTP3StreamCore {
    /// What the reader should do next. See ``HTTP3MessageReader/nextAction(afterRead:validator:)``.
    @usableFromInline
    mutating func nextReadAction(afterRead: Bool) -> HTTP3MessageReader.Action {
        self.reader.nextAction(afterRead: afterRead, validator: &self.validator)
    }

    /// Parses `bytes`, returning how many of them were consumed. See
    /// ``HTTP3MessageReader/consume(_:validator:_:)``.
    @usableFromInline
    mutating func consume(_ bytes: borrowing RawSpan, _ deliver: (_ payload: borrowing RawSpan) -> Int) -> Int {
        self.reader.consume(bytes, validator: &self.validator, deliver)
    }

    /// Checks a response head may be written now.
    @usableFromInline
    mutating func willWriteResponseHead(isInformational: Bool) throws(HTTP3Error) {
        try self.writer.willWriteHead(isInformational: isInformational, validator: &self.validator)
    }

    /// Checks a request head may be written now, and records its method: the response's content-length depends on
    /// it.
    @usableFromInline
    mutating func willWriteRequestHead(method: HTTPRequest.Method) throws(HTTP3Error) {
        try self.writer.willWriteHead(isInformational: false, validator: &self.validator)
        self.reader.requestMethod = method
    }

    /// Checks a body part may be written now.
    @usableFromInline
    mutating func willWriteBody() throws(HTTP3Error) {
        try self.writer.willWriteBody(validator: &self.validator)
    }

    /// Checks trailers may be written now. They end the outbound message.
    @usableFromInline
    mutating func willWriteTrailers() throws(HTTP3Error) {
        try self.writer.willWriteTrailers(validator: &self.validator)
    }

    /// Checks the outbound message may end now, without trailers.
    @usableFromInline
    mutating func willEnd() throws(HTTP3Error) {
        try self.writer.willEnd(validator: &self.validator)
    }

    /// Whether the end of the outbound message has been written.
    @usableFromInline
    var outboundHasEnded: Bool {
        self.validator.outboundHasEnded
    }
}

/// The state of one HTTP/3 stream: the HTTP/3 layer's own, and the user's state for requests.
///
/// This is the `StreamState` of every ``HTTP3ServerConsumer`` and ``HTTP3ClientConsumer``. For a request
/// stream, it is how the request is read and written: see ``readRequestPart(from:body:)`` and
/// ``writeResponseHead(_:to:)`` for servers, and ``writeRequestHead(_:to:)`` and
/// ``readResponsePart(from:body:)`` for clients.
///
/// Reading and writing take the `QUICStream` the state belongs to, which the consumer is handed alongside it.
/// Write to that stream only through this type: it frames what's written.
///
/// It's noncopyable: the stream's state only ever lives in the stream table, which hands it out `inout`.
@available(anyAppleOS 27, *)
public struct HTTP3StreamState<RequestState>: ~Copyable {
    @usableFromInline
    var core: HTTP3StreamCore

    @usableFromInline
    var _state: RequestState?

    @inlinable
    init(core: consuming HTTP3StreamCore, state: RequestState?) {
        self.core = core
        self._state = state
    }

    /// The user's state for this request.
    @inlinable
    public var state: RequestState {
        _read {
            yield self._state!
        }
        _modify {
            yield &self._state!
        }
    }

    /// The events which happened to the stream since it was last visited.
    @inlinable
    public var events: QUICStreamEvents {
        self.core.events
    }

    /// Whether the whole inbound message has been read.
    @inlinable
    public var isInboundComplete: Bool {
        self.core.reader.isComplete
    }

    /// Whether the end of the outbound message has been written.
    @inlinable
    public var isOutboundComplete: Bool {
        self.core.outboundHasEnded
    }
}

@available(anyAppleOS 27, *)
extension HTTP3StreamState {
    /// Aborts the stream in both directions, with H3\_REQUEST\_CANCELLED unless given another code.
    ///
    /// Reads made afterwards fail with `error`, once.
    @inlinable
    public mutating func cancel<Consumer: QUICStreamConsumer & ~Copyable>(
        code: HTTP3ErrorCode = .requestCancelled,
        stream: inout QUICStream<Consumer>
    ) {
        Self._cancel(&self.core, error: nil, code: code, stream: &stream)
    }

    @inlinable
    static func _cancel<Consumer: QUICStreamConsumer & ~Copyable>(
        _ core: inout HTTP3StreamCore,
        error: HTTP3Error?,
        code: HTTP3ErrorCode,
        stream: inout QUICStream<Consumer>
    ) {
        let applicationCode = core.reader.cancelled(code: code, error: error)
        if stream.isReceiveOpen {
            stream.sendStopSending(code: applicationCode)
        }
        if stream.isSendOpen {
            stream.sendResetStream(code: applicationCode)
        }
    }
}

@available(anyAppleOS 27, *)
@available(*, unavailable)
extension HTTP3StreamState: Sendable {}

@available(anyAppleOS 27, *)
@available(*, unavailable)
extension HTTP3StreamCore: Sendable {}
