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
@testable import NIOHTTP3

struct HTTP3ConnectionContextTests {
    @available(anyAppleOS 27, *)
    static var frameError: HTTP3Error {
        HTTP3Error(
            code: .unexpectedFrame,
            message: "Bad frame",
            cause: nil,
            errorCode: .frameUnexpected,
            location: .here()
        )
    }

    // MARK: Closing

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func closeConnectionSendsOneCloseEvent(isServer: Bool) throws {
        let harness = try ContextHarness(isServer: isServer)
        #expect(!harness.context.isClosing)

        harness.context.closeConnection(Self.frameError)

        // The close is only sent on the next loop tick.
        #expect(harness.recorder.closeEvents.isEmpty)
        #expect(harness.context.isClosing)
        let events = harness.closeEvents()
        #expect(events.map(\.code) == [QUICApplicationErrorCode(.frameUnexpected)])
        #expect(events.map(\.reasonPhrase) == ["Bad frame"])
        #expect(harness.context.connectionError?.code == .unexpectedFrame)
        #expect(harness.context.connectionError?.h3ErrorCode == .frameUnexpected)

        // Only the first close counts.
        harness.context.closeConnection(
            HTTP3Error(code: .none, message: "", cause: nil, errorCode: .internalError, location: .here())
        )
        #expect(harness.closeCodes() == [.frameUnexpected])
        #expect(harness.context.connectionError?.h3ErrorCode == .frameUnexpected)
    }

    @available(anyAppleOS 27, *)
    @Test func closeConnectionWithNoErrorDoesNotSetConnectionError() throws {
        let harness = try ContextHarness.server()

        harness.context.closeConnection(
            HTTP3Error(code: .none, message: "Done", cause: nil, errorCode: .noError, location: .here())
        )

        #expect(harness.closeCodes() == [.noError])
        #expect(harness.context.isClosing)
        #expect(harness.context.connectionError == nil)
    }

    @available(anyAppleOS 27, *)
    @Test func closeConnectionWithoutAnErrorCodeClosesWithNoError() throws {
        // An error which has no H3 error code still fails the streams, but there's no code to tell the peer.
        let harness = try ContextHarness.server()

        harness.context.closeConnection(
            HTTP3Error(code: .connectionClosed, message: "", cause: nil, errorCode: nil, location: .here())
        )

        #expect(harness.closeCodes() == [.noError])
        #expect(harness.context.connectionError?.code == .connectionClosed)
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func peerClosedConnectionWithAnApplicationError(isServer: Bool) throws {
        let harness = try ContextHarness(isServer: isServer)

        harness.context.peerClosedConnection(
            QUICConnectionError(reason: "Bye", isApplication: true, code: HTTP3ErrorCode.requestCancelled.rawValue)
        )

        #expect(harness.context.isClosing)
        let error = try #require(harness.context.connectionError)
        #expect(error.code == .remoteConnectionError)
        #expect(error.h3ErrorCode == .requestCancelled)
        #expect(error.message == "Bye")
        #expect(error.cause is QUICConnectionError)
        // The peer already closed: nothing is sent, not even later.
        harness.context.closeConnection(Self.frameError)
        #expect(harness.closeCodes() == [])
        #expect(harness.context.connectionError?.code == .remoteConnectionError)
    }

    @available(anyAppleOS 27, *)
    @Test func peerClosedConnectionWithATransportError() throws {
        let harness = try ContextHarness.client()

        // RFC 9000 § 20.1: PROTOCOL_VIOLATION, which isn't an H3 error code.
        harness.context.peerClosedConnection(QUICConnectionError(reason: "", isApplication: false, code: 0x0A))

        #expect(harness.context.isClosing)
        #expect(harness.context.connectionError?.code == .remoteConnectionError)
        #expect(harness.context.connectionError?.h3ErrorCode == nil)
        #expect(harness.closeCodes() == [])
    }

    @available(anyAppleOS 27, *)
    @Test func peerClosedConnectionKeepsTheErrorTheConnectionClosedWith() throws {
        let harness = try ContextHarness.server()
        harness.context.closeConnection(Self.frameError)

        harness.context.peerClosedConnection(QUICConnectionError(reason: "", isApplication: true, code: 0x100))

        #expect(harness.context.connectionError?.code == .unexpectedFrame)
        #expect(harness.closeCodes() == [.frameUnexpected])
    }

    @available(anyAppleOS 27, *)
    @Test func connectionClosedSendsNothingLater() throws {
        let harness = try ContextHarness.server()

        harness.context.connectionClosed()

        #expect(harness.context.isClosing)
        #expect(harness.context.connectionError == nil)
        harness.context.closeConnection(Self.frameError)
        #expect(harness.closeCodes() == [])
        #expect(harness.context.connectionError == nil)
    }

    @available(anyAppleOS 27, *)
    @Test func connectionClosedAfterACloseStillSendsIt() throws {
        // The close was decided before the connection went away, and is sent to the channel it was decided on.
        let harness = try ContextHarness.server()
        harness.context.closeConnection(Self.frameError)

        harness.context.connectionClosed()

        #expect(harness.closeCodes() == [.frameUnexpected])
        #expect(harness.context.connectionError?.code == .unexpectedFrame)
    }

    // MARK: Request streams

    @available(anyAppleOS 27, *)
    @Test func serverAcceptsClientRequestStreams() throws {
        let harness = try ContextHarness.server()

        for index: UInt64 in [0, 1, 2, 10] {
            #expect(
                harness.context.inboundRequestStreamReceived(id: .contextStream(.clientInitiatedBidirectional, index))
                    == nil
            )
        }

        #expect(harness.closeCodes() == [])
    }

    @available(anyAppleOS 27, *)
    @Test func serverRejectsRequestStreamsOnceClosing() throws {
        let harness = try ContextHarness.server()
        harness.context.closeConnection(Self.frameError)

        #expect(harness.context.inboundRequestStreamReceived(id: 0) == QUICApplicationErrorCode(.streamCreationError))

        #expect(harness.closeCodes() == [.frameUnexpected])
    }

    @available(anyAppleOS 27, *)
    @Test func clientReceivingAServerBidirectionalStreamIsStreamCreationError() throws {
        // RFC 9114 § 6.1: clients MUST treat a server-initiated bidirectional stream as a connection error of type
        // H3_STREAM_CREATION_ERROR.
        let harness = try ContextHarness.client()

        let code = harness.context.inboundRequestStreamReceived(id: .contextStream(.serverInitiatedBidirectional, 0))

        #expect(code == QUICApplicationErrorCode(.streamCreationError))
        #expect(harness.closeCodes() == [.streamCreationError])
        #expect(harness.context.connectionError?.h3ErrorCode == .streamCreationError)
    }

    @available(anyAppleOS 27, *)
    @Test func clientMayOpenRequestStreams() throws {
        let harness = try ContextHarness.client()

        try harness.context.outboundRequestStreamRequested()
        harness.context.outboundRequestStreamOpened(id: 0)
        try harness.context.outboundRequestStreamRequested()
        harness.context.outboundRequestStreamOpened(id: 4)
        harness.context.requestStreamClosed(id: 0)
        harness.context.requestStreamClosed(id: 4)
        try harness.context.outboundRequestStreamRequested()

        #expect(harness.closeCodes() == [])
    }

    @available(anyAppleOS 27, *)
    @Test func serverMayNotOpenRequestStreams() throws {
        let harness = try ContextHarness.server()

        #expect {
            try harness.context.outboundRequestStreamRequested()
        } throws: { error in
            (error as? HTTP3Error)?.code == .streamCreationError && (error as? HTTP3Error)?.h3ErrorCode == nil
        }
    }

    @available(anyAppleOS 27, *)
    @Test func clientMayNotOpenRequestStreamsOnceClosing() throws {
        let harness = try ContextHarness.client()
        harness.context.closeConnection(Self.frameError)

        #expect {
            try harness.context.outboundRequestStreamRequested()
        } throws: { error in
            (error as? HTTP3Error)?.code == .streamCreationError
        }
    }

    // MARK: Stream core

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func coreStartsFromTheContext(isServer: Bool) throws {
        let harness = try ContextHarness(isServer: isServer)

        for kind in [HTTP3StreamCore.Kind.request, .rejected] {
            let core = HTTP3StreamCore(kind: kind, context: harness.context)
            #expect(core.kind == kind)
            #expect(core.context === harness.context)
            #expect(core.validator.connectionType == (isServer ? .server : .client))
            #expect(core.outboundHasEnded == false)
            #expect(!core.reader.isComplete)
        }
    }

    @available(anyAppleOS 27, *)
    static var extendedConnectRequest: HTTPRequest {
        var request = HTTPRequest(method: .connect, scheme: "https", authority: "example.com", path: "/chat")
        request.extendedConnectProtocol = "websocket"
        return request
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func coreReaderAcceptsExtendedConnectOnlyIfEnabled(enabled: Bool) throws {
        // RFC 9220 § 3: Extended CONNECT is only allowed once the server sent SETTINGS_ENABLE_CONNECT_PROTOCOL.
        let harness = try ContextHarness.server(settings: HTTP3Settings(enableConnectProtocol: enabled))
        var core = HTTP3StreamCore(kind: .request, context: harness.context)

        let action = Self.read(ContextBytes.headersFrame(request: Self.extendedConnectRequest), into: &core)

        switch action {
        case .part(.requestHead(let request)) where enabled:
            #expect(request == Self.extendedConnectRequest)
        case .streamError(let error, _, _) where !enabled:
            #expect(error.code == .extendedConnectNotEnabled)
            #expect(error.h3ErrorCode == .messageError)
        default:
            Issue.record("Unexpected \(action)")
        }
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [0, 1])
    func coreReaderUsesTheMaximumHeadersFrameLength(tooLongBy: Int) throws {
        // RFC 9114 § 10.5: a HEADERS frame larger than allowed is a connection error of type H3_EXCESSIVE_LOAD.
        let request = HTTPRequest(method: .get, scheme: "https", authority: "example.com", path: "/")
        let frame = ContextBytes.headersFrame(request: request)
        // The frame's type and length are one byte each.
        var configuration = HTTP3StreamsConfiguration()
        configuration.maximumHeadersFrameLength = frame.count - 2 - tooLongBy
        let harness = try ContextHarness.server(configuration: configuration)
        var core = HTTP3StreamCore(kind: .request, context: harness.context)

        let action = Self.read(frame, into: &core)

        switch action {
        case .part(.requestHead(let head)) where tooLongBy == 0:
            #expect(head == request)
        case .connectionError(let error) where tooLongBy > 0:
            #expect(error.h3ErrorCode == .excessiveLoad)
        default:
            Issue.record("Unexpected \(action)")
        }
    }

    @available(anyAppleOS 27, *)
    @Test func serverCoreWritesTheResponseOnlyAfterReadingTheRequest() throws {
        // RFC 9114 § 4.1: there's no response without a request. Reading and writing share the validator.
        let harness = try ContextHarness.server()
        var core = HTTP3StreamCore(kind: .request, context: harness.context)

        #expect(throws: HTTP3Error.self) { try core.willWriteResponseHead(isInformational: false) }
        #expect(throws: HTTP3Error.self) { try core.willWriteResponseHead(isInformational: true) }

        let request = HTTPRequest(method: .get, scheme: "https", authority: "example.com", path: "/")
        guard case .part(.requestHead) = Self.read(ContextBytes.headersFrame(request: request), into: &core) else {
            Issue.record("Expected the request head")
            return
        }

        try core.willWriteResponseHead(isInformational: true)
        #expect(core.outboundHasEnded == false)
        try core.willWriteResponseHead(isInformational: false)
        try core.willWriteBody()
        try core.willWriteBody()
        #expect(core.outboundHasEnded == false)
        try core.willWriteTrailers()
        #expect(core.outboundHasEnded == true)

        #expect(throws: HTTP3Error.self) { try core.willWriteBody() }
        #expect(throws: HTTP3Error.self) { try core.willEnd() }
        #expect(throws: HTTP3Error.self) { try core.willWriteTrailers() }
        #expect(throws: HTTP3Error.self) { try core.willWriteResponseHead(isInformational: false) }
    }

    @available(anyAppleOS 27, *)
    @Test func serverCoreEndsWithoutTrailers() throws {
        let harness = try ContextHarness.server()
        var core = HTTP3StreamCore(kind: .request, context: harness.context)
        let request = HTTPRequest(method: .get, scheme: "https", authority: "example.com", path: "/")
        guard case .part(.requestHead) = Self.read(ContextBytes.headersFrame(request: request), into: &core) else {
            Issue.record("Expected the request head")
            return
        }

        // Nothing but the head may come first.
        #expect(throws: HTTP3Error.self) { try core.willWriteBody() }
        #expect(throws: HTTP3Error.self) { try core.willWriteTrailers() }
        #expect(throws: HTTP3Error.self) { try core.willEnd() }
        #expect(core.outboundHasEnded == false)

        try core.willWriteResponseHead(isInformational: false)
        try core.willEnd()
        #expect(core.outboundHasEnded == true)
        #expect(throws: HTTP3Error.self) { try core.willWriteTrailers() }
    }

    @available(anyAppleOS 27, *)
    @Test func clientCoreReadsTheResponseOnlyAfterWritingTheRequest() throws {
        let harness = try ContextHarness.client()
        let response = ContextBytes.headersFrame(response: HTTPResponse(status: .ok))

        // RFC 9114 § 4.1: a response before the request is malformed.
        var early = HTTP3StreamCore(kind: .request, context: harness.context)
        switch Self.read(response, into: &early) {
        case .streamError(let error, let stopSending, let reset):
            #expect(error.h3ErrorCode == .messageError)
            #expect(stopSending == QUICApplicationErrorCode(.messageError))
            #expect(reset == QUICApplicationErrorCode(.messageError))
        case let action:
            Issue.record("Unexpected \(action)")
        }

        var core = HTTP3StreamCore(kind: .request, context: harness.context)
        try core.willWriteRequestHead(method: .get)
        switch Self.read(response, into: &core) {
        case .part(.responseHead(let head)):
            #expect(head.status == .ok)
        case let action:
            Issue.record("Unexpected \(action)")
        }
    }

    @available(anyAppleOS 27, *)
    @Test func clientCoreWritesOneRequestHead() throws {
        let harness = try ContextHarness.client()
        var core = HTTP3StreamCore(kind: .request, context: harness.context)

        #expect(throws: HTTP3Error.self) { try core.willWriteBody() }
        try core.willWriteRequestHead(method: .get)
        #expect(throws: HTTP3Error.self) { try core.willWriteRequestHead(method: .get) }
        try core.willWriteBody()
        try core.willEnd()
        #expect(core.outboundHasEnded == true)
    }

    /// Reads `bytes` into `core` like a stream visit, and returns what the reader says to do next.
    @available(anyAppleOS 27, *)
    static func read(_ bytes: [UInt8], into core: inout HTTP3StreamCore) -> HTTP3MessageReader.Action {
        guard case .read = core.nextReadAction(afterRead: false) else {
            Issue.record("Expected the reader to ask for bytes")
            return .finished
        }
        _ = core.consume(bytes.span.bytes) { payload in payload.byteCount }
        return core.nextReadAction(afterRead: true)
    }
}
