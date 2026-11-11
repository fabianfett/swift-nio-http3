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
import Testing

@_spi(PackageInternal) @testable import HTTP3

/// How far the inbound message has got.
enum InboundProgress: CaseIterable, Sendable {
    case awaitingHead
    case awaitingBodyOrTrailers
    case ended
}

@Suite struct HTTP3RequestStreamValidatorTests {
    /// A validator whose inbound message got as far as `progress`. A client has written its request head, so that it
    /// may receive a response.
    @available(anyAppleOS 27, *)
    static func makeValidator(
        _ connectionType: HTTP3ConnectionType,
        inbound progress: InboundProgress = .awaitingHead
    ) -> HTTP3RequestStreamValidator {
        var validator = HTTP3RequestStreamValidator(connectionType: connectionType)
        #expect(validator.connectionType == connectionType)
        if connectionType == .client {
            // A client writes its request whether or not it has received anything.
            validator.expectWillWriteHead()
        }
        if progress != .awaitingHead {
            validator.expectReceivedHead()
        }
        if progress == .ended {
            #expect(validator.receivedFrame(.headers, length: 0).kind == .decodeTrailers)
        }
        return validator
    }

    /// A validator which may write its head: a server has received the request head.
    @available(anyAppleOS 27, *)
    static func makeWriter(_ connectionType: HTTP3ConnectionType) -> HTTP3RequestStreamValidator {
        var validator = HTTP3RequestStreamValidator(connectionType: connectionType)
        if connectionType == .server {
            validator.expectReceivedHead()
        }
        return validator
    }

    // MARK: Inbound

    /// Interim responses keep a client waiting for the final head.
    @available(anyAppleOS 27, *)
    @Test(arguments: [(HTTP3ConnectionType.server, 0), (.client, 0), (.client, 3)])
    func inboundMessage(connectionType: HTTP3ConnectionType, interimResponses: Int) throws {
        var validator = Self.makeValidator(connectionType)
        for _ in 0..<interimResponses {
            // Stop here otherwise: only a HEADERS frame announced by `.decodeHead` may be received as a head.
            try #require(validator.receivedFrame(.headers, length: 0).kind == .decodeHead)
            try validator.decodedHead(isInformational: true, fields: [], requestMethod: .get)
        }
        // The final head is still to come, and interim responses have no body.
        #expect(validator.receivedFrame(.data, length: 10).kind == .connectionError)

        validator.expectReceivedHead()
        for _ in 0..<3 {
            #expect(validator.receivedFrame(.data, length: 10).kind == .body)
        }
        #expect(validator.receivedFrame(.headers, length: 0).kind == .decodeTrailers)
    }

    /// The caller records the head announced by `.decodeHead` before it validates the next frame, whatever its type.
    @available(anyAppleOS 27, *)
    @Test(arguments: [
        HTTP3FrameType.headers, .data, .settings, .goaway, .maxPushID, .cancelPush, .pushPromise, .unknown(type: 0x21),
    ])
    func validatingAFrameBeforeRecordingTheHeadTraps(type: HTTP3FrameType) async {
        // Exit tests can only capture `Codable` values, with an explicit type.
        await #expect(processExitsWith: .failure) { [rawType = type.rawValue as UInt64] in
            var validator = HTTP3RequestStreamValidator(connectionType: .server)
            #expect(validator.receivedFrame(.headers, length: 0).kind == .decodeHead)
            _ = validator.receivedFrame(try HTTP3FrameType(rawValue: rawType), length: 0)
        }
    }

    /// Only a head announced by `.decodeHead` may be recorded.
    @available(anyAppleOS 27, *)
    @Test func recordingAnUnannouncedHeadTraps() async {
        await #expect(processExitsWith: .failure) {
            var validator = HTTP3RequestStreamValidator(connectionType: .client)
            try validator.decodedHead(isInformational: false, fields: [], requestMethod: .get)
        }
    }

    /// Only a client receives interim responses, so a server's head is never informational.
    @available(anyAppleOS 27, *)
    @Test func recordingAnInformationalRequestHeadTraps() async {
        await #expect(processExitsWith: .failure) {
            var validator = HTTP3RequestStreamValidator(connectionType: .server)
            _ = validator.receivedFrame(.headers, length: 0)
            try validator.decodedHead(isInformational: true, fields: [], requestMethod: .get)
        }
    }

    /// Frames which aren't allowed now are rejected, unknown frames are ignored, and neither changes the state.
    @available(anyAppleOS 27, *)
    @Test(arguments: [HTTP3ConnectionType.client, .server], InboundProgress.allCases)
    func unexpectedAndUnknownFrames(connectionType: HTTP3ConnectionType, progress: InboundProgress) {
        var validator = Self.makeValidator(connectionType, inbound: progress)
        let message = connectionType == .server ? "request" : "response"
        let (expected, unexpected, nextHeaders): (String, [HTTP3FrameType], InboundFrameActionKind) =
            switch progress {
            case .awaitingHead: ("headers", [.data], .decodeHead)
            case .awaitingBodyOrTrailers: ("headers or data", [], .decodeTrailers)
            case .ended: ("no further frames after \(message) trailers", [.data, .headers], .connectionError)
            }
        // RFC 9114 § 7.2: SETTINGS, GOAWAY, MAX_PUSH_ID and CANCEL_PUSH are only allowed on the control stream.
        for type in unexpected + [.settings, .goaway, .maxPushID, .cancelPush] {
            expectH3ErrorEqual(
                error: validator.receivedFrame(type, length: 0).extractConnectionError(),
                expectedCode: .unexpectedFrame,
                expectedH3ErrorCode: .frameUnexpected,
                expectedMessage: "Expected \(expected), got \(type)"
            )
        }

        // A client must never send a PUSH_PROMISE frame. We never send MAX_PUSH_ID, so a server's push ID is always
        // one we didn't allow.
        let isServer = connectionType == .server
        expectH3ErrorEqual(
            error: validator.receivedFrame(.pushPromise, length: 0).extractConnectionError(),
            expectedCode: .unexpectedFrame,
            expectedH3ErrorCode: isServer ? .frameUnexpected : .idError,
            expectedMessage: isServer ? "Expected \(expected), got pushPromise" : "Unexpected push promise"
        )

        #expect(validator.receivedFrame(.unknown(type: 0x21), length: 10).kind == .ignore)
        #expect(validator.receivedFrame(.unknown(type: 0xdb), length: 0).kind == .ignore)
        #expect(validator.receivedFrame(.headers, length: 0).kind == nextHeaders)
    }

    // MARK: Content-length

    /// The body is counted against the head's content-length (RFC 9114 § 4.1.2). DATA beyond it is rejected without
    /// being counted, and the message may end with the trailers or the FIN only once all of it arrived.
    @available(anyAppleOS 27, *)
    @Test(arguments: [HTTP3ConnectionType.client, .server], [(9, true), (9, false), (10, true), (10, false)])
    func contentLengthBoundsTheBody(
        connectionType: HTTP3ConnectionType,
        body: (length: Int, endsWithTrailers: Bool)
    ) {
        let (bodyLength, endsWithTrailers) = body
        var validator = Self.makeValidator(connectionType)
        validator.expectReceivedHead(fields: [HTTPField(name: .contentLength, value: "10")])

        #expect(validator.receivedFrame(.data, length: 4).kind == .body)
        expectH3ErrorEqual(
            error: validator.receivedFrame(.data, length: 7).extractStreamError(),
            expectedCode: .malformedMessage,
            expectedH3ErrorCode: .messageError,
            expectedMessage: "DATA exceeds the content-length"
        )
        #expect(validator.receivedFrame(.data, length: bodyLength - 4).kind == .body)

        let shortError: HTTP3Error?
        if endsWithTrailers {
            let action = validator.receivedFrame(.headers, length: 0)
            #expect(action.kind == (bodyLength == 10 ? .decodeTrailers : .streamError))
            shortError = action.extractStreamError()
        } else {
            let action = validator.receivedEnd()
            #expect(action.isComplete == (bodyLength == 10))
            shortError = action.malformedMessageError
        }
        if bodyLength < 10 {
            expectH3ErrorEqual(
                error: shortError,
                expectedCode: .malformedMessage,
                expectedH3ErrorCode: .messageError,
                expectedMessage: "DATA is shorter than the content-length"
            )
        }
    }

    /// A head whose content-length is malformed is rejected, and isn't recorded (RFC 9114 § 4.1.2).
    @available(anyAppleOS 27, *)
    @Test(
        arguments: [HTTP3ConnectionType.client, .server],
        [
            (["ten"], "Invalid content-length value"), (["10", "11"], "Conflicting content-length values"),
        ]
    )
    func malformedContentLengthRejectsTheHead(
        connectionType: HTTP3ConnectionType,
        contentLength: (values: [String], message: String)
    ) throws {
        var validator = Self.makeValidator(connectionType)
        try #require(validator.receivedFrame(.headers, length: 0).kind == .decodeHead)
        let fields = contentLength.values.map { HTTPField(name: .contentLength, value: $0) }
        let error = #expect(throws: HTTP3Error.self) {
            try validator.decodedHead(isInformational: false, fields: fields, requestMethod: .get)
        }
        expectH3ErrorEqual(
            error: error,
            expectedCode: .malformedMessage,
            expectedH3ErrorCode: .messageError,
            expectedMessage: contentLength.message
        )
        // The head is still missing.
        #expect(!validator.receivedEnd().isComplete)
    }

    /// The request method and the response status decide whether the content-length bounds the body: a CONNECT
    /// request and a successful response to it have no bound, and a response to HEAD has no content. The request's
    /// rules apply to a server, the response's to a client.
    @available(anyAppleOS 27, *)
    @Test(arguments: [
        (HTTP3ConnectionType.server, HTTPRequest.Method.connect, nil as String?, "0", InboundFrameActionKind.body),
        (.server, .get, nil, "0", .streamError),
        (.client, .connect, "200", "0", .body),
        (.client, .head, "200", "10", .streamError),
    ])
    func requestMethodDecidesTheBound(
        connectionType: HTTP3ConnectionType,
        requestMethod: HTTPRequest.Method,
        status: String?,
        contentLength: String,
        expected: InboundFrameActionKind
    ) {
        var validator = Self.makeValidator(connectionType)
        var fields = [HTTPField(name: .contentLength, value: contentLength)]
        if let status {
            fields.insert(HTTPField(name: .status, value: status), at: 0)
        }
        validator.expectReceivedHead(fields: fields, requestMethod: requestMethod)
        #expect(validator.receivedFrame(.data, length: 5).kind == expected)
    }

    // MARK: Inbound end

    /// A request which ended before its head is a stream error. A response which ended before its final head is not.
    /// A head which was announced but not recorded hasn't been received. Either way, the FIN ends the message.
    @available(anyAppleOS 27, *)
    @Test(arguments: [
        (HTTP3ConnectionType.server, 0, false), (.client, 0, false), (.client, 1, false), (.client, 2, false),
        (.server, 0, true), (.client, 0, true), (.client, 1, true), (.client, 2, true),
    ])
    func messageEndsBeforeFinalHead(
        connectionType: HTTP3ConnectionType,
        interimResponses: Int,
        headAnnounced: Bool
    ) throws {
        var validator = Self.makeValidator(connectionType)
        for _ in 0..<interimResponses {
            try #require(validator.receivedFrame(.headers, length: 0).kind == .decodeHead)
            try validator.decodedHead(isInformational: true, fields: [], requestMethod: .get)
        }
        if headAnnounced {
            try #require(validator.receivedFrame(.headers, length: 0).kind == .decodeHead)
        }
        let error: HTTP3Error? =
            switch validator.receivedEnd() {
            case .incompleteRequest(let error) where connectionType == .server,
                .incompleteResponse(let error) where connectionType == .client:
                error
            case .complete, .incompleteRequest, .incompleteResponse, .malformedMessage: nil
            }
        let message = connectionType == .server ? "request" : "response"
        expectH3ErrorEqual(
            error: error,
            expectedCode: .peerTerminatedInboundStream,
            expectedH3ErrorCode: connectionType == .server ? .requestIncomplete : nil,
            expectedMessage: "Inbound \(message) stream closed before a complete \(message) was received"
        )

        // Not even a head may follow the FIN.
        expectH3ErrorEqual(
            error: validator.receivedFrame(.headers, length: 0).extractConnectionError(),
            expectedCode: .unexpectedFrame,
            expectedH3ErrorCode: .frameUnexpected,
            expectedMessage: "Expected no further frames after \(message) trailers, got headers"
        )
    }

    /// The FIN may follow the head or the trailers, and ends the message.
    @available(anyAppleOS 27, *)
    @Test(arguments: [HTTP3ConnectionType.client, .server], [InboundProgress.awaitingBodyOrTrailers, .ended])
    func messageEnds(connectionType: HTTP3ConnectionType, progress: InboundProgress) {
        var validator = Self.makeValidator(connectionType, inbound: progress)
        #expect(validator.receivedEnd().isComplete)
        #expect(validator.receivedFrame(.data, length: 10).kind == .connectionError)
        #expect(validator.receivedEnd().isComplete)
    }

    /// Unknown frames don't satisfy the need for a request head, so a client still can't get a response first.
    @available(anyAppleOS 27, *)
    @Test func inboundResponseBeforeRequest() {
        var validator = HTTP3RequestStreamValidator(connectionType: .client)
        #expect(validator.receivedFrame(.unknown(type: 0x21), length: 0).kind == .ignore)
        expectH3ErrorEqual(
            error: validator.receivedFrame(.headers, length: 0).extractStreamError(),
            expectedCode: .malformedMessage,
            expectedH3ErrorCode: .messageError,
            expectedMessage: "A HTTP response was sent before a request"
        )

        // Once the request head is written, the response may come.
        validator.expectWillWriteHead()
        #expect(validator.receivedFrame(.headers, length: 0).kind == .decodeHead)
    }

    // MARK: Outbound

    @available(anyAppleOS 27, *)
    @Test(arguments: [HTTP3ConnectionType.client, .server], [true, false])
    func outboundMessage(connectionType: HTTP3ConnectionType, trailers: Bool) {
        var validator = Self.makeWriter(connectionType)
        validator.expectWillWriteHead()
        #expect(throws: Never.self) {
            for _ in 0..<(trailers ? 2 : 0) {
                try validator.willWriteBody()
            }
        }
        expectMisuse("A head was already written") { () throws(HTTP3Error) in
            try validator.willWriteHead(isInformational: false)
        }
        // The rejected head left the state as it was.
        #expect(validator.outboundHasEnded == false)
        #expect(throws: Never.self) {
            if trailers { try validator.willWriteTrailers() } else { try validator.willEnd() }
        }
        #expect(validator.outboundHasEnded == true)

        // The trailers or the end ended the message.
        expectMisuse("A head was already written") { () throws(HTTP3Error) in
            try validator.willWriteHead(isInformational: false)
        }
        expectMisuse("The message already ended") { () throws(HTTP3Error) in try validator.willWriteBody() }
        expectMisuse("The message already ended") { () throws(HTTP3Error) in try validator.willWriteTrailers() }
        expectMisuse("The message already ended") { () throws(HTTP3Error) in try validator.willEnd() }
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [HTTP3ConnectionType.client, .server])
    func outboundPartsBeforeHead(connectionType: HTTP3ConnectionType) {
        var validator = Self.makeWriter(connectionType)
        expectMisuse("The head must be written before the body") { () throws(HTTP3Error) in
            try validator.willWriteBody()
        }
        expectMisuse("The head must be written before the end") { () throws(HTTP3Error) in
            try validator.willWriteTrailers()
        }
        expectMisuse("The head must be written before the end") { () throws(HTTP3Error) in try validator.willEnd() }

        // The rejected parts left the state as it was.
        validator.expectWillWriteHead()
        #expect(throws: Never.self) { try validator.willWriteBody() }
    }

    @available(anyAppleOS 27, *)
    @Test func outboundInterimResponses() {
        var validator = Self.makeWriter(.server)
        validator.expectWillWriteHead(isInformational: true)
        validator.expectWillWriteHead(isInformational: true)
        // Interim responses have no body: the final head is still to come.
        expectMisuse("The head must be written before the body") { () throws(HTTP3Error) in
            try validator.willWriteBody()
        }
        validator.expectWillWriteHead()
        #expect(throws: Never.self) { try validator.willWriteBody() }
        // No interim response may follow the final one.
        expectMisuse("A head was already written") { () throws(HTTP3Error) in
            try validator.willWriteHead(isInformational: true)
        }
    }

    @available(anyAppleOS 27, *)
    @Test func requestsAreNeverInformational() {
        var validator = Self.makeWriter(.client)
        expectMisuse("Only responses can be informational") { () throws(HTTP3Error) in
            try validator.willWriteHead(isInformational: true)
        }
        // The rejected head left the state as it was: there is still no request.
        #expect(validator.receivedFrame(.headers, length: 0).kind == .streamError)
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func outboundResponseBeforeRequest(isInformational: Bool) throws {
        var validator = HTTP3RequestStreamValidator(connectionType: .server)
        // This is a misuse of our own API, so the error isn't sent to the peer.
        expectMisuse("A HTTP response was sent before a request", code: .malformedMessage) { () throws(HTTP3Error) in
            try validator.willWriteHead(isInformational: isInformational)
        }

        // Nor while the request head is still being decoded.
        try #require(validator.receivedFrame(.headers, length: 0).kind == .decodeHead)
        expectMisuse("A HTTP response was sent before a request", code: .malformedMessage) { () throws(HTTP3Error) in
            try validator.willWriteHead(isInformational: isInformational)
        }

        // Once the request head arrived, the response may be written, even after the request ended.
        try validator.decodedHead(isInformational: false, fields: [], requestMethod: .get)
        #expect(validator.receivedEnd().isComplete)
        validator.expectWillWriteHead(isInformational: isInformational)
        if isInformational {
            validator.expectWillWriteHead()
        }
        #expect(throws: Never.self) {
            try validator.willWriteBody()
            try validator.willEnd()
        }
    }
}

/// Expects `body` to throw the error for a misuse of the outbound API, which is never sent to the peer.
@available(anyAppleOS 27, *)
private func expectMisuse(
    _ message: String,
    code: HTTP3Error.Code = .unexpectedFrame,
    sourceLocation: SourceLocation = #_sourceLocation,
    _ body: () throws(HTTP3Error) -> Void
) {
    do {
        try body()
        Issue.record("Expected an error: \(message)", sourceLocation: sourceLocation)
    } catch {
        expectH3ErrorEqual(
            error: error,
            expectedCode: code,
            expectedH3ErrorCode: nil,
            expectedMessage: message,
            sourceLocation: sourceLocation
        )
    }
}

@available(anyAppleOS 27, *)
extension HTTP3RequestStreamValidator {
    /// Receives a final head.
    fileprivate mutating func expectReceivedHead(
        fields: [HTTPField] = [],
        requestMethod: HTTPRequest.Method = .get,
        sourceLocation: SourceLocation = #_sourceLocation
    ) {
        // Only a HEADERS frame announced by `.decodeHead` may be received as a head.
        guard self.receivedFrame(.headers, length: 0).kind == .decodeHead else {
            Issue.record("HEADERS weren't announced as a head", sourceLocation: sourceLocation)
            return
        }
        do {
            try self.decodedHead(isInformational: false, fields: fields, requestMethod: requestMethod)
        } catch {
            Issue.record(error, "The head was rejected", sourceLocation: sourceLocation)
        }
    }

    /// Writes a head, which must be accepted.
    fileprivate mutating func expectWillWriteHead(
        isInformational: Bool = false,
        sourceLocation: SourceLocation = #_sourceLocation
    ) {
        do {
            try self.willWriteHead(isInformational: isInformational)
        } catch {
            Issue.record(error, "The head was rejected", sourceLocation: sourceLocation)
        }
    }
}

// This works around the issue that `HTTP3RequestStreamValidator.InboundFrameAction`
// is not Equatable. `HTTP3RequestStreamValidator.InboundFrameAction.connectionError`
// has an attached HTTP3 error, which has an underlying internal any Error. Because
// of this we can't make `HTTP3RequestStreamValidator.InboundFrameAction` `Equatable`.
enum InboundFrameActionKind: Sendable {
    case decodeHead
    case decodeTrailers
    case body
    case ignore
    case connectionError
    case streamError
}

@available(anyAppleOS 27, *)
extension HTTP3RequestStreamValidator.InboundFrameAction {
    var kind: InboundFrameActionKind {
        switch self {
        case .decodeHead: return .decodeHead
        case .decodeTrailers: return .decodeTrailers
        case .body: return .body
        case .ignore: return .ignore
        case .connectionError: return .connectionError
        case .streamError: return .streamError
        }
    }

    func extractConnectionError() -> HTTP3Error? {
        switch self {
        case .decodeHead: return nil
        case .decodeTrailers: return nil
        case .body: return nil
        case .ignore: return nil
        case .connectionError(let error):
            return error
        case .streamError: return nil
        }
    }

    func extractStreamError() -> HTTP3Error? {
        switch self {
        case .decodeHead: return nil
        case .decodeTrailers: return nil
        case .body: return nil
        case .ignore: return nil
        case .connectionError: return nil
        case .streamError(let error):
            return error
        }
    }
}

@available(anyAppleOS 27, *)
extension HTTP3RequestStreamValidator.InboundEndAction {
    var isComplete: Bool {
        if case .complete = self { true } else { false }
    }

    var malformedMessageError: HTTP3Error? {
        if case .malformedMessage(let error) = self { error } else { nil }
    }
}
