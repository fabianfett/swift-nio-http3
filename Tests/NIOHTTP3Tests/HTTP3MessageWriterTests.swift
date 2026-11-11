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
import NIOQUICHelpers
import Testing

@testable import NIOHTTP3

/// A write the writer checks.
enum MessageWrite: CaseIterable, Sendable {
    case informationalHead
    case head
    case body
    case trailers
    case end

    @available(anyAppleOS 27, *)
    func check(_ writer: HTTP3MessageWriter, validator: inout HTTP3RequestStreamValidator) throws(HTTP3Error) {
        switch self {
        case .informationalHead:
            try writer.willWriteHead(isInformational: true, validator: &validator)
        case .head:
            try writer.willWriteHead(isInformational: false, validator: &validator)
        case .body:
            try writer.willWriteBody(validator: &validator)
        case .trailers:
            try writer.willWriteTrailers(validator: &validator)
        case .end:
            try writer.willEnd(validator: &validator)
        }
    }
}

struct HTTP3MessageWriterTests {
    /// A server's validator which received the request head, so that every write may be checked.
    @available(anyAppleOS 27, *)
    static func serverValidator() -> HTTP3RequestStreamValidator {
        var validator = HTTP3RequestStreamValidator(connectionType: .server)
        let isDecodeHead = validator.receivedFrame(.headers, length: 0).isDecodeHead
        #expect(isDecodeHead)
        #expect(throws: Never.self) {
            try validator.decodedHead(isInformational: false, fields: [], requestMethod: .get)
        }
        return validator
    }

    @available(anyAppleOS 27, *)
    @Test func checksAWholeMessage() throws {
        let writer = HTTP3MessageWriter()
        var validator = Self.serverValidator()

        // The interim head leaves room for the final one.
        try writer.willWriteHead(isInformational: true, validator: &validator)
        try writer.willWriteHead(isInformational: false, validator: &validator)
        try writer.willWriteBody(validator: &validator)
        try writer.willWriteBody(validator: &validator)
        try writer.willWriteTrailers(validator: &validator)

        // The trailers ended the message.
        let error = try #require(throws: HTTP3Error.self) { try writer.willEnd(validator: &validator) }
        #expect(error.message == "The message already ended")
    }

    @available(anyAppleOS 27, *)
    @Test func orderIsCheckedByTheValidator() throws {
        let writer = HTTP3MessageWriter()

        // RFC 9114 § 4.1: a server can't respond before it has the request.
        var validator = HTTP3RequestStreamValidator(connectionType: .server)
        var error = try #require(throws: HTTP3Error.self) {
            try writer.willWriteHead(isInformational: false, validator: &validator)
        }
        #expect(error.code == .malformedMessage)

        validator = Self.serverValidator()
        try writer.willWriteHead(isInformational: false, validator: &validator)
        try writer.willEnd(validator: &validator)
        error = try #require(throws: HTTP3Error.self) { try writer.willWriteBody(validator: &validator) }
        #expect(error.code == .unexpectedFrame)
        #expect(error.message == "The message already ended")
    }

    @available(anyAppleOS 27, *)
    @Test(
        arguments: MessageWrite.allCases,
        [HTTP3ErrorCode.noError, .requestCancelled, HTTP3ErrorCode(rawValue: 0x1234_5678)]
    )
    func everyWriteFailsAfterStopSending(write: MessageWrite, code: HTTP3ErrorCode) throws {
        var writer = HTTP3MessageWriter()
        var validator = Self.serverValidator()
        if write == .body || write == .trailers || write == .end {
            try writer.willWriteHead(isInformational: false, validator: &validator)
        }

        writer.peerStoppedSending(code: QUICApplicationErrorCode(code))

        // The peer's code is reported as it is, even if it's unknown (RFC 9114 § 8).
        let error = try #require(throws: HTTP3Error.self) { try write.check(writer, validator: &validator) }
        #expect(error.code == .remoteStreamError)
        #expect(error.h3ErrorCode == code)
        // The write was refused before the validator saw it, so the validator still accepts it.
        #expect(throws: Never.self) { try write.check(HTTP3MessageWriter(), validator: &validator) }
    }
}

@available(anyAppleOS 27, *)
extension HTTP3RequestStreamValidator.InboundFrameAction {
    var isDecodeHead: Bool {
        switch self {
        case .decodeHead: true
        case .decodeTrailers: false
        case .body: false
        case .ignore: false
        case .connectionError: false
        case .streamError: false
        }
    }
}
