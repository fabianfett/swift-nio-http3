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
import NIOCore
import Testing

@_spi(PackageInternal) @testable import HTTP3

/// Tests that HEADERS payloads are decoded without QPACK state, and that what can't be decoded is blamed on the
/// connection or the stream as RFC 9114 and RFC 9204 require.
struct HTTP3HeadersFramePayloadDecodingTests {
    @available(anyAppleOS 27, *)
    @Test func decodesFieldsWhichOnlyReferenceTheStaticTable() throws {
        // An indexed field line of the static table (`:method: GET`), and a literal one with a literal name.
        let payload = Self.fieldSectionPayload(
            lines: [0b1100_0000 | 17, 0b0010_0011] + Array("abc".utf8) + [1] + Array("d".utf8)
        )

        let fields = try HTTP3MessageDecoding.decodeHeadersFramePayload(payload.readableBytesSpan)
        #expect(
            fields == [
                HTTPField(name: HTTPField.Name(parsed: ":method")!, value: "GET"),
                HTTPField(name: HTTPField.Name("abc")!, value: "d"),
            ]
        )
    }

    @available(anyAppleOS 27, *)
    @Test func decodingRejectsDynamicTableReferences() throws {
        // An indexed field line: 1 for indexed, 0 for the dynamic table, then the relative index 0.
        let payload = Self.fieldSectionPayload(lines: [0b1000_0000])

        #expect {
            try HTTP3MessageDecoding.decodeHeadersFramePayload(payload.readableBytesSpan)
        } throws: { error in
            guard case .connectionError(let error) = error as? HTTP3MessageDecoding.DecodeError else { return false }
            return error.h3ErrorCode == .qpackDecompressionFailed
        }
    }

    @available(anyAppleOS 27, *)
    @Test func decodingRejectsInvalidFieldNamesAsStreamError() throws {
        // A literal field line with a literal name: 001, no Huffman coding, then the name's length of 10, which
        // overflows the 3 bit prefix. The value follows, without Huffman coding.
        let payload = Self.fieldSectionPayload(
            lines: [0b0010_0111, 10 - 7] + Array("Upper-Case".utf8) + [5] + Array("value".utf8)
        )

        #expect {
            try HTTP3MessageDecoding.decodeHeadersFramePayload(payload.readableBytesSpan)
        } throws: { error in
            guard case .streamError(let error) = error as? HTTP3MessageDecoding.DecodeError else { return false }
            return error.h3ErrorCode == .messageError
        }
    }

    @available(anyAppleOS 27, *)
    @Test func decodingRejectsInvalidFieldValuesAsStreamError() throws {
        // A literal field line with a literal name: 001, no Huffman coding, then the name's length of 3. The value
        // follows, without Huffman coding, and holds a CR LF (RFC 9114 § 10.3).
        let payload = Self.fieldSectionPayload(
            lines: [0b0010_0011] + Array("abc".utf8) + [4] + Array("a\r\nb".utf8)
        )

        #expect {
            try HTTP3MessageDecoding.decodeHeadersFramePayload(payload.readableBytesSpan)
        } throws: { error in
            guard case .streamError(let error) = error as? HTTP3MessageDecoding.DecodeError else { return false }
            return error.h3ErrorCode == .messageError
        }
    }

    @available(anyAppleOS 27, *)
    @Test func decodingRejectsTruncatedFieldLines() throws {
        // An indexed field line of the static table whose index overflows the 6 bit prefix, but then ends.
        let payload = Self.fieldSectionPayload(lines: [0b1111_1111])

        #expect {
            try HTTP3MessageDecoding.decodeHeadersFramePayload(payload.readableBytesSpan)
        } throws: { error in
            guard case .connectionError(let error) = error as? HTTP3MessageDecoding.DecodeError else { return false }
            return error.h3ErrorCode == .qpackDecompressionFailed
        }
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [[], [0], [1, 0]] as [[UInt8]])
    func decodingRejectsInvalidPrefixes(prefix: [UInt8]) throws {
        // No prefix, a missing Base, and a Required Insert Count which can't be zero.
        let payload = ByteBuffer(bytes: prefix)

        #expect {
            try HTTP3MessageDecoding.decodeHeadersFramePayload(payload.readableBytesSpan)
        } throws: { error in
            guard case .connectionError(let error) = error as? HTTP3MessageDecoding.DecodeError else { return false }
            return error.h3ErrorCode == .qpackDecompressionFailed
        }
    }

    /// The payload of a HEADERS frame carrying the encoded field `lines`, behind a prefix which references no dynamic
    /// table entries.
    private static func fieldSectionPayload(lines: [UInt8]) -> ByteBuffer {
        // Required Insert Count 0, then Base 0
        ByteBuffer(bytes: [0, 0] + lines)
    }
}
