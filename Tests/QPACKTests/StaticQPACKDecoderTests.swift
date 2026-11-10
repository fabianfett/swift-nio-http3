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

@_spi(PackageInternal) @testable import QPACK

/// Tests that the static decoder reads the field sections the static encoder writes, and rejects every field section
/// which needs a dynamic table.
struct StaticQPACKDecoderTests {
    /// The prefix of a field section which references no dynamic table entries.
    @available(anyAppleOS 27, *)
    static var staticPrefix: EncodedFieldSectionPrefix {
        EncodedFieldSectionPrefix(encodedRequiredInsertCount: 0, deltaBase: 0, signBit: false)
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func decodesWhatTheStaticEncoderWrites(preferHuffmanEncoding: Bool) throws {
        let headers = StaticQPACKEncoderTests.headers
        let encoder = StaticQPACKEncoder()
        let (buffer, _) = encodeWithExactRoom(encoder.maxEncodedLength(of: headers)) {
            encoder.encode(fields: headers, into: &$0, preferHuffmanEncoding: preferHuffmanEncoding)
        }

        let fields = try StaticQPACKDecoder().decodeFieldSection(buffer.readableBytesSpan)
        #expect(fields.map(\.name) == headers.map(\.name))
        #expect(fields.map(\.value) == headers.map(\.value))
    }

    @available(anyAppleOS 27, *)
    @Test func decodesAFieldSectionWithoutLines() throws {
        let section = FieldSection(prefix: Self.staticPrefix, lines: []).bytes()
        #expect(try StaticQPACKDecoder().decodeFieldSection(section.readableBytesSpan).isEmpty)
    }

    @available(anyAppleOS 27, *)
    @Test func decodesEveryKindOfStaticLine() throws {
        let section = FieldSection(
            prefix: Self.staticPrefix,
            lines: [
                .indexed(.staticTable, index: 17),
                .literalWithNameReference(
                    requireLiteralRepresentation: true,
                    table: .staticTable,
                    index: 1,
                    value: "/index.html"
                ),
                .literal(requireLiteralRepresentation: false, name: "x-custom", value: "value"),
                .literal(requireLiteralRepresentation: true, name: "x-secret", value: "secret"),
            ]
        ).bytes(preferHuffmanEncoding: true)

        let fields = try StaticQPACKDecoder().decodeFieldSection(section.readableBytesSpan)
        #expect(fields.map(\.name.rawName) == [":method", ":path", "x-custom", "x-secret"])
        #expect(fields.map(\.value) == ["GET", "/index.html", "value", "secret"])
        // RFC 9204 § 4.5.4: a literal line's N bit keeps the field literal on the next hop.
        #expect(fields.map(\.indexingStrategy) == [.automatic, .disallow, .automatic, .disallow])
    }

    // MARK: Dynamic table

    /// RFC 9204 § 2.2.3: with no dynamic table, any reference to it is out of range.
    @available(anyAppleOS 27, *)
    @Test(
        arguments: [
            .indexed(.dynamicTable, index: 0),
            .literalWithNameReference(requireLiteralRepresentation: false, table: .dynamicTable, index: 0, value: "v"),
            .indexedWithPostBase(index: 0),
            .literalWithNameReferenceWithPostBase(requireLiteralRepresentation: false, index: 0, value: "v"),
        ] as [FieldLine]
    )
    func rejectsDynamicTableReferences(line: FieldLine) throws {
        let section = FieldSection(prefix: Self.staticPrefix, lines: [line]).bytes()
        #expect(throws: QPACKDecoderError.invalidReference) {
            try StaticQPACKDecoder().decodeFieldSection(section.readableBytesSpan)
        }
    }

    /// RFC 9204 § 4.5.1: an encoder which can't use the dynamic table can only send a Required Insert Count of zero,
    /// with a non-negative Base.
    @available(anyAppleOS 27, *)
    @Test(
        arguments: [
            EncodedFieldSectionPrefix(encodedRequiredInsertCount: 1, deltaBase: 0, signBit: false),
            EncodedFieldSectionPrefix(encodedRequiredInsertCount: 0, deltaBase: 0, signBit: true),
        ]
    )
    func rejectsPrefixesWhichNeedADynamicTable(prefix: EncodedFieldSectionPrefix) throws {
        let section = FieldSection(prefix: prefix, lines: [.indexed(.staticTable, index: 17)]).bytes()
        #expect(throws: QPACKDecoderError.invalidFieldSection) {
            try StaticQPACKDecoder().decodeFieldSection(section.readableBytesSpan)
        }
    }

    // MARK: Malformed field sections

    @available(anyAppleOS 27, *)
    @Test(
        arguments: [
            .indexed(.staticTable, index: 99),
            .literalWithNameReference(requireLiteralRepresentation: false, table: .staticTable, index: 99, value: "v"),
        ] as [FieldLine]
    )
    func rejectsStaticIndicesPastTheTable(line: FieldLine) throws {
        // The static table has 99 entries, 0 to 98.
        let section = FieldSection(prefix: Self.staticPrefix, lines: [line]).bytes()
        #expect(throws: QPACKDecoderError.invalidReference) {
            try StaticQPACKDecoder().decodeFieldSection(section.readableBytesSpan)
        }
    }

    @available(anyAppleOS 27, *)
    @Test func rejectsInvalidFieldNames() throws {
        // HTTP/3 field names must be lower case (RFC 9114 § 4.2).
        let section = FieldSection(
            prefix: Self.staticPrefix,
            lines: [.literal(requireLiteralRepresentation: false, name: "Upper-Case", value: "value")]
        ).bytes()
        #expect(throws: QPACKDecoderError.invalidHeaderName) {
            try StaticQPACKDecoder().decodeFieldSection(section.readableBytesSpan)
        }
    }

    /// RFC 9114 § 10.3: a value with a CR, LF, NUL or DEL makes the message malformed, so it is rejected rather than
    /// cleaned up, after a static table name as well as after a literal one.
    @available(anyAppleOS 27, *)
    @Test(
        arguments: [
            .literalWithNameReference(
                requireLiteralRepresentation: false,
                table: .staticTable,
                index: 1,
                value: "/\r\n"
            ),
            .literalWithNameReference(requireLiteralRepresentation: false, table: .staticTable, index: 1, value: "\0"),
            .literal(requireLiteralRepresentation: false, name: "x-b", value: "a\r\nx-c: d"),
            .literal(requireLiteralRepresentation: false, name: "x-b", value: "a\nb"),
            .literal(requireLiteralRepresentation: false, name: "x-b", value: "a\u{7F}b"),
        ] as [FieldLine]
    )
    func rejectsInvalidFieldValues(line: FieldLine) throws {
        let section = FieldSection(prefix: Self.staticPrefix, lines: [line]).bytes()
        #expect(throws: QPACKDecoderError.invalidHeaderValue) {
            try StaticQPACKDecoder().decodeFieldSection(section.readableBytesSpan)
        }
    }

    /// Leading and trailing whitespace isn't part of a field value, but it doesn't make the message malformed either:
    /// it is trimmed, and the field decodes. HTAB is permitted within the value.
    @available(anyAppleOS 27, *)
    @Test func trimsWhitespaceAroundFieldValues() throws {
        let section = FieldSection(
            prefix: Self.staticPrefix,
            lines: [
                .literal(requireLiteralRepresentation: false, name: "x-b", value: " a\tb "),
                .literalWithNameReference(
                    requireLiteralRepresentation: false,
                    table: .staticTable,
                    index: 1,
                    value: "\t/ "
                ),
            ]
        ).bytes()

        let fields = try StaticQPACKDecoder().decodeFieldSection(section.readableBytesSpan)
        #expect(fields.map(\.name.rawName) == ["x-b", ":path"])
        #expect(fields.map(\.value) == ["a\tb", "/"])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [[], [0]] as [[UInt8]])
    func rejectsTruncatedPrefixes(bytes: [UInt8]) throws {
        // No prefix at all, and a Required Insert Count without its Base.
        let section = ByteBuffer(bytes: bytes)
        #expect(throws: QPACKDecoderError.invalidFieldSection) {
            try StaticQPACKDecoder().decodeFieldSection(section.readableBytesSpan)
        }
    }

    @available(anyAppleOS 27, *)
    @Test func rejectsEveryTruncationOfTheLastLine() throws {
        let section = FieldSection(
            prefix: Self.staticPrefix,
            lines: [
                .indexed(.staticTable, index: 17),
                .literal(requireLiteralRepresentation: false, name: "x-custom", value: "a value"),
            ]
        ).bytes()
        // The prefix takes two bytes and the indexed line one, so the literal starts at the fourth.
        for length in 4..<section.readableBytes {
            let truncated = section.getSlice(at: section.readerIndex, length: length)!
            #expect(throws: QPACKDecoderError.invalidFieldSection, "Truncated to \(length) bytes") {
                try StaticQPACKDecoder().decodeFieldSection(truncated.readableBytesSpan)
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test func rejectsIndicesWhichDontFitAnInt() throws {
        // An indexed field line of the static table whose index overflows the 6 bit prefix, then continues for longer
        // than an `Int` can hold.
        let section = ByteBuffer(bytes: [0, 0, 0b1111_1111] + Array(repeating: 0xff, count: 10) + [0x01])
        #expect(throws: QPACKDecoderError.invalidFieldSection) {
            try StaticQPACKDecoder().decodeFieldSection(section.readableBytesSpan)
        }
    }
}
