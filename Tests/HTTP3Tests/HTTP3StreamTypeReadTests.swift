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

import Testing

@_spi(PackageInternal) @testable import HTTP3

struct HTTP3StreamTypeReadTests {
    /// The four types of RFC 9114 and RFC 9204, and two reserved ones, the second needing four bytes.
    static let rawTypes: [UInt64] = [0x00, 0x01, 0x02, 0x03, 0x21, 0x1f * 1_000 + 0x21]

    @available(anyAppleOS 27, *)
    @Test(arguments: Self.rawTypes)
    func readsTheTypeAStreamStartsWith(rawType: UInt64) {
        let type = HTTP3StreamType.Unidirectional(rawValue: rawType)
        var bytes = Self.encode(type)
        let length = bytes.count
        // The rest of the stream follows the type, and isn't read.
        bytes += [0x04, 0x00]

        guard case .type(let read, let readLength) = HTTP3StreamType.Unidirectional.read(bytes.span.bytes) else {
            Issue.record("The type wasn't read")
            return
        }
        #expect(read == type)
        #expect(readLength == length)
    }

    @available(anyAppleOS 27, *)
    @Test func noBytesNeedOne() {
        let bytes: [UInt8] = []
        guard case .incomplete(let needed) = HTTP3StreamType.Unidirectional.read(bytes.span.bytes) else {
            Issue.record("A type was read out of no bytes")
            return
        }
        #expect(needed == 1)
    }

    @available(anyAppleOS 27, *)
    @Test func aTruncatedTypeNeedsAllItsBytes() {
        let encoded = Self.encode(.unknown(raw: 0x1f * 1_000 + 0x21))
        #expect(encoded.count == 4)

        for count in 1..<encoded.count {
            let bytes = Array(encoded.prefix(count))
            guard case .incomplete(let needed) = HTTP3StreamType.Unidirectional.read(bytes.span.bytes) else {
                Issue.record("A type was read out of \(count) of its \(encoded.count) bytes")
                continue
            }
            #expect(needed == encoded.count)
        }
    }

    @available(anyAppleOS 27, *)
    private static func encode(_ type: HTTP3StreamType.Unidirectional) -> [UInt8] {
        encodeWithExactRoom(HTTP3FrameEncoder.Length.streamType(type)) {
            HTTP3FrameEncoder.encodeStreamType(type, into: &$0)
        }
    }
}
