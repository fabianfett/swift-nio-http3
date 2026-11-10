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

public import HTTPTypes
import QPACK

/// Encodes the HEADERS frames of HTTP messages into an `OutputRawSpan`.
///
/// Unlike going through ``HTTP3Frame`` and ``QPACKCoder``, the field lines are written as they are encoded, by
/// `StaticQPACKEncoder`: no intermediate `[HTTPField]` or list of field lines is built. The field sections only use the
/// static table.
///
/// Work out the room a frame needs with `maxFieldSectionLength(of:)` and
/// ``HTTP3FrameEncoder/Length/headersFrame(maxPayloadLength:)``, then pass the same `maxFieldSectionLength` to
/// `appendHeadersFrame`, so the fields are only measured once.
@_spi(PackageInternal)
@available(anyAppleOS 27, *)
public enum HTTP3MessageEncoding {
    /// The largest number of bytes the field section of `request` takes.
    @_spi(PackageInternal)
    public static func maxFieldSectionLength(of request: HTTPRequest) -> Int {
        StaticQPACKEncoder().maxEncodedLength(of: request)
    }

    /// The largest number of bytes the field section of `response` takes.
    @_spi(PackageInternal)
    public static func maxFieldSectionLength(of response: HTTPResponse) -> Int {
        StaticQPACKEncoder().maxEncodedLength(of: response)
    }

    /// The largest number of bytes the field section of `trailers` takes.
    @_spi(PackageInternal)
    public static func maxFieldSectionLength(of trailers: HTTPFields) -> Int {
        StaticQPACKEncoder().maxEncodedLength(of: trailers)
    }

    /// Appends a HEADERS frame carrying `request`.
    ///
    /// - Precondition: `maxFieldSectionLength` is ``maxFieldSectionLength(of:)-(HTTPRequest)`` for `request`, and
    ///   `output` has room for ``HTTP3FrameEncoder/Length/headersFrame(maxPayloadLength:)`` of it.
    @_spi(PackageInternal)
    public static func appendHeadersFrame(
        request: HTTPRequest,
        maxFieldSectionLength: Int,
        into output: inout OutputRawSpan,
        preferHuffmanEncoding: Bool
    ) {
        HTTP3FrameEncoder.encodeHeadersFrame(maxPayloadLength: maxFieldSectionLength, into: &output) { payload in
            StaticQPACKEncoder().encode(request: request, into: &payload, preferHuffmanEncoding: preferHuffmanEncoding)
        }
    }

    /// Appends a HEADERS frame carrying `response`.
    ///
    /// - Precondition: `maxFieldSectionLength` is ``maxFieldSectionLength(of:)-(HTTPResponse)`` for `response`,
    ///   and `output` has room for ``HTTP3FrameEncoder/Length/headersFrame(maxPayloadLength:)`` of it.
    @_spi(PackageInternal)
    public static func appendHeadersFrame(
        response: HTTPResponse,
        maxFieldSectionLength: Int,
        into output: inout OutputRawSpan,
        preferHuffmanEncoding: Bool
    ) {
        HTTP3FrameEncoder.encodeHeadersFrame(maxPayloadLength: maxFieldSectionLength, into: &output) { payload in
            StaticQPACKEncoder().encode(
                response: response,
                into: &payload,
                preferHuffmanEncoding: preferHuffmanEncoding
            )
        }
    }

    /// Appends a HEADERS frame carrying `trailers`.
    ///
    /// - Precondition: `maxFieldSectionLength` is ``maxFieldSectionLength(of:)-(HTTPFields)`` for `trailers`, and
    ///   `output` has room for ``HTTP3FrameEncoder/Length/headersFrame(maxPayloadLength:)`` of it.
    @_spi(PackageInternal)
    public static func appendHeadersFrame(
        trailers: HTTPFields,
        maxFieldSectionLength: Int,
        into output: inout OutputRawSpan,
        preferHuffmanEncoding: Bool
    ) {
        HTTP3FrameEncoder.encodeHeadersFrame(maxPayloadLength: maxFieldSectionLength, into: &output) { payload in
            StaticQPACKEncoder().encode(fields: trailers, into: &payload, preferHuffmanEncoding: preferHuffmanEncoding)
        }
    }
}
