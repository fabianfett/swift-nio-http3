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
@_spi(PackageInternal) import QPACK

@available(anyAppleOS 27, *)
extension HTTP3MessageDecoding {
    /// Why a field section couldn't be decoded.
    @_spi(PackageInternal)
    public enum DecodeError: Error {
        /// The connection must be torn down with this error.
        case connectionError(HTTP3Error)
        /// Only the stream the field section arrived on is affected.
        case streamError(HTTP3Error)
    }

    /// Decodes the whole of `payload`, the payload of a HEADERS frame, into its fields.
    ///
    /// Only field sections which don't reference the dynamic table can be decoded: this is for endpoints which
    /// advertise a `SETTINGS_QPACK_MAX_TABLE_CAPACITY` of zero.
    ///
    /// - Throws: A ``DecodeError``, which tells whether the connection or only the stream is at fault.
    @_spi(PackageInternal)
    public static func decodeHeadersFramePayload(
        _ payload: borrowing RawSpan
    ) throws(DecodeError) -> [HTTPField] {
        do {
            // The field section runs to the end of the payload.
            return try StaticQPACKDecoder().decodeFieldSection(payload)
        } catch {
            switch error {
            case .invalidFieldSection, .invalidReference:
                // RFC 9204 § 2.2.3: if the decoder encounters a reference to a dynamic table entry which has
                // been evicted, or whose absolute index is at or above the Required Insert Count, it MUST
                // treat this as a connection error of type QPACK_DECOMPRESSION_FAILED. With no dynamic table
                // any such reference falls into that category, as does a non-zero Required Insert Count. RFC 9204
                // § 6 makes a field section which can't be read one, too.
                throw .connectionError(
                    HTTP3Error(
                        code: .qpackDecoderError,
                        message: "Could not decode QPACK headers",
                        cause: error,
                        errorCode: .qpackDecompressionFailed,
                        location: .here()
                    )
                )
            case .invalidHeaderName, .invalidHeaderValue:
                // Here we did decode fine, but a field name or value is not valid in HTTP/3 (e.g. the name isn't
                // lower case, or the value holds a CR or LF). This is a malformed message, a stream level error. Not
                // a connection error.
                throw .streamError(
                    HTTP3Error(
                        code: .qpackDecoderError,
                        message: "Could not decode QPACK headers",
                        cause: error,
                        errorCode: .messageError,
                        location: .here()
                    )
                )
            }
        }
    }
}
