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

/// Configuration for an HTTP/3 connection whose streams are served by an ``HTTP3ServerConsumer`` or an
/// ``HTTP3ClientConsumer``.
@available(anyAppleOS 27, *)
public struct HTTP3StreamsConfiguration: Sendable {
    /// The longest HEADERS frame payload accepted from the peer. A longer one is a connection error of type
    /// H3\_EXCESSIVE\_LOAD.
    ///
    /// A HEADERS frame is only parsed once it is complete, so this bounds how many bytes of one stream are
    /// held at once.
    public var maximumHeadersFrameLength: Int

    public init() {
        self.maximumHeadersFrameLength = 256 * 1024
    }
}
