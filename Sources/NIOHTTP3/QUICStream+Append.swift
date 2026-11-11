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

public import NIOQUIC

@available(anyAppleOS 27, *)
extension QUICStream where Consumer: ~Copyable {
    /// Queues what `append` appends, at most `maxLength` bytes, as one QUIC frame, and returns its length.
    ///
    /// The frames are encoded in place, in the stream's send buffer.
    @inlinable
    @discardableResult
    mutating func _append(maxLength: Int, _ append: (inout OutputRawSpan) -> Void) -> Int {
        var written = 0
        self.withWritableSpan(count: maxLength) { span in
            span.withUnsafeMutableBytes { buffer in
                var output = OutputRawSpan(buffer: buffer, initializedCount: 0)
                append(&output)
                written = output.finalize(for: buffer)
            }
            return written
        }
        return written
    }
}
