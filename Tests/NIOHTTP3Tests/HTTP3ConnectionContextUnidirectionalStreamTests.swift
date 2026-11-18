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
import NIOCore
import NIOQUIC
import NIOQUICHelpers
import Testing

@testable import NIOHTTP3

struct HTTP3ConnectionContextUnidirectionalStreamTests {
    /// SETTINGS with something in every field which is encoded.
    @available(anyAppleOS 27, *)
    static var peerSettings: HTTP3Settings {
        HTTP3Settings(maximumFieldSectionSize: 16384, h3Datagram: true, enableConnectProtocol: true)
    }

    // MARK: Control stream

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func controlStreamSetsPeerSettings(isServer: Bool) throws {
        let harness = try ContextHarness(isServer: isServer)
        #expect(harness.context.peerSettings == nil)

        var control = harness.peerUnidirectionalStream()
        control.receive(ContextBytes.streamType(.control) + ContextBytes.settingsFrame(Self.peerSettings))

        #expect(control.core.kind == .inboundControl)
        #expect(control.isDrained == true)
        #expect(control.stopSendingCodes.isEmpty)
        #expect(harness.context.peerSettings == Self.peerSettings)
        #expect(harness.closeCodes() == [])
    }

    @available(anyAppleOS 27, *)
    @Test func controlStreamSplitAtEveryPosition() throws {
        let bytes = ContextBytes.streamType(.control) + ContextBytes.settingsFrame(Self.peerSettings)
        for split in 0...bytes.count {
            let harness = try ContextHarness.server()
            var control = harness.peerUnidirectionalStream()

            control.receive(Array(bytes[..<split]))
            #expect(harness.context.peerSettings == (split == bytes.count ? Self.peerSettings : nil))
            control.receive(Array(bytes[split...]))

            #expect(harness.context.peerSettings == Self.peerSettings, "split at \(split)")
            #expect(control.isDrained == true)
            #expect(harness.closeCodes() == [], "split at \(split)")
        }
    }

    @available(anyAppleOS 27, *)
    @Test func controlStreamOneByteAtATime() throws {
        let harness = try ContextHarness.server()
        var control = harness.peerUnidirectionalStream()
        let bytes = ContextBytes.streamType(.control) + ContextBytes.settingsFrame(Self.peerSettings)

        control.receive(chunks: bytes.map { [$0] })

        #expect(harness.context.peerSettings == Self.peerSettings)
        #expect(harness.closeCodes() == [])
    }

    /// The stream type, `control`, encoded in `length` bytes: a varint need not be minimal (RFC 9000 § 16).
    @available(anyAppleOS 27, *)
    @Test(arguments: [2, 4, 8])
    func streamTypeSplitAcrossReads(length: Int) throws {
        let harness = try ContextHarness.server()
        var control = harness.peerUnidirectionalStream()
        let lengthBits: UInt8 = [2: 0x40, 4: 0x80, 8: 0xC0][length]!
        let type = [lengthBits] + [UInt8](repeating: 0, count: length - 1)

        // The first byte says how long the type is: the stream asks for that many contiguous bytes.
        control.receive([type[0]])
        #expect(control.core.kind == .inboundUnidirectional)
        #expect(control.core.streamTypeNeed == UInt8(length))
        #expect(harness.context.unidirectionalReadMinimum(control.core) == length)

        // The rest arrive one by one, in separate chunks which the stream coalesces.
        control.receive(chunks: type.dropFirst().map { [$0] })
        #expect(control.core.kind == .inboundControl)
        #expect(control.core.streamTypeNeed == 1)
        #expect(harness.context.unidirectionalReadMinimum(control.core) == 1)

        control.receive(ContextBytes.settingsFrame(Self.peerSettings))
        #expect(harness.context.peerSettings == Self.peerSettings)
        #expect(harness.closeCodes() == [])
    }

    @available(anyAppleOS 27, *)
    @Test func streamTypeAndSettingsInOneChunkAfterAPartialType() throws {
        // The type is coalesced from two chunks, and the rest of the second chunk is the SETTINGS frame.
        let harness = try ContextHarness.server()
        var control = harness.peerUnidirectionalStream()

        control.receive([0x40])
        control.receive([0x00] + ContextBytes.settingsFrame(Self.peerSettings))

        #expect(control.core.kind == .inboundControl)
        #expect(control.isDrained == true)
        #expect(harness.context.peerSettings == Self.peerSettings)
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func secondControlStreamIsStreamCreationError(isServer: Bool) throws {
        // RFC 9114 § 6.2.1: only one control stream per peer is permitted.
        let harness = try ContextHarness(isServer: isServer)
        _ = harness.receiveControlStream()

        var second = harness.peerUnidirectionalStream(1)
        second.receive(ContextBytes.streamType(.control) + ContextBytes.settingsFrame(HTTP3Settings()))

        #expect(second.core.kind == .discarded)
        #expect(second.isDrained == true)
        #expect(harness.closeCodes() == [.streamCreationError])
        #expect(harness.context.connectionError?.h3ErrorCode == .streamCreationError)
    }

    /// Frames which aren't SETTINGS.
    @available(anyAppleOS 27, *)
    static var notSettingsFrames: [[UInt8]] {
        [
            ContextBytes.goawayFrame(HTTP3GoawayID(rawValue: 0)),
            ContextBytes.frame(type: 0x0D, payload: [0]),  // MAX_PUSH_ID
            ContextBytes.frame(type: 0x03, payload: [0]),  // CANCEL_PUSH
            ContextBytes.frame(type: 0x00, payload: [1, 2]),  // DATA
            ContextBytes.frame(type: 0x21, payload: [1, 2]),  // Reserved, to exercise unknown types
        ]
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: Self.notSettingsFrames)
    func firstFrameNotSettingsIsMissingSettings(frame: [UInt8]) throws {
        // RFC 9114 § 6.2.1: the first frame of the control stream MUST be SETTINGS, else H3_MISSING_SETTINGS. An
        // unknown frame doesn't satisfy that either (RFC 9114 § 9).
        let harness = try ContextHarness.server()
        var control = harness.peerUnidirectionalStream()

        control.receive(ContextBytes.streamType(.control) + frame)

        #expect(harness.context.peerSettings == nil)
        #expect(harness.closeCodes() == [.missingSettings])
    }

    /// Frames which may not follow SETTINGS on the control stream.
    @available(anyAppleOS 27, *)
    static var unexpectedControlFrames: [[UInt8]] {
        [
            ContextBytes.frame(type: 0x00, payload: [1, 2]),  // DATA
            ContextBytes.frame(type: 0x00, payload: []),  // An empty DATA frame
            ContextBytes.settingsFrame(HTTP3Settings()),  // A second SETTINGS
            ContextBytes.frame(type: 0x02, payload: [0]),  // HTTP/2's PRIORITY (RFC 9114 § 7.2.8)
        ]
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: Self.unexpectedControlFrames)
    func unexpectedFrameOnControlStreamIsFrameUnexpected(frame: [UInt8]) throws {
        // RFC 9114 § 7.2.1, § 7.2.4, § 7.2.8.
        let harness = try ContextHarness.server()
        var control = harness.receiveControlStream()

        control.receive(frame)

        #expect(harness.closeCodes() == [.frameUnexpected])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [false, true])
    func headersOnControlStreamIsFrameUnexpected(afterSettings: Bool) throws {
        // RFC 9114 § 7.2.2: HEADERS on the control stream is a connection error of type H3_FRAME_UNEXPECTED. The
        // frame decoder hands HEADERS out to be decoded before the validator sees their type. As the first frame,
        // it's H3_MISSING_SETTINGS (RFC 9114 § 6.2.1).
        let harness = try ContextHarness.server()
        var control: ContextUnidirectionalStream
        if afterSettings {
            control = harness.receiveControlStream()
        } else {
            control = harness.peerUnidirectionalStream()
            control.receive(ContextBytes.streamType(.control))
        }
        control.receive(ContextBytes.frame(type: 0x01, payload: [0, 0]))
        #expect(harness.closeCodes() == [afterSettings ? .frameUnexpected : .missingSettings])
    }

    @available(anyAppleOS 27, *)
    @Test func maxPushIDOnClientIsFrameUnexpected() throws {
        // RFC 9114 § 7.2.7: a server MUST NOT send MAX_PUSH_ID.
        let harness = try ContextHarness.client()
        var control = harness.receiveControlStream()

        control.receive(ContextBytes.frame(type: 0x0D, payload: [0]))

        #expect(harness.closeCodes() == [.frameUnexpected])
    }

    @available(anyAppleOS 27, *)
    @Test func pushFramesAndUnknownFramesOnServerAreIgnored() throws {
        let harness = try ContextHarness.server()
        var control = harness.receiveControlStream()

        control.receive(ContextBytes.frame(type: 0x0D, payload: [0]))  // MAX_PUSH_ID
        control.receive(ContextBytes.frame(type: 0x03, payload: [0]))  // CANCEL_PUSH
        control.receive(ContextBytes.frame(type: 0x21, payload: [1, 2, 3]))  // Reserved (RFC 9114 § 7.2.8)

        #expect(control.isDrained == true)
        #expect(harness.closeCodes() == [])
    }

    /// What the control stream holds when the peer finishes it.
    enum ControlStreamEnd: CaseIterable {
        case afterType
        case afterSettings
        case insideFrame
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: ControlStreamEnd.allCases)
    func controlStreamFINIsClosedCriticalStream(end: ControlStreamEnd) throws {
        // RFC 9114 § 6.2.1: the control stream MUST NOT be closed, else H3_CLOSED_CRITICAL_STREAM. RFC 9114 § 7.1: a
        // truncated frame on a cleanly closed stream is H3_FRAME_ERROR.
        let harness = try ContextHarness.server()
        var control = harness.peerUnidirectionalStream()
        let settings = ContextBytes.settingsFrame(Self.peerSettings)

        switch end {
        case .afterType:
            control.receive(ContextBytes.streamType(.control), fin: true)
            #expect(harness.closeCodes() == [.closedCriticalStream])
        case .afterSettings:
            control.receive(ContextBytes.streamType(.control) + settings, fin: true)
            #expect(harness.closeCodes() == [.closedCriticalStream])
        case .insideFrame:
            control.receive(ContextBytes.streamType(.control) + settings.dropLast(), fin: true)
            #expect(harness.closeCodes() == [.frameError])
        }
        #expect(control.isDrained == true)
    }

    @available(anyAppleOS 27, *)
    @Test func controlStreamFINInALaterReadIsClosedCriticalStream() throws {
        let harness = try ContextHarness.server()
        var control = harness.receiveControlStream()

        control.receive([], fin: true)

        #expect(harness.closeCodes() == [.closedCriticalStream])
    }

    @available(anyAppleOS 27, *)
    @Test func controlStreamResetIsClosedCriticalStream() throws {
        let harness = try ContextHarness.client()
        var control = harness.receiveControlStream()

        control.reset()

        #expect(harness.closeCodes() == [.closedCriticalStream])
        #expect(harness.context.connectionError?.h3ErrorCode == .closedCriticalStream)
    }

    @available(anyAppleOS 27, *)
    @Test func clientLearnsExtendedConnectFromServerSettings() throws {
        // RFC 9220 § 3: only the server's SETTINGS_ENABLE_CONNECT_PROTOCOL counts.
        let client = try ContextHarness.client(settings: HTTP3Settings(enableConnectProtocol: true))
        #expect(!client.context.extendedConnectSupported)
        _ = client.receiveControlStream(settings: HTTP3Settings(enableConnectProtocol: true))
        #expect(client.context.extendedConnectSupported)

        let server = try ContextHarness.server(settings: HTTP3Settings(enableConnectProtocol: true))
        #expect(server.context.extendedConnectSupported)
        _ = server.receiveControlStream(settings: HTTP3Settings(enableConnectProtocol: false))
        #expect(server.context.extendedConnectSupported)
    }

    // MARK: GOAWAY

    @available(anyAppleOS 27, *)
    @Test func goawayOnClientCancelsRequestsAtOrAboveItsID() throws {
        // RFC 9114 § 5.2: requests with an ID at or above the GOAWAY's weren't processed and may be retried.
        let harness = try ContextHarness.client()
        for index: UInt64 in 0..<4 {
            harness.context.outboundRequestStreamOpened(id: .contextStream(.clientInitiatedBidirectional, index))
        }
        var control = harness.receiveControlStream()

        control.receive(ContextBytes.goawayFrame(HTTP3GoawayID(rawValue: 8)))

        let cancellations = harness.context.pendingCancellations.sorted { $0.0 < $1.0 }
        #expect(cancellations.map(\.0) == [8, 12])
        for (_, error) in cancellations {
            #expect(error.code == .rejected)
            #expect(error.h3ErrorCode == .requestCancelled)
        }
        #expect(harness.closeCodes() == [])
        #expect(throws: HTTP3Error.self) { try harness.context.outboundRequestStreamRequested() }
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [0, 4, HTTP3GoawayID.maxServerValue.rawValue])
    func goawayOnClientWithNothingInFlightClosesGracefully(id: UInt64) throws {
        let harness = try ContextHarness.client()
        var control = harness.receiveControlStream()

        control.receive(ContextBytes.goawayFrame(HTTP3GoawayID(rawValue: id)))

        #expect(harness.context.pendingCancellations.isEmpty)
        #expect(harness.closeCodes() == [.noError])
        #expect(harness.context.isClosing)
        #expect(harness.context.connectionError == nil)
    }

    @available(anyAppleOS 27, *)
    @Test func goawayOnClientBelowEveryRequestWaitsForThem() throws {
        let harness = try ContextHarness.client()
        harness.context.outboundRequestStreamOpened(id: 0)
        var control = harness.receiveControlStream()

        control.receive(ContextBytes.goawayFrame(HTTP3GoawayID(rawValue: 4)))

        #expect(harness.context.pendingCancellations.isEmpty)
        #expect(harness.closeCodes() == [])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [1, 2, 3, 5])
    func goawayOnClientWithoutAClientBidirectionalStreamIDIsIDError(id: UInt64) throws {
        // RFC 9114 § 5.2: a server's GOAWAY carries a client-initiated bidirectional stream ID, else H3_ID_ERROR.
        let harness = try ContextHarness.client()
        var control = harness.receiveControlStream()

        control.receive(ContextBytes.goawayFrame(HTTP3GoawayID(rawValue: id)))

        #expect(harness.closeCodes() == [.idError])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func goawayWithALargerIDThanBeforeIsIDError(isServer: Bool) throws {
        // RFC 9114 § 5.2: the GOAWAY ID MUST NOT increase.
        let harness = try ContextHarness(isServer: isServer)
        if !isServer {
            // So that the first GOAWAY doesn't close the connection.
            harness.context.outboundRequestStreamOpened(id: 0)
        }
        var control = harness.receiveControlStream()

        control.receive(ContextBytes.goawayFrame(HTTP3GoawayID(rawValue: 8)))
        control.receive(ContextBytes.goawayFrame(HTTP3GoawayID(rawValue: 4)))
        #expect(harness.closeCodes() == [])

        control.receive(ContextBytes.goawayFrame(HTTP3GoawayID(rawValue: 12)))
        #expect(harness.closeCodes() == [.idError])
    }

    @available(anyAppleOS 27, *)
    @Test func goawayOnServerKeepsTheConnection() throws {
        // A client's GOAWAY carries a push ID, and there are no pushes.
        let harness = try ContextHarness.server()
        #expect(harness.context.inboundRequestStreamReceived(id: 0) == nil)
        var control = harness.receiveControlStream()

        control.receive(ContextBytes.goawayFrame(HTTP3GoawayID(rawValue: 0)))

        #expect(harness.context.pendingCancellations.isEmpty)
        #expect(harness.closeCodes() == [])
        #expect(harness.context.inboundRequestStreamReceived(id: 4) == nil)
    }

    // MARK: QPACK streams

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func qpackEncoderStreamAcceptsSetDynamicTableCapacityZero(isServer: Bool) throws {
        // RFC 9204 § 4.3.1: setting the capacity to zero doesn't use the dynamic table.
        let harness = try ContextHarness(isServer: isServer)
        var encoder = harness.peerUnidirectionalStream()

        encoder.receive(ContextBytes.streamType(.qpackEncoder) + [0x20])
        encoder.receive([0x20, 0x20])

        #expect(encoder.core.kind == .inboundQPACKEncoder)
        #expect(encoder.isDrained == true)
        #expect(harness.closeCodes() == [])
    }

    /// Encoder instructions which need the dynamic table, or which can't be decoded.
    static let rejectedEncoderInstructions: [[UInt8]] = [
        [0x21],  // Set Dynamic Table Capacity: 1
        [0x3F, 0x01],  // Set Dynamic Table Capacity: 32
        [0xC1, 0x01, 0x61],  // Insert with a static name reference
        [0x80, 0x01, 0x61],  // Insert with a dynamic name reference
        [0x41, 0x61, 0x01, 0x62],  // Insert with a literal name
        [0x00],  // Duplicate
        [0x3F] + [UInt8](repeating: 0xFF, count: 10) + [0x01],  // A capacity which overflows
    ]

    @available(anyAppleOS 27, *)
    @Test(arguments: Self.rejectedEncoderInstructions)
    func qpackEncoderStreamRejectsOtherInstructions(instruction: [UInt8]) throws {
        // RFC 9204 § 4.2: the dynamic table isn't supported (its capacity is zero), so these are
        // QPACK_ENCODER_STREAM_ERROR.
        let harness = try ContextHarness.server()
        var encoder = harness.peerUnidirectionalStream()

        encoder.receive(ContextBytes.streamType(.qpackEncoder) + [0x20] + instruction)

        #expect(harness.closeCodes() == [.qpackEncoderStreamError])
        #expect(harness.context.connectionError?.code == .qpackEncoderStreamError)
    }

    @available(anyAppleOS 27, *)
    @Test func qpackEncoderInstructionSplitAtEveryPosition() throws {
        // Set Dynamic Table Capacity: 32, which is only rejected once it's complete.
        let bytes = ContextBytes.streamType(.qpackEncoder) + [0x20, 0x3F, 0x01]
        for split in 0..<bytes.count {
            let harness = try ContextHarness.server()
            var encoder = harness.peerUnidirectionalStream()

            encoder.receive(Array(bytes[..<split]))
            #expect(harness.closeCodes() == [], "split at \(split)")
            encoder.receive(Array(bytes[split...]))
            #expect(harness.closeCodes() == [.qpackEncoderStreamError], "split at \(split)")
        }
    }

    /// One of each decoder instruction, and one which can't be decoded.
    static let decoderInstructions: [[UInt8]] = [
        [0x80],  // Section Acknowledgment
        [0x40],  // Stream Cancellation
        [0x01],  // Insert Count Increment
        [0x00],  // Insert Count Increment of zero, which is invalid anyway
        [0xFF] + [UInt8](repeating: 0xFF, count: 10) + [0x01],  // A stream ID which overflows
    ]

    @available(anyAppleOS 27, *)
    @Test(arguments: Self.decoderInstructions)
    func qpackDecoderStreamRejectsAnyInstruction(instruction: [UInt8]) throws {
        // RFC 9204 § 4.4: every decoder instruction refers to the dynamic table, which this endpoint never uses.
        let harness = try ContextHarness.client()
        var decoder = harness.peerUnidirectionalStream()

        decoder.receive(ContextBytes.streamType(.qpackDecoder))
        #expect(decoder.core.kind == .inboundQPACKDecoder)
        #expect(harness.closeCodes() == [])

        decoder.receive(instruction)
        #expect(harness.closeCodes() == [.qpackDecoderStreamError])
        #expect(harness.context.connectionError?.code == .qpackDecoderStreamError)
    }

    @available(anyAppleOS 27, *)
    @Test func qpackDecoderInstructionIsOnlyRejectedOnceComplete() throws {
        let harness = try ContextHarness.server()
        var decoder = harness.peerUnidirectionalStream()

        decoder.receive(ContextBytes.streamType(.qpackDecoder) + [0xFF])
        #expect(harness.closeCodes() == [])

        decoder.receive([0x01])
        #expect(harness.closeCodes() == [.qpackDecoderStreamError])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [HTTP3StreamType.Unidirectional.qpackEncoder, .qpackDecoder])
    func qpackStreamFINIsClosedCriticalStream(type: HTTP3StreamType.Unidirectional) throws {
        // RFC 9204 § 4.2: closing either QPACK stream is H3_CLOSED_CRITICAL_STREAM.
        let harness = try ContextHarness.server()
        var stream = harness.peerUnidirectionalStream()

        stream.receive(ContextBytes.streamType(type))
        #expect(harness.closeCodes() == [])
        stream.receive([], fin: true)

        #expect(harness.closeCodes() == [.closedCriticalStream])
    }

    @available(anyAppleOS 27, *)
    @Test func qpackEncoderStreamFINWithItsTypeIsClosedCriticalStream() throws {
        let harness = try ContextHarness.server()
        var stream = harness.peerUnidirectionalStream()

        stream.receive(ContextBytes.streamType(.qpackEncoder) + [0x20], fin: true)

        #expect(harness.closeCodes() == [.closedCriticalStream])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [HTTP3StreamType.Unidirectional.qpackEncoder, .qpackDecoder])
    func qpackStreamResetIsClosedCriticalStream(type: HTTP3StreamType.Unidirectional) throws {
        let harness = try ContextHarness.client()
        var stream = harness.peerUnidirectionalStream()
        stream.receive(ContextBytes.streamType(type))

        stream.reset()

        #expect(harness.closeCodes() == [.closedCriticalStream])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [HTTP3StreamType.Unidirectional.qpackEncoder, .qpackDecoder])
    func duplicateQPACKStreamIsStreamCreationError(type: HTTP3StreamType.Unidirectional) throws {
        // RFC 9204 § 4.2: a second encoder or decoder stream is H3_STREAM_CREATION_ERROR.
        let harness = try ContextHarness.server()
        var first = harness.peerUnidirectionalStream(0)
        first.receive(ContextBytes.streamType(type))
        #expect(harness.closeCodes() == [])

        var second = harness.peerUnidirectionalStream(1)
        second.receive(ContextBytes.streamType(type))

        #expect(second.core.kind == .discarded)
        #expect(harness.closeCodes() == [.streamCreationError])
    }

    @available(anyAppleOS 27, *)
    @Test func oneStreamOfEachTypeIsAccepted() throws {
        let harness = try ContextHarness.server()
        _ = harness.receiveControlStream(index: 0)
        var encoder = harness.peerUnidirectionalStream(1)
        encoder.receive(ContextBytes.streamType(.qpackEncoder))
        var decoder = harness.peerUnidirectionalStream(2)
        decoder.receive(ContextBytes.streamType(.qpackDecoder))

        #expect(encoder.core.kind == .inboundQPACKEncoder)
        #expect(decoder.core.kind == .inboundQPACKDecoder)
        #expect(harness.closeCodes() == [])
    }

    // MARK: Other stream types

    @available(anyAppleOS 27, *)
    @Test func pushStreamOnClientIsIDError() throws {
        // RFC 9114 § 4.6: a push stream when no MAX_PUSH_ID was sent is H3_ID_ERROR.
        let harness = try ContextHarness.client()
        var push = harness.peerUnidirectionalStream()

        push.receive(ContextBytes.streamType(.push) + [0x00, 0x01, 0x02])

        #expect(push.core.kind == .discarded)
        #expect(push.stopSendingCodes.isEmpty)
        #expect(push.isDrained == true)
        #expect(harness.closeCodes() == [.idError])
    }

    @available(anyAppleOS 27, *)
    @Test func pushStreamOnServerIsStreamCreationError() throws {
        // RFC 9114 § 6.2.2: only servers push. A client-initiated push stream is H3_STREAM_CREATION_ERROR.
        let harness = try ContextHarness.server()
        var push = harness.peerUnidirectionalStream()

        push.receive(ContextBytes.streamType(.push) + [0x00])

        #expect(push.core.kind == .discarded)
        #expect(push.stopSendingCodes.isEmpty)
        #expect(harness.closeCodes() == [.streamCreationError])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [0x04, 0x21, 0x1F * 0x1000 + 0x21, (1 << 62) - 1] as [UInt64])
    func unknownStreamTypeIsStoppedAndDiscarded(type: UInt64) throws {
        // RFC 9114 § 6.2: unknown stream types are aborted, with H3_STREAM_CREATION_ERROR, or discarded.
        let harness = try ContextHarness.server()
        var stream = harness.peerUnidirectionalStream()

        stream.receive(ContextBytes.varint(type) + [1, 2, 3])

        #expect(stream.core.kind == .discarded)
        #expect(stream.stopSendingCodes == [QUICApplicationErrorCode(.streamCreationError)])
        #expect(stream.isDrained == true)

        // Whatever still arrives is discarded.
        stream.receive([4, 5, 6], fin: true)
        #expect(stream.stopSendingCodes.count == 1)
        #expect(stream.isDrained == true)

        stream.reset()
        #expect(harness.closeCodes() == [])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [2, 4, 8])
    func streamEndingInsideItsTypeIsDiscarded(length: Int) throws {
        let lengthBits: UInt8 = [2: 0x40, 4: 0x80, 8: 0xC0][length]!
        for received in 1..<length {
            let harness = try ContextHarness.server()
            var stream = harness.peerUnidirectionalStream()
            let partialType = [lengthBits] + [UInt8](repeating: 0, count: received - 1)

            stream.receive(partialType, fin: true)

            #expect(stream.core.kind == .discarded)
            #expect(stream.stopSendingCodes.isEmpty)
            #expect(stream.isDrained == true)
            #expect(harness.closeCodes() == [])
        }
    }

    @available(anyAppleOS 27, *)
    @Test func streamEndingBeforeItsTypeIsIgnored() throws {
        let harness = try ContextHarness.server()
        var stream = harness.peerUnidirectionalStream()

        stream.receive([], fin: true)
        stream.reset()

        #expect(stream.core.kind == .inboundUnidirectional)
        #expect(stream.stopSendingCodes.isEmpty)
        #expect(harness.closeCodes() == [])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [
        HTTP3StreamType.Unidirectional.control, .qpackEncoder, .qpackDecoder, .push, .unknown(raw: 0x21),
    ])
    func streamsAfterTheConnectionClosedAreStopped(type: HTTP3StreamType.Unidirectional) throws {
        // Once the connection is closing, new streams are refused rather than being connection errors.
        let harness = try ContextHarness.client()
        harness.context.closeConnection(
            HTTP3Error(code: .none, message: "", cause: nil, errorCode: .internalError, location: .here())
        )
        #expect(harness.closeCodes() == [.internalError])

        var stream = harness.peerUnidirectionalStream()
        stream.receive(ContextBytes.streamType(type) + [0, 1, 2])

        #expect(stream.core.kind == .discarded)
        #expect(stream.stopSendingCodes == [QUICApplicationErrorCode(.streamCreationError)])
        #expect(stream.isDrained == true)
        #expect(harness.closeCodes() == [.internalError])
    }

    // MARK: Stream core

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func unidirectionalCoreStartsWithoutItsType(isServer: Bool) throws {
        let harness = try ContextHarness(isServer: isServer)
        for kind in [HTTP3StreamCore.Kind.outboundControl, .inboundUnidirectional] {
            let core = HTTP3StreamCore(kind: kind, context: harness.context)
            #expect(core.kind == kind)
            #expect(core.streamTypeNeed == 1)
            #expect(core.pendingStopSending == nil)
            #expect(harness.context.unidirectionalReadMinimum(core) == 1)
        }
    }

    // MARK: Outbound control stream

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func outboundControlStreamFailedIsClosedCriticalStream(isServer: Bool) throws {
        // RFC 9114 § 6.2.1: the control stream MUST NOT be closed.
        let harness = try ContextHarness(isServer: isServer)

        harness.context.outboundControlStreamFailed()
        harness.context.outboundControlStreamFailed()

        #expect(harness.closeCodes() == [.closedCriticalStream])
        #expect(harness.context.connectionError?.code == .criticalStreamClosed)
    }

    @available(anyAppleOS 27, *)
    @Test func outboundControlStreamFailedWhileClosingSendsNothing() throws {
        let harness = try ContextHarness.server()
        harness.context.peerClosedConnection(QUICConnectionError(reason: "", isApplication: true, code: 0x100))

        harness.context.outboundControlStreamFailed()

        #expect(harness.closeCodes() == [])
        #expect(harness.context.connectionError?.code == .remoteConnectionError)
    }

    // MARK: Control stream

    @available(anyAppleOS 27, *)
    static var localSettings: [HTTP3Settings] {
        [
            HTTP3Settings(),
            HTTP3Settings(h3Datagram: false),
            HTTP3Settings(maximumFieldSectionSize: 1_073_741_824, enableConnectProtocol: true),
        ]
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: Self.localSettings)
    func controlStreamPreamble(settings: HTTP3Settings) throws {
        let harness = try ContextHarness.server(settings: settings)
        let context = harness.context

        let bytes = contextEncodeWithExactRoom(context.controlStreamPreambleLength) {
            context.appendControlStreamPreamble(into: &$0)
        }
        #expect(bytes.count == context.controlStreamPreambleLength)

        // RFC 9114 § 6.2.1: the stream type, then SETTINGS.
        var buffer = ByteBuffer(bytes: bytes)
        #expect(
            buffer.readEncodedInteger(as: UInt64.self, strategy: .quic)
                == HTTP3StreamType.Unidirectional.control.rawValue
        )
        #expect(
            try contextDecodeFrames(Array(buffer.readableBytesView)) == [
                .other(.known(.settings(.init(settings: settings))))
            ]
        )

        // And a peer reads it as such.
        let peer = try ContextHarness.client()
        var stream = peer.peerUnidirectionalStream()
        stream.receive(bytes)
        #expect(peer.context.peerSettings == settings)
        #expect(peer.closeCodes() == [])
    }
}
