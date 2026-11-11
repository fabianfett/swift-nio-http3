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
import NIOQUICHelpers
import Testing

@testable import NIOHTTP3

struct HTTP3ConnectionContextGoawayTests {
    // MARK: Server

    @available(anyAppleOS 27, *)
    @Test(arguments: 0...2)
    func serversFirstGoawayLetsEveryRequestIn(openRequests: Int) throws {
        // RFC 9114 § 5.2: a server first sends the largest ID, so that requests in flight still arrive.
        let harness = try ContextHarness.server()
        for index in 0..<UInt64(openRequests) {
            #expect(
                harness.context.inboundRequestStreamReceived(id: .contextStream(.clientInitiatedBidirectional, index))
                    == nil
            )
        }

        let action = try #require(harness.context.sendGoaway(final: false))

        #expect(action.goawayID == .maxServerValue)
        #expect(action.cancel.isEmpty)
        #expect(!action.closeNow)
        // The control stream is only created once the connection is active.
        #expect(action.controlStream == nil)
        harness.context.finishGoaway(closeNow: action.closeNow)
        #expect(harness.closeCodes() == [])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: 0...3)
    func serversFinalGoawayCarriesTheNextRequestID(receivedRequests: UInt64) throws {
        // RFC 9114 § 5.2: the final GOAWAY carries the lowest request ID which won't be processed.
        let harness = try ContextHarness.server()
        for index in 0..<receivedRequests {
            #expect(
                harness.context.inboundRequestStreamReceived(id: .contextStream(.clientInitiatedBidirectional, index))
                    == nil
            )
        }
        #expect(harness.context.sendGoaway(final: false) != nil)

        let action = try #require(harness.context.sendGoaway(final: true))

        #expect(action.goawayID == HTTP3GoawayID(rawValue: receivedRequests * 4))
        #expect(action.cancel.isEmpty)
        #expect(action.closeNow == (receivedRequests == 0))
    }

    @available(anyAppleOS 27, *)
    @Test func serversFinalGoawayWithoutTheFirst() throws {
        let harness = try ContextHarness.server()
        #expect(harness.context.inboundRequestStreamReceived(id: 0) == nil)
        harness.context.requestStreamClosed(id: 0)

        let action = try #require(harness.context.sendGoaway(final: true))

        #expect(action.goawayID == HTTP3GoawayID(rawValue: 4))
        #expect(action.closeNow)
    }

    @available(anyAppleOS 27, *)
    @Test func finishGoawayClosesWithNoErrorIfTold() throws {
        let harness = try ContextHarness.server()
        #expect(harness.context.sendGoaway(final: false) != nil)
        let action = try #require(harness.context.sendGoaway(final: true))
        #expect(action.closeNow)

        harness.context.finishGoaway(closeNow: false)
        #expect(harness.closeCodes() == [])

        harness.context.finishGoaway(closeNow: true)
        #expect(harness.closeCodes() == [.noError])
        #expect(harness.context.isClosing)
        #expect(harness.context.connectionError == nil)
    }

    @available(anyAppleOS 27, *)
    @Test func lastRequestClosingAfterTheFinalGoawayClosesTheConnection() throws {
        let harness = try ContextHarness.server()
        #expect(harness.context.inboundRequestStreamReceived(id: 0) == nil)
        #expect(harness.context.inboundRequestStreamReceived(id: 4) == nil)
        #expect(harness.context.sendGoaway(final: false) != nil)
        let action = try #require(harness.context.sendGoaway(final: true))
        harness.context.finishGoaway(closeNow: action.closeNow)

        harness.context.requestStreamClosed(id: 4)
        #expect(harness.closeCodes() == [])

        harness.context.requestStreamClosed(id: 0)
        #expect(harness.closeCodes() == [.noError])
        #expect(harness.context.connectionError == nil)
    }

    @available(anyAppleOS 27, *)
    @Test func lastRequestClosingAfterOnlyTheFirstGoawayKeepsTheConnection() throws {
        // Requests may still arrive until the final GOAWAY.
        let harness = try ContextHarness.server()
        #expect(harness.context.inboundRequestStreamReceived(id: 0) == nil)
        #expect(harness.context.sendGoaway(final: false) != nil)

        harness.context.requestStreamClosed(id: 0)

        #expect(harness.closeCodes() == [])
        #expect(harness.context.inboundRequestStreamReceived(id: 4) == nil)
    }

    @available(anyAppleOS 27, *)
    @Test func lastRequestClosingAfterARejectedRequestClosesTheConnection() throws {
        // A request which was in flight when the final GOAWAY was sent is rejected. It is never processed, so it
        // mustn't keep the connection open once it closed.
        let harness = try ContextHarness.server()
        #expect(harness.context.inboundRequestStreamReceived(id: 0) == nil)
        let action = try #require(harness.context.sendGoaway(final: true))
        #expect(action.goawayID == HTTP3GoawayID(rawValue: 4))
        #expect(harness.context.inboundRequestStreamReceived(id: 4) == QUICApplicationErrorCode(.requestRejected))

        // The rejected stream is reported closed like any other.
        harness.context.requestStreamClosed(id: 0)
        #expect(harness.closeCodes() == [])
        harness.context.requestStreamClosed(id: 4)
        #expect(harness.closeCodes() == [.noError])
    }

    // MARK: Client

    @available(anyAppleOS 27, *)
    @Test(arguments: 0...2)
    func clientsGoawayCarriesZero(openRequests: Int) throws {
        // RFC 9114 § 5.2: a client's GOAWAY carries a push ID. A client which sent no MAX_PUSH_ID allows no pushes.
        let harness = try ContextHarness.client()
        for index in 0..<UInt64(openRequests) {
            harness.context.outboundRequestStreamOpened(id: .contextStream(.clientInitiatedBidirectional, index))
        }

        let action = try #require(harness.context.sendGoaway(final: false))

        #expect(action.goawayID == HTTP3GoawayID(rawValue: 0))
        #expect(action.cancel.isEmpty)
        #expect(!action.closeNow)
        harness.context.finishGoaway(closeNow: action.closeNow)
        #expect(harness.closeCodes() == [])

        // A client sends a single GOAWAY, and may still open requests.
        #expect(harness.context.sendGoaway(final: true) == nil)
        try harness.context.outboundRequestStreamRequested()
    }

    @available(anyAppleOS 27, *)
    @Test func clientsLastRequestClosingAfterItsGoawayKeepsTheConnection() throws {
        let harness = try ContextHarness.client()
        harness.context.outboundRequestStreamOpened(id: 0)
        #expect(harness.context.sendGoaway(final: false) != nil)

        harness.context.requestStreamClosed(id: 0)

        #expect(harness.closeCodes() == [])
    }

    @available(anyAppleOS 27, *)
    @Test func clientsLastRequestClosingAfterTheServersGoawayClosesTheConnection() throws {
        let harness = try ContextHarness.client()
        harness.context.outboundRequestStreamOpened(id: 0)
        harness.context.outboundRequestStreamOpened(id: 4)
        var control = harness.receiveControlStream()
        control.receive(ContextBytes.goawayFrame(HTTP3GoawayID(rawValue: 8)))
        #expect(harness.closeCodes() == [])

        harness.context.requestStreamClosed(id: 0)
        #expect(harness.closeCodes() == [])

        harness.context.requestStreamClosed(id: 4)
        #expect(harness.closeCodes() == [.noError])
        #expect(harness.context.connectionError == nil)
    }

    @available(anyAppleOS 27, *)
    @Test func clientsGoawayAfterTheServers() throws {
        // A peer's GOAWAY doesn't stop this endpoint from sending its own.
        let harness = try ContextHarness.client()
        harness.context.outboundRequestStreamOpened(id: 0)
        var control = harness.receiveControlStream()
        control.receive(ContextBytes.goawayFrame(HTTP3GoawayID(rawValue: 4)))

        let action = try #require(harness.context.sendGoaway(final: false))

        #expect(action.goawayID == HTTP3GoawayID(rawValue: 0))
        harness.context.requestStreamClosed(id: 0)
        #expect(harness.closeCodes() == [.noError])
    }

    // MARK: Repeated and late GOAWAYs

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func secondFirstGoawayIsNotSent(isServer: Bool) throws {
        let harness = try ContextHarness(isServer: isServer)
        #expect(harness.context.sendGoaway(final: false) != nil)

        #expect(harness.context.sendGoaway(final: false) == nil)
        #expect(harness.closeCodes() == [])
    }

    @available(anyAppleOS 27, *)
    @Test func repeatedFinalGoawayCarriesTheSameID() throws {
        let harness = try ContextHarness.server()
        #expect(harness.context.inboundRequestStreamReceived(id: 0) == nil)
        #expect(harness.context.sendGoaway(final: true)?.goawayID == HTTP3GoawayID(rawValue: 4))

        #expect(harness.context.sendGoaway(final: true)?.goawayID == HTTP3GoawayID(rawValue: 4))
    }

    @available(anyAppleOS 27, *)
    @Test func finalGoawayAfterARejectedRequestIsNotSent() throws {
        // RFC 9114 § 5.2: the ID mustn't increase. The rejected request moved the next expected ID past it.
        let harness = try ContextHarness.server()
        #expect(harness.context.sendGoaway(final: true)?.goawayID == HTTP3GoawayID(rawValue: 0))
        #expect(harness.context.inboundRequestStreamReceived(id: 0) == QUICApplicationErrorCode(.requestRejected))

        #expect(harness.context.sendGoaway(final: true) == nil)
        #expect(harness.closeCodes() == [])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [true, false])
    func noGoawayOnceClosing(isServer: Bool) throws {
        let harness = try ContextHarness(isServer: isServer)
        harness.context.closeConnection(
            HTTP3Error(code: .none, message: "", cause: nil, errorCode: .internalError, location: .here())
        )

        #expect(harness.context.sendGoaway(final: false) == nil)
        #expect(harness.context.sendGoaway(final: true) == nil)
        #expect(harness.closeCodes() == [.internalError])
    }

    @available(anyAppleOS 27, *)
    @Test func rejectedByGoawayError() {
        // RFC 9114 § 4.1.1: a request which wasn't processed is rejected with H3_REQUEST_REJECTED.
        let error = HTTP3ConnectionContext.rejectedByGoawayError
        #expect(error.code == .rejected)
        #expect(error.h3ErrorCode == .requestRejected)
    }

    // MARK: Request streams

    @available(anyAppleOS 27, *)
    @Test func serverRejectsRequestStreamsAtOrAboveItsFinalGoaway() throws {
        // RFC 9114 § 5.2: requests at or above the GOAWAY's ID aren't processed, and are rejected with
        // H3_REQUEST_REJECTED (RFC 9114 § 4.1.1).
        let harness = try ContextHarness.server()
        #expect(harness.context.inboundRequestStreamReceived(id: 0) == nil)
        #expect(harness.context.inboundRequestStreamReceived(id: 4) == nil)

        // The first GOAWAY still lets every request in.
        #expect(harness.context.sendGoaway(final: false) != nil)
        #expect(harness.context.inboundRequestStreamReceived(id: 8) == nil)

        #expect(harness.context.sendGoaway(final: true)?.goawayID == HTTP3GoawayID(rawValue: 12))
        #expect(harness.context.inboundRequestStreamReceived(id: 12) == QUICApplicationErrorCode(.requestRejected))
        #expect(harness.context.inboundRequestStreamReceived(id: 20) == QUICApplicationErrorCode(.requestRejected))

        #expect(harness.closeCodes() == [])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: 0...2)
    func serverCountsTheRequestStreamsWhichAreOpen(stillOpen: Int) throws {
        let harness = try ContextHarness.server()
        let ids = (0..<UInt64(3)).map { QUICStreamID.contextStream(.clientInitiatedBidirectional, $0) }
        for id in ids {
            #expect(harness.context.inboundRequestStreamReceived(id: id) == nil)
        }

        // Closing requests doesn't close the connection while there's no GOAWAY.
        for id in ids.dropLast(stillOpen) {
            harness.context.requestStreamClosed(id: id)
        }
        #expect(harness.closeCodes() == [])

        // The final GOAWAY closes straight away only if no request is open.
        let action = try #require(harness.context.sendGoaway(final: true))
        #expect(action.closeNow == (stillOpen == 0))
    }

    // MARK: GOAWAY

    @available(anyAppleOS 27, *)
    @Test(arguments: [0, 4, 60, 64, 16380, 16384, HTTP3GoawayID.maxServerValue.rawValue])
    func goawayFrame(id: UInt64) throws {
        let goawayID = HTTP3GoawayID(rawValue: id)

        let length = HTTP3ConnectionContext.goawayFrameLength(goawayID)
        let bytes = contextEncodeWithExactRoom(length) {
            HTTP3ConnectionContext.appendGoawayFrame(goawayID, into: &$0)
        }

        #expect(bytes.count == length)
        #expect(try contextDecodeFrames(bytes) == [.other(.known(.goaway(.init(id: goawayID))))])
    }
}
