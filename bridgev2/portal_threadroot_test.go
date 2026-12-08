// Copyright (c) 2026 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package bridgev2

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/require"
	"go.mau.fi/util/dbutil"

	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"
)

type threadRootTestMatrix struct {
	MatrixConnector
	caps MatrixCapabilities
}

func (threadRootTestMatrix) GenerateDeterministicEventID(roomID id.RoomID, _ networkid.PortalKey, messageID networkid.MessageID, partID networkid.PartID) id.EventID {
	return id.EventID(fmt.Sprintf("$det-%s-%s:test", messageID, partID))
}

func (m threadRootTestMatrix) GetCapabilities() *MatrixCapabilities {
	return &m.caps
}

type threadRootTestOpts struct {
	outgoingReID  bool
	batchSending  bool
	backfillQueue bool
}

func newThreadRootTestPortal(t *testing.T, outgoingReID bool) *Portal {
	return newThreadRootTestPortalWithOpts(t, threadRootTestOpts{outgoingReID: outgoingReID})
}

func newThreadRootTestPortalWithOpts(t *testing.T, opts threadRootTestOpts) *Portal {
	t.Helper()
	ctx := context.Background()
	rawDB, err := sql.Open("sqlite3", ":memory:?_foreign_keys=on")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rawDB.Close() })
	db, err := dbutil.NewWithDB(rawDB, "sqlite3")
	require.NoError(t, err)
	bridgeDB := database.New("test", database.MetaTypes{}, db)
	require.NoError(t, bridgeDB.Upgrade(ctx))

	key := networkid.PortalKey{ID: "user:1", Receiver: "login"}
	dbPortal := &database.Portal{BridgeID: "test", PortalKey: key, MXID: "!room:test"}
	require.NoError(t, bridgeDB.Portal.Insert(ctx, dbPortal))
	require.NoError(t, bridgeDB.Ghost.Insert(ctx, &database.Ghost{ID: "sender"}))

	cfg := &bridgeconfig.BridgeConfig{OutgoingMessageReID: opts.outgoingReID}
	cfg.Backfill.Enabled = opts.backfillQueue
	cfg.Backfill.Queue.Enabled = opts.backfillQueue
	br := &Bridge{
		ID:     "test",
		DB:     bridgeDB,
		Matrix: threadRootTestMatrix{caps: MatrixCapabilities{BatchSending: opts.batchSending}},
		Config: cfg,
	}
	return &Portal{Portal: dbPortal, Bridge: br}
}

func insertThreadTestMessage(t *testing.T, portal *Portal, msgID, threadRoot networkid.MessageID, ts int64) {
	t.Helper()
	require.NoError(t, portal.Bridge.DB.Message.Insert(context.Background(), &database.Message{
		ID:         msgID,
		MXID:       id.EventID("$" + string(msgID) + ":test"),
		Room:       portal.PortalKey,
		SenderID:   "sender",
		SenderMXID: "@sender:test",
		Timestamp:  time.Unix(ts, 0),
		ThreadRoot: threadRoot,
	}))
}

func threadReply(root networkid.MessageID) *ConvertedMessage {
	return &ConvertedMessage{ThreadRoot: &root}
}

// Backward backfill sends older messages after newer ones. When the thread root itself has not
// been bridged yet, the earliest bridged message in the thread is a thread reply, so using it as
// the Matrix thread root produces a thread nested in a thread.
func TestGetRelationMeta_BatchSendWithUnbridgedRootUsesRootEventID(t *testing.T) {
	portal := newThreadRootTestPortal(t, false)
	insertThreadTestMessage(t, portal, "150", "100", 150)
	insertThreadTestMessage(t, portal, "160", "100", 160)

	_, threadRoot, prevThreadEvent := portal.getRelationMeta(context.Background(), nil, "120", threadReply("100"), true)
	require.NotNil(t, threadRoot)
	require.Equal(t, id.EventID("$det-100-:test"), threadRoot.MXID)
	require.NotNil(t, prevThreadEvent)
}

func TestGetRelationMeta_OutgoingReIDWithUnbridgedRootUsesRootEventID(t *testing.T) {
	portal := newThreadRootTestPortal(t, true)
	insertThreadTestMessage(t, portal, "150", "100", 150)

	_, threadRoot, _ := portal.getRelationMeta(context.Background(), nil, "170", threadReply("100"), false)
	require.NotNil(t, threadRoot)
	require.Equal(t, id.EventID("$det-100-:test"), threadRoot.MXID)
}

func TestGetRelationMeta_BridgedRootIsUsed(t *testing.T) {
	portal := newThreadRootTestPortal(t, false)
	insertThreadTestMessage(t, portal, "100", "", 100)
	insertThreadTestMessage(t, portal, "150", "100", 150)

	_, threadRoot, prevThreadEvent := portal.getRelationMeta(context.Background(), nil, "120", threadReply("100"), true)
	require.NotNil(t, threadRoot)
	require.Equal(t, id.EventID("$100:test"), threadRoot.MXID)
	require.NotNil(t, prevThreadEvent)
	require.Equal(t, id.EventID("$150:test"), prevThreadEvent.MXID)
}

func TestGetRelationMeta_NoThreadMessagesBatchSendUsesRootEventID(t *testing.T) {
	portal := newThreadRootTestPortal(t, false)

	_, threadRoot, prevThreadEvent := portal.getRelationMeta(context.Background(), nil, "120", threadReply("100"), true)
	require.NotNil(t, threadRoot)
	require.Equal(t, id.EventID("$det-100-:test"), threadRoot.MXID)
	require.Equal(t, threadRoot.MXID, prevThreadEvent.MXID)
}

// Without deterministic event IDs there is nothing better to point at, so the existing behavior of
// using the earliest bridged message in the thread is kept.
func TestGetRelationMeta_LiveWithoutReIDKeepsEarliestMessageFallback(t *testing.T) {
	portal := newThreadRootTestPortal(t, false)
	insertThreadTestMessage(t, portal, "150", "100", 150)

	_, threadRoot, _ := portal.getRelationMeta(context.Background(), nil, "170", threadReply("100"), false)
	require.NotNil(t, threadRoot)
	require.Equal(t, id.EventID("$150:test"), threadRoot.MXID)
}

// When the homeserver supports batch sending and the backfill queue is enabled, the unbridged root
// can still arrive later via backwards backfill, using its deterministic event ID. Live replies
// must point there too, otherwise they nest under an earlier (backfilled) thread reply.
func TestGetRelationMeta_LiveWithBackfillableRootUsesRootEventID(t *testing.T) {
	portal := newThreadRootTestPortalWithOpts(t, threadRootTestOpts{batchSending: true, backfillQueue: true})
	insertThreadTestMessage(t, portal, "150", "100", 150)

	_, threadRoot, prevThreadEvent := portal.getRelationMeta(context.Background(), nil, "170", threadReply("100"), false)
	require.NotNil(t, threadRoot)
	require.Equal(t, id.EventID("$det-100-:test"), threadRoot.MXID)
	require.NotNil(t, prevThreadEvent)
	require.Equal(t, id.EventID("$150:test"), prevThreadEvent.MXID)
}

func TestGetRelationMeta_LiveWithBatchSendingButNoQueueKeepsFallback(t *testing.T) {
	portal := newThreadRootTestPortalWithOpts(t, threadRootTestOpts{batchSending: true})
	insertThreadTestMessage(t, portal, "150", "100", 150)

	_, threadRoot, _ := portal.getRelationMeta(context.Background(), nil, "170", threadReply("100"), false)
	require.NotNil(t, threadRoot)
	require.Equal(t, id.EventID("$150:test"), threadRoot.MXID)
}

func TestGetRelationMeta_LiveWithQueueButNoBatchSendingKeepsFallback(t *testing.T) {
	portal := newThreadRootTestPortalWithOpts(t, threadRootTestOpts{backfillQueue: true})
	insertThreadTestMessage(t, portal, "150", "100", 150)

	_, threadRoot, _ := portal.getRelationMeta(context.Background(), nil, "170", threadReply("100"), false)
	require.NotNil(t, threadRoot)
	require.Equal(t, id.EventID("$150:test"), threadRoot.MXID)
}

// A live reply in a thread with no bridged messages at all also points at the root's deterministic
// event ID; sending it unthreaded would make it the root that later replies attach to.
func TestGetRelationMeta_LiveWithBackfillableRootAndNoThreadMessages(t *testing.T) {
	portal := newThreadRootTestPortalWithOpts(t, threadRootTestOpts{batchSending: true, backfillQueue: true})

	_, threadRoot, _ := portal.getRelationMeta(context.Background(), nil, "170", threadReply("100"), false)
	require.NotNil(t, threadRoot)
	require.Equal(t, id.EventID("$det-100-:test"), threadRoot.MXID)
}
