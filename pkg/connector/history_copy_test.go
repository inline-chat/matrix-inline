package connector

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// receives handles an event the way the sidecar event loop does, next to
// whatever the test itself is doing.
func (b *threadBridge) receives(evt sidecar.ClientEvent) {
	b.t.Helper()
	if err := b.handleSidecarEvent(b.t.Context(), &sidecar.EventEnvelope{Event: evt}); err != nil {
		b.t.Errorf("handle %s: %v", evt.Type, err)
	}
}

// deleteInInline removes messages from Inline and tells the bridge.
func (b *threadBridge) deleteInInline(chatID int64, messageIDs ...int64) {
	b.t.Helper()
	b.inline.mu.Lock()
	b.inline.messages[chatID] = slices.DeleteFunc(slices.Clone(b.inline.messages[chatID]), func(m sidecar.MessageRecord) bool { return slices.Contains(messageIDs, m.MessageID) })
	b.inline.mu.Unlock()
	for _, messageID := range messageIDs {
		b.receives(sidecar.ClientEvent{Type: "MessageDeleted", MessageDeleted: &sidecar.MessageIDEvent{ChatID: chatID, MessageID: messageID}})
	}
}

// clearInInline clears a chat, then sends it the messages in later.
func (b *threadBridge) clearInInline(chatID int64, before *int64, later ...sidecar.MessageRecord) {
	b.t.Helper()
	b.inline.mu.Lock()
	kept := slices.DeleteFunc(slices.Clone(b.inline.messages[chatID]), func(m sidecar.MessageRecord) bool { return before == nil || m.Timestamp < *before })
	b.inline.messages[chatID] = append(kept, later...)
	b.inline.mu.Unlock()
	b.receives(sidecar.ClientEvent{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: chatID, BeforeDate: before}})
}

func (b *threadBridge) send(messages ...sidecar.MessageRecord) {
	b.inline.mu.Lock()
	defer b.inline.mu.Unlock()
	for _, message := range messages {
		b.inline.messages[message.ChatID] = append(b.inline.messages[message.ChatID], message)
	}
}

// visible is what a Matrix user sees of the messages sent since the last call.
func (b *threadBridge) visible() []string {
	var order []id.EventID
	bodies := map[id.EventID]string{}
	for _, sent := range b.matrix.out.take() {
		if sent.message != nil {
			order = append(order, sent.id)
			bodies[sent.id] = sent.message.Body
		} else if sent.redacts != "" {
			delete(bodies, sent.redacts)
		}
	}
	shown := []string{}
	for _, evt := range order {
		if body, ok := bodies[evt]; ok {
			shown = append(shown, body)
		}
	}
	return shown
}

func (b *threadBridge) wantVisible(want ...string) {
	b.t.Helper()
	if got := b.visible(); !slices.Equal(got, want) {
		b.t.Errorf("Matrix shows %v, want %v", got, want)
	}
	b.wantNoOpenCopies()
}

// wantSent is wantVisible for messages that must not reach Matrix even briefly.
func (b *threadBridge) wantSent(want ...string) {
	b.t.Helper()
	b.matrix.out.mu.Lock()
	sent := slices.Clone(b.matrix.out.sent)
	b.matrix.out.mu.Unlock()
	for _, s := range sent {
		if s.message != nil && !slices.Contains(want, s.message.Body) {
			b.t.Errorf("sent %q, want only %v", s.message.Body, want)
		}
	}
	b.wantVisible(want...)
}

func (b *threadBridge) wantNoOpenCopies() {
	b.t.Helper()
	b.copiesMu.Lock()
	defer b.copiesMu.Unlock()
	if len(b.copies) != 0 {
		b.t.Errorf("%d history copies never ended", len(b.copies))
	}
}

// chat7 is the main chat with a last message the bridge hasn't copied.
func chat7(last int64) sidecar.DialogRecord {
	return sidecar.DialogRecord{ChatID: 7, LastMessageID: &last, StructureKnown: true}
}

// Inline can delete a message after the bridge has fetched it and before it's
// in Matrix. There is nothing to redact yet, so the copy has to leave it out.
func TestMessageDeletedDuringHistoryCopy(t *testing.T) {
	t.Run("main chat", func(t *testing.T) {
		b := newThreadBridge(t)
		b.send(textMessage(7, 12, 200), textMessage(7, 13, 201), textMessage(7, 14, 202))
		b.inline.afterHistory = func() { b.deleteInInline(7, 13) }
		mustNoError(t)(b.syncRecentHistory(t.Context(), chat7(14)))
		b.wantSent("7/12", "7/14")
		if got := b.historyCheckpoint(7); got != 14 {
			t.Errorf("checkpoint = %d, want 14", got)
		}
	})
	t.Run("found while catching up on missed events", func(t *testing.T) {
		b := newThreadBridge(t)
		b.send(textMessage(7, 12, 200), textMessage(7, 13, 201))
		b.inline.afterHistory = func() {
			if err := b.reconcileMessageDeletes(t.Context(), 7, []int64{12}); err != nil {
				t.Error(err)
			}
		}
		mustNoError(t)(b.syncRecentHistory(t.Context(), chat7(13)))
		b.wantSent("7/13")
	})
	t.Run("thread", func(t *testing.T) {
		b := newThreadBridge(t)
		b.reply(1, 200)
		b.stored(b.original())
		b.wantReplies(1)
		b.reply(2, 201)
		b.reply(3, 202)
		// The next page is the one with replies 2 and 3.
		b.inline.afterHistory = func() { b.deleteInInline(70, 2) }
		b.stored(b.original())
		b.wantSent("70/3")
		b.wantCheckpoint(3)
	})
	t.Run("thread reply on its way to Matrix", func(t *testing.T) {
		b := newThreadBridge(t)
		b.reply(1, 200)
		b.reply(2, 201)
		b.onSendOf("70/1", func() { b.deleteInInline(70, 1) })
		b.stored(b.original())
		b.wantVisible("70/2")
	})
	t.Run("thread reply on its way while the bridge stops", func(t *testing.T) {
		b := newThreadBridge(t)
		b.reply(1, 200)
		ctx, stop := context.WithCancel(t.Context())
		b.onSendOf("70/1", func() {
			b.deleteInInline(70, 1)
			stop()
		})
		b.queueInlineMessage(ctx, b.original())
		b.wantVisible()
	})
	t.Run("original message of a thread", func(t *testing.T) {
		b := newThreadBridge(t)
		b.send(textMessage(7, 10, 90))
		anchor := sidecar.ReplyThreadAnchor{ChatID: 70, ParentChatID: 7, ParentMessageID: 10}
		b.inline.afterHistory = func() { b.deleteInInline(7, 10) }
		root, err := b.bridgeThreadRoot(t.Context(), b.room.PortalKey, anchor)
		if err != nil || root != nil {
			t.Errorf("root = %+v, %v; want none", root, err)
		}
		b.wantSent()
	})
	t.Run("message with a reply thread", func(t *testing.T) {
		b := newThreadBridge(t)
		root := textMessage(7, 12, 200)
		root.Metadata.ReplyThread = &sidecar.MessageReplyThreadRecord{ChatID: 71, ReplyCount: 1}
		b.send(root, textMessage(7, 13, 201), textMessage(71, 1, 202))
		b.inline.afterHistory = func() { b.deleteInInline(7, 12) }
		mustNoError(t)(b.syncRecentHistory(t.Context(), chat7(13)))
		b.wantSent("7/13")
		if thread, ok := b.replyThreadOf("7/12"); ok {
			t.Errorf("chat %d still hangs off the deleted message", thread)
		}
	})
	t.Run("opened reply room", func(t *testing.T) {
		b := nestedReplies(t)
		b.send(textMessage(80, 2, 2101))
		b.matrix.out.onCreate = func() {
			b.inline.mu.Lock()
			defer b.inline.mu.Unlock()
			b.inline.afterHistory = func() { b.deleteInInline(80, 1) }
		}
		room, err := b.openReplyRoom(t.Context(), 80, false)
		if err != nil || room == "" {
			t.Fatalf("open replies: %q, %v", room, err)
		}
		b.wantSent("80/2")
	})
	t.Run("stored history", func(t *testing.T) {
		b := newThreadBridge(t)
		b.send(textMessage(7, 12, 200), textMessage(7, 13, 201))
		b.inline.afterHistory = func() { b.deleteInInline(7, 12) }
		mustNoError(t)(b.reconcileChatContents(t.Context(), 7))
		b.wantSent("7/13")
	})
}

func TestHistoryClearedDuringHistoryCopy(t *testing.T) {
	// The page already holds 7/14, which was sent after the clear.
	t.Run("whole main chat", func(t *testing.T) {
		b := newThreadBridge(t)
		later := textMessage(7, 14, 202)
		b.send(textMessage(7, 12, 200), textMessage(7, 13, 201), later)
		b.inline.afterHistory = func() { b.clearInInline(7, nil, later) }
		mustNoError(t)(b.syncRecentHistory(t.Context(), chat7(14)))
		b.wantSent("7/14")
		if got := b.historyCheckpoint(7); got != 14 {
			t.Errorf("checkpoint = %d, want 14", got)
		}
	})
	t.Run("whole thread", func(t *testing.T) {
		b := newThreadBridge(t)
		b.reply(1, 200)
		b.stored(b.original())
		b.wantReplies(1)
		later := textMessage(70, 3, 202)
		b.reply(2, 201)
		b.send(later)
		b.inline.afterHistory = func() { b.clearInInline(70, nil, later) }
		b.stored(b.original())
		mustNoError(t)(b.drainReplyThreads(t.Context()))
		b.wantSent("70/3")
		b.wantCheckpoint(3)
	})
	t.Run("opened reply room", func(t *testing.T) {
		b := nestedReplies(t)
		b.commandMembers(b.UserLogin.UserMXID)
		later := textMessage(80, 2, 2101)
		b.send(later)
		b.matrix.out.onCreate = func() {
			b.inline.mu.Lock()
			defer b.inline.mu.Unlock()
			b.inline.afterHistory = func() { b.clearInInline(80, nil, later) }
		}
		if room, err := b.openReplyRoom(t.Context(), 80, false); err != nil || room == "" {
			t.Fatalf("open replies: %q, %v", room, err)
		}
		mustNoError(t)(b.syncRecentHistory(t.Context(), sidecar.DialogRecord{ChatID: 80, LastMessageID: int64Ptr(2), StructureKnown: true, ParentChatID: int64Ptr(70), ParentMessageID: int64Ptr(1)}))
		b.wantSent("80/2")
	})
	t.Run("before a date", func(t *testing.T) {
		b := newThreadBridge(t)
		b.send(textMessage(7, 12, 200), textMessage(7, 13, 201), textMessage(7, 14, 202))
		b.inline.afterHistory = func() { b.clearInInline(7, int64Ptr(202)) }
		mustNoError(t)(b.syncRecentHistory(t.Context(), chat7(14)))
		b.wantSent("7/14")
	})
}

// A deleted reply thread has no room of its own to remove. Its replies are in
// the parent chat's room, which stays.
func TestThreadDeletedDuringHistoryCopy(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(1, 200)
	b.stored(b.original())
	b.wantReplies(1)
	b.reply(2, 201)
	b.reply(3, 202)
	b.inline.afterHistory = func() { b.deleteChat(70) }
	b.stored(b.original())
	mustNoError(t)(b.drainReplyThreads(t.Context()))
	b.wantSent()
}

func TestChatDeletedDuringHistoryCopy(t *testing.T) {
	b := newThreadBridge(t)
	b.send(textMessage(7, 12, 200), textMessage(7, 13, 201))
	b.inline.afterHistory = func() { b.deleteChat(7) }
	if err := b.syncRecentHistory(t.Context(), chat7(13)); err == nil {
		t.Error("copied the history of a deleted chat")
	}
	b.wantSent()
	if exists, err := b.hasMatrixRoom(t.Context(), 7); err != nil || exists {
		t.Errorf("deleted chat has a room: %v, %v", exists, err)
	}
}

func (b *threadBridge) deleteChat(chatID int64) {
	b.t.Helper()
	b.inline.mu.Lock()
	b.inline.deleted[chatID] = true
	b.inline.mu.Unlock()
	b.receives(sidecar.ClientEvent{Type: "ChatDeleted", ChatDeleted: &sidecar.ChatIDEvent{ChatID: chatID}})
}

// mautrix sends a backfill after FetchMessages has returned it.
func TestDeletedDuringBackfill(t *testing.T) {
	for name, batch := range map[string]bool{"one by one": false, "in a batch": true} {
		t.Run(name, func(t *testing.T) {
			open := func(t *testing.T) *threadBridge {
				b := newThreadBridge(t)
				b.setLoggedIn(true)
				b.matrix.caps.BatchSending = batch
				b.UserLogin.Bridge.Config.Backfill.MaxCatchupMessages = 10
				b.UserLogin.Bridge.Config.Backfill.Threads.MaxInitialMessages = 10
				b.rememberDialog(chat7(14))
				return b
			}
			t.Run("before the page arrives", func(t *testing.T) {
				b := open(t)
				b.send(textMessage(7, 12, 200), textMessage(7, 13, 201))
				b.inline.afterHistory = func() { b.deleteInInline(7, 12) }
				b.forwardBackfill()
				b.wantSent("7/13")
			})
			t.Run("while the page is sent", func(t *testing.T) {
				b := open(t)
				b.send(textMessage(7, 12, 200), textMessage(7, 13, 201))
				b.onFirstSend(func() { b.deleteInInline(7, 12) })
				b.forwardBackfill()
				b.wantVisible("7/13")
			})
			t.Run("while a thread is sent", func(t *testing.T) {
				b := open(t)
				root := textMessage(7, 12, 200)
				root.Metadata.ReplyThread = &sidecar.MessageReplyThreadRecord{ChatID: 70, ReplyCount: 2}
				b.inline.anchors[70] = sidecar.ReplyThreadAnchor{ChatID: 70, ParentChatID: 7, ParentMessageID: 12}
				b.send(root, textMessage(70, 1, 201), textMessage(70, 2, 202))
				b.onSendOf("70/1", func() { b.deleteInInline(70, 1) })
				b.forwardBackfill()
				b.wantVisible("7/12", "70/2")
			})
			t.Run("cleared while the page is sent", func(t *testing.T) {
				b := open(t)
				later := textMessage(7, 14, 202)
				b.send(textMessage(7, 12, 200), textMessage(7, 13, 201), later)
				b.onFirstSend(func() {
					b.clearInInline(7, nil, later)
					// Normal history sync has been past the whole page by now.
					mustNoError(t)(b.persistHistoryCheckpoint(t.Context(), 7, 14))
					b.rememberHistoryDelivered(7, 14)
				})
				b.forwardBackfill()
				// Normal history sync brings back the one sent after the clear.
				for b.needsHistoryDelivery(chat7(14)) {
					mustNoError(t)(b.syncRecentHistory(t.Context(), chat7(14)))
				}
				b.wantVisible("7/14")
			})
		})
	}
}

func TestFailedBackfillLeavesNoDeletedMessages(t *testing.T) {
	b := newThreadBridge(t)
	b.setLoggedIn(true)
	b.UserLogin.Bridge.Config.Backfill.MaxCatchupMessages = 10
	b.send(textMessage(7, 12, 200), textMessage(7, 13, 201))
	b.onSendOf("7/13", func() {
		b.deleteInInline(7, 13)
		b.matrix.out.failRoom = b.room.MXID
	})
	b.forwardBackfill()
	b.matrix.out.failRoom = ""
	b.send(textMessage(7, 14, 202))
	b.forwardBackfill()
	b.wantVisible("7/12", "7/14")
}

func (b *threadBridge) onFirstSend(do func()) {
	var once sync.Once
	b.matrix.out.beforeSend = func(content *event.Content) {
		if content.AsMessage().Body != "" {
			once.Do(do)
		}
	}
}

func (b *threadBridge) onSendOf(body string, do func()) {
	b.matrix.out.beforeSend = func(content *event.Content) {
		if content.AsMessage().Body == body {
			do()
		}
	}
}

func (b *threadBridge) forwardBackfill() {
	b.t.Helper()
	last, err := b.UserLogin.Bridge.DB.Message.GetLastPartAtOrBeforeTime(b.t.Context(), b.room.PortalKey, time.Now())
	mustNoError(b.t)(err)
	b.room.Internal().DoForwardBackfill(b.t.Context(), b.UserLogin, last, nil)
}

// Whatever order the copy and the deletions run in, Matrix ends up with what
// Inline kept.
func TestDeletionsRacingHistoryCopies(t *testing.T) {
	for range 20 {
		b := newThreadBridge(t)
		var want []string
		var removed []sidecar.MessageRecord
		for messageID := int64(12); messageID < 32; messageID++ {
			main, reply := textMessage(7, messageID, 200+messageID), textMessage(70, messageID-11, 200+messageID)
			b.send(main, reply)
			for _, message := range []sidecar.MessageRecord{main, reply} {
				if rand.IntN(2) == 0 {
					removed = append(removed, message)
				} else {
					want = append(want, message.Content.Text)
				}
			}
		}
		original := b.original()
		var deletions sync.WaitGroup
		b.inline.afterHistory = func() {
			deletions.Go(func() {
				for _, message := range removed {
					b.deleteInInline(message.ChatID, message.MessageID)
				}
			})
		}
		mustNoError(t)(eventHandlingResultError("original", b.queueInlineMessage(t.Context(), original)))
		for b.needsHistoryDelivery(chat7(31)) {
			mustNoError(t)(b.syncRecentHistory(t.Context(), chat7(31)))
		}
		deletions.Wait()
		b.wantNoOpenCopies()
		got := b.visible()
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("Matrix shows %v, want %v", got, want)
		}
	}
}
