package connector

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

type avatarStateMatrix struct {
	*threadMatrix
	current *event.RoomAvatarEventContent
}

func (m *avatarStateMatrix) GetStateEvent(ctx context.Context, room id.RoomID, kind event.Type, key string) (*event.Event, error) {
	if kind != event.StateRoomAvatar {
		return m.threadMatrix.GetStateEvent(ctx, room, kind, key)
	}
	if m.current == nil {
		return nil, mautrix.MNotFound
	}
	return &event.Event{Type: kind, RoomID: room, Content: event.Content{Parsed: m.current}}, nil
}

func TestEmojiArtworkNamesAndLimits(t *testing.T) {
	for input, want := range map[string]string{
		"🚀": "1f680.png", "❤️": "2764.png", "👩🏽‍💻": "1f469-1f3fd-200d-1f4bb.png", "🏳️‍🌈": "1f3f3-fe0f-200d-1f308.png",
		"🇨🇦": "1f1e8-1f1e6.png", "../": "2e-2e-2f.png", "": "", strings.Repeat("x", 130): "",
	} {
		if got := emojiFileName(input); got != want {
			t.Errorf("%q => %q, want %q", input, got, want)
		}
	}
	dir := t.TempDir()
	must := mustNoError(t)
	must(os.WriteFile(filepath.Join(dir, "1.png"), []byte("not a PNG"), 0600))
	must(os.WriteFile(filepath.Join(dir, "2.png"), make([]byte, 1<<20+1), 0600))
	must(os.Symlink("1.png", filepath.Join(dir, "3.png")))
	for _, name := range []string{"1.png", "2.png", "3.png", "4.png"} {
		if _, err := readEmojiPNG(dir, name); err == nil {
			t.Errorf("accepted %q", name)
		}
	}
}

func TestRoomEmojiUsesOneUploadAndKeepsLocalChanges(t *testing.T) {
	b := newThreadBridge(t)
	br := b.UserLogin.Bridge
	matrix := &avatarStateMatrix{threadMatrix: b.matrix}
	br.Matrix = matrix
	uploader := &recordingIntent{}
	br.Bot = uploader
	ctx := t.Context()
	must := mustNoError(t)
	d := sidecar.DialogRecord{Kind: "chat", StructureKnown: true, ChatID: 7, Title: stringPtr("Launch"), Emoji: stringPtr("🚀")}
	b.rememberDialog(d)
	info := &bridgev2.ChatInfo{Name: b.dialogName(d)}
	apply := func() *bridgev2.ChatInfo {
		got, err := b.chatInfoForPortal(ctx, b.room, info)
		must(err)
		return got
	}
	if got := apply(); got.Avatar != nil || *got.Name != "🚀 Launch" {
		t.Fatal("default changed")
	}
	dir := t.TempDir()
	b.emojiAssets = &emojiAssets{dir: dir}
	if got := apply(); got.Avatar != nil || *got.Name != "🚀 Launch" {
		t.Fatal("missing artwork changed title")
	}
	must(os.WriteFile(filepath.Join(dir, "1f680.png"), inlineLogoPNG, 0600))
	first := apply()
	if first.Avatar == nil || first.Avatar.MXC != "mxc://test/upload" || len(uploader.uploaded) == 0 || *first.Name != "Launch" {
		t.Fatalf("first = %+v", first)
	}
	uploader.uploaded = nil
	if next := apply(); next.Avatar != first.Avatar || len(uploader.uploaded) != 0 {
		t.Fatal("did not share uploaded artwork")
	}
	b.room.AvatarID, b.room.AvatarHash, b.room.AvatarMXC, b.room.AvatarSet = first.Avatar.ID, first.Avatar.Hash, first.Avatar.MXC, true
	b.emojiAssets = &emojiAssets{dir: dir}
	if got := apply(); got.Avatar == nil || got.Avatar.MXC != first.Avatar.MXC || len(uploader.uploaded) != 0 {
		t.Fatal("re-uploaded persisted avatar")
	}
	b.names, _ = parseNameTemplates(Config{ChatNameTemplate: "{{.Emoji}} #{{.Title}}"})
	info.Name = b.dialogName(d)
	if got := apply(); *got.Name != "🚀 #Launch" {
		t.Errorf("custom template changed to %q", *got.Name)
	}
	b.names = nil
	d.Emoji = nil
	b.rememberDialog(d)
	info.Name = b.dialogName(d)
	matrix.current = &event.RoomAvatarEventContent{URL: "mxc://test/custom"}
	if got := apply(); got.Avatar != nil {
		t.Fatal("overwrote a Matrix avatar")
	}
	matrix.current = &event.RoomAvatarEventContent{URL: first.Avatar.MXC}
	if got := apply(); got.Avatar == nil || !got.Avatar.Remove {
		t.Fatal("failed to remove owned avatar")
	}
	d.Kind, d.PeerUserID, d.Emoji = "dm", new(int64(42)), stringPtr("🚀")
	b.rememberDialog(d)
	if got := apply(); got.Avatar != nil {
		t.Fatal("applied room artwork to a DM")
	}
}

func TestWorkspaceRoomPhotoIsReusedOnlyWithAccess(t *testing.T) {
	b := newThreadBridge(t)
	br := b.UserLogin.Bridge
	br.Matrix = &avatarStateMatrix{threadMatrix: b.matrix}
	b.workspaceAvatarInRooms = true
	space := &WorkspaceNavigation{SpaceID: 9, Name: "Team", RoomID: "!space:example.org", PhotoID: "photo-1", PhotoURL: "https://example.org/photo", Active: true}
	b.UserLogin.Metadata.(*UserLoginMetadata).WorkspaceNavigation = map[string]*WorkspaceNavigation{"9": space}
	key := networkid.PortalKey{ID: b.workspacePortalID(9), Receiver: b.UserLogin.ID}
	mustNoError(t)(br.DB.Portal.Insert(t.Context(), &database.Portal{PortalKey: key, MXID: space.RoomID, RoomType: database.RoomTypeSpace, AvatarID: workspaceAvatar(space).ID, AvatarMXC: "mxc://example.org/photo", Metadata: &PortalMetadata{}}))
	d := sidecar.DialogRecord{Kind: "chat", StructureKnown: true, ChatID: 7, SpaceID: new(int64(9))}
	b.rememberDialog(d)
	info := b.withRoomAvatar(t.Context(), b.room, &bridgev2.ChatInfo{})
	if info.Avatar == nil || info.Avatar.MXC != "mxc://example.org/photo" {
		t.Fatalf("photo = %+v", info.Avatar)
	}
	space.Active = false
	if got := b.withRoomAvatar(t.Context(), b.room, &bridgev2.ChatInfo{}); got.Avatar != nil {
		t.Fatal("copied inaccessible workspace photo")
	}
}
