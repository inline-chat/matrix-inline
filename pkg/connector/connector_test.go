package connector

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"go.mau.fi/util/configupgrade"
	"gopkg.in/yaml.v3"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/matrix/mxmain"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func TestGetNameUsesProductionDefaults(t *testing.T) {
	name := (&InlineConnector{}).GetName()

	if name.DisplayName != defaultDisplayName {
		t.Fatalf("DisplayName = %q, want %q", name.DisplayName, defaultDisplayName)
	}
	if name.NetworkURL != defaultNetworkURL {
		t.Fatalf("NetworkURL = %q, want %q", name.NetworkURL, defaultNetworkURL)
	}
	if name.NetworkIcon != defaultNetworkIcon {
		t.Fatalf("NetworkIcon = %q, want %q", name.NetworkIcon, defaultNetworkIcon)
	}
	if name.NetworkID != defaultNetworkID {
		t.Fatalf("NetworkID = %q, want %q", name.NetworkID, defaultNetworkID)
	}
	if name.BeeperBridgeType != defaultBeeperBridgeType {
		t.Fatalf("BeeperBridgeType = %q, want %q", name.BeeperBridgeType, defaultBeeperBridgeType)
	}
	if name.DefaultCommandPrefix != defaultCommandPrefix {
		t.Fatalf("DefaultCommandPrefix = %q, want %q", name.DefaultCommandPrefix, defaultCommandPrefix)
	}
}

func TestGetNameUsesConfiguredBridgeProfile(t *testing.T) {
	icon := id.ContentURIString("mxc://example.org/inline")
	connector := &InlineConnector{br: &bridgev2.Bridge{}, Config: Config{
		DisplayName: "Inline Beta",
		NetworkURL:  "https://inline.chat/docs",
		NetworkIcon: string(icon),
	}}

	name := connector.GetName()

	if name.DisplayName != "Inline Beta" {
		t.Fatalf("DisplayName = %q, want Inline Beta", name.DisplayName)
	}
	if name.NetworkURL != "https://inline.chat/docs" {
		t.Fatalf("NetworkURL = %q, want https://inline.chat/docs", name.NetworkURL)
	}
	if name.NetworkIcon != icon {
		t.Fatalf("NetworkIcon = %q, want %q", name.NetworkIcon, icon)
	}
}

func TestValidateConfigRejectsInvalidNetworkIcon(t *testing.T) {
	connector := &InlineConnector{Config: Config{NetworkIcon: "https://inline.chat/icon.svg"}}

	if err := connector.validateConfig(); err == nil {
		t.Fatal("validateConfig() = nil, want invalid network_icon error")
	}
}

func TestValidateConfigAcceptsMXCNetworkIcon(t *testing.T) {
	connector := &InlineConnector{Config: Config{NetworkIcon: "mxc://example.org/inline"}}

	if err := connector.validateConfig(); err != nil {
		t.Fatalf("validateConfig() error = %v", err)
	}
}

func TestHiddenDialogsPolicyDefaultsToExclude(t *testing.T) {
	connector := &InlineConnector{}
	if got := connector.hiddenDialogsPolicy(); got != hiddenDialogsExclude {
		t.Fatalf("hidden dialogs policy = %q, want %q", got, hiddenDialogsExclude)
	}

	connector.Config.HiddenDialogs = "include"
	if got := connector.hiddenDialogsPolicy(); got != hiddenDialogsInclude {
		t.Fatalf("configured hidden dialogs policy = %q, want %q", got, hiddenDialogsInclude)
	}
}

func TestValidateConfigRejectsInvalidHiddenDialogsPolicy(t *testing.T) {
	connector := &InlineConnector{Config: Config{HiddenDialogs: "sometimes"}}
	if err := connector.validateConfig(); err == nil || !strings.Contains(err.Error(), "hidden_dialogs") {
		t.Fatalf("validateConfig() error = %v, want hidden_dialogs rejection", err)
	}
}

type rawNetworkConnector struct{ *InlineConnector }

func (ic rawNetworkConnector) GetConfig() (string, any, configupgrade.Upgrader) {
	example, _, upgrader := ic.InlineConnector.GetConfig()
	// Defer decoding so LoadConfig doesn't exit on an invalid boolean.
	return example, nil, upgrader
}

func TestLoadConfigReloadsQuotedDisplayName(t *testing.T) {
	ic := &InlineConnector{}
	br := mxmain.BridgeMain{Connector: ic, ConfigPath: filepath.Join(t.TempDir(), "config.yaml"), SaveConfig: true}
	if err := os.WriteFile(br.ConfigPath, []byte("network:\n    displayname: \"Team: West\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	br.LoadConfig()
	// Registration rebuilds the example config after loading the network settings.
	br.LoadConfig()
	if ic.Config.DisplayName != "Team: West" {
		t.Fatalf("reloaded displayname = %q, want Team: West", ic.Config.DisplayName)
	}
}

func TestLoadConfigPreservesNetworkSettings(t *testing.T) {
	dir := t.TempDir()
	ic := &InlineConnector{}
	br := mxmain.BridgeMain{Connector: ic, ConfigPath: filepath.Join(dir, "config.yaml"), SaveConfig: true}
	want := Config{
		DisplayName:            "1234",
		NetworkURL:             "https://test.invalid",
		NetworkIcon:            "mxc://test.invalid/inline",
		SidecarURL:             "http://127.0.0.1:29352",
		HiddenDialogs:          "include",
		EmojiAvatarDir:         dir,
		WorkspaceAvatarInRooms: true,
		BridgePresence:         true,
		DMOnly:                 true,
		MuteChannelsByDefault:  true,
		ArchiveToLowPriority:   true,
		DisplaynameTemplate:    "User {{.Name}}",
		ChatNameTemplate:       "Inline {{.Name}}",
		WorkspaceNameTemplate:  "Space {{.Name}}",
	}
	example, _, _ := ic.GetConfig()
	var defaults Config
	if err := yaml.Unmarshal([]byte(example), &defaults); err != nil {
		t.Fatal(err)
	}
	// A default value would hide a missing copy in the upgrader.
	values, base := reflect.ValueOf(want), reflect.ValueOf(defaults)
	for i := range values.NumField() {
		if values.Field(i).Equal(base.Field(i)) {
			t.Fatalf("set a non-default value for %s", values.Type().Field(i).Name)
		}
	}

	data, err := yaml.Marshal(map[string]Config{"network": want})
	if err != nil {
		t.Fatal(err)
	}
	// yaml.v3 accepts an integer as text and yes as a boolean.
	data = bytes.Replace(data, []byte(`displayname: "1234"`), []byte("displayname: 1234"), 1)
	data = bytes.Replace(data, []byte("dm_only: true"), []byte("dm_only: yes"), 1)
	if err := os.WriteFile(br.ConfigPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	br.LoadConfig()
	if ic.Config != want {
		t.Errorf("loaded network = %+v, want %+v", ic.Config, want)
	}
	data, err = os.ReadFile(br.ConfigPath)
	if err != nil {
		t.Fatal(err)
	}
	var saved struct{ Network Config }
	if err := yaml.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Network != want {
		t.Errorf("saved network = %+v, want %+v", saved.Network, want)
	}

	if err := os.WriteFile(br.ConfigPath, []byte("network:\n    dm_only: 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	br.Connector = rawNetworkConnector{ic}
	br.LoadConfig()
	if err := br.Config.Network.Decode(&Config{}); err == nil || !strings.Contains(err.Error(), "!!int `1` into bool") {
		t.Errorf("decoding dm_only: 1 returned %v, want invalid boolean", err)
	}
}

func TestStartConfig(t *testing.T) {
	err := validatePortalEventDelivery(&bridgeconfig.BridgeConfig{PortalEventBuffer: 64})
	if err == nil || !strings.Contains(err.Error(), "portal_event_buffer must be 0") {
		t.Fatalf("Start() error = %v, want synchronous portal delivery error", err)
	}

	cfg := &bridgeconfig.Config{}
	cfg.DirectMedia.Enabled = true
	ic := &InlineConnector{br: &bridgev2.Bridge{Matrix: &matrix.Connector{Config: cfg}}}
	if err := ic.Start(t.Context()); err == nil || !strings.Contains(err.Error(), "direct_media.server_name") {
		t.Fatalf("Start() error = %v, want missing direct_media.server_name", err)
	}
}

func TestSidecarURLPrecedence(t *testing.T) {
	t.Setenv("INLINE_SIDECAR_URL", "http://127.0.0.1:29352")
	connector := &InlineConnector{Config: Config{SidecarURL: "http://127.0.0.1:29342"}}

	if got := connector.sidecarURL("http://127.0.0.1:29399"); got != "http://127.0.0.1:29399" {
		t.Fatalf("sidecarURL override = %q", got)
	}
	if got := connector.sidecarURL(""); got != "http://127.0.0.1:29352" {
		t.Fatalf("sidecarURL env = %q", got)
	}

	t.Setenv("INLINE_SIDECAR_URL", "")
	if got := connector.sidecarURL(""); got != "http://127.0.0.1:29342" {
		t.Fatalf("sidecarURL config = %q", got)
	}
}

func TestValidateSidecarURLRequiresLoopbackHTTP(t *testing.T) {
	for _, allowed := range []string{
		"http://127.0.0.1:29342",
		"http://[::1]:29342",
		"http://localhost:29342/",
	} {
		if err := sidecar.ValidateURL(allowed); err != nil {
			t.Fatalf("sidecar.ValidateURL(%q) error = %v", allowed, err)
		}
	}
	for _, rejected := range []string{
		"http://0.0.0.0:29342",
		"http://192.0.2.1:29342",
		"https://127.0.0.1:29342",
		"http://user:pass@127.0.0.1:29342",
		"http://127.0.0.1:29342/rpc",
	} {
		if err := sidecar.ValidateURL(rejected); err == nil {
			t.Fatalf("sidecar.ValidateURL(%q) = nil, want rejection", rejected)
		}
	}
}

func TestNewInlineClientBackfillsLegacyStoreNamespace(t *testing.T) {
	meta := &UserLoginMetadata{AccountID: "42"}

	client := newInlineClient(nil, meta, "http://127.0.0.1:29342")

	if client.storeNamespace != "42" {
		t.Fatalf("storeNamespace = %q, want account ID fallback", client.storeNamespace)
	}
	if meta.StoreNamespace != "42" {
		t.Fatalf("metadata store namespace = %q, want account ID fallback", meta.StoreNamespace)
	}
	if !client.needsBridgeStateRecovery() {
		t.Fatal("legacy login should require one-time bridge state recovery")
	}
}

func TestLegacyLoginMetadataDefaultsToBridgeStateRecovery(t *testing.T) {
	var meta UserLoginMetadata
	if err := json.Unmarshal([]byte(`{"account_id":"42"}`), &meta); err != nil {
		t.Fatalf("decode legacy metadata: %v", err)
	}
	client := newInlineClient(nil, &meta, "http://127.0.0.1:29342")
	if !client.needsBridgeStateRecovery() {
		t.Fatal("metadata without a bridge state version should require recovery")
	}

	meta.BridgeStateVersion = currentBridgeStateVersion
	client = newInlineClient(nil, &meta, "http://127.0.0.1:29342")
	if client.needsBridgeStateRecovery() {
		t.Fatal("current bridge state version should not repeat recovery")
	}
}

func TestNewInlineClientRestoresBridgeRecoveryCursor(t *testing.T) {
	meta := &UserLoginMetadata{
		AccountID:            "42",
		BridgeStateVersion:   currentBridgeStateVersion - 1,
		BridgeRecoveryCursor: 9001,
	}
	client := newInlineClient(nil, meta, "http://127.0.0.1:29342")
	if client.bridgeRecoveryCursor != 9001 {
		t.Fatalf("bridge recovery cursor = %d, want 9001", client.bridgeRecoveryCursor)
	}
	if !client.needsBridgeStateRecovery() {
		t.Fatal("partially recovered prior version should resume recovery")
	}
}

func TestNewInlineClientRestoresSidecarEventGeneration(t *testing.T) {
	meta := &UserLoginMetadata{
		AccountID:              "42",
		LastSidecarSequence:    77,
		SidecarEventGeneration: "generation-1",
	}
	client := newInlineClient(nil, meta, "http://127.0.0.1:29342")
	if client.sidecarEventGeneration != "generation-1" || client.lastSidecarSequence != 77 {
		t.Fatalf("event cursor = %q/%d, want generation-1/77", client.sidecarEventGeneration, client.lastSidecarSequence)
	}
}

func TestNewInlineClientRestoresHiddenDialogsOverride(t *testing.T) {
	meta := &UserLoginMetadata{
		AccountID:     "42",
		HiddenDialogs: "include",
	}
	client := newInlineClient(nil, meta, "http://127.0.0.1:29342")
	defaults, override, effective := client.hiddenDialogsSettings()
	if defaults != hiddenDialogsExclude || override != hiddenDialogsInclude || effective != hiddenDialogsInclude {
		t.Fatalf("hidden dialog settings = %q/%q/%q, want exclude/include/include", defaults, override, effective)
	}
}

func TestNewInlineClientUsesConfiguredHiddenDialogsDefault(t *testing.T) {
	login := &bridgev2.UserLogin{Bridge: &bridgev2.Bridge{
		Network: &InlineConnector{Config: Config{HiddenDialogs: "include"}},
	}}
	client := newInlineClient(login, &UserLoginMetadata{AccountID: "42"}, "http://127.0.0.1:29342")
	defaults, override, effective := client.hiddenDialogsSettings()
	if defaults != hiddenDialogsInclude || override != "" || effective != hiddenDialogsInclude {
		t.Fatalf("hidden dialog settings = %q/%q/%q, want include/default/include", defaults, override, effective)
	}
}
