package tools

import (
	"context"
	"os/exec"
	"runtime"
	"strings"
	"testing"
)

func TestSetCallerChannelEnv_ExportsChannelAndChat(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("sh-only")
	}
	ctx := WithToolContext(context.Background(), "voice_bridge", "voice_bridge:interactive-1")
	cmd := exec.Command("sh", "-c", `printf '%s|%s' "$PICOCLAW_CHANNEL" "$PICOCLAW_CHAT_ID"`)
	setCallerChannelEnv(ctx, cmd)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if got := string(out); got != "voice_bridge|voice_bridge:interactive-1" {
		t.Fatalf("child env = %q", got)
	}
}

func TestSetCallerChannelEnv_KeepsParentEnv(t *testing.T) {
	t.Setenv("PICOCLAW_TEST_PARENT", "kept")
	ctx := WithToolContext(context.Background(), "telegram", "123")
	cmd := exec.Command("true")
	setCallerChannelEnv(ctx, cmd)
	env := strings.Join(cmd.Env, "\n")
	for _, want := range []string{"PICOCLAW_TEST_PARENT=kept", "PICOCLAW_CHANNEL=telegram", "PICOCLAW_CHAT_ID=123"} {
		if !strings.Contains(env, want) {
			t.Fatalf("missing %q in child env", want)
		}
	}
}

func TestSetCallerChannelEnv_NoChannelLeavesEnvAlone(t *testing.T) {
	cmd := exec.Command("true")
	setCallerChannelEnv(context.Background(), cmd)
	if cmd.Env != nil {
		t.Fatalf("expected inherited env (nil), got %d entries", len(cmd.Env))
	}
}
