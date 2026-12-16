package main

import (
	"flag"
	"reflect"
	"testing"
	"time"
)

func TestKernelArgv(t *testing.T) {
	tests := []struct {
		name    string
		kernel  string
		rest    []string
		want    []string
		wantErr bool
	}{
		{"explicit argv wins", "/k/agy_acp_server.par", []string{"/x/kernel", "--flag"}, []string{"/x/kernel", "--flag"}, false},
		{"par gets uid flag", "/k/agy_acp_server.par", nil, []string{"/k/agy_acp_server.par", "--uid="}, false},
		{"plain binary", " /k/agy-acp-server ", nil, []string{"/k/agy-acp-server"}, false},
		{"nothing configured", "", nil, nil, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := kernelArgv(tt.kernel, tt.rest)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestResolveDisabledTools(t *testing.T) {
	parse := func(args ...string) (*flag.FlagSet, listFlag) {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		var l listFlag
		fs.Var(&l, "disabled-tools", "")
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		return fs, l
	}
	fs, l := parse()
	if got := resolveDisabledTools(fs, l); !reflect.DeepEqual(got, defaultDisabledTools) {
		t.Errorf("default: %v", got)
	}
	t.Setenv("AGY_ACP_MUZZLE_DISABLED_TOOLS", "")
	if got := resolveDisabledTools(fs, l); len(got) != 0 {
		t.Errorf("env set empty: %v", got)
	}
	t.Setenv("AGY_ACP_MUZZLE_DISABLED_TOOLS", "schedule, run_command")
	if got := resolveDisabledTools(fs, l); !reflect.DeepEqual(got, listFlag{"schedule", "run_command"}) {
		t.Errorf("env: %v", got)
	}
	fs, l = parse("--disabled-tools", "generate_image")
	if got := resolveDisabledTools(fs, l); !reflect.DeepEqual(got, listFlag{"generate_image"}) {
		t.Errorf("flag over env: %v", got)
	}
}

func TestResolveAdditionalDirs(t *testing.T) {
	parse := func(args ...string) (*flag.FlagSet, listFlag) {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		var l listFlag
		fs.Var(&l, "additional-dirs", "")
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		return fs, l
	}
	fs, l := parse()
	if got := resolveAdditionalDirs(fs, l); len(got) != 0 {
		t.Errorf("default: %v", got)
	}
	t.Setenv("AGY_ACP_MUZZLE_ADDITIONAL_DIRS", "/workspaces, /data/paseo")
	if got := resolveAdditionalDirs(fs, l); !reflect.DeepEqual(got, listFlag{"/workspaces", "/data/paseo"}) {
		t.Errorf("env: %v", got)
	}
	fs, l = parse("--additional-dirs", "/tmp/only")
	if got := resolveAdditionalDirs(fs, l); !reflect.DeepEqual(got, listFlag{"/tmp/only"}) {
		t.Errorf("flag over env: %v", got)
	}
	fs, l = parse("--additional-dirs", "")
	if got := resolveAdditionalDirs(fs, l); len(got) != 0 {
		t.Errorf("empty flag over env: %v", got)
	}
}

func TestConversationFlags(t *testing.T) {
	parse := func(args ...string) (time.Duration, int64, error, error) {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		ret, maxBytes, retErr, maxErr := registerConversationFlags(fs)
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		return *ret, *maxBytes, retErr, maxErr
	}

	// Clean defaults.
	t.Setenv("AGY_ACP_MUZZLE_CONVERSATION_RETENTION", "")
	t.Setenv("AGY_ACP_MUZZLE_CONVERSATION_MAX_BYTES", "")
	ret, maxB, retErr, maxErr := parse()
	if ret != 48*time.Hour || maxB != 0 || retErr != nil || maxErr != nil {
		t.Fatalf("defaults = (%v, %d, %v, %v)", ret, maxB, retErr, maxErr)
	}

	// Valid env vars.
	t.Setenv("AGY_ACP_MUZZLE_CONVERSATION_RETENTION", "12h")
	t.Setenv("AGY_ACP_MUZZLE_CONVERSATION_MAX_BYTES", "1048576")
	ret, maxB, retErr, maxErr = parse()
	if ret != 12*time.Hour || maxB != 1048576 || retErr != nil || maxErr != nil {
		t.Fatalf("env = (%v, %d, %v, %v)", ret, maxB, retErr, maxErr)
	}

	// Zero disables retention.
	t.Setenv("AGY_ACP_MUZZLE_CONVERSATION_RETENTION", "0")
	ret, _, retErr, _ = parse()
	if ret != 0 || retErr != nil {
		t.Fatalf("env 0 = (%v, %v)", ret, retErr)
	}

	// Flag overrides env.
	t.Setenv("AGY_ACP_MUZZLE_CONVERSATION_RETENTION", "12h")
	t.Setenv("AGY_ACP_MUZZLE_CONVERSATION_MAX_BYTES", "1048576")
	ret, maxB, retErr, maxErr = parse("--conversation-retention", "0s", "--conversation-max-bytes", "2048")
	if ret != 0 || maxB != 2048 || retErr != nil || maxErr != nil {
		t.Fatalf("flags = (%v, %d, %v, %v)", ret, maxB, retErr, maxErr)
	}

	// Malformed env vars report parse errors while falling back to defaults.
	t.Setenv("AGY_ACP_MUZZLE_CONVERSATION_RETENTION", "not-a-duration")
	t.Setenv("AGY_ACP_MUZZLE_CONVERSATION_MAX_BYTES", "not-an-int")
	ret, maxB, retErr, maxErr = parse()
	if ret != 48*time.Hour || maxB != 0 || retErr == nil || maxErr == nil {
		t.Fatalf("malformed = (%v, %d, %v, %v)", ret, maxB, retErr, maxErr)
	}
}

func TestKernelKeyIncludesSchemaVersion(t *testing.T) {
	p := t.TempDir() + "/kernel"
	writeFile(t, p, "bin")
	k, err := kernelKey(p, "open")
	if err != nil {
		t.Fatal(err)
	}
	wantPrefix := cacheSchemaVersion + "|open|"
	if len(k) <= len(wantPrefix) || k[:len(wantPrefix)] != wantPrefix {
		t.Fatalf("kernelKey = %q, want prefix %q", k, wantPrefix)
	}
}
