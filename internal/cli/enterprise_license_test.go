// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package cli_test

import (
	"context"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/cli"
	"github.com/redpanda-data/connect/v4/internal/license"
)

func TestStartupLicense(t *testing.T) {
	// InitEnterpriseCLI exits the process on failure.
	if os.Getenv("TEST_CONNECT_STARTUP") == "1" {
		license.RequiredAtStartup = "true"
		cli.InitEnterpriseCLI("connect", "test", "now", statusTestSchema(t), service.CLIOptSetArgs(flag.Args()...))
		return
	}

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "redpanda_agents.yaml"), []byte("agents: {}\n"), 0o600))
	pipeline := filepath.Join(dir, "pipeline.yaml")
	require.NoError(t, os.WriteFile(pipeline, []byte("input: {stdin: {}}\noutput: {stdout: {}}\n"), 0o600))
	t.Setenv("TEST_CONNECT_STARTUP", "1")
	t.Setenv("REDPANDA_LICENSE", "")
	t.Setenv("REDPANDA_LICENSE_FILEPATH", filepath.Join(dir, "missing.license"))

	// An invalid secrets provider must never be initialized before the license check.
	for _, tc := range []struct {
		name     string
		args     []string
		wantExit int
	}{
		{"default", []string{"--secrets", "invalid:"}, 1},
		{"run", []string{"run", "--secrets", "invalid:"}, 1},
		{"streams", []string{"streams", "--secrets", "invalid:"}, 1},
		{"mcp", []string{"mcp-server", "--secrets", "invalid:"}, 1},
		{"empty agents", []string{"agent", "run", dir}, 1},
		{"malformed", []string{"run", "--redpanda-license", "invalid", pipeline}, 1},
		{"lint", []string{"lint", pipeline}, 0},
		{"version", []string{"--version"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], append([]string{"-test.run=^TestStartupLicense$", "--", "connect"}, tc.args...)...)
			out, err := cmd.CombinedOutput()
			if tc.wantExit == 0 {
				require.NoError(t, err, "%s", out)
				return
			}
			var exitErr *exec.ExitError
			require.ErrorAs(t, err, &exitErr, "%s", out)
			require.Equal(t, tc.wantExit, exitErr.ExitCode(), "%s", out)
			require.Contains(t, string(out), "refusing to start")
		})
	}
}
