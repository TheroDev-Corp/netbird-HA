//go:build integration

package chart_test

import (
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestRenderedMCPDiscoveryRoutes(t *testing.T) {
	type backend struct {
		Name string
		Port int
	}
	type route struct {
		Match    string
		Services []backend
	}
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			cmd := exec.Command("helm", "template", "nb-ha", "../../../charts/netbird-ha",
				"-f", "../helm-values.yaml", "--show-only", "templates/ingressroute.yaml",
				"--set", "traefik.enabled=true", "--set", "management.publicURL=https://management.example",
				"--set", "management.enableMCP="+strconv.FormatBool(enabled))
			out, err := cmd.Output()
			require.NoError(t, err)
			var ingress struct {
				Spec struct{ Routes []route }
			}
			require.NoError(t, yaml.Unmarshal(out, &ingress))
			require.NotEmpty(t, ingress.Spec.Routes, "the chart must render its routing table")
			var matches []string
			for _, rule := range ingress.Spec.Routes {
				if strings.Contains(rule.Match, "/.well-known") {
					require.Equal(t, []backend{{"nb-ha-management", 8080}}, rule.Services, "discovery backend")
					matches = append(matches, rule.Match)
				}
			}
			if !enabled {
				require.Empty(t, matches, "MCP discovery is disabled")
				return
			}
			var expected []string
			for _, path := range []string{
				"/.well-known/oauth-protected-resource/api/mcp",
				"/.well-known/oauth-authorization-server/api/mcp/auth",
				"/.well-known/openid-configuration/api/mcp/auth",
			} {
				expected = append(expected, fmt.Sprintf("Host(`management.example`) && Path(`%s`)", path))
			}
			require.ElementsMatch(t, expected, matches, "route only the three complete discovery paths")
		})
	}
}
