//go:build integration

package chart_test

import (
	"bytes"
	"io"
	"os/exec"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

type renderedDoc struct {
	Kind     string `yaml:"kind"`
	Metadata struct {
		Name string `yaml:"name"`
	} `yaml:"metadata"`
	Data map[string]string `yaml:"data"`
	Spec struct {
		Template struct {
			Metadata struct {
				Annotations map[string]string `yaml:"annotations"`
			} `yaml:"metadata"`
			Spec struct {
				Containers []struct {
					Name  string   `yaml:"name"`
					Args  []string `yaml:"args"`
					Ports []struct {
						Name          string `yaml:"name"`
						ContainerPort int    `yaml:"containerPort"`
					} `yaml:"ports"`
				} `yaml:"containers"`
			} `yaml:"spec"`
		} `yaml:"template"`
	} `yaml:"spec"`
}

func renderChart(t *testing.T, extraArgs ...string) map[string]renderedDoc {
	t.Helper()
	args := append([]string{
		"template", "nb-ha", "../../../charts/netbird-ha",
		"-f", "../helm-values.yaml",
	}, extraArgs...)
	cmd := exec.Command("helm", args...)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "helm template failed: %s", string(out))

	docs := make(map[string]renderedDoc)
	dec := yaml.NewDecoder(bytes.NewReader(out))
	for {
		var doc renderedDoc
		err := dec.Decode(&doc)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		if doc.Kind != "" && doc.Metadata.Name != "" {
			docs[doc.Kind+"/"+doc.Metadata.Name] = doc
		}
	}
	return docs
}

func findMetricsPort(t *testing.T, doc renderedDoc, containerName string) int {
	t.Helper()
	for _, c := range doc.Spec.Template.Spec.Containers {
		if c.Name != containerName {
			continue
		}
		for _, p := range c.Ports {
			if p.Name == "metrics" {
				return p.ContainerPort
			}
		}
		require.Failf(t, "missing metrics port", "container %q in %s/%s has no metrics port", containerName, doc.Kind, doc.Metadata.Name)
	}
	require.Failf(t, "missing container", "container %q not found in %s/%s", containerName, doc.Kind, doc.Metadata.Name)
	return 0
}

func findContainerArgs(t *testing.T, doc renderedDoc, containerName string) []string {
	t.Helper()
	for _, c := range doc.Spec.Template.Spec.Containers {
		if c.Name == containerName {
			return c.Args
		}
	}
	require.Failf(t, "missing container", "container %q not found in %s/%s", containerName, doc.Kind, doc.Metadata.Name)
	return nil
}

func TestRenderedMetricsAnnotationsAndPorts(t *testing.T) {
	workloads := []struct {
		key       string
		container string
	}{
		{"StatefulSet/nb-ha-management", "management"},
		{"Deployment/nb-ha-signal", "signal"},
		{"StatefulSet/nb-ha-relay", "relay"},
	}

	t.Run("default enabled on 9090", func(t *testing.T) {
		docs := renderChart(t)
		for _, w := range workloads {
			doc, ok := docs[w.key]
			require.True(t, ok, "missing %s", w.key)
			ann := doc.Spec.Template.Metadata.Annotations
			require.Equal(t, "true", ann["prometheus.io/scrape"], w.key)
			require.Equal(t, "9090", ann["prometheus.io/port"], w.key)
			require.Equal(t, "/metrics", ann["prometheus.io/path"], w.key)
			require.Equal(t, 9090, findMetricsPort(t, doc, w.container), w.key)
		}
		mgmt := docs["StatefulSet/nb-ha-management"]
		require.NotEmpty(t, mgmt.Spec.Template.Metadata.Annotations["checksum/config"])

		cm, ok := docs["ConfigMap/nb-ha-management"]
		require.True(t, ok)
		require.Contains(t, cm.Data["config.yaml"], "metricsPort: 9090")

		signalArgs := findContainerArgs(t, docs["Deployment/nb-ha-signal"], "signal")
		require.Contains(t, signalArgs, "--metrics-port")
		require.Contains(t, signalArgs, "9090")

		relayArgs := findContainerArgs(t, docs["StatefulSet/nb-ha-relay"], "relay")
		require.NotEmpty(t, relayArgs)
		require.Contains(t, relayArgs[0], "--metrics-port 9090")
	})

	t.Run("custom port 9191", func(t *testing.T) {
		const port = 9191
		portStr := strconv.Itoa(port)
		docs := renderChart(t, "--set", "metrics.port="+portStr)
		for _, w := range workloads {
			doc, ok := docs[w.key]
			require.True(t, ok, "missing %s", w.key)
			ann := doc.Spec.Template.Metadata.Annotations
			require.Equal(t, "true", ann["prometheus.io/scrape"], w.key)
			require.Equal(t, portStr, ann["prometheus.io/port"], w.key)
			require.Equal(t, "/metrics", ann["prometheus.io/path"], w.key)
			require.Equal(t, port, findMetricsPort(t, doc, w.container), w.key)
		}
		cm := docs["ConfigMap/nb-ha-management"]
		require.Contains(t, cm.Data["config.yaml"], "metricsPort: "+portStr)

		signalArgs := findContainerArgs(t, docs["Deployment/nb-ha-signal"], "signal")
		require.Contains(t, signalArgs, "--metrics-port")
		require.Contains(t, signalArgs, portStr)

		relayArgs := findContainerArgs(t, docs["StatefulSet/nb-ha-relay"], "relay")
		require.NotEmpty(t, relayArgs)
		require.Contains(t, relayArgs[0], "--metrics-port "+portStr)
	})

	t.Run("disabled omits prometheus annotations and keeps containerPort", func(t *testing.T) {
		docs := renderChart(t, "--set", "metrics.enabled=false")
		for _, w := range workloads {
			doc, ok := docs[w.key]
			require.True(t, ok, "missing %s", w.key)
			ann := doc.Spec.Template.Metadata.Annotations
			require.NotContains(t, ann, "prometheus.io/scrape", w.key)
			require.NotContains(t, ann, "prometheus.io/port", w.key)
			require.NotContains(t, ann, "prometheus.io/path", w.key)
			require.Equal(t, 9090, findMetricsPort(t, doc, w.container), w.key)
		}
		mgmt := docs["StatefulSet/nb-ha-management"]
		require.NotEmpty(t, mgmt.Spec.Template.Metadata.Annotations["checksum/config"])
	})

	t.Run("custom podAnnotations and singleton redis", func(t *testing.T) {
		docs := renderChart(t,
			"-f", "../../../charts/netbird-ha/values-singleton.yaml",
			"--set", "relay.instances={}",
			"--set", "relay.instances[0].publicURL=rel://nb-ha-relay-0.netbird-ha-lab.svc.cluster.local:33080",
			"--set", "relay.instances[0].stunURI=stun:nb-ha-relay-0.netbird-ha-lab.svc.cluster.local:3478",
			"--set-string", "management.podAnnotations.custom/role=mgmt",
			"--set-string", "management.podAnnotations.checksum/config=override",
			"--set-string", "signal.podAnnotations.custom/role=signal",
			"--set-string", "relay.podAnnotations.custom/role=relay",
			"--set-string", "redis.podAnnotations.custom/role=redis",
		)

		mgmtAnn := docs["StatefulSet/nb-ha-management"].Spec.Template.Metadata.Annotations
		require.Equal(t, "mgmt", mgmtAnn["custom/role"])
		require.NotEqual(t, "override", mgmtAnn["checksum/config"])
		require.NotEmpty(t, mgmtAnn["checksum/config"])
		require.Equal(t, "true", mgmtAnn["prometheus.io/scrape"])

		signalAnn := docs["Deployment/nb-ha-signal"].Spec.Template.Metadata.Annotations
		require.Equal(t, "signal", signalAnn["custom/role"])
		require.Equal(t, "true", signalAnn["prometheus.io/scrape"])

		relayAnn := docs["StatefulSet/nb-ha-relay"].Spec.Template.Metadata.Annotations
		require.Equal(t, "relay", relayAnn["custom/role"])
		require.Equal(t, "true", relayAnn["prometheus.io/scrape"])

		redis, ok := docs["StatefulSet/nb-ha-redis"]
		require.True(t, ok, "missing StatefulSet/nb-ha-redis")
		redisAnn := redis.Spec.Template.Metadata.Annotations
		require.Equal(t, "redis", redisAnn["custom/role"])
		require.NotContains(t, redisAnn, "prometheus.io/scrape")
		require.NotContains(t, redisAnn, "prometheus.io/port")
		require.NotContains(t, redisAnn, "prometheus.io/path")
	})
}
