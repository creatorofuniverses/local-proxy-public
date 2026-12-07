package deploy

import (
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestEnricherIsSeparateAndUsesProxyImageWithoutPublishedPorts(t *testing.T) {
	raw, err := os.ReadFile("compose.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Services map[string]struct {
			Image   string   `yaml:"image"`
			Command []string `yaml:"command"`
			Ports   []string `yaml:"ports"`
		}
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	proxy, ok := doc.Services["proxy"]
	if !ok {
		t.Fatal("proxy service missing")
	}
	enricher, ok := doc.Services["enricher"]
	if !ok {
		t.Fatal("enricher service missing")
	}
	if proxy.Image == "" || enricher.Image != proxy.Image {
		t.Errorf("proxy/enricher images = %q/%q, want the same explicit image", proxy.Image, enricher.Image)
	}
	wantCommand := []string{"enrich", "--config", "/etc/proxy/config.yaml"}
	if len(enricher.Command) != len(wantCommand) {
		t.Fatalf("enricher command = %v", enricher.Command)
	}
	for i := range wantCommand {
		if enricher.Command[i] != wantCommand[i] {
			t.Errorf("enricher command = %v, want %v", enricher.Command, wantCommand)
			break
		}
	}
	if len(enricher.Ports) != 0 {
		t.Errorf("enricher publishes ports: %v", enricher.Ports)
	}
}

type composeDoc struct {
	Services map[string]struct {
		Image   string   `yaml:"image"`
		Ports   []string `yaml:"ports"`
		Volumes []string `yaml:"volumes"`
	}
	Volumes  map[string]struct{ Name string } `yaml:"volumes"`
	Networks map[string]struct{ Name string } `yaml:"networks"`
}

func loadCompose(t *testing.T, path string) composeDoc {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var c composeDoc
	if err := yaml.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestViewerComposeReusesDashboards(t *testing.T) {
	viewer, main := loadCompose(t, "viewer/compose.yaml"), loadCompose(t, "compose.yaml")

	pg, ok := viewer.Services["postgres"]
	if !ok {
		t.Fatal("viewer postgres service missing")
	}
	graf, ok := viewer.Services["grafana"]
	if !ok {
		t.Fatal("viewer grafana service missing")
	}
	if !strings.HasPrefix(pg.Image, "postgres:17") {
		t.Errorf("viewer postgres image = %q, want major 17", pg.Image)
	}
	for name, ports := range map[string][]string{"postgres": pg.Ports, "grafana": graf.Ports} {
		if len(ports) == 0 {
			t.Errorf("%s publishes no ports", name)
		}
		for _, p := range ports {
			if !strings.HasPrefix(p, "127.0.0.1:") {
				t.Errorf("%s port %q is not loopback-only", name, p)
			}
		}
	}
	for _, want := range []string{"../grafana/dashboards:", "../grafana/provisioning:"} {
		found := false
		for _, v := range graf.Volumes {
			if strings.HasPrefix(v, want) {
				found = true
				if !strings.Contains(v, ":ro") {
					t.Errorf("grafana mount %q is not read-only", v)
				}
			}
		}
		if !found {
			t.Errorf("grafana volumes %v lack %s", graf.Volumes, want)
		}
	}

	used := map[string]bool{}
	for k, v := range main.Volumes {
		used[k], used[v.Name] = true, true
	}
	for k, v := range viewer.Volumes {
		if used[k] || (v.Name != "" && used[v.Name]) {
			t.Errorf("viewer volume %q (%q) is shared with the main stack", k, v.Name)
		}
	}
	usedNet := map[string]bool{}
	for k, v := range main.Networks {
		usedNet[k], usedNet[v.Name] = true, true
	}
	for k, v := range viewer.Networks {
		if usedNet[k] || (v.Name != "" && usedNet[v.Name]) {
			t.Errorf("viewer network %q is shared with the main stack", k)
		}
	}
}

// TestProxyAndEnricherMountCertsDir: the enricher loads the same config.yaml
// as the proxy, so a provider ca_file under /etc/proxy/certs must be readable
// in both containers, with a shared (z) SELinux label.
func TestProxyAndEnricherMountCertsDir(t *testing.T) {
	c := loadCompose(t, "compose.yaml")
	// Lowercase z: a shared SELinux label, because both services mount these
	// paths (uppercase Z would make each container relabel them for itself).
	for _, name := range []string{"proxy", "enricher"} {
		for _, want := range []string{"./certs:/etc/proxy/certs:ro,z", "./config.yaml:/etc/proxy/config.yaml:ro,z"} {
			svc, ok := c.Services[name]
			if !ok {
				t.Fatalf("service %q missing", name)
			}
			found := false
			for _, v := range svc.Volumes {
				if v == want {
					found = true
				}
			}
			if !found {
				t.Errorf("%s volumes = %v, want %q", name, svc.Volumes, want)
			}
		}
	}
}
