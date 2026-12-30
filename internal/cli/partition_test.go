package cli

import (
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
)

func TestConsumePartition(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, "a", "b"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	addrs := c.ListenAddrs()
	for _, topic := range []string{"a", "b"} {
		for _, p := range []string{"0", "1", "2"} {
			in := topic + p + "-first\n" + topic + p + "-second\n"
			if _, _, err := runCLI(t, addrs, in, "produce", "-t", topic, "-p", p); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, tc := range []struct {
		args string
		want []string
	}{
		{"-t a -p 1 --from-beginning -n 2", []string{"a1-first", "a1-second"}},
		{"-t a -p 1 -o 1 -n 1", []string{"a1-second"}},
		{"-t a -t b -p 2 --from-beginning -n 4", []string{"a2-first", "a2-second", "b2-first", "b2-second"}},
		{"-t a -t b -p 2 -o 1 -n 2", []string{"a2-second", "b2-second"}},
	} {
		out, _, err := runCLI(t, addrs, "", append([]string{"consume"}, strings.Fields(tc.args)...)...)
		if err != nil {
			t.Fatalf("%s: %v", tc.args, err)
		}
		got := strings.Fields(out)
		if len(got) != len(tc.want) {
			t.Fatalf("%s: got %q", tc.args, got)
		}
		for _, w := range tc.want {
			if !strings.Contains(out, w+"\n") {
				t.Errorf("%s: %q is missing from %q", tc.args, w, got)
			}
		}
	}
	for args, want := range map[string]string{
		"-t a -o 1":           "--offset requires --partition",
		"-t a -p 1 -o -5":     "cannot be negative",
		"-t a -p 1 -G g":      "cannot be combined with --group",
		"-t a -p 1 -o 0 -G g": "cannot be combined with --group",
	} {
		if _, _, err := runCLI(t, addrs, "", append([]string{"consume"}, strings.Fields(args)...)...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v", args, err)
		}
	}
}

func TestConsumeMissingPartition(t *testing.T) {
	// Automatic creation is on, and the check must not trigger it.
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.AllowAutoTopicCreation(), kfake.SeedTopics(3, "a"), kfake.SeedTopics(1, "b"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	addrs := c.ListenAddrs()
	for args, want := range map[string]string{
		"-t a -p 3 --from-beginning": `topic "a" has no partition 3, the last one is 2`,
		"-t a -p 9 -o 0":             `topic "a" has no partition 9, the last one is 2`,
		"-t a -t b -t c -p 1":        `topic "b" has no partition 1, the last one is 0; topic "c" not found`,
	} {
		if out, _, err := runCLI(t, addrs, "", append([]string{"consume"}, strings.Fields(args)...)...); err == nil || err.Error() != want || out != "" {
			t.Errorf("%s: output %q, error %v", args, out, err)
		}
	}
	if out, _, err := runCLI(t, addrs, "", "topics", "list"); err != nil || strings.Contains(out, "c ") {
		t.Fatalf("%q %v", out, err)
	}
}
