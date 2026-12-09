package chaos

import "testing"

// TestNetemStaysOffTheHostNIC documents the packet-loss and delay harness.
// It does not call tc. Impairment belongs in an isolated network namespace,
// never on this workstation's primary interface. The case stays skipped until
// that namespace is actually provisioned.
func TestNetemStaysOffTheHostNIC(t *testing.T) {
	t.Skip("not-run: tc netem is not applied on this workstation and this test does not touch a host interface")
}
