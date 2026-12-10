package discovery_test

import (
	"strconv"
	"testing"

	"github.com/floatdrop/moq-go/pkg/relay/discovery"
	"github.com/floatdrop/moq-go/pkg/relay/discovery/discoverytest"
)

// TestMemoryStoreContract runs the contract suite on one MemoryStore, which
// every relay address shares.
func TestMemoryStoreContract(t *testing.T) {
	discoverytest.Run(t, func(t *testing.T, n int, test func(*testing.T, discoverytest.Stores)) {
		s := discovery.NewMemoryStore()
		defer s.Close()
		stores := discoverytest.Stores{Settle: func() {}}
		for i := range n {
			stores.Store = append(stores.Store, s)
			stores.Addr = append(stores.Addr, "relay-"+strconv.Itoa(i))
		}
		test(t, stores)
	})
}
