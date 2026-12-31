// Package providertest holds the test-only side of the provider Seam.
//
// It has the Fake Adapter, the scripted and the real-shell guest, simulated
// clouds that check every request against the vendor OpenAPI slice, a faulty
// transport, and the shared Conformance suite. Only _test files import it.
package providertest
