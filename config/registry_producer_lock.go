package config

import _ "embed"

// RegistryProducerRuntimeLock is compiled from the same reviewed dependency
// lock as the Health checkout. The producer does not accept a runtime override.
//
//go:embed runtime-dependencies.json
var registryProducerRuntimeLock string

func RegistryProducerRuntimeLock() string { return registryProducerRuntimeLock }
