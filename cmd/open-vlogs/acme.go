package main

import "flag"

type autoCertOptions struct {
	hosts           []string
	email, cacheDir string
}

func (a *autoCertOptions) register(fs *flag.FlagSet) {
	fs.Func("tlsAutocertHosts", "public DNS names for automatic Let's Encrypt TLS, comma separated or repeatable", listOption(&a.hosts))
	fs.StringVar(&a.email, "tlsAutocertEmail", "", "ACME account contact email for automatic TLS")
	fs.StringVar(&a.cacheDir, "tlsAutocertCacheDir", "", "optional private directory for ACME account and certificate persistence")
}

func (a *autoCertOptions) enabled() bool {
	return len(a.hosts) != 0 || a.email != "" || a.cacheDir != ""
}
