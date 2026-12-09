package app

import (
	"net/http"

	"memoryplanet/memories/internal/config"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/identityclient"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/servicehttp"
)

type Clients struct {
	Identity            *identityclient.Client
	Media               uploads.HTTPMedia
	Discovery, Archives servicehttp.RPC
	Journal             privacysink.Client
	owned               []*http.Client
}

func OpenClients(cfg config.Config) (*Clients, error) {
	c := &Clients{}
	success := false
	defer func() {
		if !success {
			c.Close()
		}
	}()
	open := func(workload, endpoint string) (servicehttp.RPC, error) {
		tlsConfig, err := identitytls.Client(cfg.TLS, workload)
		if err != nil {
			return servicehttp.RPC{}, err
		}
		client := servicehttp.Client(tlsConfig)
		c.owned = append(c.owned, client)
		return servicehttp.RPC{HTTP: client, Endpoint: endpoint}, nil
	}
	authority, err := open("identity", cfg.IdentityURL)
	if err != nil {
		return nil, err
	}
	c.Identity = &identityclient.Client{Audience: "memories", RPC: authority}
	media, err := open("media", cfg.MediaURL)
	if err != nil {
		return nil, err
	}
	c.Media = uploads.HTTPMedia{RPC: media}
	if c.Discovery, err = open("discovery", cfg.DiscoveryURL); err != nil {
		return nil, err
	}
	if c.Archives, err = open("archives", cfg.ArchivesURL); err != nil {
		return nil, err
	}
	journal, err := open("privacy-journal", cfg.JournalURL)
	if err != nil {
		return nil, err
	}
	c.Journal = privacysink.Client{HTTP: journal.HTTP, Endpoint: journal.Endpoint}
	success = true
	return c, nil
}

func (c *Clients) Close() {
	for _, client := range c.owned {
		client.CloseIdleConnections()
	}
}
