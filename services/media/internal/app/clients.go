package app

import (
	"net/http"

	"memoryplanet/media/internal/config"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/identityclient"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/servicehttp"
)

type Clients struct {
	Identity *identityclient.Client
	Memories upload.HTTPMemories
	Archives servicehttp.RPC
	Journal  privacysink.Client
	owned    []*http.Client
}

func OpenClients(cfg config.Config) (*Clients, error) {
	clients := &Clients{}
	complete := false
	defer func() {
		if !complete {
			clients.Close()
		}
	}()
	open := func(workload, endpoint string) (servicehttp.RPC, error) {
		tlsConfig, err := identitytls.Client(cfg.TLS, workload)
		if err != nil {
			return servicehttp.RPC{}, err
		}
		client := servicehttp.Client(tlsConfig)
		clients.owned = append(clients.owned, client)
		return servicehttp.RPC{HTTP: client, Endpoint: endpoint}, nil
	}
	identity, err := open("identity", cfg.IdentityURL)
	if err != nil {
		return nil, err
	}
	clients.Identity = &identityclient.Client{Audience: "media", RPC: identity}
	memories, err := open("memories", cfg.MemoriesURL)
	if err != nil {
		return nil, err
	}
	clients.Memories = upload.HTTPMemories{RPC: memories}
	if clients.Archives, err = open("archives", cfg.ArchivesURL); err != nil {
		return nil, err
	}
	journal, err := open("privacy-journal", cfg.JournalURL)
	if err != nil {
		return nil, err
	}
	clients.Journal = privacysink.Client{HTTP: journal.HTTP, Endpoint: journal.Endpoint}
	complete = true
	return clients, nil
}

func (c *Clients) Close() {
	for _, client := range c.owned {
		client.CloseIdleConnections()
	}
}
