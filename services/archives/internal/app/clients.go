package app

import (
	"net/http"
	"time"

	"memoryplanet/archives/internal/config"
	"memoryplanet/platform/identityclient"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type Clients struct {
	Identity        *identityclient.Client
	Memories, Media servicehttp.RPC
	Stream          *http.Client
	owned           []*http.Client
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
		tls, err := identitytls.Client(cfg.TLS, workload)
		if err != nil {
			return servicehttp.RPC{}, err
		}
		client := servicehttp.Client(tls)
		clients.owned = append(clients.owned, client)
		return servicehttp.RPC{HTTP: client, Endpoint: endpoint, Budget: 8 * time.Second, MaxResponse: 20 << 20}, nil
	}
	identity, err := open("identity", cfg.IdentityURL)
	if err != nil {
		return nil, err
	}
	clients.Identity = &identityclient.Client{RPC: identity, Audience: "archives"}
	if clients.Memories, err = open("memories", cfg.MemoriesURL); err != nil {
		return nil, err
	}
	if clients.Media, err = open("media", cfg.MediaURL); err != nil {
		return nil, err
	}
	streamTLS, err := identitytls.Client(cfg.TLS, "media")
	if err != nil {
		return nil, err
	}
	// The header budget starts after writing a request body. Long archive
	// uploads/downloads retain their caller's bounded transfer context.
	clients.Stream = servicehttp.ClientWithHeaderTimeout(streamTLS, 10*time.Second)
	clients.owned = append(clients.owned, clients.Stream)
	complete = true
	return clients, nil
}

func (c *Clients) Close() {
	for _, client := range c.owned {
		client.CloseIdleConnections()
	}
}
