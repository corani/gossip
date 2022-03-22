package gossip

import (
	"context"
	"log"
	"net/http"

	cloudevents "github.com/cloudevents/sdk-go/v2"
)

const (
	eventJoin  = "gossip.join"
	eventLeave = "gossip.leave"
)

const CookieInstance = "X-Vsystem-Instance-Name"

func NewInstanceCookie(v string) *http.Cookie {
	return &http.Cookie{
		Name:  CookieInstance,
		Value: v,
	}
}

type Action string

const (
	ActionRemove Action = "remove"
	ActionAdd    Action = "add"
)

type transport struct{}

func (t *transport) RoundTrip(r *http.Request) (*http.Response, error) {
	if v := PeerFromContext(r.Context()); v != "" {
		r.AddCookie(NewInstanceCookie(v))
	}

	return http.DefaultTransport.RoundTrip(r)
}

func newCeClient(target string) (cloudevents.Client, error) {
	p, err := cloudevents.NewHTTP(
		cloudevents.WithTarget(target),
		cloudevents.WithRoundTripper(&transport{}),
	)
	if err != nil {
		return nil, err
	}

	return cloudevents.NewClient(p,
		cloudevents.WithTimeNow(),
		cloudevents.WithUUIDs(),
	)
}

func eventOk() (*cloudevents.Event, error) {
	res := cloudevents.NewEvent()
	res.SetType("example.status")
	res.SetSource("https://github.com/corani/gossip/cmd/instance")
	res.SetData(cloudevents.ApplicationJSON, PayloadStatus{
		Status: "ok",
	})

	return &res, nil
}

type handlerFunc func(context.Context, cloudevents.Event) (*cloudevents.Event, error)

type Listener func(action Action, peer string)

type Gossip struct {
	http.Handler
	client    cloudevents.Client
	routes    map[string]handlerFunc
	peers     map[string]string
	name      string
	listeners []Listener
}

func New(ctx context.Context, name, target string) *Gossip {
	client, err := newCeClient(target)
	if err != nil {
		log.Fatalf("create ce client: %v", err)
	}

	g := &Gossip{
		routes: make(map[string]handlerFunc),
		peers:  make(map[string]string),
		client: client,
		name:   name,
	}

	p, err := cloudevents.NewHTTP()
	if err != nil {
		log.Fatalf("failed to create protocol: %v", err)
	}

	g.Handler, err = cloudevents.NewHTTPReceiveHandler(ctx, p, g.Dispatch)
	if err != nil {
		log.Fatalf("failed to create handler: %v", err)
	}

	return g
}

func (g *Gossip) AddListener(listener Listener) {
	g.listeners = append(g.listeners, listener)
}

func (g *Gossip) HandleFunc(kind string, fn handlerFunc) {
	g.routes[kind] = fn
}

func (g *Gossip) Notify(ctx context.Context, req cloudevents.Event) {
	req.SetSource("https://github.com/corani/gossip/cmd/instance")

	for k := range g.peers {
		_, err := g.client.Request(WithPeer(ctx, k), req)
		if cloudevents.IsUndelivered(err) {
			log.Printf("failed to send event to %s: %v", k, err)
		}
	}
}

func (g *Gossip) Send(ctx context.Context, peer string, req cloudevents.Event) (*cloudevents.Event, error) {
	req.SetSource("https://github.com/corani/gossip/cmd/instance")

	return g.client.Request(WithPeer(ctx, peer), req)
}

func (g *Gossip) SendAll(ctx context.Context, req cloudevents.Event, fn func(*cloudevents.Event, error)) {
	req.SetSource("https://github.com/corani/gossip/cmd/instance")

	for k := range g.peers {
		fn(g.client.Request(WithPeer(ctx, k), req))
	}
}

func (g *Gossip) Join(ctx context.Context) {
	req := cloudevents.NewEvent()
	req.SetType(eventJoin)
	req.SetData(cloudevents.ApplicationJSON, PayloadGossip{
		Instance: g.name,
	})

	g.Notify(ctx, req)
}

func (g *Gossip) Leave(ctx context.Context) {
	req := cloudevents.NewEvent()
	req.SetType(eventLeave)
	req.SetData(cloudevents.ApplicationJSON, PayloadGossip{
		Instance: g.name,
	})

	g.Notify(ctx, req)
}

func (g *Gossip) UpdatePeers(ctx context.Context, list []string) {
	for _, v := range list {
		g.AddPeer(ctx, v)
	}

	var remove []string

	for k := range g.peers {
		found := false

		for _, v := range list {
			if k == v {
				found = true
			}
		}

		if !found {
			remove = append(remove, k)
		}
	}

	for _, v := range remove {
		g.RemovePeer(ctx, v)
	}
}

func (g *Gossip) AddPeer(ctx context.Context, key string) {
	if _, ok := g.peers[key]; !ok && key != g.name {
		log.Printf("instance %s: add peer %s", g.name, key)

		g.peers[key] = key

		for _, fn := range g.listeners {
			fn("add", key)
		}
	}
}

func (g *Gossip) RemovePeer(ctx context.Context, key string) {
	if _, ok := g.peers[key]; ok && key != g.name {
		log.Printf("instance %s: remove peer %s", g.name, key)

		delete(g.peers, key)

		for _, fn := range g.listeners {
			fn("remove", key)
		}
	}
}

func (g *Gossip) Dispatch(ctx context.Context, event cloudevents.Event) (*cloudevents.Event, error) {
	switch event.Type() {
	case eventJoin:
		return g.handleJoin(ctx, event)
	case eventLeave:
		return g.handleLeave(ctx, event)
	default:
		if handler, ok := g.routes[event.Type()]; ok {
			return handler(ctx, event)
		}
	}

	log.Printf("no handler for event: %v", event.Type())

	return nil, nil
}

func (g *Gossip) handleJoin(ctx context.Context, req cloudevents.Event) (*cloudevents.Event, error) {
	var data PayloadGossip

	if err := req.DataAs(&data); err == nil {
		g.AddPeer(ctx, data.Instance)
	}

	return eventOk()
}

func (g *Gossip) handleLeave(ctx context.Context, req cloudevents.Event) (*cloudevents.Event, error) {
	var data PayloadGossip

	if err := req.DataAs(&data); err == nil {
		g.RemovePeer(ctx, data.Instance)
	}

	return eventOk()
}
