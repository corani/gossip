package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"time"

	"github.com/gorilla/mux"
	"github.com/corani/gossip/internal/gossip"
)

type service struct {
	port   int
	name   string
	client *http.Client
	gossip *gossip.Gossip
	mutex  sync.Mutex
	keys   map[string]string
}

func (s *service) handleHello(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintf(w, "Hello from %s", s.name)
}

func (s *service) tryHandleRequest(w http.ResponseWriter, r *http.Request, id string) bool {
	for k, v := range s.keys {
		if id == k {
			log.Printf("instance %s: key %s is handled by instance %s", s.name, k, v)

			if v != s.name {
				http.SetCookie(w, gossip.NewInstanceCookie(v))
				http.Redirect(w, r, "/app/example"+r.RequestURI, http.StatusFound)

				return true
			} else {
				fmt.Fprintf(w, "Handled by %s", s.name)

				return true
			}
		}
	}

	return false
}

func (s *service) handleRequest(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)

	if s.tryHandleRequest(w, r, vars["id"]) {
		return
	}

	// NOTE(daniel): key wasn't found in any instance
	s.updateKeys(r.Context())

	if s.tryHandleRequest(w, r, vars["id"]) {
		return
	}

	// TODO(daniel): this should be directed to the instance with the least number of keys.
	log.Printf("instance %s: no-one is handling key %s yet", s.name, vars["id"])
	s.keys[vars["id"]] = s.name
	fmt.Fprintf(w, "Handled by %s", s.name)
}

func (s *service) removePeer(peer string) {
	var remove []string

	for k, v := range s.keys {
		if v == peer {
			remove = append(remove, k)
		}
	}

	log.Printf("instance %v: remove %d keys for instance %v", s.name, len(remove), peer)

	for _, v := range remove {
		delete(s.keys, v)
	}
}

func (s *service) serve(ctx context.Context) {
	s.gossip.HandleFunc(eventList, s.handleListRequest)
	s.gossip.AddListener(func(action gossip.Action, peer string) {
		if action == gossip.ActionRemove {
			s.removePeer(peer)
		}
	})

	router := mux.NewRouter()
	router.HandleFunc("/hello", s.handleHello)
	router.HandleFunc("/key/{id}/{action}", s.handleRequest)
	router.Handle("/events", s.gossip)

	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", s.port),
		Handler: router,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	log.Printf("instance %s started", s.name)

	<-ctx.Done()

	log.Printf("instance %s stopping", s.name)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	s.gossip.Leave(ctx)

	if err := srv.Shutdown(ctx); err != nil {
		log.Fatalf("instance %s failed to shutdown: %v", s.name, err)
	}

	log.Printf("instance %s stopped", s.name)
}

func (s *service) monitorPeers(ctx context.Context) {
	// NOTE(daniel): prime the list.
	s.updatePeers(ctx)
	s.gossip.Join(ctx)

	ticker := time.NewTicker(10 * time.Second)

	for {
		select {
		case <-ctx.Done():
			log.Printf("instance %s stops looking for peers", s.name)

			return
		case <-ticker.C:
			s.updatePeers(ctx)
		}
	}
}

func (s *service) updatePeers(ctx context.Context) {
	s.gossip.UpdatePeers(ctx, s.requestPeers(ctx))
}

func (s *service) requestPeers(ctx context.Context) []string {
	var list []string

	log.Printf("instance %s is looking for peers", s.name)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost:11000/podlister/example", nil)
	if err != nil {
		log.Printf("create monitor request: %v", err)
		return nil
	}

	res, err := s.client.Do(req)
	if err != nil {
		log.Printf("do monitor request: %v", err)
		return nil
	}

	defer res.Body.Close()
	json.NewDecoder(res.Body).Decode(&list)

	return list
}

func main() {
	var (
		port int
		name string
	)

	flag.IntVar(&port, "port", 0, "port number")
	flag.StringVar(&name, "name", "", "instance name")
	flag.Parse()

	if port == 0 {
		log.Fatalln("invalid port")
	}

	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt)

	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		sc := <-c
		log.Printf("received syscall: %v", sc)
		cancel()
	}()

	srv := &service{
		port:   port,
		name:   name,
		client: &http.Client{},
		gossip: gossip.New(ctx, name, "http://localhost:11000/app/example/events"),
		mutex:  sync.Mutex{},
		keys:   make(map[string]string),
	}

	go srv.monitorPeers(ctx)

	srv.serve(ctx)
}
