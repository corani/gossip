package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"sync"

	"github.com/gorilla/mux"
)

type instance struct {
	port int
	cmd  *exec.Cmd
}

type service struct {
	client    *http.Client
	mutex     sync.Mutex
	instances map[string]instance
	maxPort   int
}

func newService() *service {
	s := &service{
		client: &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		mutex:     sync.Mutex{},
		instances: make(map[string]instance),
		maxPort:   11000,
	}

	s.scale("out")

	return s
}

func (s *service) scale(direction string) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	switch direction {
	case "in":
		if len(s.instances) > 1 {
			for k, v := range s.instances {
				log.Printf("terminating instance: %s", k)

				if err := v.cmd.Process.Signal(os.Interrupt); err != nil {
					log.Printf("failed to send signal: %v", err)
				}

				break
			}
		}
	case "out":
		s.maxPort++

		i := instance{
			port: s.maxPort,
		}

		name := fmt.Sprintf("example-%d", i.port)

		i.cmd = exec.Command("bin/instance",
			"-port", fmt.Sprint(i.port),
			"-name", name,
		)

		i.cmd.Stderr = os.Stderr
		i.cmd.Stdout = os.Stdout

		log.Printf("starting instance: %s", name)

		if err := i.cmd.Start(); err != nil {
			return err
		}

		if i.cmd.Process == nil {
			return fmt.Errorf("failed to start")
		}

		log.Printf("started instance: %s (pid=%v)", name, i.cmd.Process.Pid)

		go func() {
			if err := i.cmd.Wait(); err != nil {
				log.Printf("instance %s terminated: %v", name, err)
			}

			s.mutex.Lock()
			defer s.mutex.Unlock()

			delete(s.instances, name)
		}()

		s.instances[name] = i
	}

	return nil
}

func (s *service) route(w http.ResponseWriter, r *http.Request, url string) error {
	req, err := http.NewRequestWithContext(r.Context(), r.Method, url, r.Body)
	if err != nil {
		return err
	}

	req.Header = r.Header.Clone()

	res, err := s.client.Do(req)
	if err != nil {
		return err
	}

	log.Printf("received response: %v", res.StatusCode)

	// NOTE(daniel): copy response headers.
	for hk, hvs := range res.Header {
		w.Header()[hk] = hvs
	}

	w.WriteHeader(res.StatusCode)

	defer res.Body.Close()

	if _, err := io.Copy(w, res.Body); err != nil {
		log.Printf("- failed to write body: %v", err)
	}

	return nil
}

func (s *service) handleRedirect(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)

	// NOTE(daniel): route to specific instance.
	if v, err := r.Cookie("X-Vsystem-Instance-Name"); err == nil {
		for k, instance := range s.instances {
			if k == v.Value {
				url := fmt.Sprintf("http://localhost:%d/%s", instance.port, vars["trailer"])

				log.Printf("route request for %v to %v", k, url)

				s.route(w, r, url)
				if err != nil {
					w.WriteHeader(http.StatusInternalServerError)
					fmt.Fprintf(w, err.Error())
				}

				return
			}
		}
	}

	// NOTE(daniel): redirect to "random" instance.
	for k := range s.instances {
		log.Printf("redirect request to %s", k)

		http.SetCookie(w, &http.Cookie{
			Name:  "X-Vsystem-Instance-Name",
			Value: k,
		})

		break
	}

	http.Redirect(w, r, r.RequestURI, http.StatusFound)
}

func (s *service) handleLister(w http.ResponseWriter, r *http.Request) {
	var list []string

	for k := range s.instances {
		list = append(list, k)
	}

	json.NewEncoder(w).Encode(list)
}

func (s *service) handleScale(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)

	if v, ok := vars["trailer"]; ok {
		log.Printf("try to scale %v", v)

		if v == "in" || v == "out" {
			s.scale(v)

			fmt.Fprintf(w, "ok")

			return
		}
	}

	w.WriteHeader(http.StatusBadRequest)
	fmt.Fprintf(w, "bad request")
}

func main() {
	s := newService()

	router := mux.NewRouter()
	router.HandleFunc("/app/example/{trailer:.*}", s.handleRedirect)
	router.HandleFunc("/podlister/example", s.handleLister)
	router.HandleFunc("/scale/{trailer:.*}", s.handleScale)

	log.Println("starting router on http://localhost:11000/")

	if err := http.ListenAndServe(":11000", router); err != nil {
		log.Printf("listen: %v", err)
	}
}
