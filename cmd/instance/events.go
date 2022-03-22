package main

import (
	"context"
	"log"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/corani/gossip/internal/gossip"
)

const eventList = "example.list"

func (s *service) updateKeys(ctx context.Context) {
	s.updatePeers(ctx)

	req := cloudevents.NewEvent()
	req.SetType(eventList)
	req.SetData(cloudevents.ApplicationJSON, gossip.PayloadStatus{
		Status: "ok",
	})

	s.gossip.SendAll(ctx, req, func(res *cloudevents.Event, err error) {
		if cloudevents.IsUndelivered(err) {
			log.Printf("instance %s: handleListResponse error: %v", s.name, err)
		} else if res != nil {
			var data gossip.PayloadList

			res.DataAs(&data)

			for _, v := range data.Keys {
				s.keys[v] = data.Instance
			}
		}
	})
}

func (s *service) handleListRequest(ctx context.Context, event cloudevents.Event) (*cloudevents.Event, error) {
	list := []string{}

	for k, v := range s.keys {
		if v == s.name {
			list = append(list, k)
		}
	}

	res := cloudevents.NewEvent()
	res.SetType(eventList)
	res.SetSource("https://github.com/corani/gossip/cmd/instance")
	res.SetData(cloudevents.ApplicationJSON, gossip.PayloadList{
		Instance: s.name,
		Keys:     list,
	})

	return &res, nil
}
