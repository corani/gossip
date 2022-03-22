package gossip

type PayloadList struct {
	Instance string   `json:"instance"`
	Keys     []string `json:"keys"`
}

type PayloadStatus struct {
	Status string `json:"status"`
}

type PayloadGossip struct {
	Instance string `json:"instance"`
}
