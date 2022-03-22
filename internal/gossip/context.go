package gossip

import "context"

type contextKey int

const (
	peerKey contextKey = iota
)

func WithPeer(ctx context.Context, v string) context.Context {
	return context.WithValue(ctx, peerKey, v)
}

func PeerFromContext(ctx context.Context) string {
	if v := ctx.Value(peerKey); v != nil {
		return v.(string)
	}

	return ""
}
