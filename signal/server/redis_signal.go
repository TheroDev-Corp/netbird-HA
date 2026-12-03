package server

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	gproto "google.golang.org/protobuf/proto"

	"github.com/netbirdio/netbird/shared/signal/proto"
	"github.com/netbirdio/netbird/signal/peer"
)

const (
	signalRedisAddress = "NB_SIGNAL_REDIS_ADDRESS"
	signalLeaseTTL     = 45 * time.Second
	signalLeaseRefresh = 10 * time.Second
	signalRedisTimeout = 3 * time.Second
	signalPeerPrefix   = "netbird:ha:v1:signal:peer:"
	signalInboxPrefix  = "netbird:ha:v1:signal:inbox:"
)

// Register and renew only the owning session. A legacy registration may not
// replace an authenticated stream, including when both streams are on different pods.
var claimSignalLease = redis.NewScript(`
local current = redis.call('GET', KEYS[1])
if current and string.sub(current, 1, 1) == '1' and string.sub(ARGV[1], 1, 1) == '0' then
	return 0
end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
return 1
`)

var renewSignalLease = redis.NewScript(`
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('PEXPIRE', KEYS[1], ARGV[2])
`)

var releaseSignalLease = redis.NewScript(`
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('DEL', KEYS[1])
`)

type redisSignal struct {
	client   *redis.Client
	instance string
	ctx      context.Context
	stop     context.CancelFunc
	inbox    *redis.PubSub
	mu       sync.Mutex
	sessions sync.Map // *peer.Peer -> string
}

func startRedisSignal(ctx context.Context, address string, receive func(*redisSignal, context.Context, string, *proto.EncryptedMessage)) (*redisSignal, error) {
	options, err := redis.ParseURL(address)
	if err != nil {
		return nil, fmt.Errorf("invalid %s URL", signalRedisAddress)
	}
	ctx, cancel := context.WithCancel(ctx)
	r := &redisSignal{
		client: redis.NewClient(options), instance: uuid.NewString(),
		ctx: ctx, stop: cancel,
	}
	initCtx, done := context.WithTimeout(ctx, signalRedisTimeout)
	defer done()
	r.inbox = r.client.Subscribe(initCtx, signalInboxPrefix+r.instance)
	if _, err := r.inbox.Receive(initCtx); err != nil {
		r.close()
		return nil, fmt.Errorf("subscribe to Signal inbox: %w", err)
	}

	messages := r.inbox.Channel(redis.WithChannelSize(128))
	for range 4 {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case event, open := <-messages:
					if !open {
						return
					}
					lease, payload, ok := strings.Cut(event.Payload, "\n")
					if !ok {
						continue
					}
					msg := new(proto.EncryptedMessage)
					if gproto.Unmarshal([]byte(payload), msg) == nil {
						receive(r, ctx, lease, msg)
					}
				}
			}
		}()
	}
	return r, nil
}

// Ready reports whether this instance still has its Redis inbox subscription.
func (s *Server) Ready(ctx context.Context) bool {
	if s.ha == nil {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, signalRedisTimeout)
	defer cancel()
	channel := signalInboxPrefix + s.ha.instance
	subs, err := s.ha.client.PubSubNumSub(ctx, channel).Result()
	return err == nil && subs[channel] == 1
}

func (r *redisSignal) close() {
	r.stop()
	_ = r.inbox.Close()
	_ = r.client.Close()
}

func signalPeerKey(id string) string {
	return fmt.Sprintf("%s%x", signalPeerPrefix, sha256.Sum256([]byte(id)))
}

func (r *redisSignal) lease(ctx context.Context, id string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, signalRedisTimeout)
	defer cancel()
	lease, err := r.client.Get(ctx, signalPeerKey(id)).Result()
	if err == redis.Nil {
		return "", nil
	}
	return lease, err
}

func (r *redisSignal) register(p *peer.Peer, registry *peer.Registry) error {
	// Serialize the Redis claim and corresponding pointer change on this instance.
	r.mu.Lock()
	defer r.mu.Unlock()

	if existing, ok := registry.Get(p.Id); ok {
		if existing.Authenticated && !p.Authenticated {
			return legacyTakeoverError(p.Id)
		}
		if p.StreamID <= existing.StreamID {
			return peer.ErrPeerAlreadyRegistered
		}
	}

	auth := "0"
	if p.Authenticated {
		auth = "1"
	}
	lease := auth + ":" + r.instance + ":" + uuid.NewString()
	key := signalPeerKey(p.Id)
	ctx, cancel := context.WithTimeout(p.Stream.Context(), signalRedisTimeout)
	defer cancel()
	accepted, err := claimSignalLease.Run(ctx, r.client, []string{key}, lease, signalLeaseTTL.Milliseconds()).Int()
	if err != nil {
		return status.Error(codes.Unavailable, "Signal session store unavailable")
	}
	if accepted == 0 {
		return legacyTakeoverError(p.Id)
	}
	r.sessions.Store(p, lease)
	if err := registry.Register(p); err != nil {
		r.release(p)
		return err
	}
	go r.maintain(p, key, lease)
	return nil
}

func (r *redisSignal) maintain(p *peer.Peer, key, lease string) {
	ticker := time.NewTicker(signalLeaseRefresh)
	defer ticker.Stop()
	// A temporary Redis error does not immediately tear down a stream, but
	// serving it past the last known lease expiry would permit two owners.
	expires := time.Now().Add(signalLeaseTTL)
	for {
		select {
		case <-r.ctx.Done():
			p.Cancel()
			return
		case <-p.Stream.Context().Done():
			return
		case <-ticker.C:
			if _, attached := r.sessions.Load(p); !attached {
				return
			}
			ctx, done := context.WithTimeout(r.ctx, signalRedisTimeout)
			now := time.Now()
			renewed, err := renewSignalLease.Run(ctx, r.client, []string{key}, lease, signalLeaseTTL.Milliseconds()).Int()
			done()
			if err == nil && renewed == 1 {
				expires = now.Add(signalLeaseTTL)
				continue
			}
			if err == nil || time.Now().Add(signalLeaseRefresh).After(expires) {
				p.Cancel()
				return
			}
		}
	}
}

func (r *redisSignal) release(p *peer.Peer) {
	lease, ok := r.sessions.LoadAndDelete(p)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.ctx, signalRedisTimeout)
	defer cancel()
	if err := releaseSignalLease.Run(ctx, r.client, []string{signalPeerKey(p.Id)}, lease).Err(); err != nil && ctx.Err() == nil {
		log.WithError(err).Debug("failed to release Signal session lease")
	}
}

func (s *Server) receiveRedisSignal(r *redisSignal, ctx context.Context, lease string, msg *proto.EncryptedMessage) string {
	p, exists := s.registry.Get(msg.RemoteKey)
	if !exists {
		return labelTypeNotConnected
	}
	if localLease, ok := r.sessions.Load(p); !ok || localLease != lease {
		return labelTypeNotConnected
	}
	// A queued delivery may have been published before a cross-pod reconnect.
	current, err := r.lease(ctx, msg.RemoteKey)
	if err != nil || current != lease {
		return labelTypeNotConnected
	}
	return s.forwardToPeer(ctx, p, msg)
}

func (s *Server) sendRedisSignal(ctx context.Context, msg *proto.EncryptedMessage, authenticated bool) (*proto.EncryptedMessage, error) {
	r := s.ha
	if !authenticated {
		sender, err := r.lease(ctx, msg.Key)
		if err != nil {
			return nil, status.Error(codes.Unavailable, "Signal session store unavailable")
		}
		if strings.HasPrefix(sender, "1:") {
			return nil, legacyTakeoverError(msg.Key)
		}
	}

	lease, err := r.lease(ctx, msg.RemoteKey)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "Signal session store unavailable")
	}
	// Peers that have not registered yet will send a new offer after their
	// existing client-side retries, as in single-instance mode.
	if lease == "" {
		return &proto.EncryptedMessage{}, nil
	}
	fields := strings.SplitN(lease, ":", 3)
	if len(fields) != 3 {
		return nil, status.Error(codes.Unavailable, "invalid Signal session")
	}
	if fields[1] == r.instance {
		s.recordReceived(ctx, msg, labelRouteLocal)
		s.recordSendResult(ctx, labelRouteLocal, s.receiveRedisSignal(r, ctx, lease, msg))
		return &proto.EncryptedMessage{}, nil
	}

	s.recordReceived(ctx, msg, labelRouteRemote)
	payload, err := gproto.Marshal(msg)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid Signal message")
	}
	ctx, cancel := context.WithTimeout(ctx, signalRedisTimeout)
	defer cancel()
	count, err := r.client.Publish(ctx, signalInboxPrefix+fields[1], lease+"\n"+string(payload)).Result()
	if err != nil || count == 0 {
		s.recordSendResult(ctx, labelRouteRemote, labelTypeDispatch)
		return nil, status.Error(codes.Unavailable, "Signal stream unavailable")
	}
	return &proto.EncryptedMessage{}, nil
}
