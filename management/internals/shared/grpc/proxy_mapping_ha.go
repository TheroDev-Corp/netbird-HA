package grpc

import (
	"context"
	"fmt"
	"sync"

	"time"

	"github.com/redis/go-redis/v9"
	log "github.com/sirupsen/logrus"
	gproto "google.golang.org/protobuf/proto"

	"github.com/netbirdio/netbird/shared/management/proto"
)

const mappingChannel = "netbird:ha:v1:management:proxy-mappings"

type redisMappingUpdates struct {
	client         *redis.Client
	sessionCurrent func(context.Context, string, string) (bool, error)
}

// StartMappingUpdates subscribes this replica to changes in the proxy configuration.
func (s *ProxyServiceServer) StartMappingUpdates(ctx context.Context, address string, sessionCurrent func(context.Context, string, string) (bool, error)) (func(), error) {
	opts, err := redis.ParseURL(address)
	if err != nil {
		return nil, fmt.Errorf("invalid Management HA cache URL")
	}
	ctx, cancel := context.WithCancel(ctx)
	u := &redisMappingUpdates{client: redis.NewClient(opts), sessionCurrent: sessionCurrent}
	sub := u.client.Subscribe(ctx, mappingChannel)
	ready, stopReady := context.WithTimeout(ctx, 3*time.Second)
	_, err = sub.Receive(ready)
	stopReady()
	if err != nil {
		cancel()
		_ = sub.Close()
		_ = u.client.Close()
		return nil, fmt.Errorf("subscribe to proxy mappings: %w", err)
	}
	s.mappingUpdates.Store(u)
	done := make(chan struct{})
	go func() {
		defer close(done)
		events := sub.Channel()
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-events:
				if !ok {
					return
				}
				s.connectedProxies.Range(func(_, value any) bool {
					conn := value.(*proxyConnection)
					if msg.Payload == "cluster:" || msg.Payload == "cluster:"+conn.address || msg.Payload == "session:"+conn.proxyID {
						select {
						case conn.refreshMappings <- struct{}{}:
						default:
						}
					}
					return true
				})
			}
		}
	}()
	return sync.OnceFunc(func() {
		cancel()
		_ = sub.Close()
		<-done
		_ = u.client.Close()
	}), nil
}

func (u *redisMappingUpdates) notify(ctx context.Context, notification string) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := u.client.Publish(ctx, mappingChannel, notification).Err(); err != nil {
		log.WithContext(ctx).WithError(err).Warn("publish proxy mapping invalidation")
	}
}

// The snapshot sender adds one-time tokens in place. Keep token-free copies for comparison.
func indexMappings(mappings []*proto.ProxyMapping) map[string]*proto.ProxyMapping {
	out := make(map[string]*proto.ProxyMapping, len(mappings))
	for _, m := range mappings {
		out[m.Id] = gproto.CloneOf(m)
	}
	return out
}

func (s *ProxyServiceServer) sendMappingChanges(conn *proxyConnection) error {
	// A periodic read also repairs a missed notification or a crash between commit and publish.
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-conn.ctx.Done():
			return nil
		case <-conn.refreshMappings:
		case <-ticker.C:
		}
		mappings, err := s.snapshotServiceMappings(conn.ctx, conn)
		if err != nil {
			return err
		}
		next := indexMappings(mappings)
		for id, old := range conn.sentMappings {
			current := next[id]
			if current == nil || old.Domain != current.Domain {
				removed := gproto.CloneOf(old)
				removed.Type = proto.ProxyMappingUpdateType_UPDATE_TYPE_REMOVED
				if err := conn.sendResponse(&proto.GetMappingUpdateResponse{Mapping: []*proto.ProxyMapping{removed}}); err != nil {
					return err
				}
			}
		}
		for _, current := range mappings {
			old := conn.sentMappings[current.Id]
			if gproto.Equal(old, current) {
				continue
			}
			if old != nil && old.Domain == current.Domain {
				current.Type = proto.ProxyMappingUpdateType_UPDATE_TYPE_MODIFIED
			}
			token, err := s.tokenStore.GenerateToken(current.AccountId, current.Id, s.proxyTokenTTL())
			if err != nil {
				return fmt.Errorf("generate proxy mapping token: %w", err)
			}
			current.AuthToken = token
			if err := conn.sendResponse(&proto.GetMappingUpdateResponse{Mapping: []*proto.ProxyMapping{current}}); err != nil {
				return err
			}
		}
		conn.sentMappings = next
	}
}
