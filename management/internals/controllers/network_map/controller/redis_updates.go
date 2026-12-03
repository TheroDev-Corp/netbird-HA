package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	log "github.com/sirupsen/logrus"

	"github.com/netbirdio/netbird/management/internals/controllers/network_map"
	"github.com/netbirdio/netbird/management/internals/controllers/network_map/update_channel"
	"github.com/netbirdio/netbird/management/server/types"
	"github.com/netbirdio/netbird/shared/management/status"
)

const (
	mapUpdateChannel = "netbird:ha:v1:management:network-map"
	mapRedisTimeout  = 3 * time.Second
	mapPollInterval  = 5 * time.Second
)

type mapUpdateEvent struct {
	Source     string             `json:"source"`
	Account    string             `json:"account"`
	Peers      []string           `json:"peers,omitempty"`
	Reason     types.UpdateReason `json:"reason,omitempty"`
	Disconnect bool               `json:"disconnect,omitempty"`
}

type localMapSession struct {
	accountID  string
	generation int64
	initialMap uint64
	dnsFwdPort int64
	updates    chan *network_map.UpdateMessage
}

type redisMapUpdates struct {
	client     *redis.Client
	instance   string
	updates    *update_channel.PeersUpdateManager
	subscribed atomic.Bool
	sessions   sync.Map // peer ID -> *localMapSession
}

func (r *redisMapUpdates) marker() string {
	return mapUpdateChannel + ":" + r.instance
}

func (r *redisMapUpdates) subscribe(ctx context.Context) (*redis.PubSub, error) {
	ctx, cancel := context.WithTimeout(ctx, mapRedisTimeout)
	defer cancel()
	subscription := r.client.Subscribe(ctx, mapUpdateChannel, r.marker())
	for {
		result, err := subscription.Receive(ctx)
		if err != nil {
			_ = subscription.Close()
			return nil, err
		}
		if ack, ok := result.(*redis.Subscription); ok && ack.Kind == "subscribe" && ack.Count == 2 {
			r.subscribed.Store(true)
			return subscription, nil
		}
	}
}

// StartRedisUpdates starts fan-out for committed changes. Redis is the fast
// path and PostgreSQL serials reconcile updates missed during disconnection.
func (c *Controller) StartRedisUpdates(ctx context.Context, address string) (func(), error) {
	options, err := redis.ParseURL(address)
	if err != nil {
		return nil, fmt.Errorf("invalid Management HA cache URL")
	}
	updates, ok := c.peersUpdateManager.(*update_channel.PeersUpdateManager)
	if !ok {
		return nil, fmt.Errorf("Management HA requires session-aware update channels")
	}
	r := &redisMapUpdates{client: redis.NewClient(options), instance: uuid.NewString(), updates: updates}
	ctx, cancel := context.WithCancel(ctx)
	stop := func() {
		cancel()
		_ = r.client.Close()
	}
	subscription, err := r.subscribe(ctx)
	if err != nil {
		stop()
		return nil, fmt.Errorf("subscribe to network map updates: %w", err)
	}

	c.ha.Store(r)
	ticker := time.NewTicker(mapPollInterval)
	go func() {
		defer ticker.Stop()
		c.runRedisUpdates(ctx, r, subscription, ticker.C)
	}()
	return stop, nil
}

// RedisReady checks that this instance has its own update subscription.
func (c *Controller) RedisReady(ctx context.Context) bool {
	r := c.ha.Load()
	if r == nil || !r.subscribed.Load() {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, mapRedisTimeout)
	defer cancel()
	counts, err := r.client.PubSubNumSub(ctx, mapUpdateChannel, r.marker()).Result()
	return err == nil && counts[mapUpdateChannel] > 0 && counts[r.marker()] == 1
}

func (c *Controller) TrackHASyncSession(accountID, peerID string, generation int64, initialMap uint64, dnsFwdPort int64, updates chan *network_map.UpdateMessage) {
	if r := c.ha.Load(); r != nil {
		r.sessions.Store(peerID, &localMapSession{accountID, generation, initialMap, dnsFwdPort, updates})
	}
}

func (c *Controller) invalidateHASessions(ctx context.Context, r *redisMapUpdates, accountID string, peerIDs []string) {
	if len(peerIDs) == 0 {
		return
	}
	c.reconcileMapAccount(ctx, r, accountID, r.accountSessions(accountID, peerIDs), false)
	c.publishMapUpdate(ctx, mapUpdateEvent{Account: accountID, Peers: peerIDs, Disconnect: true})
}

func (c *Controller) publishMapUpdate(ctx context.Context, event mapUpdateEvent) {
	r := c.ha.Load()
	if r == nil {
		return
	}
	event.Source = r.instance
	data, err := json.Marshal(event)
	if err != nil {
		log.WithContext(ctx).WithError(err).Error("encode network map update")
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mapRedisTimeout)
	defer cancel()
	if err := r.client.Publish(ctx, mapUpdateChannel, data).Err(); err != nil {
		log.WithContext(ctx).WithError(err).Warn("publish network map update")
	}
}

func (c *Controller) runRedisUpdates(ctx context.Context, r *redisMapUpdates, subscription *redis.PubSub, poll <-chan time.Time) {
	events := subscription.ChannelWithSubscriptions(redis.WithChannelSize(128))
	defer func() {
		r.subscribed.Store(false)
		if subscription != nil {
			_ = subscription.Close()
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case event, open := <-events:
			if !open {
				r.subscribed.Store(false)
				_ = subscription.Close()
				subscription, events = nil, nil
				continue
			}
			switch event := event.(type) {
			case *redis.Message:
				if event.Channel == mapUpdateChannel {
					c.receiveMapUpdate(ctx, r, event.Payload)
				}
			case *redis.Subscription:
				// These acknowledgements are for this connection, including
				// after an automatic reconnect by go-redis.
				r.subscribed.Store(event.Kind == "subscribe" && event.Count == 2)
			}
		case <-poll:
			c.reconcileMapUpdates(ctx, r)
			if subscription == nil {
				var err error
				subscription, err = r.subscribe(ctx)
				if err != nil {
					log.WithContext(ctx).WithError(err).Warn("resubscribe to network map updates")
				} else {
					events = subscription.ChannelWithSubscriptions(redis.WithChannelSize(128))
				}
			}
		}
	}
}

func (c *Controller) receiveMapUpdate(ctx context.Context, r *redisMapUpdates, data string) {
	var event mapUpdateEvent
	if err := json.Unmarshal([]byte(data), &event); err != nil || event.Source == r.instance || event.Account == "" {
		return
	}
	if event.Disconnect {
		if len(event.Peers) != 0 {
			c.reconcileMapAccount(ctx, r, event.Account, r.accountSessions(event.Account, event.Peers), false)
		}
		return
	}
	if !r.hasAccount(event.Account) {
		return
	}

	var err error
	if len(event.Peers) == 0 {
		err = c.updateLocalAccountPeers(ctx, event.Account, event.Reason)
	} else {
		err = c.updateLocalAffectedPeers(ctx, event.Account, event.Peers, event.Reason)
	}
	if err != nil {
		log.WithContext(ctx).WithError(err).WithField("account", event.Account).Warn("apply replicated network map update")
	}
}

func (r *redisMapUpdates) accountSessions(accountID string, peerIDs []string) map[string]*localMapSession {
	sessions := make(map[string]*localMapSession)
	for _, peerID := range peerIDs {
		if value, ok := r.sessions.Load(peerID); ok {
			session := value.(*localMapSession)
			if session.accountID == accountID {
				sessions[peerID] = session
			}
		}
	}
	return sessions
}

func (r *redisMapUpdates) hasAccount(accountID string) bool {
	found := false
	r.sessions.Range(func(_, value any) bool {
		found = value.(*localMapSession).accountID == accountID
		return !found
	})
	return found
}

func (c *Controller) reconcileMapUpdates(ctx context.Context, r *redisMapUpdates) {
	accounts := make(map[string]map[string]*localMapSession)
	r.sessions.Range(func(key, value any) bool {
		peerID, session := key.(string), value.(*localMapSession)
		if _, _, active := r.updates.HAPendingMap(peerID, session.updates); !active {
			r.sessions.CompareAndDelete(peerID, session)
			return true
		}
		if accounts[session.accountID] == nil {
			accounts[session.accountID] = make(map[string]*localMapSession)
		}
		accounts[session.accountID][peerID] = session
		return true
	})
	for id, sessions := range accounts {
		c.reconcileMapAccount(ctx, r, id, sessions, true)
	}
}

func (c *Controller) reconcileMapAccount(ctx context.Context, r *redisMapUpdates, accountID string, sessions map[string]*localMapSession, refresh bool) {
	if len(sessions) == 0 {
		return
	}
	ids := make([]string, 0, len(sessions))
	for id := range sessions {
		ids = append(ids, id)
	}
	// Read the serial first. A concurrent change can then only make a fetched map
	// newer; it cannot lead us to checkpoint an old snapshot at the new serial.
	network, err := c.repo.GetAccountNetwork(ctx, accountID)
	accountDeleted := false
	if err != nil {
		storeError, ok := status.FromError(err)
		accountDeleted = ok && storeError.Type() == status.NotFound
		if !accountDeleted {
			log.WithContext(ctx).WithError(err).WithField("account", accountID).Warn("read network serial")
			return
		}
	}
	peers, err := c.repo.GetPeersByIDs(ctx, accountID, ids)
	if err != nil {
		log.WithContext(ctx).WithError(err).WithField("account", accountID).Warn("read Management HA sessions")
		return
	}

	var stale []string
	for id, session := range sessions {
		queuedMap, queued, active := r.updates.HAPendingMap(id, session.updates)
		if !active {
			continue
		}
		serial := max(session.initialMap, queuedMap)
		if network != nil {
			serial = max(serial, network.CurrentSerial())
		}
		peer := peers[id]
		switch {
		case accountDeleted || peer == nil:
			r.updates.TerminateHAChannel(ctx, id, session.updates, emptyPeerMap(serial, session.dnsFwdPort, network_map.MessageTypeTerminal))
		case peer.Status != nil && peer.Status.LoginExpired &&
			(peer.Status.SessionStartedAt == session.generation ||
				(!peer.Status.Connected && peer.Status.SessionStartedAt == session.generation+1)):
			// ReleasePeerConnection advances the expired stream's token by one
			// and detaches it. A later real Sync owns a different generation.
			r.updates.TerminateHAChannel(ctx, id, session.updates, emptyPeerMap(serial, session.dnsFwdPort, network_map.MessageTypeTerminal))
		case peer.Status == nil || peer.Status.SessionStartedAt != session.generation:
			r.updates.TerminateHAChannel(ctx, id, session.updates, nil)
		case refresh && (!queued || queuedMap < network.CurrentSerial()):
			stale = append(stale, id)
		}
	}
	if len(stale) == 0 {
		return
	}
	if err := c.updateLocalAffectedPeers(ctx, accountID, stale, types.UpdateReason{Operation: types.UpdateOperationRefresh}); err != nil {
		log.WithContext(ctx).WithError(err).WithField("account", accountID).Warn("reconcile network map")
	}
}
