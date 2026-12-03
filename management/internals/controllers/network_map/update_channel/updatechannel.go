package update_channel

import (
	"context"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"

	"github.com/netbirdio/netbird/management/internals/controllers/network_map"
	"github.com/netbirdio/netbird/management/server/telemetry"
)

const channelBufferSize = 100

type PeersUpdateManager struct {
	// peerChannels is an update channel indexed by Peer.ID
	peerChannels map[string]chan *network_map.UpdateMessage
	haChannels   map[string]*haChannel
	// channelsMux keeps the mutex to access peerChannels
	channelsMux *sync.RWMutex
	// metrics provides method to collect application metrics
	metrics telemetry.AppMetrics
}

type haChannel struct {
	serial uint64
	queued bool
}

var _ network_map.PeersUpdateManager = (*PeersUpdateManager)(nil)

// NewPeersUpdateManager returns a new instance of PeersUpdateManager
func NewPeersUpdateManager(metrics telemetry.AppMetrics) *PeersUpdateManager {
	return &PeersUpdateManager{
		peerChannels: make(map[string]chan *network_map.UpdateMessage),
		haChannels:   make(map[string]*haChannel),
		channelsMux:  &sync.RWMutex{},
		metrics:      metrics,
	}
}

// SendUpdate sends update message to the peer's channel
func (p *PeersUpdateManager) SendUpdate(ctx context.Context, peerID string, update *network_map.UpdateMessage) {
	start := time.Now()
	var found, dropped bool

	p.channelsMux.RLock()
	if p.haChannels[peerID] != nil {
		p.channelsMux.RUnlock()
		p.channelsMux.Lock()
		defer p.channelsMux.Unlock()
	} else {
		defer p.channelsMux.RUnlock()
	}
	defer func() {
		if p.metrics != nil {
			p.metrics.UpdateChannelMetrics().CountSendUpdateDuration(time.Since(start), found, dropped)
		}
	}()

	channel, found := p.peerChannels[peerID]
	if !found {
		return
	}
	ha := p.haChannels[peerID]
	var serial uint64
	var carriesMap bool
	if ha != nil {
		serial, carriesMap = syncMapSerial(update)
		if carriesMap && ha.queued && serial < ha.serial {
			return
		}
	}
	select {
	case channel <- update:
		if ha != nil && carriesMap {
			ha.serial, ha.queued = serial, true
		}
	default:
		dropped = true
		log.WithContext(ctx).Warnf("updates channel for peer %s is full", peerID)
		if ha != nil {
			// Reconnect for a fresh map if this stream cannot keep up.
			p.terminateHAChannel(ctx, peerID, channel, nil)
		}
	}
}

func syncMapSerial(update *network_map.UpdateMessage) (uint64, bool) {
	if networkMap := update.Update.GetNetworkMap(); networkMap != nil {
		return networkMap.GetSerial(), true
	}
	if full := update.Update.GetNetworkMapEnvelope().GetFull(); full != nil {
		return full.GetSerial(), true
	}
	return 0, false
}

// CreateChannel creates a go channel for a given peer used to deliver updates relevant to the peer.
func (p *PeersUpdateManager) CreateChannel(ctx context.Context, peerID string) chan *network_map.UpdateMessage {
	return p.createChannel(ctx, peerID, nil)
}

func (p *PeersUpdateManager) CreateHAChannel(ctx context.Context, peerID string) chan *network_map.UpdateMessage {
	return p.createChannel(ctx, peerID, &haChannel{})
}

func (p *PeersUpdateManager) createChannel(ctx context.Context, peerID string, ha *haChannel) chan *network_map.UpdateMessage {
	start := time.Now()

	closed := false

	p.channelsMux.Lock()
	defer func() {
		p.channelsMux.Unlock()
		if p.metrics != nil {
			p.metrics.UpdateChannelMetrics().CountCreateChannelDuration(time.Since(start), closed)
		}
	}()

	if channel, ok := p.peerChannels[peerID]; ok {
		closed = true
		delete(p.peerChannels, peerID)
		close(channel)
	}
	// mbragin: todo shouldn't it be more? or configurable?
	channel := make(chan *network_map.UpdateMessage, channelBufferSize)
	p.peerChannels[peerID] = channel
	delete(p.haChannels, peerID)
	if ha != nil {
		p.haChannels[peerID] = ha
	}

	log.WithContext(ctx).Debugf("opened updates channel for a peer %s", peerID)

	return channel
}

func (p *PeersUpdateManager) closeChannel(ctx context.Context, peerID string) {
	if channel, ok := p.peerChannels[peerID]; ok {
		delete(p.peerChannels, peerID)
		delete(p.haChannels, peerID)
		close(channel)

		log.WithContext(ctx).Debugf("closed updates channel of a peer %s", peerID)
		return
	}

	log.WithContext(ctx).Debugf("closing updates channel: peer %s has no channel", peerID)
}

// CloseChannels closes updates channel for each given peer
func (p *PeersUpdateManager) CloseChannels(ctx context.Context, peerIDs []string) {
	start := time.Now()

	p.channelsMux.Lock()
	defer func() {
		p.channelsMux.Unlock()
		if p.metrics != nil {
			p.metrics.UpdateChannelMetrics().CountCloseChannelsDuration(time.Since(start), len(peerIDs))
		}
	}()

	for _, id := range peerIDs {
		p.closeChannel(ctx, id)
	}
}

// CloseChannel closes updates channel of a given peer
func (p *PeersUpdateManager) CloseChannel(ctx context.Context, peerID string) {
	start := time.Now()

	p.channelsMux.Lock()
	defer func() {
		p.channelsMux.Unlock()
		if p.metrics != nil {
			p.metrics.UpdateChannelMetrics().CountCloseChannelDuration(time.Since(start))
		}
	}()

	p.closeChannel(ctx, peerID)
}

// CloseSessionChannel closes the peer's updates channel only while it is still session's channel.
// It returns false when a newer stream has registered a different channel, which the stale
// session must leave to its new owner. A nil session belongs to a stream that failed before
// registering its own channel; it is the newest session and closes any channel still registered.
func (p *PeersUpdateManager) CloseSessionChannel(ctx context.Context, peerID string, session chan *network_map.UpdateMessage) bool {
	start := time.Now()

	p.channelsMux.Lock()
	defer func() {
		p.channelsMux.Unlock()
		if p.metrics != nil {
			p.metrics.UpdateChannelMetrics().CountCloseChannelDuration(time.Since(start))
		}
	}()

	if channel, ok := p.peerChannels[peerID]; ok && session != nil && channel != session {
		log.WithContext(ctx).Debugf("skipped closing updates channel: peer %s is owned by a newer session", peerID)
		return false
	}

	p.closeChannel(ctx, peerID)
	return true
}

// HAPendingMap reports the latest map queued for this exact stream.
func (p *PeersUpdateManager) HAPendingMap(peerID string, session chan *network_map.UpdateMessage) (serial uint64, queued, active bool) {
	p.channelsMux.RLock()
	defer p.channelsMux.RUnlock()
	ha := p.haChannels[peerID]
	if ha == nil || p.peerChannels[peerID] != session {
		return 0, false, false
	}
	return ha.serial, ha.queued, true
}

func (p *PeersUpdateManager) TerminateHAChannel(ctx context.Context, peerID string, session chan *network_map.UpdateMessage, terminal *network_map.UpdateMessage) {
	p.channelsMux.Lock()
	defer p.channelsMux.Unlock()
	if p.peerChannels[peerID] == session && p.haChannels[peerID] != nil {
		p.terminateHAChannel(ctx, peerID, session, terminal)
	}
}

func (p *PeersUpdateManager) terminateHAChannel(ctx context.Context, peerID string, session chan *network_map.UpdateMessage, terminal *network_map.UpdateMessage) {
	for len(session) > 0 {
		select {
		case <-session:
		default:
		}
	}
	if terminal != nil {
		session <- terminal
	}
	p.closeChannel(ctx, peerID)
}

// GetAllConnectedPeers returns a copy of the connected peers map
func (p *PeersUpdateManager) GetAllConnectedPeers() map[string]struct{} {
	start := time.Now()

	p.channelsMux.RLock()

	m := make(map[string]struct{})

	defer func() {
		p.channelsMux.RUnlock()
		if p.metrics != nil {
			p.metrics.UpdateChannelMetrics().CountGetAllConnectedPeersDuration(time.Since(start), len(m))
		}
	}()

	for ID := range p.peerChannels {
		m[ID] = struct{}{}
	}

	return m
}

// HasChannel returns true if peers has channel in update manager, otherwise false
func (p *PeersUpdateManager) HasChannel(peerID string) bool {
	start := time.Now()

	p.channelsMux.RLock()

	defer func() {
		p.channelsMux.RUnlock()
		if p.metrics != nil {
			p.metrics.UpdateChannelMetrics().CountHasChannelDuration(time.Since(start))
		}
	}()

	_, ok := p.peerChannels[peerID]

	return ok
}

func (p *PeersUpdateManager) CountStreams() int {
	p.channelsMux.RLock()
	defer p.channelsMux.RUnlock()
	return len(p.peerChannels)
}
