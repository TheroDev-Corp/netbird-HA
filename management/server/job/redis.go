package job

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	log "github.com/sirupsen/logrus"

	"github.com/netbirdio/netbird/management/server/store"
	"github.com/netbirdio/netbird/management/server/types"
	"github.com/netbirdio/netbird/shared/management/proto"
	"github.com/netbirdio/netbird/shared/management/status"
)

const (
	jobLeaseTTL      = 45 * time.Second
	dispatchTimeout  = 10 * time.Second
	jobResultTimeout = 30 * time.Minute
	jobNamespace     = "netbird:management:jobs:"
)

type redisDelivery struct {
	client *redis.Client
	node   string
}

var errNoSubscriber = status.Errorf(status.BadRequest, "peer not connected")

type jobNotice struct {
	Account string
	Peer    string
	Job     string
	Owner   string
}

func leaseKey(account, peer string) string { return jobNamespace + "peer:" + account + ":" + peer }
func inbox(node string) string             { return jobNamespace + "inbox:" + node }
func ackKey(jobID string) string           { return jobNamespace + "ack:" + jobID }

const renewLease = "if redis.call('get',KEYS[1]) == ARGV[1] then return redis.call('pexpire',KEYS[1],ARGV[2]) end return 0"

var dropLease = redis.NewScript("if redis.call('get',KEYS[1]) == ARGV[1] then return redis.call('del',KEYS[1]) end return 0")

// StartRedisDelivery routes jobs to the authenticated stream on the owning Management instance.
func (jm *Manager) StartRedisDelivery(parent context.Context, address string) (func(), error) {
	options, err := redis.ParseURL(address)
	if err != nil {
		return nil, errors.New("invalid Redis URL for job delivery")
	}
	r := &redisDelivery{client: redis.NewClient(options), node: uuid.NewString()}
	ctx, cancel := context.WithCancel(parent)
	sub := r.client.Subscribe(ctx, inbox(r.node))
	if _, err := sub.Receive(ctx); err != nil {
		cancel()
		_ = sub.Close()
		_ = r.client.Close()
		return nil, fmt.Errorf("subscribe to job dispatches: %w", err)
	}
	if !jm.delivery.CompareAndSwap(nil, r) {
		cancel()
		_ = sub.Close()
		_ = r.client.Close()
		return nil, errors.New("job dispatch already running")
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		events := sub.Channel()
		for {
			select {
			case <-ctx.Done():
				return
			case event, ok := <-events:
				if !ok {
					return
				}
				var notice jobNotice
				if json.Unmarshal([]byte(event.Payload), &notice) != nil {
					continue
				}
				if err := jm.queueNotice(ctx, notice); err != nil && ctx.Err() == nil {
					log.WithError(err).Debug("job dispatch no longer deliverable")
				}
			}
		}
	}()
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(jobLeaseTTL / 3)
		defer ticker.Stop()
		expiry := time.NewTicker(time.Minute)
		defer expiry.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				jm.renewStreams(ctx, r)
			case now := <-expiry.C:
				if err := jm.Store.ExpirePendingPeerJobs(ctx, now.Add(-jobResultTimeout)); err != nil && ctx.Err() == nil {
					log.WithError(err).Warn("expire abandoned jobs")
				}
			}
		}
	}()
	return sync.OnceFunc(func() {
		cancel()
		_ = sub.Close()
		wg.Wait()
		jm.mu.Lock()
		for _, ch := range jm.jobChannels {
			ch.Close()
		}
		jm.mu.Unlock()
		_ = r.client.Close()
	}), nil
}

// UsesRedisDelivery reports whether job streams are coordinated across Management instances.
func (jm *Manager) UsesRedisDelivery() bool { return jm.delivery.Load() != nil }

func (jm *Manager) renewStreams(ctx context.Context, r *redisDelivery) {
	jm.mu.RLock()
	sessions := make(map[string]*Channel, len(jm.jobChannels))
	for peer, ch := range jm.jobChannels {
		sessions[peer] = ch
	}
	jm.mu.RUnlock()
	if len(sessions) == 0 {
		return
	}
	cmds := make(map[*Channel]*redis.Cmd, len(sessions))
	_, err := r.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for peer, ch := range sessions {
			cmds[ch] = pipe.Eval(ctx, renewLease, []string{leaseKey(ch.account, peer)}, ch.owner, jobLeaseTTL.Milliseconds())
		}
		return nil
	})
	if err != nil && ctx.Err() == nil {
		log.WithError(err).Warn("refresh job stream leases")
	}
	for ch, cmd := range cmds {
		n, err := cmd.Int()
		if err != nil || n == 0 {
			ch.Close()
		}
	}
}

func (jm *Manager) withPeer(ctx context.Context, account, peer string, fn func(store.Store) error) error {
	return jm.Store.ExecuteInTransaction(ctx, func(tx store.Store) error {
		if _, err := tx.GetPeerByID(ctx, store.LockingStrengthUpdate, account, peer); err != nil {
			return err
		}
		return fn(tx)
	})
}

// OpenStream replaces the job stream after the peer has authenticated.
func (jm *Manager) OpenStream(ctx context.Context, account, peer string) (*Channel, error) {
	r := jm.delivery.Load()
	if r == nil {
		return jm.CreateJobChannel(ctx, account, peer), nil
	}
	ch := NewChannel()
	ch.owner = r.node + "/" + uuid.NewString()
	ch.account = account
	ch.peer = peer
	key := leaseKey(account, peer)
	err := jm.withPeer(ctx, account, peer, func(tx store.Store) error {
		if err := tx.MarkAllPendingJobsAsFailed(ctx, account, peer, "Job stream replaced"); err != nil {
			return err
		}
		if err := r.client.Set(ctx, key, ch.owner, jobLeaseTTL).Err(); err != nil {
			return err
		}
		// Install under the same peer row lock that orders stream replacements on other replicas.
		jm.mu.Lock()
		if old := jm.jobChannels[peer]; old != nil {
			old.Close()
		}
		jm.jobChannels[peer] = ch
		jm.mu.Unlock()
		return nil
	})
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if e := dropLease.Run(cleanup, r.client, []string{key}, ch.owner).Err(); e != nil {
			log.WithError(e).Debug("release rejected job stream")
		}
		jm.mu.Lock()
		if jm.jobChannels[peer] == ch {
			delete(jm.jobChannels, peer)
		}
		jm.mu.Unlock()
		ch.Close()
		return nil, err
	}
	return ch, nil
}

// CloseStream releases only the lease and pending jobs owned by this stream.
func (jm *Manager) CloseStream(ctx context.Context, account, peer string, ch *Channel) {
	r := jm.delivery.Load()
	if r == nil {
		jm.CloseChannel(ctx, account, peer, ch)
		return
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	ch.Close()
	jm.mu.Lock()
	if jm.jobChannels[peer] == ch {
		delete(jm.jobChannels, peer)
	}
	jm.mu.Unlock()
	if err := jm.withPeer(cleanup, account, peer, func(tx store.Store) error {
		removed, err := dropLease.Run(cleanup, r.client, []string{leaseKey(account, peer)}, ch.owner).Int()
		if err != nil || removed == 0 {
			return err
		}
		return tx.MarkAllPendingJobsAsFailed(cleanup, account, peer, "Peer job stream disconnected")
	}); err != nil {
		log.WithError(err).Debug("release job stream")
	}
}

// Dispatch persists the pending job before notifying the stream owner and waits for the gRPC send.
func (jm *Manager) Dispatch(ctx context.Context, j *types.Job) error {
	r := jm.delivery.Load()
	if r == nil {
		return errors.New("distributed job delivery is unavailable")
	}
	if _, err := j.ToStreamJobRequest(); err != nil {
		return err
	}
	notice := jobNotice{Account: j.AccountID, Peer: j.PeerID, Job: j.ID}
	err := jm.withPeer(ctx, j.AccountID, j.PeerID, func(tx store.Store) error {
		owner, err := r.client.Get(ctx, leaseKey(j.AccountID, j.PeerID)).Result()
		if errors.Is(err, redis.Nil) {
			return status.Errorf(status.BadRequest, "peer not connected")
		}
		if err != nil {
			return err
		}
		notice.Owner = owner
		pending, err := tx.HasPendingPeerJob(ctx, j.AccountID, j.PeerID)
		if err != nil {
			return err
		}
		if pending {
			return status.Errorf(status.BadRequest, "peer already has pending job")
		}
		if err := tx.CreatePeerJob(ctx, j); err != nil {
			return err
		}
		return r.client.Set(ctx, ackKey(j.ID), "queued", jm.responseWait).Err()
	})
	if err != nil {
		return err
	}
	if err := r.notifyAndWait(ctx, notice); err != nil {
		return jm.resolveDispatch(ctx, r, notice, err)
	}
	return nil
}

// A lost receipt cannot prove that the peer did not receive the request.
func (jm *Manager) resolveDispatch(ctx context.Context, r *redisDelivery, n jobNotice, dispatchErr error) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), dispatchTimeout)
	defer cancel()
	var confirmed bool
	err := jm.withPeer(cleanup, n.Account, n.Peer, func(tx store.Store) error {
		job, err := tx.GetPeerJobByID(cleanup, n.Account, n.Job)
		if err != nil {
			return err
		}
		if job.HasPeerResponse() {
			confirmed = true
			return nil
		}
		receipt, err := r.client.Get(cleanup, ackKey(n.Job)).Result()
		if receipt == "sent" {
			confirmed = true
			return nil
		}
		if job.Status != types.JobStatusPending {
			return nil
		}
		switch {
		case errors.Is(err, redis.Nil):
			if errors.Is(dispatchErr, errNoSubscriber) {
				return tx.MarkPendingJobsAsFailed(cleanup, n.Account, n.Peer, n.Job, "Job stream is offline")
			}
			return nil
		case err != nil:
			return err
		case receipt == "queued":
			return tx.MarkPendingJobsAsFailed(cleanup, n.Account, n.Peer, n.Job, "Job was not dispatched")
		}
		return nil
	})
	if confirmed && err == nil {
		return nil
	}
	return fmt.Errorf("job %s: %w", n.Job, errors.Join(dispatchErr, err))
}

func (r *redisDelivery) notifyAndWait(ctx context.Context, n jobNotice) error {
	node, _, ok := strings.Cut(n.Owner, "/")
	if !ok {
		return errors.New("invalid job stream owner")
	}
	body, err := json.Marshal(n)
	if err != nil {
		return err
	}
	count, err := r.client.Publish(ctx, inbox(node), body).Result()
	if err != nil {
		return err
	}
	if count == 0 {
		return errNoSubscriber
	}
	ctx, cancel := context.WithTimeout(ctx, dispatchTimeout)
	defer cancel()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("confirm job delivery: %w", ctx.Err())
		case <-tick.C:
			receipt, err := r.client.Get(ctx, ackKey(n.Job)).Result()
			if err != nil && !errors.Is(err, redis.Nil) {
				return err
			}
			if receipt == "sent" {
				return nil
			}
		}
	}
}

func (jm *Manager) queueNotice(ctx context.Context, n jobNotice) error {
	jm.mu.RLock()
	ch := jm.jobChannels[n.Peer]
	jm.mu.RUnlock()
	if ch == nil || ch.owner != n.Owner || ch.account != n.Account {
		return errors.New("job owner changed")
	}
	j, err := jm.Store.GetPeerJobByID(ctx, n.Account, n.Job)
	if err != nil {
		return err
	}
	if j.PeerID != n.Peer || j.Status != types.JobStatusPending {
		return errors.New("job is no longer pending")
	}
	req, err := j.ToStreamJobRequest()
	if err != nil {
		return err
	}
	ev := &Event{PeerID: n.Peer, Request: req}
	jm.mu.Lock()
	defer jm.mu.Unlock()
	if jm.jobChannels[n.Peer] != ch || ch.jobID == n.Job {
		return nil
	}
	select {
	case <-ch.done:
		return ErrJobChannelClosed
	case ch.events <- ev:
		ch.jobID = n.Job
		return nil
	default:
		return errors.New("job channel busy")
	}
}

// Deliver checks the stream generation before sending and acknowledges a successful write.
func (jm *Manager) Deliver(ctx context.Context, account string, ch *Channel, ev *Event, send func() error) error {
	r := jm.delivery.Load()
	if r == nil {
		return send()
	}
	id := string(ev.Request.ID)
	return jm.withPeer(ctx, account, ev.PeerID, func(tx store.Store) error {
		owner, err := r.client.Get(ctx, leaseKey(account, ev.PeerID)).Result()
		if err != nil {
			return err
		}
		if owner != ch.owner {
			return ErrJobChannelClosed
		}
		j, err := tx.GetPeerJobByID(ctx, account, id)
		if err != nil {
			return err
		}
		if j.PeerID != ev.PeerID || j.Status != types.JobStatusPending {
			return nil
		}
		key := ackKey(id)
		receipt, err := r.client.Get(ctx, key).Result()
		if err != nil {
			return err
		}
		if receipt != "queued" {
			return nil
		}
		if err := r.client.Set(ctx, key, "sending", jm.responseWait).Err(); err != nil {
			return err
		}
		// Closing the stream makes the gRPC handler return and unblocks a stalled Send.
		timer := time.AfterFunc(dispatchTimeout/2, ch.Close)
		defer timer.Stop()
		if err := send(); err != nil {
			return err
		}
		if err := r.client.Set(ctx, ackKey(id), "sent", jm.responseWait).Err(); err != nil {
			log.WithError(err).Warn("job sent but delivery receipt unavailable")
		}
		return nil
	})
}

// HandleStreamResponse accepts results only from the stream to which the job was dispatched.
func (jm *Manager) HandleStreamResponse(ctx context.Context, ch *Channel, resp *proto.JobResponse, peerKey string) error {
	r := jm.delivery.Load()
	if r == nil {
		return jm.HandleResponse(ctx, resp, peerKey)
	}
	id := string(resp.ID)
	jm.mu.RLock()
	ownsJob := ch.jobID == id && id != "" && jm.jobChannels[ch.peer] == ch
	jm.mu.RUnlock()
	if !ownsJob {
		return errors.New("job does not belong to this stream")
	}
	var result types.Job
	if err := result.ApplyResponse(resp); err != nil {
		return err
	}
	err := jm.withPeer(ctx, ch.account, ch.peer, func(tx store.Store) error {
		owner, err := r.client.Get(ctx, leaseKey(ch.account, ch.peer)).Result()
		if err != nil {
			return err
		}
		if owner != ch.owner {
			return ErrJobChannelClosed
		}
		j, err := tx.GetPeerJobByID(ctx, ch.account, id)
		if err != nil {
			return err
		}
		if j.PeerID != ch.peer || j.Status != types.JobStatusPending {
			return errors.New("job is no longer pending")
		}
		return tx.CompletePeerJob(ctx, &result)
	})
	if err != nil {
		return err
	}
	return nil
}
