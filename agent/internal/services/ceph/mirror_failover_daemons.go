package ceph

// The clients of Ceph's own that may hold an image open, read from Ceph
// (docs/specs/mirroring-failover.md, criterion 20): the rbd-mirror daemons of
// the service map, the manager's clients, and the sessions of a mirror peer's
// daemon. A watcher is told from these by what it is in Ceph, its global id or
// its full address, never by a pod IP.

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// Daemons reads the service map and the manager map, which must answer, and the
// daemons' status and the monitors' sessions, which may not: without them a
// pool's replayer or a mirror peer's daemon is not told, and its watcher stays a
// consumer, the safe side.
func (s *mirrorFailoverSession) Daemons(ctx context.Context) ([]cephcontract.DaemonClient, error) {
	services, _, err := cephCommand(ctx, s.client, map[string]any{"prefix": "service dump"})
	if err != nil {
		return nil, fmt.Errorf("reading the service map: %w", err)
	}
	out, err := serviceMirrorDaemons(services)
	if err != nil {
		return nil, fmt.Errorf("reading the service map: %w", err)
	}
	mgrs, _, err := cephCommand(ctx, s.client, map[string]any{"prefix": "mgr dump"})
	if err != nil {
		return nil, fmt.Errorf("reading the manager map: %w", err)
	}
	clients, err := mgrClients(mgrs)
	if err != nil {
		return nil, fmt.Errorf("reading the manager map: %w", err)
	}
	out = append(out, clients...)
	if status, _, err := cephCommand(ctx, s.client, map[string]any{"prefix": "service status"}); err == nil {
		out = append(out, poolReplayers(status)...)
	}
	return append(out, s.peerDaemonSessions(ctx)...), nil
}

// serviceMirrorDaemons are the rbd-mirror daemons registered in a `service
// dump`: services.rbd-mirror.daemons maps each instance id to the daemon's
// registration, whose gid is the global id of its client and addr its address.
func serviceMirrorDaemons(raw []byte) ([]cephcontract.DaemonClient, error) {
	var dump struct {
		Services map[string]struct {
			Daemons map[string]json.RawMessage `json:"daemons"`
		} `json:"services"`
	}
	if err := json.Unmarshal(raw, &dump); err != nil {
		return nil, err
	}
	var out []cephcontract.DaemonClient
	for key, entry := range dump.Services["rbd-mirror"].Daemons {
		var d struct {
			GID      int64  `json:"gid"`
			Addr     string `json:"addr"`
			Metadata struct {
				InstanceID string `json:"instance_id"`
			} `json:"metadata"`
		}
		// "summary" and anything else that is not a registration is no daemon.
		if json.Unmarshal(entry, &d) != nil || (d.GID == 0 && d.Addr == "" && d.Metadata.InstanceID == "") {
			continue
		}
		c := cephcontract.DaemonClient{Kind: cephcontract.DaemonKindRBDMirror, GlobalID: d.GID}
		if c.GlobalID == 0 {
			// The instance id of an rbd-mirror daemon is the global id of its
			// client, and its key in the map.
			for _, id := range []string{d.Metadata.InstanceID, key} {
				if n, err := strconv.ParseInt(id, 10, 64); err == nil {
					c.GlobalID = n
					break
				}
			}
		}
		if d.Addr != "" {
			c.Addrs = []string{d.Addr}
		}
		out = append(out, c)
	}
	return out, nil
}

// poolReplayers are the per-pool connections of the rbd-mirror daemons, from a
// `service status`: each pool's replayer opens its images with a connection of
// its own, whose global id is the pool's instance_id and not the daemon's. The
// daemon reports its pools as one JSON text under status.json, keyed by pool id
// (tools/rbd_mirror/ServiceDaemon.cc), which is where the rbd CLI reads them
// too (MirrorDaemonServiceInfo.cc); the service map's task_status does not hold
// them. The id is a string or a number; one that is neither is no replayer.
func poolReplayers(raw []byte) []cephcontract.DaemonClient {
	var services map[string]json.RawMessage
	var daemons map[string]struct {
		Status struct {
			JSON string `json:"json"`
		} `json:"status"`
	}
	if json.Unmarshal(raw, &services) != nil || json.Unmarshal(services["rbd-mirror"], &daemons) != nil {
		return nil
	}
	var out []cephcontract.DaemonClient
	for _, daemon := range daemons {
		var pools map[string]json.RawMessage
		if json.Unmarshal([]byte(daemon.Status.JSON), &pools) != nil {
			continue
		}
		for _, raw := range pools {
			var pool struct {
				InstanceID json.RawMessage `json:"instance_id"`
			}
			if json.Unmarshal(raw, &pool) != nil {
				continue
			}
			if id, err := strconv.ParseInt(strings.Trim(string(pool.InstanceID), `"`), 10, 64); err == nil && id != 0 {
				out = append(out, cephcontract.DaemonClient{Kind: cephcontract.DaemonKindRBDMirror, GlobalID: id})
			}
		}
	}
	slices.SortFunc(out, func(a, b cephcontract.DaemonClient) int { return cmp.Compare(a.GlobalID, b.GlobalID) })
	return out
}

// mgrClients are the clients the active manager's modules hold, from `mgr
// dump`'s active_clients: the rbd_support module watches mirrored images.
func mgrClients(raw []byte) ([]cephcontract.DaemonClient, error) {
	var dump struct {
		Clients []struct {
			AddrVec []sessionAddr `json:"addrvec"`
		} `json:"active_clients"`
	}
	if err := json.Unmarshal(raw, &dump); err != nil {
		return nil, err
	}
	var out []cephcontract.DaemonClient
	for _, c := range dump.Clients {
		if addrs := joinAddrs(c.AddrVec); len(addrs) > 0 {
			out = append(out, cephcontract.DaemonClient{Kind: cephcontract.DaemonKindMgr, Addrs: addrs})
		}
	}
	return out, nil
}

// sessionAddr is one entry of an address vector: the address with its port and
// the nonce beside it.
type sessionAddr struct {
	Addr  string `json:"addr"`
	Nonce int64  `json:"nonce"`
}

func joinAddrs(vec []sessionAddr) []string {
	var out []string
	for _, a := range vec {
		if a.Addr != "" {
			out = append(out, a.Addr+"/"+strconv.FormatInt(a.Nonce, 10))
		}
	}
	return out
}

// mirrorEntity says a cephx entity is an rbd-mirror daemon's (client.rbd-mirror.<id>,
// the daemon's own, or client.rbd-mirror-peer, the user a mirror peer's daemon
// connects with, as bootstrap creates it) or a manager's.
func mirrorEntity(entity string) (kind string, ok bool) {
	switch {
	case entity == "client.rbd-mirror-peer", strings.HasPrefix(entity, "client.rbd-mirror.") && len(entity) > len("client.rbd-mirror."):
		return cephcontract.DaemonKindRBDMirror, true
	case strings.HasPrefix(entity, "mgr.") && len(entity) > len("mgr."):
		return cephcontract.DaemonKindMgr, true
	}
	return "", false
}

// sessionDaemons are the sessions of one monitor's `sessions` list whose cephx
// entity is a mirror daemon's or a manager's. The monitor names the entity
// behind a global id nowhere else: this is how a peer cluster's daemon, which
// connects to this cluster with its own user and is in no map of it, is told.
func sessionDaemons(raw []byte) []cephcontract.DaemonClient {
	var sessions []struct {
		EntityName string `json:"entity_name"`
		GlobalID   int64  `json:"global_id"`
		Addrs      struct {
			AddrVec []sessionAddr `json:"addrvec"`
		} `json:"addrs"`
	}
	if err := json.Unmarshal(raw, &sessions); err != nil {
		var wrapped struct {
			Sessions json.RawMessage `json:"sessions"`
		}
		if json.Unmarshal(raw, &wrapped) != nil || json.Unmarshal(wrapped.Sessions, &sessions) != nil {
			return nil
		}
	}
	var out []cephcontract.DaemonClient
	for _, s := range sessions {
		if kind, ok := mirrorEntity(s.EntityName); ok {
			out = append(out, cephcontract.DaemonClient{Kind: kind, GlobalID: s.GlobalID, Addrs: joinAddrs(s.Addrs.AddrVec)})
		}
	}
	return out
}

// peerDaemonSessions asks every monitor in quorum for its sessions and keeps
// the mirror daemons' and the manager's. A failure at any step is no failure
// of the read: the client that cannot be told stays a consumer.
func (s *mirrorFailoverSession) peerDaemonSessions(ctx context.Context) []cephcontract.DaemonClient {
	if s.tell == nil {
		return nil
	}
	quorum, _, err := cephCommand(ctx, s.client, map[string]any{"prefix": "quorum_status"})
	if err != nil {
		return nil
	}
	var status struct {
		Names []string `json:"quorum_names"`
	}
	if json.Unmarshal(quorum, &status) != nil {
		return nil
	}
	var out []cephcontract.DaemonClient
	for _, mon := range status.Names {
		raw, _, err := s.tell.MonTell(ctx, mon, []byte(`{"prefix":"sessions","format":"json"}`))
		if err != nil {
			continue
		}
		out = append(out, sessionDaemons(raw)...)
	}
	return out
}
