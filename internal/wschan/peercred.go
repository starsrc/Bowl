package wschan

import (
	"errors"
	"net"
)

type PeerIdentity struct {
	HasUID bool
	UID    uint32
	HasPID bool
	PID    int32
	HasCID bool
	CID    uint32
}

type PeerPolicy struct {
	ExpectedUID *uint32
	ExpectedPID *int32
	ExpectedCID *uint32
}

func clonePeerPolicy(p *PeerPolicy) *PeerPolicy {
	if p == nil {
		return nil
	}
	return &PeerPolicy{
		ExpectedUID: cloneUint32Ptr(p.ExpectedUID),
		ExpectedPID: cloneInt32Ptr(p.ExpectedPID),
		ExpectedCID: cloneUint32Ptr(p.ExpectedCID),
	}
}

type peerIdentityProvider interface {
	PeerIdentity() (PeerIdentity, error)
}

type netConnUnwrapper interface {
	NetConn() net.Conn
}

func ExtractPeerIdentity(conn net.Conn) (PeerIdentity, error) {
	cur := conn
	for cur != nil {
		if provider, ok := cur.(peerIdentityProvider); ok {
			return provider.PeerIdentity()
		}
		if uc, ok := cur.(*net.UnixConn); ok {
			return unixPeerIdentity(uc)
		}
		unwrapper, ok := cur.(netConnUnwrapper)
		if !ok {
			break
		}
		next := unwrapper.NetConn()
		if next == cur {
			break
		}
		cur = next
	}
	return PeerIdentity{}, nil
}

func VerifyPeerPolicy(policy PeerPolicy, peer PeerIdentity) error {
	if policy.ExpectedUID != nil {
		if !peer.HasUID || peer.UID != *policy.ExpectedUID {
			return ErrPeerMismatch
		}
	}
	if policy.ExpectedPID != nil {
		if !peer.HasPID || peer.PID != *policy.ExpectedPID {
			return ErrPeerMismatch
		}
	}
	if policy.ExpectedCID != nil {
		if !peer.HasCID || peer.CID != *policy.ExpectedCID {
			return ErrPeerMismatch
		}
	}
	return nil
}

func AuthorizePeer(grant Grant, peer PeerIdentity) error {
	return VerifyPeerPolicy(PeerPolicy{
		ExpectedUID: grant.PeerUID,
		ExpectedPID: grant.PeerPID,
		ExpectedCID: grant.PeerCID,
	}, peer)
}

type peerCheckedListener struct {
	net.Listener
	policy PeerPolicy
}

func newPeerCheckedListener(ln net.Listener, policy PeerPolicy) net.Listener {
	return &peerCheckedListener{
		Listener: ln,
		policy:   *clonePeerPolicy(&policy),
	}
}

func (l *peerCheckedListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		peer, peerErr := ExtractPeerIdentity(conn)
		if peerErr != nil {
			_ = conn.Close()
			if errors.Is(peerErr, net.ErrClosed) {
				continue
			}
			continue
		}
		if err := VerifyPeerPolicy(l.policy, peer); err != nil {
			_ = conn.Close()
			continue
		}
		return conn, nil
	}
}
