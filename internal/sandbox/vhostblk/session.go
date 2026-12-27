package vhostblk

import (
	"encoding/binary"
	"fmt"
	"net"
)

func readMessage(conn *net.UnixConn) (vhostUserHeader, []byte, []int, error) {
	var hdrBuf [vhostUserHeaderSize]byte
	hdrFDs, err := readExactWithFDs(conn, hdrBuf[:])
	if err != nil {
		return vhostUserHeader{}, nil, nil, err
	}
	keepFDs := false
	defer func() {
		if !keepFDs {
			closeFDs(hdrFDs)
		}
	}()

	hdr, err := decodeVhostUserHeader(hdrBuf[:])
	if err != nil {
		return vhostUserHeader{}, nil, nil, err
	}
	if hdr.Flags&vhostUserVersionMask != vhostUserVersion {
		return vhostUserHeader{}, nil, nil, fmt.Errorf("%w: unsupported version %d", ErrProtocol, hdr.Flags&vhostUserVersionMask)
	}
	if hdr.Size > vhostUserMaxPayloadSize {
		return vhostUserHeader{}, nil, nil, fmt.Errorf("%w: payload size %d exceeds max", ErrProtocol, hdr.Size)
	}
	if hdr.Size == 0 {
		keepFDs = true
		return hdr, nil, hdrFDs, nil
	}

	payload := make([]byte, hdr.Size)
	payloadFDs, err := readExactWithFDs(conn, payload)
	if err != nil {
		return vhostUserHeader{}, nil, nil, err
	}
	fds := append(hdrFDs, payloadFDs...)
	keepFDs = true
	return hdr, payload, fds, nil
}

func readExactWithFDs(conn *net.UnixConn, buf []byte) ([]int, error) {
	var allFDs []int
	got := 0
	for got < len(buf) {
		n, fds, err := recvUnixMsg(conn, buf[got:])
		if len(fds) > 0 {
			allFDs = append(allFDs, fds...)
		}
		if err != nil {
			closeFDs(allFDs)
			return nil, err
		}
		got += n
	}
	return allFDs, nil
}

type session struct {
	conn             *net.UnixConn
	backend          BlockBackend
	cfg              driverConfig
	mem              *memoryTable
	queues           []*virtQueue
	features         uint64
	protocolFeatures uint64
	deviceStatus     uint64
}

func newSession(conn *net.UnixConn, backend BlockBackend, cfg driverConfig, ioSem chan struct{}, stats *driverStats) *session {
	cfg = cfg.normalized()
	mem := &memoryTable{}
	limiter := newIORateLimiter(cfg.iopsPerSec, cfg.bytesPerSec)
	queues := make([]*virtQueue, cfg.numQueues)
	for i := range cfg.numQueues {
		q := newVirtQueue(i, backend, mem, cfg.maxQueueSize)
		q.limiter = limiter
		q.ioSem = ioSem
		q.stats = stats
		q.logger = cfg.logger
		q.slowThreshold = cfg.slowBlockThreshold
		queues[i] = q
	}
	return &session{
		conn:    conn,
		backend: backend,
		cfg:     cfg,
		mem:     mem,
		queues:  queues,
	}
}

func (s *session) close() {
	for _, q := range s.queues {
		q.reset(false)
	}
	s.mem.clear()
}

func (s *session) replyAckEnabled(hdr vhostUserHeader) bool {
	return (s.protocolFeatures&vhostUserProtocolFReplyAck) != 0 && (hdr.Flags&vhostUserNeedReply) != 0
}

func (s *session) writeReply(req uint32, payload []byte) error {
	hdr := vhostUserHeader{
		Request: req,
		Flags:   vhostUserVersion | vhostUserReplyFlag,
		Size:    uint32(len(payload)),
	}
	msg := make([]byte, vhostUserHeaderSize+len(payload))
	hdr.encodeInto(msg[:vhostUserHeaderSize])
	copy(msg[vhostUserHeaderSize:], payload)
	return sendUnixMsg(s.conn, msg, nil)
}

func (s *session) writeUint64Reply(req uint32, val uint64) error {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], val)
	return s.writeReply(req, buf[:])
}

func (s *session) maybeReplyAck(hdr vhostUserHeader, opErr error) error {
	if !s.replyAckEnabled(hdr) {
		return opErr
	}
	var ack uint64
	if opErr != nil {
		ack = 1
	}
	return s.writeUint64Reply(hdr.Request, ack)
}

func (s *session) getQueue(idx uint32) (*virtQueue, error) {
	if idx >= uint32(len(s.queues)) {
		return nil, fmt.Errorf("%w: invalid queue index %d", ErrProtocol, idx)
	}
	return s.queues[idx], nil
}

func (s *session) handleMessage(hdr vhostUserHeader, payload []byte, fds []int) error {
	defer func() {
		closeFDs(fds)
	}()

	switch hdr.Request {
	case vhostUserGetFeatures:
		return s.writeUint64Reply(hdr.Request, supportedDeviceFeatures(s.backend, uint16(len(s.queues))))
	case vhostUserGetVringBase:
		return s.handleGetVringBase(hdr.Request, payload)
	case vhostUserGetProtocolFeatures:
		return s.writeUint64Reply(hdr.Request, supportedProtocolFeatures())
	case vhostUserGetQueueNum:
		return s.writeUint64Reply(hdr.Request, uint64(len(s.queues)))
	case vhostUserGetConfig:
		return s.handleGetConfig(hdr.Request, payload)
	case vhostUserGetMaxMemSlots:
		return s.writeUint64Reply(hdr.Request, MaxMemSlots)
	case vhostUserGetStatus:
		return s.writeUint64Reply(hdr.Request, s.deviceStatus)
	}

	handled, opErr := s.handleSetMessage(hdr.Request, payload, &fds)
	if !handled {
		return fmt.Errorf("%w: unknown request %d", ErrProtocol, hdr.Request)
	}
	return s.maybeReplyAck(hdr, opErr)
}

func (s *session) handleSetMessage(req uint32, payload []byte, fds *[]int) (bool, error) {
	switch req {
	case vhostUserSetFeatures:
		return true, s.handleSetFeatures(payload)
	case vhostUserSetOwner, vhostUserSetLogBase, vhostUserSetLogFD, vhostUserSetConfig:
		return true, nil
	case vhostUserResetOwner:
		s.reset(true)
		return true, nil
	case vhostUserResetDevice:
		s.reset(false)
		return true, nil
	case vhostUserSetMemTable:
		return true, s.handleSetMemTable(payload, fds)
	case vhostUserSetVringNum:
		return true, s.handleSetVringNum(payload)
	case vhostUserSetVringAddr:
		return true, s.handleSetVringAddr(payload)
	case vhostUserSetVringBase:
		return true, s.handleSetVringBase(payload)
	case vhostUserSetVringKick:
		return true, s.handleSetVringFD(payload, fds, func(q *virtQueue, fd int) {
			q.setKickFD(fd)
		})
	case vhostUserSetVringCall:
		return true, s.handleSetVringFD(payload, fds, func(q *virtQueue, fd int) {
			q.setCallFD(fd)
		})
	case vhostUserSetVringErr:
		return true, s.handleSetVringFD(payload, fds, func(q *virtQueue, fd int) {
			q.setErrFD(fd)
		})
	case vhostUserSetProtocolFeatures:
		return true, s.handleSetProtocolFeatures(payload)
	case vhostUserSetVringEnable:
		return true, s.handleSetVringEnable(payload)
	case vhostUserAddMemRegion:
		return true, s.handleAddMemRegion(payload, fds)
	case vhostUserRemMemRegion:
		return true, s.handleRemMemRegion(payload)
	case vhostUserSetStatus:
		return true, s.handleSetStatus(payload)
	default:
		return false, nil
	}
}

func (s *session) reset(clearMem bool) {
	defaultEnabled := s.protocolFeatures == 0
	for _, q := range s.queues {
		q.reset(defaultEnabled)
	}
	if clearMem {
		s.mem.clear()
	}
	s.deviceStatus = 0
}

func (s *session) handleSetFeatures(payload []byte) error {
	if len(payload) != 8 {
		return fmt.Errorf("%w: invalid set features payload size %d", ErrProtocol, len(payload))
	}
	offered := supportedDeviceFeatures(s.backend, uint16(len(s.queues)))
	reqFeats := binary.LittleEndian.Uint64(payload)
	if reqFeats&^offered != 0 {
		return fmt.Errorf("%w: unsupported features 0x%x", ErrProtocol, reqFeats&^offered)
	}
	s.features = reqFeats
	for _, q := range s.queues {
		q.setFeatures(s.features)
	}
	return nil
}

func (s *session) handleSetProtocolFeatures(payload []byte) error {
	if len(payload) != 8 {
		return fmt.Errorf("%w: invalid set protocol features payload size %d", ErrProtocol, len(payload))
	}
	offered := supportedProtocolFeatures()
	reqFeats := binary.LittleEndian.Uint64(payload)
	if reqFeats&^offered != 0 {
		return fmt.Errorf("%w: unsupported protocol features 0x%x", ErrProtocol, reqFeats&^offered)
	}
	s.protocolFeatures = reqFeats
	for _, q := range s.queues {
		q.setProtocolFeaturesNegotiated()
	}
	return nil
}

func (s *session) handleSetVringNum(payload []byte) error {
	st, err := decodeVhostUserVringState(payload)
	if err != nil {
		return err
	}
	q, err := s.getQueue(st.Index)
	if err != nil {
		return err
	}
	return q.setNum(st.Num)
}

func (s *session) handleSetVringAddr(payload []byte) error {
	addr, err := decodeVhostUserVringAddr(payload)
	if err != nil {
		return err
	}
	q, err := s.getQueue(addr.Index)
	if err != nil {
		return err
	}
	return q.setAddr(addr)
}

func (s *session) handleSetVringBase(payload []byte) error {
	st, err := decodeVhostUserVringState(payload)
	if err != nil {
		return err
	}
	q, err := s.getQueue(st.Index)
	if err != nil {
		return err
	}
	q.setBase(st.Num)
	return nil
}

func (s *session) handleGetVringBase(req uint32, payload []byte) error {
	st, err := decodeVhostUserVringState(payload)
	if err != nil {
		return err
	}
	q, err := s.getQueue(st.Index)
	if err != nil {
		return err
	}
	resp := vhostUserVringState{
		Index: st.Index,
		Num:   q.getBase(),
	}
	return s.writeReply(req, resp.encode())
}

func (s *session) handleSetVringEnable(payload []byte) error {
	st, err := decodeVhostUserVringState(payload)
	if err != nil {
		return err
	}
	q, err := s.getQueue(st.Index)
	if err != nil {
		return err
	}
	q.setEnable(st.Num != 0)
	return nil
}

func (s *session) handleSetStatus(payload []byte) error {
	if len(payload) != 8 {
		return fmt.Errorf("%w: invalid set status payload size %d", ErrProtocol, len(payload))
	}
	s.deviceStatus = binary.LittleEndian.Uint64(payload)
	return nil
}

func (s *session) handleSetMemTable(payload []byte, fds *[]int) error {
	if len(payload) < 8 {
		return fmt.Errorf("%w: short set mem table payload: %d", ErrProtocol, len(payload))
	}
	numRegions := binary.LittleEndian.Uint32(payload[0:4])
	if uint64(numRegions) > MaxMemSlots {
		return fmt.Errorf("%w: too many memory regions %d", ErrProtocol, numRegions)
	}
	expectedSize := 8 + int(numRegions)*vhostUserMemoryRegionSize
	if len(payload) != expectedSize {
		return fmt.Errorf("%w: invalid set mem table size %d for %d regions", ErrProtocol, len(payload), numRegions)
	}
	specs := make([]vhostUserMemoryRegion, numRegions)
	for i := range numRegions {
		off := 8 + int(i)*vhostUserMemoryRegionSize
		reg, err := decodeVhostUserMemoryRegion(payload[off : off+vhostUserMemoryRegionSize])
		if err != nil {
			return err
		}
		specs[i] = reg
	}
	transferred := *fds
	*fds = nil
	if err := s.mem.setRegions(specs, transferred); err != nil {
		return err
	}
	for _, q := range s.queues {
		q.notifyMemoryUpdated()
	}
	return nil
}

func (s *session) handleAddMemRegion(payload []byte, fds *[]int) error {
	if len(payload) != vhostUserSingleMemRegSize || len(*fds) != 1 {
		return fmt.Errorf("%w: invalid add mem region payload=%d fds=%d", ErrProtocol, len(payload), len(*fds))
	}
	reg, err := decodeVhostUserMemoryRegion(payload[8:vhostUserSingleMemRegSize])
	if err != nil {
		return err
	}
	fd := (*fds)[0]
	*fds = nil
	if err := s.mem.addRegion(reg, fd); err != nil {
		return err
	}
	for _, q := range s.queues {
		q.notifyMemoryUpdated()
	}
	return nil
}

func (s *session) handleRemMemRegion(payload []byte) error {
	if len(payload) != vhostUserSingleMemRegSize {
		return fmt.Errorf("%w: invalid rem mem region payload=%d", ErrProtocol, len(payload))
	}
	reg, err := decodeVhostUserMemoryRegion(payload[8:vhostUserSingleMemRegSize])
	if err != nil {
		return err
	}
	return s.mem.removeRegion(reg)
}

func (s *session) handleSetVringFD(payload []byte, fds *[]int, apply func(q *virtQueue, fd int)) error {
	if len(payload) != 8 {
		return fmt.Errorf("%w: invalid vring fd payload size %d", ErrProtocol, len(payload))
	}
	val := binary.LittleEndian.Uint64(payload)
	idx := uint32(val & vhostUserVringIdxMask)
	noFD := (val & vhostUserVringNoFDMask) != 0
	q, err := s.getQueue(idx)
	if err != nil {
		return err
	}
	if noFD {
		apply(q, -1)
		return nil
	}
	if len(*fds) != 1 {
		return fmt.Errorf("%w: expected 1 fd for vring %d, got %d", ErrProtocol, idx, len(*fds))
	}
	fd := (*fds)[0]
	*fds = nil
	apply(q, fd)
	return nil
}

func (s *session) handleGetConfig(req uint32, payload []byte) error {
	if len(payload) < vhostUserConfigHeaderSize {
		return fmt.Errorf("%w: short get config payload: %d", ErrProtocol, len(payload))
	}
	offset := binary.LittleEndian.Uint32(payload[0:4])
	size := binary.LittleEndian.Uint32(payload[4:8])
	flags := binary.LittleEndian.Uint32(payload[8:12])
	payloadLen := uint64(len(payload))
	if payloadLen != vhostUserConfigHeaderSize && payloadLen != vhostUserConfigHeaderSize+uint64(size) {
		return fmt.Errorf("%w: invalid get config payload size %d", ErrProtocol, len(payload))
	}

	cfg := buildBlkConfig(s.backend, uint16(len(s.queues)), s.cfg.maxQueueSize).encode()
	var data []byte
	if size > 0 && size <= vhostUserConfigMaxSize && uint64(offset)+uint64(size) <= uint64(len(cfg)) {
		data = cfg[offset : offset+size]
	}

	resp := make([]byte, vhostUserConfigHeaderSize+len(data))
	binary.LittleEndian.PutUint32(resp[0:4], offset)
	binary.LittleEndian.PutUint32(resp[4:8], uint32(len(data)))
	binary.LittleEndian.PutUint32(resp[8:12], flags)
	copy(resp[vhostUserConfigHeaderSize:], data)
	return s.writeReply(req, resp)
}
