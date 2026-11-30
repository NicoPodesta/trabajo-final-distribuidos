package gateway

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"trabajo-final-distribuidos/common/messageprotocol/external"
	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/common/middleware"
	"trabajo-final-distribuidos/common/result"
)

const defaultSessionAckTimeout = 60 * time.Second

type sessionDelivery struct {
	header         *inner.ResultHeader
	msg            middleware.Message
	ack            func()
	q1TotalBatches *uint64
	q2TotalBatches *uint64
	q5TotalBatches *uint64
}

type q3ResultKey struct {
	joinID  int
	batchID uint64
}

type clientSession struct {
	clientID            string
	conn                net.Conn
	writer              *external.Writer
	writeLock           sync.Mutex
	writeTimeout        time.Duration
	ackTimeout          time.Duration
	doneChannel         chan struct{}
	closeOnce           sync.Once
	inboundEOFDone      chan struct{}
	inboundEOFOnce      sync.Once
	expectedQueries     int
	expectedEOFs        map[inner.QueryID]int
	receivedEOFs        map[inner.QueryID]int
	completedCount      int
	outboundEOFSent     bool
	completed           atomic.Bool
	q1TotalBatches      uint64
	q1TotalKnown        bool
	q1QueryCompleted    bool
	q1CompletedBatches  map[uint64]struct{}
	q2ManifestBatches   *batchTracker
	q2Manifests         map[uint64][]string
	q2ExpectedRequests  map[string]struct{}
	q2ObservedRequests  map[string]struct{}
	q2CompletedRequests map[string]struct{}
	q2QueryCompleted    bool
	q3CompletedBatches  map[q3ResultKey]struct{}
	q3CompletedJoins    map[int]struct{}
	q3QueryCompleted    bool
	q5Batches           *batchTracker
	ackChan             chan struct{}

	deliveryLock sync.Mutex
	closed       bool
	pending      []sessionDelivery
	notifyCh     chan struct{}
}

func newClientSession(
	clientID string,
	conn net.Conn,
	expectedQueries int,
	expectedEOFs map[inner.QueryID]int,
	writeTimeout time.Duration,
	ackTimeout time.Duration,
) *clientSession {
	if expectedQueries <= 0 {
		expectedQueries = 5
	}
	if ackTimeout <= 0 {
		ackTimeout = defaultSessionAckTimeout
	}
	return &clientSession{
		clientID:            clientID,
		conn:                conn,
		writer:              external.NewWriter(conn),
		writeTimeout:        writeTimeout,
		ackTimeout:          ackTimeout,
		doneChannel:         make(chan struct{}),
		inboundEOFDone:      make(chan struct{}),
		expectedQueries:     expectedQueries,
		expectedEOFs:        expectedEOFs,
		receivedEOFs:        make(map[inner.QueryID]int),
		q1CompletedBatches:  make(map[uint64]struct{}),
		q2ManifestBatches:   newBatchTracker("Q2 manifest"),
		q2Manifests:         make(map[uint64][]string),
		q2ObservedRequests:  make(map[string]struct{}),
		q2CompletedRequests: make(map[string]struct{}),
		q3CompletedBatches:  make(map[q3ResultKey]struct{}),
		q3CompletedJoins:    make(map[int]struct{}),
		q5Batches:           newBatchTracker("Q5"),
		ackChan:             make(chan struct{}, 1),
		notifyCh:            make(chan struct{}, 1),
	}
}

func (s *clientSession) enqueue(d sessionDelivery) bool {
	s.deliveryLock.Lock()
	if s.closed {
		s.deliveryLock.Unlock()
		return false
	}
	s.pending = append(s.pending, d)
	s.deliveryLock.Unlock()

	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
	return true
}

func (s *clientSession) enqueueQ1Total(totalBatches uint64) bool {
	return s.enqueue(sessionDelivery{q1TotalBatches: &totalBatches})
}

func (s *clientSession) enqueueQ2Total(totalBatches uint64) bool {
	return s.enqueue(sessionDelivery{q2TotalBatches: &totalBatches})
}

func (s *clientSession) enqueueQ5Total(totalBatches uint64) bool {
	return s.enqueue(sessionDelivery{q5TotalBatches: &totalBatches})
}

func (s *clientSession) popPending() []sessionDelivery {
	s.deliveryLock.Lock()
	defer s.deliveryLock.Unlock()
	if len(s.pending) == 0 {
		return nil
	}
	batch := s.pending
	s.pending = nil
	return batch
}

func (s *clientSession) drainPending() {
	batch := s.popPending()
	ackDeliveries(batch)
}

func ackDeliveries(deliveries []sessionDelivery) {
	for _, d := range deliveries {
		if d.ack != nil {
			d.ack()
		}
	}
}

func (s *clientSession) runSender(onClose func(clientID string)) {
	for {
		batch := s.popPending()
		if len(batch) == 0 {
			select {
			case <-s.doneChannel:
				s.drainPending()
				return
			case <-s.notifyCh:
				continue
			}
		}

		for i, d := range batch {
			select {
			case <-s.doneChannel:
				ackDeliveries(batch[i:])
				s.drainPending()
				return
			default:
			}

			if err := s.processSessionDelivery(d); err != nil {
				if d.header == nil {
					slog.Error("While registering expected batches", "clientID", s.clientID, "err", err)
				} else {
					slog.Error("While sending result to client", "clientID", s.clientID, "queryID", d.header.QueryID, "err", err)
				}
				ackDeliveries(batch[i:])
				if onClose != nil {
					onClose(s.clientID)
				}
				s.finish()
				return
			}
			if d.ack != nil {
				d.ack()
			}
		}
	}
}

func (s *clientSession) processSessionDelivery(d sessionDelivery) error {
	if d.q1TotalBatches != nil {
		if d.header != nil {
			return errors.New("session delivery cannot contain both a result and Q1 total")
		}
		return s.registerQ1Total(*d.q1TotalBatches)
	}
	if d.q2TotalBatches != nil {
		if d.header != nil {
			return errors.New("session delivery cannot contain both a result and Q2 total")
		}
		return s.registerQ2Total(*d.q2TotalBatches)
	}
	if d.q5TotalBatches != nil {
		if d.header != nil {
			return errors.New("session delivery cannot contain both a result and Q5 total")
		}
		return s.registerQ5Total(*d.q5TotalBatches)
	}
	if d.header == nil {
		return errors.New("session result delivery has no header")
	}
	return s.processDelivery(d)
}

func (s *clientSession) processDelivery(d sessionDelivery) error {
	if d.header.QueryID == inner.Q2 {
		return s.processQ2Delivery(d)
	}
	if d.header.QueryID == inner.Q3 {
		return s.processQ3Delivery(d)
	}
	if d.header.QueryID == inner.Q1 {
		switch d.header.Type {
		case inner.MsgData:
			if d.header.BatchID == 0 || d.header.FilterID != nil {
				return errors.New("Q1 data result requires batch_id and no worker identifiers")
			}
		case inner.MsgEOF:
			if d.header.BatchID != 0 || d.header.FilterID == nil || *d.header.FilterID < 0 {
				return errors.New("Q1 EOF must contain a non-negative filter_id and no batch_id")
			}
		default:
			return fmt.Errorf("unexpected Q1 result type: %d", d.header.Type)
		}
	}
	if d.header.QueryID == inner.Q5 {
		return s.processQ5Delivery(d)
	}
	if d.header.QueryID == inner.Q1 && d.header.IsEOF() {
		slog.Debug("Ignoring legacy Q1 EOF", "clientID", s.clientID, "filterID", *d.header.FilterID)
		return nil
	}

	if d.header.IsEOF() {
		slog.Info("Results EOF received from workers for client", "clientID", s.clientID, "query", d.header.QueryID)
		allDone, err := s.registerEOF(d.header.QueryID, d.header.FilterID)
		if err != nil {
			return err
		}
		if allDone {
			slog.Info("All expected query EOFs received for client", "clientID", s.clientID)
		}
		return nil
	}

	if d.header.QueryID != inner.Q1 {
		return deliverResultRecord(s, d.header, &d.msg)
	}
	if s.q1TotalKnown && d.header.BatchID > s.q1TotalBatches {
		return fmt.Errorf("Q1 batch_id %d exceeds expected total %d", d.header.BatchID, s.q1TotalBatches)
	}
	if _, completed := s.q1CompletedBatches[d.header.BatchID]; completed {
		slog.Debug("Discarding duplicate Q1 result batch", "clientID", s.clientID, "batchID", d.header.BatchID)
		return nil
	}
	if err := deliverResultRecord(s, d.header, &d.msg); err != nil {
		return err
	}
	s.q1CompletedBatches[d.header.BatchID] = struct{}{}
	return s.completeQ1IfReady()
}

func (s *clientSession) processQ3Delivery(d sessionDelivery) error {
	if d.header.JoinID == nil || *d.header.JoinID < 0 || *d.header.JoinID >= s.eofsExpectedFor(inner.Q3) {
		return errors.New("Q3 result requires a valid join_id")
	}
	if d.header.FilterID != nil {
		return errors.New("Q3 result must not contain filter_id")
	}

	q3Msg, err := inner.DeserializeQ3Results(&d.msg)
	if err != nil {
		return err
	}
	joinID := *d.header.JoinID
	switch d.header.Type {
	case inner.MsgData:
		if d.header.BatchID == 0 || len(q3Msg.Records) == 0 {
			return errors.New("Q3 data result requires batch_id and records")
		}
		key := q3ResultKey{joinID: joinID, batchID: d.header.BatchID}
		if _, completed := s.q3CompletedBatches[key]; completed {
			slog.Debug("Discarding duplicate Q3 result batch", "clientID", s.clientID, "joinID", joinID, "batchID", d.header.BatchID)
			return nil
		}
		for i := range q3Msg.Records {
			if err := s.sendQ3Result(&q3Msg.Records[i]); err != nil {
				return err
			}
		}
		s.q3CompletedBatches[key] = struct{}{}
		return nil
	case inner.MsgEOF:
		if d.header.BatchID != 0 || len(q3Msg.Records) != 0 {
			return errors.New("Q3 EOF must contain join_id and no batch_id or records")
		}
		if _, completed := s.q3CompletedJoins[joinID]; completed {
			slog.Debug("Discarding duplicate Q3 EOF", "clientID", s.clientID, "joinID", joinID)
			return nil
		}
		s.q3CompletedJoins[joinID] = struct{}{}
		if s.q3QueryCompleted || len(s.q3CompletedJoins) < s.eofsExpectedFor(inner.Q3) {
			return nil
		}
		s.q3QueryCompleted = true
		s.completedCount++
		slog.Info("All expected Q3 joins completed for client", "clientID", s.clientID, "joins", len(s.q3CompletedJoins))
		return s.finishIfAllQueriesComplete()
	default:
		return fmt.Errorf("unexpected Q3 result type: %d", d.header.Type)
	}
}

func (s *clientSession) processQ2Delivery(d sessionDelivery) error {
	switch d.header.Type {
	case inner.MsgManifest:
		return s.processQ2Manifest(d)
	case inner.MsgEOF:
		slog.Debug("Ignoring legacy Q2 EOF", "clientID", s.clientID)
		return nil
	case inner.MsgChunk:
		return s.processQ2Chunk(d)
	case inner.MsgData:
		return s.processQ2Results(d)
	default:
		return fmt.Errorf("unexpected Q2 result type: %d", d.header.Type)
	}
}

func (s *clientSession) processQ2Chunk(d sessionDelivery) error {
	chunkMsg, err := inner.DeserializeQ2ImageChunk(&d.msg)
	if err != nil {
		return err
	}
	requestID := chunkMsg.Chunk.ImageID
	if _, completed := s.q2CompletedRequests[requestID]; completed {
		slog.Debug("Discarding result for completed Q2 request", "clientID", s.clientID, "requestID", requestID)
		return nil
	}
	if err := s.validateQ2Request(requestID); err != nil {
		return err
	}
	if err := s.sendQ2ImageChunk(&chunkMsg.Chunk); err != nil {
		return err
	}
	s.q2ObservedRequests[requestID] = struct{}{}
	if !chunkMsg.Chunk.Last {
		return nil
	}
	s.q2CompletedRequests[requestID] = struct{}{}
	return s.completeQ2IfReady()
}

func (s *clientSession) processQ2Results(d sessionDelivery) error {
	resultsMsg, err := inner.DeserializeQ2Results(&d.msg)
	if err != nil {
		return err
	}
	for i := range resultsMsg.Records {
		res := &resultsMsg.Records[i]
		if res.RequestID == "" {
			return errors.New("Q2 data result requires request_id")
		}
		if _, completed := s.q2CompletedRequests[res.RequestID]; completed {
			slog.Debug("Discarding result for completed Q2 request", "clientID", s.clientID, "requestID", res.RequestID)
			continue
		}
		if err := s.validateQ2Request(res.RequestID); err != nil {
			return err
		}
		if err := s.sendQ2Result(res); err != nil {
			return err
		}
		s.q2ObservedRequests[res.RequestID] = struct{}{}
		s.q2CompletedRequests[res.RequestID] = struct{}{}
	}
	return s.completeQ2IfReady()
}

func (s *clientSession) processQ2Manifest(d sessionDelivery) error {
	manifest, err := inner.DeserializeQ2Manifest(&d.msg)
	if err != nil {
		return err
	}
	if err := s.q2ManifestBatches.validate(manifest.BatchID); err != nil {
		return err
	}
	if requestIDs, received := s.q2Manifests[manifest.BatchID]; received {
		if !sameStrings(requestIDs, manifest.RequestIDs) {
			return fmt.Errorf("contradictory Q2 manifest for batch_id %d", manifest.BatchID)
		}
		slog.Debug("Discarding duplicate Q2 manifest", "clientID", s.clientID, "batchID", manifest.BatchID)
		return nil
	}

	s.q2Manifests[manifest.BatchID] = append([]string{}, manifest.RequestIDs...)
	s.q2ManifestBatches.add(manifest.BatchID)
	slog.Debug(
		"Registered Q2 manifest",
		"clientID", s.clientID,
		"batchID", manifest.BatchID,
		"requests", len(manifest.RequestIDs),
	)
	return s.completeQ2IfReady()
}

func sameStrings(first, second []string) bool {
	if len(first) != len(second) {
		return false
	}
	for i := range first {
		if first[i] != second[i] {
			return false
		}
	}
	return true
}

func (s *clientSession) registerQ2Total(totalBatches uint64) error {
	if err := s.q2ManifestBatches.setTotal(totalBatches); err != nil {
		return err
	}
	slog.Info("Registered expected Q2 manifests", "clientID", s.clientID, "total", totalBatches)
	return s.completeQ2IfReady()
}

func (s *clientSession) prepareQ2ExpectedRequests() (bool, error) {
	if s.q2ExpectedRequests != nil {
		return true, nil
	}
	if !s.q2ManifestBatches.totalKnown || uint64(len(s.q2Manifests)) != s.q2ManifestBatches.total {
		return false, nil
	}
	expected := make(map[string]struct{})
	for batchID := uint64(1); batchID <= s.q2ManifestBatches.total; batchID++ {
		requestIDs, received := s.q2Manifests[batchID]
		if !received {
			return false, nil
		}
		for _, requestID := range requestIDs {
			expected[requestID] = struct{}{}
		}
	}
	for requestID := range s.q2ObservedRequests {
		if _, found := expected[requestID]; !found {
			return false, fmt.Errorf("delivered Q2 request_id %q is not present in any manifest", requestID)
		}
	}
	s.q2ExpectedRequests = expected
	return true, nil
}

func (s *clientSession) validateQ2Request(requestID string) error {
	expectedKnown, err := s.prepareQ2ExpectedRequests()
	if err != nil || !expectedKnown {
		return err
	}
	if _, found := s.q2ExpectedRequests[requestID]; !found {
		return fmt.Errorf("Q2 request_id %q is not present in any manifest", requestID)
	}
	return nil
}

func (s *clientSession) completeQ2IfReady() error {
	expectedKnown, err := s.prepareQ2ExpectedRequests()
	if err != nil || !expectedKnown {
		return err
	}
	if s.q2QueryCompleted || len(s.q2CompletedRequests) != len(s.q2ExpectedRequests) {
		return nil
	}

	s.q2QueryCompleted = true
	s.completedCount++
	slog.Info(
		"All expected Q2 requests completed for client",
		"clientID", s.clientID,
		"batches", s.q2ManifestBatches.total,
		"requests", len(s.q2ExpectedRequests),
	)
	return s.finishIfAllQueriesComplete()
}

func (s *clientSession) processQ5Delivery(d sessionDelivery) error {
	if d.header.IsEOF() {
		slog.Debug("Ignoring Q5 EOF, Q5 closes by batch", "clientID", s.clientID)
		return nil
	}
	if err := s.q5Batches.validate(d.header.BatchID); err != nil {
		return err
	}
	if s.q5Batches.has(d.header.BatchID) {
		slog.Debug("Discarding duplicate Q5 result batch", "clientID", s.clientID, "batchID", d.header.BatchID)
		return nil
	}
	if err := deliverResultRecord(s, d.header, &d.msg); err != nil {
		return err
	}
	s.q5Batches.add(d.header.BatchID)
	return s.completeQ5IfReady()
}

func (s *clientSession) registerQ5Total(totalBatches uint64) error {
	if err := s.q5Batches.setTotal(totalBatches); err != nil {
		return err
	}
	slog.Info("Registered expected Q5 batches", "clientID", s.clientID, "total", totalBatches)
	return s.completeQ5IfReady()
}

func (s *clientSession) completeQ5IfReady() error {
	if !s.q5Batches.finishIfReady() {
		return nil
	}
	s.completedCount++
	slog.Info("All expected Q5 batches received for client", "clientID", s.clientID, "total", s.q5Batches.total)
	return s.finishIfAllQueriesComplete()
}

func (s *clientSession) registerQ1Total(totalBatches uint64) error {
	if s.q1TotalKnown {
		if s.q1TotalBatches != totalBatches {
			return fmt.Errorf("contradictory Q1 total: got %d after %d", totalBatches, s.q1TotalBatches)
		}
		return nil
	}
	for batchID := range s.q1CompletedBatches {
		if batchID == 0 || batchID > totalBatches {
			return fmt.Errorf("Q1 batch_id %d is outside expected range 1..%d", batchID, totalBatches)
		}
	}
	s.q1TotalBatches = totalBatches
	s.q1TotalKnown = true
	slog.Info("Registered expected Q1 batches", "clientID", s.clientID, "total", totalBatches)
	return s.completeQ1IfReady()
}

func (s *clientSession) completeQ1IfReady() error {
	if s.q1QueryCompleted || !s.q1TotalKnown || uint64(len(s.q1CompletedBatches)) != s.q1TotalBatches {
		return nil
	}
	s.q1QueryCompleted = true
	s.completedCount++
	slog.Info("All expected Q1 batches received for client", "clientID", s.clientID, "total", s.q1TotalBatches)
	return s.finishIfAllQueriesComplete()
}

func (s *clientSession) eofsExpectedFor(queryID inner.QueryID) int {
	if amount := s.expectedEOFs[queryID]; amount > 0 {
		return amount
	}
	return 1
}

func (s *clientSession) markInboundEOFAcked() {
	s.inboundEOFOnce.Do(func() {
		close(s.inboundEOFDone)
	})
}

func (s *clientSession) registerEOF(queryID inner.QueryID, filterID *int) (bool, error) {
	if s.outboundEOFSent {
		return true, nil
	}

	if queryID == inner.Q1 {
		return false, errors.New("Q1 completion does not use worker EOFs")
	}
	if queryID == inner.Q3 {
		return false, errors.New("Q3 completion uses join identifiers")
	}
	s.receivedEOFs[queryID]++
	if s.receivedEOFs[queryID] == s.eofsExpectedFor(queryID) {
		s.completedCount++
	}
	if s.completedCount < s.expectedQueries {
		return false, nil
	}
	if err := s.finishIfAllQueriesComplete(); err != nil {
		return true, err
	}
	return true, nil
}

func (s *clientSession) finishIfAllQueriesComplete() error {
	if s.outboundEOFSent || s.completedCount < s.expectedQueries {
		return nil
	}
	s.outboundEOFSent = true

	select {
	case <-s.inboundEOFDone:
	case <-s.doneChannel:
		return errors.New("client session closed before inbound EndOfRecords was acked")
	}

	s.completed.Store(true)
	if err := s.sendEndOfRecords(); err != nil {
		s.completed.Store(false)
		return err
	}
	s.finish()
	return nil
}

func (s *clientSession) writeLocked(fn func() error) error {
	s.writeLock.Lock()
	defer s.writeLock.Unlock()

	if s.writeTimeout > 0 && s.conn != nil {
		_ = s.conn.SetWriteDeadline(time.Now().Add(s.writeTimeout))
	}
	return fn()
}

func (s *clientSession) sendAck() error {
	return s.writeLocked(s.writer.WriteAck)
}

func (s *clientSession) notifyAck() error {
	select {
	case s.ackChan <- struct{}{}:
		return nil
	default:
		return errors.New("unexpected ack: channel is full")
	}
}

func (s *clientSession) waitForAck() error {
	timer := time.NewTimer(s.ackTimeout)
	defer timer.Stop()

	select {
	case <-s.ackChan:
		return nil
	case <-s.doneChannel:
		return errors.New("client session closed while waiting for ack")
	case <-timer.C:
		return errors.New("timed out waiting for client ack")
	}
}

func (s *clientSession) sendQ1Result(res *result.Q1Result) error {
	if err := s.writeLocked(func() error { return s.writer.WriteQ1Result(res) }); err != nil {
		return err
	}
	return s.waitForAck()
}

func (s *clientSession) sendQ2Result(res *result.Q2Result) error {
	if err := s.writeLocked(func() error { return s.writer.WriteQ2Result(res) }); err != nil {
		return err
	}
	return s.waitForAck()
}

func (s *clientSession) sendQ2ImageChunk(chunk *result.Q2ImageChunk) error {
	if err := s.writeLocked(func() error { return s.writer.WriteQ2ImageChunk(chunk) }); err != nil {
		return err
	}
	return s.waitForAck()
}

func (s *clientSession) sendQ3Result(res *result.Q3Result) error {
	if err := s.writeLocked(func() error { return s.writer.WriteQ3Result(res) }); err != nil {
		return err
	}
	return s.waitForAck()
}

func (s *clientSession) sendQ4Result(res *result.Q4Result) error {
	if err := s.writeLocked(func() error { return s.writer.WriteQ4Result(res) }); err != nil {
		return err
	}
	return s.waitForAck()
}

func (s *clientSession) sendQ5Result(res *result.Q5Result) error {
	if err := s.writeLocked(func() error { return s.writer.WriteQ5Result(res) }); err != nil {
		return err
	}
	return s.waitForAck()
}

func (s *clientSession) sendEndOfRecords() error {
	return s.writeLocked(s.writer.WriteEndOfRecords)
}

func (s *clientSession) finish() {
	s.closeOnce.Do(func() {
		s.deliveryLock.Lock()
		s.closed = true
		dropped := s.pending
		s.pending = nil
		s.deliveryLock.Unlock()

		ackDeliveries(dropped)
		close(s.doneChannel)
		if s.conn != nil {
			_ = s.conn.Close()
		}
	})
}

type SessionManager struct {
	sessionsLock    sync.RWMutex
	sessions        map[string]*clientSession
	expectedQueries int
	expectedEOFs    map[inner.QueryID]int
	writeTimeout    time.Duration
	ackTimeout      time.Duration
}

func NewSessionManager(
	expectedQueries int,
	expectedEOFs map[inner.QueryID]int,
	writeTimeout time.Duration,
	ackTimeout time.Duration,
) *SessionManager {
	return &SessionManager{
		sessions:        make(map[string]*clientSession),
		expectedQueries: expectedQueries,
		expectedEOFs:    expectedEOFs,
		writeTimeout:    writeTimeout,
		ackTimeout:      ackTimeout,
	}
}

func (sm *SessionManager) CreateSession(clientID string, conn net.Conn) *clientSession {
	session := newClientSession(clientID, conn, sm.expectedQueries, sm.expectedEOFs, sm.writeTimeout, sm.ackTimeout)

	sm.sessionsLock.Lock()
	sm.sessions[clientID] = session
	sm.sessionsLock.Unlock()

	go session.runSender(sm.Unregister)
	return session
}

func (sm *SessionManager) Unregister(clientID string) {
	sm.sessionsLock.Lock()
	defer sm.sessionsLock.Unlock()
	delete(sm.sessions, clientID)
}

func (sm *SessionManager) Get(clientID string) *clientSession {
	sm.sessionsLock.RLock()
	defer sm.sessionsLock.RUnlock()
	return sm.sessions[clientID]
}
