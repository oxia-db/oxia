// Copyright 2023-2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/pkg/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	pb "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/oxia-db/oxia/oxiad/common/rpc"

	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/failpoint"
	"github.com/oxia-db/oxia/common/proto"
	"github.com/oxia-db/oxia/oxiad/common/rpc/auth"
)

const (
	oxiaCoordination   = "replication.OxiaCoordination"
	oxiaLogReplication = "replication.OxiaLogReplication"
	oxiaClient         = "io.oxia.proto.v1.OxiaClient"
)

type maelstromGrpcProvider struct {
	sync.Mutex
	services map[string]any

	replicateStreams map[string]*maelstromReplicateServerStream

	// Streams that already terminated: late messages for them are dropped
	// instead of resurrecting the stream mid-sequence. Grows by one small
	// entry per stream ever created, which is fine for a Maelstrom run.
	deadStreams map[string]bool

	// The health probes are answered with it, so that the coordinator can
	// tell when the kill nemesis restarted the data server, see
	// maelstromCoordinatorRpcProvider.probeSucceeded
	processId int64
}

func newMaelstromGrpcProvider() *maelstromGrpcProvider {
	return &maelstromGrpcProvider{
		services:         make(map[string]any),
		replicateStreams: make(map[string]*maelstromReplicateServerStream),
		deadStreams:      make(map[string]bool),
		processId:        int64(os.Getpid()),
	}
}

func (m *maelstromGrpcProvider) StartGrpcServer(name, _ string, registerFunc func(grpc.ServiceRegistrar),
	_ *tls.Config, _ *auth.Options, _ *rpc.Interceptors) (rpc.GrpcServer, error) {
	slog.Info(
		"Start Grpc server",
		slog.String("name", name),
	)

	registerFunc(m)
	return &maelstromGrpcServer{}, nil
}

func (m *maelstromGrpcProvider) RegisterService(desc *grpc.ServiceDesc, impl any) {
	slog.Info(
		"RegisterService",
		slog.String("service-name", desc.ServiceName),
	)
	m.services[desc.ServiceName] = impl
}

func (m *maelstromGrpcProvider) HandleOxiaRequest(msgType MsgType, msg *Message[OxiaMessage], message pb.Message) {
	switch msgType {
	case MsgTypeNewTermRequest:
		if fr, err := m.getService(oxiaCoordination).(proto.OxiaCoordinationServer).NewTerm(context.Background(), message.(*proto.NewTermRequest)); err != nil {
			sendError(msg.Body.MsgId, msg.Src, err)
		} else {
			m.sendResponse(msg, MsgTypeNewTermResponse, fr)
		}

	case MsgTypeBecomeLeaderRequest:
		if blr, err := m.getService(oxiaCoordination).(proto.OxiaCoordinationServer).BecomeLeader(context.Background(), message.(*proto.BecomeLeaderRequest)); err != nil {
			sendError(msg.Body.MsgId, msg.Src, err)
		} else {
			m.sendResponse(msg, MsgTypeBecomeLeaderResponse, blr)
		}

	case MsgTypeAddFollowerRequest:
		if afr, err := m.getService(oxiaCoordination).(proto.OxiaCoordinationServer).AddFollower(context.Background(), message.(*proto.AddFollowerRequest)); err != nil {
			sendError(msg.Body.MsgId, msg.Src, err)
		} else {
			m.sendResponse(msg, MsgTypeAddFollowerResponse, afr)
		}

	case MsgTypeTruncateRequest:
		if tr, err := m.getService(oxiaLogReplication).(proto.OxiaLogReplicationServer).Truncate(context.Background(), message.(*proto.TruncateRequest)); err != nil {
			sendError(msg.Body.MsgId, msg.Src, err)
		} else {
			m.sendResponse(msg, MsgTypeTruncateResponse, tr)
		}

	case MsgTypeGetStatusRequest:
		if gsr, err := m.getService(oxiaCoordination).(proto.OxiaCoordinationServer).GetStatus(context.Background(), message.(*proto.GetStatusRequest)); err != nil {
			sendError(msg.Body.MsgId, msg.Src, err)
		} else {
			m.sendResponse(msg, MsgTypeGetStatusResponse, gsr)
		}

	case MsgTypeDeleteShardRequest:
		if dsr, err := m.getService(oxiaCoordination).(proto.OxiaCoordinationServer).DeleteShard(context.Background(), message.(*proto.DeleteShardRequest)); err != nil {
			sendError(msg.Body.MsgId, msg.Src, err)
		} else {
			m.sendResponse(msg, MsgTypeDeleteShardResponse, dsr)
		}

	case MsgTypeHealthCheck:
		m.sendResponse(msg, MsgTypeHealthCheckOk, wrapperspb.Int64(m.processId))
	default:
		sendError(msg.Body.MsgId, msg.Src, errors.Errorf("unknown request type %s", msgType))
	}
}

func (m *maelstromGrpcProvider) HandleOxiaStreamRequest(msgType MsgType, msg *Message[OxiaStreamMessage], message pb.Message) {
	slog.Info(
		"HandleOxiaStreamRequest",
		slog.Any("msg-type", msgType),
	)
	switch msgType {
	case MsgTypeAppend:
		key := fmt.Sprintf("%s-%d", msg.Src, msg.Body.StreamId)

		m.Lock()
		if m.deadStreams[key] {
			m.Unlock()
			// The stream already terminated on this side: remind the peer, in
			// case the first notification was lost in a partition, so its
			// cursor stops pushing into the void and reconnects.
			sendStreamError(msg.Src, msg.Body.StreamId)
			return
		}
		stream, alreadyCreated := m.replicateStreams[key]
		if !alreadyCreated {
			stream = newMaelstromReplicateServerStream(msg)
			m.replicateStreams[key] = stream

			go m.runReplicateStream(key, stream)
		}
		m.Unlock()

		stream.deliver(msg.Body.Seq, message.(*proto.Append))
	default:
		slog.Info(
			"HandleOxiaStreamRequest with unsupported message",
			slog.Any("msg-type", msgType),
		)
	}
}

// runReplicateStream runs the Replicate handler for one server-side stream
// and, when the handler exits (error or graceful close), tears the stream
// down: late messages are dropped and the peer is told so that its follower
// cursor can reconnect. gRPC gives all of this for free at the transport
// level; over Maelstrom's fire-and-forget messages it has to be explicit,
// otherwise a failed stream leaves the leader pushing entries nobody reads.
func (m *maelstromGrpcProvider) runReplicateStream(key string, stream *maelstromReplicateServerStream) {
	err := m.getService(oxiaLogReplication).(proto.OxiaLogReplicationServer).Replicate(stream)
	if err != nil {
		slog.Warn(
			"failed to call replicate",
			slog.Any("error", err),
		)
	}

	m.Lock()
	delete(m.replicateStreams, key)
	m.deadStreams[key] = true
	m.Unlock()

	stream.close()
	sendStreamError(stream.client, stream.streamId)
}

// HandleStreamError closes the server side of a replicate stream after the
// peer (the leader owning the client side) declared it dead.
func (m *maelstromGrpcProvider) HandleStreamError(src string, streamId int64) {
	key := fmt.Sprintf("%s-%d", src, streamId)

	m.Lock()
	stream, ok := m.replicateStreams[key]
	m.Unlock()

	if ok {
		// Unblocks the handler's Recv(); runReplicateStream completes the
		// teardown.
		stream.close()
	}
}

// HandleClientRequest serves a request of the Maelstrom lin-kv workload in the
// background, and fails if msgType is not one.
func (m *maelstromGrpcProvider) HandleClientRequest(msgType MsgType, msg any) error {
	switch msgType {
	case MsgTypeWrite, MsgTypeRead, MsgTypeCas:
		go m.serveClientRequest(msgType, msg)
		return nil
	default:
		return errors.Errorf("unexpected request %s", msgType)
	}
}

func (m *maelstromGrpcProvider) serveClientRequest(msgType MsgType, msg any) {
	switch msgType {
	case MsgTypeWrite:
		w := msg.(*Message[Write])
		if res, err := m.write(&proto.WriteRequest{
			Shard: pb.Int64(0),
			Puts: []*proto.PutRequest{{
				Key:               fmt.Sprintf("%d", w.Body.Key),
				Value:             []byte(fmt.Sprintf("%d", w.Body.Value)),
				ExpectedVersionId: nil,
			}},
		}); err != nil {
			sendError(w.Body.MsgId, w.Src, err)
		} else if res.Puts[0].Status != proto.Status_OK {
			sendError(w.Body.MsgId, w.Src, errors.Errorf("Failed to perform write op: %#v", res.Puts[0].Status))
		} else {
			// Ok
			if err := sendResponse(&Message[BaseMessageBody]{
				Src:  thisNode,
				Dest: w.Src,
				Body: BaseMessageBody{
					Type:      MsgTypeWriteOk,
					InReplyTo: &w.Body.MsgId,
				},
			}); err != nil {
				sendError(w.Body.MsgId, w.Src, err)
			}
		}

	case MsgTypeRead:
		r := msg.(*Message[Read])
		stream := newMaelstromReadServerStream()
		err := m.getService(oxiaClient).(proto.OxiaClientServer).Read(&proto.ReadRequest{
			Shard: pb.Int64(0),
			Gets: []*proto.GetRequest{{
				Key:          fmt.Sprintf("%d", r.Body.Key),
				IncludeValue: true,
			}},
		}, stream)
		if err != nil {
			sendError(r.Body.MsgId, r.Src, err)
			return
		}
		res := <-stream.ch
		switch {
		case res.Gets[0].Status == proto.Status_KEY_NOT_FOUND:
			sendErrorWithCode(r.Body.MsgId, r.Src, 20, "key-does-not-exist")
		case res.Gets[0].Status != proto.Status_OK:
			sendError(r.Body.MsgId, r.Src, errors.Errorf("Failed to perform write op: %#v", res.Gets[0].Status))
		default:
			// Ok
			var value int64
			if _, err := fmt.Sscanf(string(res.Gets[0].Value), "%d", &value); err != nil {
				sendError(r.Body.MsgId, r.Src, errors.Wrap(err, "invalid stored value"))
				return
			}
			if err := sendResponse(&Message[ReadResponse]{
				Src:  thisNode,
				Dest: r.Src,
				Body: ReadResponse{
					BaseMessageBody: BaseMessageBody{
						Type:      MsgTypeReadOk,
						InReplyTo: &r.Body.MsgId,
					},
					Value: value,
				},
			}); err != nil {
				sendError(r.Body.MsgId, r.Src, err)
			}
		}

	default:
		// MsgTypeCas, the last request that HandleClientRequest accepts
		c := msg.(*Message[Cas])
		stream := newMaelstromReadServerStream()
		err := m.getService(oxiaClient).(proto.OxiaClientServer).Read(&proto.ReadRequest{
			Shard: pb.Int64(0),
			Gets: []*proto.GetRequest{{
				Key:          fmt.Sprintf("%d", c.Body.Key),
				IncludeValue: true,
			}},
		}, stream)
		if err != nil {
			sendError(c.Body.MsgId, c.Src, err)
			return
		}
		res := <-stream.ch
		if res.Gets[0].Status == proto.Status_KEY_NOT_FOUND {
			sendErrorWithCode(c.Body.MsgId, c.Src, 20, "key-does-not-exist")
			return
		} else if res.Gets[0].Status != proto.Status_OK {
			sendError(c.Body.MsgId, c.Src, errors.Errorf("Failed to perform write op: %#v", res.Gets[0].Status))
			return
		}

		// Check the existing value
		var existingValue int64
		if _, err := fmt.Sscanf(string(res.Gets[0].Value), "%d", &existingValue); err != nil {
			sendError(c.Body.MsgId, c.Src, errors.Wrap(err, "invalid stored value"))
			return
		}
		if existingValue != c.Body.From {
			sendErrorWithCode(c.Body.MsgId, c.Src, 22, "precondition-failed")
			return
		}

		// Write it back with conditional write
		if writeRes, err := m.write(&proto.WriteRequest{
			Shard: pb.Int64(0),
			Puts: []*proto.PutRequest{{
				Key:               fmt.Sprintf("%d", c.Body.Key),
				Value:             []byte(fmt.Sprintf("%d", c.Body.To)),
				ExpectedVersionId: pb.Int64(res.Gets[0].Version.VersionId),
			}},
		}); err != nil {
			sendError(c.Body.MsgId, c.Src, err)
		} else if writeRes.Puts[0].Status != proto.Status_OK {
			sendError(c.Body.MsgId, c.Src, errors.Errorf("Failed to perform write op: %#v", writeRes.Puts[0].Status))
		} else {
			// Ok
			if err := sendResponse(&Message[BaseMessageBody]{
				Src:  thisNode,
				Dest: c.Src,
				Body: BaseMessageBody{
					Type:      MsgTypeCasOk,
					InReplyTo: &c.Body.MsgId,
				},
			}); err != nil {
				sendError(c.Body.MsgId, c.Src, err)
			}
		}
	}
}

func (m *maelstromGrpcProvider) sendResponse(req *Message[OxiaMessage], msgType MsgType, response pb.Message) {
	oxiaMsg, err := toJSON(response)
	if err != nil {
		sendError(req.Body.MsgId, req.Src, err)
		return
	}
	if err := sendResponse(&Message[OxiaMessage]{
		Src:  thisNode,
		Dest: req.Src,
		Body: OxiaMessage{
			BaseMessageBody: BaseMessageBody{
				Type:      msgType,
				MsgId:     msgIdGenerator.Add(1),
				InReplyTo: &req.Body.MsgId,
			},
			OxiaMsg: oxiaMsg,
		},
	}); err != nil {
		sendError(req.Body.MsgId, req.Src, err)
	}
}

func (m *maelstromGrpcProvider) getService(name string) any {
	r, ok := m.services[name]
	if !ok {
		slog.Error(
			"Service not found",
			slog.String("service", name),
		)
	}

	return r
}

// write applies one write through the WriteStream handler, on a stream of its
// own that ends once the response arrives, as the unary call did.
func (m *maelstromGrpcProvider) write(request *proto.WriteRequest) (*proto.WriteResponse, error) {
	ctx, cancel := context.WithCancel(metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		constant.MetadataShardId, fmt.Sprintf("%d", request.GetShard()),
		constant.MetadataNamespace, constant.DefaultNamespace,
	)))
	defer cancel()

	stream := newMaelstromWriteServerStream(ctx, request)
	finished := make(chan error, 1)
	go func() {
		finished <- m.getService(oxiaClient).(proto.OxiaClientServer).WriteStream(stream)
	}()

	select {
	case response := <-stream.responses:
		return response, nil
	case err := <-finished:
		if err == nil {
			err = errors.New("write stream closed without a response")
		}
		return nil, err
	}
}

// maelstromWriteServerStream is the server side of a write stream that
// carries a single request: after it, Recv blocks until the stream's context
// is done, so the handler keeps the stream open until the response is read.
type maelstromWriteServerStream struct {
	BaseStream
	ctx       context.Context
	request   *proto.WriteRequest
	responses chan *proto.WriteResponse
}

func newMaelstromWriteServerStream(ctx context.Context, request *proto.WriteRequest) *maelstromWriteServerStream {
	return &maelstromWriteServerStream{
		ctx:       ctx,
		request:   request,
		responses: make(chan *proto.WriteResponse, 1),
	}
}

func (m *maelstromWriteServerStream) Context() context.Context {
	return m.ctx
}

func (m *maelstromWriteServerStream) Recv() (*proto.WriteRequest, error) {
	if request := m.request; request != nil {
		m.request = nil
		return request, nil
	}
	<-m.ctx.Done()
	return nil, io.EOF
}

func (m *maelstromWriteServerStream) Send(response *proto.WriteResponse) error {
	select {
	case m.responses <- response:
		return nil
	case <-m.ctx.Done():
		return m.ctx.Err()
	}
}

func (m *maelstromWriteServerStream) SetHeader(metadata.MD) error {
	panic("not implemented")
}

func (m *maelstromWriteServerStream) SendHeader(metadata.MD) error {
	panic("not implemented")
}

func (m *maelstromWriteServerStream) SetTrailer(metadata.MD) {
	panic("not implemented")
}

func newMaelstromReadServerStream() *maelstromReadServerStream {
	return &maelstromReadServerStream{
		ch: make(chan *proto.ReadResponse, 1),
	}
}

type maelstromReadServerStream struct {
	BaseStream
	ch chan *proto.ReadResponse
}

func (m *maelstromReadServerStream) Send(response *proto.ReadResponse) error {
	m.ch <- response
	return nil
}

func (m *maelstromReadServerStream) SetHeader(metadata.MD) error {
	panic("not implemented")
}

func (m *maelstromReadServerStream) SendHeader(metadata.MD) error {
	panic("not implemented")
}

func (m *maelstromReadServerStream) SetTrailer(metadata.MD) {
	panic("not implemented")
}

type maelstromGrpcServer struct {
}

func (m *maelstromGrpcServer) Close() error {
	return nil
}

func (m *maelstromGrpcServer) Port() int {
	return 0
}

// How long an append that arrived ahead of its turn waits for the missing
// ones before the stream is considered broken, see
// maelstromReplicateServerStream.deliver. Well above the reordering window of
// the latencies Maelstrom tests run with (0-20ms for --latency 10
// --latency-dist uniform).
var replicateStreamGapTimeout = time.Second

type maelstromReplicateServerStream struct {
	BaseStream

	requests   chan *proto.Append
	done       chan struct{}
	closeOnce  sync.Once
	streamId   int64
	client     string
	failpoints *failpoint.Failpoints

	// Appends that arrived ahead of their turn, by sequence number
	seqMutex sync.Mutex
	nextSeq  int64
	early    map[int64]*proto.Append
	gapTimer *time.Timer
}

func (m *maelstromReplicateServerStream) SetHeader(metadata.MD) error {
	panic("implement me")
}

func (m *maelstromReplicateServerStream) Send(response *proto.Ack) error {
	select {
	case <-m.done:
		return errors.New("replicate stream is closed")
	default:
	}

	oxiaMsg, err := toJSON(response)
	if err != nil {
		return err
	}
	return sendResponse(&Message[OxiaStreamMessage]{
		Src:  thisNode,
		Dest: m.client,
		Body: OxiaStreamMessage{
			BaseMessageBody: BaseMessageBody{
				Type:  MsgTypeAck,
				MsgId: msgIdGenerator.Add(1),
			},
			OxiaMsg:  oxiaMsg,
			StreamId: m.streamId,
		},
	})
}

func (m *maelstromReplicateServerStream) Recv() (*proto.Append, error) {
	// Check the reset first: a plain select picks randomly among ready cases,
	// which would keep draining buffered entries after a close. A stream
	// reset discards what is still buffered, like a transport-level reset
	// does, so once close is observed no entry is ever delivered.
	select {
	case <-m.done:
		return nil, io.EOF
	default:
	}

	select {
	case req := <-m.requests:
		return req, nil
	case <-m.done:
		return nil, io.EOF
	}
}

// deliver hands the appends to the Replicate handler in the order the leader
// sent them, as a gRPC stream does. Maelstrom delivers every message after
// its own random latency, so appends sent back to back overtake each other:
// the backlog a leader pushes when a partition heals arrives shuffled, and
// the follower would reject the first entry out of place, on every retry. An
// append that arrives early waits for the ones before it. If the gap is still
// open after replicateStreamGapTimeout, the missing appends were lost (e.g.
// in a partition) and the stream is reset, like a broken connection, so that
// the leader re-establishes it.
func (m *maelstromReplicateServerStream) deliver(seq int64, req *proto.Append) {
	m.seqMutex.Lock()
	defer m.seqMutex.Unlock()

	if seq < m.nextSeq {
		return
	}
	m.early[seq] = req

	advanced := false
	for next, ok := m.early[m.nextSeq]; ok; next, ok = m.early[m.nextSeq] {
		delete(m.early, m.nextSeq)
		m.nextSeq++
		advanced = true
		m.push(next)
	}

	if len(m.early) == 0 {
		m.stopGapTimer()
		return
	}
	if advanced || m.gapTimer == nil {
		// Give the append at nextSeq, which is missing, its time to arrive
		m.stopGapTimer()
		gap := m.nextSeq
		m.gapTimer = time.AfterFunc(replicateStreamGapTimeout, func() { m.onGapTimeout(gap) })
	}
}

func (m *maelstromReplicateServerStream) stopGapTimer() {
	if m.gapTimer != nil {
		m.gapTimer.Stop()
		m.gapTimer = nil
	}
}

func (m *maelstromReplicateServerStream) onGapTimeout(gap int64) {
	select {
	case <-m.done:
		return
	default:
	}

	m.seqMutex.Lock()
	lost := m.nextSeq == gap && len(m.early) > 0
	m.seqMutex.Unlock()

	if lost {
		slog.Warn(
			"Replicate stream lost appends, resetting it",
			slog.Int64("stream-id", m.streamId),
			slog.Int64("missing-seq", gap),
		)
		m.close()
	}
}

// push hands an entry to the Replicate handler without ever blocking the
// dispatcher: entries for a dead stream are dropped (best effort here — an
// entry racing with a concurrent close may still be buffered, but Recv never
// delivers past the close), and a stream whose handler stopped draining is
// closed rather than piling up goroutines.
func (m *maelstromReplicateServerStream) push(req *proto.Append) {
	select {
	case <-m.done:
		return
	default:
	}
	if err := m.failpoints.Trigger("push.beforeSend"); err != nil {
		m.close()
	}

	select {
	case m.requests <- req:
	case <-m.done:
	default:
		slog.Warn(
			"Replicate stream buffer overflow, closing stream",
			slog.Int64("stream-id", m.streamId),
		)
		m.close()
	}
}

func (m *maelstromReplicateServerStream) close() {
	m.closeOnce.Do(func() { close(m.done) })
}

func (m *maelstromReplicateServerStream) Context() context.Context {
	md := metadata.New(map[string]string{
		"shard-id":  "0",
		"namespace": "default",
	})
	return metadata.NewIncomingContext(context.Background(), md)
}

func newMaelstromReplicateServerStream(msg *Message[OxiaStreamMessage]) *maelstromReplicateServerStream {
	return &maelstromReplicateServerStream{
		client:   msg.Src,
		streamId: msg.Body.StreamId,
		requests: make(chan *proto.Append, 1024),
		done:     make(chan struct{}),
		early:    make(map[int64]*proto.Append),
	}
}
