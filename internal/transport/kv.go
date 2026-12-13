package transport

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/Vishwa173/Atlas/internal/kv"
	pb "github.com/Vishwa173/Atlas/proto"
)

// KVService serves the client API over gRPC by submitting each request to a
// key-value server. It implements pb.KVServer.
//
// Outcomes the client can act on travel in the response's Err field. Any
// other failure, such as a stopped server, is a gRPC Unavailable error,
// which a client treats like an unreachable node.
type KVService struct {
	pb.UnimplementedKVServer
	id int
	s  Backend
}

// Backend is what a KVService serves: a key-value server that accepts
// requests and reports its status. *kv.Server implements it.
type Backend interface {
	kv.Conn
	Status() kv.Status
}

// NewKVService returns a service for node id that submits requests to s.
func NewKVService(id int, s Backend) *KVService {
	return &KVService{id: id, s: s}
}

// Status implements pb.KVServer.
func (svc *KVService) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	st := svc.s.Status()
	return &pb.StatusResponse{Id: int32(svc.id), Term: st.Term, IsLeader: st.IsLeader, Applied: st.Applied}, nil
}

// Get implements pb.KVServer.
func (svc *KVService) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	v, err := svc.s.Submit(ctx, kv.Op{Kind: kv.OpGet, ClientID: req.ClientId, Seq: req.Seq, Key: req.Key})
	code, err := toCode(err)
	return &pb.GetResponse{Err: code, Value: v}, err
}

// Put implements pb.KVServer.
func (svc *KVService) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	_, err := svc.s.Submit(ctx, kv.Op{Kind: kv.OpPut, ClientID: req.ClientId, Seq: req.Seq, Key: req.Key, Value: req.Value})
	code, err := toCode(err)
	return &pb.PutResponse{Err: code}, err
}

// Append implements pb.KVServer.
func (svc *KVService) Append(ctx context.Context, req *pb.AppendRequest) (*pb.AppendResponse, error) {
	_, err := svc.s.Submit(ctx, kv.Op{Kind: kv.OpAppend, ClientID: req.ClientId, Seq: req.Seq, Key: req.Key, Value: req.Value})
	code, err := toCode(err)
	return &pb.AppendResponse{Err: code}, err
}

// Delete implements pb.KVServer.
func (svc *KVService) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	_, err := svc.s.Submit(ctx, kv.Op{Kind: kv.OpDelete, ClientID: req.ClientId, Seq: req.Seq, Key: req.Key})
	code, err := toCode(err)
	return &pb.DeleteResponse{Err: code}, err
}

// toCode maps a Submit error to the Err code sent to the client, or to a
// gRPC error for failures that have no code.
func toCode(err error) (pb.Err, error) {
	switch {
	case err == nil:
		return pb.Err_OK, nil
	case errors.Is(err, kv.ErrWrongLeader):
		return pb.Err_WRONG_LEADER, nil
	case errors.Is(err, kv.ErrTimeout):
		return pb.Err_TIMEOUT, nil
	case errors.Is(err, kv.ErrNoKey):
		return pb.Err_NOT_FOUND, nil
	case errors.Is(err, kv.ErrReservedKey):
		return pb.Err_RESERVED_KEY, nil
	default:
		return pb.Err_OK, status.Error(codes.Unavailable, err.Error())
	}
}

// fromCode is the inverse of toCode.
func fromCode(code pb.Err) error {
	switch code {
	case pb.Err_OK:
		return nil
	case pb.Err_WRONG_LEADER:
		return kv.ErrWrongLeader
	case pb.Err_TIMEOUT:
		return kv.ErrTimeout
	case pb.Err_NOT_FOUND:
		return kv.ErrNoKey
	case pb.Err_RESERVED_KEY:
		return kv.ErrReservedKey
	default:
		return fmt.Errorf("transport: unknown error code %d", code)
	}
}

// DefaultAttemptTimeout bounds one request to one server, so that a Clerk
// moves on from a node that has stopped answering. It is above the
// server's own request timeout, so a server normally answers TIMEOUT first.
const DefaultAttemptTimeout = 2 * time.Second

// KVConn is a client connection to one node's KV service. It implements
// kv.Conn, so a kv.Clerk can use it.
type KVConn struct {
	conn    *grpc.ClientConn
	client  pb.KVClient
	timeout time.Duration
}

// DialKV prepares a connection to the KV service at addr. It connects
// lazily, so the node need not be up yet.
func DialKV(addr string, timeout time.Duration) (*KVConn, error) {
	if timeout == 0 {
		timeout = DefaultAttemptTimeout
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &KVConn{conn: conn, client: pb.NewKVClient(conn), timeout: timeout}, nil
}

// Status asks the node for its status.
func (c *KVConn) Status(ctx context.Context) (*pb.StatusResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.client.Status(ctx, &pb.StatusRequest{})
}

// Close closes the connection.
func (c *KVConn) Close() error {
	return c.conn.Close()
}

// Submit implements kv.Conn.
func (c *KVConn) Submit(ctx context.Context, op kv.Op) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	switch op.Kind {
	case kv.OpGet:
		resp, err := c.client.Get(ctx, &pb.GetRequest{Key: op.Key, ClientId: op.ClientID, Seq: op.Seq})
		if err != nil {
			return nil, err
		}
		return resp.Value, fromCode(resp.Err)
	case kv.OpPut:
		resp, err := c.client.Put(ctx, &pb.PutRequest{Key: op.Key, Value: op.Value, ClientId: op.ClientID, Seq: op.Seq})
		if err != nil {
			return nil, err
		}
		return nil, fromCode(resp.Err)
	case kv.OpAppend:
		resp, err := c.client.Append(ctx, &pb.AppendRequest{Key: op.Key, Value: op.Value, ClientId: op.ClientID, Seq: op.Seq})
		if err != nil {
			return nil, err
		}
		return nil, fromCode(resp.Err)
	case kv.OpDelete:
		resp, err := c.client.Delete(ctx, &pb.DeleteRequest{Key: op.Key, ClientId: op.ClientID, Seq: op.Seq})
		if err != nil {
			return nil, err
		}
		return nil, fromCode(resp.Err)
	default:
		return nil, fmt.Errorf("transport: invalid op kind %d", op.Kind)
	}
}
