package senders

import (
	"context"
	"net"
	"testing"

	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type grpcRelay struct {
	collector.UnimplementedLogsServiceServer
	target  collector.LogsServiceClient
	capture *relay
}

func (g *relay) grpc(t *testing.T, addr string) string {
	cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithNoProxy())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	collector.RegisterLogsServiceServer(srv, &grpcRelay{capture: g, target: collector.NewLogsServiceClient(cc)})
	t.Cleanup(srv.Stop)
	go func() { _ = srv.Serve(l) }()
	return l.Addr().String()
}

func (proxy *grpcRelay) Export(ctx context.Context, req *collector.ExportLogsServiceRequest) (*collector.ExportLogsServiceResponse, error) {
	g := proxy.capture
	md, _ := metadata.FromIncomingContext(ctx)
	forward := metadata.MD{}
	for _, k := range []string{"accountid", "projectid", "vl-stream-fields"} {
		if values := md.Get(k); len(values) == 1 {
			forward.Set(k, values[0])
		} else {
			return nil, status.Errorf(codes.InvalidArgument, "missing %s", k)
		}
	}
	// gRPC has already decoded the frame. Preserve a canonical protobuf
	// representation for content assertions, independent of compression.
	data, err := proto.Marshal(req)
	if err != nil {
		return nil, err
	}
	x := exchange{method: "gRPC", path: g.path, media: "application/grpc", tenant: forward.Get("accountid")[0] + ":" + forward.Get("projectid")[0], data: data}
	defer func() { g.mu.Lock(); g.history = append(g.history, x); g.mu.Unlock() }()
	g.mu.Lock()
	reject := g.retry && !g.rejected
	if reject {
		g.rejected = true
	}
	g.mu.Unlock()
	if reject {
		x.status = 503
		return nil, status.Error(codes.Unavailable, "synthetic failure before commit")
	}
	out, err := proxy.target.Export(metadata.NewOutgoingContext(ctx, forward), req, grpc.UseCompressor("gzip"))
	if err != nil {
		x.status = 500
		return nil, err
	}
	x.status = 200
	for _, rl := range req.ResourceLogs {
		for _, sl := range rl.ScopeLogs {
			x.accepted += len(sl.LogRecords)
		}
	}
	x.accepted -= int(out.GetPartialSuccess().GetRejectedLogRecords())
	x.reply, _ = proto.Marshal(out)
	return out, nil
}
