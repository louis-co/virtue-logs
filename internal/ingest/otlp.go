package ingest

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	_ "google.golang.org/grpc/encoding/gzip" // negotiate standard Collector gRPC compression
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

// OTLPConnectionTimeout bounds TLS and HTTP/2 setup independently from RPCs.
// GracefulStop waits for unfinished handshakes. If both timers use the full
// grace period, a connection accepted just before a signal can cause a failed
// shutdown even when there are no active RPCs. Leave time for cleanup.
func OTLPConnectionTimeout(grace time.Duration) time.Duration {
	return min(grace-min(grace/4, 500*time.Millisecond), 120*time.Second)
}

func (s *Server) ingestOTLP(b *Batch, w http.ResponseWriter, r *http.Request) error {
	asJSON, err := telemetryJSON(r)
	if err != nil {
		b.Skip(err)
		http.Error(w, err.Error(), http.StatusUnsupportedMediaType)
		return err
	}
	data, err := telemetryBody(r.Body, s.OTLPRequestLimit())
	if err != nil {
		return otlpFailure(b, w, asJSON, err)
	}
	req := new(collector.ExportLogsServiceRequest)
	order := otlpOrder{selecting: len(b.Options.MsgFields) != 0}
	if asJSON {
		err = otlpDecodeJSON(data, req, &order)
	} else {
		err = otlpDecodeProtobuf(data, req, &order)
	}
	if err != nil {
		// Decoder diagnostics may include raw attribute values. Do not send
		// them to access logs or back to the client.
		return otlpFailure(b, w, asJSON, fmt.Errorf("invalid OTLP LogsService export request"))
	}
	resp, err := s.exportOTLP(b, req, order.beforeBody)
	if err != nil {
		return err
	}
	return otlpResponse(w, asJSON, http.StatusOK, resp)
}

func otlpFailure(b *Batch, w http.ResponseWriter, asJSON bool, err error) error {
	b.Skip(err)
	return otlpResponse(w, asJSON, http.StatusBadRequest, status.New(codes.InvalidArgument, err.Error()).Proto())
}

// OTLP success and partial success use the same encoding as the request.
// An empty ExportLogsServiceResponse encodes as zero bytes or {}.
func otlpResponse(w http.ResponseWriter, asJSON bool, httpStatus int, msg proto.Message) error {
	var data []byte
	var err error
	if asJSON {
		w.Header().Set("Content-Type", "application/json")
		data, err = protojson.Marshal(msg)
	} else {
		w.Header().Set("Content-Type", "application/x-protobuf")
		data, err = proto.Marshal(msg)
	}
	if err != nil {
		return err
	}
	w.WriteHeader(httpStatus)
	_, err = w.Write(data)
	return err
}

type otlpLogsService struct {
	collector.UnimplementedLogsServiceServer
	server *Server
}

// OTLPRequestLimit bounds the uncompressed payload on both transports.
func (s *Server) OTLPRequestLimit() int64 {
	if limit := s.OpenTelemetryMaxRequestSize; limit > 0 {
		return min(s.RequestLimit(), limit)
	}
	return s.RequestLimit()
}

// RegisterGRPC registers the standard LogsService.Export method only. Callers
// control transport credentials, interceptors, receive limits and listen address.
func (s *Server) RegisterGRPC(g *grpc.Server) {
	service, method, _ := strings.Cut(strings.TrimPrefix(collector.LogsService_Export_FullMethodName, "/"), "/")
	g.RegisterService(&grpc.ServiceDesc{
		ServiceName: service,
		HandlerType: (*collector.LogsServiceServer)(nil),
		Methods:     []grpc.MethodDesc{{MethodName: method, Handler: otlpExportHandler}},
		Metadata:    collector.File_opentelemetry_proto_collector_logs_v1_logs_service_proto.Path(),
	}, &otlpLogsService{server: s})
}

// The generated handler separates body and attributes before interception.
// Decode into an empty schema so the standard protobuf codec leaves every
// field in its unknown-field buffer, in wire order. gRPC still handles gzip,
// receive limits and framing. Only the typed request and sparse positions
// pass to the interceptor, never the raw buffer.
func otlpExportHandler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	svc := srv.(*otlpLogsService)
	var envelope emptypb.Empty
	if err := dec(&envelope); err != nil {
		return nil, err
	}
	data := envelope.ProtoReflect().GetUnknown()
	if int64(len(data)) > svc.server.OTLPRequestLimit() {
		return nil, status.Error(codes.ResourceExhausted, "OTLP request exceeds configured limit")
	}
	req := new(collector.ExportLogsServiceRequest)
	// An interceptor can replace the selector metadata.
	order := otlpOrder{selecting: true}
	if err := otlpDecodeProtobuf(data, req, &order); err != nil {
		return nil, status.Error(codes.Internal, "invalid OTLP LogsService export request")
	}
	if interceptor == nil {
		return svc.export(ctx, req, order.beforeBody)
	}
	info := &grpc.UnaryServerInfo{Server: svc, FullMethod: collector.LogsService_Export_FullMethodName}
	return interceptor(ctx, req, info, func(ctx context.Context, in any) (any, error) {
		return svc.export(ctx, in.(*collector.ExportLogsServiceRequest), order.beforeBody)
	})
}

func (svc *otlpLogsService) Export(ctx context.Context, req *collector.ExportLogsServiceRequest) (*collector.ExportLogsServiceResponse, error) {
	return svc.export(ctx, req, nil)
}

func (svc *otlpLogsService) export(ctx context.Context, req *collector.ExportLogsServiceRequest, beforeBody map[*logs.LogRecord]int) (*collector.ExportLogsServiceResponse, error) {
	h := make(http.Header)
	md, _ := metadata.FromIncomingContext(ctx)
	for k, values := range md {
		switch {
		case k == "accountid", k == "projectid", strings.HasPrefix(k, "vl-"):
			h[http.CanonicalHeaderKey(k)] = values
		}
	}
	t, err := logdata.TenantFromHeader(h)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	opts, err := ParseOptions(&http.Request{Header: h, URL: &url.URL{}})
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	s := svc.server
	if err = s.enter(ctx); err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return nil, status.Error(codes.ResourceExhausted, "too many concurrent inserts")
	}
	defer s.gate.Leave()
	b := s.NewBatch(ctx, "opentelemetry", t, opts)
	b.stats.Requests.Add(1)
	if int64(proto.Size(req)) > s.OTLPRequestLimit() {
		err := status.Error(codes.ResourceExhausted, "OTLP request exceeds configured limit")
		b.Skip(err)
		return nil, err
	}
	resp, err := s.exportOTLP(b, req, beforeBody)
	if err == nil {
		err = b.Flush()
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		if err == ErrStreamConflict {
			return nil, status.Error(codes.Unavailable, ErrStreamConflict.Error())
		}
		return nil, status.Error(codes.Unavailable, "log storage unavailable")
	}
	return resp, nil
}
