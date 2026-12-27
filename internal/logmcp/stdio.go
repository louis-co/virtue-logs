package logmcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
)

// ServeStdio processes one UTF-8 JSON-RPC message per line. Keep reading
// notifications while tool calls are in flight so cancellation can interrupt
// a blocked upstream read. EOF lets already submitted calls finish.
func (s *Server) ServeStdio(parent context.Context, in io.Reader, out io.Writer) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	rd := bufio.NewReaderSize(in, maxRPCBytes+1)
	enc := json.NewEncoder(out)
	var output, lock sync.Mutex
	var writeErr error
	send := func(reply *response) {
		if reply == nil {
			return
		}
		output.Lock()
		defer output.Unlock()
		if writeErr == nil {
			if writeErr = enc.Encode(reply); writeErr != nil {
				cancel()
			}
		}
	}
	var workers sync.WaitGroup
	active := make(map[string]context.CancelFunc)
	submit := func(line []byte) {
		req, bad := parseRequest(line)
		if bad != nil {
			send(bad)
			return
		}
		if req.id == nil {
			if req.method == "notifications/cancelled" {
				if id, ok := requestKey(req.params["requestId"]); ok {
					lock.Lock()
					if stop := active[id]; stop != nil {
						stop()
					}
					lock.Unlock()
				}
			}
			return
		}
		lock.Lock()
		if active[req.key] != nil {
			lock.Unlock()
			send(rpcFailure(req.id, -32600, "Duplicate active request id"))
			return
		}
		if req.method != "tools/call" {
			lock.Unlock()
			send(s.dispatch(ctx, req))
			return
		}
		if len(active) >= maxOperations {
			lock.Unlock()
			send(rpcFailure(req.id, -32603, "Too many active requests"))
			return
		}
		child, stop := context.WithCancel(ctx)
		active[req.key] = stop
		lock.Unlock()
		workers.Go(func() {
			defer stop()
			reply := s.dispatch(child, req)
			lock.Lock()
			delete(active, req.key)
			canceled := child.Err() != nil
			lock.Unlock()
			if !canceled {
				send(reply)
			}
		})
	}
	var readErr error
	for ctx.Err() == nil {
		line, err := rd.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) || len(bytes.TrimSuffix(line, []byte{'\n'})) > maxRPCBytes {
			for errors.Is(err, bufio.ErrBufferFull) {
				_, err = rd.ReadSlice('\n')
			}
			send(rpcFailure(nil, -32600, "Request exceeds 1 MiB"))
		} else if line = bytes.TrimSpace(line); len(line) > 0 {
			submit(line)
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				readErr = err
				cancel()
			}
			break
		}
	}
	workers.Wait()
	if writeErr != nil {
		return writeErr
	}
	if parent.Err() != nil {
		return parent.Err()
	}
	return readErr
}
