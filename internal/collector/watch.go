package collector

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"time"
)

// Watches are invalidation signals only. A change, expired resource version
// or lost stream triggers a complete, authorized relist before the next poll.
// Event bodies never enter the metadata used for filtering or log enrichment.
type podWatch struct {
	started time.Time
	cancel  context.CancelFunc
	done    chan struct{}
	err     error
}

func (p *podCatalog) startWatch(ctx context.Context, version string) *podWatch {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	w := &podWatch{started: time.Now(), cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(w.done)
		defer cancel()
		w.err = p.watch(ctx, version)
	}()
	return w
}

func (w *podWatch) stop() {
	if w != nil {
		w.cancel()
		<-w.done
	}
}

func (w *podWatch) wait(ctx context.Context, pause time.Duration) bool {
	if w == nil {
		return sleepFor(ctx, pause)
	}
	timer := time.NewTimer(pause)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
	case <-w.done:
	}
	return true
}

func (p *podCatalog) watch(ctx context.Context, version string) error {
	token, err := p.cfg.Bearer.read()
	if err != nil {
		return err
	}
	query := url.Values{
		"watch":               {"1"},
		"fieldSelector":       {"spec.nodeName=" + p.cfg.NodeName},
		"allowWatchBookmarks": {"true"},
		"resourceVersion":     {version},
		"timeoutSeconds":      {"25"},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.cfg.APIServer+"/api/v1/pods?"+query.Encode(), nil)
	if err != nil {
		return errors.New("cannot construct Kubernetes watch request")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	client := *p.client
	client.Timeout = 0 // The stream context caps the watch, including connection setup.
	res, err := client.Do(req)
	if err != nil {
		return errors.New("Kubernetes watch request failed")
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusGone {
		return nil
	}
	if res.StatusCode != http.StatusOK {
		return errors.New("Kubernetes watch unavailable")
	}
	dec := json.NewDecoder(io.LimitReader(res.Body, 16<<20))
	for {
		var event struct {
			Type   string
			Object struct{ Code int }
		}
		if err := dec.Decode(&event); err == io.EOF {
			return nil
		} else if err != nil {
			return errors.New("incomplete Kubernetes watch")
		}
		switch event.Type {
		case "BOOKMARK":
			continue
		case "ADDED", "MODIFIED", "DELETED":
			return nil
		case "ERROR":
			if event.Object.Code == http.StatusGone {
				return nil
			}
		}
		return errors.New("unexpected Kubernetes watch event")
	}
}
