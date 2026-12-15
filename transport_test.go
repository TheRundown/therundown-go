package therundown

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

// stallingBody sends headers that promise a body, and then nothing until the client gives up.
func stallingBody(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Length", "1000")
	w.WriteHeader(200)
	w.(http.Flusher).Flush()
	<-r.Context().Done()
}

func TestTimeout(t *testing.T) {
	ctx := context.Background()
	t.Run("a server that never answers gives a timed-out ConnectionError", func(t *testing.T) {
		srv := newScripted(t, nil)
		c, sl := newTestClient(t, srv.URL, WithTimeout(100*time.Millisecond))
		start := time.Now()
		out, resp, err := c.Sports.List(ctx)
		if elapsed := time.Since(start); elapsed > 3*time.Second {
			t.Errorf("the call took %v", elapsed)
		}
		var conn *ConnectionError
		if !errors.As(err, &conn) {
			t.Fatalf("err = %v (%T), want a *ConnectionError", err, err)
		}
		if !conn.Timeout {
			t.Error("Timeout = false")
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Error("errors.Is(err, context.DeadlineExceeded) = false")
		}
		if errors.Is(err, context.Canceled) {
			t.Error("a timeout must not look like a cancellation")
		}
		if want := "therundown: the request timed out after 100ms"; err.Error() != want {
			t.Errorf("message = %q, want %q", err.Error(), want)
		}
		if out != nil || resp != nil {
			t.Errorf("out = %v, resp = %v, want nil", out, resp)
		}
		if srv.count() != 3 || len(sl.waits()) != 2 {
			t.Errorf("requests = %d, waits = %v, want every attempt to time out", srv.count(), sl.waits())
		}
	})
	t.Run("a server that stalls while sending the body is a timeout too", func(t *testing.T) {
		srv := serverWithHandler(t, stallingBody)
		c, _ := newTestClient(t, srv.URL, WithTimeout(100*time.Millisecond), WithMaxRetries(0))
		_, _, err := c.Sports.List(ctx)
		var conn *ConnectionError
		if !errors.As(err, &conn) || !conn.Timeout {
			t.Fatalf("err = %v, want a timed-out *ConnectionError", err)
		}
		if want := "therundown: the request timed out after 100ms"; err.Error() != want {
			t.Errorf("message = %q", err.Error())
		}
	})
}

func TestCallerContext(t *testing.T) {
	t.Run("an already cancelled context returns context.Canceled and sends nothing", func(t *testing.T) {
		srv := newScripted(t)
		c, sl := newTestClient(t, srv.URL)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		out, resp, err := c.Sports.List(ctx)
		if err != context.Canceled {
			t.Errorf("err = %v (%T), want exactly context.Canceled", err, err)
		}
		if out != nil || resp != nil {
			t.Errorf("out = %v, resp = %v", out, resp)
		}
		if srv.count() != 0 || len(sl.waits()) != 0 {
			t.Errorf("requests = %d, waits = %v", srv.count(), sl.waits())
		}
	})
	t.Run("cancelling while the request is in flight returns context.Canceled", func(t *testing.T) {
		srv := newScripted(t, nil)
		c, sl := newTestClient(t, srv.URL, WithTimeout(10*time.Second))
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			select {
			case <-srv.hits:
				cancel()
			case <-time.After(5 * time.Second):
				cancel()
			}
		}()
		_, resp, err := c.Sports.List(ctx)
		if err != context.Canceled {
			t.Errorf("err = %v (%T), want exactly context.Canceled", err, err)
		}
		var conn *ConnectionError
		if errors.As(err, &conn) {
			t.Error("a cancellation must not be a *ConnectionError")
		}
		if resp != nil {
			t.Errorf("resp = %+v", resp)
		}
		if srv.count() != 1 || len(sl.waits()) != 0 {
			t.Errorf("a cancelled call was retried: requests = %d, waits = %v", srv.count(), sl.waits())
		}
	})
	t.Run("the caller's own deadline passing returns context.DeadlineExceeded, not a timeout error", func(t *testing.T) {
		srv := newScripted(t, nil)
		c, sl := newTestClient(t, srv.URL, WithTimeout(10*time.Second))
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		_, _, err := c.Sports.List(ctx)
		if err != context.DeadlineExceeded {
			t.Errorf("err = %v (%T), want exactly context.DeadlineExceeded", err, err)
		}
		var conn *ConnectionError
		if errors.As(err, &conn) {
			t.Error("the caller's deadline must not be a *ConnectionError")
		}
		if srv.count() != 1 || len(sl.waits()) != 0 {
			t.Errorf("requests = %d, waits = %v", srv.count(), sl.waits())
		}
	})
	t.Run("a deadline that passes while a body is being read", func(t *testing.T) {
		srv := serverWithHandler(t, stallingBody)
		c, _ := newTestClient(t, srv.URL, WithTimeout(10*time.Second))
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		_, _, err := c.Sports.List(ctx)
		if err != context.DeadlineExceeded {
			t.Errorf("err = %v (%T), want exactly context.DeadlineExceeded", err, err)
		}
	})
}

func TestDecoding(t *testing.T) {
	ctx := context.Background()
	t.Run("an empty body on 200 is an UnexpectedResponseError", func(t *testing.T) {
		for _, body := range []string{"", "   ", "\n\t \r\n"} {
			srv := newScripted(t, ok(body))
			c, _ := newTestClient(t, srv.URL)
			out, resp, err := c.Sports.List(ctx)
			var unexpected *UnexpectedResponseError
			if !errors.As(err, &unexpected) {
				t.Fatalf("body %q: err = %v, want an *UnexpectedResponseError", body, err)
			}
			if !strings.Contains(err.Error(), "empty body") {
				t.Errorf("body %q: message = %q, want a mention of an empty body", body, err.Error())
			}
			if out != nil {
				t.Errorf("out = %+v, want nil", out)
			}
			if unexpected.StatusCode != 200 || unexpected.Response != resp || resp == nil {
				t.Errorf("StatusCode = %d, Response = %v, resp = %v", unexpected.StatusCode, unexpected.Response, resp)
			}
			if errors.Unwrap(err) != nil {
				t.Errorf("an empty body has no cause, got %v", errors.Unwrap(err))
			}
		}
	})
	t.Run("invalid JSON says the body is not JSON", func(t *testing.T) {
		for _, body := range []string{"<html>oops</html>", `{"sports":`, "plain text", `{'a':1}`} {
			srv := newScripted(t, ok(body))
			c, _ := newTestClient(t, srv.URL)
			_, resp, err := c.Sports.List(ctx)
			var unexpected *UnexpectedResponseError
			if !errors.As(err, &unexpected) {
				t.Fatalf("body %q: err = %v", body, err)
			}
			if !strings.Contains(err.Error(), "not JSON") {
				t.Errorf("body %q: message = %q, want a mention that it is not JSON", body, err.Error())
			}
			if unexpected.StatusCode != 200 || resp == nil || string(resp.Body) != body {
				t.Errorf("body %q: StatusCode = %d, resp = %+v", body, unexpected.StatusCode, resp)
			}
			if srv.count() != 1 {
				t.Errorf("body %q: server saw %d requests, want no retry", body, srv.count())
			}
			var syntax *json.SyntaxError
			if !errors.As(err, &syntax) {
				t.Errorf("body %q: the json syntax error is not in the chain", body)
			}
		}
	})
	t.Run("a wrong type says the package cannot read the body, and unwraps to the json error", func(t *testing.T) {
		srv := newScripted(t, ok(`"just a string"`))
		c, _ := newTestClient(t, srv.URL)
		_, resp, err := c.Sports.List(ctx)
		var unexpected *UnexpectedResponseError
		if !errors.As(err, &unexpected) {
			t.Fatalf("err = %v", err)
		}
		if !strings.Contains(err.Error(), "cannot read") {
			t.Errorf("message = %q, want a mention of 'cannot read'", err.Error())
		}
		if strings.Contains(err.Error(), "not JSON") {
			t.Errorf("a valid JSON value of the wrong type was called not JSON: %q", err.Error())
		}
		var typeErr *json.UnmarshalTypeError
		if !errors.As(errors.Unwrap(err), &typeErr) {
			t.Errorf("Unwrap = %T, want a *json.UnmarshalTypeError", errors.Unwrap(err))
		}
		if unexpected.Response != resp || resp.StatusCode != 200 {
			t.Errorf("Response = %v", unexpected.Response)
		}
	})
	t.Run("a JSON null decodes to an empty result", func(t *testing.T) {
		srv := newScripted(t, ok(`null`))
		c, _ := newTestClient(t, srv.URL)
		out, _, err := c.Sports.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if out == nil || len(out.GetSports()) != 0 {
			t.Errorf("out = %+v, want an empty value", out)
		}
	})
}
