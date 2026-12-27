package provider

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// API is a provider's control API: JSON over HTTP, with a key in a header.
type API struct {
	provider, base string
	Header         http.Header
	Client         *http.Client
}

// NewAPI returns an API that sends one header with every request.
func NewAPI(provider, base, header, value string) API {
	return API{provider, base, http.Header{header: {value}}, &http.Client{}}
}

type APIError struct {
	Status  int
	Message string
	Body    []byte
}

func (e *APIError) Error() string { return e.Message }

func HasStatus(err error, status int) bool {
	var e *APIError
	return errors.As(err, &e) && e.Status == status
}

// Failure reads the error out of a response, in the shapes providers use.
func Failure(provider string, r *http.Response) error {
	b, _ := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	var said struct {
		Message string
		Error   json.RawMessage
	}
	message := ""
	if json.Unmarshal(b, &said) == nil {
		var nested struct{ Message string }
		if json.Unmarshal(said.Error, &message) != nil {
			json.Unmarshal(said.Error, &nested)
		}
		message = cmp.Or(said.Message, nested.Message, message)
	} else if strings.HasPrefix(r.Header.Get("Content-Type"), "text/plain") {
		message = strings.TrimSpace(string(b))
	}
	return &APIError{r.StatusCode, provider + ": " + cmp.Or(message, r.Status), b}
}

// Call sends a request. path may also be a whole URL. in and out may be nil.
func (h *API) Call(ctx context.Context, method, path string, in, out any) (http.Header, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	var body io.Reader
	contentType := ""
	switch in := in.(type) {
	case nil:
	case []byte:
		body, contentType = bytes.NewReader(in), "application/octet-stream"
	default:
		b, err := json.Marshal(in)
		if err != nil {
			return nil, err
		}
		body, contentType = bytes.NewReader(b), "application/json"
	}
	r, err := h.Open(ctx, method, path, contentType, body)
	if err != nil {
		return nil, err
	}
	defer r.Body.Close()
	if out != nil {
		err = json.NewDecoder(r.Body).Decode(out)
	}
	return r.Header, err
}

// Open is call for a response that is read as it arrives.
func (h *API) Open(ctx context.Context, method, path, contentType string, body io.Reader) (*http.Response, error) {
	if strings.HasPrefix(path, "/") {
		path = h.base + path
	}
	req, err := http.NewRequestWithContext(ctx, method, path, body)
	if err != nil {
		return nil, err
	}
	req.Header = h.Header.Clone()
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	r, err := h.Client.Do(req)
	if err != nil {
		return nil, err
	}
	if r.StatusCode/100 != 2 {
		defer r.Body.Close()
		return nil, Failure(h.provider, r)
	}
	return r, nil
}

// ActorPrefix starts the names of an atespace's actors at providers that have
// one flat list of names. The rest is the actor's own name.
func ActorPrefix(atespace string) (string, error) {
	if strings.Contains(atespace, "--") { // or it could look like another atespace
		return "", fmt.Errorf("atespace %q can't have two dashes in a row with this provider", atespace)
	}
	return NamePrefix + atespace + "--", nil
}

// NamePrefix starts every name that ActorPrefix makes.
const NamePrefix = "doze-"

// SplitActorName takes apart a name that starts with an ActorPrefix. ok is false
// if it doesn't, so it isn't doze's.
func SplitActorName(s string) (atespace, name string, ok bool) {
	s, ok = strings.CutPrefix(s, NamePrefix)
	atespace, name, found := strings.Cut(s, "--")
	return atespace, name, ok && found && atespace != "" && name != ""
}

// Plain makes a message out of a JSON value that may be a string or an object.
func Plain(v json.RawMessage) string {
	var s string
	var o struct{ Message string }
	switch {
	case len(v) == 0 || string(v) == "null":
		return ""
	case json.Unmarshal(v, &s) == nil:
		return s
	case json.Unmarshal(v, &o) == nil && o.Message != "":
		return o.Message
	}
	return string(v)
}
