// Package router answers "where does model X live?".
package router

import (
	"fmt"
	"strings"
)

// Route is everything the gateway needs to send a request to one model.
type Route struct {
	Name              string // public name clients send, e.g. "tiny-llama" (ModelEndpoint name)
	URL               string // e.g. http://tiny-llama.tokenfactory.svc.cluster.local:8000
	ModelID           string // backend model ID the server expects (spec.model)
	Ready             bool
	InputMicrosPer1K  int64
	OutputMicrosPer1K int64
}

// Router looks up a model by its public name.
type Router interface {
	Lookup(name string) (Route, bool)
	List() []Route
}

// Static is a fixed list of routes (step 1). Replaced by a live
// ModelEndpoint watch in step 2.
type Static map[string]Route

func (s Static) Lookup(name string) (Route, bool) { r, ok := s[name]; return r, ok }

func (s Static) List() []Route {
	out := make([]Route, 0, len(s))
	for _, r := range s {
		out = append(out, r)
	}
	return out
}

// ParseStatic reads "name|url|modelID,name2|url2|modelID2".
func ParseStatic(spec string) (Static, error) {
	s := Static{}
	for _, item := range strings.Split(spec, ",") {
		if item = strings.TrimSpace(item); item == "" {
			continue
		}
		parts := strings.Split(item, "|")
		if len(parts) != 3 {
			return nil, fmt.Errorf("bad route %q, want name|url|modelID", item)
		}
		s[parts[0]] = Route{Name: parts[0], URL: strings.TrimRight(parts[1], "/"), ModelID: parts[2], Ready: true}
	}
	return s, nil
}
