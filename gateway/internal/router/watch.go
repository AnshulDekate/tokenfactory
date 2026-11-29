package router

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
)

// ModelEndpoint's API coordinates. We read it as generic JSON (unstructured),
// so the gateway doesn't import the operator's Go module.
var modelEndpointGVR = schema.GroupVersionResource{
	Group: "serving.tokenfactory.dev", Version: "v1alpha1", Resource: "modelendpoints",
}

// Watcher keeps a live, in-memory copy of all ModelEndpoints as routes.
// Kubernetes pushes every change; requests only read the map.
type Watcher struct {
	mu     sync.RWMutex
	routes map[string]Route
}

// NewWatcher loads all ModelEndpoints in the namespace, then keeps watching.
// It returns once the first full load is done, so the gateway never starts
// with an empty list.
func NewWatcher(ctx context.Context, client dynamic.Interface, namespace string) (*Watcher, error) {
	w := &Watcher{routes: map[string]Route{}}

	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(client, 0, namespace, nil)
	informer := factory.ForResource(modelEndpointGVR).Informer()
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    w.upsert,
		UpdateFunc: func(_, obj any) { w.upsert(obj) },
		DeleteFunc: w.remove,
	}); err != nil {
		return nil, err
	}

	factory.Start(ctx.Done())
	syncCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if !cache.WaitForCacheSync(syncCtx.Done(), informer.HasSynced) {
		return nil, fmt.Errorf("timed out loading ModelEndpoints (is the CRD installed, and may we list them?)")
	}
	return w, nil
}

func (w *Watcher) Lookup(name string) (Route, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	r, ok := w.routes[name]
	return r, ok
}

func (w *Watcher) List() []Route {
	w.mu.RLock()
	defer w.mu.RUnlock()
	out := make([]Route, 0, len(w.routes))
	for _, r := range w.routes {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (w *Watcher) upsert(obj any) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return
	}
	r := toRoute(u)

	w.mu.Lock()
	old, existed := w.routes[r.Name]
	w.routes[r.Name] = r
	w.mu.Unlock()

	if !existed || old != r {
		slog.Info("Updated route", "model", r.Name, "ready", r.Ready, "url", r.URL, "backendModel", r.ModelID)
	}
}

func (w *Watcher) remove(obj any) {
	// On a missed delete, the informer hands us a tombstone wrapping the object.
	if t, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = t.Obj
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return
	}
	w.mu.Lock()
	delete(w.routes, u.GetName())
	w.mu.Unlock()
	slog.Info("Removed route", "model", u.GetName())
}

// toRoute pulls the fields the gateway needs out of a ModelEndpoint.
func toRoute(u *unstructured.Unstructured) Route {
	str := func(path ...string) string { s, _, _ := unstructured.NestedString(u.Object, path...); return s }
	num := func(path ...string) int64 { n, _, _ := unstructured.NestedInt64(u.Object, path...); return n }

	url := str("status", "endpoint")
	return Route{
		Name:    u.GetName(),
		URL:     url,
		ModelID: str("spec", "model"),
		// Routable as soon as ONE pod is ready: the Service only sends traffic
		// to ready pods, so a Degraded (partly ready) model can still serve.
		Ready:             url != "" && num("status", "readyReplicas") > 0,
		InputMicrosPer1K:  num("spec", "pricing", "inputMicrosPer1K"),
		OutputMicrosPer1K: num("spec", "pricing", "outputMicrosPer1K"),
	}
}
