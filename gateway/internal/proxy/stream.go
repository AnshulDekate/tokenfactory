package proxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"

	"github.com/AnshulDekate/tokenfactory/gateway/internal/tokens"
)

// streamResponse copies the model's Server-Sent Events to the client one
// event at a time, flushing each immediately, and counts tokens on the way.
//
// Counting: the model's final usage chunk is exact. If it never arrives (the
// client disconnected), we still have our own count of the tokens that were
// actually streamed, so they can be billed.
func (h *Handler) streamResponse(w http.ResponseWriter, body io.Reader, publicName string,
	clientWantsUsage bool, usage *Usage) {

	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no") // tell any proxy in between not to buffer
	w.WriteHeader(http.StatusOK)

	send := func(data []byte) bool {
		if _, err := w.Write([]byte("data: ")); err != nil {
			return false
		}
		if _, err := w.Write(data); err != nil {
			return false
		}
		if _, err := w.Write([]byte("\n\n")); err != nil {
			return false
		}
		if flusher != nil {
			flusher.Flush()
		}
		return true
	}

	counted := 0      // completion tokens we saw go past
	gotUsage := false // did the model send its exact usage?

	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 64*1024), 1<<20)
	for sc.Scan() {
		line := sc.Bytes()
		if !bytes.HasPrefix(line, []byte("data: ")) {
			continue // blank separators and ": comments"
		}
		data := bytes.TrimPrefix(line, []byte("data: "))

		if bytes.Equal(data, []byte("[DONE]")) {
			send(data)
			usage.Complete = true
			break
		}

		var chunk map[string]any
		if json.Unmarshal(data, &chunk) != nil {
			continue // skip anything that isn't JSON
		}
		chunk["model"] = publicName // hide the backend model ID

		// Count generated text.
		if choices, ok := chunk["choices"].([]any); ok && len(choices) > 0 {
			if c, ok := choices[0].(map[string]any); ok {
				if d, ok := c["delta"].(map[string]any); ok {
					if s, ok := d["content"].(string); ok {
						counted += tokens.Count(s)
					}
				}
			}
		}

		// The usage chunk: record the exact numbers; hide it if not asked for.
		if u, ok := chunk["usage"].(map[string]any); ok && u != nil {
			usage.PromptTokens = intOf(u["prompt_tokens"])
			usage.CompletionTokens = intOf(u["completion_tokens"])
			gotUsage = true
			if !clientWantsUsage {
				continue
			}
		}

		out, _ := json.Marshal(chunk)
		if !send(out) {
			break // client went away; returning cancels the model call
		}
	}

	if !gotUsage {
		usage.CompletionTokens = counted
	}
}
