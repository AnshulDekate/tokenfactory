// Package tokens is a fake tokenizer: 1 word = 1 token, the same rule mocklm
// uses, so the gateway's counts match the model's exactly. A real deployment
// would use the model's own tokenizer here.
package tokens

import "strings"

func Count(text string) int { return len(strings.Fields(text)) }
