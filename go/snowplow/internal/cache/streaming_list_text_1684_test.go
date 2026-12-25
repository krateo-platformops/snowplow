package cache

import (
	"strings"
	"testing"
)

// An answer that is not the list it should be is named by its type, not quoted.
func TestStreamingList_DoesNotQuoteTheAnswer(t *testing.T) {
	const quoted = "zz-person-a"
	for name, body := range map[string]string{
		"the envelope": `"` + quoted + `"`,
		"the items":    `{"items":"` + quoted + `"}`,
	} {
		n := 0
		_, _, _, _, err := decodeListPageStreaming(strings.NewReader(body), &bytesObjectList{}, &n)
		if err == nil || !strings.Contains(err.Error(), "got string") {
			t.Errorf("RED: %s: want an error that names the type of what came, got %v", name, err)
		}
		if err != nil && strings.Contains(err.Error(), quoted) {
			t.Errorf("RED: %s: the error quotes the answer: %v", name, err)
		}
	}
}
