package main

import (
	"encoding/json"
	"testing"
)

// Payloads shaped like real MESSAGE_CREATE events (trimmed).
func TestClassify(t *testing.T) {
	const bot = "999"
	cases := []struct {
		name, payload, want string
	}{
		{"mention in server", `{"id":"1","guild_id":"g","author":{"id":"u"},"mentions":[{"id":"999"}]}`, "mention"},
		{"plain server message", `{"id":"2","guild_id":"g","author":{"id":"u"},"mentions":[]}`, ""},
		{"dm", `{"id":"3","author":{"id":"u"}}`, "dm"},
		{"reply to bot without ping", `{"id":"4","guild_id":"g","author":{"id":"u"},"mentions":[],"referenced_message":{"author":{"id":"999"}}}`, "reply"},
		{"reply to someone else", `{"id":"5","guild_id":"g","author":{"id":"u"},"referenced_message":{"author":{"id":"x"}}}`, ""},
		{"own message", `{"id":"6","guild_id":"g","author":{"id":"999"},"mentions":[{"id":"999"}]}`, ""},
		{"other bot", `{"id":"7","guild_id":"g","author":{"id":"b","bot":true},"mentions":[{"id":"999"}]}`, ""},
		{"mention of the bot's role", `{"id":"8","guild_id":"g","author":{"id":"u"},"mentions":[],"mention_roles":["r1"]}`, "mention"},
		{"mention of another role", `{"id":"9","guild_id":"g","author":{"id":"u"},"mentions":[],"mention_roles":["r2"]}`, ""},
	}
	for _, c := range cases {
		var m rawMessage
		if err := json.Unmarshal([]byte(c.payload), &m); err != nil {
			t.Fatal(err)
		}
		if got := classify(m, bot, map[string]bool{"r1": true}, false); got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
}
