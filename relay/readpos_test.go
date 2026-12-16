package main

import (
	"fmt"
	"testing"
)

func TestReadPosition(t *testing.T) {
	const bot = "999"
	g := &gateway{botID: bot, contextSize: 2, fwd: &forwarder{queue: make(chan Event, 10)}}
	send := func(id, author, extra string) {
		g.dispatch("MESSAGE_CREATE", []byte(fmt.Sprintf(
			`{"id":%q,"channel_id":"c","guild_id":"g","author":{"id":%q},"content":"m%s"%s}`, id, author, id, extra)))
	}
	next := func() Event {
		select {
		case ev := <-g.fwd.queue:
			return ev
		default:
			t.Fatal("no event forwarded")
			return Event{}
		}
	}
	at := `,"mentions":[{"id":"999"}]`

	// Before anything was seen: count since start, only the newest 2 as context.
	send("1", "u", "")
	send("2", "u", "")
	send("3", "u", "")
	send("4", "u", at)
	ev := next()
	if ev.Unread.Count != 3 || ev.Unread.SinceMessageID != "" || len(ev.Context) != 2 ||
		ev.Context[0].ID != "2" || ev.Context[1].ID != "3" {
		t.Fatalf("first mention: %+v", ev)
	}

	// The forwarded mention is now the read position; nothing in between means no context.
	send("5", "u", at)
	ev = next()
	if ev.Unread.Count != 0 || ev.Unread.SinceMessageID != "4" || ev.Context != nil {
		t.Fatalf("back-to-back mention: %+v", ev)
	}

	// The bot's own message moves the read position too.
	send("6", "u", "")
	send("7", bot, "")
	send("8", "u", "")
	send("9", "u", at)
	ev = next()
	if ev.Unread.Count != 1 || ev.Unread.SinceMessageID != "7" || len(ev.Context) != 1 || ev.Context[0].ID != "8" {
		t.Fatalf("after own message: %+v", ev)
	}

	// A reply to an old message carries that message, unless it is already in Context.
	send("10", "u", `,"referenced_message":{"id":"7","author":{"id":"999"},"content":"mine"}`)
	ev = next()
	if ev.Kind != "reply" || ev.ReplyTarget == nil || ev.ReplyTarget.ID != "7" ||
		ev.ReplyTarget.Content != "mine" || ev.ReplyTarget.ChannelID != "c" {
		t.Fatalf("reply target: %+v", ev)
	}
	send("11", "u", "")
	send("12", "u", at+`,"referenced_message":{"id":"11","author":{"id":"u"}}`)
	ev = next()
	if ev.ReplyTarget != nil || len(ev.Context) != 1 {
		t.Fatalf("reply target already in context: %+v", ev)
	}

	// Context of an event already sent is not changed by later messages.
	first := ev.Context
	send("13", "u", "")
	send("14", "u", "")
	if first[0].ID != "11" {
		t.Fatalf("earlier context mutated: %+v", first)
	}
}
