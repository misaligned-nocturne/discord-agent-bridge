// Command relay keeps a Discord Gateway connection open and forwards every
// message that is addressed to the bot (a mention, a reply to the bot, or a DM)
// as a JSON POST to a local URL, so an agent runner can wake up and respond.
//
// It does not reply on its own; replying is done by the agent through the MCP server.
//
// Environment:
//
//	DISCORD_BOT_TOKEN   bot token (required)
//	RELAY_TARGET_URL    where to POST events (default http://127.0.0.1:8765/discord)
//	RELAY_INCLUDE_BOTS  set to 1 to also forward messages written by other bots
//	RELAY_SECRET        if set, sent as the X-Relay-Secret header so the target can
//	                    reject posts that did not come from this relay
//	RELAY_CONTEXT_MESSAGES  how many unread messages right before a forwarded one to
//	                    attach as context (default 5, 0 to attach none)
//
// The relay also watches every other message in the channels it can see, only to
// keep a per-channel read position: the newest message the agent was shown or wrote.
// Each forwarded event says how many messages since that position it has not seen,
// so the agent can page through them with the MCP's discord_read_messages if it wants.
// Read positions live in memory and start empty each time the relay starts.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

const (
	version       = "0.1.0"
	defaultTarget = "http://127.0.0.1:8765/discord"
	gatewayURL    = "wss://gateway.discord.gg"

	intentGuilds         = 1 << 0
	intentGuildMessages  = 1 << 9
	intentDirectMessages = 1 << 12
	intentMessageContent = 1 << 15
)

// ---------------------------------------------------------------------------
// Event shape posted to the target (kept in sync with the MCP's Message type)
// ---------------------------------------------------------------------------

type User struct {
	ID          string `json:"id"`
	Username    string `json:"username"`
	DisplayName string `json:"display_name,omitempty"`
	Bot         bool   `json:"bot,omitempty"`
}

type Attachment struct {
	Filename    string `json:"filename"`
	URL         string `json:"url"`
	ContentType string `json:"content_type,omitempty"`
	Size        int    `json:"size"`
}

type Message struct {
	ID          string       `json:"id"`
	ChannelID   string       `json:"channel_id"`
	GuildID     string       `json:"guild_id,omitempty"`
	Author      User         `json:"author"`
	Content     string       `json:"content"`
	Timestamp   string       `json:"timestamp"`
	ReplyTo     string       `json:"reply_to_message_id,omitempty"`
	Mentions    []User       `json:"mentions,omitempty"`
	Attachments []Attachment `json:"attachments,omitempty"`
	Stickers    []string     `json:"stickers,omitempty"`
}

// Event is one message addressed to the bot.
// Kind is "dm", "mention" or "reply" (a reply to one of the bot's messages without a mention).
type Event struct {
	Source    string  `json:"source"` // always "discord"
	Kind      string  `json:"kind"`
	BotUserID string  `json:"bot_user_id"`
	Message   Message `json:"message"`
	// ReplyTarget is the message this one replies to, unless it is already in Context.
	ReplyTarget *Message `json:"reply_target,omitempty"`
	// Context holds the newest unread messages right before this one, oldest first.
	Context []Message `json:"context,omitempty"`
	Unread  Unread    `json:"unread"`
}

// Unread describes the channel messages before this event that the agent has not seen.
type Unread struct {
	// Count includes the messages in Context.
	Count int `json:"count"`
	// SinceMessageID is the newest message the agent saw in this channel (forwarded to it
	// or written by it). Empty if there was none since the relay started, in which case
	// Count only covers messages since the relay started.
	SinceMessageID string `json:"since_message_id,omitempty"`
}

// channelState is the agent's read position in one channel. Touched only from the read loop.
type channelState struct {
	lastSeen string
	unread   int
	recent   []Message // newest unread messages, oldest first, at most contextSize
}

func (c *channelState) add(m Message, contextSize int) {
	c.unread++
	if contextSize <= 0 {
		return
	}
	c.recent = append(c.recent, m)
	if len(c.recent) > contextSize {
		c.recent = slices.Clone(c.recent[len(c.recent)-contextSize:])
	}
}

func (c *channelState) seen(id string) {
	c.lastSeen, c.unread, c.recent = id, 0, nil
}

type rawUser struct {
	ID         string `json:"id"`
	Username   string `json:"username"`
	GlobalName string `json:"global_name"`
	Bot        bool   `json:"bot"`
}

type rawMessage struct {
	ID           string    `json:"id"`
	ChannelID    string    `json:"channel_id"`
	GuildID      string    `json:"guild_id"`
	Author       rawUser   `json:"author"`
	Content      string    `json:"content"`
	Timestamp    string    `json:"timestamp"`
	Mentions     []rawUser `json:"mentions"`
	MentionRoles []string  `json:"mention_roles"`
	Attachments  []struct {
		Filename    string `json:"filename"`
		URL         string `json:"url"`
		ContentType string `json:"content_type"`
		Size        int    `json:"size"`
	} `json:"attachments"`
	StickerItems []struct {
		Name string `json:"name"`
	} `json:"sticker_items"`
	MessageReference *struct {
		MessageID string `json:"message_id"`
	} `json:"message_reference"`
	ReferencedMessage *rawMessage `json:"referenced_message"`
}

func toUser(u rawUser) User {
	return User{ID: u.ID, Username: u.Username, DisplayName: u.GlobalName, Bot: u.Bot}
}

func toMessage(m rawMessage) Message {
	out := Message{
		ID: m.ID, ChannelID: m.ChannelID, GuildID: m.GuildID,
		Author: toUser(m.Author), Content: m.Content, Timestamp: m.Timestamp,
	}
	if m.MessageReference != nil {
		out.ReplyTo = m.MessageReference.MessageID
	}
	for _, u := range m.Mentions {
		out.Mentions = append(out.Mentions, toUser(u))
	}
	for _, a := range m.Attachments {
		out.Attachments = append(out.Attachments, Attachment{a.Filename, a.URL, a.ContentType, a.Size})
	}
	for _, s := range m.StickerItems {
		out.Stickers = append(out.Stickers, s.Name)
	}
	return out
}

// classify decides whether a message is addressed to the bot; "" means ignore it.
// botRoles holds the IDs of the bot's own managed roles: typing @BotName often
// autocompletes to that role, which shows up in mention_roles instead of mentions.
func classify(m rawMessage, botID string, botRoles map[string]bool, includeBots bool) string {
	if m.Author.ID == botID || (m.Author.Bot && !includeBots) {
		return ""
	}
	if m.GuildID == "" {
		return "dm"
	}
	for _, u := range m.Mentions {
		if u.ID == botID {
			return "mention"
		}
	}
	for _, r := range m.MentionRoles {
		if botRoles[r] {
			return "mention"
		}
	}
	if m.ReferencedMessage != nil && m.ReferencedMessage.Author.ID == botID {
		return "reply"
	}
	return ""
}

// ---------------------------------------------------------------------------
// Forwarder: posts events to the target in order, retrying while it is down
// ---------------------------------------------------------------------------

type forwarder struct {
	target string
	secret string
	queue  chan Event
	http   *http.Client
}

func (f *forwarder) enqueue(ev Event) {
	select {
	case f.queue <- ev:
	default:
		log.Printf("queue full, dropping message %s", ev.Message.ID)
	}
}

func (f *forwarder) run(ctx context.Context) {
	for {
		var ev Event
		select {
		case ev = <-f.queue:
		case <-ctx.Done():
			return
		}
		body, _ := json.Marshal(ev)
		for delay := 2 * time.Second; ; delay = min(delay*2, time.Minute) {
			err := f.post(ctx, body)
			if err == nil {
				log.Printf("forwarded %s from %s (%s)", ev.Kind, ev.Message.Author.Username, ev.Message.ID)
				break
			}
			var re *rejectedError
			if errors.As(err, &re) {
				// The target is up but refuses this event; retrying would block every later one.
				log.Printf("target rejected message %s (%v), dropping it", ev.Message.ID, err)
				break
			}
			log.Printf("target unreachable (%v), retrying in %s", err, delay)
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return
			}
		}
	}
}

func (f *forwarder) post(ctx context.Context, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, "POST", f.target, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if f.secret != "" {
		req.Header.Set("X-Relay-Secret", f.secret)
	}
	resp, err := f.http.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode <= 299:
		return nil
	case resp.StatusCode >= 400 && resp.StatusCode <= 499 &&
		resp.StatusCode != http.StatusRequestTimeout && resp.StatusCode != http.StatusTooManyRequests:
		return &rejectedError{resp.StatusCode}
	default:
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
}

// rejectedError is a 4xx answer: the target will not accept this event however often we retry.
type rejectedError struct{ status int }

func (e *rejectedError) Error() string { return fmt.Sprintf("HTTP %d", e.status) }

// ---------------------------------------------------------------------------
// Gateway client
// ---------------------------------------------------------------------------

type payload struct {
	Op int             `json:"op"`
	D  json.RawMessage `json:"d,omitempty"`
	S  *int64          `json:"s,omitempty"`
	T  string          `json:"t,omitempty"`
}

// fatalError means retrying cannot help (bad token, intents not enabled, ...).
type fatalError struct{ msg string }

func (e *fatalError) Error() string { return e.msg }

var fatalCloseCodes = map[websocket.StatusCode]string{
	4004: "authentication failed: the bot token is wrong",
	4010: "invalid shard",
	4011: "sharding required",
	4012: "invalid API version",
	4013: "invalid intents",
	4014: "disallowed intents: enable Message Content Intent for the bot in the Developer Portal",
}

type gateway struct {
	token       string
	includeBots bool
	fwd         *forwarder

	// Session state kept across reconnects so we can resume without losing messages.
	sessionID string
	resumeURL string
	seq       atomic.Int64 // read by the heartbeat goroutine
	botID     string
	botRoles  map[string]bool // the bot's managed role in each server, learned from GUILD_CREATE

	contextSize int
	channels    map[string]*channelState // read position per channel ID
}

func (g *gateway) channel(id string) *channelState {
	if g.channels == nil {
		g.channels = map[string]*channelState{}
	}
	c := g.channels[id]
	if c == nil {
		c = &channelState{}
		g.channels[id] = c
	}
	return c
}

func (g *gateway) identifyPayload() any {
	return map[string]any{"op": 2, "d": map[string]any{
		"token":   g.token,
		"intents": intentGuilds | intentGuildMessages | intentDirectMessages | intentMessageContent,
		"properties": map[string]string{
			"os": "windows", "browser": "discord-agent-bridge", "device": "discord-agent-bridge",
		},
	}}
}

// session runs one websocket connection until it drops. A nil error never happens;
// the caller reconnects on any non-fatal error.
func (g *gateway) session(ctx context.Context) error {
	base := gatewayURL
	resuming := g.sessionID != "" && g.resumeURL != ""
	if resuming {
		base = g.resumeURL
	}
	conn, _, err := websocket.Dial(ctx, base+"/?v=10&encoding=json", nil)
	if err != nil {
		if resuming {
			// The resume host may be the thing that is down; start over on the main gateway.
			g.sessionID, g.resumeURL = "", ""
			g.seq.Store(0)
		}
		return err
	}
	defer conn.CloseNow()
	conn.SetReadLimit(64 << 20) // READY can be large

	var writeMu sync.Mutex
	write := func(v any) error {
		data, err := json.Marshal(v)
		if err != nil {
			return err
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return conn.Write(wctx, websocket.MessageText, data)
	}

	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var acked sync.Mutex
	gotAck := true
	beat := func() error {
		var s any
		if n := g.seq.Load(); n > 0 {
			s = n
		}
		return write(map[string]any{"op": 1, "d": s})
	}

	for {
		_, data, err := conn.Read(sctx)
		if err != nil {
			code := websocket.CloseStatus(err)
			if msg, ok := fatalCloseCodes[code]; ok {
				return &fatalError{fmt.Sprintf("gateway closed %d: %s", code, msg)}
			}
			if code == 4007 || code == 4009 { // invalid seq / session timed out
				g.sessionID, g.resumeURL = "", ""
				g.seq.Store(0)
			}
			return err
		}
		var p payload
		if err := json.Unmarshal(data, &p); err != nil {
			continue
		}
		if p.S != nil {
			g.seq.Store(*p.S)
		}
		switch p.Op {
		case 10: // Hello
			var hello struct {
				HeartbeatInterval int64 `json:"heartbeat_interval"`
			}
			json.Unmarshal(p.D, &hello)
			interval := time.Duration(hello.HeartbeatInterval) * time.Millisecond
			go func() {
				// First beat after a random fraction of the interval, as the docs ask.
				t := time.NewTimer(time.Duration(rand.Float64() * float64(interval)))
				defer t.Stop()
				for {
					select {
					case <-t.C:
					case <-sctx.Done():
						return
					}
					acked.Lock()
					zombie := !gotAck
					gotAck = false
					acked.Unlock()
					if zombie {
						log.Print("no heartbeat ACK, reconnecting")
						conn.Close(4000, "zombie connection")
						return
					}
					if err := beat(); err != nil {
						return
					}
					t.Reset(interval)
				}
			}()
			if resuming {
				err = write(map[string]any{"op": 6, "d": map[string]any{
					"token": g.token, "session_id": g.sessionID, "seq": g.seq.Load(),
				}})
			} else {
				err = write(g.identifyPayload())
			}
			if err != nil {
				return err
			}
		case 11: // Heartbeat ACK
			acked.Lock()
			gotAck = true
			acked.Unlock()
		case 1: // Heartbeat request
			if err := beat(); err != nil {
				return err
			}
		case 7: // Reconnect
			conn.Close(4000, "reconnect requested")
			return errors.New("server asked to reconnect")
		case 9: // Invalid session
			var resumable bool
			json.Unmarshal(p.D, &resumable)
			if !resumable {
				g.sessionID, g.resumeURL = "", ""
				g.seq.Store(0)
			}
			time.Sleep(time.Duration(1+rand.IntN(4)) * time.Second)
			conn.Close(4000, "invalid session")
			return errors.New("invalid session")
		case 0: // Dispatch
			g.dispatch(p.T, p.D)
		}
	}
}

func (g *gateway) dispatch(t string, d json.RawMessage) {
	switch t {
	case "READY":
		var ready struct {
			SessionID        string  `json:"session_id"`
			ResumeGatewayURL string  `json:"resume_gateway_url"`
			User             rawUser `json:"user"`
		}
		json.Unmarshal(d, &ready)
		g.sessionID, g.resumeURL, g.botID = ready.SessionID, ready.ResumeGatewayURL, ready.User.ID
		log.Printf("connected as %s (%s)", ready.User.Username, ready.User.ID)
	case "RESUMED":
		log.Print("session resumed")
	case "GUILD_CREATE":
		var guild struct {
			Roles []rawRole `json:"roles"`
		}
		json.Unmarshal(d, &guild)
		for _, r := range guild.Roles {
			g.noteRole(r)
		}
	case "GUILD_ROLE_CREATE", "GUILD_ROLE_UPDATE":
		var ev struct {
			Role rawRole `json:"role"`
		}
		json.Unmarshal(d, &ev)
		g.noteRole(ev.Role)
	case "MESSAGE_CREATE":
		var m rawMessage
		if json.Unmarshal(d, &m) != nil || g.botID == "" {
			return
		}
		ch := g.channel(m.ChannelID)
		if m.Author.ID == g.botID {
			ch.seen(m.ID) // the agent wrote it, so it has read up to here
			return
		}
		kind := classify(m, g.botID, g.botRoles, g.includeBots)
		if kind == "" {
			ch.add(toMessage(m), g.contextSize)
			return
		}
		ev := Event{
			Source: "discord", Kind: kind, BotUserID: g.botID, Message: toMessage(m),
			Context: ch.recent,
			Unread:  Unread{Count: ch.unread, SinceMessageID: ch.lastSeen},
		}
		if r := m.ReferencedMessage; r != nil && r.ID != "" &&
			!slices.ContainsFunc(ch.recent, func(c Message) bool { return c.ID == r.ID }) {
			if r.ChannelID == "" {
				r.ChannelID = m.ChannelID
			}
			rt := toMessage(*r)
			ev.ReplyTarget = &rt
		}
		ch.seen(m.ID)
		g.fwd.enqueue(ev)
	}
}

type rawRole struct {
	ID   string `json:"id"`
	Tags *struct {
		BotID string `json:"bot_id"`
	} `json:"tags"`
}

// noteRole remembers r if it is this bot's managed role. Called only from the read loop.
func (g *gateway) noteRole(r rawRole) {
	if r.Tags == nil || r.Tags.BotID == "" || r.Tags.BotID != g.botID {
		return
	}
	if g.botRoles == nil {
		g.botRoles = map[string]bool{}
	}
	if !g.botRoles[r.ID] {
		log.Printf("bot role %s will count as a mention", r.ID)
	}
	g.botRoles[r.ID] = true
}

func (g *gateway) run(ctx context.Context) error {
	backoff := time.Second
	for {
		start := time.Now()
		err := g.session(ctx)
		if ctx.Err() != nil {
			return nil
		}
		var fe *fatalError
		if errors.As(err, &fe) {
			return fe
		}
		if time.Since(start) > time.Minute {
			backoff = time.Second
		}
		log.Printf("gateway disconnected (%v), reconnecting in %s", err, backoff)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return nil
		}
		backoff = min(backoff*2, time.Minute)
	}
}

func main() {
	log.SetPrefix("discord-relay: ")
	token := strings.TrimSpace(os.Getenv("DISCORD_BOT_TOKEN"))
	if token == "" {
		log.Fatal("DISCORD_BOT_TOKEN is not set")
	}
	target := os.Getenv("RELAY_TARGET_URL")
	if target == "" {
		target = defaultTarget
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	fwd := &forwarder{target: target, secret: os.Getenv("RELAY_SECRET"), queue: make(chan Event, 500), http: &http.Client{Timeout: 10 * time.Second}}
	go fwd.run(ctx)

	contextSize := 5
	if v := os.Getenv("RELAY_CONTEXT_MESSAGES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			log.Fatalf("RELAY_CONTEXT_MESSAGES must be a non-negative integer, got %q", v)
		}
		contextSize = n
	}

	g := &gateway{token: token, includeBots: os.Getenv("RELAY_INCLUDE_BOTS") == "1", fwd: fwd, contextSize: contextSize}
	log.Printf("v%s forwarding to %s", version, target)
	if err := g.run(ctx); err != nil {
		log.Fatal(err)
	}
}
