// Command mcp is a Model Context Protocol server that exposes the Discord REST API
// as tools for an AI agent: send, reply, mention, react, edit, delete and read.
//
// It only talks to Discord over HTTPS (no Gateway connection), so it holds no
// long-lived state and can be started per client over stdio.
//
// Environment:
//
//	DISCORD_BOT_TOKEN  bot token (required)
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	version       = "0.1.0"
	apiBase       = "https://discord.com/api/v10"
	userAgent     = "DiscordBot (https://github.com/misaligned-nocturne/discord-agent-bridge, " + version + ")"
	maxContentLen = 2000 // Discord's per-message character limit
)

// ---------------------------------------------------------------------------
// Discord REST client
// ---------------------------------------------------------------------------

type discord struct {
	token string
	http  *http.Client
}

// apiError is a non-2xx response from Discord, kept verbatim so the agent can read it.
type apiError struct {
	Status int
	Body   string
}

func (e *apiError) Error() string {
	return fmt.Sprintf("discord API error %d: %s", e.Status, e.Body)
}

// do sends one request to the Discord API and decodes the JSON response into out
// (out may be nil). On 429 it waits for retry_after and retries, at most twice.
func (d *discord) do(ctx context.Context, method, path string, body, out any) error {
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			return err
		}
	}
	for attempt := 0; ; attempt++ {
		req, err := http.NewRequestWithContext(ctx, method, apiBase+path, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bot "+d.token)
		req.Header.Set("User-Agent", userAgent)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := d.http.Do(req)
		if err != nil {
			return err
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return err
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
			wait := retryAfter(resp, data)
			select {
			case <-time.After(wait):
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if resp.StatusCode < 200 || resp.StatusCode > 299 {
			return &apiError{Status: resp.StatusCode, Body: string(data)}
		}
		if out != nil && len(data) > 0 {
			return json.Unmarshal(data, out)
		}
		return nil
	}
}

// retryAfter reads how long Discord asked us to wait, capped at 10 seconds.
func retryAfter(resp *http.Response, body []byte) time.Duration {
	var rl struct {
		RetryAfter float64 `json:"retry_after"`
	}
	secs := 1.0
	if json.Unmarshal(body, &rl) == nil && rl.RetryAfter > 0 {
		secs = rl.RetryAfter
	} else if v, err := strconv.ParseFloat(resp.Header.Get("Retry-After"), 64); err == nil {
		secs = v
	}
	d := time.Duration(secs * float64(time.Second))
	if d > 10*time.Second {
		d = 10 * time.Second
	}
	return d
}

// ---------------------------------------------------------------------------
// Discord objects (only the fields we use) and the simplified shapes we return
// ---------------------------------------------------------------------------

type rawUser struct {
	ID         string `json:"id"`
	Username   string `json:"username"`
	GlobalName string `json:"global_name"`
	Bot        bool   `json:"bot"`
}

type rawMessage struct {
	ID              string    `json:"id"`
	ChannelID       string    `json:"channel_id"`
	GuildID         string    `json:"guild_id"`
	Author          rawUser   `json:"author"`
	Content         string    `json:"content"`
	Timestamp       string    `json:"timestamp"`
	EditedTimestamp *string   `json:"edited_timestamp"`
	Mentions        []rawUser `json:"mentions"`
	Attachments     []struct {
		Filename    string `json:"filename"`
		URL         string `json:"url"`
		ContentType string `json:"content_type"`
		Size        int    `json:"size"`
	} `json:"attachments"`
	Embeds []struct {
		Title       string `json:"title"`
		Description string `json:"description"`
		URL         string `json:"url"`
	} `json:"embeds"`
	Reactions []struct {
		Count int  `json:"count"`
		Me    bool `json:"me"`
		Emoji struct {
			ID   *string `json:"id"`
			Name string  `json:"name"`
		} `json:"emoji"`
	} `json:"reactions"`
	StickerItems []struct {
		Name string `json:"name"`
	} `json:"sticker_items"`
	MessageReference *struct {
		MessageID string `json:"message_id"`
	} `json:"message_reference"`
}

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

type Embed struct {
	Title       string `json:"title,omitempty"`
	Description string `json:"description,omitempty"`
	URL         string `json:"url,omitempty"`
}

type Reaction struct {
	Emoji string `json:"emoji"` // unicode emoji, or name:id for custom emoji
	Count int    `json:"count"`
	Me    bool   `json:"me"` // whether the bot itself reacted
}

type Message struct {
	ID          string       `json:"id"`
	ChannelID   string       `json:"channel_id"`
	GuildID     string       `json:"guild_id,omitempty"`
	Author      User         `json:"author"`
	Content     string       `json:"content"`
	Timestamp   string       `json:"timestamp"`
	Edited      bool         `json:"edited,omitempty"`
	ReplyTo     string       `json:"reply_to_message_id,omitempty"`
	Mentions    []User       `json:"mentions,omitempty"`
	Attachments []Attachment `json:"attachments,omitempty"`
	Embeds      []Embed      `json:"embeds,omitempty"`
	Stickers    []string     `json:"stickers,omitempty"`
	Reactions   []Reaction   `json:"reactions,omitempty"`
}

func toUser(u rawUser) User {
	return User{ID: u.ID, Username: u.Username, DisplayName: u.GlobalName, Bot: u.Bot}
}

func toMessage(m rawMessage) Message {
	out := Message{
		ID: m.ID, ChannelID: m.ChannelID, GuildID: m.GuildID,
		Author: toUser(m.Author), Content: m.Content, Timestamp: m.Timestamp,
		Edited: m.EditedTimestamp != nil,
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
	for _, e := range m.Embeds {
		if e.Title != "" || e.Description != "" || e.URL != "" {
			out.Embeds = append(out.Embeds, Embed{e.Title, e.Description, e.URL})
		}
	}
	for _, s := range m.StickerItems {
		out.Stickers = append(out.Stickers, s.Name)
	}
	for _, r := range m.Reactions {
		name := r.Emoji.Name
		if r.Emoji.ID != nil {
			name += ":" + *r.Emoji.ID
		}
		out.Reactions = append(out.Reactions, Reaction{name, r.Count, r.Me})
	}
	return out
}

// esc escapes an ID for use in a URL path, so a malformed ID cannot change the route.
func esc(id string) string { return url.PathEscape(strings.TrimSpace(id)) }

// emojiParam turns <:name:id> or <a:name:id> (as they appear in message text) into
// the name:id form the reactions endpoint wants; unicode emoji pass through.
func emojiParam(e string) string {
	e = strings.TrimSpace(e)
	if strings.HasPrefix(e, "<") && strings.HasSuffix(e, ">") {
		e = strings.TrimPrefix(strings.TrimPrefix(e[1:len(e)-1], "a:"), ":")
	}
	return e
}

// splitContent cuts text into pieces of at most maxContentLen characters,
// preferring to cut at a newline, then at a space.
func splitContent(s string) []string {
	var parts []string
	for utf8.RuneCountInString(s) > maxContentLen {
		runes := []rune(s)
		head := string(runes[:maxContentLen])
		cut := strings.LastIndex(head, "\n")
		if cut < len(head)/2 {
			cut = strings.LastIndex(head, " ")
		}
		if cut < len(head)/2 {
			cut = len(head)
		}
		parts = append(parts, strings.TrimRight(head[:cut], " \n"))
		s = strings.TrimLeft(s[cut:], " \n")
	}
	if s != "" {
		parts = append(parts, s)
	}
	return parts
}

// ---------------------------------------------------------------------------
// Tool inputs and outputs
// ---------------------------------------------------------------------------

type SendInput struct {
	ChannelID        string `json:"channel_id" jsonschema:"ID of the channel, thread or DM channel to post in"`
	Content          string `json:"content" jsonschema:"message text; Markdown works; mention a user with <@USER_ID>; longer than 2000 characters is split into several messages"`
	ReplyToMessageID string `json:"reply_to_message_id,omitempty" jsonschema:"ID of a message in the same channel to reply to"`
	NoPingReply      bool   `json:"no_ping_reply,omitempty" jsonschema:"when replying, do not notify the author of the replied message"`
}

type SendDMInput struct {
	UserID  string `json:"user_id" jsonschema:"ID of the user to send a direct message to"`
	Content string `json:"content" jsonschema:"message text; longer than 2000 characters is split into several messages"`
}

type SentOutput struct {
	ChannelID  string   `json:"channel_id"`
	MessageIDs []string `json:"message_ids" jsonschema:"IDs of the messages that were posted, in order"`
}

type EditInput struct {
	ChannelID string `json:"channel_id"`
	MessageID string `json:"message_id" jsonschema:"ID of a message the bot itself posted"`
	Content   string `json:"content" jsonschema:"new text, at most 2000 characters"`
}

type MessageRef struct {
	ChannelID string `json:"channel_id"`
	MessageID string `json:"message_id"`
}

type ReadInput struct {
	ChannelID string `json:"channel_id"`
	Limit     int    `json:"limit,omitempty" jsonschema:"how many messages, 1-100, default 20"`
	Before    string `json:"before,omitempty" jsonschema:"only messages before this message ID"`
	After     string `json:"after,omitempty" jsonschema:"only messages after this message ID"`
	Around    string `json:"around,omitempty" jsonschema:"messages around this message ID"`
}

type MessagesOutput struct {
	Messages []Message `json:"messages" jsonschema:"oldest first"`
}

type ReactionInput struct {
	ChannelID string `json:"channel_id"`
	MessageID string `json:"message_id"`
	Emoji     string `json:"emoji" jsonschema:"a unicode emoji such as 👍, or name:id for a custom server emoji"`
}

type GuildInput struct {
	GuildID string `json:"guild_id"`
}

type ChannelInput struct {
	ChannelID string `json:"channel_id"`
}

type SearchMembersInput struct {
	GuildID string `json:"guild_id"`
	Query   string `json:"query" jsonschema:"start of a username or server nickname"`
	Limit   int    `json:"limit,omitempty" jsonschema:"1-100, default 10"`
}

type Member struct {
	User
	Nickname string `json:"nickname,omitempty" jsonschema:"server nickname, if set"`
}

type Guild struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type Channel struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Type     string `json:"type"`
	ParentID string `json:"parent_id,omitempty"`
	Topic    string `json:"topic,omitempty"`
}

type OK struct {
	OK bool `json:"ok"`
}

var channelTypes = map[int]string{
	0: "text", 2: "voice", 4: "category", 5: "announcement",
	10: "announcement_thread", 11: "public_thread", 12: "private_thread",
	13: "stage", 15: "forum", 16: "media",
}

// ---------------------------------------------------------------------------
// Tool handlers
// ---------------------------------------------------------------------------

func (d *discord) send(ctx context.Context, channelID, content, replyTo string, pingReply bool) (SentOutput, error) {
	out := SentOutput{ChannelID: channelID}
	parts := splitContent(content)
	if len(parts) == 0 {
		return out, errors.New("content is empty")
	}
	for i, part := range parts {
		body := map[string]any{
			"content": part,
			// Only explicit user mentions ping; never @everyone or roles.
			"allowed_mentions": map[string]any{"parse": []string{"users"}, "replied_user": pingReply},
		}
		if i == 0 && replyTo != "" {
			body["message_reference"] = map[string]any{"message_id": replyTo, "fail_if_not_exists": true}
		}
		var m rawMessage
		if err := d.do(ctx, "POST", "/channels/"+esc(channelID)+"/messages", body, &m); err != nil {
			if len(out.MessageIDs) > 0 {
				// Tell the agent what already went out, so it resends only the rest.
				return out, fmt.Errorf("posted %d of %d parts (message IDs %s), then failed: %w",
					len(out.MessageIDs), len(parts), strings.Join(out.MessageIDs, ", "), err)
			}
			return out, err
		}
		out.MessageIDs = append(out.MessageIDs, m.ID)
	}
	return out, nil
}

func (d *discord) register(s *mcp.Server) {
	mcp.AddTool(s, &mcp.Tool{
		Name:        "discord_send_message",
		Description: "Post a message in a Discord channel, thread or DM channel, optionally as a reply to a specific message. Returns the new message IDs.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in SendInput) (*mcp.CallToolResult, SentOutput, error) {
		out, err := d.send(ctx, in.ChannelID, in.Content, in.ReplyToMessageID, !in.NoPingReply)
		return nil, out, err
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "discord_send_dm",
		Description: "Send a direct message to a user. The user must share a server with the bot and allow DMs.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in SendDMInput) (*mcp.CallToolResult, SentOutput, error) {
		var ch struct {
			ID string `json:"id"`
		}
		if err := d.do(ctx, "POST", "/users/@me/channels", map[string]string{"recipient_id": in.UserID}, &ch); err != nil {
			return nil, SentOutput{}, err
		}
		out, err := d.send(ctx, ch.ID, in.Content, "", false)
		return nil, out, err
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "discord_edit_message",
		Description: "Replace the text of a message the bot posted.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in EditInput) (*mcp.CallToolResult, Message, error) {
		var m rawMessage
		err := d.do(ctx, "PATCH", "/channels/"+esc(in.ChannelID)+"/messages/"+esc(in.MessageID),
			map[string]any{"content": in.Content, "allowed_mentions": map[string]any{"parse": []string{"users"}}}, &m)
		return nil, toMessage(m), err
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "discord_delete_message",
		Description: "Delete a message. The bot can always delete its own messages; deleting other people's needs the Manage Messages permission.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in MessageRef) (*mcp.CallToolResult, OK, error) {
		err := d.do(ctx, "DELETE", "/channels/"+esc(in.ChannelID)+"/messages/"+esc(in.MessageID), nil, nil)
		return nil, OK{err == nil}, err
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "discord_read_messages",
		Description: "Read recent messages in a channel, thread or DM channel, oldest first. Includes author IDs (for <@ID> mentions), reply targets, attachment URLs and reactions.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in ReadInput) (*mcp.CallToolResult, MessagesOutput, error) {
		q := url.Values{}
		limit := in.Limit
		if limit <= 0 {
			limit = 20
		}
		if limit > 100 {
			limit = 100
		}
		q.Set("limit", strconv.Itoa(limit))
		for k, v := range map[string]string{"before": in.Before, "after": in.After, "around": in.Around} {
			if v != "" {
				q.Set(k, v)
			}
		}
		var raw []rawMessage
		if err := d.do(ctx, "GET", "/channels/"+esc(in.ChannelID)+"/messages?"+q.Encode(), nil, &raw); err != nil {
			return nil, MessagesOutput{}, err
		}
		out := MessagesOutput{Messages: make([]Message, 0, len(raw))}
		for i := len(raw) - 1; i >= 0; i-- { // Discord returns newest first
			out.Messages = append(out.Messages, toMessage(raw[i]))
		}
		return nil, out, nil
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "discord_get_message",
		Description: "Fetch a single message by ID.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in MessageRef) (*mcp.CallToolResult, Message, error) {
		var m rawMessage
		err := d.do(ctx, "GET", "/channels/"+esc(in.ChannelID)+"/messages/"+esc(in.MessageID), nil, &m)
		return nil, toMessage(m), err
	})

	reactionPath := func(in ReactionInput) string {
		return "/channels/" + esc(in.ChannelID) + "/messages/" + esc(in.MessageID) +
			"/reactions/" + url.PathEscape(emojiParam(in.Emoji)) + "/@me"
	}

	mcp.AddTool(s, &mcp.Tool{
		Name:        "discord_add_reaction",
		Description: "React to a message with an emoji.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in ReactionInput) (*mcp.CallToolResult, OK, error) {
		err := d.do(ctx, "PUT", reactionPath(in), nil, nil)
		return nil, OK{err == nil}, err
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "discord_remove_reaction",
		Description: "Remove the bot's own emoji reaction from a message.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in ReactionInput) (*mcp.CallToolResult, OK, error) {
		err := d.do(ctx, "DELETE", reactionPath(in), nil, nil)
		return nil, OK{err == nil}, err
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "discord_typing",
		Description: "Show 'typing…' in a channel for about 10 seconds, or until the bot posts.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in ChannelInput) (*mcp.CallToolResult, OK, error) {
		err := d.do(ctx, "POST", "/channels/"+esc(in.ChannelID)+"/typing", nil, nil)
		return nil, OK{err == nil}, err
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "discord_list_servers",
		Description: "List the servers (guilds) the bot is in.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, struct {
		Servers []Guild `json:"servers"`
	}, error) {
		var gs []Guild
		err := d.do(ctx, "GET", "/users/@me/guilds", nil, &gs)
		return nil, struct {
			Servers []Guild `json:"servers"`
		}{gs}, err
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "discord_search_members",
		Description: "Find server members whose username or nickname starts with the query, to get their user ID for a <@ID> mention. Needs Server Members Intent enabled for the bot.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in SearchMembersInput) (*mcp.CallToolResult, struct {
		Members []Member `json:"members"`
	}, error) {
		var out struct {
			Members []Member `json:"members"`
		}
		limit := in.Limit
		if limit <= 0 {
			limit = 10
		}
		if limit > 100 {
			limit = 100
		}
		q := url.Values{"query": {in.Query}, "limit": {strconv.Itoa(limit)}}
		var raw []struct {
			User rawUser `json:"user"`
			Nick *string `json:"nick"`
		}
		if err := d.do(ctx, "GET", "/guilds/"+esc(in.GuildID)+"/members/search?"+q.Encode(), nil, &raw); err != nil {
			return nil, out, err
		}
		for _, m := range raw {
			mem := Member{User: toUser(m.User)}
			if m.Nick != nil {
				mem.Nickname = *m.Nick
			}
			out.Members = append(out.Members, mem)
		}
		return nil, out, nil
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "discord_list_channels",
		Description: "List the channels of a server, with their IDs, types and categories.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in GuildInput) (*mcp.CallToolResult, struct {
		Channels []Channel `json:"channels"`
	}, error) {
		var raw []struct {
			ID       string  `json:"id"`
			Name     string  `json:"name"`
			Type     int     `json:"type"`
			ParentID *string `json:"parent_id"`
			Topic    *string `json:"topic"`
		}
		var out struct {
			Channels []Channel `json:"channels"`
		}
		if err := d.do(ctx, "GET", "/guilds/"+esc(in.GuildID)+"/channels", nil, &raw); err != nil {
			return nil, out, err
		}
		for _, c := range raw {
			ch := Channel{ID: c.ID, Name: c.Name, Type: channelTypes[c.Type]}
			if ch.Type == "" {
				ch.Type = strconv.Itoa(c.Type)
			}
			if c.ParentID != nil {
				ch.ParentID = *c.ParentID
			}
			if c.Topic != nil {
				ch.Topic = *c.Topic
			}
			out.Channels = append(out.Channels, ch)
		}
		return nil, out, nil
	})
}

func main() {
	log.SetOutput(os.Stderr) // stdout belongs to the MCP transport
	log.SetPrefix("discord-mcp: ")
	token := strings.TrimSpace(os.Getenv("DISCORD_BOT_TOKEN"))
	if token == "" {
		log.Fatal("DISCORD_BOT_TOKEN is not set")
	}
	d := &discord{token: token, http: &http.Client{Timeout: 30 * time.Second}}

	server := mcp.NewServer(&mcp.Implementation{Name: "discord-agent-bridge", Version: version}, nil)
	d.register(server)
	if err := server.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		log.Fatal(err)
	}
}
