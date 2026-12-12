package main

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	profilePositiveTTL = 30 * time.Minute
	profileMemberTTL   = 10 * time.Minute
	profileNegativeTTL = 2 * time.Minute
	contactBlockTTL    = 5 * time.Minute

	// profileCallTimeout bounds a single OpenAPI request. The HTTP client also
	// has a ceiling; the context deadline is the tighter one for fixtures.
	profileCallTimeout = 3 * time.Second
	// inboundProfileBudget bounds the whole real-time enrichment so a slow
	// directory lookup can never stall message acknowledgement for long.
	inboundProfileBudget = 4 * time.Second
	// recentProfileBudget stays under the host's inbox.recent wait window.
	recentProfileBudget = 6 * time.Second
	maxBatchUsers       = 50
	maxProfileNameRunes = 128
)

// chatProfile is the conversation-level identity of a Feishu chat.
type chatProfile struct {
	Name   string
	Avatar string
}

// userProfile is the display identity of one sender.
type userProfile struct {
	Name   string
	Avatar string
}

// profileAPI is the subset of the Lark platform needed for directory lookups.
type profileAPI interface {
	chatProfile(ctx context.Context, chatID string) (chatProfile, error)
	userProfiles(ctx context.Context, userIDs []string) (map[string]userProfile, error)
	chatMemberNames(ctx context.Context, chatID string) (map[string]string, error)
}

type profileEntry[T any] struct {
	value   T
	usable  bool
	expires time.Time
}

// profileResolver caches positive and negative directory lookups per bot.
// A resolver is owned by one bot slot, so caches are isolated per application.
// The mutex only guards map access; network calls never run under it.
type profileResolver struct {
	mu  sync.Mutex
	now func() time.Time

	chatTTL     time.Duration
	userTTL     time.Duration
	memberTTL   time.Duration
	negativeTTL time.Duration
	blockTTL    time.Duration

	chats   map[string]profileEntry[chatProfile]
	users   map[string]profileEntry[userProfile]
	members map[string]profileEntry[map[string]string]

	contactBlockedUntil time.Time
	nextPrune           time.Time

	// profileLogAt throttles sanitized diagnostics per chat and category with
	// the same negativeTTL window as the negative caches.
	profileLogAt map[string]time.Time
}

func newProfileResolver() *profileResolver {
	return &profileResolver{
		now:          time.Now,
		chatTTL:      profilePositiveTTL,
		userTTL:      profilePositiveTTL,
		memberTTL:    profileMemberTTL,
		negativeTTL:  profileNegativeTTL,
		blockTTL:     contactBlockTTL,
		chats:        make(map[string]profileEntry[chatProfile]),
		users:        make(map[string]profileEntry[userProfile]),
		members:      make(map[string]profileEntry[map[string]string]),
		profileLogAt: make(map[string]time.Time),
	}
}

func (r *profileResolver) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

// freshEntry returns the entry and true when it is still inside its TTL.
// A fresh negative entry is returned with usable=false so callers skip the
// network instead of retrying a known failure.
func freshEntry[T any](m map[string]profileEntry[T], key string, now time.Time) (profileEntry[T], bool) {
	entry, ok := m[key]
	if !ok || now.After(entry.expires) {
		return profileEntry[T]{}, false
	}
	return entry, true
}

func pruneProfileEntries[T any](entries map[string]profileEntry[T], now time.Time) {
	for id, entry := range entries {
		if now.After(entry.expires) {
			delete(entries, id)
		}
	}
}

// pruneLocked runs from cache writes under r.mu. Most writes only check one
// timestamp; expired entries are swept periodically without another goroutine.
func (r *profileResolver) pruneLocked() {
	now := r.clock()
	if now.Before(r.nextPrune) {
		return
	}
	r.nextPrune = now.Add(r.negativeTTL)
	pruneProfileEntries(r.chats, now)
	pruneProfileEntries(r.users, now)
	pruneProfileEntries(r.members, now)
	for key, at := range r.profileLogAt {
		if now.Sub(at) >= r.negativeTTL {
			delete(r.profileLogAt, key)
		}
	}
}

// profileLogKey keeps chat and category independent without a separator that
// can appear in either identifier.
func profileLogKey(chatID, category string) string { return chatID + "\x00" + category }

// profileErrorCategory reduces a lookup error to its payload-free class.
// Real SDK failures are *profileError and carry only reason/status/code.
// HTTP status stays in the class so distinct failures such as 403 and 503
// are not suppressed by the same throttle entry.
func profileErrorCategory(err error) string {
	var pe *profileError
	if errors.As(err, &pe) && pe.reason != "" {
		if pe.reason == "http_error" {
			return pe.reason + ":" + strconv.Itoa(pe.status)
		}
		return pe.reason
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	return "lookup_failed"
}

// logThrottled emits message at most once per chatID and category inside
// negativeTTL. The negative caches already suppress repeated lookups; this
// map additionally covers batches that fan out to many users. It is swept
// lazily with the caches and starts no goroutine. Callers must pass only
// sanitized text such as profileError.Error() or a store error.
func (r *profileResolver) logThrottled(chatID, category, message string) {
	key := profileLogKey(chatID, category)
	r.mu.Lock()
	now := r.clock()
	if last, ok := r.profileLogAt[key]; ok && now.Sub(last) < r.negativeTTL {
		r.mu.Unlock()
		return
	}
	r.profileLogAt[key] = now
	r.mu.Unlock()
	logFailure(message)
}

// logProfileFailure records a sanitized profile lookup diagnosis.
func (r *profileResolver) logProfileFailure(chatID string, err error) {
	if err == nil {
		return
	}
	r.logThrottled(chatID, profileErrorCategory(err),
		"飞书资料读取失败 chat="+chatID+" "+err.Error())
}

func (r *profileResolver) storeChat(chatID string, value chatProfile, usable bool, ttl time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pruneLocked()
	r.chats[chatID] = profileEntry[chatProfile]{value: value, usable: usable, expires: r.clock().Add(ttl)}
}

// chat resolves a group's real name and avatar. Failures degrade to the
// caller's built-in placeholder and are negatively cached.
func (r *profileResolver) chat(ctx context.Context, api profileAPI, chatID string) chatProfile {
	r.mu.Lock()
	entry, fresh := freshEntry(r.chats, chatID, r.clock())
	r.mu.Unlock()
	if fresh {
		return entry.value
	}
	callCtx, cancel := context.WithTimeout(ctx, profileCallTimeout)
	defer cancel()
	value, err := api.chatProfile(callCtx, chatID)
	if err == nil && (value.Name != "" || value.Avatar != "") {
		r.storeChat(chatID, value, true, r.chatTTL)
		return value
	}
	if err == nil {
		err = profileCallError("empty_profile", 0, nil)
	}
	r.logProfileFailure(chatID, err)
	r.storeChat(chatID, chatProfile{}, false, r.negativeTTL)
	return chatProfile{}
}

func (r *profileResolver) storeUser(userID string, value userProfile, ttl time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pruneLocked()
	r.users[userID] = profileEntry[userProfile]{value: value, usable: true, expires: r.clock().Add(ttl)}
}

func (r *profileResolver) storeUserNegative(userID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pruneLocked()
	r.users[userID] = profileEntry[userProfile]{usable: false, expires: r.clock().Add(r.negativeTTL)}
}

func (r *profileResolver) contactBlocked() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.clock().Before(r.contactBlockedUntil)
}

func (r *profileResolver) blockContacts() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.contactBlockedUntil = r.clock().Add(r.blockTTL)
}

// sender resolves one member. It is kept as the small-cache test and fallback
// entry point; queue delivery and backfill use senders to batch directory calls.
func (r *profileResolver) sender(ctx context.Context, api profileAPI, chatID, userID string) userProfile {
	return r.senders(ctx, api, chatID, true, []string{userID})[userID]
}

// senders resolves distinct open IDs through the batch contact endpoint (50
// IDs per request). A group roster supplies names for entries the contact API
// could not return. Display identities never participate in authorization.
func (r *profileResolver) senders(ctx context.Context, api profileAPI, chatID string, allowMembers bool, userIDs []string) map[string]userProfile {
	results := make(map[string]userProfile, len(userIDs))
	pending := make([]string, 0, len(userIDs))
	seen := make(map[string]struct{}, len(userIDs))
	for _, userID := range userIDs {
		if _, duplicate := seen[userID]; duplicate {
			continue
		}
		seen[userID] = struct{}{}
		r.mu.Lock()
		entry, fresh := freshEntry(r.users, userID, r.clock())
		r.mu.Unlock()
		if fresh {
			if entry.usable {
				results[userID] = entry.value
			}
			continue
		}
		pending = append(pending, userID)
	}
	for start := 0; start < len(pending); start += maxBatchUsers {
		if ctx.Err() != nil {
			break
		}
		batch := pending[start:min(start+maxBatchUsers, len(pending))]
		if !r.contactBlocked() {
			resolvedAny := false
			callCtx, cancel := context.WithTimeout(ctx, profileCallTimeout)
			profiles, err := api.userProfiles(callCtx, batch)
			cancel()
			if err == nil {
				for _, userID := range batch {
					value := profiles[userID]
					if value.Name == "" {
						continue
					}
					resolvedAny = true
					ttl := r.userTTL
					if value.Avatar == "" {
						ttl = r.memberTTL
					}
					r.storeUser(userID, value, ttl)
					results[userID] = value
				}
			}
			// A successful response with no names means the tenant stripped the
			// contact fields. Avoid repeating that empty call for every sender;
			// the group roster can still supply display names.
			if err != nil {
				r.logProfileFailure(chatID, err)
			} else if !resolvedAny {
				r.logProfileFailure(chatID, profileCallError("empty_contact_fields", 0, nil))
			}
			if isProfilePermissionDenied(err) || err == nil && !resolvedAny {
				r.blockContacts()
			}
		}
		missing := make([]string, 0, len(batch))
		for _, userID := range batch {
			if _, ok := results[userID]; !ok {
				missing = append(missing, userID)
			}
		}
		if allowMembers && len(missing) > 0 && ctx.Err() == nil {
			members := r.memberNames(ctx, api, chatID)
			for _, userID := range missing {
				if name := members[userID]; name != "" {
					value := userProfile{Name: name}
					r.storeUser(userID, value, r.memberTTL)
					results[userID] = value
				}
			}
		}
		for _, userID := range batch {
			if _, ok := results[userID]; !ok {
				r.storeUserNegative(userID)
			}
		}
	}
	return results
}

// memberNames returns the cached open_id -> name roster for one chat.
func (r *profileResolver) memberNames(ctx context.Context, api profileAPI, chatID string) map[string]string {
	r.mu.Lock()
	entry, fresh := freshEntry(r.members, chatID, r.clock())
	r.mu.Unlock()
	if fresh {
		if entry.usable {
			return entry.value
		}
		return map[string]string{}
	}
	names, err := api.chatMemberNames(ctx, chatID)
	if err != nil {
		r.logProfileFailure(chatID, err)
	}
	if len(names) == 0 {
		if err == nil {
			r.logProfileFailure(chatID, profileCallError("empty_member_roster", 0, nil))
		}
		r.mu.Lock()
		r.pruneLocked()
		r.members[chatID] = profileEntry[map[string]string]{usable: false, expires: r.clock().Add(r.negativeTTL)}
		r.mu.Unlock()
		return map[string]string{}
	}
	ttl := r.memberTTL
	if err != nil {
		// Keep names from completed pages usable, but retry soon for the rest.
		ttl = r.negativeTTL
	}
	r.mu.Lock()
	r.pruneLocked()
	r.members[chatID] = profileEntry[map[string]string]{value: names, usable: true, expires: r.clock().Add(ttl)}
	r.mu.Unlock()
	return names
}

// cleanProfileName trims and rejects control characters and oversized names.
// Display names never participate in authorization.
func cleanProfileName(raw string) string {
	name := strings.TrimSpace(raw)
	if name == "" {
		return ""
	}
	if len([]rune(name)) > maxProfileNameRunes || containsControl(name) {
		return ""
	}
	return name
}

// cleanProfileAvatar applies the same Feishu host whitelist as bot avatars.
func cleanProfileAvatar(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || !validBotAvatar(raw) {
		return ""
	}
	return raw
}
