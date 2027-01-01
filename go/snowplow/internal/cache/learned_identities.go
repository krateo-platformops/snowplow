// learned_identities.go — #262: the registry of LEARNED identity classes.
//
// THE GAP. The prewarm engine seeds one cell set per binding REPRESENTATIVE
// (prewarm_enumeration.go). Since #423 the identity dimension of a
// resolved-output key is the requester's FULL matching-binding set, so a user
// who holds one extra binding (say a User-subject RoleBinding next to their
// group's) derives a key no representative ever mints. Their first navigation
// after every restart, and after every rotation, is cold.
//
// THE SOURCE. authn already mints, at every login, an x509 client certificate
// from the SAME userinfo it puts in the JWT: CN = username, O = groups
// (verified against the deployed authn 0.27.3, the version installer 0.3.367
// pins: internal/helpers/kube/certs.go NewCertificateRequest, fed by
// config/build.go generateCertAndClusterInfo with the userinfo the login route
// also hands encode.Success). It stores the cert in the `<user>-clientconfig`
// Secret in AUTHN_NAMESPACE, which snowplow already lists and watches
// (secrets_informer.go). So the identity classes are already persisted in the
// cluster; this file only READS them:
//
//   - S1 (survives restarts): every clientconfig Secret's certificate, parsed
//     only when the Secret's ResourceVersion changed. The username is the CN —
//     never the Secret name, which MakeDNS1123Compatible makes lossy.
//   - S2 (in memory): the identities of live customer /call traffic, observed
//     at the dispatcher ServeHTTP entry (never in the key-mint path the seeds
//     also run through). A live-only class expires with the caller's JWT.
//
// A class is (username, the FULL group set). Never a projection: a group that
// is unbound today can gain a binding tomorrow and change the user's key.
//
// PRIVACY (hard rule). The registry holds usernames and groups in memory only
// (nothing new at rest — the Secrets already exist). Nothing here logs a CN, a
// group string or a Secret name (a `-clientconfig` name embeds the username).
// The surfaces are counts (expvar) and LearnedClassLabel, a sha256 tag.

package cache

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/pem"
	"expvar"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/redact"
	corev1 "k8s.io/api/core/v1"
)

// clientCertificateDataKey is authn's storage contract (authn
// internal/helpers/kube/config/storage/storage.go: ClientCertLabel). The NAME
// selects a login artifact (credsecret.IsSessionName, authn's
// ClientConfigSecretName); a clientconfig Secret without a readable
// certificate is counted unparseable, unless it is one authn stripped
// (strippedSecret, #1801), which is counted stripped.
const clientCertificateDataKey = "client-certificate-data"

// LearnedIdentity is one learned class, as the seed engine consumes it.
// Groups is a sorted copy (the FULL set the certificate / JWT carried).
type LearnedIdentity struct {
	Username string
	Groups   []string
	// LastSeen is the newest evidence of the class: the certificate's NotBefore
	// (the login instant, which survives a restart) or the last live /call.
	LastSeen time.Time
}

// Key is the class key (LearnedClassKey).
func (l LearnedIdentity) Key() string { return LearnedClassKey(l.Username, l.Groups) }

type learnedClass struct {
	username   string
	groups     []string // sorted
	secretSeen time.Time
	liveSeen   atomic.Int64 // unix nanos of the last live /call (0 = never)
	liveExp    atomic.Int64 // unix nanos the live evidence expires (JWT exp)
	secrets    map[string]struct{}
}

func (c *learnedClass) lastSeen() time.Time {
	ls := c.secretSeen
	if n := c.liveSeen.Load(); n > 0 {
		if t := time.Unix(0, n); t.After(ls) {
			ls = t
		}
	}
	if now := time.Now(); ls.After(now) {
		ls = now // never in the future (see the ingest clamp)
	}
	return ls
}

// liveOnlyExpired reports a class with no Secret behind it whose live evidence
// (the caller's JWT) has expired.
func (c *learnedClass) liveOnlyExpired(now time.Time) bool {
	if len(c.secrets) > 0 {
		return false
	}
	exp := c.liveExp.Load()
	return exp > 0 && now.UnixNano() > exp
}

type secretState struct {
	rv          string
	classKey    string // "" when unparseable, stripped or a ServiceAccount
	unparseable bool
	stripped    bool // #1801: authn stripped its expired credential
	// signIn is the sign-in that the Secret stands for (signInPrint), with a classKey only.
	signIn [sha256.Size]byte
}

var learned struct {
	mu      sync.RWMutex
	classes map[string]*learnedClass
	secrets map[string]secretState // Secret name -> last parsed RV + class
	pending map[string]struct{}    // classes new since the last drain
	hooks   []func()
	// #1646 — first-login hooks (payload: the new class, from a clientconfig
	// Secret) and the classes the first-login lane owns (accepted, building or
	// built). The engine's class-seed scope skips an owned class.
	firstLoginHooks []func(LearnedIdentity)
	laneOwned       map[string]struct{}
	// everUsers is every username that has been a learned class in this
	// process (append-only, bounded by the user population). The privacy rail
	// keys on it: a cell a learned seed minted keeps that user as its
	// representative after the class is replaced (a re-login) or removed (a
	// Secret delete), and its refreshes must stay redacted.
	everUsers map[string]struct{}

	unparseable atomic.Int64 // clientconfig Secrets whose certificate did not parse
	stripped    atomic.Int64 // #1801: clientconfig Secrets authn stripped of their credential
}

// learnedAdmission is the seed engine's last capacity decision (set by the
// dispatchers package; read by the expvars below).
var learnedAdmission struct {
	seeded           atomic.Int64
	unseededCapacity atomic.Int64
	navOnly          atomic.Int64
	mu               sync.Mutex
	capacity         map[string]any
}

func ensureLearnedLocked() {
	if learned.classes == nil {
		learned.classes = map[string]*learnedClass{}
		learned.secrets = map[string]secretState{}
		learned.pending = map[string]struct{}{}
	}
	if learned.everUsers == nil {
		learned.everUsers = map[string]struct{}{}
	}
}

// WasLearnedUsername reports whether username has been a learned class in this
// process (the privacy rail's predicate; see everUsers).
func WasLearnedUsername(username string) bool {
	if username == "" {
		return false
	}
	learned.mu.RLock()
	defer learned.mu.RUnlock()
	_, ok := learned.everUsers[username]
	return ok
}

// LearnedClassKey is the exact (collision-free) class key: the username and
// the sorted EFFECTIVE group set (WithAuthenticatedGroup — a seed resolves, and
// so records its representative, with system:authenticated added, #424),
// \x00-separated. Never logged.
func LearnedClassKey(username string, groups []string) string {
	g := append([]string(nil), WithAuthenticatedGroup(username, groups)...)
	sort.Strings(g)
	return username + "\x00" + strings.Join(g, "\x00")
}

// LearnedClassLabel is the only form of a learned class that may reach a log
// line or a debug surface: the class key's redact label under the "learned"
// prefix (#453: HMAC-SHA256 under the per-process key, so it cannot be
// reversed by hashing a dictionary of tenant usernames). LOG AND DEBUG ONLY:
// it changes on every restart and is never a cache, memo or SSE key.
func LearnedClassLabel(username string, groups []string) string {
	return redact.Prefixed("learned", LearnedClassKey(username, groups))
}

// LearnedIdentitiesSnapshot returns every live class, newest LastSeen first
// (ties by class key, so the order is total and deterministic). A live-only
// class whose JWT expired is dropped here.
func LearnedIdentitiesSnapshot() []LearnedIdentity {
	now := time.Now()
	learned.mu.RLock()
	expired := false
	out := make([]LearnedIdentity, 0, len(learned.classes))
	for _, c := range learned.classes {
		if c.liveOnlyExpired(now) {
			expired = true
			continue
		}
		out = append(out, LearnedIdentity{
			Username: c.username,
			Groups:   append([]string(nil), c.groups...),
			LastSeen: c.lastSeen(),
		})
	}
	learned.mu.RUnlock()
	if expired {
		purgeExpiredLiveOnly(now)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].LastSeen.Equal(out[j].LastSeen) {
			return out[i].LastSeen.After(out[j].LastSeen)
		}
		return out[i].Key() < out[j].Key()
	})
	return out
}

func purgeExpiredLiveOnly(now time.Time) {
	learned.mu.Lock()
	defer learned.mu.Unlock()
	for k, c := range learned.classes {
		if c.liveOnlyExpired(now) {
			delete(learned.classes, k)
			delete(learned.pending, k)
			delete(learned.laneOwned, k)
		}
	}
}

// RegisterLearnedClassHook adds a callback fired (synchronously, after the
// registry lock is released) whenever a NEW class appears — a login or a
// membership change seen through a clientconfig Secret ADD/UPDATE, or a new
// live identity. The callback must not block (the dispatchers handler only
// enqueues a coalesced, payload-free engine scope); the new classes are read
// with DrainPendingLearnedClasses.
func RegisterLearnedClassHook(fn func()) {
	if fn == nil {
		return
	}
	learned.mu.Lock()
	learned.hooks = append(learned.hooks, fn)
	learned.mu.Unlock()
}

func fireLearnedHooks(hooks []func()) {
	for _, fn := range hooks {
		fn()
	}
}

// DrainPendingLearnedClasses takes and resets the set of classes that appeared
// since the last drain (class keys).
func DrainPendingLearnedClasses() map[string]struct{} {
	learned.mu.Lock()
	defer learned.mu.Unlock()
	ensureLearnedLocked()
	out := learned.pending
	learned.pending = map[string]struct{}{}
	return out
}

// RemergePendingLearnedClasses puts keys back into the pending set (a cut
// class-seed run must not drop a login).
func RemergePendingLearnedClasses(keys map[string]struct{}) {
	if len(keys) == 0 {
		return
	}
	learned.mu.Lock()
	defer learned.mu.Unlock()
	ensureLearnedLocked()
	for k := range keys {
		if _, live := learned.classes[k]; live {
			learned.pending[k] = struct{}{}
		}
	}
}

// parseClientconfigCertificate reads (CN, O, NotBefore) from a clientconfig
// Secret. authn stores the certificate as base64(PEM) through StringData
// (gen.go: base64.StdEncoding.EncodeToString(crt)), so Data holds the base64
// text; a raw PEM value is accepted too.
func parseClientconfigCertificate(sec *corev1.Secret) (username string, groups []string, notBefore time.Time, ok bool) {
	raw, has := sec.Data[clientCertificateDataKey]
	if !has || len(raw) == 0 {
		return "", nil, time.Time{}, false
	}
	pemBytes := raw
	if !strings.HasPrefix(strings.TrimSpace(string(raw)), "-----BEGIN") {
		dec, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(raw)))
		if err != nil {
			return "", nil, time.Time{}, false
		}
		pemBytes = dec
	}
	block, _ := pem.Decode(pemBytes)
	if block == nil || block.Type != "CERTIFICATE" {
		return "", nil, time.Time{}, false
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil || cert.Subject.CommonName == "" {
		return "", nil, time.Time{}, false
	}
	g := append([]string(nil), cert.Subject.Organization...)
	sort.Strings(g)
	return cert.Subject.CommonName, g, cert.NotBefore, true
}

// isClientconfigSecret selects the login artifacts by NAME ONLY. It never
// filters on the certificate key: a clientconfig authn writes in some other
// format (no client-certificate-data) must count as UNPARSEABLE, not be skipped,
// or the format-drift alarm (from_secrets == 0 while clientconfig Secrets
// that are not stripped exist: clientconfig_secrets - secrets_stripped > 0)
// reads 0/0 — a zero that looks like health.
//
// #994 — ONLY the session Secret `<user>-clientconfig` is a login artifact. A
// step-up Secret `<user>-clientconfig-stepup` (authn#49) is excluded ON
// PURPOSE: its credential lives about 15 minutes, so prewarming its class
// (the session's groups plus krateo:loa:2) is seed work for an identity that
// is about to disappear, and it is not a login, so it must not count in the
// format-drift alarm's denominator. credsecret.IsSessionName excludes it: the
// suffixes are disjoint by authn's contract (TestLearned994_* pins it). A
// step-up session still reaches the registry through S2 (live /call traffic),
// which expires with its JWT — no later than its credential.
func isClientconfigSecret(sec *corev1.Secret) bool {
	return sec != nil && credsecret.IsSessionName(sec.Name)
}

// strippedSecret reports a session Secret whose expired credential authn
// stripped (authn#196, #1801): it carries credsecret.StrippedAtAnnotation and
// no certificate. It is an expected state, not authn's format moving, so the
// scan counts it as stripped and never as unparseable. A Secret with no
// certificate and no marker is still format drift (unparseable); one with the
// marker and a certificate is judged by its certificate. A certificate value
// that is only white space is no certificate (credsecret.Blank, the rule the
// readers apply).
func strippedSecret(sec *corev1.Secret) bool {
	if _, marked := sec.GetAnnotations()[credsecret.StrippedAtAnnotation]; !marked {
		return false
	}
	return credsecret.Blank(sec.Data[clientCertificateDataKey])
}

// authnAnnotationPrefix begins every annotation that authn writes on a session Secret: among
// them the moment before which no sign-in counts, and that the person is blocked.
const authnAnnotationPrefix = "authn.krateo.io/"

// signInPrint tells one sign-in from another: the certificate, which holds the person, the
// groups and how long it is valid, and all that authn says about it. While it stays the same,
// a Secret written anew is the same sign-in: a label, an owner, or an annotation of somebody
// else has changed.
func signInPrint(sec *corev1.Secret) (sum [sha256.Size]byte) {
	h := sha256.New()
	put := func(part string) { // with its length: no two lists are written alike
		h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(part))))
		h.Write([]byte(part))
	}
	put(string(sec.Data[clientCertificateDataKey]))
	for _, name := range slices.Sorted(maps.Keys(sec.Annotations)) {
		if strings.HasPrefix(name, authnAnnotationPrefix) {
			put(name)
			put(sec.Annotations[name])
		}
	}
	h.Sum(sum[:0])
	return sum
}

// detachSecretLocked removes the Secret source from its class, dropping the
// class when nothing else (another Secret or unexpired live evidence) keeps it.
func detachSecretLocked(name string, st secretState, now time.Time) {
	if st.classKey == "" {
		return
	}
	c, ok := learned.classes[st.classKey]
	if !ok {
		return
	}
	delete(c.secrets, name)
	if len(c.secrets) > 0 {
		return
	}
	// Signed out: what the first-login lane shares for the person ends now, also while the
	// class lives on through the JWT of their last /call (first_login_share.go).
	delete(learned.laneOwned, st.classKey)
	if exp := c.liveExp.Load(); exp > 0 && now.UnixNano() <= exp {
		return // still live through the caller's JWT
	}
	delete(learned.classes, st.classKey)
	delete(learned.pending, st.classKey)
}

// syncLearnedFromSecrets reconciles S1 with the Secrets informer's current
// item set. Called from rebuildSecretsSnapshot (the single-writer rebuild
// goroutine). A certificate is parsed only when its Secret's ResourceVersion
// changed; a vanished Secret detaches its class. A Secret that was written anew
// and says the same about the sign-in (signInPrint) changes nothing.
func syncLearnedFromSecrets(items []*corev1.Secret) {
	now := time.Now()
	learned.mu.Lock()
	ensureLearnedLocked()
	seen := make(map[string]struct{}, len(items))
	added := false
	var newFromSecret []LearnedIdentity // #1646: classes this call created
	unparseable, stripped := int64(0), int64(0)
	for _, sec := range items {
		if !isClientconfigSecret(sec) {
			continue
		}
		seen[sec.Name] = struct{}{}
		prev, had := learned.secrets[sec.Name]
		if had && prev.rv == sec.ResourceVersion && sec.ResourceVersion != "" {
			if prev.unparseable {
				unparseable++
			}
			if prev.stripped {
				stripped++
			}
			continue
		}
		user, groups, notBefore, ok := parseClientconfigCertificate(sec)
		isSA := false
		if ok {
			// #130 F3: a ServiceAccount never renders the frontend; it is not a
			// seed class (mirrors the SA-only binding exclusion). It is not
			// "unparseable" either.
			_, _, isSA = ParseServiceAccountUsername(user)
		}
		// #1382 — the Secret is learned under its certificate's CN, and only
		// when it is that user's (endpoints.OwnsSecret): a Secret whose
		// authn.krateo.io/username annotation names someone else claims a CN
		// it does not own, and learning it would merge it into, or mint, a
		// class for a user it does not belong to. It is skipped: no class,
		// and not unparseable (its certificate parsed).
		notOwned := ok && !isSA && !endpoints.OwnsSecret(sec, user)
		var signIn [sha256.Size]byte
		if ok && !isSA && !notOwned {
			signIn = signInPrint(sec)
			if had && prev.classKey != "" && prev.signIn == signIn {
				// The same sign-in, written once more: the person is no newcomer, and
				// what the first-login lane does for them goes on (#1646).
				prev.rv = sec.ResourceVersion
				learned.secrets[sec.Name] = prev
				continue
			}
		}
		if had {
			detachSecretLocked(sec.Name, prev, now)
		}
		if notOwned {
			learned.secrets[sec.Name] = secretState{rv: sec.ResourceVersion}
			continue
		}
		if !ok || isSA {
			// #1801 — a Secret authn stripped has no certificate to learn a
			// class from, and its class stays detached (no prewarm for an
			// expired person), but it is counted apart: an expected strip
			// must not read as format drift.
			st := secretState{rv: sec.ResourceVersion}
			switch {
			case !ok && strippedSecret(sec):
				st.stripped = true
				stripped++
			case !ok:
				st.unparseable = true
				unparseable++
			}
			learned.secrets[sec.Name] = st
			continue
		}
		key := LearnedClassKey(user, groups)
		c, exists := learned.classes[key]
		if !exists {
			c = &learnedClass{username: user, groups: groups, secrets: map[string]struct{}{}}
			learned.classes[key] = c
			learned.pending[key] = struct{}{}
			learned.everUsers[user] = struct{}{}
			added = true
			newFromSecret = append(newFromSecret, LearnedIdentity{
				Username: user,
				Groups:   append([]string(nil), c.groups...),
				LastSeen: now,
			})
		}
		c.secrets[sec.Name] = struct{}{}
		// LastSeen orders admission newest-first: a future NotBefore (forged, or
		// a skewed signer clock) is clamped to the instant it was observed, so it
		// cannot sort newest forever and crowd real logins out of the bound.
		if notBefore.After(now) {
			notBefore = now
		}
		if notBefore.After(c.secretSeen) {
			c.secretSeen = notBefore
		}
		learned.secrets[sec.Name] = secretState{rv: sec.ResourceVersion, classKey: key, signIn: signIn}
	}
	for name, st := range learned.secrets {
		if _, still := seen[name]; still {
			continue
		}
		detachSecretLocked(name, st, now)
		delete(learned.secrets, name)
	}
	learned.unparseable.Store(unparseable)
	learned.stripped.Store(stripped)
	var hooks []func()
	var firstLogin []func(LearnedIdentity)
	if added {
		hooks = append(hooks, learned.hooks...)
		firstLogin = append(firstLogin, learned.firstLoginHooks...)
	}
	learned.mu.Unlock()
	// #1646 — the first-login hooks run BEFORE the plain ones: the lane claims
	// the class (SetFirstLoginLaneOwned) before the engine's hook can enqueue a
	// scope that drains it.
	for _, id := range newFromSecret {
		for _, fn := range firstLogin {
			fn(id)
		}
	}
	fireLearnedHooks(hooks)
}

// RegisterFirstLoginHook (#1646) adds a callback fired synchronously, after
// the registry lock is released, for every class a clientconfig Secret creates
// (a login of an identity class that was not registered). It is NOT fired for
// a class that appears from live /call traffic (the first /call has already
// arrived by then) nor for a class that already exists (its cells are warm or
// owned by the refresher). The callback must not block; it receives the
// class's identity (usernames and groups stay in memory, never logged).
func RegisterFirstLoginHook(fn func(LearnedIdentity)) {
	if fn == nil {
		return
	}
	learned.mu.Lock()
	learned.firstLoginHooks = append(learned.firstLoginHooks, fn)
	learned.mu.Unlock()
}

// SetFirstLoginLaneOwned (#1646) records whether the first-login lane owns
// the class key: it accepted it and is building it, or built it. The engine's
// class-seed scope skips an owned class (FirstLoginLaneOwns); a lane that
// cannot finish a class clears the flag and re-merges it
// (RemergePendingLearnedClasses), so the engine seeds it. Ownership ends with the
// class's last Secret (detachSecretLocked): a sign-out, or a new sign-in (signInPrint).
func SetFirstLoginLaneOwned(key string, owned bool) {
	learned.mu.Lock()
	defer learned.mu.Unlock()
	ensureLearnedLocked()
	if !owned {
		delete(learned.laneOwned, key)
		return
	}
	if _, live := learned.classes[key]; !live {
		return
	}
	if learned.laneOwned == nil {
		learned.laneOwned = map[string]struct{}{}
	}
	learned.laneOwned[key] = struct{}{}
}

// FirstLoginLaneOwns reports whether the lane owns the class key.
func FirstLoginLaneOwns(key string) bool {
	learned.mu.RLock()
	defer learned.mu.RUnlock()
	_, ok := learned.laneOwned[key]
	return ok
}

// ObserveLiveIdentity records S2: a live customer /call's identity. exp is the
// caller's JWT expiry; a live-only class is dropped once it passes. A zero exp
// only refreshes an existing class (an identity with no expiry is never
// registered from traffic alone). Cache-off: no-op.
func ObserveLiveIdentity(username string, groups []string, exp time.Time) {
	if Disabled() || username == "" {
		return
	}
	if _, _, isSA := ParseServiceAccountUsername(username); isSA {
		return
	}
	key := LearnedClassKey(username, groups)
	now := time.Now()
	learned.mu.RLock()
	c, ok := learned.classes[key]
	learned.mu.RUnlock()
	if ok {
		c.liveSeen.Store(now.UnixNano())
		for !exp.IsZero() {
			cur := c.liveExp.Load()
			if exp.UnixNano() <= cur || c.liveExp.CompareAndSwap(cur, exp.UnixNano()) {
				break
			}
		}
		return
	}
	if exp.IsZero() || !exp.After(now) {
		return
	}
	g := append([]string(nil), groups...)
	sort.Strings(g)
	learned.mu.Lock()
	ensureLearnedLocked()
	var hooks []func()
	if _, raced := learned.classes[key]; !raced {
		nc := &learnedClass{username: username, groups: g, secrets: map[string]struct{}{}}
		nc.liveSeen.Store(now.UnixNano())
		nc.liveExp.Store(exp.UnixNano())
		learned.classes[key] = nc
		learned.pending[key] = struct{}{}
		learned.everUsers[username] = struct{}{}
		hooks = append(hooks, learned.hooks...)
	}
	learned.mu.Unlock()
	fireLearnedHooks(hooks)
}

// SetLearnedAdmissionStats records the seed engine's last capacity decision:
// seeded = classes admitted that had at least one distinct target;
// unseededCapacity = classes with a distinct target left out by the bound.
// capacity carries the measured inputs (numbers and a bound name only — no
// identity) for snowplow_learned_classes_capacity.
func SetLearnedAdmissionStats(seeded, unseededCapacity int, capacity map[string]any) {
	learnedAdmission.seeded.Store(int64(seeded))
	learnedAdmission.unseededCapacity.Store(int64(unseededCapacity))
	learnedAdmission.mu.Lock()
	learnedAdmission.capacity = capacity
	learnedAdmission.mu.Unlock()
}

// LearnedClassCounts returns (registered, fromSecrets, secretsUnparseable).
func LearnedClassCounts() (registered, fromSecrets, unparseable int) {
	learned.mu.RLock()
	defer learned.mu.RUnlock()
	for _, c := range learned.classes {
		registered++
		if len(c.secrets) > 0 {
			fromSecrets++
		}
	}
	return registered, fromSecrets, int(learned.unparseable.Load())
}

// LearnedStrippedSecrets returns how many `*-clientconfig` Secrets the last
// scan found stripped of their credential by authn (#1801): counted apart from
// the unparseable ones, which signal format drift.
func LearnedStrippedSecrets() int { return int(learned.stripped.Load()) }

// SetLearnedNavOnly records how many classes the last boot pass seeded
// pre-latch (nav widgets) but its RA-phase admission then dropped.
func SetLearnedNavOnly(n int) { learnedAdmission.navOnly.Store(int64(n)) }

// LearnedNavOnly returns the last SetLearnedNavOnly value.
func LearnedNavOnly() int { return int(learnedAdmission.navOnly.Load()) }

// LearnedClientconfigSecrets returns how many `*-clientconfig` Secrets the
// registry sees. Less LearnedStrippedSecrets, it is the denominator of the
// format-drift alarm (#1801).
func LearnedClientconfigSecrets() int {
	learned.mu.RLock()
	defer learned.mu.RUnlock()
	return len(learned.secrets)
}

// LearnedAdmissionStats returns (seeded, unseededCapacity).
func LearnedAdmissionStats() (seeded, unseededCapacity int) {
	return int(learnedAdmission.seeded.Load()), int(learnedAdmission.unseededCapacity.Load())
}

// init publishes the learned-class surface only when the cache subsystem is
// on (CFG-1: learned classes exist only to seed L1 — e2e/bench/cfg1_probe).
//
//	snowplow_learned_classes_registered          — every class in the registry
//	snowplow_learned_classes_seeded              — admitted classes with ≥1 distinct target
//	snowplow_learned_classes_unseeded_capacity   — distinct classes left out by the LAST bound decision
//	                                               (at boot, the RA-phase decision: a class seeded nav-only
//	                                               pre-latch but pruned there is INCLUDED, and also counted in
//	                                               snowplow_learned_classes_nav_only)
//	snowplow_learned_classes_nav_only            — classes the last boot pass seeded pre-latch whose RA-phase
//	                                               admission then dropped them (nav cells only; they age out)
//	snowplow_learned_classes_from_secrets        — classes backed by a clientconfig Secret;
//	                                               0 while clientconfig Secrets that are not stripped
//	                                               exist (clientconfig_secrets - secrets_stripped > 0)
//	                                               is an ALARM (authn's certificate format moved)
//	snowplow_learned_classes_secrets_unparseable — clientconfig Secrets no class could be read from
//	                                               (format drift; a stripped Secret is not counted here)
//	snowplow_learned_classes_secrets_stripped    — clientconfig Secrets authn stripped of their expired
//	                                               credential (#1801, credsecret.StrippedAtAnnotation)
//	snowplow_learned_clientconfig_secrets        — every `*-clientconfig` Secret seen (the alarm's denominator)
//	snowplow_learned_classes_capacity            — the measured inputs of the last bound
func init() {
	if Disabled() {
		return
	}
	RegisterLearnedClassesExpvar()
}

var learnedExpvarOnce sync.Once

// RegisterLearnedClassesExpvar publishes the learned-class surface on
// /debug/vars. Idempotent; called from the Disabled()-gated init above (and by
// arms that run with the cache turned on after process start).
func RegisterLearnedClassesExpvar() {
	learnedExpvarOnce.Do(publishLearnedClassesExpvar)
}

func publishLearnedClassesExpvar() {
	expvar.Publish("snowplow_learned_classes_registered", expvar.Func(func() any {
		r, _, _ := LearnedClassCounts()
		return r
	}))
	expvar.Publish("snowplow_learned_classes_seeded", expvar.Func(func() any {
		return learnedAdmission.seeded.Load()
	}))
	expvar.Publish("snowplow_learned_classes_nav_only", expvar.Func(func() any {
		return learnedAdmission.navOnly.Load()
	}))
	expvar.Publish("snowplow_learned_classes_unseeded_capacity", expvar.Func(func() any {
		return learnedAdmission.unseededCapacity.Load()
	}))
	expvar.Publish("snowplow_learned_classes_from_secrets", expvar.Func(func() any {
		_, s, _ := LearnedClassCounts()
		return s
	}))
	expvar.Publish("snowplow_learned_classes_secrets_unparseable", expvar.Func(func() any {
		return learned.unparseable.Load()
	}))
	expvar.Publish("snowplow_learned_classes_secrets_stripped", expvar.Func(func() any {
		return learned.stripped.Load()
	}))
	expvar.Publish("snowplow_learned_clientconfig_secrets", expvar.Func(func() any {
		return LearnedClientconfigSecrets()
	}))
	expvar.Publish("snowplow_learned_classes_capacity", expvar.Func(func() any {
		learnedAdmission.mu.Lock()
		defer learnedAdmission.mu.Unlock()
		out := make(map[string]any, len(learnedAdmission.capacity))
		for k, v := range learnedAdmission.capacity {
			out[k] = v
		}
		return out
	}))
}

// SyncLearnedFromSecretsForTest drives S1 with an explicit item set.
func SyncLearnedFromSecretsForTest(items []*corev1.Secret) { syncLearnedFromSecrets(items) }

// ResetLearnedIdentitiesForTest clears the registry, its hooks and the stats.
func ResetLearnedIdentitiesForTest() {
	learned.mu.Lock()
	learned.classes = nil
	learned.secrets = nil
	learned.pending = nil
	learned.everUsers = nil
	learned.hooks = nil
	learned.firstLoginHooks = nil
	learned.laneOwned = nil
	learned.unparseable.Store(0)
	learned.stripped.Store(0)
	learned.mu.Unlock()
	SetLearnedAdmissionStats(0, 0, nil)
	SetLearnedNavOnly(0)
}

// LearnedAdmissionCapacity returns a copy of the last bound's measured inputs
// (the snowplow_learned_classes_capacity map), nil before any decision.
func LearnedAdmissionCapacity() map[string]any {
	learnedAdmission.mu.Lock()
	defer learnedAdmission.mu.Unlock()
	if learnedAdmission.capacity == nil {
		return nil
	}
	out := make(map[string]any, len(learnedAdmission.capacity))
	for k, v := range learnedAdmission.capacity {
		out[k] = v
	}
	return out
}
