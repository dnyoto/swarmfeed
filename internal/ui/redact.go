package ui

import (
	"regexp"
	"strings"

	"github.com/dnyoto/swarmfeed/internal/core"
)

type redactRule struct {
	name string
	re   *regexp.Regexp
}

var secretRedactRules = []redactRule{
	{name: "pem_key", re: regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`)},
	{name: "anthropic_key", re: regexp.MustCompile(`\bsk-ant-[A-Za-z0-9_-]{16,}\b`)},
	{name: "openai_key", re: regexp.MustCompile(`\bsk-(?:proj-)?[A-Za-z0-9_-]{20,}\b`)},
	{name: "github_token", re: regexp.MustCompile(`\bgh[pousr]_[A-Za-z0-9]{20,}\b`)},
	{name: "github_pat", re: regexp.MustCompile(`\bgithub_pat_[A-Za-z0-9_]{20,}\b`)},
	{name: "google_api_key", re: regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{30,}\b`)},
	{name: "aws_access_key", re: regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`)},
	{name: "bearer_token", re: regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{20,}\b`)},
}

// RedactText replaces high-confidence credential patterns with [REDACTED:<kind>] and reports whether any replacement occurred.
func RedactText(s string) (string, bool) {
	if s == "" {
		return "", false
	}
	out := s
	changed := false
	for _, r := range secretRedactRules {
		if r.re.MatchString(out) {
			repl := "[REDACTED:" + r.name + "]"
			if r.name == "bearer_token" {
				repl = "Bearer [REDACTED:token]"
			}
			out = r.re.ReplaceAllString(out, repl)
			changed = true
		}
	}
	return out, changed
}

func redactStringSlice(in []string) ([]string, bool) {
	if len(in) == 0 {
		return in, false
	}
	out := make([]string, len(in))
	any := false
	for i, s := range in {
		r, c := RedactText(s)
		out[i] = r
		if c {
			any = true
		}
	}
	return out, any
}

// TruncateRunes trims s to at most maxRunes UTF-8 runes, appending an ellipsis if clipped.
func TruncateRunes(s string, maxRunes int) (string, bool) {
	s = strings.TrimSpace(s)
	if maxRunes <= 0 {
		return "", s != ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s, false
	}
	if maxRunes <= 1 {
		return string(runes[:maxRunes]), true
	}
	return strings.TrimSpace(string(runes[:maxRunes-1])) + "…", true
}

func redactStr(p *string) bool {
	if p == nil || *p == "" {
		return false
	}
	r, c := RedactText(*p)
	*p = r
	return c
}

func redactSlice(p *[]string) bool {
	if p == nil || len(*p) == 0 {
		return false
	}
	r, c := redactStringSlice(*p)
	*p = r
	return c
}

// RedactOverviewItem redacts all served text fields in an overview card (H1/Item 4).
func RedactOverviewItem(item *core.SwarmOverviewItem) {
	if item == nil {
		return
	}
	redactStr(&item.ID)
	redactStr(&item.Name)
	redactStr(&item.WorkspaceRoot)
	redactStr(&item.SwarmHome)
	redactStr(&item.DBPath)
	redactStr(&item.Health)
	if item.HealthMessage != "" {
		r, _ := RedactText(item.HealthMessage)
		item.HealthMessage, _ = TruncateRunes(r, 500)
	}
}

// RedactSnapshot sanitizes EVERY served text field in a core.UISnapshot unconditionally,
// including unexported rawLocks/rawRecoveries retained for wall-clock ticks (§5.6, H1).
func RedactSnapshot(snap *core.UISnapshot) {
	if snap == nil {
		return
	}
	redactStr(&snap.SwarmID)
	redactStr(&snap.Name)
	redactStr(&snap.WorkspaceRoot)
	redactStr(&snap.SwarmHome)
	redactStr(&snap.Health)
	if snap.HealthMessage != "" {
		r, _ := RedactText(snap.HealthMessage)
		snap.HealthMessage, _ = TruncateRunes(r, 500)
	}
	for i := range snap.Agents {
		redactAgent(&snap.Agents[i])
	}
	for i := range snap.Jobs {
		redactJob(&snap.Jobs[i])
	}
	for i := range snap.Bids {
		redactBid(&snap.Bids[i])
	}
	for i := range snap.RecentEvents {
		redactEvent(&snap.RecentEvents[i])
	}
	for i := range snap.Questions {
		redactQuestion(&snap.Questions[i])
	}
	for i := range snap.Posts {
		redactPost(&snap.Posts[i])
	}
	snap.TransformWallClockSources(redactLock, redactRecovery)
	if snap.Sweeper != nil {
		redactStr(&snap.Sweeper.HolderID)
	}
}

func redactAgent(a *core.UIAgent) {
	if a == nil {
		return
	}
	changed := false
	for _, p := range []*string{
		&a.ID, &a.AgentID, &a.Profile, &a.SessionID, &a.AgentTier, &a.ParentAgentID,
		&a.Status, &a.EffectiveStatus, &a.TrustTier, &a.WorkspaceRoot,
		&a.Model.Provider, &a.Model.Name,
		&a.CLIHarness, &a.WakeMode, &a.ResumeHarness, &a.SessionRefSource,
		&a.LogonSessionID, &a.ShutdownReason,
		&a.Role.Source, &a.Role.Title, &a.Role.Description,
		&a.Fingerprint.WorkState, &a.Fingerprint.BlockedOn, &a.Fingerprint.CurrentTask,
	} {
		if redactStr(p) {
			changed = true
		}
	}
	for _, sp := range []*[]string{
		&a.Model.Capabilities, &a.Role.Tags, &a.Role.Exclusions,
		&a.Fingerprint.ActiveWriteFiles, &a.Fingerprint.ActiveFiles,
		&a.Fingerprint.WatchedPaths, &a.Fingerprint.SubscribedThreads, &a.Fingerprint.MutedThreads,
	} {
		if redactSlice(sp) {
			changed = true
		}
	}
	for i := range a.Fingerprint.ActiveJobs {
		aj := &a.Fingerprint.ActiveJobs[i]
		for _, p := range []*string{&aj.JobID, &aj.ParentJobID, &aj.RootJobID} {
			if redactStr(p) {
				changed = true
			}
		}
	}
	for i := range a.Fingerprint.Dependencies {
		dep := &a.Fingerprint.Dependencies[i]
		for _, p := range []*string{&dep.AgentID, &dep.JobID, &dep.Label} {
			if redactStr(p) {
				changed = true
			}
		}
	}
	if changed {
		a.Redacted = true
	}
}

func redactJob(j *core.UIJob) {
	if j == nil {
		return
	}
	changed := false
	for _, p := range []*string{
		&j.ID, &j.JobID, &j.ParentJobID, &j.RootJobID,
		&j.OriginProfile, &j.OriginSessionID, &j.OriginAgentID, &j.OwnerAgentID,
		&j.Prompt, &j.MinTrustTier, &j.ExplicitTarget, &j.ComplexityHint,
		&j.WorkspaceMode, &j.Status, &j.ResultSummary, &j.TestsResult,
	} {
		if redactStr(p) {
			changed = true
		}
	}
	for _, sp := range []*[]string{
		&j.IntentTags, &j.RequiredCapabilities, &j.DependsOnJobIDs,
		&j.ContextRefs, &j.ArtifactRefs,
	} {
		if redactSlice(sp) {
			changed = true
		}
	}
	if j.MergeRef != nil {
		for _, p := range []*string{&j.MergeRef.Branch, &j.MergeRef.HeadSHA} {
			if redactStr(p) {
				changed = true
			}
		}
	}
	if changed {
		j.Redacted = true
	}
}

func redactBid(b *core.UIJobBid) {
	if b == nil {
		return
	}
	changed := false
	for _, p := range []*string{&b.ID, &b.JobID, &b.AgentID, &b.Stance, &b.ProposedMode, &b.Rationale, &b.DeferTo} {
		if redactStr(p) {
			changed = true
		}
	}
	if redactSlice(&b.NeededCoSpecialities) {
		changed = true
	}
	if changed {
		b.Redacted = true
	}
}

func redactEvent(e *core.UIJobEvent) {
	if e == nil {
		return
	}
	changed := false
	for _, p := range []*string{&e.JobID, &e.EventType, &e.ActorID, &e.PayloadJSON} {
		if redactStr(p) {
			changed = true
		}
	}
	if changed {
		e.Redacted = true
	}
}

func redactQuestion(q *core.UIJobQuestion) {
	if q == nil {
		return
	}
	changed := false
	for _, p := range []*string{&q.ID, &q.QuestionID, &q.JobID, &q.AskedBy, &q.Prompt, &q.Status, &q.Answer, &q.AnsweredBySession} {
		if redactStr(p) {
			changed = true
		}
	}
	if redactSlice(&q.Options) {
		changed = true
	}
	if changed {
		q.Redacted = true
	}
}

func redactPost(p *core.UIBoardPost) {
	if p == nil {
		return
	}
	changed := false
	for _, s := range []*string{
		&p.ID, &p.PostID, &p.ThreadID, &p.ParentPostID, &p.JobID, &p.RootJobID,
		&p.AuthorID, &p.Kind, &p.Summary, &p.Body, &p.UrgencyHint, &p.BlastRadius,
	} {
		if redactStr(s) {
			changed = true
		}
	}
	for _, sp := range []*[]string{&p.Tags, &p.ScopeFiles, &p.ScopeSymbols, &p.Mentions, &p.ArtifactRefs} {
		if redactSlice(sp) {
			changed = true
		}
	}
	if changed {
		p.Redacted = true
	}
}

func redactLock(l *core.UIFileLock) {
	if l == nil {
		return
	}
	for _, p := range []*string{&l.ID, &l.WorktreeRoot, &l.ConflictKey, &l.RepoPath, &l.HolderAgentID} {
		redactStr(p)
	}
}

func redactRecovery(r *core.UIRecoveryLaunch) {
	if r == nil {
		return
	}
	for _, p := range []*string{&r.ID, &r.AgentID, &r.Harness, &r.Mode} {
		redactStr(p)
	}
}

func RedactJobDetail(d *core.UIJobDetail) {
	if d == nil {
		return
	}
	redactJob(&d.Job)
	for i := range d.Bids {
		redactBid(&d.Bids[i])
	}
	for i := range d.Events {
		redactEvent(&d.Events[i])
	}
	for i := range d.Questions {
		redactQuestion(&d.Questions[i])
	}
	for i := range d.LinkedPosts {
		redactPost(&d.LinkedPosts[i])
	}
	for i := range d.ChildJobs {
		redactJob(&d.ChildJobs[i])
	}
	for i := range d.DependencyJobs {
		redactJob(&d.DependencyJobs[i])
	}
	for i := range d.Episodes {
		ep := &d.Episodes[i]
		changed := false
		for _, p := range []*string{&ep.ID, &ep.EpisodeID, &ep.JobID, &ep.AgentID, &ep.ModelName, &ep.TestsResult, &ep.FinalStatus, &ep.Note} {
			if redactStr(p) {
				changed = true
			}
		}
		if redactSlice(&ep.Tags) {
			changed = true
		}
		if changed {
			ep.Redacted = true
		}
	}
}

func RedactInboxPage(p *core.UIAgentInboxPage) {
	if p == nil {
		return
	}
	redactStr(&p.AgentID)
	for i := range p.Items {
		it := &p.Items[i]
		changed := false
		for _, s := range []*string{
			&it.ID, &it.InboxID, &it.RecipientID, &it.Lane, &it.PostID, &it.JobID,
			&it.QuestionID, &it.EventType, &it.ActionHint, &it.Reason,
			&it.Summary, &it.Body, &it.DeliveryMode,
		} {
			if redactStr(s) {
				changed = true
			}
		}
		if redactSlice(&it.Options) {
			changed = true
		}
		if changed {
			it.Redacted = true
		}
	}
}

func RedactPostsPage(p *core.UIPostsPage) {
	if p == nil {
		return
	}
	for i := range p.Posts {
		redactPost(&p.Posts[i])
	}
}

// RedactSubagentSummary redacts all served text fields on a NativeSubagentSummary (H1).
func RedactSubagentSummary(s *NativeSubagentSummary) {
	if s == nil {
		return
	}
	changed := false
	for _, p := range []*string{
		&s.ID, &s.SubagentID, &s.Source, &s.ParentAgentID, &s.ParentSubagentID,
		&s.CLIHarness, &s.AgentType, &s.Title, &s.Model, &s.RequestShape,
		&s.Status, &s.FinalSummary,
	} {
		if redactStr(p) {
			changed = true
		}
	}
	if changed {
		s.Redacted = true
	}
}

// RedactTranscriptTurn redacts all served text fields on a TranscriptTurn (H1).
func RedactTranscriptTurn(t *TranscriptTurn) {
	if t == nil {
		return
	}
	changed := false
	for _, p := range []*string{&t.ID, &t.Role, &t.Type, &t.Model, &t.Text} {
		if redactStr(p) {
			changed = true
		}
	}
	if redactSlice(&t.ToolCalls) {
		changed = true
	}
	if changed {
		t.Redacted = true
	}
}
