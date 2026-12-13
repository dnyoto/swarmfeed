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

// RedactSnapshot clones/sanitizes all served text fields in a core.UISnapshot unconditionally (§5.6).
func RedactSnapshot(snap *core.UISnapshot) {
	if snap == nil {
		return
	}
	for i := range snap.Agents {
		a := &snap.Agents[i]
		r1, c1 := RedactText(a.Role.Title)
		r2, c2 := RedactText(a.Role.Description)
		r3, c3 := RedactText(a.Fingerprint.CurrentTask)
		r4, c4 := RedactText(a.Fingerprint.BlockedOn)
		a.Role.Title = r1
		a.Role.Description = r2
		a.Fingerprint.CurrentTask = r3
		a.Fingerprint.BlockedOn = r4
		if c1 || c2 || c3 || c4 {
			a.Redacted = true
		}
	}
	for i := range snap.Jobs {
		redactJob(&snap.Jobs[i])
	}
	for i := range snap.Bids {
		b := &snap.Bids[i]
		r, c := RedactText(b.Rationale)
		b.Rationale = r
		if c {
			b.Redacted = true
		}
	}
	for i := range snap.RecentEvents {
		e := &snap.RecentEvents[i]
		r, c := RedactText(e.PayloadJSON)
		e.PayloadJSON = r
		if c {
			e.Redacted = true
		}
	}
	for i := range snap.Questions {
		redactQuestion(&snap.Questions[i])
	}
	for i := range snap.Posts {
		redactPost(&snap.Posts[i])
	}
}

func redactJob(j *core.UIJob) {
	if j == nil {
		return
	}
	r1, c1 := RedactText(j.Prompt)
	r2, c2 := RedactText(j.ResultSummary)
	j.Prompt = r1
	j.ResultSummary = r2
	if c1 || c2 {
		j.Redacted = true
	}
}

func redactQuestion(q *core.UIJobQuestion) {
	if q == nil {
		return
	}
	r1, c1 := RedactText(q.Prompt)
	r2, c2 := RedactText(q.Answer)
	opts, c3 := redactStringSlice(q.Options)
	q.Prompt = r1
	q.Answer = r2
	q.Options = opts
	if c1 || c2 || c3 {
		q.Redacted = true
	}
}

func redactPost(p *core.UIBoardPost) {
	if p == nil {
		return
	}
	r1, c1 := RedactText(p.Summary)
	r2, c2 := RedactText(p.Body)
	p.Summary = r1
	p.Body = r2
	if c1 || c2 {
		p.Redacted = true
	}
}

func RedactJobDetail(d *core.UIJobDetail) {
	if d == nil {
		return
	}
	redactJob(&d.Job)
	for i := range d.Bids {
		r, c := RedactText(d.Bids[i].Rationale)
		d.Bids[i].Rationale = r
		if c {
			d.Bids[i].Redacted = true
		}
	}
	for i := range d.Events {
		r, c := RedactText(d.Events[i].PayloadJSON)
		d.Events[i].PayloadJSON = r
		if c {
			d.Events[i].Redacted = true
		}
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
		r, c := RedactText(d.Episodes[i].Note)
		d.Episodes[i].Note = r
		if c {
			d.Episodes[i].Redacted = true
		}
	}
}

func RedactInboxPage(p *core.UIAgentInboxPage) {
	if p == nil {
		return
	}
	for i := range p.Items {
		it := &p.Items[i]
		r1, c1 := RedactText(it.Summary)
		r2, c2 := RedactText(it.Body)
		r3, c3 := RedactText(it.Reason)
		opts, c4 := redactStringSlice(it.Options)
		it.Summary = r1
		it.Body = r2
		it.Reason = r3
		it.Options = opts
		if c1 || c2 || c3 || c4 {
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
