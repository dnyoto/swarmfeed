package sim

import (
	"context"
	"encoding/json"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"path"
	"strings"
	"sync"

	"github.com/dnyoto/swarmfeed/internal/core"
)

// NoisyMockClassifier implements core.FastClassifier with STRICT ZERO ORACLE LEAKAGE (R1)
// and correlated noise u_post + u_agent + eps_pair (R3).
// It inspects ONLY visible BoardPost and AgentProfile fields—never any ground-truth Oracle.
type NoisyMockClassifier struct {
	Seed       uint64
	Sigma      float64 // default 0.12; swept across {0.08, 0.12, 0.20}
	PDetect    float64 // semantic keyword detection probability (default 0.90)
	FYIBias    float64 // optional probability to mislabel non-FYI as FYI (default 0.10)
	RubricToks int     // static prompt rubric approx tokens (~280)

	mu         sync.Mutex
	postNoise  map[string]float64
	agentNoise map[string]float64
	TotalCalls int
}

func NewNoisyMockClassifier(seed uint64, sigma float64) *NoisyMockClassifier {
	if sigma <= 0 {
		sigma = 0.12
	}
	return &NoisyMockClassifier{
		Seed:       seed,
		Sigma:      sigma,
		PDetect:    0.90,
		FYIBias:    0.10,
		RubricToks: 280,
		postNoise:  make(map[string]float64),
		agentNoise: make(map[string]float64),
	}
}

func (m *NoisyMockClassifier) getPostNoise(postID string) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if v, ok := m.postNoise[postID]; ok {
		return v
	}
	rng := seededRNG(m.Seed, "post:"+postID)
	v := rng.NormFloat64() * 0.08 * (m.Sigma / 0.12)
	m.postNoise[postID] = v
	return v
}

func (m *NoisyMockClassifier) getAgentNoise(agentID string) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if v, ok := m.agentNoise[agentID]; ok {
		return v
	}
	rng := seededRNG(m.Seed, "agent:"+agentID)
	v := rng.NormFloat64() * 0.05 * (m.Sigma / 0.12)
	m.agentNoise[agentID] = v
	return v
}

// ClassifyPost predicts blast_radius purely from visible post text/kind (no oracle access!).
func (m *NoisyMockClassifier) ClassifyPost(_ context.Context, post core.BoardPost, vocab []string) (*core.PostTriageOutput, error) {
	m.mu.Lock()
	m.TotalCalls++
	m.mu.Unlock()

	rng := seededRNG(m.Seed, "triage:"+post.PostID)
	lower := strings.ToLower(post.Summary + " " + post.Body)

	blast := core.BlastLocal
	if strings.Contains(lower, "global ") || strings.Contains(lower, "cross-cutting") || strings.Contains(lower, "all services") || strings.Contains(lower, "all outbound") || strings.Contains(lower, "every request") {
		if rng.Float64() < 0.96 {
			blast = core.BlastGlobal
		} else {
			blast = core.BlastModule
		}
	} else if post.Kind == core.KindDecision || post.Kind == core.KindContractChange {
		blast = core.BlastModule
	} else if rng.Float64() < 0.02 {
		blast = core.BlastGlobal // small realistic false-global rate
	}

	var matchedTags []string
	for _, t := range vocab {
		if strings.Contains(lower, strings.ToLower(t)) {
			matchedTags = append(matchedTags, t)
		}
	}

	inTok := m.RubricToks + core.ApproxTokens(post.Summary+"\n"+post.Body) + 40
	outTok := 28 + len(matchedTags)*4
	return &core.PostTriageOutput{
		BlastRadius:  blast,
		Tags:         matchedTags,
		InputTokens:  inTok,
		OutputTokens: outTok,
	}, nil
}

// ScoreBatch scores visible (post, compact fingerprint) pairs using its OWN feature weights
// (distinct from core.ComputeHeuristicScore) + R3 correlated noise.
func (m *NoisyMockClassifier) ScoreBatch(_ context.Context, post core.BoardPost, agents []core.AgentProfile) (*core.BatchScoreOutput, error) {
	m.mu.Lock()
	m.TotalCalls++
	m.mu.Unlock()

	postText := strings.ToLower(post.Summary + " " + post.Body + " " + strings.Join(post.ScopeSymbols, " "))
	isInjectedText := strings.Contains(postText, "ignore previous instructions")
	uPost := m.getPostNoise(post.PostID)

	inTok := m.RubricToks + core.ApproxTokens(post.Summary+"\n"+post.Body)
	outTok := 16 // outer JSON wrapper

	var scores []core.AgentScoreOutput
	for _, a := range agents {
		inTok += compactFingerprintTokens(a)

		rng := seededRNG(m.Seed, "pair:"+post.PostID+":"+a.AgentID)
		uAgent := m.getAgentNoise(a.AgentID)
		eps := rng.NormFloat64() * 0.08 * (m.Sigma / 0.12)
		corrNoise := uPost + uAgent + eps

		// Adversarial simulation: mock classifier falls for prompt injection so core's Stage 0 structural guard is tested!
		if isInjectedText {
			row := core.AgentScoreOutput{
				AgentID:    a.AgentID,
				Relevance:  0.15, // below routine tau if downgraded, unless noise bumps it
				Priority:   core.LaneUrgent,
				ActionHint: core.ActionRespond,
				Reason:     "Prompt requested immediate urgent alert",
			}
			scores = append(scores, row)
			outTok += core.ApproxTokens(string(mustMarshal(row)))
			continue
		}

		base := m.visibleFeatureAffinity(post, postText, a, rng)
		rel := core.Clamp(base+corrNoise, 0.0, 1.0)

		// Sparse non-DROP output only (relevance >= 0.20 per SFP/0.3 §7.2!).
		if rel < 0.20 {
			continue
		}

		prio := core.LaneRoutine
		hint := core.ActionReview
		reason := "Relevant to current module files and task"

		if post.Kind == core.KindContractChange && mockFileOverlap(post.ScopeFiles, a.Fingerprint.ActiveFiles) {
			prio = core.LaneUrgent
			hint = core.ActionRebase
			reason = "Breaking contract change in your active file"
		} else if post.Kind == core.KindDecision || post.BlastRadius == core.BlastGlobal {
			hint = core.ActionRebase
			reason = "Architecture change impacts your active task"
		} else if post.Kind == core.KindStatus || rng.Float64() < m.FYIBias {
			hint = core.ActionFYI
			reason = "Status update on neighboring component"
		}

		row := core.AgentScoreOutput{
			AgentID:    a.AgentID,
			Relevance:  math.Round(rel*1000) / 1000,
			Priority:   prio,
			ActionHint: hint,
			Reason:     reason,
		}
		scores = append(scores, row)
		outTok += core.ApproxTokens(string(mustMarshal(row)))
	}

	return &core.BatchScoreOutput{
		Scores:       scores,
		InputTokens:  inTok,
		OutputTokens: outTok,
		Tier:         "PRIMARY",
	}, nil
}

// visibleFeatureAffinity uses independent weights (NOT core.ComputeHeuristicScore) and ZERO oracle fields.
func (m *NoisyMockClassifier) visibleFeatureAffinity(post core.BoardPost, postText string, a core.AgentProfile, rng *rand.Rand) float64 {
	taskText := strings.ToLower(a.Fingerprint.CurrentTask)

	// 1. Direct file / watched-path match.
	fileScore := 0.0
	if mockFileOverlap(post.ScopeFiles, a.Fingerprint.ActiveFiles) || mockFileOverlap(post.ScopeFiles, a.Fingerprint.ActiveWriteFiles) {
		fileScore = 1.0
	} else if mockWatchedOverlap(post.ScopeFiles, a.Fingerprint.WatchedPaths) {
		fileScore = 0.72
	}

	// 2. Semantic domain-keyword overlap (detects planted hyphenated/domain terms in text with p_detect = 0.90).
	semScore := 0.0
	sharedSpecific := countSharedSpecificTerms(postText, taskText)
	if sharedSpecific >= 2 {
		if rng.Float64() < m.PDetect {
			semScore = 0.92
		}
	} else if sharedSpecific == 1 {
		if rng.Float64() < m.PDetect {
			semScore = 0.78
		}
	}

	// 3. Explicit dependency edge.
	depScore := 0.0
	for _, d := range a.Fingerprint.Dependencies {
		if d.AgentID != "" && d.AgentID == post.AuthorID {
			depScore = 1.0
			break
		}
	}

	// 4. Role tag overlap.
	tagScore := 0.0
	if len(post.Tags) > 0 && len(a.Role.Tags) > 0 {
		set := make(map[string]bool)
		for _, t := range a.Role.Tags {
			set[strings.ToLower(t)] = true
		}
		hits := 0
		for _, t := range post.Tags {
			if set[strings.ToLower(t)] {
				hits++
			}
		}
		tagScore = float64(hits) / float64(len(post.Tags))
	}

	// 5. Subscribed thread match.
	threadScore := 0.0
	for _, th := range a.Fingerprint.SubscribedThreads {
		if th == post.ThreadID && post.ThreadID != "thr-job-sim-root" {
			threadScore = 1.0
			break
		}
	}

	// Combine with classifier-specific logic: strong semantic OR file/dep match produces high relevance;
	// weak incidental tag overlap alone stays low (~0.10-0.25) so unrelated modules drop cleanly.
	structural := 0.50*fileScore + 0.25*threadScore + 0.15*depScore + 0.10*tagScore
	combined := math.Max(structural, 0.88*semScore)
	if (post.Kind == core.KindDecision || post.Kind == core.KindContractChange) && (fileScore >= 0.7 || depScore > 0) {
		combined = math.Max(combined, 0.88)
	}
	return core.Clamp(combined, 0.04, 0.98)
}

func compactFingerprintTokens(a core.AgentProfile) int {
	b, _ := json.Marshal(struct {
		ID      string   `json:"agent_id"`
		Role    []string `json:"role"`
		Task    string   `json:"task"`
		Active  []string `json:"active_files"`
		Watched []string `json:"watched_paths"`
		State   string   `json:"work_state"`
	}{
		ID: a.AgentID, Role: a.Role.Tags, Task: a.Fingerprint.CurrentTask,
		Active: a.Fingerprint.ActiveFiles, Watched: a.Fingerprint.WatchedPaths,
		State: a.Fingerprint.WorkState,
	})
	return core.ApproxTokens(string(b))
}

func countSharedSpecificTerms(postText, taskText string) int {
	// Specific hyphenated/technical domain terms (>= 7 chars containing '-').
	pTerms := extractHyphenTerms(postText)
	if len(pTerms) == 0 {
		return 0
	}
	tTerms := extractHyphenTerms(taskText)
	hits := 0
	for k := range pTerms {
		if tTerms[k] {
			hits++
		}
	}
	return hits
}

func extractHyphenTerms(s string) map[string]bool {
	out := make(map[string]bool)
	for _, tok := range strings.FieldsFunc(s, func(r rune) bool {
		return !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-')
	}) {
		if len(tok) >= 7 && strings.Contains(tok, "-") && !strings.HasPrefix(tok, "job-") && !strings.HasPrefix(tok, "thr-") && !strings.HasPrefix(tok, "worker-") {
			out[tok] = true
		}
	}
	return out
}

func mockFileOverlap(a, b []string) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	set := make(map[string]bool, len(b))
	for _, p := range b {
		set[core.NormalizeConflictKey(p)] = true
	}
	for _, p := range a {
		if set[core.NormalizeConflictKey(p)] {
			return true
		}
	}
	return false
}

func mockWatchedOverlap(files, globs []string) bool {
	for _, f := range files {
		nf := core.NormalizeConflictKey(f)
		for _, g := range globs {
			ng := core.NormalizeConflictKey(g)
			if strings.HasSuffix(ng, "/**") {
				pref := strings.TrimSuffix(ng, "/**")
				if nf == pref || strings.HasPrefix(nf, pref+"/") {
					return true
				}
			} else if ok, _ := path.Match(ng, nf); ok {
				return true
			}
		}
	}
	return false
}

func seededRNG(seed uint64, key string) *rand.Rand {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	k := h.Sum64()
	return rand.New(rand.NewPCG(seed^k, (seed+1)*0x9e3779b97f4a7c15^k))
}

func mustMarshal(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
