package core

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
)

const (
	LedgerDecayGamma      = 0.97
	CalibrationDecayGamma = 0.95
	EmergentMinEpisodes   = 5
	EmergentPromoteQHat   = 0.72
	EmergentDemoteQHat    = 0.55
	MaxCoordinationNotes  = 100
)

type TagPosterior struct {
	Tag      string  `json:"tag"`
	Alpha    float64 `json:"alpha"`
	Beta     float64 `json:"beta"`
	QHat     float64 `json:"q_hat"`
	Episodes int     `json:"episodes"`
}

type GlobalPriorFile struct {
	Models map[string]map[string]struct {
		Alpha float64 `json:"alpha"`
		Beta  float64 `json:"beta"`
	} `json:"models"`
}

type CoordinationNote struct {
	TS     string   `json:"ts"`
	Tags   []string `json:"tags"`
	Lesson string   `json:"lesson"`
}

// ComputeOutcomeScore implements SFP/0.3 §6.3 outcome_score in [0, 1].
func ComputeOutcomeScore(finalStatus, testsResult string, handoffCount int, humanAccepted bool) float64 {
	if finalStatus == JobFailed || finalStatus == JobAborted {
		return 0.0
	}
	var testScore float64
	switch testsResult {
	case "pass":
		testScore = 0.4
	case "fail":
		testScore = 0.0
	default: // none_run
		testScore = 0.2
	}
	cleanScore := 0.3
	if handoffCount > 1 {
		cleanScore = 0.0
	}
	acceptScore := 0.0
	if humanAccepted {
		acceptScore = 0.3
	}
	return Clamp(testScore+cleanScore+acceptScore, 0.0, 1.0)
}

func (s *Store) recordEpisodeTx(ctx context.Context, conn *sql.Conn, job JobEnvelope, testsResult string, finalStatus string) error {
	if job.OwnerAgentID == "" {
		return nil
	}
	agent, err := loadAgentTx(ctx, conn, job.OwnerAgentID)
	if err != nil {
		return nil
	}
	// Look up whether agent submitted a model bid in the winning triage round.
	var hadBid int
	var claimedConf float64
	err = conn.QueryRowContext(ctx,
		`SELECT confidence FROM job_bids WHERE job_id = ? AND agent_id = ? ORDER BY triage_round DESC LIMIT 1`,
		job.JobID, job.OwnerAgentID).Scan(&claimedConf)
	if err == nil {
		hadBid = 1
	}

	var handoffCount int
	_ = conn.QueryRowContext(ctx, "SELECT handoff_count FROM jobs WHERE job_id = ?", job.JobID).Scan(&handoffCount)

	if testsResult == "" {
		testsResult = "none_run"
	}
	score := ComputeOutcomeScore(finalStatus, testsResult, handoffCount, true)
	epID := NewID("ep")
	tagsJSON := string(mustJSON(job.IntentTags))
	_, err = conn.ExecContext(ctx,
		`INSERT INTO coordination_episodes (
			episode_id, job_id, agent_id, model_name, tags_json, had_model_bid,
			claimed_confidence, tests_result, handoff_count, human_accepted,
			outcome_score, final_status, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)`,
		epID, job.JobID, job.OwnerAgentID, agent.Model.Name, tagsJSON, hadBid,
		claimedConf, testsResult, handoffCount, score, finalStatus, FormatTime(s.Now()))
	if err != nil {
		return err
	}
	return s.refreshEmergentRoleTx(ctx, conn, agent)
}

// ComputeTagPosteriors replays stored episodes chronologically for deterministic Beta-Binomial posteriors.
func (s *Store) ComputeTagPosteriorsTx(ctx context.Context, conn *sql.Conn, agentID, modelName string) (map[string]TagPosterior, error) {
	posteriors := make(map[string]TagPosterior)

	// Optional global prior seed capped at alpha0 + beta0 <= 4.0.
	if priors := loadGlobalPriors(); priors != nil && modelName != "" {
		if mPriors, ok := priors.Models[modelName]; ok {
			for tag, ab := range mPriors {
				a, b := ab.Alpha, ab.Beta
				if a <= 0 {
					a = 2.0
				}
				if b <= 0 {
					b = 2.0
				}
				if sum := a + b; sum > 4.0 {
					scale := 4.0 / sum
					a *= scale
					b *= scale
				}
				posteriors[tag] = TagPosterior{Tag: tag, Alpha: a, Beta: b, QHat: a / (a + b)}
			}
		}
	}

	rows, err := conn.QueryContext(ctx,
		`SELECT tags_json, outcome_score, override_score
		 FROM coordination_episodes
		 WHERE agent_id = ?
		 ORDER BY created_at ASC, rowid ASC`, agentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var tagsJSON string
		var outcome float64
		var override sql.NullFloat64
		if err := rows.Scan(&tagsJSON, &outcome, &override); err != nil {
			return nil, err
		}
		y := outcome
		if override.Valid {
			y = override.Float64
		}
		y = Clamp(y, 0.0, 1.0)
		var tags []string
		_ = json.Unmarshal([]byte(tagsJSON), &tags)
		for _, tag := range tags {
			tag = strings.ToLower(strings.TrimSpace(tag))
			if tag == "" {
				continue
			}
			p, ok := posteriors[tag]
			if !ok {
				p = TagPosterior{Tag: tag, Alpha: 2.0, Beta: 2.0}
			}
			p.Alpha = LedgerDecayGamma*p.Alpha + y
			p.Beta = LedgerDecayGamma*p.Beta + (1.0 - y)
			p.Episodes++
			p.QHat = p.Alpha / (p.Alpha + p.Beta)
			posteriors[tag] = p
		}
	}
	return posteriors, rows.Err()
}

// ComputeConfidenceCalibrationTx computes κ_a^eff strictly over episodes with model bids (§6.3 #2).
func (s *Store) ComputeConfidenceCalibrationTx(ctx context.Context, conn *sql.Conn, agentID string) (float64, error) {
	rows, err := conn.QueryContext(ctx,
		`SELECT claimed_confidence, outcome_score, override_score
		 FROM coordination_episodes
		 WHERE agent_id = ? AND had_model_bid = 1
		 ORDER BY created_at ASC, rowid ASC`, agentID)
	if err != nil {
		return 1.0, err
	}
	defer rows.Close()

	var n int
	var wSum, yWeighted, cWeighted float64
	for rows.Next() {
		var conf, outcome float64
		var override sql.NullFloat64
		if err := rows.Scan(&conf, &outcome, &override); err != nil {
			return 1.0, err
		}
		y := outcome
		if override.Valid {
			y = override.Float64
		}
		wSum = CalibrationDecayGamma*wSum + 1.0
		yWeighted = CalibrationDecayGamma*yWeighted + Clamp(y, 0.0, 1.0)
		cWeighted = CalibrationDecayGamma*cWeighted + Clamp(conf, 0.0, 1.0)
		n++
	}
	if n == 0 || wSum == 0 {
		return 1.0, nil
	}
	yBar := yWeighted / wSum
	cBar := cWeighted / wSum
	kappa := Clamp((yBar+0.05)/(cBar+0.05), 0.50, 1.15)
	kappaEff := (float64(n)*kappa + 5.0) / (float64(n) + 5.0)
	return kappaEff, nil
}

// refreshEmergentRoleTx promotes/demotes emergent tags in swarm.db (never overwrites human_defined files).
func (s *Store) refreshEmergentRoleTx(ctx context.Context, conn *sql.Conn, agent *AgentProfile) error {
	if agent.Role.Source == RoleHumanDefined {
		return nil
	}
	posteriors, err := s.ComputeTagPosteriorsTx(ctx, conn, agent.AgentID, agent.Model.Name)
	if err != nil {
		return err
	}
	existing := make(map[string]bool)
	for _, t := range agent.Role.Tags {
		existing[t] = true
	}
	changed := false
	for tag, p := range posteriors {
		if p.Episodes >= EmergentMinEpisodes && p.QHat >= EmergentPromoteQHat && !existing[tag] {
			existing[tag] = true
			changed = true
		} else if existing[tag] && p.QHat < EmergentDemoteQHat {
			delete(existing, tag)
			changed = true
		}
	}
	if !changed {
		return nil
	}
	var newTags []string
	for t := range existing {
		newTags = append(newTags, t)
	}
	role := agent.Role
	role.Tags = normalizeStringSlice(newTags)
	if len(role.Tags) > 0 {
		role.Source = RoleEmergent
	} else {
		role.Source = RoleUndefined
	}
	b, _ := json.Marshal(role)
	_, err = conn.ExecContext(ctx, "UPDATE agents SET role_json = ? WHERE agent_id = ?", string(b), agent.AgentID)
	return err
}

// SampleBeta samples from Beta(alpha, beta) via Marsaglia & Tsang's Gamma generator.
func (s *Store) SampleBeta(alpha, beta float64) float64 {
	s.rngMu.Lock()
	defer s.rngMu.Unlock()
	x := sampleGamma(s.rng, alpha)
	y := sampleGamma(s.rng, beta)
	if x+y == 0 {
		return alpha / (alpha + beta)
	}
	return x / (x + y)
}

func sampleGamma(rng interface {
	NormFloat64() float64
	Float64() float64
}, shape float64) float64 {
	if shape <= 0 {
		return 0
	}
	if shape < 1.0 {
		u := rng.Float64()
		if u == 0 {
			u = 1e-12
		}
		return sampleGamma(rng, shape+1.0) * math.Pow(u, 1.0/shape)
	}
	d := shape - 1.0/3.0
	c := 1.0 / math.Sqrt(9.0*d)
	for {
		var x, v float64
		for {
			x = rng.NormFloat64()
			v = 1.0 + c*x
			if v > 0 {
				break
			}
		}
		v = v * v * v
		u := rng.Float64()
		if u < 1.0-0.0331*(x*x)*(x*x) {
			return d * v
		}
		if math.Log(u) < 0.5*x*x+d*(1.0-v+math.Log(v)) {
			return d * v
		}
	}
}

func loadGlobalPriors() *GlobalPriorFile {
	p := filepath.Join(GlobalHome(), "ledger_priors.json")
	data, err := os.ReadFile(p)
	if err != nil {
		return nil
	}
	var gp GlobalPriorFile
	if json.Unmarshal(data, &gp) != nil {
		return nil
	}
	return &gp
}

// AppendCoordinationNote appends a 1-line JSON lesson to SWARM_HOME/coordination_notes.jsonl (FIFO cap 100).
func (s *Store) AppendCoordinationNote(tags []string, lesson string) error {
	lesson = strings.TrimSpace(lesson)
	if lesson == "" {
		return nil
	}
	p := filepath.Join(s.SwarmHome, "coordination_notes.jsonl")
	var lines []string
	if f, err := os.Open(p); err == nil {
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			if t := strings.TrimSpace(sc.Text()); t != "" {
				lines = append(lines, t)
			}
		}
		f.Close()
	}
	note := CoordinationNote{TS: FormatTime(s.Now()), Tags: normalizeStringSlice(tags), Lesson: lesson}
	b, _ := json.Marshal(note)
	lines = append(lines, string(b))
	if len(lines) > MaxCoordinationNotes {
		lines = lines[len(lines)-MaxCoordinationNotes:]
	}
	return os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0o600)
}

// RelevantCoordinationNotes returns up to `limit` (default 8) tag-matched notes.
func (s *Store) RelevantCoordinationNotes(tags []string, limit int) []CoordinationNote {
	if limit <= 0 {
		limit = 8
	}
	p := filepath.Join(s.SwarmHome, "coordination_notes.jsonl")
	f, err := os.Open(p)
	if err != nil {
		return nil
	}
	defer f.Close()

	want := make(map[string]bool)
	for _, t := range normalizeStringSlice(tags) {
		want[t] = true
	}
	var matched, fallback []CoordinationNote
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var n CoordinationNote
		if json.Unmarshal(sc.Bytes(), &n) != nil {
			continue
		}
		hit := len(want) == 0
		for _, nt := range n.Tags {
			if want[nt] {
				hit = true
				break
			}
		}
		if hit {
			matched = append(matched, n)
		} else {
			fallback = append(fallback, n)
		}
	}
	if len(matched) == 0 {
		matched = fallback
	}
	if len(matched) > limit {
		matched = matched[len(matched)-limit:]
	}
	return matched
}
