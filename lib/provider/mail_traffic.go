package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/mailcow/prometheus-exporter/lib/mailcowApi"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	mailTrafficStateVersion = 1
	mailTrafficLogEndpoint  = "api/v1/get/logs/postfix"
	mailDirectionIncoming   = "incoming"
	mailDirectionOutgoing   = "outgoing"
)

var mailTrafficQueueIDPattern = regexp.MustCompile(`^([A-Z0-9]+):`)

type mailLogEntry struct {
	Time     string `json:"time"`
	Program  string `json:"program"`
	Priority string `json:"priority"`
	Message  string `json:"message"`
}

// mailLogEntries accepts the empty object returned by some mailcow log
// endpoints when there are no entries. Null is treated as unavailable data.
type mailLogEntries []mailLogEntry

func (entries *mailLogEntries) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("{}")) {
		*entries = mailLogEntries{}
		return nil
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return errors.New("mailcow returned null Postfix logs")
	}

	type plainMailLogEntries mailLogEntries
	return json.Unmarshal(data, (*plainMailLogEntries)(entries))
}

type mailTrafficState struct {
	Incoming uint64
	Outgoing uint64
	Seen     map[string]struct{}
}

type mailTrafficStateDisk struct {
	Version      int      `json:"version"`
	Incoming     uint64   `json:"incoming"`
	Outgoing     uint64   `json:"outgoing"`
	SeenQueueIDs []string `json:"seen_queue_ids"`
}

func newMailTrafficState() *mailTrafficState {
	return &mailTrafficState{Seen: make(map[string]struct{})}
}

func (state *mailTrafficState) clone() *mailTrafficState {
	clone := newMailTrafficState()
	clone.Incoming = state.Incoming
	clone.Outgoing = state.Outgoing
	for key := range state.Seen {
		clone.Seen[key] = struct{}{}
	}
	return clone
}

func (state *mailTrafficState) disk() *mailTrafficStateDisk {
	keys := make([]string, 0, len(state.Seen))
	for key := range state.Seen {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	return &mailTrafficStateDisk{
		Version:      mailTrafficStateVersion,
		Incoming:     state.Incoming,
		Outgoing:     state.Outgoing,
		SeenQueueIDs: keys,
	}
}

func loadMailTrafficState(path string) (*mailTrafficState, bool, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return newMailTrafficState(), true, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("could not read mail traffic state: %w", err)
	}

	var disk mailTrafficStateDisk
	if err := json.Unmarshal(data, &disk); err != nil {
		return nil, false, fmt.Errorf("could not parse mail traffic state: %w", err)
	}
	if disk.Version != mailTrafficStateVersion {
		return nil, false, fmt.Errorf("unsupported mail traffic state version %d", disk.Version)
	}

	state := newMailTrafficState()
	state.Incoming = disk.Incoming
	state.Outgoing = disk.Outgoing
	for _, key := range disk.SeenQueueIDs {
		state.Seen[key] = struct{}{}
	}
	return state, false, nil
}

func saveMailTrafficState(path string, state *mailTrafficState) error {
	if path == "" {
		return errors.New("mail traffic state file is required")
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("could not create mail traffic state directory: %w", err)
	}
	data, err := json.MarshalIndent(state.disk(), "", "  ")
	if err != nil {
		return fmt.Errorf("could not encode mail traffic state: %w", err)
	}
	data = append(data, '\n')

	tmp, err := os.CreateTemp(dir, ".mail-traffic-state-*")
	if err != nil {
		return fmt.Errorf("could not create temporary mail traffic state: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("could not set mail traffic state permissions: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("could not write mail traffic state: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("could not sync mail traffic state: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("could not close mail traffic state: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("could not replace mail traffic state: %w", err)
	}
	return nil
}

type mailTrafficEvent struct {
	key       string
	direction string
}

// MailTraffic collects cumulative SMTP message counts from Postfix logs.
// Its state is persisted so overlapping scrapes and exporter restarts do not
// count the same normal message twice.
type MailTraffic struct {
	mu        sync.Mutex
	stateFile string
	state     *mailTrafficState
	loaded    bool
}

func NewMailTraffic(stateFile string) *MailTraffic {
	return &MailTraffic{stateFile: stateFile}
}

func (mailTraffic *MailTraffic) Name() string {
	return "MailTraffic"
}

func (mailTraffic *MailTraffic) Provide(ctx context.Context, api mailcowApi.MailcowApiClient) ([]prometheus.Collector, error) {
	// Keep the lock across collection so concurrent scrapes cannot apply the
	// same events or overwrite each other's state updates.
	mailTraffic.mu.Lock()
	defer mailTraffic.mu.Unlock()

	if mailTraffic.stateFile == "" {
		return nil, errors.New("MailTraffic requires a persistent state file")
	}
	if !mailTraffic.loaded {
		state, needsSave, err := loadMailTrafficState(mailTraffic.stateFile)
		if err != nil {
			return nil, err
		}
		mailTraffic.state = state
		if needsSave {
			if err := saveMailTrafficState(mailTraffic.stateFile, state); err != nil {
				return nil, err
			}
		}
		mailTraffic.loaded = true
	}

	var entries mailLogEntries
	if err := api.Get(ctx, mailTrafficLogEndpoint, &entries); err != nil {
		return nil, err
	}
	events, err := parseMailTrafficEvents(entries)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	next := mailTraffic.state.clone()
	if next.apply(events) > 0 {
		if err := saveMailTrafficState(mailTraffic.stateFile, next); err != nil {
			return nil, err
		}
		mailTraffic.state = next
	}

	return []prometheus.Collector{newMailTrafficCollector(api.Host, mailTraffic.state)}, nil
}

func (state *mailTrafficState) apply(events []mailTrafficEvent) int {
	changed := 0
	for _, event := range events {
		if event.direction != mailDirectionIncoming && event.direction != mailDirectionOutgoing {
			continue
		}
		if _, exists := state.Seen[event.key]; exists {
			continue
		}
		state.Seen[event.key] = struct{}{}
		switch event.direction {
		case mailDirectionIncoming:
			state.Incoming++
		case mailDirectionOutgoing:
			state.Outgoing++
		}
		changed++
	}
	return changed
}

func newMailTrafficCollector(host string, state *mailTrafficState) prometheus.Collector {
	counters := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name:        "mailcow_smtp_messages_total",
		Help:        "Total number of SMTP messages accepted by mailcow, by direction.",
		ConstLabels: map[string]string{"host": host},
	}, []string{"direction"})
	counters.WithLabelValues(mailDirectionIncoming).Add(float64(state.Incoming))
	counters.WithLabelValues(mailDirectionOutgoing).Add(float64(state.Outgoing))
	return counters
}

func parseMailTrafficEvents(entries []mailLogEntry) ([]mailTrafficEvent, error) {
	events := make([]mailTrafficEvent, 0)
	for _, entry := range entries {
		if !isMailTrafficSubmissionProgram(entry.Program) || !strings.Contains(entry.Message, "client=") {
			continue
		}
		queueID := mailTrafficQueueID(entry.Message)
		if queueID == "" {
			continue
		}
		direction := classifyMailTrafficSubmission(entry)
		if direction == "" {
			continue
		}
		timestamp, err := strconv.ParseInt(entry.Time, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid Postfix log timestamp %q: %w", entry.Time, err)
		}
		events = append(events, mailTrafficEvent{
			key:       queueID + "|" + strconv.FormatInt(timestamp, 10),
			direction: direction,
		})
	}

	sort.Slice(events, func(i, j int) bool {
		if events[i].key == events[j].key {
			return events[i].direction < events[j].direction
		}
		return events[i].key < events[j].key
	})
	return events, nil
}

func mailTrafficQueueID(message string) string {
	matches := mailTrafficQueueIDPattern.FindStringSubmatch(message)
	if len(matches) != 2 || matches[1] == "NOQUEUE" {
		return ""
	}
	return matches[1]
}

func isMailTrafficSubmissionProgram(program string) bool {
	return program == "postfix/smtpd" || strings.HasSuffix(program, "/smtpd")
}

func classifyMailTrafficSubmission(entry mailLogEntry) string {
	// Authenticated submission is the strongest outgoing signal.
	if strings.Contains(entry.Message, "sasl_method=") || strings.Contains(entry.Message, "sasl_username=") {
		return mailDirectionOutgoing
	}
	if entry.Program == "postfix/smtpd" {
		return mailDirectionIncoming
	}
	if strings.Contains(entry.Program, "/smtps/") {
		return mailDirectionOutgoing
	}
	return ""
}
