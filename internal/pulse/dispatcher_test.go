package pulse

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snowvil/scouter-go/internal/protocol"
)

type memSink struct {
	mu      sync.Mutex
	records []Record
	err     error
	block   chan struct{} // when non-nil, Enqueue waits until it is closed
	entered atomic.Int64  // Enqueue calls started
}

func (s *memSink) Enqueue(ctx context.Context, rec Record) error {
	s.entered.Add(1)
	if s.block != nil {
		select {
		case <-s.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.records = append(s.records, rec)
	return nil
}
func (s *memSink) all() []Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Record(nil), s.records...)
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// testAppFilters names the applications that the dispatcher tests exclude,
// rebase and treat as non-Spring. The Go defaults are empty, so testOptions
// sets them unless a test overrides the key.
var testAppFilters = map[string]string{
	KeyExcludeApplications:        "excluded-app",
	KeyRebaseTransactionApps:      "gateway-app|/|3",
	KeyNonSpringBasedApplications: "gateway-app,plain-app-a,plain-app-b,plain-app-c",
}

func testOptions(t *testing.T, values map[string]string) (Options, *memDict, *memSink, *fakeClock) {
	t.Helper()
	merged := make(map[string]string, len(testAppFilters)+len(values))
	for k, v := range testAppFilters {
		merged[k] = v
	}
	for k, v := range values {
		merged[k] = v
	}
	cfg, err := ParseJavaConfig(merged)
	if err != nil {
		t.Fatal(err)
	}
	d := newDict()
	d.put("", TextObject, 100, "/host/app@1")
	d.put("", TextObject, 101, "/host/excluded-app@1")
	d.put("", TextObject, 102, "/host/gateway-app@1")
	d.put("", TextObject, 103, "short")
	d.put("", TextService, 200, "/api/v1/users")
	d.put("", TextService, 201, "/static/font.woff")
	d.put("", TextService, 202, "UserService.find<T>")
	d.put("", TextService, 203, "/a/b/c/d$$x")
	d.put("", TextHashMessage, 300, "thread-1")
	sink := &memSink{}
	clock := &fakeClock{now: time.Date(2026, 10, 14, 10, 0, 0, 0, time.UTC)}
	return Options{Config: cfg, Sink: sink, Lookup: d.lookup, Location: time.UTC, Clock: clock.Now}, d, sink, clock
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(time.Millisecond)
	}
}

func xlogPack(objHash, service int32, txid int64, status int32) *protocol.XLogPack {
	return &protocol.XLogPack{EndTime: time.Date(2026, 10, 14, 9, 0, 0, 0, time.UTC).UnixMilli(), ObjHash: objHash, Service: service, TxID: txid, ThreadNameHash: 300, Status: status, IPAddress: []byte{127, 0, 0, 1}, TailVersion: 12}
}

func profilePack(objHash, service int32, txid int64) *protocol.ProfilePack {
	steps, _ := protocol.EncodeSteps([]protocol.Step{&protocol.MessageStep{Message: "m"}}, StepLimits)
	return &protocol.ProfilePack{Time: time.Date(2026, 10, 14, 9, 0, 0, 0, time.UTC).UnixMilli(), ObjHash: objHash, Service: service, TxID: txid, Profile: steps}
}

func TestDispatcherRecordsAndFilters(t *testing.T) {
	opts, _, sink, _ := testOptions(t, map[string]string{KeyDropHTTPStatusRules: "*|404", KeyKafkaTopicPartitionCount: "7"})
	d, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close(context.Background())
	offers := []struct {
		xlog    *protocol.XLogPack
		profile *protocol.ProfilePack
	}{
		{xlog: xlogPack(100, 202, -1, 200)},  // sent: transaction contains "<" and ">"
		{xlog: xlogPack(101, 200, 2, 200)},   // excluded application
		{xlog: xlogPack(103, 200, 3, 200)},   // extraction failure (split length 1)
		{xlog: xlogPack(999, 200, 4, 200)},   // dictionary miss -> extraction failure
		{xlog: xlogPack(100, 201, 5, 200)},   // extension
		{xlog: xlogPack(100, 999, 6, 200)},   // null transaction -> extension stage
		{xlog: xlogPack(100, 200, 7, 200)},   // Spring URI without "<>" -> filtered
		{xlog: xlogPack(100, 202, 8, 200)},   // sent
		{xlog: xlogPack(100, 202, 9, 404)},   // http status -> remembered
		{profile: profilePack(100, 202, 9)},  // skipped by filtered txid
		{profile: profilePack(100, 202, 10)}, // sent
		{xlog: xlogPack(102, 203, 11, 200)},  // gateway-app: non-Spring, rebase to /a/b
		{xlog: xlogPack(102, 200, 0, 404)},   // txid 0 is dropped but not remembered
		{profile: profilePack(102, 200, 0)},  // gateway-app non-Spring -> sent
		{profile: &protocol.ProfilePack{Time: 1, ObjHash: 100, Service: 202, TxID: 12, Profile: []byte{200}}}, // step decode error
	}
	// XLogs first, then profiles, so the status-filtered txid is remembered
	// before its profile arrives (the Java pools race here).
	for _, o := range offers {
		if o.xlog != nil && !d.OfferXLog(o.xlog) {
			t.Fatal("offer rejected")
		}
	}
	waitFor(t, func() bool { s := d.Stats(); return s.XLog.Sent+s.XLog.Filtered+s.XLog.Errors == 11 })
	for _, o := range offers {
		if o.profile != nil && !d.OfferProfile(o.profile) {
			t.Fatal("offer rejected")
		}
	}
	waitFor(t, func() bool {
		s := d.Stats()
		return s.XLog.Enqueued == 11 && s.Profile.Enqueued == 4 && s.XLog.Sent+s.XLog.Filtered+s.XLog.Errors == 11 && s.Profile.Sent+s.Profile.Filtered+s.Profile.Errors == 4
	})
	s := d.Stats()
	if s.XLog.Sent != 3 || s.XLog.Filtered != 8 || s.XLog.Errors != 0 || s.XLog.Failed != 0 || s.XLog.Dropped != 0 {
		t.Fatalf("xlog stats %+v", s.XLog)
	}
	wantStages := [filterStageCount]uint64{FilterExtractFail: 2, FilterApplication: 1, FilterHTTPStatus: 2, FilterTransactionExtension: 2, FilterSpringURI: 1}
	if s.XLog.FilteredByStage != wantStages {
		t.Fatalf("xlog stages %v want %v", s.XLog.FilteredByStage, wantStages)
	}
	if s.Profile.Sent != 2 || s.Profile.Filtered != 1 || s.Profile.FilteredByStage[FilterFilteredTrace] != 1 || s.Profile.Errors != 1 || s.FilteredTraces != 1 {
		t.Fatalf("profile stats %+v traces=%d", s.Profile, s.FilteredTraces)
	}
	byKey := map[string]Record{}
	for _, r := range sink.all() {
		byKey[r.Topic+"/"+hex.EncodeToString(r.Key)] = r
	}
	if len(byKey) != 5 {
		t.Fatal(len(byKey))
	}
	r, ok := byKey["dev-pulse-scouter-xlog-meta/ffffffffffffffff"]
	if !ok {
		t.Fatalf("missing txid -1 record: %v", byKey)
	}
	if r.Partition != Partition("app", 7) || len(r.Headers) != 3 || r.Headers[0].Key != "apm_type" || string(r.Headers[0].Value) != "SCOUTER" ||
		r.Headers[1].Key != "xlog_serializer_version" || string(r.Headers[1].Value) != "V1" || r.Headers[2].Key != "xlog_application" || string(r.Headers[2].Value) != "app" {
		t.Fatalf("record %+v", r)
	}
	if !containsBytes(r.Value, `"transactionDictContent":"UserService.find<T>"`) {
		t.Fatal(string(r.Value))
	}
	r = byKey["dev-pulse-scouter-xlog-meta/000000000000000b"]
	if !containsBytes(r.Value, `"transactionDictId":`+fmt.Sprint(TransactionHash("/a/b"))+`,`) || !containsBytes(r.Value, `"transactionDictContent":"/a/b"`) || string(r.Headers[2].Value) != "gateway-app" {
		t.Fatal(string(r.Value))
	}
	r = byKey["dev-pulse-scouter-xlog-profile/000000000000000a"]
	if r.Partition != Partition("app", 7) || !containsBytes(r.Value, `"traceId":10,`) || !containsBytes(r.Value, `"mainValue":"m"`) {
		t.Fatalf("profile record %+v", r)
	}
	if _, ok := byKey["dev-pulse-scouter-xlog-profile/0000000000000000"]; !ok {
		t.Fatal("txid 0 profile must not be filtered by the status map")
	}
}

// Rules find an application whatever its case and surrounding blanks, texts are looked for in a
// transaction name as written, and the application that is sent, with the
// partition computed from it, stays as the Agent wrote it. conf leaves out the
// common key prefix; settings that a case does not name keep their defaults.
func TestDispatcherRuleCase(t *testing.T) {
	cases := []struct {
		name, conf, application, transaction string
		status                               int32
		sent                                 string // transaction sent; empty when skipped or refused
		skipped                              FilterStage
		refused                              bool
	}{
		{name: "exclude-written-upper", conf: "exclude_applications=Order-API", application: "order-api", transaction: "/a<GET>", status: 200, skipped: FilterApplication},
		{name: "exclude-received-upper", conf: "exclude_applications=order-api", application: "Order-API", transaction: "/a<GET>", status: 200, skipped: FilterApplication},
		{name: "exclude-both-upper", conf: "exclude_applications=Order-API", application: "Order-API", transaction: "/a<GET>", status: 200, skipped: FilterApplication},
		{name: "exclude-other", conf: "exclude_applications=Order-API", application: "order-api-2", transaction: "/a<GET>", status: 200, sent: "/a<GET>"},
		{name: "raw-address", conf: "non_spring_based_applications=", application: "Order-API", transaction: "/orders/17", status: 200, skipped: FilterSpringURI},
		{name: "not-spring-written-upper", conf: "non_spring_based_applications=Order-API", application: "order-api", transaction: "/orders/17", status: 200, sent: "/orders/17"},
		{name: "not-spring-received-upper", conf: "non_spring_based_applications=order-api", application: "ORDER-API", transaction: "/orders/17", status: 200, sent: "/orders/17"},
		{name: "cut-written-upper", conf: "rebase_transaction_applications=Gateway|/|3", application: "gateway", transaction: "/v1/orders/17<GET>", status: 200, sent: "/v1/orders"},
		{name: "cut-received-upper", conf: "rebase_transaction_applications=gateway|/|3", application: "GATEWAY", transaction: "/v1/orders/17<GET>", status: 200, sent: "/v1/orders"},
		{name: "cut-delimiter-as-written", conf: "rebase_transaction_applications=gateway|Id|2", application: "gateway", transaction: "aIdbIdc", status: 200, sent: "aIdb"},
		{name: "cut-delimiter-other-case", conf: "rebase_transaction_applications=gateway|Id|2", application: "gateway", transaction: "aidbidc", status: 200, sent: "aidbidc"},
		{name: "cut-twice-in-other-case", conf: "rebase_transaction_applications=Gateway|/|3,gateway|/|4", application: "gateway", transaction: "/a<GET>", status: 200, refused: true},
		{name: "after-as-written", conf: "rebase_transaction_global_filter=$$Proxy", application: "shop", transaction: "Order$$Proxy12", status: 200, sent: "Order"},
		{name: "after-other-case", conf: "rebase_transaction_global_filter=$$Proxy", application: "shop", transaction: "Order$$proxy12", status: 200, sent: "Order$$proxy12"},
		{name: "after-usual", application: "shop", transaction: "Order$$Lambda@1f", status: 200, sent: "Order"},
		{name: "status-written-upper", conf: "drop_http_status_rules=Order-API|404", application: "order-api", transaction: "/a<GET>", status: 404, skipped: FilterHTTPStatus},
		{name: "status-received-upper", conf: "drop_http_status_rules=order-api|404", application: "Order-API", transaction: "/a<GET>", status: 404, skipped: FilterHTTPStatus},
		{name: "status-class-upper", conf: "drop_http_status_rules=*|5XX", application: "shop", transaction: "/a<GET>", status: 503, skipped: FilterHTTPStatus},
		{name: "extension-written-upper", conf: "exclude_transaction_extensions=WOFF", application: "shop", transaction: "/a.woff", status: 200, skipped: FilterTransactionExtension},
		{name: "extension-received-upper", conf: "exclude_transaction_extensions=woff", application: "shop", transaction: "/a.WOFF", status: 200, skipped: FilterTransactionExtension},
		{name: "space-exclude", conf: "exclude_applications=order-api", application: "\u0020Order-API\u0020", transaction: "/a<GET>", status: 200, skipped: FilterApplication},
		{name: "space-not-spring", conf: "non_spring_based_applications=order-api", application: "\u0020order-api", transaction: "/orders/17", status: 200, sent: "/orders/17"},
		{name: "space-cut", conf: "rebase_transaction_applications=gateway|/|3", application: "gateway\u0020", transaction: "/v1/orders/17<GET>", status: 200, sent: "/v1/orders"},
		{name: "space-status", conf: "drop_http_status_rules=order-api|404", application: "\u0020order-api\u0020", transaction: "/a<GET>", status: 404, skipped: FilterHTTPStatus},
		{name: "space-tab", conf: "exclude_applications=order-api", application: "\u0009order-api", transaction: "/a<GET>", status: 200, skipped: FilterApplication},
		{name: "space-unicode", conf: "exclude_applications=order-api", application: "\u00a0order-api\u3000", transaction: "/a<GET>", status: 200, skipped: FilterApplication},
		{name: "space-next-line", conf: "exclude_applications=order-api", application: "order-api\u0085", transaction: "/a<GET>", status: 200, skipped: FilterApplication},
		{name: "space-written-unicode", conf: "exclude_applications=\u00a0order-api", application: "order-api", transaction: "/a<GET>", status: 200, skipped: FilterApplication},
		{name: "space-zero-width-is-not", conf: "exclude_applications=order-api", application: "\u200border-api", transaction: "/a<GET>", status: 200, sent: "/a<GET>"},
		{name: "space-control-is-not", conf: "exclude_applications=order-api", application: "\u001corder-api", transaction: "/a<GET>", status: 200, sent: "/a<GET>"},
		{name: "space-is-kept-when-sent", application: "\u0020Shop\u0020", transaction: "/a<GET>", status: 200, sent: "/a<GET>"},
		{name: "dotted-i-written", conf: "exclude_applications=\u0130-api", application: "i-api", transaction: "/a<GET>", status: 200, skipped: FilterApplication},
		{name: "dotted-i-received", conf: "exclude_applications=i-api", application: "\u0130-api", transaction: "/a<GET>", status: 200, skipped: FilterApplication},
		{name: "sigma-each-letter", conf: "exclude_applications=\u03a3\u039f\u03a3", application: "\u03c3\u03bf\u03c3", transaction: "/a<GET>", status: 200, skipped: FilterApplication},
		{name: "sigma-final-is-other", conf: "exclude_applications=\u03a3\u039f\u03a3", application: "\u03c3\u03bf\u03c2", transaction: "/a<GET>", status: 200, sent: "/a<GET>"},
		{name: "blank-exclude-empty", conf: "exclude_applications=", application: "\u0020\u0020", transaction: "/a<GET>", status: 200, skipped: FilterExtractFail},
		{name: "blank-exclude-not-set", application: "\u0020\u0020", transaction: "/a<GET>", status: 200, skipped: FilterExtractFail},
		{name: "blank-exclude-set", conf: "exclude_applications=order-api", application: "\u0009", transaction: "/a<GET>", status: 200, skipped: FilterExtractFail},
		{name: "blank-unicode", application: "\u00a0\u3000", transaction: "/a<GET>", status: 200, skipped: FilterExtractFail},
		{name: "empty-name", application: "", transaction: "/a<GET>", status: 200, skipped: FilterExtractFail},
		{name: "cut-without-application", conf: "rebase_transaction_applications=|/|3,|/|4", application: "shop", transaction: "/v1/orders/17<GET>", status: 200, sent: "/v1/orders/17<GET>"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			values := map[string]string{}
			if key, value, ok := strings.Cut(c.conf, "="); ok {
				values["ext_plugin_pulse_"+key] = value
			}
			cfg, err := ParseJavaConfig(values)
			if c.refused {
				if !errors.Is(err, ErrConfig) {
					t.Fatalf("configuration accepted: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			opts, dict, sink, _ := testOptions(t, nil)
			opts.Config = cfg
			dict.put("", TextObject, 110, "/host/"+c.application+"@1")
			dict.put("", TextService, 210, c.transaction)
			d, err := New(opts)
			if err != nil {
				t.Fatal(err)
			}
			d.OfferXLog(xlogPack(110, 210, 1, c.status))
			queues := []func(Stats) QueueStats{func(s Stats) QueueStats { return s.XLog }}
			if c.skipped != FilterHTTPStatus || c.sent != "" { // a profile has no status
				d.OfferProfile(profilePack(110, 210, 2))
				queues = append(queues, func(s Stats) QueueStats { return s.Profile })
			}
			if err := d.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			records := sink.all()
			if c.sent == "" {
				for _, queue := range queues {
					if q := queue(d.Stats()); q.Filtered != 1 || q.FilteredByStage[c.skipped] != 1 {
						t.Errorf("stats %+v", q)
					}
				}
				if len(records) != 0 {
					t.Errorf("%d records sent", len(records))
				}
				return
			}
			if len(records) != 2 {
				t.Fatalf("%d records sent, stats %+v", len(records), d.Stats())
			}
			for _, r := range records {
				var value struct {
					Content string `json:"transactionDictContent"`
				}
				if err := json.Unmarshal(r.Value, &value); err != nil {
					t.Fatal(err)
				}
				if value.Content != c.sent {
					t.Errorf("%s: transaction %q", r.Topic, value.Content)
				}
				if string(r.Headers[2].Value) != c.application || r.Partition != Partition(c.application, cfg.TopicPartitionCount) {
					t.Errorf("%s: application %q partition %d", r.Topic, r.Headers[2].Value, r.Partition)
				}
			}
		})
	}
}

// A request or profile whose service text is missing leaves at the
// transaction-extension stage like an excluded extension. Only the former is
// counted in ServiceTextMissing, and its Event names the reason and the hash.
func TestDispatcherCountsMissingServiceText(t *testing.T) {
	opts, _, sink, _ := testOptions(t, nil)
	var mu sync.Mutex
	details := map[string]string{}
	opts.OnEvent = func(e Event) {
		mu.Lock()
		details[fmt.Sprintf("%s/%s/%d", e.Queue, e.Kind, e.TxID)] = e.Detail
		mu.Unlock()
	}
	d, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	d.OfferXLog(xlogPack(100, -999, 1, 200)) // no service text
	d.OfferXLog(xlogPack(100, 201, 2, 200))  // excluded extension
	d.OfferXLog(xlogPack(998, 202, 3, 200))  // no object text
	d.OfferXLog(xlogPack(103, 202, 4, 200))  // malformed object name
	d.OfferProfile(profilePack(100, -999, 1))
	d.OfferProfile(profilePack(100, 201, 2))
	d.OfferProfile(profilePack(998, 202, 3))
	if err := d.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	s := d.Stats()
	for _, c := range []struct {
		name     string
		q        QueueStats
		filtered uint64
	}{{"xlog", s.XLog, 4}, {"profile", s.Profile, 3}} {
		if c.q.Filtered != c.filtered || c.q.FilteredByStage[FilterTransactionExtension] != 2 || c.q.ServiceTextMissing != 1 || c.q.TextMissing != 0 {
			t.Errorf("%s stats %+v", c.name, c.q)
		}
	}
	if n := len(sink.all()); n != 0 {
		t.Fatalf("%d records sent", n)
	}
	want := map[string]string{
		"xlog-meta/transaction-extension/1":    "service text missing hash=-999",
		"xlog-meta/transaction-extension/2":    "",
		"xlog-meta/application-extract/3":      "object text missing hash=998",
		"xlog-meta/application-extract/4":      "",
		"xlog-profile/transaction-extension/1": "service text missing hash=-999",
		"xlog-profile/transaction-extension/2": "",
		"xlog-profile/application-extract/3":   "object text missing hash=998",
	}
	if !maps.Equal(details, want) {
		t.Fatalf("events %q\nwant %q", details, want)
	}
}

// TextMissing counts the sent records, not the missing values, that carry a
// null thread/error text or an "**unlabeled**" step value. Hash 0 means the
// Agent had no text to send, so it is not a miss.
func TestDispatcherCountsSentRecordsWithMissingText(t *testing.T) {
	xlog := func(thread, errHash int32) func(*testing.T, *Dispatcher) {
		return func(t *testing.T, d *Dispatcher) {
			p := xlogPack(100, 202, 1, 200)
			p.ThreadNameHash, p.Error = thread, errHash
			d.OfferXLog(p)
		}
	}
	profile := func(steps ...protocol.Step) func(*testing.T, *Dispatcher) {
		return func(t *testing.T, d *Dispatcher) {
			p := profilePack(100, 202, 1)
			var err error
			if p.Profile, err = protocol.EncodeSteps(steps, StepLimits); err != nil {
				t.Fatal(err)
			}
			d.OfferProfile(p)
		}
	}
	for _, c := range []struct {
		name  string
		offer func(*testing.T, *Dispatcher)
		want  uint64
	}{
		{"all found", xlog(300, 400), 0},
		{"no thread and no error", xlog(0, 0), 0},
		{"thread missing", xlog(999, 0), 1},
		{"error missing", xlog(300, 999), 1},
		{"both missing count one record", xlog(999, 999), 1},
		{"blank thread text is sent as is", xlog(301, 0), 0},
		{"steps found", profile(&protocol.SQLStep{Hash: 500}, &protocol.SQLStep{Hash: 0}, &protocol.DumpStep{Stacks: []int32{0}}), 0},
		{"message that looks unlabeled", profile(&protocol.MessageStep{Message: "**unlabeled**:sql:1"}), 0},
		{"two steps missing count one record", profile(&protocol.SQLStep{Hash: 999}, &protocol.MethodStep{Hash: 999}), 1},
		{"blank text", profile(&protocol.SQLStep{Hash: 501}), 1},
		{"hashed message missing", profile(&protocol.HashedMessageStep{Hash: 999}), 1},
		{"parameterized message found", profile(&protocol.ParameterizedMessageStep{Hash: 302, ParamString: "1"}), 0},
		{"parameterized message missing", profile(&protocol.ParameterizedMessageStep{Hash: 999, ParamString: "1"}), 1},
		{"stack frame missing", profile(&protocol.DumpStep{Stacks: []int32{999, 0}}), 1},
	} {
		for _, rejected := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/rejected=%t", c.name, rejected), func(t *testing.T) {
				opts, dict, sink, _ := testOptions(t, nil)
				dict.put("", TextHashMessage, 301, " ")
				dict.put("", TextHashMessage, 302, "x=%s")
				dict.put("", TextError, 400, "error text")
				dict.put("", TextSQL, 500, "select 1")
				dict.put("", TextSQL, 501, " ")
				sent, want := uint64(1), c.want
				if rejected { // never left: only Failed
					sink.err = errors.New("buffer full")
					sent, want = 0, 0
				}
				d, err := New(opts)
				if err != nil {
					t.Fatal(err)
				}
				c.offer(t, d)
				if err := d.Close(context.Background()); err != nil {
					t.Fatal(err)
				}
				s := d.Stats()
				if s.XLog.Sent+s.Profile.Sent != sent || s.XLog.TextMissing+s.Profile.TextMissing != want || s.XLog.ServiceTextMissing+s.Profile.ServiceTextMissing != 0 {
					t.Fatalf("want sent=%d missing=%d; xlog %+v profile %+v", sent, want, s.XLog, s.Profile)
				}
			})
		}
	}
}

// A service whose text is found but blank is not a miss: it is sent as before.
func TestDispatcherSendsBlankServiceText(t *testing.T) {
	for _, text := range []string{"", " "} {
		t.Run(fmt.Sprintf("%q", text), func(t *testing.T) {
			opts, dict, sink, _ := testOptions(t, map[string]string{KeyNonSpringBasedApplications: "app"})
			dict.put("", TextService, 204, text)
			d, err := New(opts)
			if err != nil {
				t.Fatal(err)
			}
			d.OfferXLog(xlogPack(100, 204, 1, 200))
			d.OfferProfile(profilePack(100, 204, 1))
			if err := d.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			s := d.Stats()
			for _, q := range []QueueStats{s.XLog, s.Profile} {
				if q.Sent != 1 || q.Filtered != 0 || q.ServiceTextMissing != 0 || q.TextMissing != 0 {
					t.Errorf("stats %+v", q)
				}
			}
			for _, r := range sink.all() {
				if !containsBytes(r.Value, fmt.Sprintf(`"transactionDictContent":%q`, text)) {
					t.Errorf("record %s", r.Value)
				}
			}
		})
	}
}

// Stats taken while workers run never show a partial count above the count
// it is part of.
func TestDispatcherStatsPartsNeverExceedTotals(t *testing.T) {
	const pairs = 20000
	opts, _, _, _ := testOptions(t, map[string]string{KeyKafkaDispatchWorkerCount: "8", KeyKafkaDispatchQueueCapacity: fmt.Sprint(2 * pairs)})
	d, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	sentMissing, filtered := xlogPack(100, 202, 1, 200), xlogPack(100, 999, 2, 200)
	sentMissing.ThreadNameHash = 999
	closed := make(chan error, 1)
	go func() {
		for range pairs {
			d.OfferXLog(sentMissing)
			d.OfferXLog(filtered)
		}
		closed <- d.Close(context.Background())
	}()
	var snapshots, textAhead, serviceAhead int
	for running := true; running; snapshots++ {
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
			running = false
		default:
		}
		s := d.Stats().XLog
		if s.TextMissing > s.Sent {
			textAhead++
		}
		if s.ServiceTextMissing > s.FilteredByStage[FilterTransactionExtension] {
			serviceAhead++
		}
	}
	if textAhead+serviceAhead != 0 {
		t.Errorf("of %d snapshots, TextMissing > Sent in %d, ServiceTextMissing > its stage in %d", snapshots, textAhead, serviceAhead)
	}
	if s := d.Stats().XLog; s.Sent == 0 || s.TextMissing != s.Sent || s.ServiceTextMissing == 0 || s.ServiceTextMissing != s.FilteredByStage[FilterTransactionExtension] {
		t.Errorf("final stats %+v", s)
	}
}

func TestDispatcherFilteredTraceTTLAndBound(t *testing.T) {
	// One worker keeps the remember() order deterministic.
	opts, _, _, clock := testOptions(t, map[string]string{KeyDropHTTPStatusRules: "*|5xx", KeyKafkaDispatchWorkerCount: "1"})
	opts.MaxFilteredTraces = 3
	d, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close(context.Background())
	for i := int64(1); i <= 4; i++ {
		d.OfferXLog(xlogPack(100, 200, i, 503))
	}
	waitFor(t, func() bool { return d.Stats().XLog.Filtered == 4 })
	if d.Stats().FilteredTraces != 3 || d.filtered.contains(1, clock.Now()) || !d.filtered.contains(4, clock.Now()) {
		t.Fatal("oldest entry must be evicted beyond the bound", d.Stats().FilteredTraces)
	}
	d.OfferProfile(profilePack(100, 202, 4))
	waitFor(t, func() bool { return d.Stats().Profile.Filtered == 1 })
	clock.Advance(FilteredTraceTTL + time.Millisecond)
	d.OfferProfile(profilePack(100, 202, 4))
	waitFor(t, func() bool { return d.Stats().Profile.Sent == 1 })
	if d.Stats().FilteredTraces != 2 {
		t.Fatal("expired entry must be removed on lookup", d.Stats().FilteredTraces)
	}
	// Java sheds expired entries when the map reaches 10,000 entries.
	f := &filteredTraces{}
	f.init(1 << 20)
	base := clock.Now()
	for i := int64(1); i <= 10000; i++ {
		f.remember(i, base)
	}
	f.remember(10001, base.Add(FilteredTraceTTL+time.Second))
	if f.size() != 1 {
		t.Fatal("expired entries must be shed at 10000", f.size())
	}
}

func TestDispatcherQueueSaturationAndClose(t *testing.T) {
	opts, _, sink, _ := testOptions(t, map[string]string{KeyKafkaDispatchQueueCapacity: "2", KeyKafkaDispatchWorkerCount: "1"})
	sink.block = make(chan struct{})
	d, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	// The first task is held by the worker blocked inside the sink; then two
	// fit in the queue.
	if !d.OfferXLog(xlogPack(100, 202, 1, 200)) {
		t.Fatal("first offer rejected")
	}
	waitFor(t, func() bool { return sink.entered.Load() == 1 })
	accepted := 1
	for i := int64(2); i <= 10; i++ {
		if d.OfferXLog(xlogPack(100, 202, i, 200)) {
			accepted++
		}
	}
	s := d.Stats()
	if accepted != 3 || s.XLog.Enqueued != 3 || s.XLog.Dropped != 7 {
		t.Fatalf("accepted=%d stats=%+v", accepted, s.XLog)
	}
	// Close with an expired deadline: the held task is interrupted (ctx cancel
	// unblocks the sink) and, like the queued tasks, counted as shutdown
	// residue rather than a sink failure.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.Close(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	s = d.Stats()
	if s.XLog.ShutdownDiscarded != 3 || s.XLog.Failed != 0 || s.XLog.Sent != 0 || s.XLog.Pending != 0 {
		t.Fatalf("after forced close %+v", s.XLog)
	}
	if d.OfferXLog(xlogPack(100, 202, 11, 200)) || d.Stats().XLog.Dropped != 7 {
		t.Fatal("offer after close must be rejected without counting a drop")
	}
	if err := d.Close(context.Background()); err != nil {
		t.Fatal("second close", err)
	}
	// Graceful close drains everything that was queued.
	opts, _, sink, _ = testOptions(t, map[string]string{KeyKafkaDispatchQueueCapacity: "16", KeyKafkaDispatchWorkerCount: "2"})
	sink.block = make(chan struct{})
	d, _ = New(opts)
	for i := int64(1); i <= 8; i++ {
		d.OfferXLog(xlogPack(100, 202, i, 200))
		d.OfferProfile(profilePack(100, 202, i))
	}
	closed := make(chan error, 1)
	go func() { closed <- d.Close(context.Background()) }()
	time.Sleep(10 * time.Millisecond)
	close(sink.block)
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	s = d.Stats()
	if s.XLog.Sent != 8 || s.Profile.Sent != 8 || s.XLog.ShutdownDiscarded != 0 || len(sink.all()) != 16 {
		t.Fatalf("drain %+v %+v", s.XLog, s.Profile)
	}
}

func TestDispatcherSinkAndLookupErrors(t *testing.T) {
	opts, dict, sink, _ := testOptions(t, nil)
	sink.err = errors.New("buffer full")
	var events []Event
	var mu sync.Mutex
	opts.OnEvent = func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() }
	d, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close(context.Background())
	d.OfferXLog(xlogPack(100, 202, 1, 200))
	waitFor(t, func() bool { return d.Stats().XLog.Failed == 1 })
	dict.mu.Lock()
	dict.err = errors.New("disk")
	dict.mu.Unlock()
	d.OfferXLog(xlogPack(100, 202, 2, 200))
	d.OfferProfile(profilePack(100, 202, 2))
	waitFor(t, func() bool { return d.Stats().XLog.Errors == 1 && d.Stats().Profile.Errors == 1 })
	mu.Lock()
	defer mu.Unlock()
	if len(events) != 3 || events[0].Kind != "sink" || events[1].Kind != "error" || events[2].Kind != "error" {
		t.Fatalf("events %+v", events)
	}
	if s := d.Stats(); s.XLog.Sent != 0 || s.XLog.Filtered != 0 {
		t.Fatalf("%+v", s.XLog)
	}
}

func TestDispatcherOwnsClonedPacks(t *testing.T) {
	opts, _, sink, _ := testOptions(t, nil)
	sink.block = make(chan struct{})
	d, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close(context.Background())
	x := xlogPack(100, 202, 1, 200)
	p := profilePack(100, 202, 2)
	d.OfferXLog(x)
	d.OfferProfile(p)
	x.IPAddress[0] = 1
	x.TxID = 99
	p.Profile[0] = 0
	p.TxID = 99
	close(sink.block)
	waitFor(t, func() bool { return len(sink.all()) == 2 })
	for _, r := range sink.all() {
		if hex.EncodeToString(r.Key) == "0000000000000063" {
			t.Fatal("dispatcher processed a caller-mutated pack")
		}
		if r.Topic == "dev-pulse-scouter-xlog-meta" && !containsBytes(r.Value, `"ipaddr":"fwAAAQ=="`) {
			t.Fatal(string(r.Value))
		}
	}
	if _, err := New(Options{}); !errors.Is(err, ErrDispatcherOptions) {
		t.Fatal("missing options accepted")
	}
}

// Offer and Close may race from different goroutines; a send on the closed
// queue channel must never happen (run with -race).
func TestOfferCloseRace(t *testing.T) {
	for round := 0; round < 50; round++ {
		d, err := New(Options{Config: DefaultConfig(), Sink: &memSink{}, Lookup: func(context.Context, string, string, int32) (string, bool, error) { return "", false, nil }, Location: time.UTC})
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				d.OfferXLog(&protocol.XLogPack{TxID: int64(i), EndTime: 1})
				d.OfferProfile(&protocol.ProfilePack{TxID: int64(i), Time: 1, Profile: []byte{1}})
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		if err = d.Close(ctx); err != nil {
			t.Fatal(err)
		}
		cancel()
		wg.Wait()
		if d.OfferXLog(&protocol.XLogPack{TxID: 1, EndTime: 1}) {
			t.Fatal("offer accepted after close")
		}
	}
}
