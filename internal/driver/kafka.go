package driver

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"soat/internal/config"
	"soat/internal/vars"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

type Kafka struct {
	cl   *kgo.Client
	adm  *kadm.Client
	cfg  config.Kafka
	opts []kgo.Opt
}

func newKafka(k config.Kafka) (*Kafka, error) {
	o := []kgo.Opt{kgo.SeedBrokers(k.Brokers...), kgo.ClientID("soat"), kgo.DialTimeout(3 * time.Second),
		kgo.RetryTimeout(8 * time.Second), kgo.MetadataMinAge(250 * time.Millisecond)}
	if k.TLS {
		o = append(o, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	}
	if s := k.SASL; s != nil {
		switch s.Mechanism {
		case "plain":
			o = append(o, kgo.SASL(plain.Auth{User: s.Username, Pass: s.Password}.AsMechanism()))
		case "scram-sha-256":
			o = append(o, kgo.SASL(scram.Auth{User: s.Username, Pass: s.Password}.AsSha256Mechanism()))
		case "scram-sha-512":
			o = append(o, kgo.SASL(scram.Auth{User: s.Username, Pass: s.Password}.AsSha512Mechanism()))
		}
	}
	cl, err := kgo.NewClient(o...)
	if err != nil {
		return nil, err
	}
	return &Kafka{cl: cl, adm: kadm.NewClient(cl), cfg: k, opts: o}, nil
}

// Offsets maps partition to the next offset to read.
type Offsets map[int32]int64

// EndOffsets snapshots the end of a topic. Taken before a scenario acts, it
// guarantees that no message can slip by, without consumer groups or sleeps.
// A topic that does not exist yet yields an empty snapshot.
func (k *Kafka) EndOffsets(ctx context.Context, topic string) (Offsets, error) {
	l, err := k.adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	out := Offsets{}
	for p, o := range l[topic] {
		if o.Err == nil {
			out[p] = o.Offset
		}
	}
	return out, nil
}

func (k *Kafka) Produce(ctx context.Context, topic, key string, headers map[string]any, value any) (Doc, error) {
	if !k.cfg.AllowWrite {
		return nil, fmt.Errorf("kết nối này không bật allow_write")
	}
	r := &kgo.Record{Topic: topic}
	if key != "" {
		r.Key = []byte(key)
	}
	for h, v := range headers {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: h, Value: []byte(vars.ToString(v))})
	}
	switch v := value.(type) {
	case nil: // tombstone
	case string:
		r.Value = []byte(v)
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		r.Value = b
	}
	t := time.Now()
	res, err := k.cl.ProduceSync(ctx, r).First()
	if err != nil {
		return nil, err
	}
	return Doc{"partition": res.Partition, "offset": res.Offset, "duration_ms": ms(time.Since(t))}, nil
}

// ConsumeOpts controls how long to listen and when to stop.
type ConsumeOpts struct {
	From   Offsets
	Match  func(Doc) bool
	Min    int  // stop as soon as this many match
	Exact  *int // or: wait out Settle after reaching it, to catch duplicates
	Within time.Duration
	Settle time.Duration
}

// Consume reads forward from a snapshot and collects matching messages.
func (k *Kafka) Consume(ctx context.Context, topic string, o ConsumeOpts) (Doc, error) {
	t := time.Now()
	deadline := t.Add(o.Within)
	parts, err := k.waitTopic(ctx, topic, deadline)
	if err != nil {
		return nil, err
	}
	matched, near, scanned := []any{}, []any{}, 0
	doc := func() Doc {
		d := Doc{"count": len(matched), "messages": matched, "scanned": scanned, "duration_ms": ms(time.Since(t))}
		if len(matched) > 0 {
			d["message"] = matched[0]
		} else if len(near) > 0 {
			d["near_misses"] = near
		}
		return d
	}
	if parts == nil { // the topic never appeared
		return doc(), nil
	}
	at := map[int32]kgo.Offset{}
	for _, p := range parts {
		at[p] = kgo.NewOffset().At(o.From[p]) // unknown partition starts at 0
	}
	cl, err := kgo.NewClient(append(append([]kgo.Opt{}, k.opts...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: at}),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.FetchMaxWait(200*time.Millisecond))...)
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	done := func() bool { return o.Exact == nil && len(matched) >= o.Min }
	settled := false
	for !done() {
		if o.Exact != nil && !settled && len(matched) >= *o.Exact && *o.Exact > 0 {
			settled = true
			if d := time.Now().Add(o.Settle); d.Before(deadline) {
				deadline = d
			}
		}
		cx, cancel := context.WithDeadline(ctx, deadline)
		fs := cl.PollFetches(cx)
		cancel()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, e := range fs.Errors() {
			if e.Err != context.DeadlineExceeded && e.Err != context.Canceled {
				return nil, e.Err
			}
		}
		fs.EachRecord(func(r *kgo.Record) {
			scanned++
			m := message(r)
			if o.Match(m) {
				matched = append(matched, m)
			} else if near = append(near, m); len(near) > 5 {
				near = near[1:]
			}
		})
		if !time.Now().Before(deadline) {
			break
		}
	}
	return doc(), nil
}

func (k *Kafka) waitTopic(ctx context.Context, topic string, deadline time.Time) ([]int32, error) {
	for {
		td, err := k.adm.ListTopics(ctx, topic)
		if err != nil {
			return nil, err
		}
		if d, ok := td[topic]; ok && d.Err == nil && len(d.Partitions) > 0 {
			var out []int32
			for p := range d.Partitions {
				out = append(out, p)
			}
			return out, nil
		}
		if time.Now().Add(200 * time.Millisecond).After(deadline) {
			return nil, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func message(r *kgo.Record) Doc {
	h := Doc{}
	for _, x := range r.Headers {
		h[x.Key] = string(x.Value)
	}
	d := Doc{"topic": r.Topic, "partition": r.Partition, "offset": r.Offset, "key": string(r.Key), "headers": h,
		"timestamp": r.Timestamp.UTC().Format(time.RFC3339Nano)}
	if utf8.Valid(r.Value) {
		d["value"] = parseBody(r.Value)
	} else { // Avro, Protobuf and other binary payloads
		d["value"] = nil
		d["value_base64"] = base64.StdEncoding.EncodeToString(r.Value)
	}
	return d
}

func (k *Kafka) probe(ctx context.Context) ([][2]any, string, error) {
	m, err := k.adm.Metadata(ctx)
	if err != nil {
		return nil, "", err
	}
	var names []string
	offline := 0
	for n, t := range m.Topics {
		if t.IsInternal || strings.HasPrefix(n, "__") {
			continue
		}
		names = append(names, n)
		for _, p := range t.Partitions {
			if p.Leader < 0 {
				offline++
			}
		}
	}
	sort.Strings(names)
	list := strings.Join(names, ", ")
	if len(names) > 8 {
		list = strings.Join(names[:8], ", ") + ", …"
	}
	d := [][2]any{{"Broker", len(m.Brokers)}, {"Controller", m.Controller}, {"Topic", len(names)}, {"Danh sách topic", list}}
	if len(k.cfg.Groups) > 0 {
		lags, err := k.adm.Lag(ctx, k.cfg.Groups...)
		if err == nil {
			for _, g := range lags.Sorted() {
				v := any(g.Lag.Total())
				if g.Error() != nil {
					v = "?"
				}
				d = append(d, [2]any{"Lag " + g.Group, v})
			}
		}
	}
	if offline > 0 {
		return d, fmt.Sprintf("%d partition không có leader", offline), nil
	}
	return d, "", nil
}
