package lab

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/replay/invariants"
	"github.com/MannanSaood/voight/src/snapshot"
)

func (l *Lab) client(user string, more ...kgo.Opt) (*kgo.Client, error) {
	pem, err := os.ReadFile(l.Path("ca.crt"))
	if err != nil {
		return nil, err
	}
	conf := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: x509.NewCertPool()}
	conf.RootCAs.AppendCertsFromPEM(pem)
	pair, err := tls.LoadX509KeyPair(l.Path(user+".crt"), l.Path(user+".key"))
	if err != nil {
		return nil, err
	}
	conf.Certificates = []tls.Certificate{pair}
	return kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(fmt.Sprintf("localhost:%d", firstPort)), kgo.ClientID(user), kgo.DialTLSConfig(conf),
		kgo.DialTimeout(5 * time.Second), kgo.RetryTimeout(30 * time.Second), kgo.MetadataMinAge(time.Second), kgo.MetadataMaxAge(15 * time.Second)}, more...)...)
}

// Admin writes to Kafka itself, for what no Strimzi resource can do.
type Admin struct {
	lab *Lab
	c   *kgo.Client
	*kadm.Client
}

func (l *Lab) newAdmin() (*Admin, error) {
	c, err := l.client(adminUser)
	if err != nil {
		return nil, err
	}
	return &Admin{l, c, kadm.NewClient(c)}, nil
}

func (a *Admin) close() { a.c.Close() }

// Direct returns the connection itself, for changes that no resource declares. The
// mark is looked for now, and not again for each write.
func (a *Admin) Direct(ctx context.Context) (*kadm.Client, error) {
	return a.Client, a.lab.guard(ctx)
}

// Reassign moves one partition.
func (a *Admin) Reassign(ctx context.Context, topic string, partition int32, replicas []int32) error {
	if err := a.lab.guard(ctx); err != nil {
		return err
	}
	var req kadm.AlterPartitionAssignmentsReq
	req.Assign(topic, partition, replicas)
	res, err := a.AlterPartitionAssignments(ctx, req)
	if err != nil {
		return err
	}
	return res.Error()
}

// Fill writes messages to a topic, and returns the IDs that were acknowledged. It
// uses a connection of its own and closes it after two minutes, because a client
// waits without a limit for the answer to a message that it has sent.
func (a *Admin) Fill(ctx context.Context, topic, id string, n int) ([]string, error) {
	if err := a.lab.guard(ctx); err != nil {
		return nil, err
	}
	c, err := a.lab.client(adminUser)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	defer time.AfterFunc(2*time.Minute, c.Close).Stop()
	var out []string
	var records []*kgo.Record
	for i := range n {
		records = append(records, &kgo.Record{Topic: topic, Partition: 0, Value: []byte(id + "-" + strconv.Itoa(i))})
	}
	var failed error
	for _, r := range c.ProduceSync(ctx, records...) {
		if r.Err != nil {
			failed = r.Err
		} else {
			out = append(out, string(r.Record.Value))
		}
	}
	return out, failed
}

// ReadAll returns the value of every message in a topic.
func (l *Lab) ReadAll(ctx context.Context, topic string) snapshot.Maybe[[]string] {
	ctx, stop := context.WithTimeout(ctx, 2*time.Minute)
	defer stop()
	out, err := l.readAll(ctx, topic)
	if err != nil {
		l.Say("messages of " + topic + " not read: " + err.Error())
		return snapshot.Not[[]string](finding.Unknown(graph.Unreachable, "messages of "+topic))
	}
	return snapshot.Got(out)
}

func (l *Lab) readAll(ctx context.Context, topic string) ([]string, error) {
	c, err := l.client(adminUser, kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return nil, err
	}
	defer c.Close()
	admin := kadm.NewClient(c)
	starts, err := admin.ListStartOffsets(ctx, topic)
	if err = errors.Join(err, starts.Error()); err != nil {
		return nil, err
	}
	ends, err := admin.ListEndOffsets(ctx, topic)
	if err = errors.Join(err, ends.Error()); err != nil {
		return nil, err
	}
	left := map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) {
		if s, ok := starts.Lookup(topic, o.Partition); ok && s.Offset < o.Offset {
			left[o.Partition] = o.Offset
		}
	})
	out := []string{}
	for len(left) > 0 {
		f := c.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		f.EachRecord(func(r *kgo.Record) {
			out = append(out, string(r.Value))
			if end, ok := left[r.Partition]; ok && r.Offset+1 >= end {
				delete(left, r.Partition)
			}
		})
	}
	return out, nil
}

// Driver is the test's own application: one producer and one consumer on their
// own topic. It keeps the ID of each message that Kafka acknowledged.
type Driver struct {
	lab   *Lab
	stop  context.CancelFunc
	group sync.WaitGroup

	mu        sync.Mutex
	operation string
	epoch     int // goes up when the topic is made again on purpose
	acked     []string
	samples   []invariants.Sample
}

// Drive starts the application. Its offsets are sampled once per second.
func (l *Lab) Drive(ctx context.Context, operation string) (*Driver, error) {
	producer, err := l.client(driverUser, kgo.DefaultProduceTopic(DriverTopic), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(2*time.Minute), kgo.UnknownTopicRetries(-1))
	if err != nil {
		return nil, err
	}
	consumer, err := l.client(driverUser, kgo.ConsumerGroup(driverUser), kgo.ConsumeTopics(DriverTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.AutoCommitInterval(time.Second))
	if err != nil {
		producer.Close()
		return nil, err
	}
	sampler, err := l.client(driverUser)
	if err != nil {
		producer.Close()
		consumer.Close()
		return nil, err
	}
	ctx, stop := context.WithCancel(ctx)
	d := &Driver{lab: l, stop: stop, operation: operation}
	d.loop(ctx, producer, 200*time.Millisecond, func(n int) {
		d.mu.Lock()
		epoch := d.epoch
		d.mu.Unlock()
		producer.Produce(ctx, &kgo.Record{Value: fmt.Appendf(nil, "%d-%d", epoch, n)}, func(r *kgo.Record, err error) {
			d.mu.Lock()
			defer d.mu.Unlock()
			if err == nil && epoch == d.epoch {
				d.acked = append(d.acked, string(r.Value))
			}
		})
	})
	d.loop(ctx, consumer, 0, func(int) { consumer.PollFetches(ctx) })
	admin := kadm.NewClient(sampler)
	d.loop(ctx, sampler, time.Second, func(int) { d.sample(ctx, admin) })
	return d, nil
}

func (d *Driver) loop(ctx context.Context, c *kgo.Client, every time.Duration, f func(n int)) {
	d.group.Go(func() {
		defer c.Close()
		for n := 0; ctx.Err() == nil; n++ {
			f(n)
			select {
			case <-ctx.Done():
			case <-time.After(every):
			}
		}
	})
}

func (d *Driver) sample(ctx context.Context, admin *kadm.Client) {
	ctx, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	res, err := admin.FetchOffsets(ctx, driverUser)
	d.mu.Lock()
	defer d.mu.Unlock()
	at := time.Now().UTC()
	for p := range int32(3) {
		s := invariants.Sample{Operation: d.operation, At: at, Group: driverUser, Topic: DriverTopic, Partition: p, Offset: finding.Unknown(graph.Unreachable, "committed offset")}
		if err == nil {
			o, ok := res.Lookup(DriverTopic, p)
			switch {
			case !ok || o.Err == nil && o.At < 0:
				s.Offset = finding.Absent("Kafka OffsetFetch")
			case o.Err == nil:
				s.Offset = finding.Known(o.At, "Kafka OffsetFetch")
			}
		}
		d.samples = append(d.samples, s)
	}
}

// Sampled waits until the offset of every partition was read once more, but not
// longer than the limit. Without this a short run has nothing to compare. If it
// gives up, the samples show the gap.
func (d *Driver) Sampled(ctx context.Context, limit time.Duration) {
	from := len(d.Samples())
	for end := time.Now().Add(limit); time.Now().Before(end) && ctx.Err() == nil; {
		seen := map[int32]bool{}
		for _, s := range d.Samples()[from:] {
			if v, known := s.Offset.Value(); known && v != "absent" {
				seen[s.Partition] = true
			}
		}
		if len(seen) == 3 {
			return
		}
		select {
		case <-ctx.Done():
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// Begin says which operation the samples belong to from now on.
func (d *Driver) Begin(operation string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.operation = operation
}

// Recreated starts a new list of messages, because the topic was made again on
// purpose.
func (d *Driver) Recreated() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.epoch++
	d.acked = nil
}

// Read compares what was acknowledged until now with what the topic holds.
func (d *Driver) Read(ctx context.Context, operation string) invariants.Messages {
	d.mu.Lock()
	acked := slices.Clone(d.acked)
	d.mu.Unlock()
	read := d.lab.ReadAll(ctx, DriverTopic)
	return invariants.Messages{Operation: operation, At: time.Now().UTC(), Acknowledged: acked, Read: read}
}

// Samples returns the offsets that were seen.
func (d *Driver) Samples() []invariants.Sample {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.samples)
}

// Stop ends the application.
func (d *Driver) Stop() {
	d.stop()
	d.group.Wait()
}

// Unread names every part of a snapshot that was not read because of a failure.
func Unread(s *snapshot.Snapshot) []string {
	var out []string
	note(&out, s.Declared.Kafka)
	note(&out, s.Declared.Topics)
	note(&out, s.Declared.Users)
	note(&out, s.Observed.Brokers)
	note(&out, s.Observed.ACLs)
	note(&out, s.Observed.Pods)
	for _, t := range note(&out, s.Observed.Topics) {
		note(&out, t.Partitions)
	}
	for _, c := range note(&out, s.Observed.Configs) {
		note(&out, c.Entries)
	}
	note(&out, s.Observed.Groups)
	for _, x := range note(&out, s.Observed.Listeners) {
		if x.TLS {
			note(&out, x.Chain)
		}
	}
	return out
}

func note[T any](out *[]string, m snapshot.Maybe[T]) T {
	v, why, ok := m.Get()
	if !ok {
		*out = append(*out, why.Missing()+": "+string(why.Reason()))
	}
	return v
}

// Commit commits the end of these topics for a group.
func (a *Admin) Commit(ctx context.Context, group string, topics ...string) error {
	if err := a.lab.guard(ctx); err != nil {
		return err
	}
	ends, err := a.ListEndOffsets(ctx, topics...)
	if err = errors.Join(err, ends.Error()); err != nil {
		return err
	}
	return a.CommitAllOffsets(ctx, group, ends.Offsets())
}
